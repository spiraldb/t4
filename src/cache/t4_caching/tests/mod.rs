use crate::io::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use crate::io::sync::{Mutex, mpsc, thread};
use futures_util::stream::{BoxStream, StreamExt};
use object_store::{Extensions, GetRange, ObjectMeta, ObjectStore, path::Path};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::PoisonError;
use std::task::Poll;

use async_trait::async_trait;
use futures_util::future::pending;
use futures_util::{FutureExt, TryStreamExt, stream};
use object_store::memory::InMemory;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
#[cfg(not(feature = "shuttle"))]
use pollster::block_on;
#[cfg(feature = "shuttle")]
use shuttle::future::{block_on, yield_now};

use super::test_support::{CountingWaker, ManualGate};
use super::*;
use crate::cache::policy::{
    Admit, BlockKey, BlockRead, ChunkId, ClockPolicy, DiskHit, FetchRuns, FixedPlacementPolicy, Io,
    IoEvent, IoPhase, LocatedRead, MemoryVictim, PlannedGet, ReadPlan, Tier,
};

const MIB: u64 = BLOCK_SIZE_U64;

#[derive(Clone, Debug, PartialEq)]
enum Asked {
    Head,
    Get(Option<GetRange>),
}

#[derive(Debug, Default)]
struct CountingStore {
    store: InMemory,
    asked: Mutex<Vec<Asked>>,
    acks: Acks,
    /// Answers gets a poll late, so a read planned meanwhile finds its blocks in flight.
    answers: Acks,
    stalled: Arc<AtomicBool>,
    bodies: BodyHooks,
    gets_out: Arc<GetsOut>,
    gate: Mutex<Option<GetGate>>,
    meta_gate: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    next_get_errors: Mutex<VecDeque<Option<object_store::Error>>>,
}

#[derive(Debug)]
struct GetGate {
    entered: Option<mpsc::Sender<()>>,
    release: mpsc::Receiver<()>,
}

type BodyHook = Box<dyn FnOnce(Bytes) -> BoxStream<'static, object_store::Result<Bytes>> + Send>;

#[derive(Default)]
struct BodyHooks(Mutex<std::collections::VecDeque<BodyHook>>);

impl fmt::Debug for BodyHooks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BodyHooks").finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
struct GetsOut {
    now: AtomicUsize,
    most: AtomicUsize,
}

impl GetsOut {
    fn sent(self: &Arc<Self>) -> GetOut {
        let now = self.now.fetch_add(1, Ordering::Relaxed) + 1;
        self.most.fetch_max(now, Ordering::Relaxed);
        GetOut(Arc::clone(self))
    }
}

struct GetOut(Arc<GetsOut>);

impl Drop for GetOut {
    fn drop(&mut self) {
        self.0.now.fetch_sub(1, Ordering::Relaxed);
    }
}

impl CountingStore {
    fn most_gets_out(&self) -> usize {
        self.gets_out.most.load(Ordering::Relaxed)
    }

    fn gets_out_now(&self) -> usize {
        self.gets_out.now.load(Ordering::Relaxed)
    }

    fn held_out(answer: GetResult, out: GetOut) -> GetResult {
        let (meta, range, attributes, extensions) = (
            answer.meta.clone(),
            answer.range.clone(),
            answer.attributes.clone(),
            answer.extensions.clone(),
        );
        let body = answer.into_stream().map(move |piece| {
            let _held = &out;
            piece
        });
        GetResult {
            payload: GetResultPayload::Stream(body.boxed()),
            meta,
            range,
            attributes,
            extensions,
        }
    }

    fn take_asked(&self) -> Vec<Asked> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }

    fn ack_writes_late(&self, late: bool) {
        self.acks.0.store(late, Ordering::Relaxed);
    }

    fn answer_gets_late(&self, late: bool) {
        self.answers.0.store(late, Ordering::Relaxed);
    }

    /// Blocks the next non-HEAD get's thread until the sender sends or drops.
    fn gate_next_get(&self) -> mpsc::Sender<()> {
        let (open, release) = mpsc::channel();
        *self.gate.lock().unwrap() = Some(GetGate {
            entered: None,
            release,
        });
        open
    }

    /// Blocks the next non-HEAD get's thread, signaling `entered` once it has taken the gate.
    fn gate_next_get_signaled(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (open, release) = mpsc::channel();
        *self.gate.lock().unwrap() = Some(GetGate {
            entered: Some(entered_tx),
            release,
        });
        (entered_rx, open)
    }

    fn next_body(
        &self,
        hook: impl FnOnce(Bytes) -> BoxStream<'static, object_store::Result<Bytes>> + Send + 'static,
    ) {
        self.bodies.0.lock().unwrap().push_back(Box::new(hook));
    }

    /// Pauses the next HEAD or `list_with_delimiter` after reading the inner store.
    fn gate_next_meta(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (captured_tx, captured_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *self.meta_gate.lock().unwrap() = Some((captured_tx, release_rx));
        (captured_rx, release_tx)
    }

    fn pause_meta(&self) {
        let gate = self.meta_gate.lock().unwrap().take();
        if let Some((captured, release)) = gate {
            let _ = captured.send(());
            let _ = release.recv();
        }
    }

    fn script_get_errors(&self, errors: impl IntoIterator<Item = Option<object_store::Error>>) {
        *self.next_get_errors.lock().unwrap() = errors.into_iter().collect();
    }
    fn stall_next_body(&self, after: usize) {
        let stalled = Arc::clone(&self.stalled);
        self.next_body(move |body| {
            let mut sent = Some(body.slice(..after));
            stream::poll_fn(move |_| match sent.take() {
                Some(piece) => Poll::Ready(Some(Ok(piece))),
                None => {
                    stalled.store(true, Ordering::Relaxed);
                    Poll::Pending
                }
            })
            .boxed()
        });
    }
}

/// Acks a write a poll after doing it, so a caller that gives up then has written anyway.
#[derive(Clone, Debug, Default)]
struct Acks(Arc<AtomicBool>);

impl Acks {
    async fn arrive(&self) {
        let mut on_its_way = self.0.load(Ordering::Relaxed);
        poll_fn(|cx| {
            if std::mem::take(&mut on_its_way) {
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }
}

#[derive(Debug)]
struct AckedUpload {
    upload: Box<dyn MultipartUpload>,
    acks: Acks,
}

#[async_trait]
impl MultipartUpload for AckedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.upload.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let completed = self.upload.complete().await;
        self.acks.arrive().await;
        completed
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.upload.abort().await
    }
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "counting {}", self.store)
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let put = self.store.put_opts(location, payload, opts).await;
        self.acks.arrive().await;
        put
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let upload = self.store.put_multipart_opts(location, opts).await?;
        Ok(Box::new(AckedUpload {
            upload,
            acks: self.acks.clone(),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let asked = if options.head {
            Asked::Head
        } else {
            Asked::Get(options.range.clone())
        };
        let head = options.head;
        self.asked.lock().unwrap().push(asked);
        let out = self.gets_out.sent();
        if !head {
            let gate = self.gate.lock().unwrap().take();
            if let Some(gate) = gate {
                if let Some(entered) = gate.entered {
                    let _ = entered.send(());
                }
                let _ = gate.release.recv();
            }
            if let Some(Some(error)) = self.next_get_errors.lock().unwrap().pop_front() {
                return Err(error);
            }
        }
        self.answers.arrive().await;
        let answer = self.store.get_opts(location, options).await?;
        if head {
            self.pause_meta();
            return Ok(answer);
        }
        let hook = self.bodies.0.lock().unwrap().pop_front();
        let answer = match hook {
            Some(hook) => {
                let (meta, range, attributes, extensions) = (
                    answer.meta.clone(),
                    answer.range.clone(),
                    answer.attributes.clone(),
                    answer.extensions.clone(),
                );
                let body = hook(answer.bytes().await?);
                GetResult {
                    payload: GetResultPayload::Stream(body),
                    meta,
                    range,
                    attributes,
                    extensions,
                }
            }
            None => answer,
        };
        Ok(Self::held_out(answer, out))
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let acks = self.acks.clone();
        self.store
            .delete_stream(locations)
            .then(move |deleted| {
                let acks = acks.clone();
                async move {
                    acks.arrive().await;
                    deleted
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let listed = self.store.list_with_delimiter(prefix).await?;
        self.pause_meta();
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let copied = self.store.copy_opts(from, to, options).await;
        self.acks.arrive().await;
        copied
    }
}

fn builder(inner: &Arc<CountingStore>, dir: impl AsRef<std::path::Path>) -> T4CachingBuilder {
    T4Caching::builder(Arc::clone(inner) as Arc<dyn ObjectStore>)
        .with_memory_capacity(4 * MIB)
        .with_disk_file(dir.as_ref().join("cache"), 8 * MIB)
        .with_log_file(dir.as_ref().join("cache.log"))
}

/// Where a test's caches keep their files: a temporary directory, or under shuttle a simulated
/// disk that every cache the test builds on it shares.
struct CacheDirectory {
    #[cfg(not(feature = "shuttle"))]
    directory: tempfile::TempDir,
    #[cfg(feature = "shuttle")]
    file_system: crate::io::file_system::FileSystem,
}

impl CacheDirectory {
    fn new() -> Self {
        Self {
            #[cfg(not(feature = "shuttle"))]
            directory: tempfile::tempdir().unwrap(),
            #[cfg(feature = "shuttle")]
            file_system: Default::default(),
        }
    }

    fn path(&self) -> &std::path::Path {
        #[cfg(not(feature = "shuttle"))]
        let path = self.directory.path();
        #[cfg(feature = "shuttle")]
        let path = std::path::Path::new("/simulated");
        path
    }

    /// The cache most tests build, on the file `cache` here.
    fn builder(&self, inner: &Arc<CountingStore>) -> T4CachingBuilder {
        self.holding(builder(inner, self.path()))
    }

    /// `builder`, with its files here.
    fn holding(&self, builder: T4CachingBuilder) -> T4CachingBuilder {
        #[cfg(feature = "shuttle")]
        let builder = builder.with_test_file_system(self.file_system.clone());
        builder
    }

    fn open_existing(
        &self,
        path: &std::path::Path,
        writable: bool,
    ) -> std::io::Result<crate::io::file_system::OpenFile> {
        #[cfg(not(feature = "shuttle"))]
        {
            crate::io::file_system::FileSystem::default().open_existing(path, writable)
        }
        #[cfg(feature = "shuttle")]
        {
            self.file_system.open_existing(path, writable)
        }
    }

    #[cfg(feature = "shuttle")]
    fn holds_log(&self) -> bool {
        self.holds(&self.log())
    }

    #[cfg(feature = "shuttle")]
    fn holds(&self, path: &std::path::Path) -> bool {
        self.file_system.read(path).is_ok()
    }

    fn log(&self) -> std::path::PathBuf {
        self.path().join("cache.log")
    }

    fn file_len(&self, path: &std::path::Path) -> u64 {
        #[cfg(not(feature = "shuttle"))]
        {
            std::fs::metadata(path).unwrap().len()
        }
        #[cfg(feature = "shuttle")]
        {
            self.file_system.read(path).unwrap().len() as u64
        }
    }

    fn fail_writes_to(&self, path: &std::path::Path) {
        #[cfg(not(feature = "shuttle"))]
        {
            std::fs::create_dir(path).unwrap();
        }
        #[cfg(feature = "shuttle")]
        {
            self.file_system.fail_writes_to(path);
        }
    }

    fn allow_writes_to(&self, path: &std::path::Path) {
        #[cfg(not(feature = "shuttle"))]
        {
            std::fs::remove_dir(path).unwrap();
        }
        #[cfg(feature = "shuttle")]
        {
            self.file_system.allow_writes_to(path);
        }
    }
}

/// No deadline: shuttle fails a schedule that stalls here.
fn wait_until(mut done: impl FnMut() -> bool, _what: &str) {
    while !done() {
        thread::yield_now();
    }
}

fn t4_caching() -> (CacheDirectory, T4Caching, Arc<CountingStore>) {
    let dir = CacheDirectory::new();
    let inner = Arc::new(CountingStore::default());
    let store = dir.builder(&inner).build().unwrap();
    (dir, store, inner)
}

fn file_bytes(size: u64, seed: u8) -> Bytes {
    (0..size)
        .map(|offset| (offset % 251) as u8 ^ seed)
        .collect::<Vec<_>>()
        .into()
}

fn put(store: &dyn ObjectStore, path: &Path, bytes: &Bytes) {
    block_on(store.put(path, bytes.clone().into())).unwrap();
}

fn get_range(store: &T4Caching, path: &Path, range: Range<u64>) -> Bytes {
    let bytes = block_on(store.get_range(path, range)).unwrap();
    if let Some(cache) = store.cache_store().owned() {
        cache.wait_for_disk_writes();
    }
    bytes
}

fn bounded(range: Range<u64>) -> Asked {
    Asked::Get(Some(GetRange::Bounded(range)))
}

#[cfg(feature = "shuttle")]
#[test]
fn a_builder_needs_memory_and_valid_tier_settings() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = || {
            dir.holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
        };
        let path = dir.path().join("cache");
        let incomplete = [
            store().with_disk_file(&path, MIB),
            store()
                .with_memory_capacity(MIB)
                .with_multiprocess_sharing(),
            store().with_memory_capacity(MIB).with_log_file(&path),
            dir.builder(&inner).with_queue_depth(0),
            dir.builder(&inner).with_max_log_bytes(0),
            dir.builder(&inner)
                .with_network_rate(0, Duration::from_secs(1)),
        ];
        for builder in incomplete {
            let error = builder.build().unwrap_err();
            assert!(matches!(error, crate::Error::InvalidArgument(_)), "{error}");
        }
        // Less than a block is a block.
        dir.builder(&inner).with_memory_capacity(1).build().unwrap();
    });
}

#[test]
fn extreme_network_rates_build_without_overflow() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let inner = Arc::new(CountingStore::default());
        let nanos_2_pow_65 = Duration::new(36_893_488_147, 419_103_232);
        assert_eq!(nanos_2_pow_65.as_nanos(), 1u128 << 65);
        for (rate, unloaded) in [(u64::MAX, Duration::MAX), (1u64 << 63, nanos_2_pow_65)] {
            let dir = CacheDirectory::new();
            dir.builder(&inner)
                .with_direct_io(false)
                .with_network_rate(rate, unloaded)
                .build()
                .unwrap();
        }
    });
}

#[test]
fn disk_eviction_and_landing_succeed_for_small_queue_depths() {
    let evict_data = file_bytes(32 * MIB, 11);
    let land_data = file_bytes(17 * MIB, 13);
    crate::io::test_schedule::TestSchedule::check(move || {
        let open = |name: &str, mem: u64, queue_depth: u32, admit: Option<Admit>| {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let mut builder = dir
                .holding(T4Caching::builder(
                    Arc::clone(&inner) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(mem)
                .with_disk_file(dir.path().join(name), 32 * MIB)
                .with_queue_depth(queue_depth)
                .with_direct_io(false);
            if let Some(admit) = admit {
                builder =
                    builder.with_placement_policy(move |tiers: TierSizes| RecordingPlacement {
                        clock: ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks()),
                        admit,
                        remote_reads: RemoteReads::default(),
                    });
            }
            (dir, inner, builder.build().unwrap())
        };
        for queue_depth in [1, 15] {
            let (_dir, inner, store) = open("evict", 16 * MIB, queue_depth, None);
            let path = Path::from("evict");
            put(inner.as_ref(), &path, &evict_data);
            let read_block = |block: u64| {
                let range = block * MIB..block * MIB + 16;
                assert_eq!(
                    get_range(&store, &path, range.clone()),
                    evict_data.slice(range.start as usize..range.end as usize)
                );
            };
            (0..32).for_each(read_block);
            inner.take_asked();
            let hits = (0..32)
                .filter(|&block| {
                    read_block(block);
                    let hit = inner.take_asked().is_empty();
                    assert!(
                        block >= 16 || hit,
                        "original block {block} missed at queue_depth={queue_depth}"
                    );
                    hit
                })
                .count();
            assert!(
                hits > 16,
                "expected > 16 hits at queue_depth={queue_depth}, got {hits}"
            );

            let (_dir, inner, store) = open("land", MIB, queue_depth, Some(Admit::Disk));
            let path = Path::from("land");
            put(inner.as_ref(), &path, &land_data);
            assert_eq!(get_range(&store, &path, 0..17 * MIB), land_data);
            inner.take_asked();
            assert_eq!(get_range(&store, &path, 0..17 * MIB), land_data);
            assert!(
                inner.take_asked().is_empty(),
                "landed blocks missed at queue_depth={queue_depth}"
            );
        }
    });
}

/// By any path that names the file, another link too.
#[cfg(feature = "shuttle")]
#[test]
fn a_cache_file_has_one_owner() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let first = dir.builder(&inner).build().unwrap();

        let again = dir.builder(&inner).build().unwrap_err();
        assert!(matches!(again, crate::Error::Busy), "{again}");
        let link = dir.path().join("link");
        dir.file_system
            .link(&dir.path().join("cache"), &link)
            .unwrap();
        let through_link = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("other"), MIB)
            .with_disk_file(&link, MIB)
            .build()
            .unwrap_err();
        assert!(matches!(through_link, crate::Error::Busy), "{through_link}");

        drop(first);
        dir.builder(&inner).build().unwrap();
    });
}

/// Files of unequal size each hold as many chunks as the smallest.
#[cfg(feature = "shuttle")]
#[test]
fn the_disk_tier_stripes_over_its_files() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let sizes = Arc::new(Mutex::new(None));
        let seen = Arc::clone(&sizes);
        let (small, large) = (dir.path().join("small"), dir.path().join("large"));
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(MIB)
            .with_disk_file(&small, 3 * MIB)
            .with_disk_file(&large, 5 * MIB)
            .with_placement_policy(move |tiers: TierSizes| {
                *seen.lock().unwrap() = Some(tiers);
                ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks())
            })
            .build()
            .unwrap();
        let tiers = sizes.lock().unwrap().expect("build made the policy");
        assert_eq!(tiers.disk_chunks().unwrap().get(), 6);
        for file in [&small, &large] {
            let opened = dir.file_system.open_existing(file, false).unwrap();
            // Its owner's page, its chunks, and a trailing guard page.
            assert_eq!(opened.size().unwrap(), 2 * crate::PAGE_SIZE_U64 + 3 * MIB);
        }

        // More blocks than memory holds, so most go to disk.
        let path = Path::from("data");
        let bytes = file_bytes(6 * MIB, 3);
        put(inner.as_ref(), &path, &bytes);
        for _ in 0..2 {
            for block in 0..6 {
                let range = block * MIB..(block + 1) * MIB;
                let read = get_range(&store, &path, range.clone());
                assert_eq!(read, bytes.slice(range.start as usize..range.end as usize));
            }
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_custom_policy_is_built_for_the_tiers() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let sizes = Arc::new(Mutex::new(None));
        let seen = Arc::clone(&sizes);
        let store = dir
            .builder(&inner)
            .with_placement_policy(move |tiers: TierSizes| {
                *seen.lock().unwrap() = Some(tiers);
                ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks())
            })
            .build()
            .unwrap();
        let tiers = sizes.lock().unwrap().expect("build made the policy");
        assert_eq!(
            (
                tiers.memory_chunks().get(),
                tiers.disk_chunks().unwrap().get()
            ),
            (4, 8)
        );

        let path = Path::from("a");
        let data = file_bytes(MIB, 0);
        put(inner.as_ref(), &path, &data);
        assert_eq!(get_range(&store, &path, 0..MIB), data);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn reads_return_the_stores_bytes() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("data/a.parquet");
        let size = 3 * MIB + MIB / 2;
        let data = file_bytes(size, 0);
        put(inner.as_ref(), &path, &data);

        let whole = block_on(async { store.get(&path).await?.bytes().await }).unwrap();
        assert_eq!(whole, data);
        for range in [0..1, 100..MIB + 100, 3 * MIB..size, MIB - 1..MIB + 1] {
            let bytes = get_range(&store, &path, range.clone());
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
        }
        for (asked, expected) in [
            (GetRange::Offset(size - 10), size - 10..size),
            (GetRange::Suffix(10), size - 10..size),
        ] {
            let options = GetOptions {
                range: Some(asked),
                ..GetOptions::default()
            };
            let result = block_on(store.get_opts(&path, options)).unwrap();
            assert_eq!(result.range, expected);
            let bytes = block_on(result.bytes()).unwrap();
            assert_eq!(
                bytes,
                data.slice(expected.start as usize..expected.end as usize)
            );
        }
        let meta = block_on(store.head(&path)).unwrap();
        assert_eq!(meta.size, size);
        assert_eq!(meta, block_on(inner.head(&path)).unwrap());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_hit_asks_the_store_nothing() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);

        get_range(&store, &path, 10..MIB + 10);
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..2 * MIB)]);
        let bytes = get_range(&store, &path, 5..2 * MIB - 5);
        assert_eq!(bytes, data.slice(5..2 * MIB as usize - 5));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_read_fetches_only_the_blocks_the_cache_lacks() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let size = 3 * MIB + MIB / 2;
        let data = file_bytes(size, 0);
        put(inner.as_ref(), &path, &data);

        get_range(&store, &path, MIB + 1..MIB + 2);
        inner.take_asked();
        let bytes = get_range(&store, &path, 0..size);
        assert_eq!(bytes, data);
        let mut asked = inner.take_asked();
        asked.sort_by_key(|asked| format!("{asked:?}"));
        assert_eq!(asked, [bounded(0..MIB), bounded(2 * MIB..size)]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn ranges_read_through_the_cache() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(3 * MIB, 0);
        put(inner.as_ref(), &path, &data);

        let ranges = [0..10, 2 * MIB..2 * MIB + 10, MIB + 5..MIB + 6];
        let read = block_on(store.get_ranges(&path, &ranges)).unwrap();
        for (range, bytes) in ranges.iter().zip(read) {
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
        }
        inner.take_asked();
        block_on(store.get_ranges(&path, &ranges)).unwrap();
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_write_through_the_cache_is_read_back() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        put(inner.as_ref(), &path, &file_bytes(MIB, 0));
        get_range(&store, &path, 0..MIB);

        let replaced = file_bytes(MIB + 7, 1);
        put(&store, &path, &replaced);
        assert_eq!(get_range(&store, &path, 0..MIB + 7), replaced);
    });
}

/// A hit asks the store nothing, so the old file reads on until a remote read catches it.
#[cfg(feature = "shuttle")]
#[test]
fn a_file_changed_behind_the_cache_is_caught_by_a_remote_read() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let old = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &old);
        get_range(&store, &path, 0..10);

        let new = file_bytes(2 * MIB, 1);
        put(inner.as_ref(), &path, &new);
        assert_eq!(get_range(&store, &path, 0..10), old.slice(0..10), "a hit");
        // Block 1 is remote: its fetch, on the old e_tag, finds the new file.
        let bytes = get_range(&store, &path, MIB..MIB + 10);
        assert_eq!(bytes, new.slice(MIB as usize..MIB as usize + 10));
        assert_eq!(get_range(&store, &path, 0..10), new.slice(0..10));
        inner.take_asked();
        assert_eq!(get_range(&store, &path, 0..10), new.slice(0..10));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn overlapping_reads_of_a_block_send_one_get() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);
        block_on(store.head(&path)).unwrap();
        inner.take_asked();

        inner.answer_gets_late(true);
        let (first, second) = block_on(join(
            store.get_range(&path, 0..10),
            store.get_range(&path, 5..MIB),
        ));
        assert_eq!(first.unwrap(), data.slice(0..10));
        assert_eq!(second.unwrap(), data.slice(5..MIB as usize));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn overlapping_reads_of_a_discarded_block_send_one_get() {
    fn check(store: &T4Caching, inner: &CountingStore, data: &Bytes) {
        let path = Path::from("a");
        block_on(store.head(&path)).unwrap();
        inner.take_asked();

        // The second reader joins after the first piece and needs bytes from both.
        inner.next_body(|mut body| {
            let first = body.split_to(8193);
            stream::iter([Ok(first)])
                .chain(stream::once(async move {
                    yield_now().await;
                    Ok(body)
                }))
                .boxed()
        });
        let (first, second) = block_on(join(store.get_range(&path, 0..10), async {
            // Cancel one waiter while the other still needs the whole response.
            assert!(store.get_range(&path, 0..50).now_or_never().is_none());
            store.get_range(&path, 5..MIB).await
        }));
        assert_eq!(first.unwrap(), data.slice(0..10));
        assert_eq!(second.unwrap(), data.slice(5..MIB as usize));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
        let next = block_on(store.get_range(&path, 0..MIB)).unwrap();
        assert_eq!(next, data.slice(0..MIB as usize));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)], "nothing cached");
    }

    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, inner, _, data) = planned_by(&reads, Admit::Discard);
        let memory_only = T4Caching::builder(inner.clone())
            .with_memory_capacity(MIB)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        check(&store, &inner, &data);
        check(&memory_only, &inner, &data);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_deleted_file_is_not_found() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        put(inner.as_ref(), &path, &file_bytes(MIB, 0));
        get_range(&store, &path, 0..10);

        block_on(store.delete(&path)).unwrap();
        let error = block_on(store.get_range(&path, 0..10)).unwrap_err();
        assert!(
            matches!(error, object_store::Error::NotFound { .. }),
            "{error}"
        );
        let missing = block_on(store.get(&Path::from("missing"))).unwrap_err();
        assert!(
            matches!(missing, object_store::Error::NotFound { .. }),
            "{missing}"
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_file_deleted_behind_the_cache_is_forgotten_on_remote_read() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let old = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &old);
        assert_eq!(get_range(&store, &path, 0..10), old.slice(0..10));

        block_on(inner.delete(&path)).unwrap();
        assert!(matches!(
            block_on(store.get_range(&path, MIB..MIB + 10)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.head(&path)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.get_range(&path, 0..10)),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_transient_get_error_does_not_hide_not_found_invalidation() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::one_per_block();
        let transient = || object_store::Error::Generic {
            store: "test",
            source: "transient".into(),
        };
        let (_dir, store, inner, _, _) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        block_on(store.head(&path)).unwrap();

        block_on(inner.delete(&path)).unwrap();
        inner.script_get_errors([Some(transient())]);
        assert!(matches!(
            block_on(store.get_range(&path, 0..2 * MIB)),
            Err(object_store::Error::Generic { .. })
        ));
        assert!(matches!(
            block_on(store.head(&path)),
            Err(object_store::Error::NotFound { .. })
        ));

        let new = file_bytes(2 * MIB, 1);
        put(inner.as_ref(), &path, &file_bytes(2 * MIB, 0));
        block_on(store.head(&path)).unwrap();
        put(inner.as_ref(), &path, &new);
        inner.script_get_errors([Some(transient()), None]);
        assert!(matches!(
            block_on(store.get_range(&path, 0..2 * MIB)),
            Err(object_store::Error::Generic { .. })
        ));
        assert_eq!(
            block_on(store.head(&path)).unwrap(),
            block_on(inner.head(&path)).unwrap(),
            "the sibling GET's invalidation outlives the read's error"
        );
    });
}

/// The GET that finds the file gone or changed forgets it there, not once its round ends: the
/// read may be given up on with a sibling GET still out.
#[cfg(feature = "shuttle")]
#[test]
fn a_read_given_up_forgets_a_file_a_sibling_get_found_missing() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for missing in [
            object_store::Error::NotFound {
                path: "a".to_owned(),
                source: "deleted".into(),
            },
            object_store::Error::Precondition {
                path: "a".to_owned(),
                source: "overwritten".into(),
            },
        ] {
            let reads = ScriptedReads::one_per_block();
            let (_dir, store, inner, _, _) = planned_by(&reads, Admit::Memory);
            let path = Path::from("a");
            block_on(store.head(&path)).unwrap();
            inner.take_asked();
            inner.stall_next_body((MIB / 4) as usize);
            inner.script_get_errors([None, Some(missing)]);

            let mut read = Box::pin(store.get_range(&path, 0..2 * MIB));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            wait_until(
                || {
                    assert!(read.as_mut().poll(&mut context).is_pending());
                    inner.stalled.load(Ordering::Relaxed)
                },
                "one GET stays out while its sibling finds the file missing",
            );
            drop(read);

            assert_eq!(
                inner.take_asked(),
                [bounded(0..MIB), bounded(MIB..2 * MIB)],
                "both GETs went out before the read was given up on"
            );
            block_on(store.head(&path)).unwrap();
            assert_eq!(
                inner.take_asked(),
                [Asked::Head],
                "the read given up on left the file unknown"
            );
        }
    });
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum WriteThrough {
    Put,
    Multipart,
    Copy,
    Rename,
    Delete,
}

impl WriteThrough {
    const ALL: [Self; 5] = [
        Self::Put,
        Self::Multipart,
        Self::Copy,
        Self::Rename,
        Self::Delete,
    ];

    async fn run(
        self,
        store: &T4Caching,
        from: &Path,
        to: &Path,
        bytes: &Bytes,
    ) -> object_store::Result<()> {
        match self {
            Self::Put => store.put(to, bytes.clone().into()).await.map(drop),
            Self::Multipart => {
                let mut upload = store.put_multipart(to).await?;
                upload.put_part(bytes.clone().into()).await?;
                upload.complete().await.map(drop)
            }
            Self::Copy => store.copy(from, to).await,
            Self::Rename => store.rename(from, to).await,
            Self::Delete => store.delete(to).await,
        }
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn a_write_given_up_on_after_it_lands_is_read_back() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let stale: Vec<_> = WriteThrough::ALL
            .into_iter()
            .filter(|&write| {
                let (_dir, store, inner) = t4_caching();
                let (from, to) = (Path::from("from"), Path::from("to"));
                put(inner.as_ref(), &from, &file_bytes(MIB, 1));
                put(inner.as_ref(), &to, &file_bytes(MIB, 2));
                get_range(&store, &to, 0..MIB);

                inner.ack_writes_late(true);
                let bytes = file_bytes(MIB, 3);
                let written = write.run(&store, &from, &to, &bytes);
                assert!(written.now_or_never().is_none(), "{write:?} given up on");
                inner.ack_writes_late(false);

                let in_store = block_on(async { inner.get(&to).await?.bytes().await });
                let read = block_on(async { store.get(&to).await?.bytes().await });
                in_store.ok() != read.ok()
            })
            .collect();
        assert_eq!(stale, [], "these writes left the old file to be read");
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn conditional_reads_go_to_the_store() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(MIB, 0);
        put(inner.as_ref(), &path, &data);
        let e_tag = block_on(store.head(&path)).unwrap().e_tag;
        get_range(&store, &path, 0..10);
        inner.take_asked();

        let unchanged = GetOptions {
            if_none_match: e_tag.clone(),
            ..GetOptions::default()
        };
        let error = block_on(store.get_opts(&path, unchanged)).unwrap_err();
        assert!(
            matches!(error, object_store::Error::NotModified { .. }),
            "{error}"
        );
        assert_eq!(inner.take_asked(), [Asked::Get(None)]);

        // `If-Match` on the e_tag the cache holds: a hit.
        let matching = GetOptions {
            if_match: e_tag,
            range: Some(GetRange::Bounded(0..10)),
            ..GetOptions::default()
        };
        let bytes =
            block_on(async { store.get_opts(&path, matching).await?.bytes().await }).unwrap();
        assert_eq!(bytes, data.slice(0..10));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn conditional_and_ranged_head_goes_to_the_store() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(MIB, 0);
        put(inner.as_ref(), &path, &data);
        let meta = block_on(inner.head(&path)).unwrap();
        inner.take_asked();

        for warm in [false, true] {
            if warm {
                get_range(&store, &path, 0..10);
                inner.take_asked();
            }

            let mismatched = GetOptions {
                head: true,
                if_match: Some("wrong".into()),
                ..GetOptions::default()
            };
            let error = block_on(store.get_opts(&path, mismatched)).unwrap_err();
            assert!(
                matches!(error, object_store::Error::Precondition { .. }),
                "warm={warm}: {error}"
            );
            assert_eq!(inner.take_asked(), [Asked::Head]);

            for if_match in [meta.e_tag.clone(), Some("*".into())] {
                let options = GetOptions {
                    head: true,
                    if_match,
                    ..GetOptions::default()
                };
                let expected = block_on(inner.get_opts(&path, options.clone())).unwrap();
                inner.take_asked();

                let result = block_on(store.get_opts(&path, options)).unwrap();
                assert_eq!(result.meta, expected.meta);
                assert_eq!(result.range, expected.range);
                assert_eq!(inner.take_asked(), [Asked::Head]);
            }

            let in_bounds = GetOptions {
                head: true,
                range: Some(GetRange::Bounded(10..20)),
                ..GetOptions::default()
            };
            let result = block_on(store.get_opts(&path, in_bounds)).unwrap();
            assert_eq!(result.meta, meta);
            assert_eq!(result.range, 10..20);
            assert_eq!(inner.take_asked(), [Asked::Head]);

            let out_of_bounds = GetOptions {
                head: true,
                range: Some(GetRange::Bounded(
                    (data.len() as u64 + 1)..(data.len() as u64 + 10),
                )),
                ..GetOptions::default()
            };
            let expected = block_on(inner.get_opts(&path, out_of_bounds.clone())).unwrap_err();
            inner.take_asked();

            let error = block_on(store.get_opts(&path, out_of_bounds)).unwrap_err();
            assert_eq!(
                std::mem::discriminant(&error),
                std::mem::discriminant(&expected),
                "warm={warm}: {error}"
            );
            assert_eq!(inner.take_asked(), [Asked::Head]);
        }

        let plain = block_on(store.head(&path)).unwrap();
        assert_eq!(plain, meta);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_listed_file_is_read_without_a_head() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let data = file_bytes(2 * MIB, 0);
        for name in ["x/1", "x/2", "y/3"] {
            put(inner.as_ref(), &Path::from(name), &data);
        }
        block_on(store.list(Some(&Path::from("x"))).try_collect::<Vec<_>>()).unwrap();
        block_on(store.list_with_delimiter(Some(&Path::from("y")))).unwrap();
        for name in ["x/1", "x/2", "y/3"] {
            let bytes = get_range(&store, &Path::from(name), 10..20);
            assert_eq!(bytes, data.slice(10..20));
            assert_eq!(inner.take_asked(), [bounded(0..MIB)], "{name}");
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn listing_passes_through() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        for name in ["x/1", "x/2", "y/3"] {
            put(inner.as_ref(), &Path::from(name), &file_bytes(10, 0));
        }
        let listed: Vec<_> = block_on(store.list(Some(&Path::from("x"))).try_collect()).unwrap();
        let mut names: Vec<_> = listed
            .iter()
            .map(|meta| meta.location.to_string())
            .collect();
        names.sort();
        assert_eq!(names, ["x/1", "x/2"]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_delayed_list_does_not_resurrect_overwritten_or_deleted_metadata() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let (a, b) = (Path::from("a"), Path::from("b"));
        put(inner.as_ref(), &a, &file_bytes(MIB, 0));
        put(inner.as_ref(), &b, &file_bytes(MIB, 1));
        get_range(&store, &a, 0..10);
        get_range(&store, &b, 0..10);

        let stale_list = store.list(None);
        let new_a = file_bytes(MIB + 7, 2);
        put(&store, &a, &new_a);
        block_on(stale_list.try_collect::<Vec<_>>()).unwrap();
        assert_eq!(get_range(&store, &a, 0..MIB + 7), new_a);

        let stale_offset = store.list_with_offset(None, &a);
        let new_b = file_bytes(MIB + 9, 3);
        put(&store, &b, &new_b);
        block_on(stale_offset.try_collect::<Vec<_>>()).unwrap();
        assert_eq!(get_range(&store, &b, 0..MIB + 9), new_b);

        let stale_before_delete = store.list(None);
        let to_delete = stream::iter([Ok(a.clone())]).boxed();
        block_on(store.delete_stream(to_delete).try_collect::<Vec<_>>()).unwrap();
        block_on(stale_before_delete.try_collect::<Vec<_>>()).unwrap();
        assert!(matches!(
            block_on(store.head(&a)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            block_on(store.get_range(&a, 0..10)),
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn stale_head_and_delimiter_list_do_not_resurrect_after_put() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for via_head in [true, false] {
            let (_dir, store, inner) = t4_caching();
            let path = Path::from("a");
            let new = file_bytes(MIB + 5, 1);
            put(inner.as_ref(), &path, &file_bytes(MIB, 0));

            let (captured, release) = inner.gate_next_meta();
            let (observer, observe_path) = (store.clone(), path.clone());
            let reader = thread::spawn(move || {
                if via_head {
                    let _ = block_on(observer.head(&observe_path)).unwrap();
                } else {
                    block_on(observer.list_with_delimiter(None)).unwrap();
                }
            });

            captured.recv().unwrap();
            put(&store, &path, &new);
            drop(release);
            reader.join().unwrap();

            assert_eq!(
                block_on(store.head(&path)).unwrap(),
                block_on(inner.head(&path)).unwrap()
            );
            assert_eq!(get_range(&store, &path, 0..MIB + 5), new);
        }
    });
}

#[derive(Clone, Debug, PartialEq)]
enum Heard {
    Get {
        bytes: Range<u64>,
        racer: u8,
        phase: &'static str,
    },
    DiskRead {
        drive: u32,
        bytes: u32,
        phase: &'static str,
    },
}

impl Heard {
    fn of(event: &IoEvent<'_>) -> Self {
        let phase = match event.phase() {
            IoPhase::Started => "started",
            IoPhase::Answered { .. } => "answered",
            IoPhase::Finished { .. } => "finished",
            IoPhase::Landed { .. } => "landed",
            IoPhase::Failed { .. } => "failed",
            IoPhase::Cancelled { .. } => "cancelled",
        };
        match event.io() {
            Io::Get { bytes, racer, .. } => Self::Get {
                bytes: bytes.clone(),
                racer: *racer,
                phase,
            },
            Io::DiskRead { drive, bytes } => Self::DiskRead {
                drive: *drive,
                bytes: *bytes,
                phase,
            },
        }
    }
}

#[derive(Clone)]
struct ScriptedReads {
    script: Arc<dyn Fn(&LocatedRead<'_>) -> ReadPlan + Send + Sync>,
    intents: Arc<Mutex<Vec<Option<ReadIntent>>>>,
    heard: Arc<Mutex<Vec<Heard>>>,
}

impl ScriptedReads {
    fn new(script: impl Fn(&LocatedRead<'_>) -> ReadPlan + Send + Sync + 'static) -> Self {
        Self {
            script: Arc::new(script),
            intents: Arc::default(),
            heard: Arc::default(),
        }
    }

    fn one_per_block() -> Self {
        Self::new(|read| {
            ReadPlan::new(
                read.remote_runs()
                    .flatten()
                    .map(|block| PlannedGet::once(block..block + 1))
                    .collect(),
            )
        })
    }

    fn heard(&self) -> Vec<Heard> {
        self.heard.lock().unwrap().clone()
    }
}

impl ReadPolicy for ScriptedReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        self.intents.lock().unwrap().push(read.intent());
        (self.script)(read)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        self.heard.lock().unwrap().push(Heard::of(event));
    }
}

/// Per block placed: its index, the read's intent, and whether the read asked for it.
type RemoteReads = Arc<Mutex<Vec<(u32, Option<ReadIntent>, bool)>>>;

struct RecordingPlacement {
    clock: ClockPolicy,
    admit: Admit,
    remote_reads: RemoteReads,
}

impl PlacementPolicy for RecordingPlacement {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.clock.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.clock.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.remote_reads
            .lock()
            .unwrap()
            .push((read.block().index(), read.intent(), read.asked()));
        self.admit
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        self.clock.on_admit(tier, chunk, block);
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.clock.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.clock.pick_disk_victims(count)
    }
}

fn planned_by(
    reads: &ScriptedReads,
    admit: Admit,
) -> (
    CacheDirectory,
    T4Caching,
    Arc<CountingStore>,
    RemoteReads,
    Bytes,
) {
    let dir = CacheDirectory::new();
    let inner = Arc::new(CountingStore::default());
    let remote_reads = RemoteReads::default();
    let recorded = Arc::clone(&remote_reads);
    let store = dir
        .builder(&inner)
        .with_placement_policy(move |tiers: TierSizes| RecordingPlacement {
            clock: ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks()),
            admit,
            remote_reads: recorded,
        })
        .with_read_policy(reads.clone())
        .build()
        .unwrap();
    let data = file_bytes(3 * MIB, 7);
    put(inner.as_ref(), &Path::from("a"), &data);
    inner.take_asked();
    (dir, store, inner, remote_reads, data)
}

#[cfg(feature = "shuttle")]
#[test]
fn a_read_policy_splits_a_run_into_gets() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::one_per_block();
        let (_dir, store, inner, _, data) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        assert_eq!(get_range(&store, &path, 0..3 * MIB), data);
        assert_eq!(
            inner.take_asked(),
            [
                Asked::Head,
                bounded(0..MIB),
                bounded(MIB..2 * MIB),
                bounded(2 * MIB..3 * MIB)
            ]
        );
        assert_eq!(get_range(&store, &path, 0..3 * MIB), data);
        assert_eq!(inner.take_asked(), [], "every block cached");
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_get_merged_over_a_hit_drops_its_bytes() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| ReadPlan::new(vec![PlannedGet::once(read.blocks())]));
        let (_dir, store, inner, remote_reads, data) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        get_range(&store, &path, MIB..2 * MIB);
        inner.take_asked();
        remote_reads.lock().unwrap().clear();

        assert_eq!(
            get_range(&store, &path, 10..3 * MIB - 10),
            data.slice(10..3 * MIB as usize - 10)
        );
        assert_eq!(inner.take_asked(), [bounded(0..3 * MIB)]);
        assert_eq!(
            *remote_reads.lock().unwrap(),
            [(0, None, true), (2, None, true)],
            "the hit asked about nothing"
        );
        assert_eq!(get_range(&store, &path, 0..3 * MIB), data);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        store
            .cache_store()
            .owned()
            .unwrap()
            .check_at_rest()
            .unwrap();
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_widened_get_caches_past_the_read() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| {
            ReadPlan::new(vec![PlannedGet::once(
                read.blocks().start..read.file_blocks(),
            )])
        });
        let (_dir, store, inner, remote_reads, data) = planned_by(&reads, Admit::Memory);
        let path = Path::from("a");
        assert_eq!(
            get_range(&store, &path, 0..MIB),
            data.slice(0..MIB as usize)
        );
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..3 * MIB)]);
        assert_eq!(
            *remote_reads.lock().unwrap(),
            [(0, None, true), (1, None, false), (2, None, false)]
        );
        assert_eq!(
            get_range(&store, &path, MIB..3 * MIB),
            data.slice(MIB as usize..)
        );
        assert_eq!(inner.take_asked(), [], "the widened blocks were cached");
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn racing_gets_take_the_first_answer() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let three = std::num::NonZeroU8::new(3).unwrap();
        let reads = ScriptedReads::new(move |read| {
            ReadPlan::new(
                read.remote_runs()
                    .map(|run| PlannedGet::new(run, three))
                    .collect(),
            )
        });
        let (_dir, store, _inner, _, data) = planned_by(&reads, Admit::Memory);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
        let get = |racer, phase| Heard::Get {
            bytes: 0..MIB,
            racer,
            phase,
        };
        let heard = reads.heard();
        for racer in 0..3 {
            assert!(heard.contains(&get(racer, "started")), "{heard:?}");
        }
        let ended: Vec<_> = heard
            .iter()
            .filter(|heard| {
                matches!(
                    heard,
                    Heard::Get {
                        phase: "finished" | "cancelled",
                        ..
                    }
                )
            })
            .collect();
        assert_eq!(ended.len(), 3, "each racer ended once: {heard:?}");
        assert_eq!(
            ended
                .iter()
                .filter(|heard| matches!(
                    heard,
                    Heard::Get {
                        phase: "finished",
                        ..
                    }
                ))
                .count(),
            1,
            "one answer taken: {heard:?}"
        );
    });
}

type TestSleep = Box<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

fn raced_late_by(
    inner: &Arc<CountingStore>,
    reads: &ScriptedReads,
    sleep: Option<TestSleep>,
) -> (CacheDirectory, T4Caching, Bytes) {
    let dir = CacheDirectory::new();
    let builder = dir.builder(inner).with_read_policy(reads.clone());
    let builder = match sleep {
        Some(sleep) => builder.with_sleep(sleep),
        None => builder,
    };
    let store = builder.build().unwrap();
    let data = file_bytes(3 * MIB, 7);
    put(inner.as_ref(), &Path::from("a"), &data);
    inner.take_asked();
    (dir, store, data)
}

fn late_racing() -> ScriptedReads {
    ScriptedReads::new(|read| {
        ReadPlan::new(
            read.remote_runs()
                .map(|run| PlannedGet::once(run).with_late_race(Duration::from_millis(1)))
                .collect(),
        )
    })
}

#[cfg(feature = "shuttle")]
#[test]
fn a_straggling_get_is_raced_for_the_rest_of_its_body() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = late_racing();
        let inner = Arc::new(CountingStore::default());
        // The timer is done once the store's stalled body is waited on.
        let stalled = Arc::clone(&inner.stalled);
        let sleep = move |_| {
            let stalled = Arc::clone(&stalled);
            poll_fn(move |cx| {
                if stalled.load(Ordering::Relaxed) {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .boxed()
        };
        let (_dir, store, data) = raced_late_by(&inner, &reads, Some(Box::new(sleep)));
        inner.stall_next_body((MIB / 4) as usize);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
        assert_eq!(
            inner.take_asked(),
            [Asked::Head, bounded(0..MIB), bounded(MIB / 4..MIB)]
        );
        let heard = reads.heard();
        let get = |bytes, racer, phase| Heard::Get {
            bytes,
            racer,
            phase,
        };
        assert!(heard.contains(&get(0..MIB, 0, "cancelled")), "{heard:?}");
        for phase in ["started", "answered", "finished", "landed"] {
            assert!(heard.contains(&get(MIB / 4..MIB, 1, phase)), "{heard:?}");
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_late_race_waits_for_its_timer() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let never = |_| pending().boxed();
        let timers: [Option<TestSleep>; 2] = [None, Some(Box::new(never))];
        for sleep in timers {
            let reads = late_racing();
            let inner = Arc::new(CountingStore::default());
            let (_dir, store, data) = raced_late_by(&inner, &reads, sleep);
            assert_eq!(
                get_range(&store, &Path::from("a"), 0..MIB),
                data.slice(0..MIB as usize)
            );
            assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..MIB)]);
            assert!(
                reads
                    .heard()
                    .iter()
                    .all(|heard| !matches!(heard, Heard::Get { racer: 1, .. })),
                "no late racer"
            );
        }
    });
}

/// The late request may answer while the first waits for memory to land a piece.
#[cfg(feature = "shuttle")]
#[test]
fn a_late_race_won_mid_landing_loses_no_bytes() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = late_racing();
        let inner = Arc::new(CountingStore::default());
        let at_once = |_| std::future::ready(()).boxed();
        let (_dir, store, data) = raced_late_by(&inner, &reads, Some(Box::new(at_once)));
        let filler = file_bytes(4 * MIB, 9);
        put(inner.as_ref(), &Path::from("b"), &filler);
        assert_eq!(get_range(&store, &Path::from("b"), 0..4 * MIB), filler);
        // Memory is full: landing a block first writes another to disk.
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
    });
}

#[cfg(feature = "shuttle")]
#[derive(Clone, Default)]
struct Stage(Arc<AtomicUsize>);

#[cfg(feature = "shuttle")]
impl Stage {
    fn set(&self, step: usize) {
        self.0.store(step, Ordering::Release);
    }

    async fn wait(&self, step: usize) {
        poll_fn(|cx| {
            if self.0.load(Ordering::Acquire) >= step {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn a_mismatched_late_race_body_fails_without_breaking_the_first() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for late_len in [(MIB / 8) as usize, MIB as usize] {
            let reads = late_racing();
            let inner = Arc::new(CountingStore::default());
            let stage = Stage::default();
            let sleep_stage = stage.clone();
            let sleep = move |_| {
                let stage = sleep_stage.clone();
                async move { stage.wait(1).await }.boxed()
            };
            let (_dir, store, data) = raced_late_by(&inner, &reads, Some(Box::new(sleep)));

            let first_stage = stage.clone();
            inner.next_body(move |body| {
                let (q, h) = ((MIB / 4) as usize, (MIB / 2) as usize);
                let steps = [
                    (0, 1, body.slice(..q)),
                    (2, 3, body.slice(q..h)),
                    (4, 4, body.slice(h..)),
                ];
                stream::unfold(steps.into_iter(), move |mut iter| {
                    let stage = first_stage.clone();
                    async move {
                        let (wait, next, piece) = iter.next()?;
                        stage.wait(wait).await;
                        stage.set(next);
                        Some((Ok(piece), iter))
                    }
                })
                .boxed()
            });

            struct AdvanceOnDrop(Stage);
            impl Drop for AdvanceOnDrop {
                fn drop(&mut self) {
                    self.0.set(4);
                }
            }
            let late_stage = stage.clone();
            inner.next_body(move |body| {
                late_stage.set(2);
                let mut piece = body.to_vec();
                piece.resize(late_len, 0xAB);
                let finish = AdvanceOnDrop(late_stage.clone());
                stream::unfold(
                    (Some(Bytes::from(piece)), finish),
                    move |(mut piece, finish)| {
                        let stage = late_stage.clone();
                        async move {
                            stage.wait(3).await;
                            piece.take().map(|bytes| (Ok(bytes), (None, finish)))
                        }
                    },
                )
                .boxed()
            });

            assert_eq!(
                get_range(&store, &Path::from("a"), 0..MIB),
                data.slice(0..MIB as usize)
            );
            assert_eq!(
                inner.take_asked(),
                [Asked::Head, bounded(0..MIB), bounded(MIB / 4..MIB)]
            );
            let heard = reads.heard();
            let get = |bytes, racer, phase| Heard::Get {
                bytes,
                racer,
                phase,
            };
            for phase in ["started", "answered", "failed"] {
                assert!(heard.contains(&get(MIB / 4..MIB, 1, phase)), "{heard:?}");
            }
            for phase in ["finished", "landed"] {
                assert!(!heard.contains(&get(MIB / 4..MIB, 1, phase)), "{heard:?}");
                assert!(heard.contains(&get(0..MIB, 0, phase)), "{heard:?}");
            }
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_get_is_heard_landed_after_it_finished() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, _, data) = planned_by(&reads, Admit::Disk);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
        let phases: Vec<_> = reads
            .heard()
            .into_iter()
            .filter_map(|heard| match heard {
                Heard::Get { phase, .. } => Some(phase),
                Heard::DiskRead { .. } => None,
            })
            .collect();
        assert_eq!(phases, ["started", "answered", "finished", "landed"]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_plan_the_cache_cant_carry_out_fetches_the_runs() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|_| ReadPlan::default());
        let (_dir, store, inner, _, data) = planned_by(&reads, Admit::Memory);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..2 * MIB),
            data.slice(0..2 * MIB as usize)
        );
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..2 * MIB)]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn the_callers_intent_reaches_both_policies() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, remote_reads, data) = planned_by(&reads, Admit::Memory);
        let mut options = GetOptions {
            range: Some(GetRange::Bounded(0..MIB)),
            ..GetOptions::default()
        };
        options.extensions.insert(ReadIntent::Latency);
        let bytes = block_on(async {
            store
                .get_opts(&Path::from("a"), options)
                .await?
                .bytes()
                .await
        });
        assert_eq!(bytes.unwrap(), data.slice(0..MIB as usize));
        assert_eq!(*reads.intents.lock().unwrap(), [Some(ReadIntent::Latency)]);
        assert_eq!(
            *remote_reads.lock().unwrap(),
            [(0, Some(ReadIntent::Latency), true)]
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn the_read_policy_hears_reads_from_disk() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, _, data) = planned_by(&reads, Admit::Disk);
        let path = Path::from("a");
        get_range(&store, &path, 0..MIB);
        reads.heard.lock().unwrap().clear();

        assert_eq!(
            get_range(&store, &path, 0..MIB),
            data.slice(0..MIB as usize)
        );
        let read = |phase| Heard::DiskRead {
            drive: 0,
            bytes: MIB as u32,
            phase,
        };
        assert_eq!(reads.heard(), [read("started"), read("finished")]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_reads_gets_go_out_before_its_disk_reads_are_waited_on() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, _, data) = planned_by(&reads, Admit::Disk);
        let path = Path::from("a");
        get_range(&store, &path, 0..MIB);
        reads.heard.lock().unwrap().clear();

        assert_eq!(
            get_range(&store, &path, 0..2 * MIB),
            data.slice(0..2 * MIB as usize)
        );
        let heard = reads.heard();
        let at = |wanted: &Heard| heard.iter().position(|heard| heard == wanted).unwrap();
        let get_started = at(&Heard::Get {
            bytes: MIB..2 * MIB,
            racer: 0,
            phase: "started",
        });
        let disk_read_finished = at(&Heard::DiskRead {
            drive: 0,
            bytes: MIB as u32,
            phase: "finished",
        });
        assert!(get_started < disk_read_finished, "{heard:?}");
    });
}

/// `most` a second over GETs of a second caps the bytes in flight at `most`.
fn capped(
    inner: &Arc<CountingStore>,
    most: u64,
    merged_up_to: u64,
) -> (CacheDirectory, T4Caching, Bytes) {
    let dir = CacheDirectory::new();
    let store = dir
        .builder(inner)
        .with_memory_capacity(8 * MIB)
        .with_network_rate(most, Duration::from_secs(1))
        .with_waiting_gets_merged(merged_up_to)
        .build()
        .unwrap();
    let path = Path::from("a");
    let data = file_bytes(6 * MIB, 5);
    put(inner.as_ref(), &path, &data);
    block_on(store.head(&path)).unwrap();
    inner.take_asked();
    (dir, store, data)
}

fn read_at_once(store: &T4Caching, data: &Bytes, ranges: &[Range<u64>]) {
    let path = Path::from("a");
    let reads = block_on(join_all(
        ranges
            .iter()
            .map(|range| store.get_range(&path, range.clone())),
    ));
    for (read, range) in reads.into_iter().zip(ranges) {
        assert_eq!(
            read.unwrap(),
            data.slice(range.start as usize..range.end as usize)
        );
    }
}

fn block_start(block: u64) -> Range<u64> {
    block * MIB..block * MIB + 10
}

#[cfg(feature = "shuttle")]
#[test]
fn gets_past_the_cap_wait_for_a_place() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for (most, out) in [(MIB, 1), (8 * MIB, 3)] {
            let inner = Arc::new(CountingStore::default());
            let (_dir, store, data) = capped(&inner, most, 0);
            inner.answer_gets_late(true);
            read_at_once(
                &store,
                &data,
                &[block_start(0), block_start(2), block_start(4)],
            );
            assert_eq!(
                inner.take_asked(),
                [
                    bounded(0..MIB),
                    bounded(2 * MIB..3 * MIB),
                    bounded(4 * MIB..5 * MIB)
                ]
            );
            assert_eq!(inner.most_gets_out(), out, "at most {most}");
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn waiting_gets_of_adjacent_blocks_go_as_one() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let inner = Arc::new(CountingStore::default());
        let (_dir, store, data) = capped(&inner, 3 * MIB, 4 * MIB);
        inner.answer_gets_late(true);
        let ranges = [
            3 * MIB..6 * MIB,
            block_start(1),
            block_start(0),
            block_start(2),
        ];
        read_at_once(&store, &data, &ranges);
        assert_eq!(
            inner.take_asked(),
            [bounded(3 * MIB..6 * MIB), bounded(0..3 * MIB)]
        );
        read_at_once(
            &store,
            &data,
            &[block_start(0), block_start(1), block_start(2)],
        );
        assert_eq!(inner.take_asked(), [], "each block cached");
    });
}

/// A straggler's race mustn't wait behind the straggler.
#[cfg(feature = "shuttle")]
#[test]
fn a_late_race_goes_beside_the_cap() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = late_racing();
        let inner = Arc::new(CountingStore::default());
        let stalled = Arc::clone(&inner.stalled);
        let sleep = move |_| {
            let stalled = Arc::clone(&stalled);
            poll_fn(move |cx| {
                if stalled.load(Ordering::Relaxed) {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .boxed()
        };
        let dir = CacheDirectory::new();
        let store = dir
            .builder(&inner)
            .with_read_policy(reads)
            .with_sleep(sleep)
            .with_network_rate(MIB, Duration::from_secs(1))
            .build()
            .unwrap();
        let data = file_bytes(3 * MIB, 7);
        put(inner.as_ref(), &Path::from("a"), &data);
        inner.take_asked();
        inner.stall_next_body((MIB / 4) as usize);
        assert_eq!(
            get_range(&store, &Path::from("a"), 0..MIB),
            data.slice(0..MIB as usize)
        );
        assert_eq!(
            inner.take_asked(),
            [Asked::Head, bounded(0..MIB), bounded(MIB / 4..MIB)]
        );
    });
}

fn agrees_with_its_offset(bytes: &Bytes, offset: u64) -> bool {
    bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64 == offset % crate::PAGE_SIZE_U64
}

#[cfg(feature = "shuttle")]
#[test]
fn an_opened_file_reads_through_the_cache() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(file.meta().size, 2 * MIB);
        assert_eq!(inner.take_asked(), [Asked::Head]);
        let bytes = block_on(file.read(10..MIB + 10, None)).unwrap();
        assert_eq!(bytes, data.slice(10..MIB as usize + 10));
        assert_eq!(inner.take_asked(), [bounded(0..2 * MIB)]);
        let bytes = block_on(file.read(5..2 * MIB, None)).unwrap();
        assert_eq!(bytes, data.slice(5..));
        assert_eq!(get_range(&store, &path, 5..15), data.slice(5..15));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        let bytes = block_on(file.read(MIB..10 * MIB, None)).unwrap();
        assert_eq!(bytes, data.slice(MIB as usize..));
        assert!(block_on(file.read(3 * MIB..3 * MIB + 1, None)).is_err());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_listed_file_opens_without_a_head() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);
        let listed = block_on(inner.head(&path)).unwrap();
        inner.take_asked();

        let file = store.open_listed(listed);
        assert_eq!(
            block_on(file.read(10..20, None)).unwrap(),
            data.slice(10..20)
        );
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
        assert_eq!(
            get_range(&store, &path, MIB..MIB + 1),
            data.slice(MIB as usize..MIB as usize + 1)
        );
        assert_eq!(inner.take_asked(), [bounded(MIB..2 * MIB)]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn an_opened_files_bytes_agree_with_their_offsets() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let size = 3 * MIB + 7;
        let data = file_bytes(size, 0);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        for _ in 0..2 {
            for range in [0..1, 100..MIB + 100, 4095..4097, 3 * MIB + 3..size] {
                let bytes = block_on(file.read(range.clone(), None)).unwrap();
                assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
                assert!(agrees_with_its_offset(&bytes, range.start), "{range:?}");
            }
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_file_with_no_e_tag_is_read_from_the_store_aligned() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);
        let listed = ObjectMeta {
            e_tag: None,
            ..block_on(inner.head(&path)).unwrap()
        };
        inner.take_asked();

        let file = store.open_listed(listed);
        for _ in 0..2 {
            let bytes = block_on(file.read(4097..MIB + 3, None)).unwrap();
            assert_eq!(bytes, data.slice(4097..MIB as usize + 3));
            assert!(agrees_with_its_offset(&bytes, 4097));
            assert_eq!(inner.take_asked(), [bounded(4097..MIB + 3)]);
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn an_opened_file_changed_since_fails_to_read() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let old = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &old);
        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(block_on(file.read(0..10, None)).unwrap(), old.slice(0..10));

        put(inner.as_ref(), &path, &file_bytes(2 * MIB, 1));
        // Block 1 is remote: its fetch, on the old e_tag, finds the new file.
        let error = block_on(file.read(MIB..MIB + 10, None)).unwrap_err();
        assert!(
            matches!(error, object_store::Error::Precondition { .. }),
            "{error}"
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn an_opened_files_intent_reaches_both_policies() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, remote_reads, data) = planned_by(&reads, Admit::Memory);
        let file = block_on(store.open(&Path::from("a"))).unwrap();
        let bytes = block_on(file.read(0..MIB, Some(ReadIntent::Latency))).unwrap();
        assert_eq!(bytes, data.slice(0..MIB as usize));
        assert_eq!(*reads.intents.lock().unwrap(), [Some(ReadIntent::Latency)]);
        assert_eq!(
            *remote_reads.lock().unwrap(),
            [(0, Some(ReadIntent::Latency), true)]
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn the_default_read_policy_sends_one_get_for_cold_parquet_and_vortex_tails() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        // Yield once on each GET so any duplicate racer gets polled and counted.
        inner.answer_gets_late(true);
        let size = 3 * MIB + MIB / 2;
        let data = file_bytes(size, 11);

        for name in ["data/tail.parquet", "data/tail.vortex"] {
            let path = Path::from(name);
            put(inner.as_ref(), &path, &data);
            inner.take_asked();
            let tail = size - 100..size;
            assert_eq!(
                get_range(&store, &path, tail.clone()),
                data.slice(tail.start as usize..tail.end as usize)
            );
            assert_eq!(
                inner.take_asked(),
                [Asked::Head, bounded(3 * MIB..size)],
                "cold tail on {name} sends one GET, not a duplicate race"
            );
        }

        for name in ["data/whole.parquet", "data/whole.vortex"] {
            let path = Path::from(name);
            put(inner.as_ref(), &path, &data);
            inner.take_asked();
            assert_eq!(get_range(&store, &path, 0..size), data);
            assert_eq!(
                inner.take_asked(),
                [Asked::Head, bounded(0..size)],
                "cold run crossing file_size - 2 MiB on {name} stays one GET without splitting"
            );
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn racing_footers_races_cold_tails_when_opted_in() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        inner.answer_gets_late(true);
        let two = std::num::NonZeroU8::new(2).unwrap();
        let store = dir
            .builder(&inner)
            .with_read_policy(FetchRuns::racing_footers(two))
            .build()
            .unwrap();
        let size = 3 * MIB + MIB / 2;
        let data = file_bytes(size, 13);
        let tail = size - 100..size;

        for (name, intent, expected_gets) in [
            ("data/normal.parquet", None, 2),
            ("data/normal.vortex", None, 2),
            ("data/latency.vortex", Some(ReadIntent::Latency), 2),
            ("data/throughput.parquet", Some(ReadIntent::Throughput), 1),
            ("data/warm.vortex", Some(ReadIntent::Warm), 1),
        ] {
            let path = Path::from(name);
            put(inner.as_ref(), &path, &data);
            inner.take_asked();
            let file = block_on(store.open(&path)).unwrap();
            let bytes = block_on(file.read(tail.clone(), intent)).unwrap();
            assert_eq!(bytes, data.slice(tail.start as usize..tail.end as usize));
            let mut expected = vec![Asked::Head];
            expected.resize(1 + expected_gets, bounded(3 * MIB..size));
            assert_eq!(
                inner.take_asked(),
                expected,
                "{name} with {intent:?} sends {expected_gets} GET(s)"
            );
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn warm_single_chunk_file_handle_read_is_zero_copy_and_aligned() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("hot");
        let size = 2 * MIB + 100;
        let data = file_bytes(size, 0);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        // Warm blocks 0 and 1 into RAM.
        let cold = block_on(file.read(0..2 * MIB, None)).unwrap();
        assert_eq!(cold, data.slice(..2 * MIB as usize));
        drop(cold);
        inner.take_asked();

        let cache_store = store.cache_store();
        let owned = cache_store.owned().unwrap();
        for range in [0..4096, 100..4200, 4095..4097, MIB + 3..MIB + 4099] {
            let bytes = block_on(file.read(range.clone(), None)).unwrap();
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
            assert!(agrees_with_its_offset(&bytes, range.start), "{range:?}");
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());
            // The returned slice pins a resident chunk in memory rather than copying.
            let held = owned
                .check_at_rest()
                .expect_err("zero-copy Bytes holds chunk pin until dropped");
            assert!(
                held.contains("memory") && held.contains("is held"),
                "{held}"
            );
            drop(bytes);
            owned.check_at_rest().unwrap();
        }

        // Warm multi-chunk and mixed RAM + remote reads also preserve 4 KiB offset alignment.
        for range in [100..MIB + 50, MIB + 13..size] {
            let bytes = block_on(file.read(range.clone(), None)).unwrap();
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
            assert!(agrees_with_its_offset(&bytes, range.start), "{range:?}");
            drop(bytes);
            owned.check_at_rest().unwrap();
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_scan_larger_than_memory_hits_disk_on_the_second_pass() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(8 * MIB)
            .with_disk_file(dir.path().join("cache"), 24 * MIB)
            .with_log_file(dir.path().join("cache.log"))
            .build()
            .unwrap();
        let path = Path::from("scan.parquet");
        let size = 12 * MIB;
        let data = file_bytes(size, 5);
        put(inner.as_ref(), &path, &data);

        assert_eq!(get_range(&store, &path, 0..size), data);
        assert!(
            !inner.take_asked().is_empty(),
            "first pass fetched from remote"
        );

        assert_eq!(get_range(&store, &path, 0..size), data);
        assert_eq!(
            inner.take_asked(),
            Vec::<Asked>::new(),
            "second pass hits memory and disk with zero remote GETs"
        );
        store
            .cache_store()
            .owned()
            .unwrap()
            .check_at_rest()
            .unwrap();
    });
}

struct ScriptedPlacement<F> {
    clock: ClockPolicy,
    decide: F,
}

impl<F: Fn(&BlockRead<'_>) -> Admit + Send + Sync> ScriptedPlacement<F> {
    fn new(tiers: TierSizes, decide: F) -> Self {
        Self {
            clock: ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks()),
            decide,
        }
    }
}

impl<F: Fn(&BlockRead<'_>) -> Admit + Send + Sync> PlacementPolicy for ScriptedPlacement<F> {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.clock.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.clock.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        (self.decide)(read)
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        self.clock.on_admit(tier, chunk, block);
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.clock.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.clock.pick_disk_victims(count)
    }
}

#[cfg(feature = "shuttle")]
#[test]
fn try_read_memory_returns_none_on_cold_miss_without_io() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let store = dir
            .builder(&inner)
            .with_read_policy(reads.clone())
            .build()
            .unwrap();
        let path = Path::from("cold");
        let data = file_bytes(2 * MIB, 11);
        put(inner.as_ref(), &path, &data);
        let listed = block_on(inner.head(&path)).unwrap();
        inner.take_asked();

        let file = store.open_listed(listed);
        assert_eq!(file.try_read_memory(10..200), None);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new(), "no network I/O");
        assert_eq!(reads.heard(), Vec::<Heard>::new(), "no disk or GET I/O");
        assert_eq!(
            block_on(store.known_size(&path)),
            None,
            "path table untouched on cold probe"
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn try_read_memory_serves_single_and_multi_block_ram_hits_aligned() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let store = dir
            .builder(&inner)
            .with_read_policy(reads.clone())
            .build()
            .unwrap();
        let path = Path::from("warm");
        let size = 3 * MIB + 700;
        let data = file_bytes(size, 12);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(block_on(file.read(0..size, None)).unwrap(), data);
        inner.take_asked();
        reads.heard.lock().unwrap().clear();

        let cache_store = store.cache_store();
        let owned = cache_store.owned().unwrap();
        for range in [
            0..1,
            100..500,
            4095..4097,
            MIB + 17..MIB + 4200,
            100..2 * MIB + 50,
            3 * MIB + 3..size,
        ] {
            let bytes = file
                .try_read_memory(range.clone())
                .unwrap_or_else(|| panic!("expected RAM hit for {range:?}"));
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
            assert!(agrees_with_its_offset(&bytes, range.start), "{range:?}");
            let single_block = range.start / MIB == (range.end - 1) / MIB;
            if single_block {
                let held = owned
                    .check_at_rest()
                    .expect_err("single-block try_read_memory pins chunk zero-copy until dropped");
                assert!(
                    held.contains("memory") && held.contains("is held"),
                    "{held}"
                );
            } else {
                owned.check_at_rest().unwrap();
            }
            drop(bytes);
            owned.check_at_rest().unwrap();
        }
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        assert_eq!(reads.heard(), Vec::<Heard>::new());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn try_read_memory_returns_none_for_partial_ram_and_disk_resident_blocks() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| match read.block().index() {
                    0 => Admit::Memory,
                    1 => Admit::Disk,
                    _ => Admit::Memory,
                })
            })
            .with_read_policy(reads.clone())
            .build()
            .unwrap();
        let path = Path::from("tiers");
        let data = file_bytes(3 * MIB, 13);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(
            block_on(file.read(0..2 * MIB, None)).unwrap(),
            data.slice(0..2 * MIB as usize)
        );
        store.cache_store().owned().unwrap().wait_for_disk_writes();
        inner.take_asked();
        reads.heard.lock().unwrap().clear();

        // Block 0 is in RAM: hits synchronously.
        let hit = file.try_read_memory(10..200).unwrap();
        assert_eq!(hit, data.slice(10..200));
        assert!(agrees_with_its_offset(&hit, 10));

        // Block 1 is on disk: must return None with 0 disk reads and 0 GETs.
        assert_eq!(file.try_read_memory(MIB + 10..MIB + 200), None);
        // Spanning RAM block 0 + disk block 1: must return None with 0 I/O.
        assert_eq!(file.try_read_memory(MIB - 10..MIB + 10), None);
        // Cold block 2: must return None with 0 I/O.
        assert_eq!(file.try_read_memory(2 * MIB..2 * MIB + 10), None);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        assert_eq!(reads.heard(), Vec::<Heard>::new());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn try_read_memory_handles_missing_etag_clamping_and_invalid_ranges() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("edges");
        let data = file_bytes(2 * MIB, 14);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(block_on(file.read(0..2 * MIB, None)).unwrap(), data);
        inner.take_asked();

        // Clamped past EOF matches FileHandle::read.
        let clamped = file.try_read_memory(MIB + 5..10 * MIB).unwrap();
        assert_eq!(clamped, data.slice(MIB as usize + 5..));
        assert!(agrees_with_its_offset(&clamped, MIB + 5));

        // Invalid / out-of-bounds / empty ranges return Err on FileHandle::read and None here.
        #[allow(clippy::reversed_empty_ranges)]
        for range in [20..10, 10..10, 0..0, 2 * MIB..2 * MIB + 1, 3 * MIB..4 * MIB] {
            assert!(
                block_on(file.read(range.clone(), None)).is_err(),
                "{range:?}"
            );
            assert_eq!(file.try_read_memory(range.clone()), None, "{range:?}");
        }
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Missing e_tag always returns None without touching the store.
        let no_etag_path = Path::from("no_etag");
        put(inner.as_ref(), &no_etag_path, &data);
        let no_etag = ObjectMeta {
            e_tag: None,
            ..block_on(inner.head(&no_etag_path)).unwrap()
        };
        inner.take_asked();
        let uncacheable = store.open_listed(no_etag);
        assert_eq!(uncacheable.try_read_memory(0..10), None);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bypass_fetches_exact_range_without_widening_or_caching() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass))
            .build()
            .unwrap();
        let path = Path::from("vectors.vortex");
        let size = 2 * MIB + 300;
        let data = file_bytes(size, 15);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        for range in [
            100..5000,
            MIB - 500..MIB + 500,
            2 * MIB + 50..2 * MIB + 200,
            4095..4097,
        ] {
            let bytes = block_on(file.read(range.clone(), None)).unwrap();
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
            assert!(agrees_with_its_offset(&bytes, range.start), "{range:?}");
            assert_eq!(inner.take_asked(), [bounded(range.clone())], "{range:?}");
            assert_eq!(
                file.try_read_memory(range.clone()),
                None,
                "bypassed bytes are not cached"
            );
        }
        let cache_store = store.cache_store();
        assert_eq!(cache_store.owned().unwrap().check_at_rest().unwrap(), []);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bypass_serves_warm_ram_and_disk_hits_without_remote_gets() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| {
                    let len = read.read().end - read.read().start;
                    if len <= 4096 {
                        Admit::Bypass
                    } else if read.block().index() == 0 {
                        Admit::Memory
                    } else {
                        Admit::Disk
                    }
                })
            })
            .build()
            .unwrap();
        let path = Path::from("hybrid");
        let data = file_bytes(3 * MIB, 16);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();

        // Warm block 0 (RAM) and block 1 (Disk); leave block 2 cold.
        assert_eq!(
            block_on(file.read(0..2 * MIB, None)).unwrap(),
            data.slice(0..2 * MIB as usize)
        );
        store.cache_store().owned().unwrap().wait_for_disk_writes();
        inner.take_asked();

        // Small point reads on block 0 (RAM) and block 1 (Disk) hit cache: 0 GETs.
        let ram_hit = block_on(file.read(123..500, None)).unwrap();
        assert_eq!(ram_hit, data.slice(123..500));
        assert!(agrees_with_its_offset(&ram_hit, 123));

        let disk_hit = block_on(file.read(MIB + 77..MIB + 400, None)).unwrap();
        assert_eq!(disk_hit, data.slice(MIB as usize + 77..MIB as usize + 400));
        assert!(agrees_with_its_offset(&disk_hit, MIB + 77));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Small point read on cold block 2 bypasses with exact range.
        let cold = block_on(file.read(2 * MIB + 100..2 * MIB + 500, None)).unwrap();
        assert_eq!(
            cold,
            data.slice(2 * MIB as usize + 100..2 * MIB as usize + 500)
        );
        assert!(agrees_with_its_offset(&cold, 2 * MIB + 100));
        assert_eq!(inner.take_asked(), [bounded(2 * MIB + 100..2 * MIB + 500)]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bypass_coalesces_with_in_flight_block_fetch() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| {
                    if read.read().end - read.read().start <= 4096 {
                        Admit::Bypass
                    } else {
                        Admit::Memory
                    }
                })
            })
            .build()
            .unwrap();
        let path = Path::from("coalesce");
        let data = file_bytes(MIB, 17);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        inner.answer_gets_late(true);
        // First read starts a caching 1 MiB fetch; second read would bypass on cold miss,
        // but must coalesce with the in-flight 1 MiB fetch instead of issuing a second GET.
        let (caching, point) = block_on(join(file.read(0..MIB, None), file.read(500..1500, None)));
        assert_eq!(caching.unwrap(), data);
        let point = point.unwrap();
        assert_eq!(point, data.slice(500..1500));
        assert!(agrees_with_its_offset(&point, 500));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bypass_does_not_claim_in_flight_block_slot() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| {
                    if read.read().end - read.read().start <= 4096 {
                        Admit::Bypass
                    } else {
                        Admit::Memory
                    }
                })
            })
            .build()
            .unwrap();
        let path = Path::from("no_claim");
        let data = file_bytes(MIB, 18);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        // Gate the bypass GET so it stays in flight while a caching read runs for the same block.
        let (entered, open) = inner.gate_next_get_signaled();
        let bypass_file = file.clone();
        let (bypass_done, bypass_rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = bypass_done.send(block_on(bypass_file.read(100..500, None)).unwrap());
        });
        entered.recv().unwrap();

        // Caching read must NOT block on the bypassed read: no in-flight slot was claimed.
        let cached = block_on(file.read(0..MIB, None)).unwrap();
        assert_eq!(cached, data);
        assert_eq!(store.cache_store().owned().unwrap().waiting_reads(), 0);

        drop(open);
        let bypassed = bypass_rx.recv().unwrap();
        assert_eq!(bypassed, data.slice(100..500));
        assert!(agrees_with_its_offset(&bypassed, 100));
        assert_eq!(inner.take_asked(), [bounded(100..500), bounded(0..MIB)]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bypass_handles_mixed_cached_remote_and_exact_ranges_aligned() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| match read.block().index() {
                    0 | 3 => Admit::Bypass,
                    _ => Admit::Memory,
                })
            })
            .build()
            .unwrap();
        let path = Path::from("mixed");
        let data = file_bytes(4 * MIB, 19);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();

        // Warm block 1 in RAM; leave blocks 0 (Bypass), 2 (Memory), 3 (Bypass) cold.
        assert_eq!(
            block_on(file.read(MIB..2 * MIB, None)).unwrap(),
            data.slice(MIB as usize..2 * MIB as usize)
        );
        inner.take_asked();

        let range = 500..3 * MIB + 700;
        let bytes = block_on(file.read(range.clone(), None)).unwrap();
        assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
        assert!(agrees_with_its_offset(&bytes, range.start));

        let mut asked = inner.take_asked();
        asked.sort_by_key(|item| format!("{item:?}"));
        let mut expected = vec![
            bounded(500..MIB),
            bounded(2 * MIB..3 * MIB),
            bounded(3 * MIB..3 * MIB + 700),
        ];
        expected.sort_by_key(|item| format!("{item:?}"));
        assert_eq!(asked, expected);

        // Block 2 was cached in RAM; blocks 0 and 3 were bypassed and not cached.
        assert!(file.try_read_memory(2 * MIB..2 * MIB + 64).is_some());
        assert_eq!(file.try_read_memory(500..600), None);
        assert_eq!(file.try_read_memory(3 * MIB..3 * MIB + 64), None);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bypass_invalidates_known_files_on_precondition_and_not_found() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass))
            .build()
            .unwrap();
        let path = Path::from("changing.vortex");
        let v1 = file_bytes(2 * MIB, 20);
        put(inner.as_ref(), &path, &v1);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(
            block_on(file.read(100..500, None)).unwrap(),
            v1.slice(100..500)
        );
        inner.take_asked();

        // Overwrite behind the cache -> Precondition invalidates KnownFiles.
        let v2 = file_bytes(2 * MIB, 21);
        put(inner.as_ref(), &path, &v2);
        let err = block_on(file.read(100..500, None)).unwrap_err();
        assert!(
            matches!(err, object_store::Error::Precondition { .. }),
            "{err}"
        );
        inner.take_asked();

        // Next open HEADs and sees v2.
        let file_v2 = block_on(store.open(&path)).unwrap();
        assert_eq!(
            block_on(file_v2.read(100..500, None)).unwrap(),
            v2.slice(100..500)
        );
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(100..500)]);

        // Delete behind the cache -> NotFound invalidates KnownFiles.
        block_on(inner.delete(&path)).unwrap();
        let err = block_on(file_v2.read(100..500, None)).unwrap_err();
        assert!(matches!(err, object_store::Error::NotFound { .. }), "{err}");
        assert_eq!(inner.take_asked(), [bounded(100..500)]);

        // Re-create behind the cache -> next open HEADs v3 instead of using stale KnownFiles.
        let v3 = file_bytes(2 * MIB, 22);
        put(inner.as_ref(), &path, &v3);
        let file_v3 = block_on(store.open(&path)).unwrap();
        assert_eq!(
            block_on(file_v3.read(100..500, None)).unwrap(),
            v3.slice(100..500)
        );
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(100..500)]);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn clock_policy_with_bypass_below_routes_small_cold_reads_exact_and_caches_warm_or_large() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks())
                    .with_bypass_below(64 * 1024)
            })
            .build()
            .unwrap();
        let path = Path::from("vectors");
        let data = file_bytes(2 * MIB, 23);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        // Small cold read bypasses with exact byte range.
        let point = block_on(file.read(128..1024, None)).unwrap();
        assert_eq!(point, data.slice(128..1024));
        assert!(agrees_with_its_offset(&point, 128));
        assert_eq!(inner.take_asked(), [bounded(128..1024)]);
        assert_eq!(file.try_read_memory(128..1024), None);

        // Small read marked Warm caches block 0 in RAM.
        let warmed = block_on(file.read(128..1024, Some(ReadIntent::Warm))).unwrap();
        assert_eq!(warmed, data.slice(128..1024));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);

        // Subsequent small read on block 0 hits RAM synchronously and asynchronously.
        let ram_probe = file.try_read_memory(256..512).unwrap();
        assert_eq!(ram_probe, data.slice(256..512));
        assert!(agrees_with_its_offset(&ram_probe, 256));
        assert_eq!(
            block_on(file.read(256..512, None)).unwrap(),
            data.slice(256..512)
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Read at or above threshold caches block 1 in RAM.
        let large = block_on(file.read(MIB..MIB + 64 * 1024, None)).unwrap();
        assert_eq!(large, data.slice(MIB as usize..MIB as usize + 64 * 1024));
        assert_eq!(inner.take_asked(), [bounded(MIB..2 * MIB)]);
        assert!(file.try_read_memory(MIB + 10..MIB + 50).is_some());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bypass_rejects_read_policy_plan_overlapping_bypassed_block() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        // Widens/merges across the whole read, including bypassed block 0.
        let widening =
            ScriptedReads::new(|read| ReadPlan::new(vec![PlannedGet::once(read.blocks())]));
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| match read.block().index() {
                    0 => Admit::Bypass,
                    _ => Admit::Memory,
                })
            })
            .with_read_policy(widening)
            .build()
            .unwrap();
        let path = Path::from("overlap_plan");
        let data = file_bytes(2 * MIB, 24);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        let range = 500..2 * MIB;
        let bytes = block_on(file.read(range.clone(), None)).unwrap();
        assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
        assert!(agrees_with_its_offset(&bytes, range.start));

        // The overlapping 0..2 plan is rejected; fallback fetches only block 1 whole alongside
        // block 0's exact bypass GET.
        let mut asked = inner.take_asked();
        asked.sort_by_key(|item| format!("{item:?}"));
        let mut expected = vec![bounded(500..MIB), bounded(MIB..2 * MIB)];
        expected.sort_by_key(|item| format!("{item:?}"));
        assert_eq!(asked, expected);

        assert_eq!(file.try_read_memory(500..600), None);
        assert!(file.try_read_memory(MIB..MIB + 64).is_some());
    });
}

#[test]
fn an_unobserved_disk_truncation_and_size_restore_refetches_remote_bytes() {
    let data = Bytes::from(vec![0x77u8; MIB as usize]);
    crate::io::test_schedule::TestSchedule::check(move || {
        for direct_io in [false, true] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let cache_path = dir.path().join("cache");
            let store = dir
                .holding(T4Caching::builder(
                    Arc::clone(&inner) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(MIB)
                .with_disk_file(&cache_path, 2 * MIB)
                .with_direct_io(direct_io)
                .with_placement_policy(|tiers: TierSizes| {
                    FixedPlacementPolicy::new(tiers, Admit::Disk)
                })
                .build()
                .unwrap();

            let path = Path::from("block_77");
            put(inner.as_ref(), &path, &data);

            // 1. Cache the 1 MiB `0x77` block on disk and confirm a normal disk hit issues 0 GETs.
            assert_eq!(get_range(&store, &path, 0..MIB), data);
            inner.take_asked();
            assert_eq!(get_range(&store, &path, 0..MIB), data);
            assert!(
                inner.take_asked().is_empty(),
                "direct_io={direct_io}: warm disk hit issued no remote GET"
            );

            // 2. Truncate the cache file to its owner page and immediately restore its original
            // length before any other cache operation observes the shortened file.
            let cache_file = dir.open_existing(&cache_path, true).unwrap();
            let original_len = cache_file.size().unwrap();
            cache_file.set_size(crate::PAGE_SIZE_U64).unwrap();
            cache_file.set_size(original_len).unwrap();
            drop(cache_file);

            // 3. Reading the block must detect the destroyed guard stamp, refetch from remote,
            // and return 1,048,576 bytes of `0x77` instead of zeros.
            let read = get_range(&store, &path, 0..MIB);
            assert_eq!(
                inner.take_asked(),
                [bounded(0..MIB)],
                "direct_io={direct_io}: refetched from remote after unobserved truncate+restore"
            );
            assert_eq!(
                read, data,
                "direct_io={direct_io}: returned exact 0x77 bytes, never zeros"
            );
        }
    });
}

#[test]
fn builder_rejects_zero_max_log_bytes_and_formats_debug() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let builder = dir.builder(&inner).with_max_log_bytes(0);
        let debug = format!("{builder:?}");
        assert!(
            debug.contains("max_log_bytes: 0"),
            "Debug output should include max_log_bytes: {debug}"
        );
        let error = builder.build().unwrap_err();
        assert!(
            matches!(
                error,
                crate::Error::InvalidArgument("max log bytes must be > 0")
            ),
            "unexpected error: {error}"
        );
    });
}

#[test]
fn online_log_compaction_bounds_log_and_recovers_warm() {
    const OBJECTS: usize = 72;
    const MAX_LOG_BYTES: u64 = 4096;
    let payloads: Vec<Bytes> = (0..OBJECTS)
        .map(|i| {
            let mut bytes = vec![((i * 29 + 7) % 251) as u8; MIB as usize];
            bytes[0..8].copy_from_slice(&(i as u64).to_le_bytes());
            Bytes::from(bytes)
        })
        .collect();
    let paths: Vec<Path> = (0..OBJECTS)
        .map(|i| {
            Path::from(format!(
                "online-compact/partition-0000/object-{i:04}-padding-for-log-records.parquet"
            ))
        })
        .collect();

    crate::io::test_schedule::TestSchedule::check(move || {
        for abandon_on_restart in [false, true] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let mut metas = Vec::with_capacity(OBJECTS);
            for i in 0..OBJECTS {
                put(inner.as_ref(), &paths[i], &payloads[i]);
                metas.push(block_on(inner.head(&paths[i])).unwrap());
            }
            let open = || {
                dir.holding(T4Caching::builder(
                    Arc::clone(&inner) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(2 * MIB)
                .with_disk_file(dir.path().join("cache"), 4 * MIB)
                .with_log_file(dir.log())
                .with_max_log_bytes(MAX_LOG_BYTES)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
            };

            let cache = open();
            let mut prev_len = dir.file_len(&dir.log());
            let mut max_len = prev_len;
            let mut compactions = 0usize;
            for i in 0..OBJECTS {
                let bytes =
                    block_on(cache.open_listed(metas[i].clone()).read(0..MIB, None)).unwrap();
                cache.cache_store().owned().unwrap().wait_for_disk_writes();
                assert_eq!(bytes, payloads[i]);

                let len = dir.file_len(&dir.log());
                if len < prev_len {
                    compactions += 1;
                }
                max_len = max_len.max(len);
                prev_len = len;
            }
            assert!(
                compactions >= 2,
                "expected multiple online compactions, saw {compactions}"
            );
            assert!(
                max_len <= MAX_LOG_BYTES + 2048,
                "log size {max_len} exceeded bound near base_bytes + {MAX_LOG_BYTES}"
            );

            // On simulated kill, the last batch's Add may still be pending if it did not itself
            // trigger compaction, whereas the 3 earlier resident blocks' Adds were already flushed.
            if abandon_on_restart {
                cache.cache_store().owned().unwrap().abandon_persistence();
            }
            drop(cache);
            inner.take_asked();

            let restarted = open();
            let recovered: Vec<usize> = (0..OBJECTS)
                .filter(|&i| block_on(restarted.known_size(&paths[i])).is_some())
                .collect();
            let expected_min = if abandon_on_restart { 3 } else { 4 };
            assert!(
                recovered.len() >= expected_min,
                "abandon={abandon_on_restart}: expected at least {expected_min} warm blocks, got {}",
                recovered.len()
            );
            for i in recovered {
                let bytes =
                    block_on(restarted.open_listed(metas[i].clone()).read(0..MIB, None)).unwrap();
                restarted
                    .cache_store()
                    .owned()
                    .unwrap()
                    .wait_for_disk_writes();
                assert_eq!(bytes, payloads[i]);
            }
            assert_eq!(
                inner.take_asked(),
                [],
                "abandon={abandon_on_restart}: resident disk blocks must recover warm with 0 GETs"
            );
        }
    });
}

#[test]
fn memory_only_pre_compaction_version_recovers_warm_after_compaction() {
    use crate::cache::policy::{PlacementPolicy, VictimAction};

    /// Admits `mem-only` and `mem-evictor-*` to memory (with `VictimAction::ToDisk` on eviction)
    /// while routing churn objects straight to disk, then routes `mem-only` to disk once flipped.
    struct MemThenDiskPolicy {
        admit_mem_only_to_disk: Arc<AtomicBool>,
        memory: Mutex<VecDeque<ChunkId>>,
        disk: Mutex<VecDeque<ChunkId>>,
    }

    impl PlacementPolicy for MemThenDiskPolicy {
        fn on_memory_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) {}

        fn on_disk_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
            DiskHit::Stay
        }

        fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
            if read.path() == b"mem-only" {
                if self.admit_mem_only_to_disk.load(Ordering::Acquire) {
                    Admit::Disk
                } else {
                    Admit::Memory
                }
            } else if read.path().starts_with(b"mem-evictor-") {
                Admit::Memory
            } else {
                Admit::Disk
            }
        }

        fn on_admit(&self, tier: Tier, chunk: ChunkId, _block: BlockKey) {
            match tier {
                Tier::Memory => self.memory.lock().unwrap().push_back(chunk),
                Tier::Disk => self.disk.lock().unwrap().push_back(chunk),
            }
        }

        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            let mut q = self.memory.lock().unwrap();
            let n = count.min(q.len());
            q.drain(..n)
                .map(|chunk| MemoryVictim::new(chunk, VictimAction::ToDisk))
                .collect()
        }

        fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
            let mut q = self.disk.lock().unwrap();
            let n = count.min(q.len());
            q.drain(..n).collect()
        }
    }

    const MAX_LOG_BYTES: u64 = 4096;
    let mem_data = file_bytes(MIB, 0xA1);
    let evictor_data = file_bytes(MIB, 0xB2);
    let churn_data = file_bytes(MIB, 0xC3);
    let sentinel_data = file_bytes(MIB, 0xD4);

    crate::io::test_schedule::TestSchedule::check(move || {
        for abandon_on_restart in [false, true] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let mem_path = Path::from("mem-only");
            put(inner.as_ref(), &mem_path, &mem_data);
            let mem_meta = block_on(inner.head(&mem_path)).unwrap();

            let evictor_paths = [Path::from("mem-evictor-0"), Path::from("mem-evictor-1")];
            let mut evictor_metas = Vec::new();
            for p in &evictor_paths {
                put(inner.as_ref(), p, &evictor_data);
                evictor_metas.push(block_on(inner.head(p)).unwrap());
            }

            let sentinel_path = Path::from("disk-sentinel");
            put(inner.as_ref(), &sentinel_path, &sentinel_data);
            let sentinel_meta = block_on(inner.head(&sentinel_path)).unwrap();

            let admit_mem_only_to_disk = Arc::new(AtomicBool::new(false));
            let open = |admit_flag: &Arc<AtomicBool>| {
                let flag = Arc::clone(admit_flag);
                dir.holding(T4Caching::builder(
                    Arc::clone(&inner) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(2 * MIB)
                .with_disk_file(dir.path().join("cache"), 4 * MIB)
                .with_log_file(dir.log())
                .with_max_log_bytes(MAX_LOG_BYTES)
                .with_direct_io(false)
                .with_placement_policy(move |_sizes| MemThenDiskPolicy {
                    admit_mem_only_to_disk: flag,
                    memory: Mutex::new(VecDeque::new()),
                    disk: Mutex::new(VecDeque::new()),
                })
                .build()
                .unwrap()
            };

            let cache = open(&admit_mem_only_to_disk);

            // 1. Cache `mem-only` in MemoryPool (0 blocks on disk).
            let bytes = block_on(cache.open_listed(mem_meta.clone()).read(0..MIB, None)).unwrap();
            cache.cache_store().owned().unwrap().wait_for_disk_writes();
            assert_eq!(bytes, mem_data);

            // 2. Churn disk-admitted objects until online compaction fires while `mem-only` stays
            // in MemoryPool with 0 disk blocks.
            let mut prev_len = dir.file_len(&dir.log());
            let mut compacted = false;
            for step in 0..80usize {
                let p = Path::from(format!(
                    "mem-only-churn/partition-0000/item-{step:04}-padding-to-hit-compaction.parquet"
                ));
                put(inner.as_ref(), &p, &churn_data);
                let meta = block_on(inner.head(&p)).unwrap();
                let out = block_on(cache.open_listed(meta).read(0..MIB, None)).unwrap();
                cache.cache_store().owned().unwrap().wait_for_disk_writes();
                assert_eq!(out, churn_data);
                let len = dir.file_len(&dir.log());
                if len < prev_len {
                    compacted = true;
                    break;
                }
                prev_len = len;
            }
            assert!(compacted, "online compaction must fire during disk churn");

            // 3. Evict `mem-only`'s pre-compaction memory chunk via `VictimAction::ToDisk`.
            for meta in &evictor_metas {
                let out = block_on(cache.open_listed(meta.clone()).read(0..MIB, None)).unwrap();
                cache.cache_store().owned().unwrap().wait_for_disk_writes();
                assert_eq!(out, evictor_data);
            }

            // 4. Read `mem-only` again so it gets a fresh version id >= compacted.next_id() and
            // lands on disk, followed by a sentinel write so its Add is flushed before kill.
            admit_mem_only_to_disk.store(true, Ordering::Release);
            let out = block_on(cache.open_listed(mem_meta.clone()).read(0..MIB, None)).unwrap();
            cache.cache_store().owned().unwrap().wait_for_disk_writes();
            assert_eq!(out, mem_data);
            let out =
                block_on(cache.open_listed(sentinel_meta.clone()).read(0..MIB, None)).unwrap();
            cache.cache_store().owned().unwrap().wait_for_disk_writes();
            assert_eq!(out, sentinel_data);

            if abandon_on_restart {
                cache.cache_store().owned().unwrap().abandon_persistence();
            }
            drop(cache);
            inner.take_asked();

            // 5. Restart and verify `mem-only` is served warm with 0 GETs!
            let restarted = open(&admit_mem_only_to_disk);
            let out = block_on(restarted.open_listed(mem_meta.clone()).read(0..MIB, None)).unwrap();
            restarted
                .cache_store()
                .owned()
                .unwrap()
                .wait_for_disk_writes();
            assert_eq!(out, mem_data);
            assert_eq!(
                inner.take_asked(),
                [],
                "abandon={abandon_on_restart}: mem-only must recover warm with 0 GETs"
            );
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn stalled_owner_reader_recovers_after_in_flight_wait_timeout() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for resume_stalled in [true, false] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let path = Path::from("stalled");
            let data = file_bytes(MIB, 31);
            put(inner.as_ref(), &path, &data);
            inner.take_asked();

            let first_gate = Arc::new(ManualGate::default());
            let sleep_gate = Arc::new(ManualGate::default());
            let gate_for_body = Arc::clone(&first_gate);
            inner.next_body(move |bytes| {
                Box::pin(stream::unfold(Some(bytes), move |pending| {
                    let gate = Arc::clone(&gate_for_body);
                    async move {
                        let bytes = pending?;
                        gate.wait().await;
                        Some((Ok(bytes), None))
                    }
                }))
            });

            let store = dir
                .builder(&inner)
                .with_read_policy(FetchRuns::default())
                .with_sleep({
                    let gate = Arc::clone(&sleep_gate);
                    move |_| {
                        let gate = Arc::clone(&gate);
                        Box::pin(async move {
                            gate.wait().await;
                        })
                    }
                })
                .with_in_flight_wait_timeout(Duration::from_millis(25))
                .build()
                .unwrap();

            let file = block_on(store.open(&path)).unwrap();
            inner.take_asked();

            let mut reader1 = Box::pin(file.read(0..MIB, None));
            let waker = futures_util::task::noop_waker_ref();
            let mut cx = std::task::Context::from_waker(waker);
            assert!(reader1.as_mut().poll(&mut cx).is_pending());
            assert_eq!(inner.gets_out_now(), 1);

            let waker2 = CountingWaker::waker();
            let waker3 = CountingWaker::waker();
            let mut reader2 = Box::pin(file.read(0..MIB, None));
            let mut reader3 = Box::pin(file.read(0..MIB, None));
            assert!(
                reader2
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(&waker2))
                    .is_pending()
            );
            assert!(
                reader3
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(&waker3))
                    .is_pending()
            );

            let cache_store = store.cache_store();
            let owned = cache_store.owned().unwrap();
            assert_eq!(owned.waiting_reads(), 2);

            sleep_gate.open();
            let (r2, r3) = block_on(join(reader2, reader3));
            assert_eq!(r2.unwrap(), data);
            assert_eq!(r3.unwrap(), data);
            assert_eq!(inner.take_asked(), [bounded(0..MIB), bounded(0..MIB)]);

            if resume_stalled {
                first_gate.open();
                assert_eq!(block_on(reader1).unwrap(), data);
            } else {
                drop(reader1);
            }

            owned.check_at_rest().unwrap();
        }
    });
}

#[test]
fn online_compaction_failure_closes_disk_writes_without_corrupting_reads() {
    const MAX_LOG_BYTES: u64 = 1024;
    let kept_data = file_bytes(MIB, 0x51);
    let churn_data = file_bytes(MIB, 0x52);
    let after_data = file_bytes(MIB, 0x53);

    crate::io::test_schedule::TestSchedule::check(move || {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let kept_path = Path::from("kept-before-failure");
        put(inner.as_ref(), &kept_path, &kept_data);
        let kept_meta = block_on(inner.head(&kept_path)).unwrap();

        let after_path = Path::from("read-after-failure");
        put(inner.as_ref(), &after_path, &after_data);
        let after_meta = block_on(inner.head(&after_path)).unwrap();

        let open = || {
            dir.holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(2 * MIB)
            .with_disk_file(dir.path().join("cache"), 4 * MIB)
            .with_log_file(dir.log())
            .with_max_log_bytes(MAX_LOG_BYTES)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
        };

        let cache = open();
        assert_eq!(
            block_on(cache.open_listed(kept_meta.clone()).read(0..MIB, None)).unwrap(),
            kept_data
        );
        cache.cache_store().owned().unwrap().wait_for_disk_writes();

        // Block writes to `<log>.tmp` so the next online compaction fails gracefully.
        let mut tmp = dir.log().into_os_string();
        tmp.push(".tmp");
        let tmp_path = std::path::PathBuf::from(tmp);
        dir.fail_writes_to(&tmp_path);

        // Churn enough objects to cross MAX_LOG_BYTES and trigger the failing compaction.
        for step in 0..24usize {
            let p = Path::from(format!(
                "fail-compact/object-{step:04}-padding-to-cross-max-log-bytes.parquet"
            ));
            put(inner.as_ref(), &p, &churn_data);
            let meta = block_on(inner.head(&p)).unwrap();
            let out = block_on(cache.open_listed(meta).read(0..MIB, None)).unwrap();
            cache.cache_store().owned().unwrap().wait_for_disk_writes();
            assert_eq!(out, churn_data);
        }

        // Reads continue working cleanly after disk writes close (Decision 12).
        let out = block_on(cache.open_listed(after_meta).read(0..MIB, None)).unwrap();
        cache.cache_store().owned().unwrap().wait_for_disk_writes();
        assert_eq!(out, after_data);
        drop(cache);

        // Once `<log>.tmp` is writable again, the untouched log replays cleanly on restart.
        dir.allow_writes_to(&tmp_path);
        let restarted = open();
        let out = block_on(restarted.open_listed(kept_meta).read(0..MIB, None)).unwrap();
        assert_eq!(out, kept_data);
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn shortened_log_in_read_only_dir_starts_cold_and_never_serves_reused_chunk_bytes() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms<'a>(&'a std::path::Path);
    impl Drop for RestorePerms<'_> {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("cache");
    let log_dir = dir.path().join("logs");
    std::fs::create_dir(&log_dir).unwrap();
    let log_path = log_dir.join("cache.log");
    let inner = Arc::new(CountingStore::default());

    let path_a = Path::from("reuse-a");
    let path_c = Path::from("reuse-c");
    let data_a = Bytes::from(vec![0x61u8; MIB as usize]);
    let data_c = Bytes::from(vec![0x63u8; MIB as usize]);
    put(inner.as_ref(), &path_a, &data_a);
    put(inner.as_ref(), &path_c, &data_c);

    let open = || {
        T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(MIB)
            .with_disk_file(&cache_path, MIB)
            .with_log_file(&log_path)
            .with_max_log_bytes(256)
            .with_placement_policy(|sizes| {
                crate::policy::FixedPlacementPolicy::new(sizes, Admit::Disk)
            })
            .build()
            .unwrap()
    };

    let store = open();
    assert_eq!(get_range(&store, &path_a, 0..MIB), data_a);
    store.cache_store().owned().unwrap().wait_for_disk_writes();
    // Flush A's `Add` into a committed record on disk before reusing chunk 0 for C.
    store.cache_store().owned().unwrap().flush_persistence_log();
    let len_after_a = std::fs::metadata(&log_path).unwrap().len();
    let base_after_a =
        crate::cache::storage::ObjectCache::replay_log(&log_path, &cache_path, 1).unwrap();
    assert_eq!(base_after_a.versions().len(), 1);
    assert_eq!(base_after_a.versions()[0].path(), b"reuse-a");

    // Reuse the sole disk chunk for C (flushing `[Path(C), Free(0)]` as the next record), then
    // cut that record to a 4-byte torn tail so startup replay would still accept A at chunk 0!
    assert_eq!(get_range(&store, &path_c, 0..MIB), data_c);
    store.cache_store().owned().unwrap().wait_for_disk_writes();

    let shortened = std::fs::OpenOptions::new()
        .write(true)
        .open(&log_path)
        .unwrap();
    shortened.set_len(len_after_a + 4).unwrap();
    drop(shortened);

    // Precondition: before compaction cleanup, startup replay still accepts the torn-tail prefix
    // naming `reuse-a` at chunk 0 (which physically holds `data_c`).
    let damaged_base =
        crate::cache::storage::ObjectCache::replay_log(&log_path, &cache_path, 1).unwrap();
    assert_eq!(damaged_base.versions().len(), 1);
    assert_eq!(damaged_base.versions()[0].path(), b"reuse-a");

    let _guard = RestorePerms(&log_dir);
    std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

    for step in 0..8usize {
        let p = Path::from(format!("trigger-compact-{step:02}-padding-path"));
        put(inner.as_ref(), &p, &data_c);
        assert_eq!(get_range(&store, &p, 0..MIB), data_c);
        store.cache_store().owned().unwrap().wait_for_disk_writes();
    }
    assert!(
        log_path.exists(),
        "0555 directory prevented unlink during compaction"
    );
    drop(store);
    std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        crate::cache::storage::ObjectCache::replay_log(&log_path, &cache_path, 1).is_none(),
        "compaction cleanup must invalidate the damaged log even when unlink fails"
    );

    inner.take_asked();
    let reopened = open();
    assert_eq!(get_range(&reopened, &path_a, 0..MIB), data_a);
    assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..MIB)]);
}

mod bounded_paths;
#[cfg(not(feature = "shuttle"))]
#[test]
fn replaced_log_snapshot_detected_during_compaction_forces_cold_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("cache");
    let log_dir = dir.path().join("logs");
    std::fs::create_dir(&log_dir).unwrap();
    let log_path = log_dir.join("cache.log");
    let inner = Arc::new(CountingStore::default());

    let path_a = Path::from("reuse-a");
    let path_c = Path::from("reuse-c");
    let data_a = Bytes::from(vec![0x61u8; MIB as usize]);
    let data_c = Bytes::from(vec![0x63u8; MIB as usize]);
    put(inner.as_ref(), &path_a, &data_a);
    put(inner.as_ref(), &path_c, &data_c);

    let open = || {
        T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(MIB)
            .with_disk_file(&cache_path, MIB)
            .with_log_file(&log_path)
            .with_max_log_bytes(256)
            .with_placement_policy(|sizes| {
                crate::policy::FixedPlacementPolicy::new(sizes, Admit::Disk)
            })
            .build()
            .unwrap()
    };

    let store = open();
    assert_eq!(get_range(&store, &path_a, 0..MIB), data_a);
    store.cache_store().owned().unwrap().wait_for_disk_writes();
    store.cache_store().owned().unwrap().flush_persistence_log();

    let snapshot = dir.path().join("saved.log");
    std::fs::copy(&log_path, &snapshot).unwrap();

    // Overwrite chunk 0 with C, then replace the log pathname with the pre-reuse snapshot.
    assert_eq!(get_range(&store, &path_c, 0..MIB), data_c);
    store.cache_store().owned().unwrap().wait_for_disk_writes();
    std::fs::rename(&snapshot, &log_path).unwrap();

    for step in 0..8usize {
        let p = Path::from(format!("trigger-compact-{step:02}-padding-path"));
        put(inner.as_ref(), &p, &data_c);
        assert_eq!(get_range(&store, &p, 0..MIB), data_c);
        store.cache_store().owned().unwrap().wait_for_disk_writes();
    }
    drop(store);

    inner.take_asked();
    let reopened = open();
    assert_eq!(get_range(&reopened, &path_a, 0..MIB), data_a);
    assert_eq!(
        inner.take_asked(),
        [Asked::Head, bounded(0..MIB)],
        "detected log replacement must clear owner stamps so restart fetches A cold"
    );
}

#[test]
fn known_files_refresh_via_epochs_and_single_etag_if_match() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(4 * MIB)
            .with_max_tracked_paths(2)
            .build()
            .unwrap();

        let path = Path::from("coherence/refresh");
        let v1 = file_bytes(64, 0x11);
        let v2 = file_bytes(64, 0x22);
        put(inner.as_ref(), &path, &v1);
        let meta_v1 = block_on(store.head(&path)).unwrap();
        assert_eq!(get_range(&store, &path, 0..64), v1);

        // External same-size replacement: `list` refreshes `Verified`, wildcard and multi-ETag
        // `If-Match` validate against the backend rather than serving resident `v1`.
        put(inner.as_ref(), &path, &v2);
        let listed: Vec<_> = block_on(store.list(None).try_collect()).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(get_range(&store, &path, 0..64), v2);
        assert!(matches!(
            block_on(store.get_opts(
                &path,
                GetOptions {
                    if_match: Some(format!("\"other\", {}", meta_v1.e_tag.unwrap())),
                    ..GetOptions::default()
                },
            )),
            Err(object_store::Error::Precondition { .. })
        ));

        // Unrelated writes past `max_tracked_paths` do not disable `open_listed` block hits.
        for i in 0..4usize {
            let other = Path::from(format!("coherence/other-{i}"));
            put(&store, &other, &file_bytes(32, i as u8));
        }
        let meta_v2 = block_on(inner.head(&path)).unwrap();
        inner.take_asked();
        assert_eq!(
            block_on(store.open_listed(meta_v2).read(0..64, None)).unwrap(),
            v2
        );
        assert!(inner.take_asked().is_empty());
    });
}

#[test]
fn chunked_delete_stream_retires_deleted_paths_and_isolates_input_errors() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let (_dir, store, inner) = t4_caching();
        let kept = Path::from("del/kept");
        let payload = file_bytes(64, 0x55);
        put(inner.as_ref(), &kept, &payload);
        let paths: Vec<Path> = (0..260)
            .map(|i| Path::from(format!("del/{i:03}")))
            .collect();
        for p in &paths {
            put(inner.as_ref(), p, &payload);
            assert_eq!(get_range(&store, p, 0..16), payload.slice(0..16));
        }
        let inputs = stream::iter([Err(object_store::Error::Generic {
            store: "input",
            source: "bad input item".into(),
        })])
        .chain(stream::iter(paths.clone()).map(Ok))
        .boxed();
        let results: Vec<_> = block_on(store.delete_stream(inputs).collect());
        assert_eq!(results.len(), 261);
        assert!(results[0].is_err());
        assert!(results[1..].iter().all(Result::is_ok));
        assert_eq!(block_on(store.known_size(&paths[0])), None);
        assert_eq!(block_on(store.known_size(&paths[259])), None);
        assert!(matches!(
            block_on(store.get(&paths[259])),
            Err(object_store::Error::NotFound { .. })
        ));
        assert_eq!(get_range(&store, &kept, 0..64), payload);
    });
}

#[test]
fn local_mutations_retire_persisted_paths_across_restart() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let build = || {
            dir.builder(&inner)
                .with_direct_io(false)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        let overwritten = Path::from("persist/overwritten");
        let deleted = Path::from("persist/deleted");
        put(inner.as_ref(), &overwritten, &file_bytes(512, 1));
        put(inner.as_ref(), &deleted, &file_bytes(512, 2));
        let old_meta = block_on(inner.head(&overwritten)).unwrap();
        {
            let store = build();
            assert_eq!(get_range(&store, &overwritten, 0..32).len(), 32);
            assert_eq!(get_range(&store, &deleted, 0..32).len(), 32);
            store.cache_store().owned().unwrap().wait_for_disk_writes();
            put(&store, &overwritten, &file_bytes(1024, 3));
            block_on(store.delete(&deleted)).unwrap();
            block_on(store.shutdown()).unwrap();
        }
        let reopened = build();
        assert_eq!(block_on(reopened.known_size(&overwritten)), None);
        assert_eq!(block_on(reopened.known_size(&deleted)), None);
        assert!(matches!(
            block_on(reopened.open_listed(old_meta).read(0..32, None)),
            Err(object_store::Error::Precondition { .. })
        ));
    });
}

#[cfg(not(feature = "shuttle"))]
mod processes;
#[cfg(feature = "shuttle")]
mod restarts;
#[cfg(feature = "shuttle")]
mod sharing;

mod known_files_and_deletes;
#[cfg(feature = "shuttle")]
mod timing;
mod write_through;
