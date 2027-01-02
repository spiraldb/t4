#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::PoisonError;
use std::task::Context;
use std::task::Poll;

use async_trait::async_trait;
use futures_util::FutureExt;
use futures_util::TryStreamExt;
use futures_util::future::pending;
use futures_util::stream;
use futures_util::stream::BoxStream;
use futures_util::stream::StreamExt;
use object_store::CopyOptions;
use object_store::Extensions;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::PutResult;
use object_store::UploadPart;
use object_store::memory::InMemory;
use object_store::path::Path;
#[cfg(not(feature = "shuttle"))]
use pollster::block_on;
#[cfg(feature = "shuttle")]
use shuttle::future::block_on;
#[cfg(feature = "shuttle")]
use shuttle::future::yield_now;

use super::test_support::CountingWaker;
use super::test_support::ManualGate;
use super::*;
use crate::cache::policy::Admit;
use crate::cache::policy::BlockKey;
use crate::cache::policy::BlockRead;
use crate::cache::policy::BlockWrite;
use crate::cache::policy::ChunkId;
use crate::cache::policy::ClockPolicy;
use crate::cache::policy::DiskHit;
use crate::cache::policy::FetchRuns;
use crate::cache::policy::FixedPlacementPolicy;
use crate::cache::policy::Io;
use crate::cache::policy::IoEvent;
use crate::cache::policy::IoPhase;
use crate::cache::policy::LocatedRead;
use crate::cache::policy::MemoryVictim;
use crate::cache::policy::PlannedGet;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::Tier;
use crate::cache::storage::PathTable;
use crate::io::file_system::OpenFile;
use crate::io::sync::Mutex;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::AtomicUsize;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::mpsc;
use crate::io::sync::thread;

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
    on_get: GetHooks,
}

#[derive(Debug)]
struct GetGate {
    entered: Option<mpsc::Sender<()>>,
    release: mpsc::Receiver<()>,
}

type GetHook = dyn for<'a> Fn(&'a InMemory, &'a Path, GetOptions) -> BoxFuture<'a, object_store::Result<GetResult>>
    + Send
    + Sync;

#[derive(Default)]
struct GetHooks(Mutex<Option<Arc<GetHook>>>);

impl fmt::Debug for GetHooks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GetHooks").finish_non_exhaustive()
    }
}

type BodyHook = Box<dyn FnOnce(Bytes) -> BoxStream<'static, object_store::Result<Bytes>> + Send>;

#[derive(Default)]
struct BodyHooks(Mutex<VecDeque<BodyHook>>);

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

    fn on_get(
        &self,
        hook: impl for<'a> Fn(
            &'a InMemory,
            &'a Path,
            GetOptions,
        ) -> BoxFuture<'a, object_store::Result<GetResult>>
        + Send
        + Sync
        + 'static,
    ) {
        *self.on_get.0.lock().unwrap() = Some(Arc::new(hook));
    }

    fn clear_on_get(&self) {
        *self.on_get.0.lock().unwrap() = None;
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
        let hook = self.on_get.0.lock().unwrap().clone();
        let answer = if let Some(hook) = hook {
            hook(&self.store, location, options).await?
        } else {
            self.store.get_opts(location, options).await?
        };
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

fn builder(
    inner: &Arc<CountingStore>,
    dir: impl AsRef<std::path::Path>,
) -> CacheBuilder<T4Caching> {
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
    file_system: FileSystem,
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
    fn builder(&self, inner: &Arc<CountingStore>) -> CacheBuilder<T4Caching> {
        self.holding(builder(inner, self.path()))
    }

    /// `builder`, with its files here.
    fn holding(&self, builder: CacheBuilder<T4Caching>) -> CacheBuilder<T4Caching> {
        #[cfg(feature = "shuttle")]
        let builder = builder.with_test_file_system(self.file_system.clone());
        builder
    }

    fn open_existing(&self, path: &std::path::Path, writable: bool) -> std::io::Result<OpenFile> {
        #[cfg(not(feature = "shuttle"))]
        {
            FileSystem::default().open_existing(path, writable)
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

    fn log(&self) -> PathBuf {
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

fn wait_until(mut done: impl FnMut() -> bool, what: &str) {
    #[cfg(not(feature = "shuttle"))]
    let start = std::time::Instant::now();
    #[cfg(feature = "shuttle")]
    let _ = what; // Shuttle bounds the schedule.
    while !done() {
        #[cfg(not(feature = "shuttle"))]
        assert!(start.elapsed().as_secs() < 60, "timed out before {what}");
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
    if let Some(cache) = store.cache_store().local_cache() {
        cache.wait_for_disk_writes();
    }
    bytes
}

fn bounded(range: Range<u64>) -> Asked {
    Asked::Get(Some(GetRange::Bounded(range)))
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
        .with_placement_policy(move |tiers: TierSizes| {
            ScriptedPlacement::new(tiers, move |read| {
                recorded
                    .lock()
                    .unwrap()
                    .push((read.block().index(), read.intent(), read.asked()));
                admit
            })
        })
        .with_read_policy(reads.clone())
        .build()
        .unwrap();
    let data = file_bytes(3 * MIB, 7);
    put(inner.as_ref(), &Path::from("a"), &data);
    inner.take_asked();
    (dir, store, inner, remote_reads, data)
}

fn agrees_with_its_offset(bytes: &Bytes, offset: u64) -> bool {
    bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64 == offset % crate::PAGE_SIZE_U64
}

struct ScriptedPlacement<F, P = ClockPolicy, W = fn(&BlockWrite<'_>) -> Admit, A = fn(Tier)> {
    inner: P,
    decide: F,
    write: W,
    admit: A,
}

impl<F: Fn(&BlockRead<'_>) -> Admit + Send + Sync> ScriptedPlacement<F, ClockPolicy> {
    fn new(tiers: TierSizes, decide: F) -> Self {
        Self::wrapping(
            ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks()),
            decide,
        )
    }
}

impl<F: Fn(&BlockRead<'_>) -> Admit + Send + Sync, P: PlacementPolicy> ScriptedPlacement<F, P> {
    fn wrapping(inner: P, decide: F) -> Self {
        Self {
            inner,
            decide,
            write: |_| Admit::Memory,
            admit: |_| {},
        }
    }
}

impl<F, P, W, A> ScriptedPlacement<F, P, W, A> {
    fn with_write_policy<W2: Fn(&BlockWrite<'_>) -> Admit + Send + Sync>(
        self,
        write: W2,
    ) -> ScriptedPlacement<F, P, W2, A> {
        ScriptedPlacement {
            inner: self.inner,
            decide: self.decide,
            write,
            admit: self.admit,
        }
    }

    fn after_admit<A2: Fn(Tier) + Send + Sync>(self, admit: A2) -> ScriptedPlacement<F, P, W, A2> {
        ScriptedPlacement {
            inner: self.inner,
            decide: self.decide,
            write: self.write,
            admit,
        }
    }
}

impl<
    F: Fn(&BlockRead<'_>) -> Admit + Send + Sync,
    P: PlacementPolicy,
    W: Fn(&BlockWrite<'_>) -> Admit + Send + Sync,
    A: Fn(Tier) + Send + Sync,
> PlacementPolicy for ScriptedPlacement<F, P, W, A>
{
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.inner.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.inner.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        (self.decide)(read)
    }

    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        (self.write)(write)
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        self.inner.on_admit(tier, chunk, block);
        (self.admit)(tier);
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.inner.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.inner.pick_disk_victims(count)
    }
}

#[cfg(feature = "shuttle")]
mod attributes;
mod bounded_paths;
#[cfg(not(loom))]
mod chaos_linearizability;
#[cfg(feature = "shuttle")]
mod file_handle;
mod late_answers;
#[cfg(not(feature = "shuttle"))]
mod processes;
#[cfg(feature = "shuttle")]
mod read_policy;
#[cfg(feature = "shuttle")]
mod reads;
#[cfg(feature = "shuttle")]
mod restarts;
#[cfg(feature = "shuttle")]
mod sharing;
mod tiers;
#[cfg(feature = "shuttle")]
mod timing;
mod version_coherence;
mod write_through;
