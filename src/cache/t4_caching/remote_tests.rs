use super::*;
use futures_util::stream;

#[cfg(not(feature = "shuttle"))]
use super::super::test_support::{CountingWaker, ManualGate};
#[cfg(not(feature = "shuttle"))]
use crate::cache::ChunkId;
#[cfg(not(feature = "shuttle"))]
use crate::cache::policy::{
    Admit, BlockRead, BlockWrite, DiskHit, FetchRuns, FixedPlacementPolicy, Io, IoEvent,
    LocatedRead, MemoryVictim, PlacementPolicy, ReadPlan, ReadPolicy, Tier,
};
use crate::io::sync::Mutex;
#[cfg(not(feature = "shuttle"))]
use pollster::block_on;
#[cfg(not(feature = "shuttle"))]
use std::sync::atomic::{AtomicUsize, Ordering};

type GetHandler =
    Box<dyn Fn(&str, Option<&str>, Range<u64>) -> RemoteResult<RemoteByteStream> + Send + Sync>;

#[cfg_attr(feature = "shuttle", allow(dead_code))]
#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedGet {
    path: String,
    version: Option<String>,
    range: Range<u64>,
}

/// Configurable [`RemoteStorage`] test double shared across `remote` unit, shutdown, and shuttle
/// tests.
pub(super) struct TestStorage {
    gets: Mutex<Vec<RecordedGet>>,
    handler: GetHandler,
}

impl TestStorage {
    fn new(
        handler: impl Fn(&str, Option<&str>, Range<u64>) -> RemoteResult<RemoteByteStream>
        + Send
        + Sync
        + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            gets: Mutex::new(Vec::new()),
            handler: Box::new(handler),
        })
    }

    #[cfg(not(feature = "shuttle"))]
    pub(super) fn bytes(data: Bytes) -> Arc<Self> {
        Self::new(move |_, _, range| {
            let slice = data.slice(range.start as usize..range.end as usize);
            Ok(Box::pin(stream::iter([Ok(slice)])))
        })
    }

    #[cfg(feature = "shuttle")]
    fn split_bytes(data: Bytes) -> Arc<Self> {
        Self::new(move |_, _, range| {
            let slice = data.slice(range.start as usize..range.end as usize);
            let mid = slice.len() / 2;
            Ok(Box::pin(stream::iter([
                Ok(slice.slice(..mid)),
                Ok(slice.slice(mid..)),
            ])))
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn versioned_table() -> Arc<Self> {
        Self::new(|path, version, range| {
            let data: &[u8] = match (path, version) {
                ("file", None) => b"abcd",
                ("file", Some("")) => b"efgh",
                ("file", Some("\0")) => b"mnop",
                ("file", Some("v1")) => b"ijkl",
                ("other", None) => b"1234",
                ("other", Some("\0")) => b"5678",
                ("", None) => b"qrst",
                ("", Some("")) => b"uvwx",
                _ => return Err("unknown version".into()),
            };
            let slice = &data[range.start as usize..range.end as usize];
            let mid = slice.len() / 2;
            Ok(Box::pin(stream::iter([
                Ok(Bytes::copy_from_slice(&slice[..mid])),
                Ok(Bytes::copy_from_slice(&slice[mid..])),
            ])))
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn gated_sequence(
        data: Bytes,
        gates: impl IntoIterator<Item = Option<Arc<ManualGate>>>,
    ) -> Arc<Self> {
        let gates = Mutex::new(gates.into_iter().collect::<std::collections::VecDeque<_>>());
        Self::new(move |_, _, range| {
            let slice = data.slice(range.start as usize..range.end as usize);
            let gate = gates.lock().unwrap().pop_front().flatten();
            if let Some(gate) = gate {
                return Ok(Box::pin(stream::unfold(Some(slice), move |pending| {
                    let gate = Arc::clone(&gate);
                    async move {
                        let bytes = pending?;
                        gate.wait().await;
                        Some((Ok(bytes), None))
                    }
                })));
            }
            Ok(Box::pin(stream::iter([Ok(slice)])))
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn stall_first(data: Bytes, first_gate: Arc<ManualGate>) -> Arc<Self> {
        Self::gated_sequence(data, [Some(first_gate)])
    }

    #[cfg(not(feature = "shuttle"))]
    fn scripted_chunks(chunks: Arc<Mutex<Vec<Bytes>>>, polls: Arc<AtomicUsize>) -> Arc<Self> {
        Self::new(move |_, _, _| {
            let chunks = std::mem::take(&mut *chunks.lock().unwrap());
            let polls = Arc::clone(&polls);
            Ok(Box::pin(stream::unfold(
                chunks.into_iter(),
                move |mut iter| {
                    let polls = Arc::clone(&polls);
                    async move {
                        let chunk = iter.next()?;
                        polls.fetch_add(1, Ordering::Relaxed);
                        Some((Ok(chunk), iter))
                    }
                },
            )))
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn multi_piece_gated(
        data: Bytes,
        gate: (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>),
    ) -> Arc<Self> {
        let gate = Mutex::new(Some(gate));
        Self::new(move |_, _, range| {
            let mut rest = data.slice(range.start as usize..range.end as usize);
            let first = rest.split_to(8193.min(rest.len()));
            let second = rest.split_to(8192.min(rest.len()));
            let third = rest;
            let gate = gate.lock().unwrap().take();
            Ok(Box::pin(stream::unfold(
                (vec![first, second, third].into_iter(), 0usize, gate),
                |(mut pieces, index, mut gate)| async move {
                    if index == 1
                        && let Some((landed_first, release)) = gate.take()
                    {
                        landed_first.send(()).unwrap();
                        let _ = release.recv();
                    }
                    let piece = pieces.next()?;
                    Some((Ok(piece), (pieces, index + 1, gate)))
                },
            )))
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn two_stage(
        gate_a1: Arc<ManualGate>,
        gate_a2: Arc<ManualGate>,
        gate_b: Arc<ManualGate>,
    ) -> Arc<Self> {
        Self::new(move |path, _, range| {
            let payload = PacedSource::bytes_for(path, range.end - range.start);
            match path {
                "file-a" => {
                    let split = payload.len() / 2;
                    let first = payload.slice(..split);
                    let second = payload.slice(split..);
                    let g1 = Arc::clone(&gate_a1);
                    let g2 = Arc::clone(&gate_a2);
                    Ok(Box::pin(stream::unfold(0u8, move |stage| {
                        let first = first.clone();
                        let second = second.clone();
                        let g1 = Arc::clone(&g1);
                        let g2 = Arc::clone(&g2);
                        async move {
                            match stage {
                                0 => {
                                    g1.wait().await;
                                    Some((Ok(first), 1))
                                }
                                1 => {
                                    g2.wait().await;
                                    Some((Ok(second), 2))
                                }
                                _ => None,
                            }
                        }
                    })))
                }
                "file-b" => {
                    let gate = Arc::clone(&gate_b);
                    Ok(Box::pin(stream::unfold(Some(payload), move |pending| {
                        let gate = Arc::clone(&gate);
                        async move {
                            let bytes = pending?;
                            gate.wait().await;
                            Some((Ok(bytes), None))
                        }
                    })))
                }
                _ => Ok(Box::pin(stream::iter([Ok(payload)]))),
            }
        })
    }

    #[cfg(not(feature = "shuttle"))]
    fn builder(self: &Arc<Self>) -> RemoteCacheBuilder {
        RemoteCache::builder(self.clone()).with_memory_capacity(8 << 20)
    }

    #[cfg(all(unix, not(feature = "shuttle")))]
    fn disk_builder(self: &Arc<Self>, dir: &tempfile::TempDir) -> RemoteCacheBuilder {
        self.builder()
            .with_disk_file(dir.path().join("cache"), 8 << 20)
            .with_log_file(dir.path().join("log"))
    }

    #[cfg(not(feature = "shuttle"))]
    pub(super) fn get_count(&self) -> usize {
        self.gets.lock().unwrap().len()
    }

    #[cfg(not(feature = "shuttle"))]
    fn recorded_versions(&self) -> Vec<(String, Option<String>)> {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .map(|g| (g.path.clone(), g.version.clone()))
            .collect()
    }

    #[cfg(not(feature = "shuttle"))]
    fn recorded_ranges(&self) -> Vec<(String, Range<u64>)> {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .map(|g| (g.path.clone(), g.range.clone()))
            .collect()
    }
}

#[async_trait]
impl RemoteStorage for TestStorage {
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        self.gets.lock().unwrap().push(RecordedGet {
            path: path.to_owned(),
            version: version.map(str::to_owned),
            range: range.clone(),
        });
        (self.handler)(path, version, range)
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn immutable_and_versioned_reads_use_distinct_keys() {
    let source = TestStorage::versioned_table();
    let builder = source.builder();
    assert!(format!("{builder:?}").starts_with("RemoteCacheBuilder"));
    let cache = builder.build().unwrap();
    assert!(format!("{cache:?}").starts_with("RemoteCache"));
    let immutable = cache.open("file", None, 4);
    assert_eq!(immutable.path(), "file");
    assert_eq!(immutable.version(), None);
    assert_eq!(immutable.size(), 4);
    assert!(format!("{immutable:?}").contains("RemoteFile"));
    let empty = cache.open("file", Some(String::new()), 4);
    let nul = cache.open("file", Some("\0".into()), 4);
    let v1 = cache.open("file", Some("v1".into()), 4);
    let empty_path_immutable = cache.open("", None, 4);
    let empty_path_versioned = cache.open("", Some(String::new()), 4);
    assert_eq!(source.get_count(), 0);
    assert!(block_on(immutable.read(4..5, None)).is_err());
    for (file, expected) in [
        (&immutable, "abcd"),
        (&empty, "efgh"),
        (&nul, "mnop"),
        (&v1, "ijkl"),
        (&empty_path_immutable, "qrst"),
        (&empty_path_versioned, "uvwx"),
    ] {
        assert_eq!(file.try_read_memory(0..4), None);
        assert_eq!(block_on(file.read(0..4, None)).unwrap(), expected);
        assert_eq!(file.try_read_memory(1..9).unwrap(), &expected[1..]);
        assert_eq!(block_on(file.read(0..4, None)).unwrap(), expected);
    }
    assert_eq!(immutable.try_read_memory(0..4).unwrap(), "abcd");
    assert_eq!(
        source.recorded_versions(),
        [
            ("file".into(), None),
            ("file".into(), Some(String::new())),
            ("file".into(), Some("\0".into())),
            ("file".into(), Some("v1".into())),
            (String::new(), None),
            (String::new(), Some(String::new())),
        ]
    );
    assert!(
        block_on(
            cache
                .open("file", Some("unknown".into()), 4)
                .read(0..4, None)
        )
        .is_err()
    );
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn failed_stale_read_preserves_warm_newer_version() {
    let v2 = Bytes::from(vec![0x22u8; 200]);
    let v2_for_source = v2.clone();
    let source = TestStorage::new(move |_, version, range| {
        if version != Some("v2") {
            return Err("version mismatch".into());
        }
        let slice = v2_for_source.slice(range.start as usize..range.end as usize);
        Ok(Box::pin(stream::iter([Ok(slice)])))
    });
    let cache = RemoteCache::builder(Arc::clone(&source) as Arc<dyn RemoteStorage>)
        .with_memory_capacity(2 << 20)
        .build()
        .unwrap();

    let rf_v2 = cache.open("obj", Some("v2".into()), 200);
    assert_eq!(block_on(rf_v2.read(0..200, None)).unwrap(), v2);
    assert_eq!(source.get_count(), 1);

    let rf_v1 = cache.open("obj", Some("v1".into()), 100);
    assert!(block_on(rf_v1.read(0..50, None)).is_err());
    assert_eq!(source.get_count(), 2);

    assert_eq!(rf_v2.try_read_memory(0..200), Some(v2.clone()));
    assert_eq!(block_on(rf_v2.read(0..200, None)).unwrap(), v2);
    assert_eq!(source.get_count(), 2);
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn shared_cache_preserves_immutable_keys_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::versioned_table();
    let build = || {
        source
            .disk_builder(&dir)
            .with_multiprocess_sharing()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };
    let cases = [
        ("file", None, "abcd"),
        ("file", Some(String::new()), "efgh"),
        ("other", None, "1234"),
        ("other", Some("\0".into()), "5678"),
        ("", None, "qrst"),
        ("", Some(String::new()), "uvwx"),
    ];
    {
        let owner = build();
        let client = build();
        let connection = client.inner.cache_store().owner_connection().unwrap();
        for (path, version, expected) in &cases {
            assert_eq!(
                block_on(client.open(*path, version.clone(), 4).read(0..4, None)).unwrap(),
                *expected
            );
        }
        assert!(connection.socket_bytes().0 > 0);
        let store = owner.inner.cache_store();
        let cache = store.owned().unwrap();
        cache.wait_for_disk_writes();
        assert_eq!(cache.waiting_reads(), 0);
    }
    let again = build();
    for (path, version, expected) in &cases {
        assert_eq!(
            block_on(again.open(*path, version.clone(), 4).read(0..4, None)).unwrap(),
            *expected
        );
    }
    assert_eq!(source.get_count(), cases.len());
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn reads_preserve_page_offset_alignment_on_cached_and_fallback_paths() {
    let data = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let source = TestStorage::bytes(data.clone());
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();
    let offset = 13u64;
    let range = offset..5000;
    let expected = data.slice(range.start as usize..range.end as usize);

    // Cached immutable path: cold miss, warm hit, and try_read_memory.
    let cached = cache.open("aligned", None, data.len() as u64);
    let cold = block_on(cached.read(range.clone(), None)).unwrap();
    assert_eq!(cold, expected);
    assert_eq!(cold.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    let warm = block_on(cached.read(range.clone(), None)).unwrap();
    assert_eq!(warm, expected);
    assert_eq!(warm.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    let mem = cached.try_read_memory(range.clone()).unwrap();
    assert_eq!(mem, expected);
    assert_eq!(mem.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    assert_eq!(source.get_count(), 1);

    // 1024-byte immutable path exceeds the 1023-byte limit and falls back cleanly.
    let long_path = "a".repeat(1024);
    let uncacheable = cache.open(long_path.clone(), None, data.len() as u64);
    let fallback = block_on(uncacheable.read(range.clone(), None)).unwrap();
    assert_eq!(fallback, expected);
    assert_eq!(
        fallback.as_ptr() as usize % crate::PAGE_SIZE,
        offset as usize
    );
    assert_eq!(uncacheable.try_read_memory(range.clone()), None);
    assert_eq!(source.get_count(), 2);

    // Same 1024-byte path WITH a version still caches.
    let versioned_long = cache.open(long_path, Some("v1".into()), data.len() as u64);
    let first = block_on(versioned_long.read(range.clone(), None)).unwrap();
    assert_eq!(first, expected);
    assert_eq!(first.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    assert_eq!(
        versioned_long.try_read_memory(range.clone()),
        Some(expected.clone())
    );
    assert_eq!(source.get_count(), 3);

    // Admit::Bypass path also preserves page-offset alignment.
    let bypass_cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass))
        .build()
        .unwrap();
    let bypassed = bypass_cache.open("bypassed", None, data.len() as u64);
    let bytes = block_on(bypassed.read(range, None)).unwrap();
    assert_eq!(bytes, expected);
    assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
    assert_eq!(source.get_count(), 4);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn short_and_oversized_remote_bodies_fail_fast() {
    let polls = Arc::new(AtomicUsize::new(0));
    let chunks = Arc::new(Mutex::new(vec![Bytes::from_static(b"ab")]));
    let source = TestStorage::scripted_chunks(Arc::clone(&chunks), Arc::clone(&polls));
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();
    // Force ReadOutput::collect_range fallback using a >1023-byte immutable path.
    let file = cache.open("x".repeat(1024), None, 4);
    assert!(block_on(file.read(0..4, None)).is_err());
    assert_eq!(polls.load(Ordering::Relaxed), 1);

    // Oversized first chunk must fail without polling the trailing chunk.
    polls.store(0, Ordering::Relaxed);
    *chunks.lock().unwrap() = vec![
        Bytes::from_static(b"abcde"),
        Bytes::from_static(b"never-polled"),
    ];
    assert!(block_on(file.read(0..4, None)).is_err());
    assert_eq!(polls.load(Ordering::Relaxed), 1);
}

#[cfg(not(feature = "shuttle"))]
struct RecordingPlacement {
    inner: FixedPlacementPolicy,
    paths: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[cfg(not(feature = "shuttle"))]
impl PlacementPolicy for RecordingPlacement {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.paths.lock().unwrap().push(read.path().to_vec());
        self.inner.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.paths.lock().unwrap().push(read.path().to_vec());
        self.inner.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.paths.lock().unwrap().push(read.path().to_vec());
        self.inner.on_remote_read(read)
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: crate::cache::BlockKey) {
        self.inner.on_admit(tier, chunk, block)
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.inner.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.inner.pick_disk_victims(count)
    }
}

#[cfg(not(feature = "shuttle"))]
struct RecordingReads {
    inner: FetchRuns,
    plan_paths: Arc<Mutex<Vec<Vec<u8>>>>,
    io_paths: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[cfg(not(feature = "shuttle"))]
impl ReadPolicy for RecordingReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        self.plan_paths.lock().unwrap().push(read.path().to_vec());
        self.inner.plan(read)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if let Io::Get { path, .. } = event.io() {
            self.io_paths.lock().unwrap().push(path.to_vec());
        }
        self.inner.on_io(event);
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn policies_observe_unprefixed_path_for_immutable_files() {
    let data = Bytes::from_static(b"hello world");
    let source = TestStorage::bytes(data.clone());
    let placement_paths = Arc::new(Mutex::new(Vec::new()));
    let plan_paths = Arc::new(Mutex::new(Vec::new()));
    let io_paths = Arc::new(Mutex::new(Vec::new()));
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 << 20)
        .with_placement_policy({
            let paths = Arc::clone(&placement_paths);
            move |sizes| RecordingPlacement {
                inner: FixedPlacementPolicy::new(sizes, Admit::Memory),
                paths,
            }
        })
        .with_read_policy(RecordingReads {
            inner: FetchRuns::default(),
            plan_paths: Arc::clone(&plan_paths),
            io_paths: Arc::clone(&io_paths),
        })
        .build()
        .unwrap();

    let file = cache.open("dir/file.parquet", None, data.len() as u64);
    assert_eq!(
        block_on(file.read(0..data.len() as u64, None)).unwrap(),
        data
    );
    // Second read exercises on_hit path as well.
    assert_eq!(
        block_on(file.read(0..data.len() as u64, None)).unwrap(),
        data
    );

    let expected = b"dir/file.parquet".to_vec();
    let placement = placement_paths.lock().unwrap();
    assert!(!placement.is_empty());
    assert!(placement.iter().all(|path| path == &expected));
    let plans = plan_paths.lock().unwrap();
    assert!(!plans.is_empty());
    assert!(plans.iter().all(|path| path == &expected));
    let ios = io_paths.lock().unwrap();
    assert!(!ios.is_empty());
    assert!(ios.iter().all(|path| path == &expected));
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn discarded_multi_piece_waiter_receives_aligned_bytes_from_single_get() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let (first_landed_tx, first_landed_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let source = TestStorage::multi_piece_gated(data.clone(), (first_landed_tx, release_rx));
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
        .build()
        .unwrap();

    let first_file = cache.open("discarded", Some("v1".into()), mib);
    let first_handle = std::thread::spawn(move || block_on(first_file.read(0..10, None)));

    // Piece 1 has landed into Landing::Passing; now join a waiter needing bytes across all pieces.
    first_landed_rx.recv().unwrap();
    let waiter_offset = 4109u64;
    let waiter_range = waiter_offset..mib;
    let waiter_file = cache.open("discarded", Some("v1".into()), mib);
    let waiter_range_for_thread = waiter_range.clone();
    let waiter_handle =
        std::thread::spawn(move || block_on(waiter_file.read(waiter_range_for_thread, None)));

    let store = cache.inner.cache_store();
    let owned = store.owned().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while owned.waiting_reads() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for discarded waiter to join in-flight fetch"
        );
        std::thread::yield_now();
    }
    release_tx.send(()).unwrap();

    let first = first_handle.join().unwrap().unwrap();
    let waiter = waiter_handle.join().unwrap().unwrap();
    assert_eq!(first, data.slice(0..10));
    assert_eq!(first.as_ptr() as usize % crate::PAGE_SIZE, 0);
    assert_eq!(
        waiter,
        data.slice(waiter_range.start as usize..waiter_range.end as usize)
    );
    assert_eq!(
        waiter.as_ptr() as usize % crate::PAGE_SIZE,
        (waiter_offset % crate::PAGE_SIZE_U64) as usize
    );
    assert_eq!(source.get_count(), 1);

    // Discarded blocks are never cached: a subsequent read issues a new GET.
    let again = cache.open("discarded", Some("v1".into()), mib);
    assert_eq!(
        block_on(again.read(0..10, None)).unwrap(),
        data.slice(0..10)
    );
    assert_eq!(source.get_count(), 2);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn bounded_remote_cache_validates_zero_and_caps_tracked_paths() {
    let data = Bytes::from_static(b"0123456789abcdef");
    let source = TestStorage::bytes(data.clone());

    let zero_builder = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .with_max_tracked_paths(0);
    assert!(format!("{zero_builder:?}").contains("max_tracked_paths: Some(0)"));
    assert!(matches!(
        zero_builder.build(),
        Err(crate::Error::InvalidArgument(
            "max tracked paths must be > 0"
        ))
    ));

    let default_cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();
    assert_eq!(
        default_cache
            .inner
            .cache_store()
            .owned()
            .unwrap()
            .tracked_paths_capacity(),
        CacheBuilder::<RemoteCache>::DEFAULT_MIN_TRACKED_PATHS
    );

    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 << 20)
        .with_max_tracked_paths(3)
        .build()
        .unwrap();
    let store = cache.inner.cache_store();
    let owned = store.owned().unwrap();
    assert_eq!(owned.tracked_paths_capacity(), 3);

    for i in 0..20 {
        let file = cache.open(format!("obj-{i}"), Some("v1".into()), data.len() as u64);
        assert_eq!(block_on(file.read(0..16, None)).unwrap(), data);
        assert!(owned.tracked_paths_len() <= 3);
    }
}

#[cfg(not(feature = "shuttle"))]
#[derive(Debug, PartialEq, Eq)]
struct RecordedWrite {
    path: Vec<u8>,
    file_size: u64,
    block_index: u32,
}

#[cfg(not(feature = "shuttle"))]
struct WriteRecordingPlacement {
    inner: FixedPlacementPolicy,
    writes: Arc<Mutex<Vec<RecordedWrite>>>,
}

#[cfg(not(feature = "shuttle"))]
impl PlacementPolicy for WriteRecordingPlacement {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.inner.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.inner.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.inner.on_remote_read(read)
    }

    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        self.writes.lock().unwrap().push(RecordedWrite {
            path: write.path().to_vec(),
            file_size: write.file_size(),
            block_index: write.block().index(),
        });
        self.inner.on_write(write)
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: crate::cache::BlockKey) {
        self.inner.on_admit(tier, chunk, block)
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.inner.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.inner.pick_disk_victims(count)
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_serves_single_multi_block_and_empty_objects_with_zero_gets() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let single = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let multi = Bytes::from(
        (0..(2 * mib + 37) as usize)
            .map(|i| ((i * 7 + 3) % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let source = TestStorage::bytes(multi.clone());
    let writes = Arc::new(Mutex::new(Vec::new()));
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(8 << 20)
        .with_placement_policy({
            let writes = Arc::clone(&writes);
            move |sizes| WriteRecordingPlacement {
                inner: FixedPlacementPolicy::new(sizes, Admit::Memory),
                writes,
            }
        })
        .build()
        .unwrap();

    for version in [Some("v1".to_owned()), None] {
        // Single-block object.
        let file =
            block_on(cache.admit_committed("dir/single.bin", version.clone(), [single.clone()]));
        assert_eq!(file.path(), "dir/single.bin");
        assert_eq!(file.version(), version.as_deref());
        assert_eq!(file.size(), single.len() as u64);
        let offset = 13u64;
        let range = offset..5000;
        let expected = single.slice(range.start as usize..range.end as usize);
        let mem = file.try_read_memory(range.clone()).unwrap();
        assert_eq!(mem, expected);
        assert_eq!(mem.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
        let read = block_on(file.read(range, None)).unwrap();
        assert_eq!(read, expected);
        assert_eq!(read.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);

        // Multi-block object (2 MiB + 37 bytes across 3 blocks).
        let multi_file =
            block_on(cache.admit_committed("dir/multi.bin", version.clone(), [multi.clone()]));
        assert_eq!(multi_file.size(), multi.len() as u64);
        // Cross-block read starting at an unaligned offset.
        let cross_offset = mib - 500;
        let cross_end = 2 * mib + 37;
        let cross_expected = multi.slice(cross_offset as usize..cross_end as usize);
        let cross_mem = multi_file.try_read_memory(cross_offset..cross_end).unwrap();
        assert_eq!(cross_mem, cross_expected);
        assert_eq!(
            cross_mem.as_ptr() as usize % crate::PAGE_SIZE,
            (cross_offset % crate::PAGE_SIZE_U64) as usize
        );
        let cross_read = block_on(multi_file.read(cross_offset..cross_end, None)).unwrap();
        assert_eq!(cross_read, cross_expected);
        assert_eq!(
            cross_read.as_ptr() as usize % crate::PAGE_SIZE,
            (cross_offset % crate::PAGE_SIZE_U64) as usize
        );

        // 0-byte object: zero blocks, zero GETs, out-of-bounds on nonempty read.
        let empty =
            block_on(cache.admit_committed("dir/empty.bin", version.clone(), std::iter::empty()));
        assert_eq!(empty.size(), 0);
        assert_eq!(empty.try_read_memory(0..1), None);
        assert!(block_on(empty.read(0..1, None)).is_err());
    }

    assert_eq!(source.get_count(), 0);

    // PlacementPolicy::on_write must observe unprefixed paths even for immutable (None) files.
    let recorded = writes.lock().unwrap();
    let entry = |path: &[u8], file_size: u64, block_index: u32| RecordedWrite {
        path: path.to_vec(),
        file_size,
        block_index,
    };
    assert_eq!(
        *recorded,
        vec![
            entry(b"dir/single.bin", single.len() as u64, 0),
            entry(b"dir/multi.bin", multi.len() as u64, 0),
            entry(b"dir/multi.bin", multi.len() as u64, 1),
            entry(b"dir/multi.bin", multi.len() as u64, 2),
            entry(b"dir/single.bin", single.len() as u64, 0),
            entry(b"dir/multi.bin", multi.len() as u64, 0),
            entry(b"dir/multi.bin", multi.len() as u64, 1),
            entry(b"dir/multi.bin", multi.len() as u64, 2),
        ]
    );
}

#[test]
fn warm_remote_hint_tracks_rollback_and_fifo_eviction() {
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;
    crate::io::test_schedule::TestSchedule::once(|| {
        let source = TestStorage::new(|_, _, _| panic!("unexpected remote read"));
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 << 20)
            .with_max_tracked_paths(1)
            .build()
            .unwrap();
        let admit = |path: &str, tag: &str, byte| {
            block_on(cache.admit_committed(path, Some(tag.into()), [Bytes::from(vec![byte])]))
        };
        let original = admit("p", "a", 1);
        assert_eq!(original.try_read_memory(0..1).unwrap()[0], 1);
        let first = original.version_hint.get().unwrap();
        let stale = original.clone();
        admit("p", "b", 2);
        assert!(original.try_read_memory(0..1).is_none());
        admit("p", "a", 1);
        assert_eq!(stale.try_read_memory(0..1).unwrap()[0], 1);
        assert_ne!(stale.version_hint.get().unwrap(), first);
        assert_eq!(block_on(stale.read(0..1, None)).unwrap()[0], 1);
        admit("q", "a", 3);
        assert!(stale.try_read_memory(0..1).is_none());
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_replaces_prior_version_including_with_empty_object() {
    let source = TestStorage::bytes(Bytes::from_static(b"remote-fallback"));
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();

    let v1 = block_on(cache.admit_committed(
        "mutable",
        Some("v1".into()),
        [Bytes::from_static(b"version-one")],
    ));
    assert_eq!(
        v1.try_read_memory(0..11),
        Some(Bytes::from_static(b"version-one"))
    );

    let v2 = block_on(cache.admit_committed(
        "mutable",
        Some("v2".into()),
        [Bytes::from_static(b"version-two-longer")],
    ));
    assert_eq!(v1.try_read_memory(0..11), None);
    assert_eq!(
        v2.try_read_memory(0..18),
        Some(Bytes::from_static(b"version-two-longer"))
    );
    assert_eq!(
        block_on(v2.read(0..18, None)).unwrap(),
        Bytes::from_static(b"version-two-longer")
    );

    // Replacing with a 0-byte v3 displaces v2 in PathTable without issuing any GET.
    let v3 =
        block_on(cache.admit_committed("mutable", Some("v3".into()), [Bytes::new(), Bytes::new()]));
    assert_eq!(v3.size(), 0);
    assert_eq!(v2.try_read_memory(0..18), None);
    assert_eq!(source.get_count(), 0);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_falls_back_gracefully_for_uncacheable_long_paths() {
    let payload = Bytes::from_static(b"long-path-payload");
    let pieces = [Bytes::new(), payload.slice(0..5), payload.slice(5..)];
    let source = TestStorage::bytes(payload.clone());
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();

    // 1024-byte immutable path exceeds the 1023-byte limit (1 byte reserved for 0xff prefix).
    let path_1024 = "p".repeat(1024);
    let uncacheable_immutable =
        block_on(cache.admit_committed(path_1024.clone(), None, pieces.clone()));
    assert_eq!(uncacheable_immutable.size(), payload.len() as u64);
    assert_eq!(
        uncacheable_immutable.try_read_memory(0..payload.len() as u64),
        None
    );
    assert_eq!(
        block_on(uncacheable_immutable.read(0..payload.len() as u64, None)).unwrap(),
        payload
    );
    assert_eq!(source.get_count(), 1);

    // 1024-byte versioned path IS cacheable and hits with zero additional GETs.
    let cacheable_versioned =
        block_on(cache.admit_committed(path_1024, Some("v1".into()), [payload.clone()]));
    assert_eq!(
        cacheable_versioned.try_read_memory(0..payload.len() as u64),
        Some(payload.clone())
    );
    assert_eq!(source.get_count(), 1);

    // 1025-byte versioned path exceeds the 1024-byte PathTable limit and falls back.
    let uncacheable_versioned =
        block_on(cache.admit_committed("q".repeat(1025), Some("v1".into()), pieces));
    assert_eq!(uncacheable_versioned.size(), payload.len() as u64);
    assert_eq!(
        uncacheable_versioned.try_read_memory(0..payload.len() as u64),
        None
    );
    assert_eq!(
        block_on(uncacheable_versioned.read(0..payload.len() as u64, None)).unwrap(),
        payload
    );
    assert_eq!(source.get_count(), 2);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_multi_piece_preserves_alignment_across_blocks_and_ignores_empty_pieces() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let total_len = (2 * mib + 37) as usize;
    let expected = Bytes::from(
        (0..total_len)
            .map(|i| ((i * 13 + 7) % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let pieces = [
        Bytes::new(),
        expected.slice(0..137),
        Bytes::new(),
        expected.slice(137..mib as usize + 519),
        expected.slice(mib as usize + 519..mib as usize + 4096 + 17),
        Bytes::new(),
        expected.slice(mib as usize + 4096 + 17..2 * mib as usize + 1),
        expected.slice(2 * mib as usize + 1..),
        Bytes::new(),
    ];
    let source = TestStorage::bytes(expected.clone());
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(8 << 20)
        .build()
        .unwrap();

    for version in [Some("v1".to_owned()), None] {
        let file = block_on(cache.admit_committed(
            "dir/chunked.bin",
            version.clone(),
            pieces.iter().cloned(),
        ));
        assert_eq!(file.path(), "dir/chunked.bin");
        assert_eq!(file.version(), version.as_deref());
        assert_eq!(file.size(), expected.len() as u64);

        for range in [
            13..5000,
            mib - 513..mib + 4111,
            2 * mib - 77..2 * mib + 37,
            0..expected.len() as u64,
        ] {
            let want = expected.slice(range.start as usize..range.end as usize);
            let want_align = (range.start % crate::PAGE_SIZE_U64) as usize;
            let mem = file.try_read_memory(range.clone()).unwrap();
            assert_eq!(mem, want);
            assert_eq!(mem.as_ptr() as usize % crate::PAGE_SIZE, want_align);
            let read = block_on(file.read(range, None)).unwrap();
            assert_eq!(read, want);
            assert_eq!(read.as_ptr() as usize % crate::PAGE_SIZE, want_align);
        }
    }
    assert_eq!(source.get_count(), 0);
}

#[test]
fn empty_payload_and_piece_overflow_both_replace_resident_bytes() {
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    crate::io::test_schedule::TestSchedule::once(|| {
        let source = TestStorage::new(|_, _, _| panic!("admission must not fetch bytes"));
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();
        for count in [0, 16_385] {
            let old = block_on(cache.admit_committed(
                "file",
                Some("old".into()),
                [Bytes::from_static(b"old")],
            ));
            assert_eq!(old.try_read_memory(0..3), Some(Bytes::from_static(b"old")));
            let pieces = std::iter::repeat_n(Bytes::from_static(b"x"), count);
            let new = block_on(cache.admit_committed("file", Some("new".into()), pieces));
            assert_eq!(new.size(), count as u64);
            assert_eq!(old.try_read_memory(0..3), None);
            assert_eq!(new.try_read_memory(0..1), None);
            #[cfg(any(unix, feature = "object-store"))]
            assert_eq!(
                cache
                    .inner
                    .cache_store
                    .local_cache()
                    .unwrap()
                    .known_size(b"file"),
                Some(count as u64)
            );
        }
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_caps_retained_pieces_and_falls_back_cleanly() {
    struct TrackedByte {
        byte: [u8; 1],
        live: Arc<AtomicUsize>,
    }
    impl AsRef<[u8]> for TrackedByte {
        fn as_ref(&self) -> &[u8] {
            &self.byte
        }
    }
    impl Drop for TrackedByte {
        fn drop(&mut self) {
            self.live.fetch_sub(1, Ordering::AcqRel);
        }
    }

    let cap = super::AdmittedPieces::MAX_ADMITTED_PIECES;
    let over_count = cap + 8;
    let expected: Bytes = (0..over_count)
        .map(|i| ((i * 7 + 3) % 251) as u8)
        .collect::<Vec<_>>()
        .into();
    let source = TestStorage::bytes(expected.clone());
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .build()
        .unwrap();

    // Exactly MAX_ADMITTED_PIECES non-empty pieces (plus empties) admits to memory with zero GETs.
    let exact_iter = (0..cap).flat_map(|i| [Bytes::new(), expected.slice(i..i + 1)]);
    let v1 = block_on(cache.admit_committed("capped-pieces", Some("v1".into()), exact_iter));
    assert_eq!(v1.size(), cap as u64);
    assert_eq!(
        v1.try_read_memory(0..cap as u64),
        Some(expected.slice(0..cap))
    );
    assert_eq!(source.get_count(), 0);

    // Exceeding the cap drops retained pieces before pulling the next piece, displaces v1, and
    // falls back to RemoteStorage::get with the full summed size.
    let (live, peak_live, live_after_cap) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(usize::MAX)),
    );
    let tracked = (0..over_count).map({
        let (live, peak, after_cap, data) = (
            Arc::clone(&live),
            Arc::clone(&peak_live),
            Arc::clone(&live_after_cap),
            expected.clone(),
        );
        move |i| {
            if i == cap + 1 {
                after_cap.store(live.load(Ordering::Acquire), Ordering::Release);
            }
            let now = live.fetch_add(1, Ordering::AcqRel) + 1;
            peak.fetch_max(now, Ordering::AcqRel);
            Bytes::from_owner(TrackedByte {
                byte: [data[i]],
                live: Arc::clone(&live),
            })
        }
    });

    let v2 = block_on(cache.admit_committed("capped-pieces", Some("v2".into()), tracked));
    assert_eq!(live.load(Ordering::Acquire), 0);
    assert_eq!(peak_live.load(Ordering::Acquire), cap + 1);
    assert_eq!(live_after_cap.load(Ordering::Acquire), 0);
    assert_eq!(v1.try_read_memory(0..cap as u64), None);
    assert_eq!(v2.size(), over_count as u64);
    assert_eq!(v2.try_read_memory(0..v2.size()), None);
    assert_eq!(source.get_count(), 0);
    assert_eq!(block_on(v2.read(0..v2.size(), None)).unwrap(), expected);
    assert_eq!(source.get_count(), 1);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn admit_committed_respects_bypass_and_discard_policies() {
    let payload = Bytes::from_static(b"uncached-write");
    for admit in [Admit::Bypass, Admit::Discard] {
        let source = TestStorage::bytes(payload.clone());
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(4 << 20)
            .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
            .build()
            .unwrap();

        let file =
            block_on(cache.admit_committed("ephemeral", Some("v1".into()), [payload.clone()]));
        assert_eq!(source.get_count(), 0);
        assert_eq!(file.try_read_memory(0..payload.len() as u64), None);
        assert_eq!(
            block_on(file.read(0..payload.len() as u64, None)).unwrap(),
            payload
        );
        assert_eq!(source.get_count(), 1);
    }
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn admit_committed_to_disk_and_spillover_persist_across_restart() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let disk_payload = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let spill_payload = Bytes::from(
        (0..(2 * mib + 37) as usize)
            .map(|i| ((i * 5 + 11) % 251) as u8)
            .collect::<Vec<_>>(),
    );

    // 1. Direct Admit::Disk admission persists across restart with zero GETs.
    {
        let dir = tempfile::tempdir().unwrap();
        let source = TestStorage::bytes(disk_payload.clone());
        let build = || {
            RemoteCache::builder(source.clone())
                .with_memory_capacity(4 << 20)
                .with_disk_file(dir.path().join("cache"), 8 << 20)
                .with_log_file(dir.path().join("log"))
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()
                .unwrap()
        };
        {
            let cache = build();
            let file = block_on(cache.admit_committed(
                "persisted-disk",
                Some("v1".into()),
                [disk_payload.clone()],
            ));
            assert_eq!(file.try_read_memory(0..disk_payload.len() as u64), None);
            cache
                .inner
                .cache_store()
                .owned()
                .unwrap()
                .wait_for_disk_writes();
        }
        let reopened = build();
        let file = reopened.open(
            "persisted-disk",
            Some("v1".into()),
            disk_payload.len() as u64,
        );
        let bytes = block_on(file.read(17..5000, None)).unwrap();
        assert_eq!(bytes, disk_payload.slice(17..5000));
        assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, 17);
        assert_eq!(source.get_count(), 0);
    }

    // 2. Memory-full spillover under default ClockPolicy persists across restart with zero GETs.
    {
        let dir = tempfile::tempdir().unwrap();
        let source = TestStorage::bytes(spill_payload.clone());
        let build = || {
            RemoteCache::builder(source.clone())
                .with_memory_capacity(1 << 20)
                .with_disk_file(dir.path().join("cache"), 8 << 20)
                .with_log_file(dir.path().join("log"))
                .build()
                .unwrap()
        };
        {
            let cache = build();
            // 3 blocks into 1 MiB memory forces eviction/spillover to disk under ClockPolicy.
            let file =
                block_on(cache.admit_committed("persisted-spill", None, [spill_payload.clone()]));
            // Wait for background disk writes to flush all evicted/spilled blocks.
            cache
                .inner
                .cache_store()
                .owned()
                .unwrap()
                .wait_for_disk_writes();
            // Verify all 3 blocks are readable before restart with zero GETs.
            let full = block_on(file.read(0..spill_payload.len() as u64, None)).unwrap();
            assert_eq!(full, spill_payload);
            assert_eq!(source.get_count(), 0);
            // Admit a 4th block to evict `persisted-spill`'s remaining memory-resident block
            // to disk before restart (dropping `cache` drains queued disk writes only).
            let _evict = block_on(cache.admit_committed(
                "evictor",
                Some("v1".into()),
                [Bytes::from(vec![0xFFu8; mib as usize])],
            ));
            cache
                .inner
                .cache_store()
                .owned()
                .unwrap()
                .wait_for_disk_writes();
        }
        let reopened = build();
        let file = reopened.open("persisted-spill", None, spill_payload.len() as u64);
        let bytes = block_on(file.read(0..spill_payload.len() as u64, None)).unwrap();
        assert_eq!(bytes, spill_payload);
        assert_eq!(source.get_count(), 0);
    }

    // Replacing a persisted version via `admit_committed` (even when `v2` was already committed in
    // memory by a prior read before `<log>` flushed) must durably retire `v1`'s disk blocks so
    // neither an unscheduled crash nor FIFO path eviction before restart can resurrect `v1`.
    {
        let dir = tempfile::tempdir().unwrap();
        let disk_path = dir.path().join("retire-on-admit.cache");
        let log_path = dir.path().join("retire-on-admit.log");
        let fallback_v1 = Bytes::from_static(b"remote-v1-fallback");
        let admitted_v1 = Bytes::from_static(b"cached-v1-stale!!!");
        let admitted_v2 = Bytes::from_static(b"cached-v2-fresh!!!");
        let source = TestStorage::bytes(admitted_v2.clone());
        let build = |admit: Admit| {
            RemoteCache::builder(source.clone())
                .with_memory_capacity(mib)
                .with_disk_file(&disk_path, 4 * mib)
                .with_log_file(&log_path)
                .with_max_tracked_paths(2)
                .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
                .build()
                .unwrap()
        };
        {
            let cache = build(Admit::Disk);
            let _ =
                block_on(cache.admit_committed("target", Some("v1".into()), [admitted_v1.clone()]));
            cache
                .inner
                .cache_store()
                .owned()
                .unwrap()
                .wait_for_disk_writes();
            block_on(cache.shutdown()).unwrap();
        }
        // Confirm `v1` genuinely persisted to `<log>` and serves warm with zero remote GETs.
        {
            let warm = build(Admit::Memory);
            let file_v1 = warm.open("target", Some("v1".into()), admitted_v1.len() as u64);
            assert_eq!(
                block_on(file_v1.read(0..admitted_v1.len() as u64, None)).unwrap(),
                admitted_v1
            );
            assert_eq!(source.get_count(), 0, "persisted v1 must replay warm");

            // Read `v2` into memory (committing `v2` into `PathTable` without flushing `<log>`),
            // then call matching `admit_committed("target", Some("v2"))`: `resolve_for_write`
            // must still retire `v1` from `<log>` and flush its `Free` immediately.
            let file_v2 = warm.open("target", Some("v2".into()), admitted_v2.len() as u64);
            assert_eq!(
                block_on(file_v2.read(0..admitted_v2.len() as u64, None)).unwrap(),
                admitted_v2
            );
            assert_eq!(source.get_count(), 1);
            let _ =
                block_on(warm.admit_committed("target", Some("v2".into()), [admitted_v2.clone()]));
            // Overflow `max_tracked_paths = 2` and drop without `shutdown()` so only the eager
            // `Free` flush prevents `<log>` from replaying `v1` on same-boot reopen.
            for filler in ["filler-a", "filler-b", "filler-c"] {
                let _ = block_on(warm.admit_committed(
                    filler,
                    Some("v1".into()),
                    [Bytes::from_static(b"filler")],
                ));
            }
        }
        let fallback_source = TestStorage::bytes(fallback_v1.clone());
        let reopened = RemoteCache::builder(fallback_source.clone())
            .with_memory_capacity(mib)
            .with_disk_file(&disk_path, 4 * mib)
            .with_log_file(&log_path)
            .with_max_tracked_paths(2)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        let reopened_v1 = reopened.open("target", Some("v1".into()), admitted_v1.len() as u64);
        assert_eq!(
            block_on(reopened_v1.read(0..fallback_v1.len() as u64, None)).unwrap(),
            fallback_v1,
            "retired v1 disk blocks must not resurrect after matching admit_committed + FIFO eviction"
        );
        assert_eq!(fallback_source.get_count(), 1);
    }
}

#[cfg(not(feature = "shuttle"))]
#[derive(Clone, Default)]
struct GatedSleeps(Arc<Mutex<Vec<Arc<ManualGate>>>>);

#[cfg(not(feature = "shuttle"))]
impl GatedSleeps {
    fn make_sleep(
        &self,
    ) -> impl Fn(std::time::Duration) -> futures_util::future::BoxFuture<'static, ()>
    + Send
    + Sync
    + 'static {
        let gates = Arc::clone(&self.0);
        move |_| {
            let gate = Arc::new(ManualGate::default());
            gates.lock().unwrap().push(Arc::clone(&gate));
            Box::pin(async move {
                gate.wait().await;
            })
        }
    }

    fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    fn open(&self, index: usize) {
        self.0.lock().unwrap()[index].open();
    }
}

#[cfg(not(feature = "shuttle"))]
impl RemoteCache {
    fn assert_idle(&self) {
        assert_eq!(self.inner.network.bytes_in_flight(), 0);
        assert_eq!(self.inner.network.stalled_bytes_in_flight(), 0);
        let store = self.inner.cache_store();
        let owned = store.owned().unwrap();
        #[cfg(unix)]
        owned.wait_for_disk_writes();
        assert!(owned.in_flight_is_empty());
        assert_eq!(owned.waiting_reads(), 0);
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn in_flight_wait_timeout_builder_validation() {
    let source = TestStorage::versioned_table();
    let zero_with_sleep = source
        .builder()
        .with_sleep(|_| Box::pin(std::future::ready(())))
        .with_in_flight_wait_timeout(std::time::Duration::ZERO)
        .build();
    assert!(matches!(
        zero_with_sleep,
        Err(crate::Error::InvalidArgument(
            "in-flight wait timeout must be > 0"
        ))
    ));

    let missing_sleep = source
        .builder()
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(10))
        .build();
    assert!(matches!(
        missing_sleep,
        Err(crate::Error::InvalidArgument(
            "in-flight wait timeout requires with_sleep"
        ))
    ));

    let zero_without_sleep = source
        .builder()
        .with_in_flight_wait_timeout(std::time::Duration::ZERO)
        .build();
    assert!(matches!(
        zero_without_sleep,
        Err(crate::Error::InvalidArgument(
            "in-flight wait timeout must be > 0"
        ))
    ));

    let valid = source
        .builder()
        .with_sleep(|_| Box::pin(std::future::ready(())))
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25));
    assert!(format!("{valid:?}").contains("in_flight_wait_timeout: Some(25ms)"));
    assert!(valid.build().is_ok());
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn stalled_owner_reader_evicts_and_recovers_when_resumed_or_dropped() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

    for resume_stalled in [true, false] {
        let first_gate = Arc::new(ManualGate::default());
        let sleeps = GatedSleeps::default();
        let source = TestStorage::stall_first(data.clone(), Arc::clone(&first_gate));
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(4 << 20)
            .with_read_policy(FetchRuns::default())
            .with_sleep(sleeps.make_sleep())
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
            .build()
            .unwrap();

        let file = cache.open("stalled", Some("v1".into()), mib);
        let mut reader1 = Box::pin(file.read(0..mib, None));
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
        assert!(
            reader1.as_mut().poll(&mut cx).is_pending(),
            "reader 1 claims block 0 and stalls on first stream chunk"
        );
        assert_eq!(source.get_count(), 1);

        // Stop polling reader 1 while keeping its future alive.
        let waker2 = CountingWaker::waker();
        let waker3 = CountingWaker::waker();
        let mut reader2 = Box::pin(file.read(0..mib, None));
        let mut reader3 = Box::pin(file.read(0..mib, None));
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

        let store = cache.inner.cache_store();
        let owned = store.owned().unwrap();
        assert_eq!(owned.waiting_reads(), 2);
        assert_eq!(sleeps.len(), 2);

        sleeps.open(0);
        sleeps.open(1);
        let (r2, r3) = block_on(futures_util::future::join(reader2, reader3));
        assert_eq!(r2.unwrap(), data);
        assert_eq!(r3.unwrap(), data);
        assert_eq!(
            source.get_count(),
            2,
            "peers coalesce onto one replacement GET"
        );

        if resume_stalled {
            first_gate.open();
            assert_eq!(block_on(reader1).unwrap(), data);
        } else {
            drop(reader1);
        }

        cache.assert_idle();
        assert_eq!(file.try_read_memory(0..mib), Some(data.clone()));
    }
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn shared_mode_remote_client_recovers_from_stalled_blocks_without_session_sleep() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    for (blocks, intent) in [(1u64, None), (36, Some(ReadIntent::Throughput))] {
        let dir = tempfile::tempdir().unwrap();
        let len = blocks * mib;
        let mem = blocks.max(4) * mib + (4 << 20);
        let data = Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let first_gate = Arc::new(ManualGate::default());
        let source = TestStorage::stall_first(data.clone(), Arc::clone(&first_gate));

        let build = |with_timeout: bool| {
            let mut builder = RemoteCache::builder(source.clone())
                .with_memory_capacity(mem)
                .with_disk_file(dir.path().join("cache"), 8 << 20)
                .with_multiprocess_sharing()
                .with_read_policy(FetchRuns::default());
            if with_timeout {
                builder = builder
                    .with_sleep(|_| panic!("owner Sleep must never run on t4-session"))
                    .with_in_flight_wait_timeout(std::time::Duration::from_millis(50));
            }
            builder.build().unwrap()
        };
        let owner = build(true);
        let client = build(false);
        assert!(client.inner.cache_store().owner_connection().is_some());

        let owner_file = owner.open("shared-stalled", Some("v1".into()), len);
        let mut stalled = Box::pin(owner_file.read(0..len, intent));
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
        assert!(stalled.as_mut().poll(&mut cx).is_pending());
        assert_eq!(source.get_count(), 1);

        let client_file = client.open("shared-stalled", Some("v1".into()), len);
        assert_eq!(block_on(client_file.read(0..len, intent)).unwrap(), data);
        assert_eq!(source.get_count(), 2);

        first_gate.open();
        assert_eq!(block_on(stalled).unwrap(), data);
        owner.assert_idle();
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn stalled_owner_exhausting_network_cap_allows_peer_timeout_bypass() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

    for resume_stalled in [true, false] {
        let first_gate = Arc::new(ManualGate::default());
        let sleeps = GatedSleeps::default();
        let source = TestStorage::stall_first(data.clone(), Arc::clone(&first_gate));
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(4 << 20)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(mib, std::time::Duration::from_secs(1))
            .with_sleep(sleeps.make_sleep())
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
            .build()
            .unwrap();

        let file = cache.open("capped", Some("v1".into()), mib);
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

        // Reader 1 claims block 0 and holds the sole 1 MiB GetPlace permit.
        let mut reader1 = Box::pin(file.read(0..mib, None));
        assert!(reader1.as_mut().poll(&mut cx).is_pending());
        assert_eq!(source.get_count(), 1);
        assert_eq!(cache.inner.network.bytes_in_flight(), mib);

        // Reader 2 waits on InFlight first.
        let mut reader2 = Box::pin(file.read(0..mib, None));
        assert!(reader2.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 1);

        // Timeout 1: InFlight evicts the stalled claim; Round 2 queues behind the wedged 1 MiB cap.
        sleeps.open(0);
        assert!(reader2.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 2);
        assert_eq!(source.get_count(), 1);

        // Timeout 2: GetQueue marks Reader 1 stalled and admits Reader 2 to fetch block 0.
        sleeps.open(1);
        assert_eq!(block_on(reader2).unwrap(), data);
        assert_eq!(source.get_count(), 2);
        assert_eq!(
            cache.inner.network.bytes_in_flight(),
            0,
            "active peer released its unfrozen permit on completion"
        );
        assert_eq!(
            cache.inner.network.stalled_bytes_in_flight(),
            mib,
            "stalled owner remains marked stalled until it resumes or drops"
        );

        if resume_stalled {
            first_gate.open();
            assert_eq!(block_on(reader1).unwrap(), data);
        } else {
            drop(reader1);
        }

        cache.assert_idle();
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn stalled_merged_get_sender_allows_joined_peer_timeout_bypass() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..2 * mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

    for resume_stalled in [true, false] {
        let blocker_gate = Arc::new(ManualGate::default());
        let merged_gate = Arc::new(ManualGate::default());
        let sleeps = GatedSleeps::default();
        let source = TestStorage::gated_sequence(
            data.clone(),
            [
                Some(Arc::clone(&blocker_gate)),
                Some(Arc::clone(&merged_gate)),
                None,
            ],
        );
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(6 << 20)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(2 * mib, std::time::Duration::from_secs(1))
            .with_waiting_gets_merged(2 * mib)
            .with_sleep(sleeps.make_sleep())
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
            .build()
            .unwrap();

        let blocker_file = cache.open("blocker", Some("v1".into()), 2 * mib);
        let merged_file = cache.open("merged", Some("v1".into()), 2 * mib);
        let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

        // Reader 0 occupies the full 2 MiB network cap.
        let mut blocker = Box::pin(blocker_file.read(0..2 * mib, None));
        assert!(blocker.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), 2 * mib);

        // Reader 1 (block 0) and Reader 2 (block 1) queue as adjacent waiting GETs.
        let mut joined_peer = Box::pin(merged_file.read(0..mib, None));
        let mut merged_sender = Box::pin(merged_file.read(mib..2 * mib, None));
        assert!(joined_peer.as_mut().poll(&mut cx).is_pending());
        assert!(merged_sender.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 2);

        // Finish blocker so GetQueue admits Reader 1 + Reader 2 as one merged 2 MiB GET.
        blocker_gate.open();
        assert_eq!(block_on(blocker).unwrap(), data);

        // Poll merged_sender: starts the merged 0..2 MiB GET and stalls on merged_gate.
        assert!(merged_sender.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), 2 * mib);

        // Poll joined_peer: receives GetTurn::Joined and starts waiting on JoinedGet::wait_bytes.
        assert!(joined_peer.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 3);

        // Fire JoinedGet's wait_bytes timeout: joined_peer re-enters GetQueue with merging
        // disabled and waits behind the stalled merged sender's 2 MiB cap.
        sleeps.open(2);
        assert!(joined_peer.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleeps.len(), 4);

        // Fire GetQueue's stall timeout: joined_peer takes a bounded recovery place and
        // fetches solo 0..1 MiB without re-merging.
        sleeps.open(3);
        assert_eq!(block_on(joined_peer).unwrap(), data.slice(..mib as usize));
        assert_eq!(
            source.recorded_ranges(),
            [
                ("blocker".to_owned(), 0..2 * mib),
                ("merged".to_owned(), 0..2 * mib),
                ("merged".to_owned(), 0..mib),
            ]
        );
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 2 * mib);

        if resume_stalled {
            merged_gate.open();
            assert_eq!(
                block_on(merged_sender).unwrap(),
                data.slice(mib as usize..2 * mib as usize)
            );
        } else {
            drop(merged_sender);
        }

        cache.assert_idle();
    }
}

#[cfg(not(feature = "shuttle"))]
#[derive(Default)]
struct VirtualClock {
    state: Mutex<VirtualClockState>,
}

#[cfg(not(feature = "shuttle"))]
#[derive(Default)]
struct VirtualClockState {
    now: std::time::Duration,
    next_id: u64,
    timers: std::collections::BTreeMap<(std::time::Duration, u64), Option<std::task::Waker>>,
}

#[cfg(not(feature = "shuttle"))]
struct VirtualSleep {
    clock: Arc<VirtualClock>,
    deadline: std::time::Duration,
    id: u64,
    armed: bool,
}

#[cfg(not(feature = "shuttle"))]
impl std::future::Future for VirtualSleep {
    type Output = ();

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        let this = self.get_mut();
        let mut state = this.clock.state.lock().unwrap();
        if state.now >= this.deadline {
            state.timers.remove(&(this.deadline, this.id));
            this.armed = false;
            std::task::Poll::Ready(())
        } else {
            state
                .timers
                .insert((this.deadline, this.id), Some(cx.waker().clone()));
            std::task::Poll::Pending
        }
    }
}

#[cfg(not(feature = "shuttle"))]
impl Drop for VirtualSleep {
    fn drop(&mut self) {
        if self.armed {
            self.clock
                .state
                .lock()
                .unwrap()
                .timers
                .remove(&(self.deadline, self.id));
        }
    }
}

#[cfg(not(feature = "shuttle"))]
impl VirtualClock {
    fn sleep(
        self: &Arc<Self>,
        duration: std::time::Duration,
    ) -> futures_util::future::BoxFuture<'static, ()> {
        let clock = Arc::clone(self);
        let (deadline, id) = {
            let mut state = clock.state.lock().unwrap();
            let id = state.next_id;
            state.next_id += 1;
            let deadline = state.now + duration;
            state.timers.insert((deadline, id), None);
            (deadline, id)
        };
        Box::pin(VirtualSleep {
            clock,
            deadline,
            id,
            armed: true,
        })
    }

    fn drive<F: std::future::Future>(&self, future: F) -> F::Output {
        let (woken, waker) = CountingWaker::new();
        let mut cx = std::task::Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            let _ = woken.take();
            if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return output;
            }
            if woken.take() > 0 {
                continue;
            }
            let wakers = {
                let mut state = self.state.lock().unwrap();
                let (&(next_deadline, _), _) = state
                    .timers
                    .iter()
                    .next()
                    .expect("virtual clock has no pending timer to advance");
                state.now = next_deadline;
                let mut ready = Vec::new();
                while let Some((&(deadline, _), _)) = state.timers.iter().next() {
                    if deadline > state.now {
                        break;
                    }
                    if let Some((_, Some(waker))) = state.timers.pop_first() {
                        ready.push(waker);
                    }
                }
                ready
            };
            for waker in wakers {
                waker.wake();
            }
        }
    }
}

#[cfg(not(feature = "shuttle"))]
struct ActiveGetGuard {
    active: Arc<AtomicUsize>,
    active_non_stalled: Option<Arc<AtomicUsize>>,
}

#[cfg(not(feature = "shuttle"))]
impl Drop for ActiveGetGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        if let Some(active) = &self.active_non_stalled {
            active.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[cfg(not(feature = "shuttle"))]
struct PacedSource {
    clock: Arc<VirtualClock>,
    latency: std::time::Duration,
    stalled_path: Option<String>,
    stalled_gate: Arc<ManualGate>,
    total_gets: AtomicUsize,
    active_gets: Arc<AtomicUsize>,
    max_concurrent_gets: AtomicUsize,
    active_non_stalled: Arc<AtomicUsize>,
    max_concurrent_non_stalled: AtomicUsize,
}

#[cfg(not(feature = "shuttle"))]
impl PacedSource {
    fn new(
        clock: Arc<VirtualClock>,
        latency: std::time::Duration,
        stalled_path: Option<String>,
        stalled_gate: Arc<ManualGate>,
    ) -> Self {
        Self {
            clock,
            latency,
            stalled_path,
            stalled_gate,
            total_gets: AtomicUsize::new(0),
            active_gets: Arc::new(AtomicUsize::new(0)),
            max_concurrent_gets: AtomicUsize::new(0),
            active_non_stalled: Arc::new(AtomicUsize::new(0)),
            max_concurrent_non_stalled: AtomicUsize::new(0),
        }
    }

    fn bytes_for(path: &str, len: u64) -> Bytes {
        let seed = path
            .bytes()
            .fold(0u8, |acc, byte| acc.wrapping_mul(31).wrapping_add(byte));
        Bytes::from(
            (0..len)
                .map(|offset| ((offset % 251) as u8) ^ seed)
                .collect::<Vec<_>>(),
        )
    }
}

#[cfg(not(feature = "shuttle"))]
#[async_trait]
impl RemoteStorage for PacedSource {
    async fn get(
        &self,
        path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        self.total_gets.fetch_add(1, Ordering::Relaxed);
        let is_stalled = self.stalled_path.as_deref() == Some(path);
        let now_active = self.active_gets.fetch_add(1, Ordering::AcqRel) + 1;
        self.max_concurrent_gets
            .fetch_max(now_active, Ordering::AcqRel);
        let non_stalled = if is_stalled {
            None
        } else {
            let now_non_stalled = self.active_non_stalled.fetch_add(1, Ordering::AcqRel) + 1;
            self.max_concurrent_non_stalled
                .fetch_max(now_non_stalled, Ordering::AcqRel);
            Some(Arc::clone(&self.active_non_stalled))
        };
        let guard = ActiveGetGuard {
            active: Arc::clone(&self.active_gets),
            active_non_stalled: non_stalled,
        };
        let payload = Self::bytes_for(path, range.end - range.start);
        if is_stalled {
            let gate = Arc::clone(&self.stalled_gate);
            return Ok(Box::pin(stream::unfold(
                Some((payload, guard)),
                move |pending| {
                    let gate = Arc::clone(&gate);
                    async move {
                        let (bytes, guard) = pending?;
                        gate.wait().await;
                        drop(guard);
                        Some((Ok(bytes), None))
                    }
                },
            )));
        }
        let clock = Arc::clone(&self.clock);
        let latency = self.latency;
        Ok(Box::pin(stream::unfold(
            Some((payload, guard)),
            move |pending| {
                let clock = Arc::clone(&clock);
                async move {
                    let (bytes, guard) = pending?;
                    clock.sleep(latency).await;
                    drop(guard);
                    Some((Ok(bytes), None))
                }
            },
        )))
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn sustained_network_congestion_never_exceeds_bytes_in_flight_cap() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let clock = Arc::new(VirtualClock::default());
    let source = Arc::new(PacedSource::new(
        Arc::clone(&clock),
        std::time::Duration::from_millis(15),
        None,
        Arc::new(ManualGate::default()),
    ));
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(10 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(mib, std::time::Duration::from_secs(1))
        .with_sleep({
            let clock = Arc::clone(&clock);
            move |duration| clock.sleep(duration)
        })
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(35))
        .build()
        .unwrap();

    let paths: Vec<String> = (0..8).map(|i| format!("congested-{i}")).collect();
    let files: Vec<_> = paths
        .iter()
        .map(|path| cache.open(path.clone(), Some("v1".into()), mib))
        .collect();
    let reads = futures_util::future::join_all(files.iter().map(|file| file.read(0..mib, None)));
    let results = clock.drive(reads);

    for (path, result) in paths.iter().zip(results) {
        assert_eq!(result.unwrap(), PacedSource::bytes_for(path, mib));
    }
    assert_eq!(source.total_gets.load(Ordering::Relaxed), 8);
    assert_eq!(
        source.max_concurrent_gets.load(Ordering::Acquire),
        1,
        "active network progress must never bypass the 1 MiB bytes_in_flight cap"
    );
    assert_eq!(cache.inner.network.bytes_in_flight(), 0);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn stalled_owner_and_four_queued_peers_cap_concurrent_recovery_gets_at_one() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    for resume_stalled in [true, false] {
        let clock = Arc::new(VirtualClock::default());
        let stalled_gate = Arc::new(ManualGate::default());
        let source = Arc::new(PacedSource::new(
            Arc::clone(&clock),
            std::time::Duration::from_millis(15),
            Some("stalled-owner".to_owned()),
            Arc::clone(&stalled_gate),
        ));
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(8 << 20)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(mib, std::time::Duration::from_secs(1))
            .with_sleep({
                let clock = Arc::clone(&clock);
                move |duration| clock.sleep(duration)
            })
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(35))
            .build()
            .unwrap();

        let owner_file = cache.open("stalled-owner", Some("v1".into()), mib);
        let mut stalled_owner = Box::pin(owner_file.read(0..mib, None));
        let waker = futures_util::task::noop_waker_ref();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(stalled_owner.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), mib);

        let peer_paths: Vec<String> = (0..4).map(|i| format!("peer-{i}")).collect();
        let peer_files: Vec<_> = peer_paths
            .iter()
            .map(|path| cache.open(path.clone(), Some("v1".into()), mib))
            .collect();
        let peer_reads =
            futures_util::future::join_all(peer_files.iter().map(|file| file.read(0..mib, None)));
        let results = clock.drive(peer_reads);

        for (path, result) in peer_paths.iter().zip(results) {
            assert_eq!(result.unwrap(), PacedSource::bytes_for(path, mib));
        }
        assert_eq!(source.total_gets.load(Ordering::Relaxed), 5);
        assert_eq!(
            source.max_concurrent_non_stalled.load(Ordering::Acquire),
            1,
            "at most 1 recovery GET may run at a time under a 1 MiB cap"
        );
        assert_eq!(
            source.max_concurrent_gets.load(Ordering::Acquire),
            2,
            "at most 1 frozen owner stream + 1 active recovery GET"
        );
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), mib);

        if resume_stalled {
            stalled_gate.open();
            assert_eq!(
                block_on(stalled_owner).unwrap(),
                PacedSource::bytes_for("stalled-owner", mib)
            );
        } else {
            drop(stalled_owner);
        }

        cache.assert_idle();
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn stalled_recovery_get_after_original_owner_departs_still_recovers_next_reader() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let gate_a = Arc::new(ManualGate::default());
    let gate_b = Arc::new(ManualGate::default());
    let sleeps = GatedSleeps::default();
    let source = TestStorage::gated_sequence(data.clone(), [Some(gate_a), Some(gate_b), None]);
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(mib, std::time::Duration::from_secs(1))
        .with_sleep(sleeps.make_sleep())
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
        .build()
        .unwrap();

    let file_a = cache.open("file-a", Some("v1".into()), mib);
    let file_b = cache.open("file-b", Some("v1".into()), mib);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

    // 1. GET A takes the 1 MiB permit and stalls.
    let mut reader_a = Box::pin(file_a.read(0..mib, None));
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);

    // 2. GET B queues behind A, then recovers after its timeout and also stalls.
    let mut reader_b = Box::pin(file_b.read(0..mib, None));
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 1);
    sleeps.open(0);
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), mib);
    assert_eq!(source.get_count(), 2);

    // 3. A drops and returns its stalled permit while B remains stalled.
    drop(reader_a);
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);

    // 4. Reader C requests B's block: evicts B's InFlight claim on timeout 1, then
    //    marks B stalled in GetQueue on timeout 2 and completes with the expected bytes.
    let mut reader_c = Box::pin(file_b.read(0..mib, None));
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 2);

    sleeps.open(1);
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 3);
    assert_eq!(source.get_count(), 2);

    sleeps.open(2);
    assert_eq!(block_on(reader_c).unwrap(), data);
    assert_eq!(source.get_count(), 3);
    assert_eq!(cache.inner.network.bytes_in_flight(), 0);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), mib);

    drop(reader_b);
    cache.assert_idle();
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn resumed_owner_progress_prevents_recovery_admission_on_waiter_cancellation() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let gate_a1 = Arc::new(ManualGate::default());
    let gate_a2 = Arc::new(ManualGate::default());
    let gate_b = Arc::new(ManualGate::default());
    let sleeps = GatedSleeps::default();
    let source = TestStorage::two_stage(
        Arc::clone(&gate_a1),
        Arc::clone(&gate_a2),
        Arc::clone(&gate_b),
    );
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(10 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(2 * mib, std::time::Duration::from_secs(1))
        .with_waiting_gets_merged(0)
        .with_sleep(sleeps.make_sleep())
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
        .build()
        .unwrap();

    let file_a = cache.open("file-a", Some("v1".into()), 2 * mib);
    let file_b = cache.open("file-b", Some("v1".into()), mib);
    let file_c = cache.open("file-c", Some("v1".into()), 2 * mib);
    let file_d = cache.open("file-d", Some("v1".into()), mib);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

    // 1. A (2 MiB) takes the full 2 MiB cap and stalls on chunk 1.
    let mut reader_a = Box::pin(file_a.read(0..2 * mib, None));
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.bytes_in_flight(), 2 * mib);

    // 2. B (1 MiB) queues behind A, marks A stalled after 1 timeout, and stays open on gate_b.
    let mut reader_b = Box::pin(file_b.read(0..mib, None));
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 1);
    sleeps.open(0);
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cache.inner.network.bytes_in_flight(), mib);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 2 * mib);

    // 3. C (2 MiB) and D (1 MiB) queue behind B (1 MiB + 2 MiB > 2 MiB holds up C and D).
    let mut reader_c = Box::pin(file_c.read(0..2 * mib, None));
    let mut reader_d = Box::pin(file_d.read(0..mib, None));
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert!(reader_d.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.get_count(), 2);

    // 4. Stalled owner A resumes and lands chunk 1 (1 MiB), restoring A's 2 MiB active cost.
    gate_a1.open();
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());

    // 5. C cancels: because A resumed (3 MiB active > 2 MiB cap), D must NOT be admitted.
    drop(reader_c);
    assert!(reader_d.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        source.get_count(),
        2,
        "resumed owner A must count against bytes_in_flight so D is not admitted early"
    );
    assert_eq!(cache.inner.network.bytes_in_flight(), 3 * mib);
    assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);

    // 6. Completing A drops active bytes to B's 1 MiB, admitting D (1 MiB + 1 MiB <= 2 MiB).
    gate_a2.open();
    assert_eq!(
        block_on(reader_a).unwrap(),
        PacedSource::bytes_for("file-a", 2 * mib)
    );
    assert_eq!(
        block_on(reader_d).unwrap(),
        PacedSource::bytes_for("file-d", mib)
    );
    gate_b.open();
    assert_eq!(
        block_on(reader_b).unwrap(),
        PacedSource::bytes_for("file-b", mib)
    );

    cache.assert_idle();
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn instant_replacement_timer_after_sibling_recovery_preserves_waiter_wakeup() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let gate_a = Arc::new(ManualGate::default());
    let gate_b = Arc::new(ManualGate::default());
    // Gate 0 = B's timer, Gate 1 = C's first timer, Gate 2 = C's replacement timer (pre-opened!).
    let pre_opened = Arc::new(ManualGate::default());
    pre_opened.open();
    let planned_sleeps = Arc::new(Mutex::new(std::collections::VecDeque::from([
        Arc::new(ManualGate::default()),
        Arc::new(ManualGate::default()),
        pre_opened,
    ])));
    let issued_sleeps = Arc::new(Mutex::new(Vec::<Arc<ManualGate>>::new()));
    let source = TestStorage::gated_sequence(data.clone(), [Some(gate_a), Some(gate_b), None]);
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(6 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(mib, std::time::Duration::from_secs(1))
        .with_sleep({
            let planned = Arc::clone(&planned_sleeps);
            let issued = Arc::clone(&issued_sleeps);
            move |_| {
                let gate = planned.lock().unwrap().pop_front().unwrap_or_else(|| {
                    let ready = Arc::new(ManualGate::default());
                    ready.open();
                    ready
                });
                issued.lock().unwrap().push(Arc::clone(&gate));
                Box::pin(async move {
                    gate.wait().await;
                })
            }
        })
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
        .build()
        .unwrap();

    let file_a = cache.open("file-a", Some("v1".into()), mib);
    let file_b = cache.open("file-b", Some("v1".into()), mib);
    let file_c = cache.open("file-c", Some("v1".into()), mib);
    let mut noop_cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    let (c_wakes, c_waker) = CountingWaker::new();
    let mut c_cx = std::task::Context::from_waker(&c_waker);

    // 1. A occupies the 1 MiB cap and stalls; B and C queue behind A.
    let mut reader_a = Box::pin(file_a.read(0..mib, None));
    let mut reader_b = Box::pin(file_b.read(0..mib, None));
    let mut reader_c = std::pin::pin!(file_c.read(0..mib, None));
    assert!(reader_a.as_mut().poll(&mut noop_cx).is_pending());
    assert!(reader_b.as_mut().poll(&mut noop_cx).is_pending());
    assert!(reader_c.as_mut().poll(&mut c_cx).is_pending());
    assert_eq!(issued_sleeps.lock().unwrap().len(), 2);

    // 2. C's first timer expires first: recovery admits B (which stalls on gate_b),
    //    and C's replacement timer is already Ready on its first poll.
    issued_sleeps.lock().unwrap()[1].open();
    let _ = c_wakes.take();
    assert!(reader_c.as_mut().poll(&mut c_cx).is_pending());
    assert!(reader_b.as_mut().poll(&mut noop_cx).is_pending());
    assert!(
        c_wakes.take() > 0,
        "an immediately-ready replacement timer must self-wake C rather than stranding it"
    );

    // 3. Driving C strictly on scheduled wakes completes C without any unscheduled forced poll.
    let got_c = loop {
        match reader_c.as_mut().poll(&mut c_cx) {
            std::task::Poll::Ready(res) => break res.unwrap(),
            std::task::Poll::Pending => {
                assert!(
                    c_wakes.take() > 0,
                    "C returned Pending without scheduling a wake"
                );
            }
        }
    };
    assert_eq!(got_c, data);
    drop(reader_a);
    drop(reader_b);
    cache.assert_idle();
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn resumed_owner_that_stalls_again_recovers_after_one_timeout() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let gate_a1 = Arc::new(ManualGate::default());
    let gate_a2 = Arc::new(ManualGate::default());
    let gate_b = Arc::new(ManualGate::default());
    let sleeps = GatedSleeps::default();
    let source = TestStorage::two_stage(Arc::clone(&gate_a1), gate_a2, gate_b);
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(6 << 20)
        .with_read_policy(FetchRuns::default())
        .with_network_rate(mib, std::time::Duration::from_secs(1))
        .with_waiting_gets_merged(0)
        .with_sleep(sleeps.make_sleep())
        .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
        .build()
        .unwrap();

    let file_a = cache.open("file-a", Some("v1".into()), mib);
    let file_b = cache.open("file-b", Some("v1".into()), mib);
    let file_c = cache.open("file-c", Some("v1".into()), mib);
    let mut cx = std::task::Context::from_waker(futures_util::task::noop_waker_ref());

    // 1. A stalls; B recovers after 1 timeout and also stalls.
    let mut reader_a = Box::pin(file_a.read(0..mib, None));
    let mut reader_b = Box::pin(file_b.read(0..mib, None));
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    sleeps.open(0);
    assert!(reader_b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.get_count(), 2);

    // 2. C queues, then A resumes, delivers 512 KiB, and stalls again on gate_a2.
    let mut reader_c = Box::pin(file_c.read(0..mib, None));
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 2);
    gate_a1.open();
    assert!(reader_a.as_mut().poll(&mut cx).is_pending());

    // 3. C's initial timer expires, observes A's progress, and resets to one fresh window.
    sleeps.open(1);
    assert!(reader_c.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sleeps.len(), 3);
    assert_eq!(source.get_count(), 2);

    // 4. After that single full timeout with zero progress, C must start immediately.
    sleeps.open(2);
    assert_eq!(
        block_on(reader_c).unwrap(),
        PacedSource::bytes_for("file-c", mib)
    );
    assert_eq!(source.get_count(), 3);

    drop(reader_a);
    drop(reader_b);
    cache.assert_idle();
}

#[cfg(all(unix, not(feature = "shuttle")))]
#[test]
fn shared_client_shutdown_returns_invalid_argument_while_owner_flushes_log() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("shared.cache");
    let log_path = dir.path().join("shared.log");
    let data = Bytes::from(vec![0x7Cu8; mib as usize]);
    let source = TestStorage::bytes(data.clone());

    let build = || {
        RemoteCache::builder(source.clone())
            .with_memory_capacity(mib)
            .with_disk_file(&cache_path, 4 * mib)
            .with_log_file(&log_path)
            .with_direct_io(false)
            .with_multiprocess_sharing()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };

    let owner = build();
    let client = build();

    let cf = client.open("shared-obj", Some("v1".into()), mib);
    assert_eq!(
        block_on(cf.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );

    let client_res = block_on(client.shutdown());
    assert!(
        matches!(client_res, Err(crate::Error::InvalidArgument(_))),
        "shared client shutdown must return InvalidArgument, got {client_res:?}"
    );

    let len_before = std::fs::metadata(&log_path).unwrap().len();
    block_on(owner.shutdown()).unwrap();
    let len_after = std::fs::metadata(&log_path).unwrap().len();
    assert!(
        len_after > len_before,
        "owner shutdown must flush pending persistence log entries ({len_before} -> {len_after})"
    );
}

#[cfg(feature = "shuttle")]
#[test]
fn concurrent_admit_committed_races_remote_file_read_safely() {
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;
    use shuttle::future::block_on;

    let mib = crate::cache::BLOCK_SIZE_U64;
    let payload = Bytes::from(
        (0..(mib + 4096 + 73) as usize)
            .map(|i| ((i * 11 + 5) % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let len = payload.len() as u64;
    let read_start = mib - 317;
    let expected = payload.slice(read_start as usize..);

    TestSchedule::iterations(64, move || {
        let source = TestStorage::split_bytes(payload.clone());
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();

        let writer_cache = cache.clone();
        let writer_pieces = [
            Bytes::new(),
            payload.slice(0..513),
            Bytes::new(),
            payload.slice(513..mib as usize + 19),
            payload.slice(mib as usize + 19..),
        ];
        let writer = thread::spawn(move || {
            block_on(writer_cache.admit_committed("raced/object", Some("v1".into()), writer_pieces))
        });

        let reader_cache = cache.clone();
        let expected_read = expected.clone();
        let reader = thread::spawn(move || {
            let file = reader_cache.open("raced/object", Some("v1".into()), len);
            let bytes = block_on(file.read(read_start..len, None)).unwrap();
            assert_eq!(bytes, expected_read);
            assert_eq!(
                bytes.as_ptr() as usize % crate::PAGE_SIZE,
                (read_start % crate::PAGE_SIZE_U64) as usize
            );
        });

        let admitted = writer.join().unwrap();
        reader.join().unwrap();
        assert_eq!(admitted.size(), len);
        assert_eq!(admitted.try_read_memory(0..len), Some(payload.clone()));
    });
}
