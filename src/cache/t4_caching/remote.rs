use std::fmt;
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;

use super::{Cache, CacheBuilder};
use crate::cache::network::{RangeReader, RemoteByteStream, RemoteError, RemoteResult};
use crate::cache::policy::ReadIntent;
use crate::cache::read_output::ReadOutput;
use crate::io::sync::Arc;

/// A source of byte ranges. The caller supplies all metadata at open time.
#[async_trait]
pub trait RemoteStorage: Send + Sync {
    /// Return exactly the requested bytes in order. If the version differs,
    /// return an error. For immutable paths, T4 passes `None`.
    ///
    /// Returned streams must produce pieces independently without blocking on
    /// earlier `Bytes` pieces being dropped: T4 may retain received chunks
    /// across a block (for example, while coalescing merged GETs or handing a
    /// discarded block's pieces to waiting reads).
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream>;
}

/// A cache over a read-only source. A clone shares the cache.
#[derive(Clone)]
pub struct RemoteCache {
    inner: Cache<Arc<dyn RemoteStorage>>,
}

impl fmt::Debug for RemoteCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteCache").finish_non_exhaustive()
    }
}

/// See [`CacheBuilder`] for configuration methods.
pub type RemoteCacheBuilder = CacheBuilder<RemoteCache>;

impl RemoteCache {
    pub fn builder(storage: Arc<dyn RemoteStorage>) -> RemoteCacheBuilder {
        CacheBuilder::new("RemoteCacheBuilder", |cache_store, network| Self {
            inner: Cache::new(storage, cache_store, network),
        })
    }

    /// This call sends no HEAD request. With `None`, the caller promises that
    /// the path always names the same bytes, even after a restart.
    /// The `ObjectStore` adapter bypasses the cache for objects that lack an ETag.
    ///
    /// Paths up to 1024 bytes are cached when versioned, or 1023 bytes when
    /// `version` is `None` (one byte is reserved for the immutable key prefix);
    /// longer paths bypass the cache and read straight from [`RemoteStorage`].
    pub fn open(&self, path: impl Into<String>, version: Option<String>, size: u64) -> RemoteFile {
        let path = path.into();
        // The index, log and shared protocol preserve raw path bytes. No UTF-8
        // path starts with 0xff, even for a version equal to the empty string.
        let immutable_key = version
            .is_none()
            .then(|| [RemoteFile::IMMUTABLE_PREFIX, path.as_bytes()].concat());
        RemoteFile {
            cache: self.clone(),
            path,
            version,
            size,
            immutable_key,
        }
    }
}

/// A file with caller-supplied metadata.
#[derive(Clone)]
pub struct RemoteFile {
    cache: RemoteCache,
    path: String,
    version: Option<String>,
    size: u64,
    immutable_key: Option<Vec<u8>>,
}

impl fmt::Debug for RemoteFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteFile")
            .field("path", &self.path)
            .field("version", &self.version)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl RemoteFile {
    const IMMUTABLE_PREFIX: &[u8] = &[0xff];

    pub(in crate::cache) fn policy_path(key: &[u8]) -> &[u8] {
        key.strip_prefix(Self::IMMUTABLE_PREFIX).unwrap_or(key)
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    fn key(&self) -> (&[u8], &str) {
        (
            self.immutable_key
                .as_deref()
                .unwrap_or(self.path.as_bytes()),
            self.version.as_deref().unwrap_or_default(),
        )
    }

    fn bounded(&self, range: Range<u64>) -> crate::Result<Range<u64>> {
        let end = range.end.min(self.size);
        if range.start >= end {
            return Err(crate::Error::RangeOutOfBounds);
        }
        Ok(range.start..end)
    }

    /// Read from local memory only. A miss or invalid range returns `None`.
    /// When `Some(bytes)` is returned, the bytes' address agrees with their file offset mod 4 KiB.
    pub fn try_read_memory(&self, range: Range<u64>) -> Option<Bytes> {
        let (path, tag) = self.key();
        self.cache.inner.cache_store.try_read_memory(
            path,
            tag,
            self.size,
            self.bounded(range).ok()?,
        )
    }

    /// Read a nonempty range, clamped to the file size. The bytes' address agrees with their file
    /// offset mod 4 KiB.
    pub async fn read(&self, range: Range<u64>, intent: Option<ReadIntent>) -> RemoteResult<Bytes> {
        let range = self.bounded(range)?;
        let (path, tag) = self.key();
        if let Some(bytes) =
            self.cache
                .inner
                .try_read_resident_block(path, tag, self.size, range.clone(), intent)
        {
            return Ok(bytes);
        }
        self.read_slow(range, intent).await
    }

    async fn read_slow(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> RemoteResult<Bytes> {
        let (path, tag) = self.key();
        match self
            .cache
            .inner
            .read_through_slow(self, path, tag, self.size, range.clone(), intent)
            .await?
        {
            Some(bytes) => Ok(bytes),
            None => ReadOutput::collect_range::<Self>(self.get(range.clone()).await?, range).await,
        }
    }
}

impl RangeReader for RemoteFile {
    type Error = RemoteError;
    type Body = RemoteByteStream;

    fn path(&self) -> &str {
        &self.path
    }

    async fn get(&self, range: Range<u64>) -> RemoteResult<RemoteByteStream> {
        self.cache
            .inner
            .backend
            .get(&self.path, self.version.as_deref(), range)
            .await
    }

    fn cache_error(error: crate::io::error::Error) -> RemoteError {
        Box::new(error)
    }

    fn wrong_length(message: String) -> RemoteError {
        message.into()
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use super::*;
    use crate::cache::ChunkId;
    use crate::cache::policy::{
        Admit, BlockRead, DiskHit, FetchRuns, FixedPlacementPolicy, Io, IoEvent, LocatedRead,
        MemoryVictim, PlacementPolicy, ReadPlan, ReadPolicy, Tier,
    };
    use futures_util::stream;
    use pollster::block_on;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Source {
        gets: Mutex<Vec<(String, Option<String>)>>,
    }

    #[async_trait]
    impl RemoteStorage for Source {
        async fn get(
            &self,
            path: &str,
            version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            self.gets
                .lock()
                .unwrap()
                .push((path.to_owned(), version.map(str::to_owned)));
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
        }
    }

    impl Source {
        fn builder(self: &Arc<Self>) -> RemoteCacheBuilder {
            RemoteCache::builder(self.clone()).with_memory_capacity(8 << 20)
        }

        #[cfg(unix)]
        fn disk_builder(self: &Arc<Self>, dir: &tempfile::TempDir) -> RemoteCacheBuilder {
            self.builder()
                .with_disk_file(dir.path().join("cache"), 8 << 20)
                .with_log_file(dir.path().join("log"))
        }
    }

    #[test]
    fn immutable_and_versioned_reads_use_distinct_keys() {
        let source = Arc::new(Source::default());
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
        assert!(source.gets.lock().unwrap().is_empty());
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
            *source.gets.lock().unwrap(),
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

    #[cfg(unix)]
    #[test]
    fn shared_cache_preserves_immutable_keys_across_restart() {
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(Source::default());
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
        assert_eq!(source.gets.lock().unwrap().len(), cases.len());
    }

    struct PatternSource {
        data: Bytes,
        gets: AtomicUsize,
    }

    #[async_trait]
    impl RemoteStorage for PatternSource {
        async fn get(
            &self,
            _path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            self.gets.fetch_add(1, Ordering::Relaxed);
            let slice = self.data.slice(range.start as usize..range.end as usize);
            Ok(Box::pin(stream::iter([Ok(slice)])))
        }
    }

    #[test]
    fn reads_preserve_page_offset_alignment_on_cached_and_fallback_paths() {
        let data = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let source = Arc::new(PatternSource {
            data: data.clone(),
            gets: AtomicUsize::new(0),
        });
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
        assert_eq!(source.gets.load(Ordering::Relaxed), 1);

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
        assert_eq!(source.gets.load(Ordering::Relaxed), 2);

        // Same 1024-byte path WITH a version still caches.
        let versioned_long = cache.open(long_path, Some("v1".into()), data.len() as u64);
        let first = block_on(versioned_long.read(range.clone(), None)).unwrap();
        assert_eq!(first, expected);
        assert_eq!(first.as_ptr() as usize % crate::PAGE_SIZE, offset as usize);
        assert_eq!(
            versioned_long.try_read_memory(range.clone()),
            Some(expected.clone())
        );
        assert_eq!(source.gets.load(Ordering::Relaxed), 3);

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
        assert_eq!(source.gets.load(Ordering::Relaxed), 4);
    }

    struct MismatchedBodySource {
        chunks: Mutex<Vec<Bytes>>,
        polls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl RemoteStorage for MismatchedBodySource {
        async fn get(
            &self,
            _path: &str,
            _version: Option<&str>,
            _range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            let chunks = std::mem::take(&mut *self.chunks.lock().unwrap());
            let polls = Arc::clone(&self.polls);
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
        }
    }

    #[test]
    fn short_and_oversized_remote_bodies_fail_fast() {
        let polls = Arc::new(AtomicUsize::new(0));
        let source = Arc::new(MismatchedBodySource {
            chunks: Mutex::new(vec![Bytes::from_static(b"ab")]),
            polls: Arc::clone(&polls),
        });
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();
        // Force ReadOutput::collect_range fallback using a >1023-byte immutable path.
        let file = cache.open("x".repeat(1024), None, 4);
        assert!(block_on(file.read(0..4, None)).is_err());
        assert_eq!(polls.load(Ordering::Relaxed), 1);

        // Oversized first chunk must fail without polling the trailing chunk.
        polls.store(0, Ordering::Relaxed);
        *source.chunks.lock().unwrap() = vec![
            Bytes::from_static(b"abcde"),
            Bytes::from_static(b"never-polled"),
        ];
        assert!(block_on(file.read(0..4, None)).is_err());
        assert_eq!(polls.load(Ordering::Relaxed), 1);
    }

    struct RecordingPlacement {
        inner: FixedPlacementPolicy,
        paths: Arc<Mutex<Vec<Vec<u8>>>>,
    }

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

    struct RecordingReads {
        inner: FetchRuns,
        plan_paths: Arc<Mutex<Vec<Vec<u8>>>>,
        io_paths: Arc<Mutex<Vec<Vec<u8>>>>,
    }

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

    #[test]
    fn policies_observe_unprefixed_path_for_immutable_files() {
        let data = Bytes::from_static(b"hello world");
        let source = Arc::new(PatternSource {
            data: data.clone(),
            gets: AtomicUsize::new(0),
        });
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

    struct MultiPieceGatedSource {
        data: Bytes,
        gets: AtomicUsize,
        gate: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    }

    #[async_trait]
    impl RemoteStorage for MultiPieceGatedSource {
        async fn get(
            &self,
            _path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            self.gets.fetch_add(1, Ordering::Relaxed);
            let body = self.data.slice(range.start as usize..range.end as usize);
            let mut rest = body;
            let first = rest.split_to(8193.min(rest.len()));
            let second = rest.split_to(8192.min(rest.len()));
            let third = rest;
            let gate = self.gate.lock().unwrap().take();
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
        }
    }

    #[test]
    fn discarded_multi_piece_waiter_receives_aligned_bytes_from_single_get() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let (first_landed_tx, first_landed_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let source = Arc::new(MultiPieceGatedSource {
            data: data.clone(),
            gets: AtomicUsize::new(0),
            gate: Mutex::new(Some((first_landed_tx, release_rx))),
        });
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
        assert_eq!(source.gets.load(Ordering::Relaxed), 1);

        // Discarded blocks are never cached: a subsequent read issues a new GET.
        let again = cache.open("discarded", Some("v1".into()), mib);
        assert_eq!(
            block_on(again.read(0..10, None)).unwrap(),
            data.slice(0..10)
        );
        assert_eq!(source.gets.load(Ordering::Relaxed), 2);
    }

    #[derive(Default)]
    struct ManualGate {
        state: Mutex<ManualGateState>,
    }

    #[derive(Default)]
    struct ManualGateState {
        open: bool,
        wakers: Vec<std::task::Waker>,
    }

    impl ManualGate {
        async fn wait(&self) {
            std::future::poll_fn(|cx| {
                let mut state = self.state.lock().unwrap();
                if state.open {
                    std::task::Poll::Ready(())
                } else {
                    state.wakers.push(cx.waker().clone());
                    std::task::Poll::Pending
                }
            })
            .await
        }

        fn open(&self) {
            let wakers = {
                let mut state = self.state.lock().unwrap();
                state.open = true;
                std::mem::take(&mut state.wakers)
            };
            for waker in wakers {
                waker.wake();
            }
        }
    }

    struct StallFirstGetSource {
        data: Bytes,
        gets: AtomicUsize,
        first_gate: Arc<ManualGate>,
    }

    #[async_trait]
    impl RemoteStorage for StallFirstGetSource {
        async fn get(
            &self,
            _path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            let get_number = self.gets.fetch_add(1, Ordering::Relaxed);
            let slice = self.data.slice(range.start as usize..range.end as usize);
            if get_number == 0 {
                let gate = Arc::clone(&self.first_gate);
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
        }
    }

    #[test]
    fn in_flight_wait_timeout_builder_validation() {
        let source = Arc::new(Source::default());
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

    #[test]
    fn stalled_owner_reader_evicts_and_recovers_when_resumed_or_dropped() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

        for resume_stalled in [true, false] {
            let first_gate = Arc::new(ManualGate::default());
            let sleep_gate = Arc::new(ManualGate::default());
            let source = Arc::new(StallFirstGetSource {
                data: data.clone(),
                gets: AtomicUsize::new(0),
                first_gate: Arc::clone(&first_gate),
            });
            let cache = RemoteCache::builder(source.clone())
                .with_memory_capacity(4 << 20)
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
                .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
                .build()
                .unwrap();

            let file = cache.open("stalled", Some("v1".into()), mib);
            let mut reader1 = Box::pin(file.read(0..mib, None));
            let waker = futures_util::task::noop_waker_ref();
            let mut cx = std::task::Context::from_waker(waker);
            assert!(
                reader1.as_mut().poll(&mut cx).is_pending(),
                "reader 1 claims block 0 and stalls on first stream chunk"
            );
            assert_eq!(source.gets.load(Ordering::Relaxed), 1);

            // Stop polling reader 1 while keeping its future alive.
            struct CountingWaker(AtomicUsize);
            impl std::task::Wake for CountingWaker {
                fn wake(self: std::sync::Arc<Self>) {
                    self.wake_by_ref();
                }

                fn wake_by_ref(self: &std::sync::Arc<Self>) {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
            let waker2 =
                std::task::Waker::from(std::sync::Arc::new(CountingWaker(AtomicUsize::new(0))));
            let waker3 =
                std::task::Waker::from(std::sync::Arc::new(CountingWaker(AtomicUsize::new(0))));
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

            sleep_gate.open();
            let (r2, r3) = block_on(futures_util::future::join(reader2, reader3));
            assert_eq!(r2.unwrap(), data);
            assert_eq!(r3.unwrap(), data);
            assert_eq!(
                source.gets.load(Ordering::Relaxed),
                2,
                "peers coalesce onto one replacement GET"
            );

            if resume_stalled {
                first_gate.open();
                assert_eq!(block_on(reader1).unwrap(), data);
            } else {
                drop(reader1);
            }

            assert!(owned.in_flight_is_empty());
            assert_eq!(owned.waiting_reads(), 0);
            assert_eq!(file.try_read_memory(0..mib), Some(data.clone()));
        }
    }

    #[cfg(unix)]
    #[test]
    fn shared_mode_remote_client_timeout_never_invokes_sleep_on_session_thread() {
        let dir = tempfile::tempdir().unwrap();
        let mib = crate::cache::BLOCK_SIZE_U64;
        let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let first_gate = Arc::new(ManualGate::default());
        let source = Arc::new(StallFirstGetSource {
            data: data.clone(),
            gets: AtomicUsize::new(0),
            first_gate: Arc::clone(&first_gate),
        });

        let owner = RemoteCache::builder(source.clone())
            .with_memory_capacity(4 << 20)
            .with_disk_file(dir.path().join("cache"), 8 << 20)
            .with_multiprocess_sharing()
            .with_read_policy(FetchRuns::default())
            .with_sleep(|_| panic!("owner Sleep must never run on t4-session"))
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(50))
            .build()
            .unwrap();
        let client = RemoteCache::builder(source.clone())
            .with_memory_capacity(4 << 20)
            .with_disk_file(dir.path().join("cache"), 8 << 20)
            .with_multiprocess_sharing()
            .with_read_policy(FetchRuns::default())
            .build()
            .unwrap();
        assert!(client.inner.cache_store().owner_connection().is_some());

        let owner_file = owner.open("shared-stalled", Some("v1".into()), mib);
        let mut stalled = Box::pin(owner_file.read(0..mib, None));
        let waker = futures_util::task::noop_waker_ref();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(stalled.as_mut().poll(&mut cx).is_pending());
        assert_eq!(source.gets.load(Ordering::Relaxed), 1);

        let client_file = client.open("shared-stalled", Some("v1".into()), mib);
        assert_eq!(block_on(client_file.read(0..mib, None)).unwrap(), data);
        assert_eq!(source.gets.load(Ordering::Relaxed), 2);

        first_gate.open();
        assert_eq!(block_on(stalled).unwrap(), data);

        let store = owner.inner.cache_store();
        let owned = store.owned().unwrap();
        owned.wait_for_disk_writes();
        assert!(owned.in_flight_is_empty());
        assert_eq!(owned.waiting_reads(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn shared_mode_remote_client_recovers_from_over_thirty_stalled_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let mib = crate::cache::BLOCK_SIZE_U64;
        let blocks = 36u64;
        let len = blocks * mib;
        let data = Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let first_gate = Arc::new(ManualGate::default());
        let source = Arc::new(StallFirstGetSource {
            data: data.clone(),
            gets: AtomicUsize::new(0),
            first_gate: Arc::clone(&first_gate),
        });

        let owner = RemoteCache::builder(source.clone())
            .with_memory_capacity(40 << 20)
            .with_disk_file(dir.path().join("cache"), 8 << 20)
            .with_multiprocess_sharing()
            .with_read_policy(FetchRuns::default())
            .with_sleep(|_| panic!("owner Sleep must never run on t4-session"))
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(50))
            .build()
            .unwrap();
        let client = RemoteCache::builder(source.clone())
            .with_memory_capacity(40 << 20)
            .with_disk_file(dir.path().join("cache"), 8 << 20)
            .with_multiprocess_sharing()
            .with_read_policy(FetchRuns::default())
            .build()
            .unwrap();
        assert!(client.inner.cache_store().owner_connection().is_some());

        let owner_file = owner.open("shared-stalled-36", Some("v1".into()), len);
        let mut stalled = Box::pin(owner_file.read(0..len, Some(ReadIntent::Throughput)));
        let waker = futures_util::task::noop_waker_ref();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(stalled.as_mut().poll(&mut cx).is_pending());
        assert_eq!(source.gets.load(Ordering::Relaxed), 1);

        let client_file = client.open("shared-stalled-36", Some("v1".into()), len);
        assert_eq!(
            block_on(client_file.read(0..len, Some(ReadIntent::Throughput))).unwrap(),
            data
        );
        assert_eq!(source.gets.load(Ordering::Relaxed), 2);

        first_gate.open();
        assert_eq!(block_on(stalled).unwrap(), data);

        let store = owner.inner.cache_store();
        let owned = store.owned().unwrap();
        owned.wait_for_disk_writes();
        assert!(owned.in_flight_is_empty());
        assert_eq!(owned.waiting_reads(), 0);
    }

    #[test]
    fn stalled_owner_exhausting_network_cap_allows_peer_timeout_bypass() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

        for resume_stalled in [true, false] {
            let first_gate = Arc::new(ManualGate::default());
            let sleep_gates = Arc::new(Mutex::new(Vec::<Arc<ManualGate>>::new()));
            let source = Arc::new(StallFirstGetSource {
                data: data.clone(),
                gets: AtomicUsize::new(0),
                first_gate: Arc::clone(&first_gate),
            });
            let cache = RemoteCache::builder(source.clone())
                .with_memory_capacity(4 << 20)
                .with_read_policy(FetchRuns::default())
                .with_network_rate(mib, std::time::Duration::from_secs(1))
                .with_sleep({
                    let gates = Arc::clone(&sleep_gates);
                    move |_| {
                        let gate = Arc::new(ManualGate::default());
                        gates.lock().unwrap().push(Arc::clone(&gate));
                        Box::pin(async move {
                            gate.wait().await;
                        })
                    }
                })
                .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
                .build()
                .unwrap();

            let file = cache.open("capped", Some("v1".into()), mib);
            let waker = futures_util::task::noop_waker_ref();
            let mut cx = std::task::Context::from_waker(waker);

            // Reader 1 claims block 0 and holds the sole 1 MiB GetPlace permit.
            let mut reader1 = Box::pin(file.read(0..mib, None));
            assert!(reader1.as_mut().poll(&mut cx).is_pending());
            assert_eq!(source.gets.load(Ordering::Relaxed), 1);
            assert_eq!(cache.inner.network.bytes_in_flight(), mib);

            // Reader 2 waits on InFlight first.
            let mut reader2 = Box::pin(file.read(0..mib, None));
            assert!(reader2.as_mut().poll(&mut cx).is_pending());
            assert_eq!(sleep_gates.lock().unwrap().len(), 1);

            // Timeout 1: InFlight evicts the stalled claim; Round 2 queues behind the wedged 1 MiB cap.
            sleep_gates.lock().unwrap()[0].open();
            assert!(reader2.as_mut().poll(&mut cx).is_pending());
            assert_eq!(sleep_gates.lock().unwrap().len(), 2);
            assert_eq!(source.gets.load(Ordering::Relaxed), 1);

            // Timeout 2: GetQueue marks Reader 1 stalled and admits Reader 2 to fetch block 0.
            sleep_gates.lock().unwrap()[1].open();
            assert_eq!(block_on(reader2).unwrap(), data);
            assert_eq!(source.gets.load(Ordering::Relaxed), 2);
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

            assert_eq!(cache.inner.network.bytes_in_flight(), 0);
            assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
            let store = cache.inner.cache_store();
            let owned = store.owned().unwrap();
            assert!(owned.in_flight_is_empty());
            assert_eq!(owned.waiting_reads(), 0);
        }
    }

    struct GatedSequenceSource {
        data: Bytes,
        gates: Mutex<std::collections::VecDeque<Option<Arc<ManualGate>>>>,
        gets: Mutex<Vec<(String, Range<u64>)>>,
    }

    #[async_trait]
    impl RemoteStorage for GatedSequenceSource {
        async fn get(
            &self,
            path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            self.gets
                .lock()
                .unwrap()
                .push((path.to_owned(), range.clone()));
            let slice = self.data.slice(range.start as usize..range.end as usize);
            let gate = self.gates.lock().unwrap().pop_front().flatten();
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
        }
    }

    #[test]
    fn stalled_merged_get_sender_allows_joined_peer_timeout_bypass() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let data = Bytes::from((0..2 * mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

        for resume_stalled in [true, false] {
            let blocker_gate = Arc::new(ManualGate::default());
            let merged_gate = Arc::new(ManualGate::default());
            let sleep_gates = Arc::new(Mutex::new(Vec::<Arc<ManualGate>>::new()));
            let source = Arc::new(GatedSequenceSource {
                data: data.clone(),
                gates: Mutex::new(std::collections::VecDeque::from([
                    Some(Arc::clone(&blocker_gate)),
                    Some(Arc::clone(&merged_gate)),
                    None,
                ])),
                gets: Mutex::new(Vec::new()),
            });
            let cache = RemoteCache::builder(source.clone())
                .with_memory_capacity(6 << 20)
                .with_read_policy(FetchRuns::default())
                .with_network_rate(2 * mib, std::time::Duration::from_secs(1))
                .with_waiting_gets_merged(2 * mib)
                .with_sleep({
                    let gates = Arc::clone(&sleep_gates);
                    move |_| {
                        let gate = Arc::new(ManualGate::default());
                        gates.lock().unwrap().push(Arc::clone(&gate));
                        Box::pin(async move {
                            gate.wait().await;
                        })
                    }
                })
                .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
                .build()
                .unwrap();

            let blocker_file = cache.open("blocker", Some("v1".into()), 2 * mib);
            let merged_file = cache.open("merged", Some("v1".into()), 2 * mib);
            let waker = futures_util::task::noop_waker_ref();
            let mut cx = std::task::Context::from_waker(waker);

            // Reader 0 occupies the full 2 MiB network cap.
            let mut blocker = Box::pin(blocker_file.read(0..2 * mib, None));
            assert!(blocker.as_mut().poll(&mut cx).is_pending());
            assert_eq!(cache.inner.network.bytes_in_flight(), 2 * mib);

            // Reader 1 (block 0) and Reader 2 (block 1) queue as adjacent waiting GETs.
            let mut joined_peer = Box::pin(merged_file.read(0..mib, None));
            let mut merged_sender = Box::pin(merged_file.read(mib..2 * mib, None));
            assert!(joined_peer.as_mut().poll(&mut cx).is_pending());
            assert!(merged_sender.as_mut().poll(&mut cx).is_pending());
            assert_eq!(sleep_gates.lock().unwrap().len(), 2);

            // Finish blocker so GetQueue admits Reader 1 + Reader 2 as one merged 2 MiB GET.
            blocker_gate.open();
            assert_eq!(block_on(blocker).unwrap(), data);

            // Poll merged_sender: starts the merged 0..2 MiB GET and stalls on merged_gate.
            assert!(merged_sender.as_mut().poll(&mut cx).is_pending());
            assert_eq!(cache.inner.network.bytes_in_flight(), 2 * mib);

            // Poll joined_peer: receives GetTurn::Joined and starts waiting on JoinedGet::wait_bytes.
            assert!(joined_peer.as_mut().poll(&mut cx).is_pending());
            assert_eq!(sleep_gates.lock().unwrap().len(), 3);

            // Fire JoinedGet's wait_bytes timeout: joined_peer re-enters GetQueue with merging
            // disabled and waits behind the stalled merged sender's 2 MiB cap.
            sleep_gates.lock().unwrap()[2].open();
            assert!(joined_peer.as_mut().poll(&mut cx).is_pending());
            assert_eq!(sleep_gates.lock().unwrap().len(), 4);

            // Fire GetQueue's stall timeout: joined_peer takes a bounded recovery place and
            // fetches solo 0..1 MiB without re-merging.
            sleep_gates.lock().unwrap()[3].open();
            assert_eq!(block_on(joined_peer).unwrap(), data.slice(..mib as usize));
            assert_eq!(
                *source.gets.lock().unwrap(),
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

            assert_eq!(cache.inner.network.bytes_in_flight(), 0);
            assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
            let store = cache.inner.cache_store();
            let owned = store.owned().unwrap();
            assert!(owned.in_flight_is_empty());
            assert_eq!(owned.waiting_reads(), 0);
        }
    }

    #[derive(Default)]
    struct VirtualClock {
        state: Mutex<VirtualClockState>,
    }

    #[derive(Default)]
    struct VirtualClockState {
        now: std::time::Duration,
        next_id: u64,
        timers: std::collections::BTreeMap<(std::time::Duration, u64), Option<std::task::Waker>>,
    }

    struct VirtualSleep {
        clock: Arc<VirtualClock>,
        deadline: std::time::Duration,
        id: u64,
        armed: bool,
    }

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
            struct FlagWaker(std::sync::atomic::AtomicBool);
            impl std::task::Wake for FlagWaker {
                fn wake(self: std::sync::Arc<Self>) {
                    self.wake_by_ref();
                }
                fn wake_by_ref(self: &std::sync::Arc<Self>) {
                    self.0.store(true, Ordering::Release);
                }
            }

            let woken = std::sync::Arc::new(FlagWaker(std::sync::atomic::AtomicBool::new(false)));
            let waker = std::task::Waker::from(std::sync::Arc::clone(&woken));
            let mut cx = std::task::Context::from_waker(&waker);
            let mut future = std::pin::pin!(future);
            loop {
                woken.0.store(false, Ordering::Release);
                if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                    return output;
                }
                if woken.0.load(Ordering::Acquire) {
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

    struct ActiveGetGuard {
        active: Arc<AtomicUsize>,
        active_non_stalled: Option<Arc<AtomicUsize>>,
    }

    impl Drop for ActiveGetGuard {
        fn drop(&mut self) {
            self.active.fetch_sub(1, Ordering::AcqRel);
            if let Some(active) = &self.active_non_stalled {
                active.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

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
        let reads =
            futures_util::future::join_all(files.iter().map(|file| file.read(0..mib, None)));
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
            let peer_reads = futures_util::future::join_all(
                peer_files.iter().map(|file| file.read(0..mib, None)),
            );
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

            assert_eq!(cache.inner.network.bytes_in_flight(), 0);
            assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
            let store = cache.inner.cache_store();
            let owned = store.owned().unwrap();
            assert!(owned.in_flight_is_empty());
            assert_eq!(owned.waiting_reads(), 0);
        }
    }

    #[test]
    fn stalled_recovery_get_after_original_owner_departs_still_recovers_next_reader() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let gate_a = Arc::new(ManualGate::default());
        let gate_b = Arc::new(ManualGate::default());
        let sleep_gates = Arc::new(Mutex::new(Vec::<Arc<ManualGate>>::new()));
        let source = Arc::new(GatedSequenceSource {
            data: data.clone(),
            gates: Mutex::new(std::collections::VecDeque::from([
                Some(Arc::clone(&gate_a)),
                Some(Arc::clone(&gate_b)),
                None,
            ])),
            gets: Mutex::new(Vec::new()),
        });
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(4 << 20)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(mib, std::time::Duration::from_secs(1))
            .with_sleep({
                let gates = Arc::clone(&sleep_gates);
                move |_| {
                    let gate = Arc::new(ManualGate::default());
                    gates.lock().unwrap().push(Arc::clone(&gate));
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
        let waker = futures_util::task::noop_waker_ref();
        let mut cx = std::task::Context::from_waker(waker);

        // 1. GET A takes the 1 MiB permit and stalls.
        let mut reader_a = Box::pin(file_a.read(0..mib, None));
        assert!(reader_a.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), mib);

        // 2. GET B queues behind A, then recovers after its timeout and also stalls.
        let mut reader_b = Box::pin(file_b.read(0..mib, None));
        assert!(reader_b.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleep_gates.lock().unwrap().len(), 1);
        sleep_gates.lock().unwrap()[0].open();
        assert!(reader_b.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), mib);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), mib);
        assert_eq!(source.gets.lock().unwrap().len(), 2);

        // 3. A drops and returns its stalled permit while B remains stalled.
        drop(reader_a);
        assert_eq!(cache.inner.network.bytes_in_flight(), mib);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);

        // 4. Reader C requests B's block: evicts B's InFlight claim on timeout 1, then
        //    marks B stalled in GetQueue on timeout 2 and completes with the expected bytes.
        let mut reader_c = Box::pin(file_b.read(0..mib, None));
        assert!(reader_c.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleep_gates.lock().unwrap().len(), 2);

        sleep_gates.lock().unwrap()[1].open();
        assert!(reader_c.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleep_gates.lock().unwrap().len(), 3);
        assert_eq!(source.gets.lock().unwrap().len(), 2);

        sleep_gates.lock().unwrap()[2].open();
        assert_eq!(block_on(reader_c).unwrap(), data);
        assert_eq!(source.gets.lock().unwrap().len(), 3);
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), mib);

        drop(reader_b);
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
        let store = cache.inner.cache_store();
        let owned = store.owned().unwrap();
        assert!(owned.in_flight_is_empty());
        assert_eq!(owned.waiting_reads(), 0);
    }

    struct TwoStageOwnerSource {
        gate_a1: Arc<ManualGate>,
        gate_a2: Arc<ManualGate>,
        gate_b: Arc<ManualGate>,
        gets: Mutex<Vec<(String, Range<u64>)>>,
    }

    #[async_trait]
    impl RemoteStorage for TwoStageOwnerSource {
        async fn get(
            &self,
            path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            self.gets
                .lock()
                .unwrap()
                .push((path.to_owned(), range.clone()));
            let payload = PacedSource::bytes_for(path, range.end - range.start);
            match path {
                "file-a" => {
                    let split = payload.len() / 2;
                    let first = payload.slice(..split);
                    let second = payload.slice(split..);
                    let g1 = Arc::clone(&self.gate_a1);
                    let g2 = Arc::clone(&self.gate_a2);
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
                    let gate = Arc::clone(&self.gate_b);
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
        }
    }

    #[test]
    fn resumed_owner_progress_prevents_recovery_admission_on_waiter_cancellation() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let gate_a1 = Arc::new(ManualGate::default());
        let gate_a2 = Arc::new(ManualGate::default());
        let gate_b = Arc::new(ManualGate::default());
        let sleep_gates = Arc::new(Mutex::new(Vec::<Arc<ManualGate>>::new()));
        let source = Arc::new(TwoStageOwnerSource {
            gate_a1: Arc::clone(&gate_a1),
            gate_a2: Arc::clone(&gate_a2),
            gate_b: Arc::clone(&gate_b),
            gets: Mutex::new(Vec::new()),
        });
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(10 << 20)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(2 * mib, std::time::Duration::from_secs(1))
            .with_waiting_gets_merged(0)
            .with_sleep({
                let gates = Arc::clone(&sleep_gates);
                move |_| {
                    let gate = Arc::new(ManualGate::default());
                    gates.lock().unwrap().push(Arc::clone(&gate));
                    Box::pin(async move {
                        gate.wait().await;
                    })
                }
            })
            .with_in_flight_wait_timeout(std::time::Duration::from_millis(25))
            .build()
            .unwrap();

        let file_a = cache.open("file-a", Some("v1".into()), 2 * mib);
        let file_b = cache.open("file-b", Some("v1".into()), mib);
        let file_c = cache.open("file-c", Some("v1".into()), 2 * mib);
        let file_d = cache.open("file-d", Some("v1".into()), mib);
        let waker = futures_util::task::noop_waker_ref();
        let mut cx = std::task::Context::from_waker(waker);

        // 1. A (2 MiB) takes the full 2 MiB cap and stalls on chunk 1.
        let mut reader_a = Box::pin(file_a.read(0..2 * mib, None));
        assert!(reader_a.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), 2 * mib);

        // 2. B (1 MiB) queues behind A, marks A stalled after 1 timeout, and stays open on gate_b.
        let mut reader_b = Box::pin(file_b.read(0..mib, None));
        assert!(reader_b.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleep_gates.lock().unwrap().len(), 1);
        sleep_gates.lock().unwrap()[0].open();
        assert!(reader_b.as_mut().poll(&mut cx).is_pending());
        assert_eq!(cache.inner.network.bytes_in_flight(), mib);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 2 * mib);

        // 3. C (2 MiB) and D (1 MiB) queue behind B (1 MiB + 2 MiB > 2 MiB holds up C and D).
        let mut reader_c = Box::pin(file_c.read(0..2 * mib, None));
        let mut reader_d = Box::pin(file_d.read(0..mib, None));
        assert!(reader_c.as_mut().poll(&mut cx).is_pending());
        assert!(reader_d.as_mut().poll(&mut cx).is_pending());
        assert_eq!(source.gets.lock().unwrap().len(), 2);

        // 4. Stalled owner A resumes and lands chunk 1 (1 MiB), restoring A's 2 MiB active cost.
        gate_a1.open();
        assert!(reader_a.as_mut().poll(&mut cx).is_pending());

        // 5. C cancels: because A resumed (3 MiB active > 2 MiB cap), D must NOT be admitted.
        drop(reader_c);
        assert!(reader_d.as_mut().poll(&mut cx).is_pending());
        assert_eq!(
            source.gets.lock().unwrap().len(),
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

        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
        let store = cache.inner.cache_store();
        let owned = store.owned().unwrap();
        assert!(owned.in_flight_is_empty());
        assert_eq!(owned.waiting_reads(), 0);
    }

    #[test]
    fn instant_replacement_timer_after_sibling_recovery_preserves_waiter_wakeup() {
        struct CountWaker(std::sync::atomic::AtomicUsize);
        impl std::task::Wake for CountWaker {
            fn wake(self: std::sync::Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &std::sync::Arc<Self>) {
                self.0.fetch_add(1, Ordering::AcqRel);
            }
        }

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
        let source = Arc::new(GatedSequenceSource {
            data: data.clone(),
            gates: Mutex::new(std::collections::VecDeque::from([
                Some(Arc::clone(&gate_a)),
                Some(Arc::clone(&gate_b)),
                None,
            ])),
            gets: Mutex::new(Vec::new()),
        });
        let cache = RemoteCache::builder(source.clone())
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
        let noop = futures_util::task::noop_waker_ref();
        let mut noop_cx = std::task::Context::from_waker(noop);
        let c_wakes = std::sync::Arc::new(CountWaker(std::sync::atomic::AtomicUsize::new(0)));
        let c_waker = std::task::Waker::from(std::sync::Arc::clone(&c_wakes));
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
        c_wakes.0.store(0, Ordering::Release);
        assert!(reader_c.as_mut().poll(&mut c_cx).is_pending());
        assert!(reader_b.as_mut().poll(&mut noop_cx).is_pending());
        assert!(
            c_wakes.0.swap(0, Ordering::AcqRel) > 0,
            "an immediately-ready replacement timer must self-wake C rather than stranding it"
        );

        // 3. Driving C strictly on scheduled wakes completes C without any unscheduled forced poll.
        let got_c = loop {
            match reader_c.as_mut().poll(&mut c_cx) {
                std::task::Poll::Ready(res) => break res.unwrap(),
                std::task::Poll::Pending => {
                    assert!(
                        c_wakes.0.swap(0, Ordering::AcqRel) > 0,
                        "C returned Pending without scheduling a wake"
                    );
                }
            }
        };
        assert_eq!(got_c, data);
        drop(reader_a);
        drop(reader_b);
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
    }

    #[test]
    fn resumed_owner_that_stalls_again_recovers_after_one_timeout() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let gate_a1 = Arc::new(ManualGate::default());
        let gate_a2 = Arc::new(ManualGate::default());
        let gate_b = Arc::new(ManualGate::default());
        let sleep_gates = Arc::new(Mutex::new(Vec::<Arc<ManualGate>>::new()));
        let source = Arc::new(TwoStageOwnerSource {
            gate_a1: Arc::clone(&gate_a1),
            gate_a2: Arc::clone(&gate_a2),
            gate_b: Arc::clone(&gate_b),
            gets: Mutex::new(Vec::new()),
        });
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(6 << 20)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(mib, std::time::Duration::from_secs(1))
            .with_waiting_gets_merged(0)
            .with_sleep({
                let gates = Arc::clone(&sleep_gates);
                move |_| {
                    let gate = Arc::new(ManualGate::default());
                    gates.lock().unwrap().push(Arc::clone(&gate));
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
        let waker = futures_util::task::noop_waker_ref();
        let mut cx = std::task::Context::from_waker(waker);

        // 1. A stalls; B recovers after 1 timeout and also stalls.
        let mut reader_a = Box::pin(file_a.read(0..mib, None));
        let mut reader_b = Box::pin(file_b.read(0..mib, None));
        assert!(reader_a.as_mut().poll(&mut cx).is_pending());
        assert!(reader_b.as_mut().poll(&mut cx).is_pending());
        sleep_gates.lock().unwrap()[0].open();
        assert!(reader_b.as_mut().poll(&mut cx).is_pending());
        assert_eq!(source.gets.lock().unwrap().len(), 2);

        // 2. C queues, then A resumes, delivers 512 KiB, and stalls again on gate_a2.
        let mut reader_c = Box::pin(file_c.read(0..mib, None));
        assert!(reader_c.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleep_gates.lock().unwrap().len(), 2);
        gate_a1.open();
        assert!(reader_a.as_mut().poll(&mut cx).is_pending());

        // 3. C's initial timer expires, observes A's progress, and resets to one fresh window.
        sleep_gates.lock().unwrap()[1].open();
        assert!(reader_c.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sleep_gates.lock().unwrap().len(), 3);
        assert_eq!(source.gets.lock().unwrap().len(), 2);

        // 4. After that single full timeout with zero progress, C must start immediately.
        sleep_gates.lock().unwrap()[2].open();
        assert_eq!(
            block_on(reader_c).unwrap(),
            PacedSource::bytes_for("file-c", mib)
        );
        assert_eq!(source.gets.lock().unwrap().len(), 3);

        drop(reader_a);
        drop(reader_b);
        assert_eq!(cache.inner.network.bytes_in_flight(), 0);
        assert_eq!(cache.inner.network.stalled_bytes_in_flight(), 0);
        let store = cache.inner.cache_store();
        let owned = store.owned().unwrap();
        assert!(owned.in_flight_is_empty());
        assert_eq!(owned.waiting_reads(), 0);
    }
}
