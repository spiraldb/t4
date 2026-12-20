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

    /// Drains pending disk writes, closes disk allocation, and flushes the persistence log.
    ///
    /// In simulation mode this performs a clean shutdown, unlike `Drop` or
    /// `Simulation::crash_process`. In multiprocess shared mode, only the owner can shut down
    /// the disk tier; clients return [`crate::Error::InvalidArgument`].
    pub async fn shutdown(&self) -> crate::Result<()> {
        self.inner.shutdown().await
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

    #[cfg(unix)]
    struct UniformSource(Bytes);

    #[cfg(unix)]
    #[async_trait]
    impl RemoteStorage for UniformSource {
        async fn get(
            &self,
            _path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            let slice = self.0.slice(range.start as usize..range.end as usize);
            Ok(Box::pin(stream::iter([Ok(slice)])))
        }
    }

    #[cfg(unix)]
    type EvictGate =
        Arc<Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>>;

    #[cfg(unix)]
    struct GatedDiskEvict {
        inner: FixedPlacementPolicy,
        gate: EvictGate,
    }

    #[cfg(unix)]
    impl PlacementPolicy for GatedDiskEvict {
        fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
            self.inner.on_memory_hit(chunk, read);
        }
        fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
            self.inner.on_disk_hit(chunk, read)
        }
        fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
            self.inner.on_remote_read(read)
        }
        fn on_admit(&self, tier: Tier, chunk: ChunkId, block: crate::cache::BlockKey) {
            self.inner.on_admit(tier, chunk, block);
        }
        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            self.inner.pick_memory_victims(count)
        }
        fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
            let maybe_gate = self.gate.lock().unwrap().take();
            if let Some((entered_tx, release_rx)) = maybe_gate {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            }
            self.inner.pick_disk_victims(count)
        }
    }

    #[cfg(unix)]
    impl GatedDiskEvict {
        /// Builds a 1-chunk disk cache with `queue_depth = 1`, warms its sole disk chunk, and
        /// parks `t4-disk-writer` inside `pick_disk_victims` on an `"in-flight"` landing.
        fn build_and_park(
            dir: &std::path::Path,
            name: &str,
            source: Arc<UniformSource>,
        ) -> (
            RemoteCache,
            std::path::PathBuf,
            std::path::PathBuf,
            std::sync::mpsc::Sender<()>,
        ) {
            let (cache, cache_path, log_path, release_tx, _) =
                Self::build_and_park_with_gate(dir, name, source);
            (cache, cache_path, log_path, release_tx)
        }

        fn build_and_park_with_gate(
            dir: &std::path::Path,
            name: &str,
            source: Arc<UniformSource>,
        ) -> (
            RemoteCache,
            std::path::PathBuf,
            std::path::PathBuf,
            std::sync::mpsc::Sender<()>,
            EvictGate,
        ) {
            use std::sync::mpsc;
            use std::task::{Context, Poll, Waker};
            use std::time::Duration;

            let mib = crate::cache::BLOCK_SIZE_U64;
            let cache_path = dir.join(format!("{name}.cache"));
            let log_path = dir.join(format!("{name}.log"));
            let gate: EvictGate = Arc::new(Mutex::new(None));
            let gate_for_policy = Arc::clone(&gate);
            let cache = RemoteCache::builder(source)
                .with_memory_capacity(4 * mib)
                .with_disk_file(&cache_path, mib)
                .with_log_file(&log_path)
                .with_queue_depth(1)
                .with_direct_io(false)
                .with_placement_policy(move |sizes| Self {
                    inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
                    gate: Arc::clone(&gate_for_policy),
                })
                .build()
                .unwrap();

            let warm = cache.open("warm", Some("v1".into()), mib);
            assert_eq!(block_on(warm.read(0..4096, None)).unwrap().len(), 4096);
            drop(warm);
            cache
                .inner
                .cache_store()
                .owned()
                .unwrap()
                .wait_for_disk_writes();

            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            *gate.lock().unwrap() = Some((entered_tx, release_rx));

            let mut noop_cx = Context::from_waker(Waker::noop());
            let f0 = cache.open("q-0", Some("v1".into()), mib);
            let mut fut0 = Box::pin(f0.read(0..4096, None));
            assert!(matches!(
                fut0.as_mut().poll(&mut noop_cx),
                Poll::Ready(Ok(_))
            ));
            drop(fut0);
            drop(f0);
            entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("t4-disk-writer enters pick_disk_victims for q-0");

            (cache, cache_path, log_path, release_tx, gate)
        }
    }

    #[cfg(unix)]
    #[test]
    fn threaded_os_shutdown_polled_from_disk_queue_waiter_and_dropping_last_cache_does_not_self_join()
     {
        use std::sync::atomic::AtomicBool;
        use std::sync::mpsc;
        use std::task::{Context, Poll, Wake, Waker};
        use std::time::Duration;

        struct ShutdownOnWake {
            live_read: Mutex<Option<futures_util::future::BoxFuture<'static, ()>>>,
            shutdown_fut:
                Mutex<Option<futures_util::future::BoxFuture<'static, crate::Result<()>>>>,
            q1_release_tx: Mutex<Option<mpsc::Sender<()>>>,
            saw_pending_on_waker_thread: AtomicBool,
            completed_on_writer_thread: AtomicBool,
            panicked: AtomicBool,
            done_tx: mpsc::Sender<()>,
            writer_exit_rx: Mutex<Option<mpsc::Receiver<()>>>,
        }

        impl Wake for ShutdownOnWake {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }

            fn wake_by_ref(self: &Arc<Self>) {
                let thread_name = std::thread::current().name().map(str::to_owned);
                if !matches!(
                    thread_name.as_deref(),
                    Some("t4-disk-writer" | "t4-disk-waker")
                ) {
                    return;
                }
                // Drop the live `waiting_landings` read once woken so `shutdown_fut` becomes the
                // sole remaining `RemoteCache` owner before `finish_writer` runs.
                *self.live_read.lock().unwrap() = None;
                let wait_before_exit = {
                    let mut guard = self.shutdown_fut.lock().unwrap();
                    let Some(fut) = guard.as_mut() else {
                        return;
                    };
                    let waker = Waker::from(Arc::clone(self));
                    let mut cx = Context::from_waker(&waker);
                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        fut.as_mut().poll(&mut cx)
                    })) {
                        Ok(Poll::Ready(res)) => {
                            res.unwrap();
                            // Dropping `*guard = None` here drops the LAST `RemoteCache` handle
                            // inline on `t4-disk-writer`.
                            *guard = None;
                            if thread_name.as_deref() == Some("t4-disk-writer") {
                                self.completed_on_writer_thread
                                    .store(true, Ordering::Release);
                            }
                            let _ = self.done_tx.send(());
                            true
                        }
                        Ok(Poll::Pending) => {
                            if thread_name.as_deref() == Some("t4-disk-waker") {
                                self.saw_pending_on_waker_thread
                                    .store(true, Ordering::Release);
                            }
                            if let Some(tx) = self.q1_release_tx.lock().unwrap().take() {
                                let _ = tx.send(());
                            }
                            false
                        }
                        Err(_) => {
                            *guard = None;
                            self.panicked.store(true, Ordering::Release);
                            let _ = self.done_tx.send(());
                            false
                        }
                    }
                };
                if wait_before_exit && let Some(rx) = self.writer_exit_rx.lock().unwrap().take() {
                    let _ = rx.recv();
                }
            }
        }

        let mib = crate::cache::BLOCK_SIZE_U64;
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(UniformSource(Bytes::from(vec![0x5Au8; mib as usize])));
        let (cache, cache_path, log_path, release_tx, gate) =
            GatedDiskEvict::build_and_park_with_gate(dir.path(), "threaded", Arc::clone(&source));

        let mut noop_cx = Context::from_waker(Waker::noop());

        // Fill the 1-slot `DiskQueue` while `t4-disk-writer` is parked on `q-0`.
        let f1 = cache.open("q-1", Some("v1".into()), mib);
        let mut fut1 = Box::pin(f1.read(0..4096, None));
        assert!(matches!(
            fut1.as_mut().poll(&mut noop_cx),
            Poll::Ready(Ok(_))
        ));

        let (done_tx, done_rx) = mpsc::channel();
        let (writer_exit_tx, writer_exit_rx) = mpsc::channel();
        let (q1_entered_tx, _q1_entered_rx) = mpsc::channel();
        let (q1_release_tx, q1_release_rx) = mpsc::channel();
        let f2 = cache.open("q-2", Some("v1".into()), mib);
        let mut fut2: futures_util::future::BoxFuture<'static, ()> = Box::pin(async move {
            let _ = f2.read(0..4096, None).await;
        });
        let shutdown_cache = cache.clone();
        let probe = Arc::new(ShutdownOnWake {
            live_read: Mutex::new(None),
            shutdown_fut: Mutex::new(Some(Box::pin(
                async move { shutdown_cache.shutdown().await },
            ))),
            q1_release_tx: Mutex::new(Some(q1_release_tx)),
            saw_pending_on_waker_thread: AtomicBool::new(false),
            completed_on_writer_thread: AtomicBool::new(false),
            panicked: AtomicBool::new(false),
            done_tx,
            writer_exit_rx: Mutex::new(Some(writer_exit_rx)),
        });

        // With the 1-slot queue full, `q-2` deterministically parks in `waiting_landings` with
        // `probe` as its waker; keep `fut2` alive inside `probe` until `waiting_landings` wakes.
        let probe_waker = Waker::from(Arc::clone(&probe));
        let mut probe_cx = Context::from_waker(&probe_waker);
        assert!(fut2.as_mut().poll(&mut probe_cx).is_pending());
        *probe.live_read.lock().unwrap() = Some(fut2);

        // Hold `q-1` inside `pick_disk_victims` until `probe`'s first poll on `t4-disk-waker`
        // registers its waiter in `shutdown_wakers`.
        *gate.lock().unwrap() = Some((q1_entered_tx, q1_release_rx));

        // Drop every test-thread cache handle before unblocking `t4-disk-writer` so once `probe`
        // drops `live_read` on its first wake, `probe.shutdown_fut` holds the last `RemoteCache`.
        drop(fut1);
        drop((f1, cache));

        release_tx.send(()).unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("shutdown future completes on t4-disk-writer");

        assert!(
            !probe.panicked.load(Ordering::Acquire),
            "shutdown and last-handle Drop on t4-disk-writer must not self-join panic"
        );
        assert!(
            probe.saw_pending_on_waker_thread.load(Ordering::Acquire),
            "probe must be woken from waiting_landings on t4-disk-waker while writer is active"
        );
        assert!(
            probe.completed_on_writer_thread.load(Ordering::Acquire),
            "probe must finish shutdown and drop the last RemoteCache on t4-disk-writer"
        );

        // Reopen BEFORE letting `t4-disk-writer` unwind out of `wake_by_ref`: proves `CacheFiles`
        // and its exclusive `flock` dropped synchronously when `*guard = None` ran.
        let reopened = RemoteCache::builder(source)
            .with_memory_capacity(4 * mib)
            .with_disk_file(&cache_path, mib)
            .with_log_file(&log_path)
            .with_direct_io(false)
            .build()
            .unwrap();
        writer_exit_tx.send(()).unwrap();
        block_on(reopened.shutdown()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn threaded_os_concurrent_shutdown_poll_and_drop_under_task_mutex_does_not_deadlock() {
        use std::sync::atomic::AtomicBool;
        use std::sync::mpsc;
        use std::task::{Context, Poll, Wake, Waker};
        use std::time::Duration;

        struct TaskMutexWaker {
            task_mutex: Arc<Mutex<()>>,
            woke_on_writer: AtomicBool,
            wake_entered_tx: Mutex<Option<mpsc::Sender<()>>>,
            wake_done_tx: Mutex<Option<mpsc::Sender<()>>>,
        }

        impl Wake for TaskMutexWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }

            fn wake_by_ref(self: &Arc<Self>) {
                if !matches!(
                    std::thread::current().name(),
                    Some("t4-disk-writer" | "t4-disk-waker")
                ) {
                    return;
                }
                self.woke_on_writer.store(true, Ordering::Release);
                if let Some(tx) = self.wake_entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let _task_guard = self.task_mutex.lock().unwrap();
                if let Some(tx) = self.wake_done_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
        }

        let mib = crate::cache::BLOCK_SIZE_U64;
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(UniformSource(Bytes::from(vec![0x3Cu8; mib as usize])));

        // Sub-case A: executor holds `task_mutex` across first `shutdown()` poll (`Pending`),
        // `t4-disk-writer` reaches `writer_finished` and blocks inside `Waker::wake` waiting for
        // `task_mutex`, and the executor re-polls `shutdown()` to `Ready` AND drops the last
        // `RemoteCache` while still holding `task_mutex`.
        {
            let (cache, _, _, release_tx) = GatedDiskEvict::build_and_park(
                dir.path(),
                "task-mutex-repoll",
                Arc::clone(&source),
            );
            let task_mutex = Arc::new(Mutex::new(()));
            let (wake_entered_tx, wake_entered_rx) = mpsc::channel();
            let (wake_done_tx, wake_done_rx) = mpsc::channel();
            let waker_state = Arc::new(TaskMutexWaker {
                task_mutex: Arc::clone(&task_mutex),
                woke_on_writer: AtomicBool::new(false),
                wake_entered_tx: Mutex::new(Some(wake_entered_tx)),
                wake_done_tx: Mutex::new(Some(wake_done_tx)),
            });
            let waker = Waker::from(Arc::clone(&waker_state));
            let mut cx = Context::from_waker(&waker);

            let task_guard = task_mutex.lock().unwrap();
            let shutdown_cache = cache.clone();
            let mut shutdown_fut = Box::pin(async move { shutdown_cache.shutdown().await });
            assert!(shutdown_fut.as_mut().poll(&mut cx).is_pending());

            release_tx.send(()).unwrap();
            wake_entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("t4-disk-writer enters Waker::wake after setting writer_finished");

            assert!(matches!(
                shutdown_fut.as_mut().poll(&mut cx),
                Poll::Ready(Ok(()))
            ));
            drop(shutdown_fut);
            drop(cache);
            drop(task_guard);

            wake_done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("t4-disk-writer finishes Waker::wake once task_mutex releases");
        }

        // Sub-case B: executor polls `shutdown()` (`Pending`), cancels `shutdown_fut`, and enters
        // `drop(cache)` (`DiskWriter::stop()`) while holding `task_mutex` BEFORE `t4-disk-writer`
        // is released; cancelling `shutdown_fut` removes its waker and `Drop` finishes cleanly.
        {
            let (cache, _, _, release_tx) = GatedDiskEvict::build_and_park(
                dir.path(),
                "task-mutex-cancel-shutdown",
                Arc::clone(&source),
            );
            let task_mutex = Arc::new(Mutex::new(()));
            let waker_state = Arc::new(TaskMutexWaker {
                task_mutex: Arc::clone(&task_mutex),
                woke_on_writer: AtomicBool::new(false),
                wake_entered_tx: Mutex::new(None),
                wake_done_tx: Mutex::new(None),
            });
            let waker = Waker::from(Arc::clone(&waker_state));
            let mut cx = Context::from_waker(&waker);

            let task_guard = task_mutex.lock().unwrap();
            let shutdown_cache = cache.clone();
            let mut shutdown_fut = Box::pin(async move { shutdown_cache.shutdown().await });
            assert!(shutdown_fut.as_mut().poll(&mut cx).is_pending());
            drop(shutdown_fut);

            release_tx.send(()).unwrap();
            drop(cache);
            drop(task_guard);
            assert!(
                !waker_state.woke_on_writer.load(Ordering::Acquire),
                "cancelled shutdown future must remove its waker from shutdown_wakers"
            );
        }

        // Sub-case C: executor polls a queue-full read (`waiting_landings` -> `Pending`) under
        // `task_mutex`, cancels the read future, and drops the last `RemoteCache` while still
        // holding `task_mutex` BEFORE `t4-disk-writer` pops the next batch.
        {
            let (cache, _, _, release_tx) = GatedDiskEvict::build_and_park(
                dir.path(),
                "task-mutex-cancel-read",
                Arc::clone(&source),
            );
            let mut noop_cx = Context::from_waker(Waker::noop());
            let f1 = cache.open("q-1", Some("v1".into()), mib);
            let mut fut1 = Box::pin(f1.read(0..4096, None));
            assert!(matches!(
                fut1.as_mut().poll(&mut noop_cx),
                Poll::Ready(Ok(_))
            ));
            drop(fut1);
            drop(f1);

            let task_mutex = Arc::new(Mutex::new(()));
            let waker_state = Arc::new(TaskMutexWaker {
                task_mutex: Arc::clone(&task_mutex),
                woke_on_writer: AtomicBool::new(false),
                wake_entered_tx: Mutex::new(None),
                wake_done_tx: Mutex::new(None),
            });
            let waker = Waker::from(Arc::clone(&waker_state));
            let mut cx = Context::from_waker(&waker);

            let task_guard = task_mutex.lock().unwrap();
            let f2 = cache.open("q-2", Some("v1".into()), mib);
            let mut fut2 = Box::pin(f2.read(0..4096, None));
            assert!(fut2.as_mut().poll(&mut cx).is_pending());
            drop(fut2);
            drop(f2);

            release_tx.send(()).unwrap();
            drop(cache);
            drop(task_guard);
            assert!(
                !waker_state.woke_on_writer.load(Ordering::Acquire),
                "cancelled waiting_landings read must remove its waker before batch drain"
            );
        }

        // Sub-case D: `take_all()` transfers the `waiting_landings` waker and blocks inside
        // `Waker::wake()` waiting for `task_mutex` BEFORE the executor cancels the read and drops
        // the last `RemoteCache` under `task_mutex`. Because `t4-disk-waker` dispatches wakers off
        // `t4-disk-writer`, `drop(cache)` finishes without deadlocking while `task_mutex` is held.
        {
            let (cache, _, _, release_tx) =
                GatedDiskEvict::build_and_park(dir.path(), "task-mutex-post-take-cancel", source);
            let mut noop_cx = Context::from_waker(Waker::noop());
            let f1 = cache.open("q-1", Some("v1".into()), mib);
            let mut fut1 = Box::pin(f1.read(0..4096, None));
            assert!(matches!(
                fut1.as_mut().poll(&mut noop_cx),
                Poll::Ready(Ok(_))
            ));
            drop(fut1);
            drop(f1);

            let task_mutex = Arc::new(Mutex::new(()));
            let (wake_entered_tx, wake_entered_rx) = mpsc::channel();
            let (wake_done_tx, wake_done_rx) = mpsc::channel();
            let waker_state = Arc::new(TaskMutexWaker {
                task_mutex: Arc::clone(&task_mutex),
                woke_on_writer: AtomicBool::new(false),
                wake_entered_tx: Mutex::new(Some(wake_entered_tx)),
                wake_done_tx: Mutex::new(Some(wake_done_tx)),
            });
            let waker = Waker::from(Arc::clone(&waker_state));
            let mut cx = Context::from_waker(&waker);

            let task_guard = task_mutex.lock().unwrap();
            let f2 = cache.open("q-2", Some("v1".into()), mib);
            let mut fut2 = Box::pin(f2.read(0..4096, None));
            assert!(fut2.as_mut().poll(&mut cx).is_pending());

            // Unblock `t4-disk-writer` while holding `task_guard`: `take_all()` transfers `waker`
            // to `t4-disk-waker`, which enters `wake_by_ref` and blocks on `task_mutex`.
            release_tx.send(()).unwrap();
            wake_entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("waker entered after take_all() while executor holds task_mutex");

            // Cancel `fut2` and drop the final `RemoteCache` handle under `task_mutex`.
            drop(fut2);
            drop(f2);
            drop(cache);
            drop(task_guard);

            wake_done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("t4-disk-waker completes wake once task_mutex releases");
        }
    }

    #[cfg(unix)]
    #[test]
    fn threaded_os_writer_panic_unblocks_waiting_read_shutdown_and_drop() {
        use std::sync::atomic::AtomicBool;
        use std::sync::mpsc;
        use std::task::{Context, Poll, Wake, Waker};
        use std::time::Duration;

        struct PanickingDiskPolicy {
            inner: FixedPlacementPolicy,
            gate: EvictGate,
            panic_on_disk_admit: Arc<AtomicBool>,
        }

        impl PlacementPolicy for PanickingDiskPolicy {
            fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
                self.inner.on_memory_hit(chunk, read);
            }
            fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
                self.inner.on_disk_hit(chunk, read)
            }
            fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
                self.inner.on_remote_read(read)
            }
            fn on_admit(&self, tier: Tier, chunk: ChunkId, block: crate::cache::BlockKey) {
                if tier == Tier::Disk && self.panic_on_disk_admit.load(Ordering::Acquire) {
                    panic!("injected disk on_admit panic");
                }
                self.inner.on_admit(tier, chunk, block);
            }
            fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
                self.inner.pick_memory_victims(count)
            }
            fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
                let maybe_gate = self.gate.lock().unwrap().take();
                if let Some((entered_tx, release_rx)) = maybe_gate {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                }
                self.inner.pick_disk_victims(count)
            }
        }

        struct SignalWake(mpsc::Sender<()>);

        impl Wake for SignalWake {
            fn wake(self: Arc<Self>) {
                let _ = self.0.send(());
            }
        }

        let mib = crate::cache::BLOCK_SIZE_U64;
        let dir = tempfile::tempdir().unwrap();
        let data = Bytes::from(vec![0x6Bu8; mib as usize]);
        let source = Arc::new(UniformSource(data.clone()));

        // 1. Writer panics while both a `waiting_landings` read and `shutdown()` are pending:
        // both waiters wake, the read finishes with correct bytes, `shutdown().await` returns an
        // error, and dropping `cache` returns without hanging or panicking.
        {
            let gate: EvictGate = Arc::new(Mutex::new(None));
            let gate_for_policy = Arc::clone(&gate);
            let panic_flag = Arc::new(AtomicBool::new(false));
            let panic_for_policy = Arc::clone(&panic_flag);
            let cache = RemoteCache::builder(source.clone())
                .with_memory_capacity(4 * mib)
                .with_disk_file(dir.path().join("panic-async.cache"), mib)
                .with_log_file(dir.path().join("panic-async.log"))
                .with_queue_depth(1)
                .with_direct_io(false)
                .with_placement_policy(move |sizes| PanickingDiskPolicy {
                    inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
                    gate: Arc::clone(&gate_for_policy),
                    panic_on_disk_admit: Arc::clone(&panic_for_policy),
                })
                .build()
                .unwrap();

            let warm = cache.open("warm", Some("v1".into()), mib);
            assert_eq!(block_on(warm.read(0..4096, None)).unwrap().len(), 4096);
            drop(warm);
            cache
                .inner
                .cache_store()
                .owned()
                .unwrap()
                .wait_for_disk_writes();

            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            *gate.lock().unwrap() = Some((entered_tx, release_rx));
            panic_flag.store(true, Ordering::Release);

            let mut noop_cx = Context::from_waker(Waker::noop());
            let f0 = cache.open("q-0", Some("v1".into()), mib);
            let mut fut0 = Box::pin(f0.read(0..4096, None));
            assert!(matches!(
                fut0.as_mut().poll(&mut noop_cx),
                Poll::Ready(Ok(_))
            ));
            drop(fut0);
            drop(f0);
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            let f1 = cache.open("q-1", Some("v1".into()), mib);
            let mut fut1 = Box::pin(f1.read(0..4096, None));
            assert!(matches!(
                fut1.as_mut().poll(&mut noop_cx),
                Poll::Ready(Ok(_))
            ));
            drop(fut1);
            drop(f1);

            let (read_wake_tx, read_wake_rx) = mpsc::channel();
            let read_waker = Waker::from(Arc::new(SignalWake(read_wake_tx)));
            let mut read_cx = Context::from_waker(&read_waker);
            let f2 = cache.open("q-2", Some("v1".into()), mib);
            let mut fut2 = Box::pin(f2.read(0..4096, None));
            assert!(fut2.as_mut().poll(&mut read_cx).is_pending());

            let (shut_wake_tx, shut_wake_rx) = mpsc::channel();
            let shut_waker = Waker::from(Arc::new(SignalWake(shut_wake_tx)));
            let mut shut_cx = Context::from_waker(&shut_waker);
            let mut shut_fut = Box::pin(cache.shutdown());
            assert!(shut_fut.as_mut().poll(&mut shut_cx).is_pending());

            release_tx.send(()).unwrap();
            read_wake_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            shut_wake_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            assert_eq!(
                match fut2.as_mut().poll(&mut read_cx) {
                    Poll::Ready(Ok(bytes)) => bytes,
                    other =>
                        panic!("expected waiting read to finish after writer panic: {other:?}"),
                },
                data.slice(0..4096)
            );
            let shut_res = match shut_fut.as_mut().poll(&mut shut_cx) {
                Poll::Ready(res) => res,
                Poll::Pending => panic!("shutdown must finish after writer panic"),
            };
            assert!(
                matches!(shut_res, Err(crate::Error::Io(_))),
                "shutdown must report writer panic error, got {shut_res:?}"
            );

            // Reading a brand-new path after `on_admit` panicked must succeed without encountering
            // a poisoned `PersistenceLog` mutex.
            let post_panic = cache.open("after-on-admit-panic", Some("v1".into()), mib);
            assert_eq!(
                block_on(post_panic.read(0..4096, None)).unwrap(),
                data.slice(0..4096)
            );
            drop(post_panic);

            drop(shut_fut);
            drop(fut2);
            drop(f2);
            drop(cache);
        }

        // 3. A panicking waker registered in `waiting_landings` or `shutdown_wakers` during normal
        // operation is isolated per waker so sibling waiters still receive their wakeups.
        {
            struct PanicWake(AtomicBool);
            impl Wake for PanicWake {
                fn wake(self: Arc<Self>) {
                    self.0.store(true, Ordering::Release);
                    panic!("injected waiting_landings / shutdown waker panic");
                }
            }

            let (cache, _, _, release_tx) = GatedDiskEvict::build_and_park(
                dir.path(),
                "panicking-sibling-waker",
                Arc::clone(&source),
            );
            let mut noop_cx = Context::from_waker(Waker::noop());
            let f1 = cache.open("q-1", Some("v1".into()), mib);
            let mut fut1 = Box::pin(f1.read(0..4096, None));
            assert!(matches!(
                fut1.as_mut().poll(&mut noop_cx),
                Poll::Ready(Ok(_))
            ));
            drop(fut1);
            drop(f1);

            let panic_read_flag = Arc::new(PanicWake(AtomicBool::new(false)));
            let panic_read_waker = Waker::from(Arc::clone(&panic_read_flag));
            let mut panic_read_cx = Context::from_waker(&panic_read_waker);
            let f2 = cache.open("q-2", Some("v1".into()), mib);
            let mut fut2 = Box::pin(f2.read(0..4096, None));
            assert!(fut2.as_mut().poll(&mut panic_read_cx).is_pending());

            let (sibling_read_tx, sibling_read_rx) = mpsc::channel();
            let sibling_read_waker = Waker::from(Arc::new(SignalWake(sibling_read_tx)));
            let mut sibling_read_cx = Context::from_waker(&sibling_read_waker);
            let f3 = cache.open("q-3", Some("v1".into()), mib);
            let mut fut3 = Box::pin(f3.read(0..4096, None));
            assert!(fut3.as_mut().poll(&mut sibling_read_cx).is_pending());

            let panic_shut_flag = Arc::new(PanicWake(AtomicBool::new(false)));
            let panic_shut_waker = Waker::from(Arc::clone(&panic_shut_flag));
            let mut panic_shut_cx = Context::from_waker(&panic_shut_waker);
            let mut shut1 = Box::pin(cache.shutdown());
            assert!(shut1.as_mut().poll(&mut panic_shut_cx).is_pending());

            let (sibling_shut_tx, sibling_shut_rx) = mpsc::channel();
            let sibling_shut_waker = Waker::from(Arc::new(SignalWake(sibling_shut_tx)));
            let mut sibling_shut_cx = Context::from_waker(&sibling_shut_waker);
            let mut shut2 = Box::pin(cache.shutdown());
            assert!(shut2.as_mut().poll(&mut sibling_shut_cx).is_pending());

            release_tx.send(()).unwrap();
            sibling_read_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("sibling waiting_landings waker must fire despite panicking waker");
            sibling_shut_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("sibling shutdown waker must fire despite panicking waker");
            assert!(panic_read_flag.0.load(Ordering::Acquire));
            assert!(panic_shut_flag.0.load(Ordering::Acquire));

            assert_eq!(block_on(fut2).unwrap(), data.slice(0..4096));
            assert_eq!(block_on(fut3).unwrap(), data.slice(0..4096));
            assert!(block_on(shut1).is_ok());
            assert!(block_on(shut2).is_ok());
        }

        // 2. Synchronous `Drop` without `shutdown()` also unblocks when the writer panics.
        {
            let panic_flag = Arc::new(AtomicBool::new(true));
            let panic_for_policy = Arc::clone(&panic_flag);
            let cache = RemoteCache::builder(source)
                .with_memory_capacity(4 * mib)
                .with_disk_file(dir.path().join("panic-sync.cache"), mib)
                .with_direct_io(false)
                .with_placement_policy(move |sizes| PanickingDiskPolicy {
                    inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
                    gate: Arc::new(Mutex::new(None)),
                    panic_on_disk_admit: Arc::clone(&panic_for_policy),
                })
                .build()
                .unwrap();

            let f = cache.open("boom", Some("v1".into()), mib);
            assert_eq!(
                block_on(f.read(0..4096, None)).unwrap(),
                data.slice(0..4096)
            );
            drop(f);
            let (done_tx, done_rx) = mpsc::channel();
            std::thread::spawn(move || {
                drop(cache);
                let _ = done_tx.send(());
            });
            done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("synchronous Drop must not hang after writer panic");
        }
    }

    #[cfg(unix)]
    #[test]
    fn shared_client_shutdown_returns_invalid_argument_while_owner_flushes_log() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let dir = tempfile::tempdir().unwrap();
        let cache_path = dir.path().join("shared.cache");
        let log_path = dir.path().join("shared.log");
        let data = Bytes::from(vec![0x7Cu8; mib as usize]);
        let source = Arc::new(UniformSource(data.clone()));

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

    #[cfg(unix)]
    #[test]
    fn blocked_landing_waker_does_not_stall_independent_shutdown() {
        use std::sync::atomic::AtomicBool;
        use std::sync::mpsc;
        use std::task::{Context, Poll, Wake, Waker};
        use std::time::Duration;

        struct BlockingLandingWaker {
            hold_mutex: Arc<Mutex<()>>,
            entered_tx: Mutex<Option<mpsc::Sender<()>>>,
        }

        impl Wake for BlockingLandingWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }

            fn wake_by_ref(self: &Arc<Self>) {
                if std::thread::current().name() != Some("t4-disk-waker") {
                    return;
                }
                if let Some(tx) = self.entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let _guard = self.hold_mutex.lock().unwrap();
            }
        }

        struct FlagWaker {
            woke: AtomicBool,
            woke_tx: Mutex<Option<mpsc::Sender<()>>>,
        }

        impl Wake for FlagWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }

            fn wake_by_ref(self: &Arc<Self>) {
                self.woke.store(true, Ordering::Release);
                if let Some(tx) = self.woke_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
        }

        let mib = crate::cache::BLOCK_SIZE_U64;
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(UniformSource(Bytes::from(vec![0x42u8; mib as usize])));
        let (cache, _, _, release_tx) =
            GatedDiskEvict::build_and_park(dir.path(), "blocked-landing", source);

        let mut noop_cx = Context::from_waker(Waker::noop());
        let f1 = cache.open("q-1", Some("v1".into()), mib);
        let mut fut1 = Box::pin(f1.read(0..4096, None));
        assert!(matches!(
            fut1.as_mut().poll(&mut noop_cx),
            Poll::Ready(Ok(_))
        ));

        let hold_mutex = Arc::new(Mutex::new(()));
        let hold_guard = hold_mutex.lock().unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let landing_waker = Waker::from(Arc::new(BlockingLandingWaker {
            hold_mutex: Arc::clone(&hold_mutex),
            entered_tx: Mutex::new(Some(entered_tx)),
        }));
        let mut landing_cx = Context::from_waker(&landing_waker);

        let f2 = cache.open("q-2", Some("v1".into()), mib);
        let mut fut2 = Box::pin(f2.read(0..4096, None));
        assert!(fut2.as_mut().poll(&mut landing_cx).is_pending());

        // Register an independent `shutdown()` waiter BEFORE releasing the writer.
        let (shutdown_woke_tx, shutdown_woke_rx) = mpsc::channel();
        let shutdown_state = Arc::new(FlagWaker {
            woke: AtomicBool::new(false),
            woke_tx: Mutex::new(Some(shutdown_woke_tx)),
        });
        let shutdown_waker = Waker::from(Arc::clone(&shutdown_state));
        let mut shutdown_cx = Context::from_waker(&shutdown_waker);
        let mut shutdown_fut = std::pin::pin!(cache.shutdown());
        assert!(shutdown_fut.as_mut().poll(&mut shutdown_cx).is_pending());

        // Release `t4-disk-writer`: `t4-disk-waker` blocks on `hold_mutex`, while `shutdown()`
        // must still receive its wake and complete BEFORE `hold_guard` is released!
        release_tx.send(()).unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("landing waker blocks on t4-disk-waker");
        shutdown_woke_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("shutdown waiter wakes independently while landing waker is blocked");
        assert!(shutdown_state.woke.load(Ordering::Acquire));
        assert!(matches!(
            shutdown_fut.as_mut().poll(&mut shutdown_cx),
            Poll::Ready(Ok(()))
        ));

        drop(fut2);
        drop(hold_guard);
    }

    #[cfg(unix)]
    #[test]
    fn disk_writer_panic_returns_memory_victims_to_policy_without_double_panic() {
        use std::sync::atomic::AtomicBool;

        struct ArmedPolicy {
            clock: crate::cache::policy::ClockPolicy,
            panic_evict: Arc<AtomicBool>,
            panic_readmit: Arc<AtomicBool>,
        }

        impl crate::cache::policy::PlacementPolicy for ArmedPolicy {
            fn on_memory_hit(
                &self,
                chunk: crate::cache::ChunkId,
                read: &crate::cache::policy::BlockRead<'_>,
            ) {
                self.clock.on_memory_hit(chunk, read);
            }
            fn on_disk_hit(
                &self,
                chunk: crate::cache::ChunkId,
                read: &crate::cache::policy::BlockRead<'_>,
            ) -> crate::cache::policy::DiskHit {
                self.clock.on_disk_hit(chunk, read)
            }
            fn on_remote_read(
                &self,
                read: &crate::cache::policy::BlockRead<'_>,
            ) -> crate::cache::policy::Admit {
                if read.path() == b"a" {
                    Admit::Disk
                } else {
                    self.clock.on_remote_read(read)
                }
            }
            fn on_admit(
                &self,
                tier: crate::cache::policy::Tier,
                chunk: crate::cache::ChunkId,
                block: crate::cache::BlockKey,
            ) {
                if tier == crate::cache::policy::Tier::Memory
                    && self.panic_readmit.swap(false, Ordering::AcqRel)
                {
                    panic!("injected memory re-admit panic before policy records chunk");
                }
                self.clock.on_admit(tier, chunk, block);
            }
            fn pick_memory_victims(&self, count: usize) -> Vec<crate::cache::policy::MemoryVictim> {
                self.clock.pick_memory_victims(count)
            }
            fn pick_disk_victims(&self, count: usize) -> Vec<crate::cache::ChunkId> {
                if self.panic_evict.swap(false, Ordering::AcqRel) {
                    panic!("injected disk eviction panic");
                }
                self.clock.pick_disk_victims(count)
            }
            fn spill_to_disk_when_memory_full(&self) -> bool {
                true
            }
        }

        let mib = crate::cache::BLOCK_SIZE_U64;
        let dir = tempfile::tempdir().unwrap();
        let data = Bytes::from(vec![0x99u8; mib as usize]);
        let source = Arc::new(UniformSource(data.clone()));

        for panic_readmit in [false, true] {
            let gate_panic_evict = Arc::new(AtomicBool::new(false));
            let gate_panic_readmit = Arc::new(AtomicBool::new(false));
            let pe = Arc::clone(&gate_panic_evict);
            let pr = Arc::clone(&gate_panic_readmit);
            let cache = RemoteCache::builder(source.clone())
                .with_memory_capacity(mib)
                .with_disk_file(dir.path().join(format!("armed-{panic_readmit}.cache")), mib)
                .with_direct_io(false)
                .with_placement_policy(move |sizes| ArmedPolicy {
                    clock: crate::cache::policy::ClockPolicy::new(
                        sizes.memory_chunks(),
                        sizes.disk_chunks(),
                    ),
                    panic_evict: pe,
                    panic_readmit: pr,
                })
                .build()
                .unwrap();

            // 1. Place `"a"` explicitly on the sole disk chunk (`Admit::Disk`) and `"b"` on the
            // sole memory chunk (`Admit::Memory`), so both 1-chunk tiers are deterministically full.
            for key in ["a", "b"] {
                let f = cache.open(key, Some("v1".into()), mib);
                assert_eq!(
                    block_on(f.read(0..4096, None)).unwrap(),
                    data.slice(0..4096)
                );
                cache
                    .inner
                    .cache_store()
                    .owned()
                    .unwrap()
                    .wait_for_disk_writes();
            }

            gate_panic_evict.store(true, Ordering::Release);
            gate_panic_readmit.store(panic_readmit, Ordering::Release);

            // Reading `c` picks memory victim `b` into `PendingDisk`; `write_disk_batch` panics in
            // `pick_disk_victims` and returns `b` to `ClockPolicy` without double-panicking!
            let fc = cache.open("c", Some("v1".into()), mib);
            assert_eq!(
                block_on(fc.read(0..4096, None)).unwrap(),
                data.slice(0..4096)
            );
            assert!(block_on(cache.shutdown()).is_err());

            // Now with the disk writer panicked, reading `d` must still evict the returned memory
            // chunk and admit `d` into memory!
            let fd = cache.open("d", Some("v1".into()), mib);
            assert_eq!(
                block_on(fd.read(0..4096, None)).unwrap(),
                data.slice(0..4096)
            );
            assert_eq!(
                fd.try_read_memory(0..4096).as_deref(),
                Some(&data[..4096]),
                "cache with 1 memory chunk must still evict and admit into memory after writer panic"
            );
        }
    }
}
