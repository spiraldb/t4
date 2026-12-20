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

    /// Best-effort write-through admission for an object whose bytes have already been
    /// committed to remote storage under `version` (or `None` for an immutable path).
    ///
    /// Callers must invoke this method only *after* the remote write has durably succeeded.
    ///
    /// Issues zero `HEAD` or `GET` requests against [`RemoteStorage`] and returns a
    /// ready-to-read [`RemoteFile`] bound to `(path, version, payload.len())`. Subsequent
    /// reads via the returned [`RemoteFile`] (including synchronous
    /// [`RemoteFile::try_read_memory`] when admitted to memory) hit with zero
    /// [`RemoteStorage::get`] calls and preserve 4 KiB page-offset alignment while blocks
    /// remain resident and the path is not displaced by a concurrent or later version.
    pub async fn admit_committed(
        &self,
        path: impl Into<String>,
        version: Option<String>,
        payload: Bytes,
    ) -> RemoteFile {
        let file = self.open(path, version, payload.len() as u64);
        let (key_path, tag) = file.key();
        self.inner
            .cache_store
            .admit_written(key_path, tag, file.size(), std::slice::from_ref(&payload))
            .await;
        file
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
    use super::super::test_support::{CountingWaker, ManualGate};
    use super::*;
    use crate::cache::ChunkId;
    use crate::cache::policy::{
        Admit, BlockRead, BlockWrite, DiskHit, FetchRuns, FixedPlacementPolicy, Io, IoEvent,
        LocatedRead, MemoryVictim, PlacementPolicy, ReadPlan, ReadPolicy, Tier,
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

    #[derive(Debug, PartialEq, Eq)]
    struct RecordedWrite {
        path: Vec<u8>,
        file_size: u64,
        block_index: u32,
    }

    struct WriteRecordingPlacement {
        inner: FixedPlacementPolicy,
        writes: Arc<Mutex<Vec<RecordedWrite>>>,
    }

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

    #[test]
    fn admit_committed_serves_single_multi_block_and_empty_objects_with_zero_gets() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let single = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let multi = Bytes::from(
            (0..(2 * mib + 37) as usize)
                .map(|i| ((i * 7 + 3) % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let source = Arc::new(PatternSource {
            data: multi.clone(),
            gets: AtomicUsize::new(0),
        });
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
                block_on(cache.admit_committed("dir/single.bin", version.clone(), single.clone()));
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
                block_on(cache.admit_committed("dir/multi.bin", version.clone(), multi.clone()));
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
                block_on(cache.admit_committed("dir/empty.bin", version.clone(), Bytes::new()));
            assert_eq!(empty.size(), 0);
            assert_eq!(empty.try_read_memory(0..1), None);
            assert!(block_on(empty.read(0..1, None)).is_err());
        }

        assert_eq!(source.gets.load(Ordering::Relaxed), 0);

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
    fn admit_committed_replaces_prior_version_including_with_empty_object() {
        let source = Arc::new(PatternSource {
            data: Bytes::from_static(b"remote-fallback"),
            gets: AtomicUsize::new(0),
        });
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();

        let v1 = block_on(cache.admit_committed(
            "mutable",
            Some("v1".into()),
            Bytes::from_static(b"version-one"),
        ));
        assert_eq!(
            v1.try_read_memory(0..11),
            Some(Bytes::from_static(b"version-one"))
        );

        let v2 = block_on(cache.admit_committed(
            "mutable",
            Some("v2".into()),
            Bytes::from_static(b"version-two-longer"),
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
        let v3 = block_on(cache.admit_committed("mutable", Some("v3".into()), Bytes::new()));
        assert_eq!(v3.size(), 0);
        assert_eq!(v2.try_read_memory(0..18), None);
        assert_eq!(source.gets.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn admit_committed_falls_back_gracefully_for_uncacheable_long_paths() {
        let payload = Bytes::from_static(b"long-path-payload");
        let source = Arc::new(PatternSource {
            data: payload.clone(),
            gets: AtomicUsize::new(0),
        });
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(4 << 20)
            .build()
            .unwrap();

        // 1024-byte immutable path exceeds the 1023-byte limit (1 byte reserved for 0xff prefix).
        let path_1024 = "p".repeat(1024);
        let uncacheable_immutable =
            block_on(cache.admit_committed(path_1024.clone(), None, payload.clone()));
        assert_eq!(
            uncacheable_immutable.try_read_memory(0..payload.len() as u64),
            None
        );
        assert_eq!(
            block_on(uncacheable_immutable.read(0..payload.len() as u64, None)).unwrap(),
            payload
        );
        assert_eq!(source.gets.load(Ordering::Relaxed), 1);

        // 1024-byte versioned path IS cacheable and hits with zero additional GETs.
        let cacheable_versioned =
            block_on(cache.admit_committed(path_1024, Some("v1".into()), payload.clone()));
        assert_eq!(
            cacheable_versioned.try_read_memory(0..payload.len() as u64),
            Some(payload.clone())
        );
        assert_eq!(source.gets.load(Ordering::Relaxed), 1);

        // 1025-byte versioned path exceeds the 1024-byte PathTable limit and falls back.
        let uncacheable_versioned =
            block_on(cache.admit_committed("q".repeat(1025), Some("v1".into()), payload.clone()));
        assert_eq!(
            uncacheable_versioned.try_read_memory(0..payload.len() as u64),
            None
        );
        assert_eq!(
            block_on(uncacheable_versioned.read(0..payload.len() as u64, None)).unwrap(),
            payload
        );
        assert_eq!(source.gets.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn admit_committed_respects_bypass_and_discard_policies() {
        let payload = Bytes::from_static(b"uncached-write");
        for admit in [Admit::Bypass, Admit::Discard] {
            let source = Arc::new(PatternSource {
                data: payload.clone(),
                gets: AtomicUsize::new(0),
            });
            let cache = RemoteCache::builder(source.clone())
                .with_memory_capacity(4 << 20)
                .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
                .build()
                .unwrap();

            let file =
                block_on(cache.admit_committed("ephemeral", Some("v1".into()), payload.clone()));
            assert_eq!(source.gets.load(Ordering::Relaxed), 0);
            assert_eq!(file.try_read_memory(0..payload.len() as u64), None);
            assert_eq!(
                block_on(file.read(0..payload.len() as u64, None)).unwrap(),
                payload
            );
            assert_eq!(source.gets.load(Ordering::Relaxed), 1);
        }
    }

    #[cfg(unix)]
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
            let source = Arc::new(PatternSource {
                data: disk_payload.clone(),
                gets: AtomicUsize::new(0),
            });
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
                    disk_payload.clone(),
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
            assert_eq!(source.gets.load(Ordering::Relaxed), 0);
        }

        // 2. Memory-full spillover under default ClockPolicy persists across restart with zero GETs.
        {
            let dir = tempfile::tempdir().unwrap();
            let source = Arc::new(PatternSource {
                data: spill_payload.clone(),
                gets: AtomicUsize::new(0),
            });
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
                    block_on(cache.admit_committed("persisted-spill", None, spill_payload.clone()));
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
                assert_eq!(source.gets.load(Ordering::Relaxed), 0);
                // Admit a 4th block to evict `persisted-spill`'s remaining memory-resident block
                // to disk before restart (dropping `cache` drains queued disk writes only).
                let _evict = block_on(cache.admit_committed(
                    "evictor",
                    Some("v1".into()),
                    Bytes::from(vec![0xFFu8; mib as usize]),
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
            assert_eq!(source.gets.load(Ordering::Relaxed), 0);
        }
    }

    #[derive(Clone, Default)]
    struct GatedSleeps(Arc<Mutex<Vec<Arc<ManualGate>>>>);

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

    struct GatedSequenceSource {
        data: Bytes,
        gates: Mutex<std::collections::VecDeque<Option<Arc<ManualGate>>>>,
        gets: Mutex<Vec<(String, Range<u64>)>>,
    }

    impl GatedSequenceSource {
        fn new(data: Bytes, gates: impl IntoIterator<Item = Option<Arc<ManualGate>>>) -> Arc<Self> {
            Arc::new(Self {
                data,
                gates: Mutex::new(gates.into_iter().collect()),
                gets: Mutex::new(Vec::new()),
            })
        }

        fn stall_first(data: Bytes, first_gate: Arc<ManualGate>) -> Arc<Self> {
            Self::new(data, [Some(first_gate)])
        }

        fn get_count(&self) -> usize {
            self.gets.lock().unwrap().len()
        }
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
            let sleeps = GatedSleeps::default();
            let source = GatedSequenceSource::stall_first(data.clone(), Arc::clone(&first_gate));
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

    #[cfg(unix)]
    #[test]
    fn shared_mode_remote_client_recovers_from_stalled_blocks_without_session_sleep() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        for (blocks, intent) in [(1u64, None), (36, Some(ReadIntent::Throughput))] {
            let dir = tempfile::tempdir().unwrap();
            let len = blocks * mib;
            let mem = blocks.max(4) * mib + (4 << 20);
            let data = Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>());
            let first_gate = Arc::new(ManualGate::default());
            let source = GatedSequenceSource::stall_first(data.clone(), Arc::clone(&first_gate));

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

    #[test]
    fn stalled_owner_exhausting_network_cap_allows_peer_timeout_bypass() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

        for resume_stalled in [true, false] {
            let first_gate = Arc::new(ManualGate::default());
            let sleeps = GatedSleeps::default();
            let source = GatedSequenceSource::stall_first(data.clone(), Arc::clone(&first_gate));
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

    #[test]
    fn stalled_merged_get_sender_allows_joined_peer_timeout_bypass() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let data = Bytes::from((0..2 * mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());

        for resume_stalled in [true, false] {
            let blocker_gate = Arc::new(ManualGate::default());
            let merged_gate = Arc::new(ManualGate::default());
            let sleeps = GatedSleeps::default();
            let source = GatedSequenceSource::new(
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

            cache.assert_idle();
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

            cache.assert_idle();
        }
    }

    #[test]
    fn stalled_recovery_get_after_original_owner_departs_still_recovers_next_reader() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let data = Bytes::from((0..mib).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let gate_a = Arc::new(ManualGate::default());
        let gate_b = Arc::new(ManualGate::default());
        let sleeps = GatedSleeps::default();
        let source = GatedSequenceSource::new(data.clone(), [Some(gate_a), Some(gate_b), None]);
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
        let sleeps = GatedSleeps::default();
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

        cache.assert_idle();
    }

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
        let source = GatedSequenceSource::new(data.clone(), [Some(gate_a), Some(gate_b), None]);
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

    #[test]
    fn resumed_owner_that_stalls_again_recovers_after_one_timeout() {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let gate_a1 = Arc::new(ManualGate::default());
        let gate_a2 = Arc::new(ManualGate::default());
        let gate_b = Arc::new(ManualGate::default());
        let sleeps = GatedSleeps::default();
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
        assert_eq!(source.gets.lock().unwrap().len(), 2);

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
        assert_eq!(source.gets.lock().unwrap().len(), 2);

        // 4. After that single full timeout with zero progress, C must start immediately.
        sleeps.open(2);
        assert_eq!(
            block_on(reader_c).unwrap(),
            PacedSource::bytes_for("file-c", mib)
        );
        assert_eq!(source.gets.lock().unwrap().len(), 3);

        drop(reader_a);
        drop(reader_b);
        cache.assert_idle();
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
        /// Polls a single-poll `UniformSource` read to `Ready`, enqueuing `key` into `DiskQueue`
        /// without blocking on an executor.
        fn poll_ready_read(cache: &RemoteCache, key: &str) {
            use std::task::{Context, Poll, Waker};

            let file = cache.open(key, Some("v1".into()), crate::cache::BLOCK_SIZE_U64);
            let mut cx = Context::from_waker(Waker::noop());
            let mut fut = std::pin::pin!(file.read(0..4096, None));
            assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
        }

        /// Builds a 1-chunk disk cache with `queue_depth = 1`, warms its sole disk chunk, and
        /// parks `t4-disk-writer` inside `pick_disk_victims` on an `"in-flight"` landing.
        fn build_and_park(
            dir: &std::path::Path,
            name: &str,
            source: Arc<UniformSource>,
        ) -> (RemoteCache, std::sync::mpsc::Sender<()>) {
            let (cache, _, _, release_tx, _) = Self::build_and_park_with_gate(dir, name, source);
            (cache, release_tx)
        }

        /// Parks `t4-disk-writer` on `"q-0"` and fills the sole `DiskQueue` slot with `"q-1"` so
        /// the next landing deterministically enters `waiting_landings`.
        fn build_and_fill_queue(
            dir: &std::path::Path,
            name: &str,
            source: Arc<UniformSource>,
        ) -> (RemoteCache, std::sync::mpsc::Sender<()>) {
            let (cache, release_tx) = Self::build_and_park(dir, name, source);
            Self::poll_ready_read(&cache, "q-1");
            (cache, release_tx)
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

            Self::poll_ready_read(&cache, "q-0");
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

        // Fill the 1-slot `DiskQueue` while `t4-disk-writer` is parked on `q-0`.
        GatedDiskEvict::poll_ready_read(&cache, "q-1");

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
        drop(cache);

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
            task_mutex: Mutex<()>,
            woke_on_writer: AtomicBool,
            wake_entered_tx: Mutex<Option<mpsc::Sender<()>>>,
            wake_done_tx: Mutex<Option<mpsc::Sender<()>>>,
        }

        impl TaskMutexWaker {
            fn new() -> (Arc<Self>, Waker, mpsc::Receiver<()>, mpsc::Receiver<()>) {
                let (wake_entered_tx, wake_entered_rx) = mpsc::channel();
                let (wake_done_tx, wake_done_rx) = mpsc::channel();
                let state = Arc::new(Self {
                    task_mutex: Mutex::new(()),
                    woke_on_writer: AtomicBool::new(false),
                    wake_entered_tx: Mutex::new(Some(wake_entered_tx)),
                    wake_done_tx: Mutex::new(Some(wake_done_tx)),
                });
                let waker = Waker::from(Arc::clone(&state));
                (state, waker, wake_entered_rx, wake_done_rx)
            }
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
            let (cache, release_tx) = GatedDiskEvict::build_and_park(
                dir.path(),
                "task-mutex-repoll",
                Arc::clone(&source),
            );
            let (state, waker, wake_entered_rx, wake_done_rx) = TaskMutexWaker::new();
            let mut cx = Context::from_waker(&waker);

            let task_guard = state.task_mutex.lock().unwrap();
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
            let (cache, release_tx) = GatedDiskEvict::build_and_park(
                dir.path(),
                "task-mutex-cancel-shutdown",
                Arc::clone(&source),
            );
            let (state, waker, _, _) = TaskMutexWaker::new();
            let mut cx = Context::from_waker(&waker);

            let task_guard = state.task_mutex.lock().unwrap();
            let shutdown_cache = cache.clone();
            let mut shutdown_fut = Box::pin(async move { shutdown_cache.shutdown().await });
            assert!(shutdown_fut.as_mut().poll(&mut cx).is_pending());
            drop(shutdown_fut);

            release_tx.send(()).unwrap();
            drop(cache);
            drop(task_guard);
            assert!(
                !state.woke_on_writer.load(Ordering::Acquire),
                "cancelled shutdown future must remove its waker from shutdown_wakers"
            );
        }

        // Sub-case C: executor polls a queue-full read (`waiting_landings` -> `Pending`) under
        // `task_mutex`, cancels the read future, and drops the last `RemoteCache` while still
        // holding `task_mutex` BEFORE `t4-disk-writer` pops the next batch.
        {
            let (cache, release_tx) = GatedDiskEvict::build_and_fill_queue(
                dir.path(),
                "task-mutex-cancel-read",
                Arc::clone(&source),
            );
            let (state, waker, _, _) = TaskMutexWaker::new();
            let mut cx = Context::from_waker(&waker);

            let task_guard = state.task_mutex.lock().unwrap();
            let f2 = cache.open("q-2", Some("v1".into()), mib);
            let mut fut2 = Box::pin(f2.read(0..4096, None));
            assert!(fut2.as_mut().poll(&mut cx).is_pending());
            drop(fut2);
            drop(f2);

            release_tx.send(()).unwrap();
            drop(cache);
            drop(task_guard);
            assert!(
                !state.woke_on_writer.load(Ordering::Acquire),
                "cancelled waiting_landings read must remove its waker before batch drain"
            );
        }

        // Sub-case D: `take_all()` transfers the `waiting_landings` waker and blocks inside
        // `Waker::wake()` waiting for `task_mutex` BEFORE the executor cancels the read and drops
        // the last `RemoteCache` under `task_mutex`. Because `t4-disk-waker` dispatches wakers off
        // `t4-disk-writer`, `drop(cache)` finishes without deadlocking while `task_mutex` is held.
        {
            let (cache, release_tx) = GatedDiskEvict::build_and_fill_queue(
                dir.path(),
                "task-mutex-post-take-cancel",
                source,
            );
            let (state, waker, wake_entered_rx, wake_done_rx) = TaskMutexWaker::new();
            let mut cx = Context::from_waker(&waker);

            let task_guard = state.task_mutex.lock().unwrap();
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

            GatedDiskEvict::poll_ready_read(&cache, "q-0");
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            GatedDiskEvict::poll_ready_read(&cache, "q-1");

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

            let (cache, release_tx) = GatedDiskEvict::build_and_fill_queue(
                dir.path(),
                "panicking-sibling-waker",
                Arc::clone(&source),
            );

            let panic_read_flag = Arc::new(PanicWake(AtomicBool::new(false)));
            let panic_read_waker = Waker::from(Arc::clone(&panic_read_flag));
            let mut panic_read_cx = Context::from_waker(&panic_read_waker);
            let f2 = cache.open("q-2", Some("v1".into()), mib);
            let mut fut2 = std::pin::pin!(f2.read(0..4096, None));
            assert!(fut2.as_mut().poll(&mut panic_read_cx).is_pending());

            let (sibling_read_tx, sibling_read_rx) = mpsc::channel();
            let sibling_read_waker = Waker::from(Arc::new(SignalWake(sibling_read_tx)));
            let mut sibling_read_cx = Context::from_waker(&sibling_read_waker);
            let f3 = cache.open("q-3", Some("v1".into()), mib);
            let mut fut3 = std::pin::pin!(f3.read(0..4096, None));
            assert!(fut3.as_mut().poll(&mut sibling_read_cx).is_pending());

            let panic_shut_flag = Arc::new(PanicWake(AtomicBool::new(false)));
            let panic_shut_waker = Waker::from(Arc::clone(&panic_shut_flag));
            let mut panic_shut_cx = Context::from_waker(&panic_shut_waker);
            let mut shut1 = std::pin::pin!(cache.shutdown());
            assert!(shut1.as_mut().poll(&mut panic_shut_cx).is_pending());

            let (sibling_shut_tx, sibling_shut_rx) = mpsc::channel();
            let sibling_shut_waker = Waker::from(Arc::new(SignalWake(sibling_shut_tx)));
            let mut sibling_shut_cx = Context::from_waker(&sibling_shut_waker);
            let mut shut2 = std::pin::pin!(cache.shutdown());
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
        let (cache, release_tx) =
            GatedDiskEvict::build_and_fill_queue(dir.path(), "blocked-landing", source);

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

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use super::*;
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;
    use futures_util::stream;
    use shuttle::future::block_on;

    struct StaticSource {
        data: Bytes,
    }

    #[async_trait]
    impl RemoteStorage for StaticSource {
        async fn get(
            &self,
            _path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            let slice = self.data.slice(range.start as usize..range.end as usize);
            let mid = slice.len() / 2;
            Ok(Box::pin(stream::iter([
                Ok(slice.slice(..mid)),
                Ok(slice.slice(mid..)),
            ])))
        }
    }

    #[test]
    fn concurrent_admit_committed_races_remote_file_read_safely() {
        let payload = Bytes::from((0u32..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        TestSchedule::iterations(200, move || {
            let source = Arc::new(StaticSource {
                data: payload.clone(),
            });
            let cache = RemoteCache::builder(source)
                .with_memory_capacity(4 << 20)
                .build()
                .unwrap();

            let writer_cache = cache.clone();
            let writer_payload = payload.clone();
            let writer = thread::spawn(move || {
                block_on(writer_cache.admit_committed(
                    "raced/object",
                    Some("v1".into()),
                    writer_payload,
                ))
            });

            let reader_cache = cache.clone();
            let len = payload.len() as u64;
            let expected = payload.slice(19..5000);
            let reader = thread::spawn(move || {
                let file = reader_cache.open("raced/object", Some("v1".into()), len);
                let bytes = block_on(file.read(19..5000, None)).unwrap();
                assert_eq!(bytes, expected);
                assert_eq!(bytes.as_ptr() as usize % crate::PAGE_SIZE, 19);
            });

            let admitted = writer.join().unwrap();
            reader.join().unwrap();
            assert_eq!(admitted.try_read_memory(0..len), Some(payload.clone()));
        });
    }
}
