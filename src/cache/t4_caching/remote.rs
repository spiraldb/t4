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
        CacheBuilder::new("RemoteCacheBuilder", |resources| Self {
            inner: Cache::new(storage, resources.cache_store, resources.network),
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

    #[test]
    fn bounded_remote_cache_validates_zero_and_caps_tracked_paths() {
        let data = Bytes::from_static(b"0123456789abcdef");
        let source = Arc::new(PatternSource {
            data: data.clone(),
            gets: AtomicUsize::new(0),
        });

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

        let cache = RemoteCache::builder(source.clone())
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
}
