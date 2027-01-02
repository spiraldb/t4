use std::fmt;
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::Cache;
use super::CacheBuilder;
use crate::ObjectVersion;
use crate::cache::CachePath;
use crate::cache::network::RangeReader;
use crate::cache::network::RemoteByteStream;
use crate::cache::network::RemoteError;
use crate::cache::network::RemoteResult;
use crate::cache::policy::ReadIntent;
#[cfg(any(test, feature = "__verify"))]
use crate::cache::policy::Tier;
use crate::cache::storage::FileVersion;
use crate::cache::storage::ObjectCache;
#[cfg(unix)]
use crate::cache::storage::PathRetirement;
use crate::cache::storage::PathTable;
use crate::cache::storage::VersionHint;
use crate::io::error as io_error;
use crate::io::sync::Arc;

/// Provides byte ranges from remote storage when the caller supplies metadata at open time.
#[async_trait]
pub trait RemoteStorage: Send + Sync {
    /// Fetches the requested byte range in order and returns an error if the version differs.
    /// For immutable and uncached reads, `t4` passes `None`.
    ///
    /// Returned streams must produce pieces independently and must not wait for earlier `Bytes`
    /// pieces to drop.
    /// T4 can retain received pieces across a block while it coalesces merged GETs or forwards a
    /// discarded block to waiting reads.
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream>;
}

/// Caches reads over a read-only [`RemoteStorage`] source. A clone shares the cache.
#[derive(Clone)]
pub struct RemoteCache {
    inner: Arc<RemoteBackend>,
}

struct RemoteBackend {
    storage: Arc<dyn RemoteStorage>,
    cache: Cache,
}

impl std::ops::Deref for RemoteBackend {
    type Target = Cache;

    fn deref(&self) -> &Cache {
        &self.cache
    }
}

impl fmt::Debug for RemoteCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteCache").finish_non_exhaustive()
    }
}

impl RemoteCache {
    /// Creates a [`CacheBuilder`] backed by `storage`.
    pub fn builder(storage: Arc<dyn RemoteStorage>) -> CacheBuilder<Self> {
        CacheBuilder::new(|resources| Self {
            inner: Arc::new(RemoteBackend {
                storage,
                cache: resources.cache,
            }),
        })
    }

    /// This method returns a lock-free snapshot of this cache and its clones without I/O or IPC.
    /// [`CacheStats`](crate::CacheStats) describes the scope and cost of the snapshot.
    pub fn stats(&self) -> crate::CacheStats {
        self.inner.stats()
    }

    /// Opens a file with caller-supplied metadata and sends no `HEAD` request.
    /// [`ObjectVersion`] defines the tag and path limits and the contract for untagged files.
    pub fn open(
        &self,
        path: impl Into<String>,
        version: impl Into<ObjectVersion>,
        size: u64,
    ) -> RemoteFile {
        let path = path.into();
        let version = version.into();
        let immutable_key =
            matches!(version, ObjectVersion::Immutable).then(|| CachePath::encode_immutable(&path));
        RemoteFile {
            direct_local_cache: self.inner.direct_local_cache(),
            cache: self.clone(),
            path,
            version,
            size,
            immutable_key,
            version_hint: VersionHint::new(),
        }
    }

    /// Returns the cached byte size for `path` and `version` and sends no request to
    /// [`RemoteStorage`].
    /// A shared client queries the owner and returns `None` when absent or when the owner is
    /// unavailable.
    ///
    /// - [`ObjectVersion::Tag`] returns a size only if the cached tagged entry for `path` has the
    ///   exact same tag.
    /// - [`ObjectVersion::Immutable`] checks the separate immutable entry for `path`.
    /// - [`ObjectVersion::Uncached`] and over-limit keys always return `None`.
    pub async fn known_size(&self, path: &str, version: &ObjectVersion) -> Option<u64> {
        let immutable;
        let (key, e_tag) = match version {
            ObjectVersion::Tag(tag) => (path.as_bytes(), Some(tag.as_str())),
            ObjectVersion::Immutable => {
                immutable = CachePath::encode_immutable(path);
                (immutable.as_ref(), Some(""))
            }
            ObjectVersion::Uncached => return None,
        };
        self.inner.known_size(key, e_tag).await
    }

    /// After an external write or delete, call this method to retire the tagged and immutable
    /// entries for `path`.
    ///
    /// The cache ignores paths longer than 1,024 bytes. Remote storage does not change.
    /// Open files keep their original metadata and can fetch the bytes again.
    ///
    /// A connected shared client waits for the owner to retire both entries.
    /// If the owner is unavailable, the client retains the request for retry.
    /// If the client queue overflows, the owner can retire all paths on replay.
    ///
    /// If `invalidate` or [`Self::invalidate_all`] retires a persisted path after
    /// [`Self::shutdown`], [`persistence_healthy()`](crate::CacheStats::persistence_healthy)
    /// returns `false`.
    /// The next reopen discards all persisted entries.
    pub async fn invalidate(&self, path: &str) {
        let path = path.as_bytes();
        if let Some(cache) = self.inner.local_cache() {
            cache.forget_committed(path);
        } else {
            #[cfg(unix)]
            self.retire_on_owner(path, PathRetirement::All).await;
        }
    }

    /// Applies [`Self::invalidate`] to all paths in the cache.
    pub async fn invalidate_all(&self) {
        let store = &self.inner.cache_store;
        store.forget_all_paths();
        #[cfg(unix)]
        store.sync_forgets().await;
    }

    #[cfg(unix)]
    async fn retire_on_owner(&self, path: &[u8], scope: PathRetirement<'_>) {
        let store = &self.inner.cache_store;
        if path.len() <= PathTable::MAX_PATH_LEN {
            if let Some(immutable) = CachePath::opposite_key(path) {
                store.forget_path(&immutable, PathRetirement::All);
            }
            store.forget_path(path, scope);
        }
        store.sync_forgets().await;
    }

    /// Drains pending disk writes, closes disk allocation, and flushes the persistence log.
    ///
    /// In simulation mode, this performs a clean shutdown, unlike `Drop` or
    /// `Simulation::crash_process`.
    /// In multiprocess shared mode, the owner shuts down the disk tier.
    /// A shared client flushes pending retirements on best effort when an owner is reachable, then
    /// disconnects and leaves the owner's disk tier intact.
    /// If disconnected with no reachable owner, a shared client still returns `Ok(())`.
    pub async fn shutdown(&self) -> crate::Result<()> {
        self.inner.shutdown().await
    }

    #[cfg(any(test, feature = "__verify"))]
    pub(super) fn tracked_paths_capacity(&self) -> usize {
        self.inner
            .local_cache()
            .map_or(0, ObjectCache::tracked_paths_capacity)
    }

    #[cfg(any(test, feature = "__verify"))]
    pub(super) fn check_at_rest(&self) -> Result<Vec<(Tier, crate::cache::ChunkId)>, String> {
        self.inner.check_at_rest()
    }

    #[cfg(feature = "__verify")]
    pub(super) fn wait_until_at_rest(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Vec<(Tier, crate::cache::ChunkId)>, String> {
        self.inner.wait_until_at_rest(timeout)
    }

    /// Admits the bytes of a committed write.
    ///
    /// Call this method only after remote storage confirms the write.
    /// Pass the exact bytes in offset order.
    ///
    /// This call skips empty pieces and returns a file with the total size of the pieces.
    /// It sends no request to [`RemoteStorage`].
    /// The contract for [`ObjectVersion`] also applies to this file.
    ///
    /// A shared client admits no blocks and waits for the owner to retire superseded keys.
    /// If the owner is unavailable, the client retains those retirements for retry.
    ///
    /// - [`ObjectVersion::Tag`] retires the immutable entry and any entry with a different tag or
    ///   size. On a local cache or shared owner, a matching `(path, tag, size)` entry keeps
    ///   resident blocks and fills gaps.
    /// - [`ObjectVersion::Immutable`] retires both cached entries. A local cache or shared owner
    ///   replaces them with a fresh entry, even if the size matches.
    /// - [`ObjectVersion::Uncached`] and objects over the path, tag, or size limits retire both
    ///   keys and admit no blocks.
    ///
    /// Admission is best-effort. A later read fetches missing blocks from [`RemoteStorage`].
    /// The cache can skip blocks for these reasons:
    ///
    /// - The target tier has no space for the block.
    /// - A read of the same block is already in flight.
    /// - If `pieces` yields more than 16,384 non-empty pieces, the owner admits only metadata.
    ///   A matching tagged entry keeps its blocks.
    /// - The path or tag exceeds the limit for [`ObjectVersion`].
    /// - The total size exceeds the maximum cacheable file size of `(2^24 - 1)` MiB
    ///   (`17_592_184_995_840` bytes, about 16 TiB).
    pub async fn admit_committed(
        &self,
        path: impl Into<String>,
        version: impl Into<ObjectVersion>,
        pieces: impl IntoIterator<Item = Bytes>,
    ) -> RemoteFile {
        let mut file = self.open(path, version, 0);
        let Some(cache) = self.inner.local_cache() else {
            file.size = AdmittedPieces::sum_remaining(0, pieces.into_iter());
            #[cfg(unix)]
            {
                let path = file.path.as_bytes();
                let size = file.size;
                let scope = PathTable::cacheable(path, file.version.as_tag(), size).map_or(
                    PathRetirement::All,
                    |e_tag| PathRetirement::ExceptVersion { e_tag, size },
                );
                self.retire_on_owner(path, scope).await;
            }
            return file;
        };
        let (total_bytes, admitted) = if file.version.is_cached() {
            let (key_path, tag) = file.key();
            AdmittedPieces::collect(key_path, tag, pieces)
        } else {
            (AdmittedPieces::sum_remaining(0, pieces.into_iter()), None)
        };
        file.size = total_bytes;
        if let Some(admitted) = admitted {
            let (key_path, tag) = file.key();
            let hint = match admitted {
                AdmittedPieces::MetadataOnly => {
                    cache.admit_written_metadata(key_path, tag, file.size())
                }
                AdmittedPieces::Payload(payload) => {
                    cache
                        .admit_written(key_path, tag, file.size(), payload.as_slice())
                        .await
                }
            };
            if let Some(hint) = hint {
                file.version_hint = hint;
            }
        } else {
            cache.forget_committed(file.path.as_bytes());
        }
        file
    }
}

enum AdmittedPieces {
    MetadataOnly,
    Payload(PayloadPieces),
}

#[derive(Debug)]
pub(super) enum PayloadPieces {
    Empty,
    Single(Bytes),
    Many(Vec<Bytes>),
}

impl AdmittedPieces {
    /// Matches `WriteStagingBudget::MAX_STAGED_PIECES` so pathological one-byte piece streams
    /// cannot retain unbounded `Vec<Bytes>` buffers before admission.
    const MAX_ADMITTED_PIECES: usize = 16_384;

    fn collect(
        key_path: &[u8],
        tag: &str,
        pieces: impl IntoIterator<Item = Bytes>,
    ) -> (u64, Option<Self>) {
        let mut iter = pieces.into_iter();
        if PathTable::cacheable(key_path, Some(tag), 0).is_err() {
            return (Self::sum_remaining(0, iter), None);
        }

        let mut total_bytes = 0u64;
        let mut collected = PayloadPieces::Empty;
        while let Some(piece) = iter.next() {
            if piece.is_empty() {
                continue;
            }
            let Some(next_total) = total_bytes
                .checked_add(piece.len() as u64)
                .filter(|&size| size <= FileVersion::MAX_SIZE)
            else {
                let start = total_bytes.saturating_add(piece.len() as u64);
                drop(piece);
                drop(collected);
                return (Self::sum_remaining(start, iter), None);
            };
            total_bytes = next_total;
            if collected.as_slice().len() >= Self::MAX_ADMITTED_PIECES {
                drop(piece);
                drop(collected);
                let final_bytes = Self::sum_remaining(total_bytes, iter);
                let displace_only =
                    (final_bytes <= FileVersion::MAX_SIZE).then_some(Self::MetadataOnly);
                return (final_bytes, displace_only);
            }
            collected.push(piece, iter.size_hint().0);
        }
        (total_bytes, Some(Self::Payload(collected)))
    }

    fn sum_remaining(initial: u64, iter: impl Iterator<Item = Bytes>) -> u64 {
        iter.fold(initial, |acc, piece| acc.saturating_add(piece.len() as u64))
    }
}

impl PayloadPieces {
    pub(super) fn push(&mut self, piece: Bytes, remaining: usize) {
        match self {
            Self::Empty => *self = Self::Single(piece),
            Self::Single(first) => {
                let mut many = Vec::with_capacity(remaining.min(64) + 2);
                many.push(std::mem::take(first));
                many.push(piece);
                *self = Self::Many(many);
            }
            Self::Many(many) => many.push(piece),
        }
    }

    pub(super) fn as_slice(&self) -> &[Bytes] {
        match self {
            Self::Empty => &[],
            Self::Single(piece) => std::slice::from_ref(piece),
            Self::Many(pieces) => pieces.as_slice(),
        }
    }
}

/// Represents a file with caller-supplied metadata on a [`RemoteCache`].
#[derive(Clone)]
pub struct RemoteFile {
    direct_local_cache: Option<Arc<ObjectCache>>,
    cache: RemoteCache,
    path: String,
    version: ObjectVersion,
    size: u64,
    immutable_key: Option<Vec<u8>>,
    version_hint: VersionHint,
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
    #[inline]
    fn local_cache(&self) -> Option<&ObjectCache> {
        self.direct_local_cache
            .as_deref()
            .or_else(|| self.cache.inner.local_cache())
    }

    /// Returns the object path supplied to open this file.
    #[expect(
        clippy::same_name_method,
        reason = "The public accessor also implements the internal reader contract."
    )]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the version policy that the caller supplied for this file.
    pub fn object_version(&self) -> &ObjectVersion {
        &self.version
    }

    /// Returns the file size in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    #[inline]
    fn key(&self) -> (&[u8], &str) {
        (
            self.immutable_key
                .as_deref()
                .unwrap_or(self.path.as_bytes()),
            self.version.as_tag().unwrap_or_default(),
        )
    }

    #[inline]
    fn bounded(&self, range: Range<u64>) -> crate::Result<Range<u64>> {
        let end = range.end.min(self.size);
        if range.start >= end {
            return Err(crate::Error::RangeOutOfBounds);
        }
        Ok(range.start..end)
    }

    /// Reads `range` from local memory and starts no disk or network I/O.
    ///
    /// Clamps `range.end` to [`Self::size`].
    /// Returns `None` for an empty or out-of-bounds range, for [`ObjectVersion::Uncached`], or on
    /// a shared client.
    /// Also returns `None` when any requested block is absent from local memory.
    /// When this method returns `Some(bytes)`, the first byte's address matches its file offset
    /// modulo 4 KiB.
    pub fn try_read_memory(&self, range: Range<u64>) -> Option<Bytes> {
        if !self.version.is_cached() {
            return None;
        }
        let range = self.bounded(range).ok()?;
        let cache = self.local_cache()?;
        let (path, tag) = self.key();
        cache.try_read_memory(path, tag, self.size, range, Some(&self.version_hint))
    }

    /// Reads a nonempty `range` and clamps `range.end` to [`Self::size`].
    ///
    /// Returns [`crate::Error::RangeOutOfBounds`] (wrapped in [`RemoteError`]) if `range` is empty
    /// or starts at or past [`Self::size`]. The first byte's address matches its file offset
    /// modulo 4 KiB.
    pub async fn read(&self, range: Range<u64>, intent: Option<ReadIntent>) -> RemoteResult<Bytes> {
        let range = self.bounded(range)?;
        if self.version.is_cached()
            && let Some(cache) = self.local_cache()
        {
            let (path, tag) = self.key();
            if let Some(bytes) = cache.try_read_resident_block(
                path,
                tag,
                self.size,
                range.clone(),
                intent,
                Some(&self.version_hint),
            ) {
                return Ok(bytes);
            }
        }
        self.read_miss(range, intent).await
    }

    /// Reads the ranges in caller order and clamps each end to [`Self::size`].
    /// An empty list returns an empty vector without I/O.
    /// If any range is empty or starts at or past the file size, the method returns
    /// [`crate::Error::RangeOutOfBounds`] in a [`RemoteError`] before any read.
    /// Each first byte has an address that matches its file offset modulo 4 KiB.
    pub async fn read_ranges(
        &self,
        ranges: &[Range<u64>],
        intent: Option<ReadIntent>,
    ) -> RemoteResult<Vec<Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        for range in ranges {
            self.bounded(range.clone())?;
        }
        let (path, tag) = self.key();
        let tag = self.version.is_cached().then_some(tag);
        if let Some(tag) = tag
            && let Some(cache) = self.local_cache()
            && let Some(bytes) = cache.try_read_resident_ranges(
                path,
                tag,
                self.size,
                ranges,
                intent,
                Some(&self.version_hint),
            )
        {
            return Ok(bytes);
        }
        self.cache
            .inner
            .read_ranges_miss(self, path, tag, self.size, ranges, intent)
            .await
    }

    #[cold]
    fn read_miss(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> BoxFuture<'_, RemoteResult<Bytes>> {
        Box::pin(self.read_slow(range, intent))
    }

    async fn read_slow(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> RemoteResult<Bytes> {
        if !self.version.is_cached() {
            return self.cache.inner.fetch_direct(self, range).await;
        }
        let (path, tag) = self.key();
        match self
            .cache
            .inner
            .read_through_slow(self, path, tag, self.size, range.clone(), intent)
            .await?
        {
            Some(bytes) => Ok(bytes),
            None => self.cache.inner.fetch_direct(self, range).await,
        }
    }
}

impl RangeReader for RemoteFile {
    type Error = RemoteError;
    type Body<'a> = RemoteByteStream;

    fn path(&self) -> &str {
        &self.path
    }

    async fn get(&self, range: Range<u64>) -> RemoteResult<RemoteByteStream> {
        self.cache
            .inner
            .storage
            .get(&self.path, self.version.as_tag(), range)
            .await
    }

    fn cache_error(error: io_error::Error) -> RemoteError {
        Box::new(error)
    }

    fn wrong_length(message: String) -> RemoteError {
        message.into()
    }
}

#[cfg(test)]
#[path = "remote_tests/mod.rs"]
mod remote_tests;

#[cfg(test)]
#[cfg(all(unix, not(feature = "shuttle")))]
#[path = "shutdown_tests.rs"]
mod shutdown_tests;
