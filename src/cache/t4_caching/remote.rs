use std::fmt;
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::Cache;
use super::CacheBuilder;
use crate::cache::CachePath;
use crate::cache::network::RangeReader;
use crate::cache::network::RemoteByteStream;
use crate::cache::network::RemoteError;
use crate::cache::network::RemoteResult;
use crate::cache::policy::ReadIntent;
#[cfg(any(
    all(test, feature = "shuttle"),
    feature = "__fuzz",
    feature = "simulation"
))]
use crate::cache::policy::Tier;
use crate::cache::storage::FileVersion;
use crate::cache::storage::ObjectCache;
use crate::cache::storage::PathTable;
use crate::cache::storage::VersionHint;
use crate::io::error as io_error;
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

/// See [`CacheBuilder`] for configuration methods.
pub type RemoteCacheBuilder = CacheBuilder<RemoteCache>;

impl RemoteCache {
    pub fn builder(storage: Arc<dyn RemoteStorage>) -> RemoteCacheBuilder {
        CacheBuilder::new("RemoteCacheBuilder", |resources| Self {
            inner: Arc::new(RemoteBackend {
                storage,
                cache: resources.cache,
            }),
        })
    }

    /// This call sends no HEAD request. With `None`, the caller promises that
    /// the path always names the same bytes, even after a restart.
    /// The `ObjectStore` adapter bypasses the cache for objects that lack an ETag.
    ///
    /// Paths up to 1024 bytes are cached when versioned, or 1023 bytes when
    /// `version` is `None` (one byte is reserved for the immutable key prefix),
    /// and versions up to 1024 bytes are cached. Longer paths or versions
    /// bypass the cache and read straight from [`RemoteStorage`].
    pub fn open(&self, path: impl Into<String>, version: Option<String>, size: u64) -> RemoteFile {
        let path = path.into();
        let immutable_key = version
            .is_none()
            .then(|| CachePath::encode_immutable(&path));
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

    /// Drains pending disk writes, closes disk allocation, and flushes the persistence log.
    ///
    /// In simulation mode this performs a clean shutdown, unlike `Drop` or
    /// `Simulation::crash_process`. In multiprocess shared mode, the owner shuts down the disk
    /// tier while clients disconnect cleanly without disturbing the owner's disk tier.
    pub async fn shutdown(&self) -> crate::Result<()> {
        self.inner.shutdown().await
    }

    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    #[doc(hidden)]
    pub fn check_at_rest(&self) -> Result<Vec<(Tier, crate::cache::ChunkId)>, String> {
        self.inner.check_at_rest()
    }

    #[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
    #[doc(hidden)]
    pub fn wait_until_at_rest(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Vec<(Tier, crate::cache::ChunkId)>, String> {
        self.inner.wait_until_at_rest(timeout)
    }

    /// Admits an object's bytes to the cache after the caller writes them to remote storage.
    ///
    /// Call this method only after remote storage confirms the write. Pass exactly the bytes
    /// that the write committed under `version`. T4 serves these bytes as the object's
    /// contents and does not check them against [`RemoteStorage`]. With `None`, the caller
    /// makes the same promise as for [`open`](Self::open): the path always names the same bytes.
    ///
    /// `pieces` yields the object's bytes in offset order. This call skips empty pieces. It
    /// returns the same [`RemoteFile`] as [`open`](Self::open), with the total length of the
    /// pieces as the size. It sends no request to [`RemoteStorage`].
    ///
    /// A read of an admitted block does not call [`RemoteStorage::get`] until the cache evicts
    /// the block or another version of `path` replaces this one.
    /// [`RemoteFile::try_read_memory`] returns bytes only while every block in its range is in
    /// memory. The placement policy or memory pressure can put a block on disk instead.
    ///
    /// Admission is best-effort. This call can admit only some blocks, or none, and it still
    /// returns the file. For a cacheable `(path, Some(version), size)` on the owner, it also
    /// replaces any other cached version of `path`. A later read fetches each missing block
    /// from [`RemoteStorage`]. Causes include:
    ///
    /// - The [`PlacementPolicy`](crate::policy::PlacementPolicy) bypasses or discards a block.
    /// - A read of the same block is already in flight.
    /// - `pieces` yields more than 16,384 non-empty pieces.
    /// - The path, version, or total byte length exceeds the limits that [`open`](Self::open)
    ///   caches (path > 1,024 bytes, or > 1,023 bytes when `version` is `None`; version > 1,024
    ///   bytes; size > `FileVersion::MAX_SIZE`).
    /// - This process is a client of a multiprocess shared cache. Only the owner admits blocks.
    pub async fn admit_committed(
        &self,
        path: impl Into<String>,
        version: Option<String>,
        pieces: impl IntoIterator<Item = Bytes>,
    ) -> RemoteFile {
        let mut file = self.open(path, version, 0);
        let Some(cache) = self.inner.local_cache() else {
            file.size = AdmittedPieces::sum_remaining(0, pieces.into_iter());
            return file;
        };
        let (total_bytes, admitted) = {
            let (key_path, tag) = file.key();
            AdmittedPieces::collect(key_path, tag, pieces)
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

/// A file with caller-supplied metadata.
#[derive(Clone)]
pub struct RemoteFile {
    direct_local_cache: Option<Arc<ObjectCache>>,
    cache: RemoteCache,
    path: String,
    version: Option<String>,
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

    #[expect(
        clippy::same_name_method,
        reason = "The public accessor also implements the internal reader contract."
    )]
    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    #[inline]
    fn key(&self) -> (&[u8], &str) {
        (
            self.immutable_key
                .as_deref()
                .unwrap_or(self.path.as_bytes()),
            self.version.as_deref().unwrap_or_default(),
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

    /// Read from local memory only. A miss or invalid range returns `None`.
    /// When `Some(bytes)` is returned, the bytes' address agrees with their file offset mod 4 KiB.
    pub fn try_read_memory(&self, range: Range<u64>) -> Option<Bytes> {
        let range = self.bounded(range).ok()?;
        let cache = self.local_cache()?;
        let (path, tag) = self.key();
        cache.try_read_memory(path, tag, self.size, range, Some(&self.version_hint))
    }

    /// Read a nonempty range, clamped to the file size. The bytes' address agrees with their file
    /// offset mod 4 KiB.
    pub async fn read(&self, range: Range<u64>, intent: Option<ReadIntent>) -> RemoteResult<Bytes> {
        let range = self.bounded(range)?;
        if let Some(cache) = self.local_cache() {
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
            .get(&self.path, self.version.as_deref(), range)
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
mod tests;

#[cfg(test)]
#[cfg(all(unix, not(feature = "shuttle")))]
#[path = "shutdown_tests.rs"]
mod shutdown_tests;
