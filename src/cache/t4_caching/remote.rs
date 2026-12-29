use std::fmt;
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::{Cache, CacheBuilder};
use crate::cache::CachePath;
use crate::cache::network::{RangeReader, RemoteByteStream, RemoteError, RemoteResult};
use crate::cache::policy::ReadIntent;
use crate::cache::storage::{FileVersion, ObjectCache, PathTable, VersionHint};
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
        self.file(
            RemoteIdentity::new(path.into(), version, size),
            VersionHint::new(),
        )
    }

    fn file(&self, identity: RemoteIdentity, version_hint: VersionHint) -> RemoteFile {
        RemoteFile {
            direct_local_cache: self.inner.direct_local_cache(),
            cache: self.clone(),
            identity: Arc::new(identity),
            version_hint,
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
    pub fn check_at_rest(
        &self,
    ) -> Result<Vec<(crate::cache::policy::Tier, crate::cache::ChunkId)>, String> {
        self.inner.check_at_rest()
    }

    #[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
    #[doc(hidden)]
    pub fn wait_until_at_rest(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Vec<(crate::cache::policy::Tier, crate::cache::ChunkId)>, String> {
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
        let mut identity = RemoteIdentity::new(path.into(), version, 0);
        let (key_path, tag) = identity.key();
        let (size, admitted) = AdmittedPieces::collect(key_path, tag, pieces);
        let hint = if let Some(admitted) = admitted
            && let Some(cache) = self.inner.local_cache()
        {
            match admitted {
                AdmittedPieces::MetadataOnly => cache.admit_written_metadata(key_path, tag, size),
                AdmittedPieces::Payload(payload) => {
                    cache
                        .admit_written(key_path, tag, size, payload.as_slice())
                        .await
                }
            }
        } else {
            None
        };
        identity.size = size;
        self.file(identity, hint.unwrap_or_else(VersionHint::new))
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
    identity: Arc<RemoteIdentity>,
    version_hint: VersionHint,
}

struct RemoteIdentity {
    path: String,
    version: Option<String>,
    size: u64,
    immutable_key: Option<Vec<u8>>,
}

impl RemoteIdentity {
    fn new(path: String, version: Option<String>, size: u64) -> Self {
        let immutable_key = version
            .is_none()
            .then(|| CachePath::encode_immutable(&path));
        Self {
            path,
            version,
            size,
            immutable_key,
        }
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
}

impl fmt::Debug for RemoteFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteFile")
            .field("path", &self.identity.path)
            .field("version", &self.identity.version)
            .field("size", &self.identity.size)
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

    pub fn path(&self) -> &str {
        &self.identity.path
    }

    pub fn version(&self) -> Option<&str> {
        self.identity.version.as_deref()
    }

    pub fn size(&self) -> u64 {
        self.identity.size
    }

    #[inline]
    fn bounded(&self, range: Range<u64>) -> crate::Result<Range<u64>> {
        let end = range.end.min(self.identity.size);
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
        let (path, tag) = self.identity.key();
        cache.try_read_memory(
            path,
            tag,
            self.identity.size,
            range,
            Some(&self.version_hint),
        )
    }

    /// Read a nonempty range, clamped to the file size. The bytes' address agrees with their file
    /// offset mod 4 KiB.
    pub async fn read(&self, range: Range<u64>, intent: Option<ReadIntent>) -> RemoteResult<Bytes> {
        let range = self.bounded(range)?;
        if let Some(cache) = self.local_cache() {
            let (path, tag) = self.identity.key();
            if let Some(bytes) = cache.try_read_resident_block(
                path,
                tag,
                self.identity.size,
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
        let (path, tag) = self.identity.key();
        match self
            .cache
            .inner
            .read_through_slow(self, path, tag, self.identity.size, range.clone(), intent)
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
        &self.identity.path
    }

    async fn get(&self, range: Range<u64>) -> RemoteResult<RemoteByteStream> {
        self.cache
            .inner
            .storage
            .get(&self.identity.path, self.identity.version.as_deref(), range)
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
#[test]
fn clones_share_immutable_and_versioned_identities() {
    let cache = RemoteCache::builder(tests::TestStorage::bytes(Bytes::new()))
        .with_memory_capacity(crate::cache::BLOCK_SIZE_U64)
        .build()
        .unwrap();
    for version in [None, Some(String::from("v1"))] {
        let file = cache.open("path", version, 64);
        let copy = file.clone();
        assert!(Arc::ptr_eq(&copy.identity, &file.identity));
        assert_eq!(copy.identity.key(), file.identity.key());
    }
}

#[cfg(test)]
#[path = "remote_tests/mod.rs"]
mod tests;

#[cfg(all(test, unix, not(feature = "shuttle")))]
#[path = "shutdown_tests.rs"]
mod shutdown_tests;
