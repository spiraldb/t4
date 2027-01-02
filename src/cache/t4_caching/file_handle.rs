use std::fmt;
use std::ops::Range;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use object_store::Extensions;
use object_store::ObjectMeta;
use object_store::path::Path;

use super::T4Caching;
use super::known_files::KnownFile;
use super::object_store_integration::ObjectBackend;
use super::object_store_integration::ObjectRead;
use crate::cache::policy::ReadIntent;
use crate::cache::storage::ObjectCache;
use crate::io::sync::Arc;

/// Represents a remote file opened through a [`T4Caching`]. A strong ETag pins reads via
/// `If-Match`.
/// Without a strong ETag, reads bypass the cache and send unconditional range `GET`s.
/// These reads can observe concurrent overwrites.
#[derive(Clone)]
pub struct FileHandle {
    /// Inline handle for in-process caches (`None` in shared mode), declared before `store` so any
    /// direct reference drops first and avoids chasing `Arc<ObjectBackend>` and `Arc<CacheStore>`
    /// across cache lines on memory hits.
    direct_local_cache: Option<Arc<ObjectCache>>,
    store: Arc<ObjectBackend>,
    file: Arc<KnownFile>,
}

impl fmt::Debug for FileHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileHandle")
            .field("store", &self.store)
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

impl T4Caching {
    /// Opens the file at `location`.
    ///
    /// Reuses cached metadata from an earlier `HEAD`, listing, or read through this [`T4Caching`]
    /// and sends no new `HEAD`.
    /// Concurrent cold `open` calls and empty-[`Extensions`] probes for the same path share one
    /// in-flight `HEAD` within the same observation and invalidation generation.
    /// Waiters receive the probe's metadata unless the cache holds a newer verified entry when
    /// they poll.
    /// If that probe fails, each waiting caller issues its own `HEAD` request so store errors do
    /// not serialize.
    /// An intervening write or invalidation advances the generation so later metadata requests use
    /// a new probe.
    pub async fn open(&self, location: &Path) -> object_store::Result<FileHandle> {
        let (file, _) = self.known_file(location, &Extensions::default()).await?;
        Ok(FileHandle::new(self.handle_backend(), file))
    }

    /// Opens `listed` without a `HEAD`. The handle reuses verified metadata only
    /// if the ETag and size match. A different hint leaves the verified entry
    /// intact until a conditional read confirms the change.
    ///
    /// Without a strong ETag, reads bypass the cache and send range `GET`s with no condition,
    /// because the object can change between them.
    ///
    /// A write or delete through this [`T4Caching`] clears cached metadata for the path and fences
    /// earlier probes and listings.
    /// It also retires cached blocks for the path or replaces them via write-through.
    /// A later `open_listed` call with stale metadata still returns a handle synchronously.
    /// If the cache already holds newer verified metadata, the handle keeps the listed metadata as
    /// a detached hint.
    ///
    /// If `listed` carries a stale strong ETag, a cold [`FileHandle::read`] misses in the block
    /// cache.
    /// That read fails with [`object_store::Error::Precondition`] for an overwritten object, or
    /// [`object_store::Error::NotFound`] for a deleted object.
    /// Without a strong ETag, the read forwards unconditionally and can succeed.
    ///
    /// A `get_opts` with `If-Match` that the cache serves returns the object's [`Attributes`](object_store::Attributes)
    /// if an earlier `GET` or `HEAD` returned them, and empty attributes otherwise. It asks
    /// the store for attributes only if a list through the cache named the file.
    pub fn open_listed(&self, listed: ObjectMeta) -> FileHandle {
        let file = self.remember_listed(listed);
        FileHandle::new(self.handle_backend(), file)
    }
}

impl FileHandle {
    fn new(store: Arc<ObjectBackend>, file: Arc<KnownFile>) -> Self {
        let direct_local_cache = store.direct_local_cache();
        Self {
            direct_local_cache,
            store,
            file,
        }
    }

    #[inline]
    fn local_cache(&self) -> Option<&ObjectCache> {
        match &self.direct_local_cache {
            Some(cache) => Some(cache),
            None => self.store.local_cache(),
        }
    }

    /// Returns the [`ObjectMeta`] captured at handle creation.
    pub fn meta(&self) -> &ObjectMeta {
        self.file.meta()
    }

    /// Reads `range` from local memory. Like [`Self::read`], this method clamps the range to the file size.
    /// The method requires a strong ETag and a valid, nonempty range.
    /// It returns `None` if this process does not own all the requested blocks in memory.
    /// It never starts disk or network I/O.
    ///
    /// The address of the first byte matches its file offset modulo 4 KiB.
    pub fn try_read_memory(&self, range: Range<u64>) -> Option<Bytes> {
        let cache = self.local_cache()?;
        let meta = self.file.meta();
        let (e_tag, hint) = self.file.cache_identity()?;
        let size = meta.size;
        if range.start >= range.end || range.start >= size {
            return None;
        }
        let range = range.start..range.end.min(size);
        let path = meta.location.as_ref().as_bytes();
        cache.try_read_memory(path, e_tag, size, range, Some(hint))
    }

    /// Reads `range` of the file and clamps `range.end` to the file size.
    ///
    /// Returns [`object_store::Error::Generic`] if `range` is empty or starts at or past the file
    /// size. In multiprocess shared mode, `read` attempts to deliver any pending path retirement
    /// attached to this handle to the owner before it returns a range error. If the owner is
    /// unavailable, the client retains the retirement for retry. The first byte's address matches
    /// its file offset modulo 4 KiB.
    pub async fn read(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Bytes> {
        if let Ok(clamped) = ObjectRead::bounded_bytes_of(range.clone(), self.file.meta().size)
            && let Some(bytes) = self.try_read_resident_block(clamped, intent)
        {
            return Ok(bytes);
        }
        self.read_miss(range, intent).await
    }

    /// Reads the ranges in caller order and clamps each end to the file size.
    /// An empty list returns an empty vector.
    /// If any range is empty or starts at or past the file size, the method returns [`object_store::Error::Generic`].
    /// In shared mode, the client attempts to deliver pending retirements before a miss, an empty result, or a range error.
    /// Each first byte has an address that matches its file offset modulo 4 KiB.
    pub async fn read_ranges(
        &self,
        ranges: &[Range<u64>],
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Vec<Bytes>> {
        // A shared client can take ownership and still need a retirement check.
        if ranges.is_empty() && self.direct_local_cache.is_some() {
            return Ok(Vec::new());
        }
        let meta = self.file.meta();
        if !ranges.is_empty()
            && ranges
                .iter()
                .all(|range| !range.is_empty() && range.start < meta.size)
            && let Some(cache) = self.local_cache()
            && let Some((tag, hint)) = self.file.cache_identity()
            && let Some(bytes) = cache.try_read_resident_ranges(
                meta.location.as_ref().as_bytes(),
                tag,
                meta.size,
                ranges,
                intent,
                Some(hint),
            )
        {
            return Ok(bytes);
        }
        self.read_ranges_miss(ranges, intent).await
    }

    #[cold]
    fn read_ranges_miss<'a>(
        &'a self,
        ranges: &'a [Range<u64>],
        intent: Option<ReadIntent>,
    ) -> BoxFuture<'a, object_store::Result<Vec<Bytes>>> {
        Box::pin(async move {
            self.store.sync_retirement(&self.file).await;
            if ranges.is_empty() {
                return Ok(Vec::new());
            }
            for range in ranges {
                ObjectRead::bounded_bytes_of(range.clone(), self.file.meta().size)?;
            }
            let extensions = Extensions::new();
            ObjectRead::new(&self.store, &self.file, &extensions, intent)
                .read_ranges(ranges, self.can_read_cache_on_miss())
                .await
        })
    }

    #[cold]
    fn read_miss(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> BoxFuture<'_, object_store::Result<Bytes>> {
        Box::pin(self.read_slow(range, intent))
    }

    #[cold]
    fn can_read_cache_on_miss(&self) -> bool {
        // A detached hint can stage a provisional read without displacing the verified version.
        // A superseded handle still fetches only the requested range from the store.
        self.file.is_detached_hint()
            || self.file.is_live_verified()
            || self.store.can_read_cache(self.file.meta())
    }

    #[inline]
    fn try_read_resident_block(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        let cache = self.local_cache()?;
        let meta = self.file.meta();
        let (e_tag, hint) = self.file.cache_identity()?;
        let path = meta.location.as_ref().as_bytes();
        cache.try_read_resident_block(path, e_tag, meta.size, range, intent, Some(hint))
    }

    async fn read_slow(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Bytes> {
        // A synchronous open_listed can reuse a snapshot with an outstanding retirement.
        self.store.sync_retirement(&self.file).await;
        let range = ObjectRead::bounded_bytes_of(range, self.file.meta().size)?;
        let extensions = Extensions::new();
        let reader = ObjectRead::new(&self.store, &self.file, &extensions, intent);
        if self.can_read_cache_on_miss()
            && let Some(bytes) = reader.read_through_checked(range.clone()).await?
        {
            return Ok(bytes);
        }
        reader.fetch_direct(range).await
    }
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use object_store::memory::InMemory;

    use super::*;
    use crate::cache::BLOCK_SIZE_U64;
    use crate::cache::t4_caching::CacheBuilder;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn disk_hit_futures_stay_small() {
        TestSchedule::once(|| {
            let store = T4Caching::builder(Arc::new(InMemory::new()))
                .with_memory_capacity(BLOCK_SIZE_U64)
                .build()
                .unwrap();
            let handle = store.open_listed(ObjectMeta {
                location: Path::from("file"),
                size: 4,
                e_tag: Some("v1".into()),
                last_modified: std::time::UNIX_EPOCH.into(),
                version: None,
            });
            let cache = CacheBuilder::new(|resources| resources.cache)
                .with_memory_capacity(BLOCK_SIZE_U64)
                .build()
                .unwrap();
            let extensions = Extensions::new();
            let reader = ObjectRead::new(&handle.store, &handle.file, &extensions, None);
            let ranges = [0..1, 2..3];
            let single = handle.read_miss(0..1, None);
            let batch = cache.read_ranges_miss(&reader, b"file", Some("v1"), 4, &ranges, None);
            let handle_batch = handle.read_ranges_miss(&ranges, None);
            // The handle must contain the batch future inline.
            assert!(size_of_val(&*handle_batch) >= size_of_val(&*batch));
            // Leave room for the inline cache round, but exclude the network race.
            for (name, size) in [
                ("FileHandle::read_miss", size_of_val(&*single)),
                ("FileHandle::read_ranges_miss", size_of_val(&*handle_batch)),
                ("Cache::read_ranges_miss", size_of_val(&*batch)),
            ] {
                assert!(size <= 6144, "{name} occupies {size} bytes");
            }
        });
    }
}
