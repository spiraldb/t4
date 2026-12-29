use std::fmt;
use std::ops::Range;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use object_store::path::Path;
use object_store::{Extensions, ObjectMeta};

use super::T4Caching;
use super::known_files::KnownFile;
use super::object_store_integration::{ObjectBackend, ObjectRead};
use crate::cache::policy::ReadIntent;
use crate::cache::storage::ObjectCache;
use crate::io::sync::Arc;

/// A remote file opened through a [`T4Caching`]. When [`Self::meta`] carries an `e_tag`, reads
/// are pinned to the version opened via `If-Match`: a read of a file changed since fails rather
/// than mix two versions. Objects without an `e_tag` bypass the cache and forward unconditioned
/// range `GET`s to the inner store, which can observe concurrent overwrites.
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
    /// Opens the file at `location`, with a HEAD only if no list or read through the cache saw it.
    pub async fn open(&self, location: &Path) -> object_store::Result<FileHandle> {
        let (file, _) = self.known_file(location).await?;
        Ok(FileHandle::new(self.handle_backend(), file))
    }

    /// Opens `listed` without a `HEAD`. The handle reuses verified metadata only
    /// if the ETag and size match. A different hint leaves the verified entry
    /// intact until a conditional read confirms the change.
    ///
    /// Without an `e_tag`, reads bypass the cache and send range `GET`s with no condition,
    /// because the object can change between them.
    ///
    /// A write through this [`T4Caching`] makes it stop trusting older `listed` metadata for
    /// that path. That memory lasts only as long as this instance: a restart or another
    /// instance does not have it.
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

    pub fn meta(&self) -> &ObjectMeta {
        self.file.meta()
    }

    /// Synchronously reads `range` of the file (clamped to its end, as [`Self::read`] does) if
    /// every block it touches is already resident in local memory.
    ///
    /// Returns `None` without starting disk or network I/O on any cache miss, disk-only block,
    /// invalid or empty range (matching [`Self::read`]'s range validation), missing `e_tag`, or
    /// when local memory is not directly owned by this process (for example, a shared-mode
    /// client).
    ///
    /// When `Some(bytes)` is returned, the bytes' address agrees with their file offset mod 4 KiB.
    pub fn try_read_memory(&self, range: Range<u64>) -> Option<Bytes> {
        let cache = self.local_cache()?;
        let meta = self.file.meta();
        let e_tag = meta.e_tag.as_deref()?;
        let size = meta.size;
        if range.start >= range.end || range.start >= size {
            return None;
        }
        let range = range.start..range.end.min(size);
        let path = meta.location.as_ref().as_bytes();
        cache.try_read_memory(path, e_tag, size, range, Some(self.file.version_hint()))
    }

    /// `range` of the file, clamped to its end. The bytes' address agrees with their file offset
    /// mod 4 KiB.
    pub async fn read(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Bytes> {
        let range = ObjectRead::bounded_bytes_of(range, self.file.meta().size)?;
        if let Some(bytes) = self.try_read_resident_block(range.clone(), intent) {
            return Ok(bytes);
        }
        self.read_miss(range, intent).await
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
        let e_tag = meta.e_tag.as_deref()?;
        let path = meta.location.as_ref().as_bytes();
        cache.try_read_resident_block(
            path,
            e_tag,
            meta.size,
            range,
            intent,
            Some(self.file.version_hint()),
        )
    }

    async fn read_slow(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Bytes> {
        // A synchronous open_listed can reuse a snapshot with an outstanding retirement.
        self.store.sync_retirement(&self.file).await;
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
