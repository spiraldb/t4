use std::ops::Range;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use object_store::{Extensions, ObjectMeta};

use super::T4Caching;
use super::known_files::KnownFile;
use super::object_store_integration::ObjectRead;
use crate::cache::network::RangeReader;
use crate::cache::policy::ReadIntent;
use crate::io::sync::Arc;

/// A remote file opened through a [`T4Caching`]. When [`Self::meta`] carries an `e_tag`, reads
/// are pinned to the version opened via `If-Match`: a read of a file changed since fails rather
/// than mix two versions. Objects without an `e_tag` bypass the cache and forward unconditioned
/// range `GET`s to the inner store, which can observe concurrent overwrites.
#[derive(Clone, Debug)]
pub struct FileHandle {
    store: T4Caching,
    file: Arc<KnownFile>,
    /// Monotonic fast-path witness (`store.can_probe_local_cache_directly()` at open time): once a
    /// process owns the local `ObjectCache`, it stays the local owner for its entire lifetime,
    /// avoiding per-hit dyn vtable dispatch on memory hits.
    direct_local_owner: bool,
}

impl FileHandle {
    pub(super) fn new(store: T4Caching, file: Arc<KnownFile>) -> Self {
        let direct_local_owner = store.can_probe_local_cache_directly();
        Self {
            store,
            file,
            direct_local_owner,
        }
    }

    pub fn meta(&self) -> &ObjectMeta {
        self.file.meta()
    }

    #[inline]
    fn is_local_owner(&self) -> bool {
        self.direct_local_owner || self.store.can_probe_local_cache_directly()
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
        if !self.is_local_owner() {
            return None;
        }
        let meta = self.file.meta();
        let e_tag = meta.e_tag.as_deref()?;
        let size = meta.size;
        if range.start >= range.end || range.start >= size {
            return None;
        }
        let range = range.start..range.end.min(size);
        let path = meta.location.as_ref().as_bytes();
        self.store.try_read_memory_cached(path, e_tag, size, range)
    }

    /// `range` of the file, clamped to its end. The bytes' address agrees with their file offset
    /// mod 4 KiB.
    pub async fn read(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Bytes> {
        let range = T4Caching::bounded_bytes_of(range, self.file.meta().size)?;
        if self.is_local_owner()
            && let Some(bytes) = self.try_read_resident_block(range.clone(), intent)
        {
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
        Box::pin(async move {
            if !self.can_read_cache_on_miss() {
                return self.read_from_inner(range, intent).await;
            }
            self.read_slow(range, intent).await
        })
    }

    #[cold]
    fn can_read_cache_on_miss(&self) -> bool {
        self.file.is_live_verified() || self.store.can_read_cache(self.file.meta())
    }

    #[inline]
    fn try_read_resident_block(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        let meta = self.file.meta();
        let e_tag = meta.e_tag.as_deref()?;
        let path = meta.location.as_ref().as_bytes();
        self.store
            .try_read_resident_block(path, e_tag, meta.size, range, intent)
    }

    async fn read_slow(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Bytes> {
        let mut extensions = Extensions::new();
        if let Some(intent) = intent {
            extensions.insert(intent);
        }
        let reader = ObjectRead {
            cache: &self.store,
            file: &self.file,
            extensions: &extensions,
        };
        match reader.read_through_checked(range.clone(), intent).await? {
            Some(bytes) => Ok(bytes),
            None => self.read_from_inner(range, intent).await,
        }
    }

    async fn read_from_inner(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Bytes> {
        let mut extensions = Extensions::new();
        if let Some(intent) = intent {
            extensions.insert(intent);
        }
        let reader = ObjectRead {
            cache: &self.store,
            file: &self.file,
            extensions: &extensions,
        };
        let body = reader.get(range.clone()).await?;
        reader.collect_range(body, range).await
    }
}
