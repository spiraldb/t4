use std::ops::Range;

use bytes::Bytes;
use object_store::{Extensions, GetRange, ObjectMeta};

use super::T4Caching;
use super::object_store_integration::ObjectRead;
use crate::cache::network::RangeReader;
use crate::cache::policy::ReadIntent;
use crate::cache::read_output::ReadOutput;
use crate::io::sync::Arc;

/// A remote file opened through a [`T4Caching`]. Its reads are of the version opened: a read of a
/// file changed since fails rather than mix two versions.
#[derive(Clone, Debug)]
pub struct FileHandle {
    store: T4Caching,
    meta: Arc<ObjectMeta>,
    bypass_cache: bool,
}

impl FileHandle {
    pub(super) fn new(store: T4Caching, meta: Arc<ObjectMeta>, bypass_cache: bool) -> Self {
        Self {
            store,
            meta,
            bypass_cache,
        }
    }

    pub fn meta(&self) -> &ObjectMeta {
        &self.meta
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
        if self.bypass_cache {
            return None;
        }
        let e_tag = self.meta.e_tag.as_deref()?;
        let range = T4Caching::bytes_of(&GetRange::Bounded(range), self.meta.size).ok()?;
        let path = self.meta.location.as_ref().as_bytes();
        self.store
            .try_read_memory_cached(path, e_tag, self.meta.size, range)
    }

    /// `range` of the file, clamped to its end. The bytes' address agrees with their file offset
    /// mod 4 KiB.
    pub async fn read(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Bytes> {
        let range = T4Caching::bytes_of(&GetRange::Bounded(range), self.meta.size)?;
        if self.bypass_cache {
            return self.read_from_inner(range, intent).await;
        }
        if let Some(bytes) = self.try_read_resident_block(range.clone(), intent) {
            return Ok(bytes);
        }
        self.read_slow(range, intent).await
    }

    fn try_read_resident_block(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        let e_tag = self.meta.e_tag.as_deref()?;
        let path = self.meta.location.as_ref().as_bytes();
        self.store
            .try_read_resident_block(path, e_tag, self.meta.size, range, intent)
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
        match self
            .read_cached_slow(range.clone(), &extensions, intent)
            .await?
        {
            Some(bytes) => Ok(bytes),
            None => self.read_from_inner(range, intent).await,
        }
    }

    pub(super) async fn read_cached(
        &self,
        range: Range<u64>,
        extensions: &Extensions,
    ) -> object_store::Result<Option<Bytes>> {
        let intent = extensions.get::<ReadIntent>().copied();
        if let Some(bytes) = self.try_read_resident_block(range.clone(), intent) {
            return Ok(Some(bytes));
        }
        self.read_cached_slow(range, extensions, intent).await
    }

    async fn read_cached_slow(
        &self,
        range: Range<u64>,
        extensions: &Extensions,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Option<Bytes>> {
        let Some(e_tag) = self.meta.e_tag.as_deref() else {
            return Ok(None);
        };
        if self.store.has_other_verified(&self.meta.location, e_tag) {
            return Ok(None);
        }
        let reader = ObjectRead {
            cache: &self.store,
            meta: &self.meta,
            extensions,
        };
        match self
            .store
            .read_through_slow(
                &reader,
                self.meta.location.as_ref().as_bytes(),
                e_tag,
                self.meta.size,
                range,
                intent,
            )
            .await
        {
            Err(object_store::Error::Precondition { .. }) => {
                self.store.forget_if_e_tag(&self.meta.location, e_tag);
                Ok(None)
            }
            Err(err @ object_store::Error::NotFound { .. }) => {
                self.store.forget_if_e_tag(&self.meta.location, e_tag);
                Err(err)
            }
            result => result,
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
            meta: &self.meta,
            extensions: &extensions,
        };
        let body = reader
            .get(range.clone())
            .await
            .inspect_err(|error| reader.failed(error))?;
        ReadOutput::collect_range::<ObjectRead<'_>>(body, range).await
    }
}
