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
}

impl FileHandle {
    pub(super) fn new(store: T4Caching, meta: Arc<ObjectMeta>) -> Self {
        Self { store, meta }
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
        let mut extensions = Extensions::new();
        if let Some(intent) = intent {
            extensions.insert(intent);
        }
        let read = self.read_cached(range.clone(), &extensions).await?;
        match read {
            Some(bytes) => Ok(bytes),
            None => self.read_from_inner(range).await,
        }
    }

    pub(super) async fn read_cached(
        &self,
        range: Range<u64>,
        extensions: &Extensions,
    ) -> object_store::Result<Option<Bytes>> {
        let Some(e_tag) = self.meta.e_tag.as_deref() else {
            return Ok(None);
        };
        let (location, size) = (&self.meta.location, self.meta.size);
        let reader = ObjectRead {
            cache: &self.store,
            meta: &self.meta,
            extensions,
        };
        match self
            .store
            .read_through(
                &reader,
                location.as_ref().as_bytes(),
                e_tag,
                size,
                range,
                extensions.get::<ReadIntent>().copied(),
            )
            .await
            .map_err(ObjectRead::error)
        {
            Err(object_store::Error::Precondition { .. }) => Ok(None),
            result => result,
        }
    }

    async fn read_from_inner(&self, range: Range<u64>) -> object_store::Result<Bytes> {
        let reader = ObjectRead {
            cache: &self.store,
            meta: &self.meta,
            extensions: &Extensions::new(),
        };
        let body = reader.get(range.clone()).await.map_err(ObjectRead::error)?;
        ReadOutput::collect_range(body, range)
            .await
            .map_err(ObjectRead::error)
    }
}
