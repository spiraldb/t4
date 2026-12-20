use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::{PoisonError, Weak};

use async_trait::async_trait;
use bbtree::BBTreeMap;
use bytes::Bytes;
use futures_util::future::ready;
use futures_util::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, Extensions, GetOptions, GetRange, GetResult, GetResultPayload,
    ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, RenameOptions, UploadPart,
};

use super::write_staging::{MultipartStaging, WriteStagingBudget};
use super::{Cache, CacheBuilder, FileHandle};
use crate::cache::InsertOrAbort;
use crate::cache::cache_stores::CacheStore;
use crate::cache::network::RangeReader;
use crate::cache::policy::ReadIntent;
use crate::cache::storage::PathTable;
use crate::io::sync::{Arc, Mutex, MutexGuard};

#[derive(Clone, Debug)]
struct ObjectBackend {
    inner: Arc<dyn ObjectStore>,
    known: Arc<KnownFiles>,
    staging: WriteStagingBudget,
}

/// A cache of an [`ObjectStore`]'s reads, in memory and optionally on disk, and an [`ObjectStore`]
/// itself. A clone shares the cache.
#[derive(Clone)]
pub struct T4Caching {
    inner: Cache<ObjectBackend>,
}

/// See [`CacheBuilder`] for configuration methods.
///
/// ```no_run
/// # fn example(s3: std::sync::Arc<dyn object_store::ObjectStore>) -> t4::Result<()> {
/// let store = t4::T4Caching::builder(s3)
///     .with_memory_capacity(64 << 30)
///     .with_disk_file("/mnt/nvme0/t4.cache", 3 << 40)
///     .with_disk_file("/mnt/nvme1/t4.cache", 3 << 40)
///     .with_log_file("/mnt/nvme0/t4.log")
///     .build()?;
/// # Ok(())
/// # }
/// ```
pub type T4CachingBuilder = CacheBuilder<T4Caching>;

impl CacheBuilder<T4Caching> {
    /// Default aggregate staging budget enabled by [`Self::with_write_through`]: 64 MiB.
    pub const DEFAULT_WRITE_THROUGH_LIMIT: u64 = 64 << 20;

    /// Enables best-effort write-through caching with the 64 MiB default staging budget
    /// ([`Self::DEFAULT_WRITE_THROUGH_LIMIT`]).
    ///
    /// Committed `put`, `put_opts`, `put_multipart`, and `put_multipart_opts` payloads with an
    /// `e_tag` are admitted while staged bytes fit. Live staged writes across all clones also
    /// share a 16,384-piece limit. Exhausted staging, missing `e_tag`, uncacheable paths, or
    /// local cache errors never fail a committed remote write.
    ///
    /// [`PutResult`] carries no `last_modified`, so writes invalidate cached metadata instead of
    /// fabricating [`ObjectMeta`]. The first read after an admitted write issues one `HEAD` and
    /// zero body `GET`s while blocks remain resident. Concurrent writes to the same path can
    /// displace the mapping and require a `GET`. Subsequent reads issue zero `HEAD`s and zero
    /// `GET`s while metadata and blocks remain cached.
    pub fn with_write_through(self) -> Self {
        self.with_write_through_limit(Self::DEFAULT_WRITE_THROUGH_LIMIT)
    }

    /// Sets the shared in-flight write-staging cap in bytes across this [`T4Caching`] instance
    /// and its clones. Passing `0` disables write-through (the default).
    ///
    /// Admission, piece limits, metadata invalidation, and best-effort semantics match
    /// [`Self::with_write_through`].
    pub fn with_write_through_limit(mut self, max_staged_bytes: u64) -> Self {
        self.write_through_limit = Some(max_staged_bytes);
        self
    }
}

impl fmt::Debug for T4Caching {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("T4Caching")
            .field("inner", &self.inner.backend.inner)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for T4Caching {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "t4 cache over {}", self.inner.backend.inner)
    }
}

impl T4Caching {
    pub fn builder(inner: Arc<dyn ObjectStore>) -> T4CachingBuilder {
        CacheBuilder::new("T4CachingBuilder", |resources| Self {
            inner: Cache::new(
                ObjectBackend {
                    inner,
                    known: Arc::new(KnownFiles::new()),
                    staging: WriteStagingBudget::new(resources.write_through_limit),
                },
                resources.cache_store,
                resources.network,
            ),
        })
        .with_write_through_limit(0)
    }

    /// Opens the file at `location`, with a HEAD only if no list or read through the cache saw it.
    pub async fn open(&self, location: &Path) -> object_store::Result<FileHandle> {
        let meta = self.meta_of(location).await?;
        Ok(FileHandle::new(self.clone(), meta))
    }

    /// Opens the file `listed` names with no HEAD; a path the cache knows keeps what it heard
    /// first. Without an ETag, reads bypass the cache because the object can change.
    pub fn open_listed(&self, listed: ObjectMeta) -> FileHandle {
        let listed = Arc::new(listed);
        let meta = self
            .inner
            .backend
            .known
            .remember(&listed.location, Arc::clone(&listed), None);
        FileHandle::new(self.clone(), meta)
    }

    /// The size of the version of `location` the cache holds, asking the inner store nothing: a
    /// file changed since the cache read it answers the old version's size.
    pub async fn known_size(&self, location: &Path) -> Option<u64> {
        let path = location.as_ref().as_bytes();
        self.inner.cache_store.known_size(path).await
    }

    /// Drains pending disk writes, closes disk allocation, and flushes the persistence log.
    ///
    /// In simulation mode this performs a clean shutdown, unlike `Drop` or
    /// `Simulation::crash_process`. In multiprocess shared mode, only the owner can shut down
    /// the disk tier; clients return [`crate::Error::InvalidArgument`].
    pub async fn shutdown(&self) -> crate::Result<()> {
        self.inner.shutdown().await
    }

    pub(super) fn try_read_memory_cached(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
    ) -> Option<Bytes> {
        self.inner
            .cache_store
            .try_read_memory(path, e_tag, size, range)
    }

    pub(super) fn try_read_resident_block(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        self.inner
            .try_read_resident_block(path, e_tag, size, range, intent)
    }

    pub(super) fn read_through_slow<'a, R: RangeReader>(
        &'a self,
        reader: &'a R,
        path: &'a [u8],
        e_tag: &'a str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> impl Future<Output = Result<Option<Bytes>, R::Error>> + Send + 'a {
        self.inner
            .read_through_slow(reader, path, e_tag, size, range, intent)
    }

    /// For the fuzz target, not part of the API.
    #[cfg(feature = "__fuzz")]
    #[doc(hidden)]
    pub fn check_at_rest(
        &self,
    ) -> Result<Vec<(crate::cache::policy::Tier, crate::cache::ChunkId)>, String> {
        self.inner.check_at_rest()
    }

    /// For the fuzz target, not part of the API.
    #[cfg(feature = "__fuzz")]
    #[doc(hidden)]
    pub async fn check_what_a_kill_keeps(
        &self,
        expected: &crate::cache::storage::VersionBytes<'_>,
    ) -> Result<(), String> {
        self.inner.check_what_a_kill_keeps(expected).await
    }

    #[cfg(feature = "__fuzz")]
    #[doc(hidden)]
    pub fn abandon_persistence(&self) {
        self.inner.abandon_persistence();
    }

    #[cfg(all(
        unix,
        any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated))
    ))]
    pub(in crate::cache) fn cache_store(&self) -> Arc<dyn crate::cache::cache_stores::CacheStore> {
        self.inner.cache_store()
    }

    #[cfg(all(unix, test, feature = "shuttle"))]
    pub(super) fn gets_waiting(&self) -> usize {
        self.inner.network.gets_waiting()
    }

    #[cfg(all(unix, test))]
    pub(super) fn staged_bytes(&self) -> u64 {
        self.inner.backend.staging.used_bytes()
    }

    #[cfg(all(unix, test))]
    pub(super) fn staged_pieces(&self) -> usize {
        self.inner.backend.staging.used_pieces()
    }

    #[cfg(all(unix, test))]
    pub(super) fn with_cache_store(&self, cache_store: Arc<dyn CacheStore>) -> Self {
        Self {
            inner: Cache::new(
                self.inner.backend.clone(),
                cache_store,
                self.inner.network.clone(),
            ),
        }
    }

    pub(super) fn bytes_of(range: &GetRange, file_size: u64) -> object_store::Result<Range<u64>> {
        range
            .as_range(file_size)
            .map_err(|source| object_store::Error::Generic {
                store: "t4",
                source: Box::new(source),
            })
    }

    async fn meta_of(&self, location: &Path) -> object_store::Result<Arc<ObjectMeta>> {
        if let Some(meta) = self.inner.backend.known.get(location) {
            return Ok(meta);
        }
        let since = self.inner.backend.known.write_epoch();
        let meta = Arc::new(self.inner.backend.inner.head(location).await?);
        Ok(self
            .inner
            .backend
            .known
            .remember(location, meta, Some(since)))
    }

    /// `If-Match` on a non-HEAD read is missing on purpose: `get_opts` checks it.
    fn serves(options: &GetOptions) -> bool {
        options.if_none_match.is_none()
            && options.if_modified_since.is_none()
            && options.if_unmodified_since.is_none()
            && options.version.is_none()
            && !(options.head && (options.if_match.is_some() || options.range.is_some()))
    }

    fn answer(meta: &ObjectMeta, range: Range<u64>, bytes: Bytes) -> GetResult {
        GetResult {
            payload: GetResultPayload::Stream(stream::once(ready(Ok(bytes))).boxed()),
            meta: meta.clone(),
            range,
            attributes: Attributes::default(),
            // The cache answers, not a response from the store: nothing to pass on.
            extensions: Extensions::new(),
        }
    }
}

#[async_trait]
impl ObjectStore for T4Caching {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let staged = self
            .inner
            .backend
            .staging
            .stage_payload(location.as_ref().as_bytes(), &payload);
        let forget = ForgetOnDrop::new(&self.inner.backend.known, [location]);
        let result = self
            .inner
            .backend
            .inner
            .put_opts(location, payload, opts)
            .await;
        // Invalidate KnownFiles before checking `result?` or awaiting `admit_written`:
        // cancellation during `admit_written` must never leave stale metadata behind, and
        // failed conditional writes still drop any cached metadata conservatively.
        drop(forget);
        let result = result?;
        if let (Some(e_tag), Some(staged)) = (result.e_tag.as_deref(), staged) {
            self.inner
                .cache_store
                .admit_written(
                    location.as_ref().as_bytes(),
                    e_tag,
                    staged.total_bytes(),
                    staged.pieces(),
                )
                .await;
            drop(staged);
        }
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let upload = self
            .inner
            .backend
            .inner
            .put_multipart_opts(location, opts)
            .await?;
        let staging = if PathTable::cacheable(location.as_ref().as_bytes(), Some(""), 0).is_ok() {
            self.inner.backend.staging.start_multipart()
        } else {
            None
        };
        let cache_store = staging
            .is_some()
            .then(|| Arc::downgrade(&self.inner.cache_store));
        Ok(Box::new(ForgettingUpload {
            upload,
            known: Arc::clone(&self.inner.backend.known),
            cache_store,
            location: location.clone(),
            staging,
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if !Self::serves(&options) {
            return self.inner.backend.inner.get_opts(location, options).await;
        }
        let file = self.open(location).await?;
        let meta = file.meta();
        if options.head {
            return Ok(Self::answer(meta, 0..0, Bytes::new()));
        }
        let (Some(_), true) = (
            meta.e_tag.as_deref(),
            options.if_match.is_none() || options.if_match == meta.e_tag,
        ) else {
            return self.inner.backend.inner.get_opts(location, options).await;
        };
        let range = match &options.range {
            Some(range) => Self::bytes_of(range, meta.size)?,
            None => 0..meta.size,
        };
        let read = file.read_cached(range.clone(), &options.extensions).await?;
        match read {
            Some(bytes) => Ok(Self::answer(meta, range, bytes)),
            None => self.inner.backend.inner.get_opts(location, options).await,
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        // Forget each as its delete is done; the drop forgets those given up on.
        let forget = Arc::new(ForgetOnDrop::new(&self.inner.backend.known, []));
        let taken = Arc::clone(&forget);
        let locations = locations
            .inspect(move |location| {
                if let Ok(location) = location {
                    taken.add(location);
                }
            })
            .boxed();
        self.inner
            .backend
            .inner
            .delete_stream(locations)
            .map(move |deleted| {
                if let Ok(location) = &deleted {
                    forget.known.forget(location);
                }
                deleted
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let since = self.inner.backend.known.write_epoch();
        self.inner
            .backend
            .known
            .remembering(since, self.inner.backend.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let since = self.inner.backend.known.write_epoch();
        self.inner.backend.known.remembering(
            since,
            self.inner.backend.inner.list_with_offset(prefix, offset),
        )
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let since = self.inner.backend.known.write_epoch();
        let listed = self.inner.backend.inner.list_with_delimiter(prefix).await?;
        for meta in &listed.objects {
            self.inner
                .backend
                .known
                .remember(&meta.location, Arc::new(meta.clone()), Some(since));
        }
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let _forget = ForgetOnDrop::new(&self.inner.backend.known, [to]);
        self.inner.backend.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        let _forget = ForgetOnDrop::new(&self.inner.backend.known, [from, to]);
        self.inner
            .backend
            .inner
            .rename_opts(from, to, options)
            .await
    }
}

/// Forgets on drop, not on success: a write given up on may have landed all the same.
struct ForgetOnDrop {
    known: Arc<KnownFiles>,
    paths: Mutex<Vec<Path>>,
}

impl ForgetOnDrop {
    fn new<'p>(known: &Arc<KnownFiles>, paths: impl IntoIterator<Item = &'p Path>) -> Self {
        Self {
            known: Arc::clone(known),
            paths: Mutex::new(paths.into_iter().cloned().collect()),
        }
    }

    fn add(&self, path: &Path) {
        self.paths().push(path.clone());
    }

    fn paths(&self) -> MutexGuard<'_, Vec<Path>> {
        // A push can't leave the list half made: a panic leaves it whole.
        self.paths.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for ForgetOnDrop {
    fn drop(&mut self) {
        for path in self.paths().iter() {
            self.known.forget(path);
        }
    }
}

struct ForgettingUpload {
    upload: Box<dyn MultipartUpload>,
    known: Arc<KnownFiles>,
    cache_store: Option<Weak<dyn CacheStore>>,
    location: Path,
    staging: Option<Arc<MultipartStaging>>,
}

impl fmt::Debug for ForgettingUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ForgettingUpload")
            .field("upload", &self.upload)
            .field("location", &self.location)
            .finish_non_exhaustive()
    }
}

impl Drop for ForgettingUpload {
    fn drop(&mut self) {
        if let Some(staging) = &self.staging {
            staging.poison();
        }
    }
}

#[async_trait]
impl MultipartUpload for ForgettingUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let tracker = self
            .staging
            .as_ref()
            .and_then(|staging| staging.stage_part(&data));
        let part = self.upload.put_part(data);
        match tracker {
            Some(tracker) => Box::pin(async move {
                let result = part.await;
                if result.is_ok() {
                    tracker.mark_succeeded();
                }
                result
            }),
            None => part,
        }
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let staged = self
            .staging
            .take()
            .and_then(|staging| staging.take_for_complete());
        let cache_store = self.cache_store.take();
        let forget = ForgetOnDrop::new(&self.known, [&self.location]);
        let result = self.upload.complete().await;
        // Invalidate KnownFiles before checking `result?` or awaiting `admit_written`.
        drop(forget);
        let result = result?;
        if let (Some(e_tag), Some(staged), Some(cache_store)) = (
            result.e_tag.as_deref(),
            staged,
            cache_store.and_then(|store| store.upgrade()),
        ) {
            cache_store
                .admit_written(
                    self.location.as_ref().as_bytes(),
                    e_tag,
                    staged.total_bytes(),
                    staged.pieces(),
                )
                .await;
            drop(staged);
        }
        Ok(result)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.cache_store = None;
        if let Some(staging) = self.staging.take() {
            staging.poison();
        }
        self.upload.abort().await
    }
}
struct KnownFiles {
    metas: BBTreeMap<Box<[u8]>, Arc<ObjectMeta>>,
    /// One epoch for every path, not one per path: a write or invalidation anywhere may suppress
    /// caching a HEAD or listing running meanwhile, which can cause extra HEADs.
    writes: Mutex<u64>,
}

impl KnownFiles {
    fn new() -> Self {
        Self {
            metas: BBTreeMap::new(),
            writes: Mutex::new(0),
        }
    }

    fn get(&self, location: &Path) -> Option<Arc<ObjectMeta>> {
        self.metas
            .read(Self::key(location), |_, meta| Arc::clone(meta))
    }

    fn write_epoch(&self) -> u64 {
        *self.writes()
    }

    /// `since` is `None` only for caller-supplied metadata in `open_listed`.
    fn remember(
        &self,
        location: &Path,
        meta: Arc<ObjectMeta>,
        since: Option<u64>,
    ) -> Arc<ObjectMeta> {
        let epoch = self.writes();
        if since.is_some_and(|since| *epoch != since) {
            return meta;
        }
        self.metas
            .get_or_insert(Self::key(location).into(), meta, |_, kept| Arc::clone(kept))
            .or_abort()
    }

    fn forget(&self, location: &Path) {
        let mut epoch = self.writes();
        *epoch = epoch.wrapping_add(1);
        self.metas.remove(Self::key(location));
    }

    fn remembering(
        self: &Arc<Self>,
        since: u64,
        listed: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let known = Arc::clone(self);
        listed
            .inspect(move |listed| {
                if let Ok(meta) = listed {
                    known.remember(&meta.location, Arc::new(meta.clone()), Some(since));
                }
            })
            .boxed()
    }

    fn writes(&self) -> MutexGuard<'_, u64> {
        self.writes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn key(location: &Path) -> &[u8] {
        location.as_ref().as_bytes()
    }
}

impl fmt::Debug for KnownFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KnownFiles").finish_non_exhaustive()
    }
}

pub(super) struct ObjectRead<'a> {
    pub(super) cache: &'a T4Caching,
    pub(super) meta: &'a ObjectMeta,
    pub(super) extensions: &'a Extensions,
}

impl RangeReader for ObjectRead<'_> {
    type Error = object_store::Error;
    type Body = BoxStream<'static, object_store::Result<Bytes>>;

    fn path(&self) -> &str {
        self.meta.location.as_ref()
    }

    async fn get(&self, range: Range<u64>) -> object_store::Result<Self::Body> {
        let options = GetOptions {
            range: Some(GetRange::Bounded(range)),
            if_match: self.meta.e_tag.clone(),
            extensions: self.extensions.clone(),
            ..Default::default()
        };
        let answer = self
            .cache
            .inner
            .backend
            .inner
            .get_opts(&self.meta.location, options)
            .await?;
        Ok(answer.into_stream())
    }

    fn cache_error(error: crate::io::error::Error) -> object_store::Error {
        object_store::Error::Generic {
            store: "t4",
            source: Box::new(error),
        }
    }

    fn wrong_length(message: String) -> object_store::Error {
        object_store::Error::Generic {
            store: "t4",
            source: message.into(),
        }
    }

    fn failed(&self, error: &object_store::Error) {
        if matches!(
            error,
            object_store::Error::NotFound { .. } | object_store::Error::Precondition { .. }
        ) {
            self.cache.inner.backend.known.forget(&self.meta.location);
        }
    }
}
