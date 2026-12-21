use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::{PoisonError, Weak};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::ready;
use futures_util::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, Extensions, GetOptions, GetRange, GetResult, GetResultPayload,
    ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, UploadPart,
};

use super::write_staging::{MultipartStaging, StagedWrite, WriteStagingBudget};
use super::{Cache, CacheBuilder, FileHandle};
use crate::cache::bounded_path_map::BoundedPathMap;
use crate::cache::cache_stores::CacheStore;
use crate::cache::network::RangeReader;
use crate::cache::policy::ReadIntent;
use crate::cache::storage::{ForgetCondition, PathTable};
use crate::io::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use crate::io::sync::{Arc, Mutex, MutexGuard};

const DELETE_STREAM_BATCH: usize = 256;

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
                    known: Arc::new(KnownFiles::new(
                        resources.known_files_capacity,
                        !resources.sharing,
                        resources.sharing,
                    )),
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
        Ok(FileHandle::new(self.clone(), meta, false))
    }

    /// Opens the file `listed` names with no `HEAD`; a path with store-verified metadata cached
    /// keeps that cached metadata, and otherwise the handle uses `listed` (whereas `open`, `head`,
    /// and unconditional `get` consult the store whenever store-verified metadata is absent).
    /// Without an `e_tag`, reads bypass the cache because the object can change.
    pub fn open_listed(&self, listed: ObjectMeta) -> FileHandle {
        let (meta, bypass_cache) = self.inner.backend.known.remember_listed(Arc::new(listed));
        FileHandle::new(self.clone(), meta, bypass_cache)
    }

    /// The size of the version of `location` the cache holds, or `None` if it holds none (or, on a
    /// sharing client, if the owner cannot be reached). It never asks the inner store, so after
    /// the file changes it can return the old version's size.
    ///
    /// A read at a new `(e_tag, size)` through any process replaces the cached version. The
    /// process that owns the cache also retires the old version on a `head`, a list that sees
    /// another version, or a write or delete. A sharing client's metadata checks, writes, and
    /// deletes do not retire the owner's version.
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

    pub(super) fn has_other_verified(&self, location: &Path, expected_e_tag: &str) -> bool {
        self.inner
            .backend
            .known
            .has_other_verified(location, expected_e_tag)
    }

    pub(super) fn forget_if_e_tag(&self, location: &Path, failed_e_tag: &str) {
        self.inner.cache_store.forget_matching(
            location.as_ref().as_bytes(),
            &ForgetCondition::IfETag(failed_e_tag.into()),
        );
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
    pub(super) fn known_files_len(&self) -> usize {
        self.inner.backend.known.len()
    }

    #[cfg(all(unix, test))]
    pub(super) fn known_files_queue_len(&self) -> usize {
        self.inner.backend.known.queue_len()
    }

    #[cfg(all(unix, test))]
    pub(super) fn known_files_capacity(&self) -> usize {
        self.inner.backend.known.capacity()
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
        let since = self.inner.backend.known.start_observation();
        let meta = match self.inner.backend.inner.head(location).await {
            Ok(meta) => Arc::new(meta),
            Err(error) => {
                if self
                    .inner
                    .backend
                    .known
                    .forget_on_error(location, None, Some(since), &error)
                {
                    self.inner.cache_store.forget(location.as_ref().as_bytes());
                }
                return Err(error);
            }
        };
        let (remembered, retire) = self
            .inner
            .backend
            .known
            .remember(location, meta, since, false);
        if let Some(condition) = retire {
            self.inner
                .cache_store
                .forget_matching(location.as_ref().as_bytes(), &condition);
        }
        Ok(remembered)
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

    async fn forward_get(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let can_remember = options.version.is_none() && !(options.head && options.range.is_some());
        let can_invalidate_on_error = options.version.is_none();
        let expected_if_match = options.if_match.clone();
        let has_unmodified_since = options.if_unmodified_since.is_some();
        let since = can_invalidate_on_error.then(|| self.inner.backend.known.start_observation());
        let result = match self.inner.backend.inner.get_opts(location, options).await {
            Ok(result) => result,
            Err(error) => {
                if Self::allows_error_invalidation(
                    can_invalidate_on_error,
                    expected_if_match.is_some(),
                    has_unmodified_since,
                    &error,
                ) {
                    let forgot_known = self.inner.backend.known.forget_on_error(
                        location,
                        expected_if_match.as_deref(),
                        since,
                        &error,
                    );
                    let path = location.as_ref().as_bytes();
                    match (&error, expected_if_match.as_deref()) {
                        (object_store::Error::Precondition { .. }, Some(cond)) => {
                            self.inner
                                .cache_store
                                .forget_matching(path, &ForgetCondition::IfMatch(cond.into()));
                        }
                        _ if forgot_known => {
                            self.inner.cache_store.forget(path);
                        }
                        _ => {}
                    }
                }
                return Err(error);
            }
        };
        if can_remember
            && let Some(since) = since
            && expected_if_match.as_deref().is_none_or(|cond| {
                ForgetCondition::if_match_matches(cond, result.meta.e_tag.as_deref())
            })
        {
            let (_, retire) = self.inner.backend.known.remember(
                location,
                Arc::new(result.meta.clone()),
                since,
                false,
            );
            if let Some(condition) = retire {
                self.inner
                    .cache_store
                    .forget_matching(location.as_ref().as_bytes(), &condition);
            }
        }
        Ok(result)
    }

    fn allows_error_invalidation(
        can_invalidate: bool,
        has_if_match: bool,
        has_unmodified_since: bool,
        error: &object_store::Error,
    ) -> bool {
        can_invalidate
            && match error {
                object_store::Error::NotFound { .. } => true,
                // `If-Match` takes precedence over `If-Unmodified-Since` in `object_store`.
                object_store::Error::Precondition { .. } => has_if_match || !has_unmodified_since,
                _ => false,
            }
    }

    fn write_retirement(
        result: &object_store::Result<PutResult>,
        put_mode: Option<&PutMode>,
    ) -> Option<ForgetCondition> {
        match result {
            Ok(_) => Some(ForgetCondition::Any),
            Err(object_store::Error::AlreadyExists { .. }) => None,
            Err(object_store::Error::Precondition { .. }) => match put_mode {
                Some(PutMode::Update(update)) => match update.e_tag.as_deref() {
                    Some(tag) => Some(ForgetCondition::IfETag(tag.into())),
                    None => Some(ForgetCondition::Any),
                },
                _ => Some(ForgetCondition::Any),
            },
            Err(_) => Some(ForgetCondition::Any),
        }
    }

    async fn finish_write(
        known: &Arc<KnownFiles>,
        cache_store: Option<&Arc<dyn CacheStore>>,
        location: &Path,
        mut forget: WriteForgetGuard,
        result: object_store::Result<PutResult>,
        put_mode: Option<&PutMode>,
        staged: Option<StagedWrite>,
    ) -> object_store::Result<PutResult> {
        let path_bytes = location.as_ref().as_bytes();
        // Always advance the per-path mutation epoch on completion so no observation that ran
        // while this write was in flight can install stale metadata after a reversed remote
        // commit order, and retire `PathTable` whenever the remote store may have changed or
        // proved a conditional update's expected ETag stale.
        let (completion, commit_epoch) = forget.complete_known();
        if let (Some(condition), Some(store)) =
            (Self::write_retirement(&result, put_mode), cache_store)
        {
            store.forget_matching(path_bytes, &condition);
        }
        let Ok(result) = result else {
            forget.disarm();
            return result;
        };
        if completion == WriteCompletion::Current
            && known.is_write_current(location, commit_epoch)
            && let (Some(e_tag), Some(staged), Some(store)) =
                (result.e_tag.as_deref(), staged, cache_store)
        {
            store
                .admit_written(path_bytes, e_tag, staged.total_bytes(), staged.pieces())
                .await;
            drop(staged);
            if !known.is_write_current(location, commit_epoch) {
                store.forget(path_bytes);
            }
        }
        forget.disarm();
        Ok(result)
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
        let path_bytes = location.as_ref().as_bytes();
        let staged = self
            .inner
            .backend
            .staging
            .stage_payload(path_bytes, &payload);
        let put_mode = opts.mode.clone();
        let forget = WriteForgetGuard::begin(
            &self.inner.backend.known,
            Arc::downgrade(&self.inner.cache_store),
            location,
        );
        let result = self
            .inner
            .backend
            .inner
            .put_opts(location, payload, opts)
            .await;
        Self::finish_write(
            &self.inner.backend.known,
            Some(&self.inner.cache_store),
            location,
            forget,
            result,
            Some(&put_mode),
            staged,
        )
        .await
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
        Ok(Box::new(ForgettingUpload {
            upload,
            known: Arc::clone(&self.inner.backend.known),
            cache_store: Arc::downgrade(&self.inner.cache_store),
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
            return self.forward_get(location, options).await;
        }
        if !options.head
            && let Some(expected) = options.if_match.clone()
        {
            let Some((meta, is_listed)) =
                self.inner.backend.known.get_if_match(location, &expected)
            else {
                return self.forward_get(location, options).await;
            };
            if is_listed && meta.size == 0 {
                return self.forward_get(location, options).await;
            }
            let range = match &options.range {
                Some(range) => match Self::bytes_of(range, meta.size) {
                    Ok(range) => range,
                    Err(_) => return self.forward_get(location, options).await,
                },
                None => 0..meta.size,
            };
            if (!is_listed || !range.is_empty())
                && (self.inner.backend.known.caches_zero_byte() || !range.is_empty())
            {
                let file = FileHandle::new(self.clone(), Arc::clone(&meta), false);
                if let Some(bytes) = file.read_cached(range.clone(), &options.extensions).await? {
                    return Ok(Self::answer(&meta, range, bytes));
                }
            }
            return self.forward_get(location, options).await;
        }
        let file = self.open(location).await?;
        let meta = file.meta();
        if options.head {
            return Ok(Self::answer(meta, 0..0, Bytes::new()));
        }
        let Some(_) = meta.e_tag.as_deref() else {
            return self.forward_get(location, options).await;
        };
        let range = match &options.range {
            Some(range) => match Self::bytes_of(range, meta.size) {
                Ok(range) => range,
                Err(_) => return self.forward_get(location, options).await,
            },
            None => 0..meta.size,
        };
        if !self.inner.backend.known.caches_zero_byte() && range.is_empty() {
            return self.forward_get(location, options).await;
        }
        let read = file.read_cached(range.clone(), &options.extensions).await?;
        match read {
            Some(bytes) => Ok(Self::answer(meta, range, bytes)),
            None => self.forward_get(location, options).await,
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        enum DeleteSegment {
            Paths(Vec<Path>),
            InputError(object_store::Error),
        }

        let inner = Arc::clone(&self.inner.backend.inner);
        let known = Arc::clone(&self.inner.backend.known);
        let cache_store = Arc::downgrade(&self.inner.cache_store);
        locations
            .ready_chunks(DELETE_STREAM_BATCH)
            .flat_map(move |chunk| {
                let mut segments = Vec::new();
                let mut current = Vec::new();
                for location in chunk {
                    match location {
                        Ok(path) => current.push(path),
                        Err(error) => {
                            if !current.is_empty() {
                                segments.push(DeleteSegment::Paths(std::mem::take(&mut current)));
                            }
                            segments.push(DeleteSegment::InputError(error));
                        }
                    }
                }
                if !current.is_empty() {
                    segments.push(DeleteSegment::Paths(current));
                }
                let inner = Arc::clone(&inner);
                let known = Arc::clone(&known);
                let cache_store = cache_store.clone();
                stream::iter(segments).flat_map(move |segment| match segment {
                    DeleteSegment::InputError(error) => stream::once(ready(Err(error))).boxed(),
                    DeleteSegment::Paths(paths) => {
                        let guard =
                            Arc::new(BatchForgetGuard::new(&known, cache_store.clone(), paths));
                        let inner = Arc::clone(&inner);
                        stream::once(async move {
                            guard.forget_cache();
                            let remaining = Arc::new(AtomicUsize::new(guard.paths().len()));
                            let saw_error = Arc::new(AtomicBool::new(false));
                            let batch_inputs = stream::iter(guard.paths().to_vec()).map(Ok).boxed();
                            inner.delete_stream(batch_inputs).then(move |result| {
                                let guard = Arc::clone(&guard);
                                let remaining = Arc::clone(&remaining);
                                let saw_error = Arc::clone(&saw_error);
                                async move {
                                    match &result {
                                        Ok(deleted_path) => {
                                            guard.forget_single(deleted_path);
                                        }
                                        Err(_) => {
                                            saw_error.store(true, Ordering::Release);
                                            guard.resweep_if_populated();
                                        }
                                    }
                                    if remaining.fetch_sub(1, Ordering::AcqRel) == 1
                                        && !saw_error.load(Ordering::Acquire)
                                    {
                                        guard.disarm();
                                    }
                                    result
                                }
                            })
                        })
                        .flatten()
                        .boxed()
                    }
                })
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let since = self.inner.backend.known.start_observation();
        self.inner.backend.known.remembering(
            since,
            Arc::downgrade(&self.inner.cache_store),
            self.inner.backend.inner.list(prefix),
        )
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let since = self.inner.backend.known.start_observation();
        self.inner.backend.known.remembering(
            since,
            Arc::downgrade(&self.inner.cache_store),
            self.inner.backend.inner.list_with_offset(prefix, offset),
        )
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let since = self.inner.backend.known.start_observation();
        let listed = self.inner.backend.inner.list_with_delimiter(prefix).await?;
        for meta in &listed.objects {
            let (_, retire) = self.inner.backend.known.remember(
                &meta.location,
                Arc::new(meta.clone()),
                since,
                true,
            );
            if let Some(condition) = retire {
                self.inner
                    .cache_store
                    .forget_matching(meta.location.as_ref().as_bytes(), &condition);
            }
        }
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let forget = BatchForgetGuard::from_locations(
            &self.inner.backend.known,
            Arc::downgrade(&self.inner.cache_store),
            [to],
        );
        let result = self.inner.backend.inner.copy_opts(from, to, options).await;
        self.inner.backend.known.forget_write(to);
        if !matches!(&result, Err(object_store::Error::AlreadyExists { .. })) {
            self.inner.cache_store.forget(to.as_ref().as_bytes());
        }
        forget.disarm();
        result
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        let forget = BatchForgetGuard::from_locations(
            &self.inner.backend.known,
            Arc::downgrade(&self.inner.cache_store),
            [from, to],
        );
        let result = self
            .inner
            .backend
            .inner
            .rename_opts(from, to, options)
            .await;
        self.inner
            .backend
            .known
            .forget_all(&[from.clone(), to.clone()]);
        self.inner.cache_store.forget(from.as_ref().as_bytes());
        self.inner.cache_store.forget(to.as_ref().as_bytes());
        forget.disarm();
        result
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteCompletion {
    Current,
    Evicted,
    Superseded,
}

/// Invalidates a single written path in [`KnownFiles`] and [`CacheStore`] on construction and
/// again if dropped before post-write retirement and optional write-through admission complete.
struct WriteForgetGuard {
    known: Arc<KnownFiles>,
    cache_store: Weak<dyn CacheStore>,
    location: Path,
    write_epoch: u64,
    completed_known: bool,
    armed: bool,
}

impl WriteForgetGuard {
    fn begin(known: &Arc<KnownFiles>, cache_store: Weak<dyn CacheStore>, location: &Path) -> Self {
        let write_epoch = known.begin_write(location);
        Self {
            known: Arc::clone(known),
            cache_store,
            location: location.clone(),
            write_epoch,
            completed_known: false,
            armed: true,
        }
    }

    fn complete_known(&mut self) -> (WriteCompletion, u64) {
        let result = self.known.complete_write(&self.location, self.write_epoch);
        self.completed_known = true;
        result
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WriteForgetGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if !self.completed_known {
            let _ = self.known.complete_write(&self.location, self.write_epoch);
        }
        if let Some(store) = self.cache_store.upgrade() {
            store.forget(self.location.as_ref().as_bytes());
        }
    }
}

/// Invalidates a batch of mutated paths in [`KnownFiles`] on construction and retires both
/// [`KnownFiles`] and [`CacheStore`] on drop unless disarmed after post-mutation retirement.
struct BatchForgetGuard {
    known: Arc<KnownFiles>,
    cache_store: Weak<dyn CacheStore>,
    paths: Vec<Path>,
    last_known_epoch: AtomicU64,
    last_store_epoch: AtomicU64,
    armed: AtomicBool,
}

impl BatchForgetGuard {
    fn new(known: &Arc<KnownFiles>, cache_store: Weak<dyn CacheStore>, paths: Vec<Path>) -> Self {
        let before_known = known.population_epoch();
        known.forget_all(&paths);
        Self {
            known: Arc::clone(known),
            cache_store,
            paths,
            last_known_epoch: AtomicU64::new(before_known),
            last_store_epoch: AtomicU64::new(0),
            armed: AtomicBool::new(true),
        }
    }

    fn from_locations<'p>(
        known: &Arc<KnownFiles>,
        cache_store: Weak<dyn CacheStore>,
        locations: impl IntoIterator<Item = &'p Path>,
    ) -> Self {
        Self::new(known, cache_store, locations.into_iter().cloned().collect())
    }

    fn paths(&self) -> &[Path] {
        &self.paths
    }

    fn sweep_known(&self) {
        let before = self.known.population_epoch();
        self.known.forget_all(&self.paths);
        self.last_known_epoch.store(before, Ordering::Release);
    }

    fn forget_cache(&self) {
        if let Some(store) = self.cache_store.upgrade() {
            let before = store.population_epoch();
            for path in &self.paths {
                store.forget(path.as_ref().as_bytes());
            }
            self.last_store_epoch.store(before, Ordering::Release);
        }
    }

    fn forget_single(&self, location: &Path) {
        self.known.forget_write(location);
        if let Some(store) = self.cache_store.upgrade() {
            store.forget(location.as_ref().as_bytes());
        }
    }

    fn resweep_if_populated(&self) {
        if self.known.population_epoch() != self.last_known_epoch.load(Ordering::Acquire) {
            self.sweep_known();
        }
        if self.cache_store.upgrade().is_some_and(|store| {
            store.population_epoch() != self.last_store_epoch.load(Ordering::Acquire)
        }) {
            self.forget_cache();
        }
    }

    fn disarm(&self) {
        self.armed.store(false, Ordering::Release);
    }
}

impl Drop for BatchForgetGuard {
    fn drop(&mut self) {
        if !self.armed.load(Ordering::Acquire) {
            return;
        }
        self.known.forget_all(&self.paths);
        self.forget_cache();
    }
}

struct ForgettingUpload {
    upload: Box<dyn MultipartUpload>,
    known: Arc<KnownFiles>,
    cache_store: Weak<dyn CacheStore>,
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
        let weak_store = self.cache_store.clone();
        let store = weak_store.upgrade();
        let forget = WriteForgetGuard::begin(&self.known, weak_store, &self.location);
        let result = self.upload.complete().await;
        T4Caching::finish_write(
            &self.known,
            store.as_ref(),
            &self.location,
            forget,
            result,
            None,
            staged,
        )
        .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        if let Some(staging) = self.staging.take() {
            staging.poison();
        }
        self.upload.abort().await
    }
}

/// Advances a shared eviction watermark only when dropped by FIFO capacity eviction inside
/// [`BoundedPathMap::insert`]; explicit replacements and removals call [`Self::disarm`].
struct EvictionEpoch {
    epoch: u64,
    watermark: Option<Arc<AtomicU64>>,
}

impl EvictionEpoch {
    fn armed(epoch: u64, watermark: &Arc<AtomicU64>) -> Self {
        Self {
            epoch,
            watermark: Some(Arc::clone(watermark)),
        }
    }

    fn epoch(&self) -> u64 {
        self.epoch
    }

    fn disarm(&mut self) {
        self.watermark = None;
    }
}

impl Drop for EvictionEpoch {
    fn drop(&mut self) {
        if let Some(watermark) = &self.watermark {
            watermark.fetch_max(self.epoch, Ordering::AcqRel);
        }
    }
}

enum KnownEntry {
    /// Store-verified tagged metadata (`HEAD`, `LIST`, or `GET` response).
    Verified {
        meta: Arc<ObjectMeta>,
        observed_at: EvictionEpoch,
    },
    /// Store-observed untagged metadata (`e_tag: None`) or uncached shared-mode 0-byte metadata:
    /// never returned by `KnownFiles::get` or `get_if_match`, and carries a plain `u64` epoch so
    /// FIFO eviction never advances `max_evicted_verified_at` while still preventing an older
    /// in-flight tagged request from caching stale metadata.
    Untagged { observed_at: u64 },
    /// Caller-supplied tagged metadata from `open_listed`: satisfies HEAD-free `If-Match` reads on
    /// unwritten paths while requiring `HEAD` for ordinary `open`, `head`, and unconditional
    /// `get_opts`.
    Listed(Arc<ObjectMeta>),
}

impl KnownEntry {
    fn disarm(mut self) -> Self {
        if let Self::Verified { observed_at, .. } = &mut self {
            observed_at.disarm();
        }
        self
    }
}

struct PathMutation {
    epoch: EvictionEpoch,
    locally_written: bool,
    evicted_write_latch: Option<Arc<AtomicBool>>,
}

impl PathMutation {
    fn disarm(mut self) -> Self {
        self.epoch.disarm();
        self.evicted_write_latch = None;
        self
    }
}

impl Drop for PathMutation {
    fn drop(&mut self) {
        if let Some(latch) = &self.evicted_write_latch {
            latch.store(true, Ordering::Release);
        }
    }
}

/// Monotonic observation/mutation clock and bounded FIFO per-path write/invalidation epochs.
struct WriteState {
    next_epoch: u64,
    max_evicted_epoch: Arc<AtomicU64>,
    /// Armed only in multiprocess shared mode (where a client does not retire the owner's
    /// `PathTable` directly): if a locally written path is evicted from `paths`, caller-supplied
    /// `Listed` metadata conservatively bypasses cached blocks until store-verified.
    evicted_local_write: Option<Arc<AtomicBool>>,
    paths: BoundedPathMap<PathMutation>,
}

impl WriteState {
    fn new(capacity: NonZeroUsize, latch_evicted_writes: bool) -> Self {
        Self {
            next_epoch: 1,
            max_evicted_epoch: Arc::new(AtomicU64::new(0)),
            evicted_local_write: latch_evicted_writes.then(|| Arc::new(AtomicBool::new(false))),
            paths: BoundedPathMap::new(capacity),
        }
    }

    fn alloc_epoch(&mut self) -> u64 {
        let epoch = self.next_epoch;
        self.next_epoch = self
            .next_epoch
            .checked_add(1)
            .expect("64-bit observation epoch cannot overflow");
        epoch
    }

    fn path_epoch(&self, key: &[u8]) -> u64 {
        self.paths
            .read(key, |mutation| mutation.epoch.epoch())
            .unwrap_or_else(|| self.max_evicted_epoch.load(Ordering::Acquire))
    }

    fn was_locally_written(&self, key: &[u8]) -> bool {
        self.paths
            .read(key, |mutation| mutation.locally_written)
            .unwrap_or_else(|| {
                self.evicted_local_write
                    .as_ref()
                    .is_some_and(|latch| latch.load(Ordering::Acquire))
            })
    }

    fn check_write(&self, key: &[u8], write_epoch: u64) -> WriteCompletion {
        match self.paths.read(key, |mutation| mutation.epoch.epoch()) {
            Some(current) if current == write_epoch => WriteCompletion::Current,
            Some(_) => WriteCompletion::Superseded,
            None if self.max_evicted_epoch.load(Ordering::Acquire) <= write_epoch => {
                WriteCompletion::Current
            }
            None => WriteCompletion::Evicted,
        }
    }

    fn record_write(&mut self, key: &[u8]) -> (u64, Option<PathMutation>) {
        let epoch = self.alloc_epoch();
        let previous = self.record_write_at(key, epoch);
        (epoch, previous)
    }

    fn record_write_at(&mut self, key: &[u8], epoch: u64) -> Option<PathMutation> {
        self.paths
            .insert(
                key,
                PathMutation {
                    epoch: EvictionEpoch::armed(epoch, &self.max_evicted_epoch),
                    locally_written: true,
                    evicted_write_latch: self.evicted_local_write.clone(),
                },
            )
            .map(PathMutation::disarm)
    }

    fn record_invalidation(&mut self, key: &[u8]) -> Option<PathMutation> {
        let epoch = self.alloc_epoch();
        self.record_invalidation_at(key, epoch)
    }

    fn record_invalidation_at(&mut self, key: &[u8], min_epoch: u64) -> Option<PathMutation> {
        let fallback_written = self
            .evicted_local_write
            .as_ref()
            .is_some_and(|latch| latch.load(Ordering::Acquire));
        let (current_epoch, locally_written) = self
            .paths
            .read(key, |mutation| {
                (mutation.epoch.epoch(), mutation.locally_written)
            })
            .unwrap_or_else(|| {
                (
                    self.max_evicted_epoch.load(Ordering::Acquire),
                    fallback_written,
                )
            });
        let epoch = current_epoch.max(min_epoch);
        let evicted_write_latch = if locally_written {
            self.evicted_local_write.clone()
        } else {
            None
        };
        self.paths
            .insert(
                key,
                PathMutation {
                    epoch: EvictionEpoch::armed(epoch, &self.max_evicted_epoch),
                    locally_written,
                    evicted_write_latch,
                },
            )
            .map(PathMutation::disarm)
    }
}

/// Lock order invariant: whenever both `writes` and `metas` are touched, `writes` is always
/// acquired first (`writes` -> `BoundedPathMap::eviction` -> `BBTreeMap` leaf latch).
struct KnownFiles {
    metas: BoundedPathMap<KnownEntry>,
    max_evicted_verified_at: Arc<AtomicU64>,
    population_epoch: AtomicU64,
    writes: Mutex<WriteState>,
    cache_zero_byte: bool,
}

impl KnownFiles {
    fn new(capacity: NonZeroUsize, cache_zero_byte: bool, latch_evicted_writes: bool) -> Self {
        Self {
            metas: BoundedPathMap::new(capacity),
            max_evicted_verified_at: Arc::new(AtomicU64::new(0)),
            population_epoch: AtomicU64::new(0),
            writes: Mutex::new(WriteState::new(capacity, latch_evicted_writes)),
            cache_zero_byte,
        }
    }

    #[cfg(all(test, feature = "shuttle"))]
    fn with_capacity(capacity: NonZeroUsize) -> Self {
        Self::new(capacity, true, false)
    }

    fn note_population(&self) {
        self.population_epoch.fetch_add(1, Ordering::AcqRel);
    }

    fn population_epoch(&self) -> u64 {
        self.population_epoch.load(Ordering::Acquire)
    }

    fn get(&self, location: &Path) -> Option<Arc<ObjectMeta>> {
        self.metas
            .read(Self::key(location), |entry| match entry {
                KnownEntry::Verified { meta, .. } => Some(Arc::clone(meta)),
                KnownEntry::Untagged { .. } | KnownEntry::Listed(_) => None,
            })
            .flatten()
    }

    fn get_if_match(
        &self,
        location: &Path,
        expected_e_tag: &str,
    ) -> Option<(Arc<ObjectMeta>, bool)> {
        if expected_e_tag == "*" || expected_e_tag.contains(',') {
            return None;
        }
        let key = Self::key(location);
        let writes = self.lock_writes();
        let written = writes.was_locally_written(key);
        let entry = self.metas.read(key, |entry| match entry {
            KnownEntry::Verified { meta, .. } if meta.e_tag.as_deref() == Some(expected_e_tag) => {
                Some((Arc::clone(meta), false))
            }
            KnownEntry::Listed(meta)
                if !written && meta.e_tag.as_deref() == Some(expected_e_tag) =>
            {
                Some((Arc::clone(meta), true))
            }
            _ => None,
        });
        drop(writes);
        entry.flatten()
    }

    fn caches_zero_byte(&self) -> bool {
        self.cache_zero_byte
    }

    fn start_observation(&self) -> u64 {
        let mut writes = self.lock_writes();
        self.note_population();
        writes.alloc_epoch()
    }

    fn remember(
        &self,
        location: &Path,
        mut meta: Arc<ObjectMeta>,
        since: u64,
        from_list: bool,
    ) -> (Arc<ObjectMeta>, Option<ForgetCondition>) {
        if meta.location != *location {
            let mut normalized = (*meta).clone();
            normalized.location = location.clone();
            meta = Arc::new(normalized);
        }
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        if writes.path_epoch(key) > since {
            return (meta, None);
        }
        let existing = self.metas.read(key, |entry| match entry {
            KnownEntry::Verified { meta, observed_at } => {
                (Some(Arc::clone(meta)), None, Some(observed_at.epoch()))
            }
            KnownEntry::Untagged { observed_at } => (None, None, Some(*observed_at)),
            KnownEntry::Listed(meta) => (None, Some(Arc::clone(meta)), None),
        });
        let had_entry = existing.is_some();
        let (existing_verified, existing_listed, existing_observed_at) =
            existing.unwrap_or((None, None, None));
        if let Some(observed_at) = existing_observed_at
            && since < observed_at
        {
            drop(writes);
            drop(existing_listed);
            return match existing_verified {
                Some(kept) => {
                    drop(meta);
                    (kept, None)
                }
                None => (meta, None),
            };
        }
        let Some(tag) = meta.e_tag.as_deref() else {
            let previous = if from_list {
                had_entry.then(|| self.remove_meta_locked(key)).flatten()
            } else {
                self.insert_meta_locked(key, KnownEntry::Untagged { observed_at: since })
            };
            let previous_write = writes.record_invalidation_at(key, since);
            drop(writes);
            drop(existing_verified);
            drop(existing_listed);
            drop(previous_write);
            drop(previous);
            return (meta, Some(ForgetCondition::Any));
        };
        let retire_other = || {
            Some(ForgetCondition::UnlessVersion {
                e_tag: tag.into(),
                size: meta.size,
            })
        };
        if !self.cache_zero_byte && meta.size == 0 {
            let retire = retire_other();
            let previous = if from_list {
                had_entry.then(|| self.remove_meta_locked(key)).flatten()
            } else {
                self.insert_meta_locked(key, KnownEntry::Untagged { observed_at: since })
            };
            let previous_write = writes.record_invalidation_at(key, since);
            drop(writes);
            drop(existing_verified);
            drop(existing_listed);
            drop(previous_write);
            drop(previous);
            return (meta, retire);
        }
        match existing_verified {
            Some(kept) => {
                let same_version = kept.e_tag.as_deref() == Some(tag) && kept.size == meta.size;
                if existing_observed_at == Some(since) && *kept == *meta {
                    drop(writes);
                    drop(existing_listed);
                    drop(meta);
                    return (kept, None);
                }
                let retire = (!same_version).then(retire_other).flatten();
                let previous = self.insert_meta_locked(
                    key,
                    KnownEntry::Verified {
                        meta: Arc::clone(&meta),
                        observed_at: EvictionEpoch::armed(since, &self.max_evicted_verified_at),
                    },
                );
                drop(writes);
                drop(existing_listed);
                drop(kept);
                drop(previous);
                (meta, retire)
            }
            None => {
                let retire = retire_other();
                if since < self.max_evicted_verified_at.load(Ordering::Acquire) {
                    let removed_listed = existing_listed
                        .is_some()
                        .then(|| self.remove_meta_locked(key))
                        .flatten();
                    drop(writes);
                    drop(existing_listed);
                    drop(removed_listed);
                    return (meta, retire);
                }
                let previous = self.insert_meta_locked(
                    key,
                    KnownEntry::Verified {
                        meta: Arc::clone(&meta),
                        observed_at: EvictionEpoch::armed(since, &self.max_evicted_verified_at),
                    },
                );
                drop(writes);
                drop(existing_listed);
                drop(previous);
                (meta, retire)
            }
        }
    }

    fn remember_listed(&self, meta: Arc<ObjectMeta>) -> (Arc<ObjectMeta>, bool) {
        let writes = self.lock_writes();
        let key = Self::key(&meta.location);
        if let Some(kept) = self.get(&meta.location) {
            drop(writes);
            drop(meta);
            return (kept, false);
        }
        if meta.e_tag.is_none() {
            return (meta, true);
        }
        let bypass_cache = writes.was_locally_written(key);
        let previous = self.insert_meta_locked(key, KnownEntry::Listed(Arc::clone(&meta)));
        drop(writes);
        drop(previous);
        (meta, bypass_cache)
    }

    fn begin_write(&self, location: &Path) -> u64 {
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        let (epoch, previous_write) = writes.record_write(key);
        let removed = self.remove_meta_locked(key);
        drop(writes);
        drop(previous_write);
        drop(removed);
        epoch
    }

    fn complete_write(&self, location: &Path, write_epoch: u64) -> (WriteCompletion, u64) {
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        let completion = writes.check_write(key, write_epoch);
        let (commit_epoch, previous_write) = writes.record_write(key);
        let removed = self.remove_meta_locked(key);
        drop(writes);
        drop(previous_write);
        drop(removed);
        (completion, commit_epoch)
    }

    fn is_write_current(&self, location: &Path, expected_epoch: u64) -> bool {
        let key = Self::key(location);
        let writes = self.lock_writes();
        writes.check_write(key, expected_epoch) == WriteCompletion::Current
    }

    fn forget_write(&self, location: &Path) {
        let _ = self.begin_write(location);
    }

    fn forget_all(&self, locations: &[Path]) {
        let mut writes = self.lock_writes();
        let epoch = writes.alloc_epoch();
        if locations.is_empty() {
            return;
        }
        let mut removed = Vec::new();
        for location in locations {
            let key = Self::key(location);
            let _ = writes.record_write_at(key, epoch);
            if let Some(entry) = self.remove_meta_locked(key) {
                removed.push(entry);
            }
        }
        drop(writes);
        drop(removed);
    }

    fn has_other_verified(&self, location: &Path, expected_e_tag: &str) -> bool {
        self.metas
            .read(Self::key(location), |entry| match entry {
                KnownEntry::Verified { meta, .. } => meta.e_tag.as_deref() != Some(expected_e_tag),
                KnownEntry::Untagged { .. } | KnownEntry::Listed(_) => false,
            })
            .unwrap_or(false)
    }

    fn has_other_verified_if_match(&self, location: &Path, expected_if_match: &str) -> bool {
        self.metas
            .read(Self::key(location), |entry| match entry {
                KnownEntry::Verified { meta, .. } => {
                    !ForgetCondition::if_match_matches(expected_if_match, meta.e_tag.as_deref())
                }
                KnownEntry::Untagged { .. } | KnownEntry::Listed(_) => false,
            })
            .unwrap_or(false)
    }

    fn forget_stale(
        &self,
        location: &Path,
        expected_if_match: Option<&str>,
        since: Option<u64>,
    ) -> bool {
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        if let Some(since) = since {
            if writes.path_epoch(key) > since {
                return false;
            }
            let newer_observed = self
                .metas
                .read(key, |entry| match entry {
                    KnownEntry::Verified { observed_at, .. } => observed_at.epoch() > since,
                    KnownEntry::Untagged { observed_at } => *observed_at > since,
                    KnownEntry::Listed(_) => false,
                })
                .unwrap_or(false);
            if newer_observed {
                return false;
            }
        }
        if let Some(expected) = expected_if_match
            && self.has_other_verified_if_match(location, expected)
        {
            return false;
        }
        let removed = match expected_if_match {
            Some(expected) => self
                .metas
                .remove_if(key, |entry| match entry {
                    KnownEntry::Verified { meta, .. } | KnownEntry::Listed(meta) => {
                        ForgetCondition::if_match_matches(expected, meta.e_tag.as_deref())
                    }
                    KnownEntry::Untagged { .. } => false,
                })
                .map(KnownEntry::disarm),
            None => self.remove_meta_locked(key),
        };
        let previous_write = writes.record_invalidation(key);
        drop(writes);
        drop(previous_write);
        drop(removed);
        true
    }

    fn insert_meta_locked(&self, key: &[u8], entry: KnownEntry) -> Option<KnownEntry> {
        let previous = self.metas.insert(key, entry).map(KnownEntry::disarm);
        self.note_population();
        previous
    }

    fn remove_meta_locked(&self, key: &[u8]) -> Option<KnownEntry> {
        self.metas.remove(key).map(KnownEntry::disarm)
    }

    fn forget_on_error(
        &self,
        location: &Path,
        expected_e_tag: Option<&str>,
        since: Option<u64>,
        error: &object_store::Error,
    ) -> bool {
        match error {
            object_store::Error::NotFound { .. } => self.forget_stale(location, None, since),
            object_store::Error::Precondition { .. } => {
                self.forget_stale(location, expected_e_tag, since)
            }
            _ => false,
        }
    }

    fn remembering(
        self: &Arc<Self>,
        since: u64,
        cache_store: Weak<dyn CacheStore>,
        listed: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let known = Arc::clone(self);
        listed
            .then(move |item| {
                let known = Arc::clone(&known);
                let cache_store = cache_store.clone();
                async move {
                    if let Ok(meta) = &item {
                        let (_, retire) =
                            known.remember(&meta.location, Arc::new(meta.clone()), since, true);
                        if let (Some(condition), Some(store)) = (retire, cache_store.upgrade()) {
                            store.forget_matching(meta.location.as_ref().as_bytes(), &condition);
                        }
                    }
                    item
                }
            })
            .boxed()
    }

    fn lock_writes(&self) -> MutexGuard<'_, WriteState> {
        self.writes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(all(unix, test))]
    fn len(&self) -> usize {
        self.metas.len()
    }

    #[cfg(all(unix, test))]
    fn queue_len(&self) -> usize {
        self.metas.queue_len()
    }

    #[cfg(all(unix, test))]
    fn capacity(&self) -> usize {
        self.metas.capacity().get()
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
        let since = self.cache.inner.backend.known.start_observation();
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
        if self.meta.e_tag.is_some()
            && answer.meta.e_tag == self.meta.e_tag
            && answer.meta.size == self.meta.size
        {
            let (_, retire) = self.cache.inner.backend.known.remember(
                &self.meta.location,
                Arc::new(answer.meta.clone()),
                since,
                false,
            );
            if let Some(condition) = retire {
                self.cache
                    .inner
                    .cache_store
                    .forget_matching(self.meta.location.as_ref().as_bytes(), &condition);
            }
        }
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
        let forgot_known = self.cache.inner.backend.known.forget_on_error(
            &self.meta.location,
            self.meta.e_tag.as_deref(),
            None,
            error,
        );
        let path = self.meta.location.as_ref().as_bytes();
        match (error, self.meta.e_tag.as_deref()) {
            (
                object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. },
                Some(tag),
            ) => {
                self.cache
                    .inner
                    .cache_store
                    .forget_matching(path, &ForgetCondition::IfETag(tag.into()));
            }
            (object_store::Error::NotFound { .. }, None) if forgot_known => {
                self.cache.inner.cache_store.forget(path);
            }
            _ => {}
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_unit_tests {
    use super::*;

    #[test]
    fn listed_if_match_read_concurrent_with_forget_write_never_deadlocks() {
        shuttle::check_dfs(
            || {
                let files = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(1).unwrap()));
                let meta = |path: &str| {
                    Arc::new(ObjectMeta {
                        location: Path::from(path),
                        size: 42,
                        e_tag: Some("t".to_string()),
                        last_modified: std::time::UNIX_EPOCH.into(),
                        version: None,
                    })
                };
                files.remember_listed(meta("a"));
                files.remember_listed(meta("b"));
                files.remember_listed(meta("a"));
                let reader = Arc::clone(&files);
                let job = shuttle::thread::spawn(move || {
                    let _ = reader.get_if_match(&Path::from("a"), "t");
                });
                files.forget_write(&Path::from("a"));
                job.join().unwrap();
            },
            Some(100),
        );
    }
}
