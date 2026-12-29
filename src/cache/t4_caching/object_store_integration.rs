use std::fmt;
use std::ops::Range;
use std::sync::OnceLock;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::{BoxFuture, ready};
use futures_util::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, Extensions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, OBJECT_STORE_COALESCE_DEFAULT, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, UploadPart,
    coalesce_ranges,
};

use super::known_files::{
    ForgetOnDrop, InFlightDeletes, KnownFile, KnownFiles, ObservedFileStream,
};
use super::write_staging::{MultipartStaging, WriteStagingBudget};
use super::{Cache, CacheBuilder};
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::network::RangeReader;
use crate::cache::policy::ReadIntent;
use crate::cache::storage::PathTable;
use crate::io::sync::Arc;

pub(super) struct ObjectBackend {
    inner: Arc<dyn ObjectStore>,
    known: Arc<KnownFiles>,
    staging: WriteStagingBudget,
    cache: Cache,
}

/// A cache of an [`ObjectStore`]'s reads, in memory and optionally on disk, and an [`ObjectStore`]
/// itself. A clone shares the cache.
#[derive(Clone)]
pub struct T4Caching {
    backend: Arc<ObjectBackend>,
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
    /// Committed `put`, `put_opts`, `put_multipart`, and `put_multipart_opts` payloads with a
    /// cacheable `e_tag` (at most 1,024 bytes) are admitted while staged bytes fit. Live staged
    /// writes across all clones also share a 16,384-piece limit. Exhausted staging, missing or
    /// oversized `e_tag`, uncacheable paths, or local cache errors never fail a committed remote
    /// write.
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
        self.backend.fmt(f)
    }
}

impl fmt::Debug for ObjectBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("T4Caching")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for T4Caching {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "t4 cache over {}", self.backend.inner)
    }
}

impl T4Caching {
    /// The cache assumes that objects stay immutable outside this instance.
    /// Writes through this instance invalidate old data. Conditional responses and
    /// reads past EOF can reveal external changes. A handle from `open_listed`
    /// can pin a different ETag and size without a metadata request.
    pub fn builder(inner: Arc<dyn ObjectStore>) -> T4CachingBuilder {
        CacheBuilder::new("T4CachingBuilder", |resources| {
            let known = Arc::new(resources.cache.known_files(resources.known_files_capacity));
            Self {
                backend: Arc::new(ObjectBackend {
                    inner,
                    known,
                    staging: WriteStagingBudget::new(resources.write_through_limit),
                    cache: resources.cache,
                }),
            }
        })
        .with_write_through_limit(0)
    }

    /// Reads `range` of `location`, without fetching [`Attributes`](object_store::Attributes) that `get_range` discards
    /// (avoiding the extra `HEAD` that [`object_store::ObjectStoreExt::get_range`] incurs via
    /// [`ObjectStore::get_opts`] when metadata came from a listing).
    pub async fn get_range(
        &self,
        location: &Path,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        let ready = self.cached_ready_known_file(location);
        if let Some(file) = &ready
            && range.start < range.end
            && !Self::range_crosses_eof(&GetRange::Bounded(range.clone()), file.meta().size)
        {
            match self.backend.cached_block(file, range.clone(), None) {
                CachedBlock::Hit(bytes) => return Ok(bytes),
                CachedBlock::Miss => {}
                CachedBlock::Bypass => return Box::pin(self.forward_bytes(location, range)).await,
            }
        }
        self.read_bytes_miss(location, range, ready).await
    }

    /// The size of the version of `location` the cache holds, asking the inner store nothing: a
    /// file changed since the cache read it answers the old version's size.
    pub async fn known_size(&self, location: &Path) -> Option<u64> {
        self.backend
            .cache
            .known_size(location.as_ref().as_bytes())
            .await
    }

    /// Drains pending disk writes, closes disk allocation, and flushes the persistence log.
    ///
    /// In simulation mode this performs a clean shutdown, unlike `Drop` or
    /// `Simulation::crash_process`. In multiprocess shared mode, the owner shuts down the disk
    /// tier while clients flush pending retirements and disconnect cleanly.
    pub async fn shutdown(&self) -> crate::Result<()> {
        self.backend.cache.shutdown().await
    }

    pub(super) fn handle_backend(&self) -> Arc<ObjectBackend> {
        Arc::clone(&self.backend)
    }

    #[cfg(all(unix, test, not(loom)))]
    pub(super) fn can_read_cache(&self, meta: &ObjectMeta) -> bool {
        self.backend.can_read_cache(meta)
    }

    /// For the fuzz target, not part of the API.
    #[cfg(any(feature = "__fuzz", feature = "simulation"))]
    #[doc(hidden)]
    pub fn check_at_rest(
        &self,
    ) -> Result<Vec<(crate::cache::policy::Tier, crate::cache::ChunkId)>, String> {
        self.backend
            .staging
            .wait_until_at_rest(std::time::Duration::ZERO)?;
        self.backend.cache.check_at_rest()
    }

    #[cfg(feature = "__fuzz")]
    #[doc(hidden)]
    pub fn wait_until_at_rest(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Vec<(crate::cache::policy::Tier, crate::cache::ChunkId)>, String> {
        let start = std::time::Instant::now();
        self.backend.staging.wait_until_at_rest(timeout)?;
        self.backend
            .cache
            .wait_until_at_rest(timeout.saturating_sub(start.elapsed()))
    }

    /// For the fuzz target, not part of the API.
    #[cfg(feature = "__fuzz")]
    #[doc(hidden)]
    pub async fn check_what_a_kill_keeps(
        &self,
        expected: &crate::cache::storage::VersionBytes<'_>,
    ) -> Result<(), String> {
        self.backend.cache.check_what_a_kill_keeps(expected).await
    }

    #[cfg(feature = "__fuzz")]
    #[doc(hidden)]
    pub fn abandon_persistence(&self) {
        self.backend.cache.abandon_persistence();
    }

    #[cfg(all(
        unix,
        any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated))
    ))]
    pub(in crate::cache) fn cache_store(&self) -> Arc<crate::cache::cache_stores::CacheStore> {
        self.backend.cache.cache_store()
    }

    #[cfg(all(unix, test, feature = "shuttle"))]
    pub(super) fn gets_waiting(&self) -> usize {
        self.backend.cache.gets_waiting()
    }

    #[cfg(all(unix, test))]
    pub(super) fn known_files_len(&self) -> usize {
        self.backend.known.len()
    }

    #[cfg(all(unix, test))]
    pub(super) fn known_files_queue_len(&self) -> usize {
        self.backend.known.queue_len()
    }

    #[cfg(all(unix, test))]
    pub(super) fn known_files_capacity(&self) -> usize {
        self.backend.known.capacity().get()
    }

    #[cfg(all(unix, test))]
    pub(super) fn staged_bytes(&self) -> u64 {
        self.backend.staging.usage().0
    }

    #[cfg(all(unix, test))]
    pub(super) fn staged_pieces(&self) -> usize {
        self.backend.staging.usage().1
    }

    #[cfg(all(unix, test, feature = "shuttle"))]
    pub(super) fn unconfirmed_client_retirements(&self) -> usize {
        self.backend.cache.unconfirmed_client_retirements()
    }

    #[cfg(all(unix, test, feature = "shuttle"))]
    pub(super) fn remember_without_sync(&self, path: &Path, answer: &GetResult) {
        let known = &self.backend.known;
        known.remember_answer(path, answer, &known.before(path));
    }

    fn range_crosses_eof(range: &GetRange, size: u64) -> bool {
        match range {
            GetRange::Bounded(r) => r.start < r.end && (r.start >= size || r.end > size),
            GetRange::Offset(off) => *off >= size,
            GetRange::Suffix(_) => false,
        }
    }

    pub(super) fn remember_listed(&self, listed: ObjectMeta) -> Arc<KnownFile> {
        self.backend.known.remember_listed(listed)
    }

    // Keep the HEAD and shared barrier futures out of warm adapter reads.
    #[inline]
    fn cached_ready_known_file(&self, location: &Path) -> Option<Arc<KnownFile>> {
        self.backend
            .known
            .get(location)
            .filter(|file| !self.backend.needs_retirement_sync(file))
    }

    #[inline]
    pub(super) async fn known_file(
        &self,
        location: &Path,
    ) -> object_store::Result<(Arc<KnownFile>, bool)> {
        if let Some(file) = self.cached_ready_known_file(location) {
            return Ok((file, true));
        }
        self.known_file_miss(location).await
    }

    /// A canceled probe can publish metadata before the owner acknowledges its retirement.
    #[cold]
    fn known_file_miss<'a>(
        &'a self,
        location: &'a Path,
    ) -> BoxFuture<'a, object_store::Result<(Arc<KnownFile>, bool)>> {
        Box::pin(self.resolve_known_file(location))
    }

    async fn resolve_known_file(
        &self,
        location: &Path,
    ) -> object_store::Result<(Arc<KnownFile>, bool)> {
        let known = &self.backend.known;
        let (file, cached) = match known.get(location) {
            Some(file) => (file, true),
            None => {
                let told = self.ask_store(location).await?;
                (known.get(location).unwrap_or(told), false)
            }
        };
        self.backend.sync_retirement(&file).await;
        Ok((file, cached))
    }

    #[cold]
    fn refresh_metadata<'a>(
        &'a self,
        location: &'a Path,
    ) -> BoxFuture<'a, object_store::Result<Arc<KnownFile>>> {
        Box::pin(self.ask_store(location))
    }

    /// The store's own answer, whether or not it is kept.
    async fn ask_store(&self, location: &Path) -> object_store::Result<Arc<KnownFile>> {
        let known = &self.backend.known;
        let before = known.before(location);
        let options = GetOptions::new().with_head(true);
        let head = match self.backend.inner.get_opts(location, options).await {
            Ok(head) => head,
            Err(error) => {
                if matches!(error, object_store::Error::NotFound { .. }) {
                    known.forget_path(location);
                    known.sync_forgets().await;
                }
                return Err(error);
            }
        };
        let file = known.remember_answer(location, &head, &before);
        known.sync_forgets().await;
        Ok(file)
    }

    /// `file` once its attributes are known, with a HEAD if nothing told them yet. The store may
    /// answer with another version.
    async fn with_attributes(&self, file: &Arc<KnownFile>) -> object_store::Result<Arc<KnownFile>> {
        if file.attributes().is_some() {
            return Ok(Arc::clone(file));
        }
        let file = self.backend.known.refreshed(file);
        if file.attributes().is_some() {
            self.backend.sync_retirement(&file).await;
            return Ok(file);
        }
        self.refresh_metadata(&file.meta().location).await
    }

    #[cold]
    fn read_bytes_miss<'a>(
        &'a self,
        location: &'a Path,
        range: Range<u64>,
        ready: Option<Arc<KnownFile>>,
    ) -> BoxFuture<'a, object_store::Result<Bytes>> {
        Box::pin(async move {
            // For a valid range, get_range already checked the ready snapshot for
            // resident bytes. A new snapshot needs its own cache check.
            let checked = ready.is_some();
            let (mut file, cached) = match ready {
                Some(file) => (file, true),
                None => self.resolve_known_file(location).await?,
            };
            let refresh = cached
                && Self::range_crosses_eof(&GetRange::Bounded(range.clone()), file.meta().size);
            if refresh {
                file = self.ask_store(location).await?;
            }
            if file.meta().e_tag.is_some()
                && let Ok(known) = ObjectRead::bounded_bytes_of(range.clone(), file.meta().size)
            {
                let extensions = Extensions::new();
                let reader = ObjectRead::new(&self.backend, &file, &extensions, None);
                let result = if checked && !refresh {
                    reader.read_through_checked(known).await
                } else {
                    reader.read_cached(known).await
                };
                match result {
                    Ok(Some(bytes)) => return Ok(bytes),
                    Ok(None) | Err(object_store::Error::Precondition { .. }) => {}
                    Err(error) => return Err(error),
                }
            }
            self.forward_bytes(location, range).await
        })
    }

    #[cold]
    async fn forward_bytes(
        &self,
        location: &Path,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        let options = GetOptions::new().with_range(Some(range));
        self.forward_checked(location, options, |_| Ok(()))
            .await?
            .bytes()
            .await
    }

    /// Fetches one coalesced span for an untagged object, validating the returned range,
    /// caller-supplied metadata check, and body byte count so `get_ranges` can retry on
    /// `Precondition` against fresh metadata.
    async fn fetch_untagged_span(
        &self,
        location: &Path,
        merged: Range<u64>,
        pinned_version: Option<&str>,
        check_meta: impl FnOnce(&ObjectMeta) -> Result<(), String>,
    ) -> object_store::Result<Bytes> {
        let validate = |answer: &GetResult| {
            let result = if answer.range == merged {
                check_meta(&answer.meta)
            } else {
                Err(format!("expected range {merged:?}, got {:?}", answer.range))
            };
            result.map_err(|reason| object_store::Error::Precondition {
                path: location.to_string(),
                source: reason.into(),
            })
        };
        let mut options = GetOptions::new().with_range(Some(merged.clone()));
        let answer = if let Some(version) = pinned_version {
            options.version = Some(version.to_owned());
            let answer = self.backend.inner.get_opts(location, options).await?;
            validate(&answer)?;
            answer
        } else {
            self.forward_checked(location, options, validate).await?
        };
        let bytes = answer.bytes().await?;
        let expected_len = merged.end - merged.start;
        if bytes.len() as u64 != expected_len {
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: format!(
                    "inner store returned {} bytes for range {merged:?} of {location} (expected {expected_len})",
                    bytes.len()
                )
                .into(),
            });
        }
        Ok(bytes)
    }

    /// `If-Match` on a non-HEAD read is missing on purpose: `get_opts` checks it.
    fn serves(options: &GetOptions) -> bool {
        options.if_none_match.is_none()
            && options.if_modified_since.is_none()
            && options.if_unmodified_since.is_none()
            && !(options.head && (options.if_match.is_some() || options.range.is_some()))
    }

    fn answer(file: &KnownFile, range: Range<u64>, bytes: Bytes) -> GetResult {
        GetResult {
            payload: GetResultPayload::Stream(stream::once(ready(Ok(bytes))).boxed()),
            meta: file.meta().clone(),
            range,
            attributes: file.attributes().cloned().unwrap_or_default(),
            // The cache answers, not a response from the store: nothing to pass on.
            extensions: Extensions::new(),
        }
    }

    const WINDOW: u64 = 32 * BLOCK_SIZE_U64;

    fn stream_file(&self, file: Arc<KnownFile>, extensions: Extensions) -> GetResult {
        let meta = file.meta().clone();
        let attributes = file.attributes().cloned().unwrap_or_default();
        let state = (self.clone(), file, extensions, 0);
        let body = stream::try_unfold(state, |(store, file, extensions, start)| async move {
            let size = file.meta().size;
            if start == size {
                return Ok(None);
            }
            let end = size.min(start.saturating_add(Self::WINDOW));
            store.backend.sync_retirement(&file).await;
            let reader = ObjectRead::new(&store.backend, &file, &extensions, None);
            let bytes = reader.read_pinned(start..end).await?;
            Ok(Some((bytes, (store, file, extensions, end))))
        });
        GetResult {
            payload: GetResultPayload::Stream(body.boxed()),
            range: 0..meta.size,
            meta,
            attributes,
            extensions: Extensions::new(),
        }
    }

    /// The store's answer to a read the cache can't serve: it may find the file changed, so it is
    /// kept, and any body stream error invalidates `KnownFiles` and `PathTable`.
    #[cold]
    fn forward<'a>(
        &'a self,
        location: &'a Path,
        options: GetOptions,
    ) -> BoxFuture<'a, object_store::Result<GetResult>> {
        Box::pin(self.forward_checked(location, options, |_| Ok(())))
    }

    async fn forward_checked(
        &self,
        location: &Path,
        options: GetOptions,
        validate: impl FnOnce(&GetResult) -> object_store::Result<()>,
    ) -> object_store::Result<GetResult> {
        let known = &self.backend.known;
        let before = known.before(location);
        let conditions = options.clone();
        let answer = match self.backend.inner.get_opts(location, options).await {
            Ok(answer) => answer,
            Err(error) => {
                if known.forget_on_error(location, &conditions, &error) {
                    known.sync_forgets().await;
                }
                return Err(error);
            }
        };
        validate(&answer)?;
        if !conditions.head
            && let Some(requested) = &conditions.range
        {
            let expected = ObjectRead::bytes_of(requested, answer.meta.size)?;
            if answer.range != expected {
                return Err(object_store::Error::Generic {
                    store: "t4",
                    source: format!(
                        "inner store response range {:?} did not match requested {:?} (expected {:?}) for {location}",
                        answer.range, requested, expected,
                    )
                    .into(),
                });
            }
        }
        known.remember_answer(location, &answer, &before);
        known.sync_forgets().await;
        Ok(known.observe_answer_stream(location, conditions, answer))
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
            .backend
            .cache
            .is_local_owner()
            .then(|| {
                self.backend
                    .staging
                    .stage_payload(location.as_ref().as_bytes(), &payload)
            })
            .flatten();
        let reservation = self.backend.known.reserve_write(location, staged);
        let update_etag = match &opts.mode {
            // A shared owner can hold a stale version other than the rejected tag.
            PutMode::Update(v) if v.version.is_none() && self.backend.cache.is_local_owner() => {
                KnownFiles::single_etag(v.e_tag.as_deref()).map(str::to_owned)
            }
            _ => None,
        };
        let result = self.backend.inner.put_opts(location, payload, opts).await;
        reservation.complete(result, update_etag.as_deref()).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let upload = self
            .backend
            .inner
            .put_multipart_opts(location, opts)
            .await?;
        let staging = if self.backend.cache.is_local_owner()
            && PathTable::cacheable(location.as_ref().as_bytes(), Some(""), 0).is_ok()
        {
            self.backend.staging.start_multipart()
        } else {
            None
        };
        Ok(Box::new(ForgettingUpload {
            upload,
            known: Arc::clone(&self.backend.known),
            location: location.clone(),
            staging,
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if options.version.is_some() {
            // Of a version named, not of the file as it is: nothing to keep.
            return self.backend.inner.get_opts(location, options).await;
        }
        if !Self::serves(&options) {
            return self.forward(location, options).await;
        }
        if options.head {
            let (file, _) = self.known_file(location).await?;
            let file = self.with_attributes(&file).await?;
            return Ok(Self::answer(&file, 0..file.meta().size, Bytes::new()));
        }
        let (file, is_listed) = if let Some(expected) = options.if_match.as_deref() {
            let Some((file, listed)) = self.backend.known.get_if_match(location, expected) else {
                return self.forward(location, options).await;
            };
            self.backend.sync_retirement(&file).await;
            if listed
                && (file.meta().size == 0
                    || options
                        .range
                        .as_ref()
                        .is_some_and(|range| Self::range_crosses_eof(range, file.meta().size)))
            {
                return self.forward(location, options).await;
            }
            (file, listed)
        } else {
            let (mut file, cached) = self.known_file(location).await?;
            if cached
                && options
                    .range
                    .as_ref()
                    .is_some_and(|range| Self::range_crosses_eof(range, file.meta().size))
            {
                file = self.refresh_metadata(location).await?;
            }
            if file.meta().e_tag.is_none() {
                return self.forward(location, options).await;
            }
            (file, false)
        };
        if options.range.is_none() && file.meta().size > Self::WINDOW {
            if !is_listed {
                let told = self.with_attributes(&file).await?;
                if told.has_bytes_of(file.meta()) {
                    return Ok(self.stream_file(told, options.extensions));
                }
            }
            return self.forward(location, options).await;
        }
        let range = match &options.range {
            Some(range) => match ObjectRead::bytes_of(range, file.meta().size) {
                Ok(range) => range,
                // Store-verified `If-Match` fails against the pinned version's size; unverified
                // `Listed` metadata and unconditional reads fall through to the store so deleted,
                // overwritten, or externally grown objects return the store's true response.
                Err(error) if options.if_match.is_some() && !is_listed => return Err(error),
                Err(_) => return self.forward(location, options).await,
            },
            None => 0..file.meta().size,
        };
        if !is_listed || !range.is_empty() {
            let reader = ObjectRead::new(&self.backend, &file, &options.extensions, None);
            match reader.read_cached(range.clone()).await {
                Ok(Some(bytes)) => {
                    let told = match reader.resolved_file(is_listed) {
                        Some(answer) => {
                            self.backend.sync_retirement(&answer).await;
                            answer
                        }
                        None => self.with_attributes(&file).await?,
                    };
                    if told.has_bytes_of(file.meta()) {
                        return Ok(Self::answer(&told, range, bytes));
                    }
                }
                Ok(None) => {}
                Err(error @ object_store::Error::Precondition { .. })
                    if options.if_match.is_some() =>
                {
                    return Err(error);
                }
                Err(object_store::Error::Precondition { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        self.forward(location, options).await
    }

    /// Merges ranges as the trait's default does, pinned to a single `KnownFile` version so
    /// separate spans never mix bytes across an external overwrite. Single-version pinning
    /// requires the store to return an `e_tag` or `version`; without either, separate spans
    /// check `ObjectMeta` consistency. Retries up to 3 times on `Precondition` before returning
    /// `Precondition` if an object (including an unversioned one) keeps changing.
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        const MAX_ATTEMPTS: usize = 3;
        let (mut file, mut cached) = self.known_file(location).await?;
        for attempt in 0..MAX_ATTEMPTS {
            if cached
                && ranges.iter().any(|range| {
                    Self::range_crosses_eof(&GetRange::Bounded(range.clone()), file.meta().size)
                })
            {
                file = self.refresh_metadata(location).await?;
            }
            cached = false;
            let clamped: Vec<Range<u64>> = ranges
                .iter()
                .map(|range| {
                    ObjectRead::bytes_of(&GetRange::Bounded(range.clone()), file.meta().size)
                })
                .collect::<object_store::Result<_>>()?;
            let result = if file.meta().e_tag.is_some() {
                let extensions = Extensions::new();
                let reader = ObjectRead::new(&self.backend, &file, &extensions, None);
                coalesce_ranges(
                    &clamped,
                    |merged| reader.read_pinned(merged),
                    OBJECT_STORE_COALESCE_DEFAULT,
                )
                .await
            } else if let Some(expected_version) = file.meta().version.as_deref() {
                coalesce_ranges(
                    &clamped,
                    |merged| async move {
                        self.fetch_untagged_span(
                            location,
                            merged,
                            Some(expected_version),
                            |meta| {
                                if meta.version.as_deref() == Some(expected_version) {
                                    Ok(())
                                } else {
                                    Err(format!(
                                        "inner store response mismatched pinned version for {location}: expected version {expected_version:?}, got {:?}",
                                        meta.version
                                    ))
                                }
                            },
                        )
                        .await
                    },
                    OBJECT_STORE_COALESCE_DEFAULT,
                )
                .await
            } else {
                let expected = file.meta();
                coalesce_ranges(
                    &clamped,
                    |merged| {
                        self.fetch_untagged_span(location, merged, None, |meta| {
                            if meta == expected {
                                Ok(())
                            } else {
                                Err("untagged object metadata changed during get_ranges".to_owned())
                            }
                        })
                    },
                    OBJECT_STORE_COALESCE_DEFAULT,
                )
                .await
            };
            match result {
                Ok(result) => return Ok(result),
                Err(object_store::Error::Precondition { .. }) if attempt + 1 < MAX_ATTEMPTS => {
                    file = self.refresh_metadata(location).await?;
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("final attempt returns directly")
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        InFlightDeletes::wrap_stream(&self.backend.known, locations, |locations| {
            self.backend.inner.delete_stream(locations)
        })
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let before = self.backend.known.before_listing();
        self.backend
            .known
            .remembering(before, self.backend.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let before = self.backend.known.before_listing();
        self.backend
            .known
            .remembering(before, self.backend.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let before = self.backend.known.before_listing();
        let listed = self.backend.inner.list_with_delimiter(prefix).await?;
        for meta in &listed.objects {
            self.backend.known.remember_list_result(meta, &before);
        }
        self.backend.known.sync_forgets().await;
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let forget = ForgetOnDrop::new(&self.backend.known, [to]);
        let result = self.backend.inner.copy_opts(from, to, options).await;
        if matches!(result, Err(object_store::Error::NotFound { .. })) {
            self.backend.known.forget_path(from);
        }
        forget.complete_mutation(result).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        let forget = ForgetOnDrop::new(&self.backend.known, [from, to]);
        let result = self.backend.inner.rename_opts(from, to, options).await;
        forget.complete_mutation(result).await
    }
}

struct ForgettingUpload {
    upload: Box<dyn MultipartUpload>,
    known: Arc<KnownFiles>,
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
        let reservation = self.known.reserve_write(&self.location, staged);
        let result = self.upload.complete().await;
        reservation.complete(result, None).await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        if let Some(staging) = self.staging.take() {
            staging.poison();
        }
        self.upload.abort().await
    }
}

enum CachedBlock {
    Hit(Bytes),
    Miss,
    Bypass,
}

impl ObjectBackend {
    #[inline]
    fn needs_retirement_sync(&self, file: &KnownFile) -> bool {
        file.needs_retirement_sync(&self.cache.cache_store)
    }

    #[inline]
    fn cached_block(
        &self,
        file: &KnownFile,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> CachedBlock {
        let meta = file.meta();
        let Some(e_tag) = meta.e_tag.as_deref() else {
            return CachedBlock::Bypass;
        };
        if !file.is_live_verified() && !self.can_read_cache(meta) {
            return CachedBlock::Bypass;
        }
        let Some(cache) = self.local_cache() else {
            return CachedBlock::Miss;
        };
        cache
            .try_read_resident_block(
                meta.location.as_ref().as_bytes(),
                e_tag,
                meta.size,
                range,
                intent,
                Some(file.version_hint()),
            )
            .map_or(CachedBlock::Miss, CachedBlock::Hit)
    }

    #[inline]
    pub(super) async fn sync_retirement(&self, file: &KnownFile) {
        file.sync_retirement(&self.cache.cache_store).await;
    }

    #[inline]
    pub(super) fn direct_local_cache(&self) -> Option<Arc<crate::cache::storage::ObjectCache>> {
        self.cache.direct_local_cache()
    }

    #[inline]
    pub(super) fn local_cache(&self) -> Option<&crate::cache::storage::ObjectCache> {
        self.cache.local_cache()
    }

    pub(super) fn can_read_cache(&self, meta: &ObjectMeta) -> bool {
        self.known.can_read_cache(meta)
    }
}

pub(super) struct ObjectRead<'a> {
    /// The first GET supplies metadata for this read even if the fence rejects it.
    answer: OnceLock<Arc<KnownFile>>,
    store: &'a ObjectBackend,
    file: &'a Arc<KnownFile>,
    extensions: &'a Extensions,
    intent: Option<ReadIntent>,
}

impl<'a> ObjectRead<'a> {
    fn bytes_of(range: &GetRange, file_size: u64) -> object_store::Result<Range<u64>> {
        range
            .as_range(file_size)
            .map_err(|source| object_store::Error::Generic {
                store: "t4",
                source: Box::new(source),
            })
    }

    #[inline]
    pub(super) fn bounded_bytes_of(
        range: Range<u64>,
        file_size: u64,
    ) -> object_store::Result<Range<u64>> {
        if range.start < range.end && range.start < file_size {
            return Ok(range.start..range.end.min(file_size));
        }
        Self::invalid_bounded_range(range, file_size)
    }

    #[cold]
    fn invalid_bounded_range(
        range: Range<u64>,
        file_size: u64,
    ) -> object_store::Result<Range<u64>> {
        Self::bytes_of(&GetRange::Bounded(range), file_size)
    }

    pub(super) fn new(
        store: &'a ObjectBackend,
        file: &'a Arc<KnownFile>,
        extensions: &'a Extensions,
        intent: Option<ReadIntent>,
    ) -> Self {
        Self {
            answer: OnceLock::new(),
            store,
            file,
            extensions,
            intent: intent.or_else(|| extensions.get::<ReadIntent>().copied()),
        }
    }

    async fn read_pinned(&self, range: Range<u64>) -> object_store::Result<Bytes> {
        if let Some(bytes) = self.read_cached(range.clone()).await? {
            return Ok(bytes);
        }
        self.fetch_direct(range).await
    }

    /// `range` through the cache, or `None` if it can't serve the file: without an e_tag,
    /// uncacheable, or bypassed because `KnownFiles` already knows a different version.
    pub(super) async fn read_cached(
        &self,
        range: Range<u64>,
    ) -> object_store::Result<Option<Bytes>> {
        match self
            .store
            .cached_block(self.file, range.clone(), self.intent)
        {
            CachedBlock::Hit(bytes) => Ok(Some(bytes)),
            CachedBlock::Bypass => Ok(None),
            CachedBlock::Miss => self.read_through_checked_miss(range).await,
        }
    }

    #[cold]
    fn read_through_checked_miss(
        &self,
        range: Range<u64>,
    ) -> BoxFuture<'_, object_store::Result<Option<Bytes>>> {
        Box::pin(self.read_through_checked(range))
    }

    /// As `read_cached`, after both `can_read_cache` and its look for a resident block.
    /// Propagates `Precondition` directly.
    pub(super) async fn read_through_checked(
        &self,
        range: Range<u64>,
    ) -> object_store::Result<Option<Bytes>> {
        let meta = self.file.meta();
        let Some(e_tag) = meta.e_tag.as_deref() else {
            return Ok(None);
        };
        let path = meta.location.as_ref().as_bytes();
        self.store
            .cache
            .read_through_slow(self, path, e_tag, meta.size, range, self.intent)
            .await
    }

    #[cold]
    pub(super) async fn fetch_direct(&self, range: Range<u64>) -> object_store::Result<Bytes> {
        self.store.cache.fetch_direct(self, range).await
    }

    /// Returns metadata already resolved by an in-flight GET or `open_listed`, or `None` when the
    /// caller still needs to load object attributes from the store.
    fn resolved_file(self, is_listed: bool) -> Option<Arc<KnownFile>> {
        self.answer.into_inner().or_else(|| {
            // A listed handle must not trigger an extra HEAD for attributes.
            is_listed.then(|| self.store.known.refreshed(self.file))
        })
    }
}

impl RangeReader for ObjectRead<'_> {
    type Error = object_store::Error;
    type Body<'b>
        = ObservedFileStream<'b>
    where
        Self: 'b;

    fn path(&self) -> &str {
        self.file.meta().location.as_ref()
    }

    async fn get(&self, range: Range<u64>) -> object_store::Result<Self::Body<'_>> {
        let known = &self.store.known;
        let meta = self.file.meta();
        let before = known.before_for_file(self.file);
        let mut extensions = self.extensions.clone();
        if let Some(intent) = self.intent {
            extensions.insert(intent);
        }
        let options = GetOptions {
            range: Some(GetRange::Bounded(range.clone())),
            if_match: meta.e_tag.clone(),
            extensions,
            ..Default::default()
        };
        let answer = match self.store.inner.get_opts(&meta.location, options).await {
            Ok(answer) => answer,
            Err(error) => {
                let conditions = GetOptions::new().with_if_match(meta.e_tag.clone());
                if known.forget_on_error(&meta.location, &conditions, &error) {
                    self.file.clear_detached_hint();
                    known.sync_forgets().await;
                }
                return Err(error);
            }
        };
        let snapshot = known.remember_answer(&meta.location, &answer, &before);
        self.file.clear_detached_hint();
        self.store.sync_retirement(&snapshot).await;
        let matches_bytes = snapshot.has_bytes_of(meta);
        if meta.e_tag.is_some() && (!matches_bytes || answer.range != range) {
            let error = object_store::Error::Precondition {
                path: meta.location.to_string(),
                source: format!(
                    "inner store response mismatched pinned version for {}: expected e_tag {:?} size {} range {:?}, got e_tag {:?} size {} range {:?}",
                    meta.location,
                    meta.e_tag,
                    meta.size,
                    range,
                    answer.meta.e_tag,
                    answer.meta.size,
                    answer.range,
                )
                .into(),
            };
            if answer.meta.e_tag != meta.e_tag {
                let conditions = GetOptions::new().with_if_match(meta.e_tag.clone());
                if known.forget_on_error(&meta.location, &conditions, &error) {
                    known.sync_forgets().await;
                }
            }
            return Err(error);
        }
        if matches_bytes {
            let _ = self.answer.set(snapshot);
        }
        Ok(known.observe_file_stream(self.file, answer.into_stream()))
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
}
