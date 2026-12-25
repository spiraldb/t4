use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::{OnceLock, PoisonError, Weak};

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
use super::{Cache, CacheBuilder, FileHandle};
use crate::cache::cache_stores::CacheStore;
use crate::cache::network::RangeReader;
use crate::cache::policy::ReadIntent;
use crate::cache::storage::{PathTable, VersionHint};
use crate::io::sync::{Arc, Mutex};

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
        CacheBuilder::new("T4CachingBuilder", |resources| {
            let known = Arc::new(KnownFiles::new(
                resources.known_files_capacity,
                Arc::downgrade(&resources.cache_store),
            ));
            Self {
                inner: Cache::new(
                    ObjectBackend {
                        inner,
                        known,
                        staging: WriteStagingBudget::new(resources.write_through_limit),
                    },
                    resources.cache_store,
                    resources.network,
                ),
            }
        })
        .with_write_through_limit(0)
    }

    /// Opens the file at `location`, with a HEAD only if no list or read through the cache saw it.
    pub async fn open(&self, location: &Path) -> object_store::Result<FileHandle> {
        let file = self.known_file(location).await?;
        Ok(FileHandle::new(self.clone(), file))
    }

    /// Opens the file `listed` names without a `HEAD`. If the cache holds metadata the store
    /// returned for this path, the handle uses that metadata. Otherwise it uses `listed`.
    /// (`open`, `head`, and an unconditional `get` ask the store when the cache holds none.)
    ///
    /// Without an `e_tag`, reads bypass the cache and send range `GET`s with no condition,
    /// because the object can change between them.
    ///
    /// A write through this [`T4Caching`] makes it stop trusting older `listed` metadata for
    /// that path. That memory lasts only as long as this instance: a restart or another
    /// instance does not have it.
    ///
    /// A `get_opts` with `If-Match` that the cache serves returns the object's [`Attributes`]
    /// if an earlier `GET` or `HEAD` returned them, and empty attributes otherwise. It asks
    /// the store for attributes only if a list through the cache named the file.
    pub fn open_listed(&self, listed: ObjectMeta) -> FileHandle {
        let listed = Arc::new(KnownFile::from(listed));
        let file = self.inner.backend.known.remember_listed(listed);
        FileHandle::new(self.clone(), file)
    }

    /// Reads `range` of `location`, without fetching [`Attributes`] that `get_range` discards
    /// (avoiding the extra `HEAD` that [`object_store::ObjectStoreExt::get_range`] incurs via
    /// [`ObjectStore::get_opts`] when metadata came from a listing).
    pub async fn get_range(
        &self,
        location: &Path,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        self.read_bytes(location, range).await
    }

    /// The size of the version of `location` the cache holds, asking the inner store nothing: a
    /// file changed since the cache read it answers the old version's size.
    pub async fn known_size(&self, location: &Path) -> Option<u64> {
        self.inner
            .cache_store
            .known_size(location.as_ref().as_bytes())
            .await
    }

    /// Drains pending disk writes, closes disk allocation, and flushes the persistence log.
    ///
    /// In simulation mode this performs a clean shutdown, unlike `Drop` or
    /// `Simulation::crash_process`. In multiprocess shared mode, only the owner can shut down
    /// the disk tier; clients return [`crate::Error::InvalidArgument`].
    pub async fn shutdown(&self) -> crate::Result<()> {
        self.inner.shutdown().await
    }

    #[inline]
    pub(super) fn can_probe_local_cache_directly(&self) -> bool {
        self.inner.cache_store.is_local_owner()
    }

    pub(super) fn can_read_cache(&self, meta: &ObjectMeta) -> bool {
        self.inner.backend.known.can_read_cache(meta)
    }

    #[inline]
    pub(super) fn try_read_memory_cached(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        hint: &VersionHint,
    ) -> Option<Bytes> {
        self.inner
            .cache_store
            .try_read_memory(path, e_tag, size, range, hint)
    }

    #[inline]
    pub(super) fn try_read_resident_block(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        hint: &VersionHint,
    ) -> Option<Bytes> {
        self.inner
            .try_read_resident_block(path, e_tag, size, range, intent, hint)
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

    #[cfg(feature = "__fuzz")]
    #[doc(hidden)]
    pub fn wait_until_at_rest(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Vec<(crate::cache::policy::Tier, crate::cache::ChunkId)>, String> {
        self.inner.wait_until_at_rest(timeout)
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

    #[cfg(all(unix, test, feature = "shuttle"))]
    pub(super) fn unconfirmed_client_retirements(&self) -> usize {
        self.inner.cache_store.unconfirmed_retirements()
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

    fn range_crosses_eof(range: &GetRange, size: u64) -> bool {
        match range {
            GetRange::Bounded(r) => r.start < r.end && (r.start >= size || r.end > size),
            GetRange::Offset(off) => *off >= size,
            GetRange::Suffix(_) => false,
        }
    }

    async fn known_file(&self, location: &Path) -> object_store::Result<Arc<KnownFile>> {
        self.known_file_tracked(location)
            .await
            .map(|(file, _)| file)
    }

    async fn known_file_tracked(
        &self,
        location: &Path,
    ) -> object_store::Result<(Arc<KnownFile>, bool)> {
        let known = &self.inner.backend.known;
        if let Some(file) = known.get(location) {
            return Ok((file, true));
        }
        let told = self.ask_store(location).await?;
        Ok((known.get(location).unwrap_or(told), false))
    }

    /// The store's own answer, whether or not it is kept.
    async fn ask_store(&self, location: &Path) -> object_store::Result<Arc<KnownFile>> {
        let known = &self.inner.backend.known;
        let before = known.before(location);
        let options = GetOptions::new().with_head(true);
        let head = match self.inner.backend.inner.get_opts(location, options).await {
            Ok(head) => head,
            Err(error) => {
                if matches!(error, object_store::Error::NotFound { .. }) {
                    known.forget_path(location);
                    known.sync_forgets().await;
                }
                return Err(error);
            }
        };
        let told = Arc::new(KnownFile::told_by(location, &head));
        known.remember(&told, &before);
        Ok(told)
    }

    /// `file` once its attributes are known, with a HEAD if nothing told them yet. The store may
    /// answer with another version.
    async fn with_attributes(&self, file: &Arc<KnownFile>) -> object_store::Result<Arc<KnownFile>> {
        let known = &self.inner.backend.known;
        let file = known.refreshed(file);
        if file.attributes().is_some() {
            return Ok(file);
        }
        self.ask_store(&file.meta().location).await
    }

    /// As `get_range` reads, without fetching attributes that `get_range` discards.
    async fn read_bytes(&self, location: &Path, range: Range<u64>) -> object_store::Result<Bytes> {
        let (mut file, cached) = self.known_file_tracked(location).await?;
        if cached
            && range.start < range.end
            && (range.start >= file.meta().size || range.end > file.meta().size)
        {
            file = self.ask_store(location).await?;
        }
        if file.meta().e_tag.is_some()
            && let Ok(known) = Self::bounded_bytes_of(range.clone(), file.meta().size)
        {
            let extensions = Extensions::new();
            let reader = ObjectRead::new(self, &file, &extensions);
            match reader.read_cached(known).await {
                Ok(Some(bytes)) => return Ok(bytes),
                Ok(None) | Err(object_store::Error::Precondition { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        let options = GetOptions::new().with_range(Some(range));
        self.forward(location, options).await?.bytes().await
    }

    /// Reads `range` strictly pinned to `file`'s `(e_tag, size)`: returns `Err(Precondition)` if
    /// the object changed rather than falling back unconditionally.
    async fn read_bytes_pinned(
        &self,
        file: &Arc<KnownFile>,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        let known = Self::bytes_of(&GetRange::Bounded(range), file.meta().size)?;
        let extensions = Extensions::new();
        let reader = ObjectRead::new(self, file, &extensions);
        if let Some(bytes) = reader.read_cached(known.clone()).await? {
            return Ok(bytes);
        }
        let body = reader.get(known.clone()).await?;
        reader.collect_range(body, known).await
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
        let answer = if let Some(version) = pinned_version {
            let options = GetOptions {
                version: Some(version.to_owned()),
                range: Some(GetRange::Bounded(merged.clone())),
                ..Default::default()
            };
            // Call the inner store directly so named-version reads never overwrite
            // current `KnownFiles` metadata or trigger `forget_not_found`.
            self.inner.backend.inner.get_opts(location, options).await?
        } else {
            let options = GetOptions::new().with_range(Some(merged.clone()));
            self.forward(location, options).await?
        };
        if answer.range != merged {
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: format!(
                    "inner store returned range {:?} for {location} (expected {merged:?})",
                    answer.range
                )
                .into(),
            });
        }
        if let Err(reason) = check_meta(&answer.meta) {
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: reason.into(),
            });
        }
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

    /// The store's answer to a read the cache can't serve: it may find the file changed, so it is
    /// kept, and any body stream error invalidates `KnownFiles` and `PathTable`.
    async fn forward(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let known = &self.inner.backend.known;
        let before = known.before(location);
        let conditions = options.clone();
        let answer = match self.inner.backend.inner.get_opts(location, options).await {
            Ok(answer) => answer,
            Err(error) => {
                if known.forget_on_error(location, &conditions, &error) {
                    known.sync_forgets().await;
                }
                return Err(error);
            }
        };
        if !conditions.head
            && let Some(requested) = &conditions.range
        {
            let expected = Self::bytes_of(requested, answer.meta.size)?;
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
            .inner
            .cache_store
            .is_local_owner()
            .then(|| {
                self.inner
                    .backend
                    .staging
                    .stage_payload(location.as_ref().as_bytes(), &payload)
            })
            .flatten();
        let admission = staged
            .is_some()
            .then(|| self.inner.backend.known.begin_write_admission(location));
        let update_etag = match &opts.mode {
            // A shared owner can hold a stale version other than the rejected tag.
            PutMode::Update(v)
                if v.version.is_none() && self.inner.cache_store.is_local_owner() =>
            {
                KnownFiles::single_etag(v.e_tag.as_deref()).map(str::to_owned)
            }
            _ => None,
        };
        let mut forget = ForgetOnDrop::new(&self.inner.backend.known, [location]);
        let result = self
            .inner
            .backend
            .inner
            .put_opts(location, payload, opts)
            .await;
        match &result {
            Ok(_) => {}
            Err(object_store::Error::AlreadyExists { .. }) => forget.keep_path_table(),
            Err(object_store::Error::Precondition { .. }) => {
                if let Some(ref tag) = update_etag {
                    forget.retire_only_etag(tag);
                }
            }
            Err(_) => {}
        }
        let cache_store = staged
            .is_some()
            .then(|| Arc::clone(&self.inner.cache_store));
        forget
            .complete_staged_write(result, staged, cache_store, admission)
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
        let staging = if self.inner.cache_store.is_local_owner()
            && PathTable::cacheable(location.as_ref().as_bytes(), Some(""), 0).is_ok()
        {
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
        if options.version.is_some() {
            // Of a version named, not of the file as it is: nothing to keep.
            return self.inner.backend.inner.get_opts(location, options).await;
        }
        if !Self::serves(&options) {
            return self.forward(location, options).await;
        }
        if options.head {
            let file = self.known_file(location).await?;
            let file = self.with_attributes(&file).await?;
            return Ok(Self::answer(&file, 0..file.meta().size, Bytes::new()));
        }
        let (file, is_listed) = if let Some(expected) = options.if_match.as_deref() {
            match self.inner.backend.known.get_if_match(location, expected) {
                Some((file, false)) => (file, false),
                Some((file, true))
                    if file.meta().size > 0
                        && !options.range.as_ref().is_some_and(|range| {
                            Self::range_crosses_eof(range, file.meta().size)
                        }) =>
                {
                    (file, true)
                }
                Some((_, true)) | None => {
                    return self.forward(location, options).await;
                }
            }
        } else {
            let (mut file, cached) = self.known_file_tracked(location).await?;
            if cached
                && options
                    .range
                    .as_ref()
                    .is_some_and(|range| Self::range_crosses_eof(range, file.meta().size))
            {
                file = self.ask_store(location).await?;
            }
            if file.meta().e_tag.is_none() {
                return self.forward(location, options).await;
            }
            (file, false)
        };
        let range = match &options.range {
            Some(range) => match Self::bytes_of(range, file.meta().size) {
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
            let fence_rejected_answer = OnceLock::new();
            let reader = ObjectRead::new(self, &file, &options.extensions)
                .with_fence_rejected_answer(&fence_rejected_answer);
            match reader.read_cached(range.clone()).await {
                Ok(Some(bytes)) => {
                    let told = if let Some(answer) = fence_rejected_answer.into_inner() {
                        answer
                    } else if is_listed {
                        // Its caller opened it to ask the store nothing (`open_listed`).
                        self.inner.backend.known.refreshed(&file)
                    } else {
                        self.with_attributes(&file).await?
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
        let (mut file, mut cached) = self.known_file_tracked(location).await?;
        for attempt in 0..MAX_ATTEMPTS {
            if cached
                && ranges.iter().any(|range| {
                    Self::range_crosses_eof(&GetRange::Bounded(range.clone()), file.meta().size)
                })
            {
                file = self.ask_store(location).await?;
            }
            cached = false;
            let clamped: Vec<Range<u64>> = ranges
                .iter()
                .map(|range| Self::bytes_of(&GetRange::Bounded(range.clone()), file.meta().size))
                .collect::<object_store::Result<_>>()?;
            let result = if file.meta().e_tag.is_some() {
                let pinned = Arc::clone(&file);
                coalesce_ranges(
                    &clamped,
                    |merged| {
                        let pinned = Arc::clone(&pinned);
                        async move { self.read_bytes_pinned(&pinned, merged).await }
                    },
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
                let expected_size = file.meta().size;
                let observed: Mutex<Option<ObjectMeta>> = Mutex::new(None);
                coalesce_ranges(
                    &clamped,
                    |merged| {
                        let observed = &observed;
                        async move {
                            self.fetch_untagged_span(location, merged, None, |meta| {
                                if meta.size != expected_size {
                                    return Err(
                                        "untagged object size changed during get_ranges".to_owned()
                                    );
                                }
                                let mut guard =
                                    observed.lock().unwrap_or_else(PoisonError::into_inner);
                                match guard.as_ref() {
                                    Some(first) if *first != *meta => Err(
                                        "untagged object metadata changed across get_ranges spans"
                                            .to_owned(),
                                    ),
                                    Some(_) => Ok(()),
                                    None => {
                                        *guard = Some(meta.clone());
                                        Ok(())
                                    }
                                }
                            })
                            .await
                        }
                    },
                    OBJECT_STORE_COALESCE_DEFAULT,
                )
                .await
            };
            match result {
                Ok(result) => return Ok(result),
                Err(object_store::Error::Precondition { .. }) if attempt + 1 < MAX_ATTEMPTS => {
                    file = self.ask_store(location).await?;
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
        InFlightDeletes::wrap_stream(&self.inner.backend.known, locations, |locations| {
            self.inner.backend.inner.delete_stream(locations)
        })
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let before = self.inner.backend.known.before_listing();
        self.inner
            .backend
            .known
            .remembering(before, self.inner.backend.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let before = self.inner.backend.known.before_listing();
        self.inner.backend.known.remembering(
            before,
            self.inner.backend.inner.list_with_offset(prefix, offset),
        )
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let before = self.inner.backend.known.before_listing();
        let listed = self.inner.backend.inner.list_with_delimiter(prefix).await?;
        for meta in &listed.objects {
            let told = Arc::new(KnownFile::from(meta.clone()));
            self.inner.backend.known.remember(&told, &before);
        }
        self.inner.backend.known.sync_forgets().await;
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let forget = ForgetOnDrop::new(&self.inner.backend.known, [to]);
        let result = self.inner.backend.inner.copy_opts(from, to, options).await;
        if matches!(result, Err(object_store::Error::NotFound { .. })) {
            self.inner.backend.known.forget_path(from);
        }
        forget.complete_mutation(result).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        let forget = ForgetOnDrop::new(&self.inner.backend.known, [from, to]);
        let result = self
            .inner
            .backend
            .inner
            .rename_opts(from, to, options)
            .await;
        forget.complete_mutation(result).await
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
        let cache_store = self.cache_store.take().and_then(|store| store.upgrade());
        let admission = staged
            .is_some()
            .then(|| self.known.begin_write_admission(&self.location));
        let mut forget = ForgetOnDrop::new(&self.known, [&self.location]);
        let result = self.upload.complete().await;
        if matches!(&result, Err(object_store::Error::AlreadyExists { .. })) {
            forget.keep_path_table();
        }
        forget
            .complete_staged_write(result, staged, cache_store, admission)
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.cache_store = None;
        if let Some(staging) = self.staging.take() {
            staging.poison();
        }
        self.upload.abort().await
    }
}

pub(super) struct ObjectRead<'a> {
    /// Only the current `get_opts` call can use an answer that the observation fence rejected.
    fence_rejected_answer: Option<&'a OnceLock<Arc<KnownFile>>>,
    cache: &'a T4Caching,
    file: &'a Arc<KnownFile>,
    extensions: &'a Extensions,
}

impl<'a> ObjectRead<'a> {
    pub(super) fn new(
        cache: &'a T4Caching,
        file: &'a Arc<KnownFile>,
        extensions: &'a Extensions,
    ) -> Self {
        Self {
            fence_rejected_answer: None,
            cache,
            file,
            extensions,
        }
    }

    fn with_fence_rejected_answer(mut self, slot: &'a OnceLock<Arc<KnownFile>>) -> Self {
        self.fence_rejected_answer = Some(slot);
        self
    }

    /// `range` through the cache, or `None` if it can't serve the file: without an e_tag,
    /// uncacheable, or bypassed because `KnownFiles` already knows a different version.
    pub(super) async fn read_cached(
        &self,
        range: Range<u64>,
    ) -> object_store::Result<Option<Bytes>> {
        let meta = self.file.meta();
        if !self.file.is_live_verified() && !self.cache.can_read_cache(meta) {
            return Ok(None);
        }
        let Some(e_tag) = meta.e_tag.as_deref() else {
            return Ok(None);
        };
        let path = meta.location.as_ref().as_bytes();
        let intent = self.extensions.get::<ReadIntent>().copied();
        let resident = self.cache.try_read_resident_block(
            path,
            e_tag,
            meta.size,
            range.clone(),
            intent,
            self.file.version_hint(),
        );
        if resident.is_some() {
            return Ok(resident);
        }
        self.read_through_checked_miss(range, intent).await
    }

    #[cold]
    fn read_through_checked_miss(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> BoxFuture<'_, object_store::Result<Option<Bytes>>> {
        Box::pin(self.read_through_checked(range, intent))
    }

    /// As `read_cached`, after both `can_read_cache` and its look for a resident block.
    /// Propagates `Precondition` directly.
    pub(super) async fn read_through_checked(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Option<Bytes>> {
        let meta = self.file.meta();
        let Some(e_tag) = meta.e_tag.as_deref() else {
            return Ok(None);
        };
        let path = meta.location.as_ref().as_bytes();
        self.cache
            .read_through_slow(self, path, e_tag, meta.size, range, intent)
            .await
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
        let known = &self.cache.inner.backend.known;
        let meta = self.file.meta();
        let before = known.before_for_file(self.file);
        let options = GetOptions {
            range: Some(GetRange::Bounded(range.clone())),
            if_match: meta.e_tag.clone(),
            extensions: self.extensions.clone(),
            ..Default::default()
        };
        let answer = match self
            .cache
            .inner
            .backend
            .inner
            .get_opts(&meta.location, options)
            .await
        {
            Ok(answer) => answer,
            Err(error) => {
                let conditions = GetOptions::new().with_if_match(meta.e_tag.clone());
                if known.forget_on_error(&meta.location, &conditions, &error) {
                    known.sync_forgets().await;
                }
                return Err(error);
            }
        };
        let accepted = known.remember_answer(&meta.location, &answer, &before);
        let matches_bytes = KnownFile::answer_has_bytes_of(&answer, meta);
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
            let conditions = GetOptions::new().with_if_match(meta.e_tag.clone());
            if known.forget_on_error(&meta.location, &conditions, &error) {
                known.sync_forgets().await;
            }
            return Err(error);
        }
        if matches_bytes {
            if accepted {
                self.file.record_later_answer(&answer);
            } else if let Some(slot) = self.fence_rejected_answer {
                slot.get_or_init(|| Arc::new(KnownFile::told_by(&meta.location, &answer)));
            }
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
