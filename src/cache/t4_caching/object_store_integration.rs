use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::mem::discriminant;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::{OnceLock, PoisonError, Weak};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::{BoxFuture, ready};
use futures_util::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, Extensions, GetOptions, GetRange, GetResult, GetResultPayload,
    ListResult, MultipartUpload, OBJECT_STORE_COALESCE_DEFAULT, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, UploadPart,
    coalesce_ranges,
};

use super::write_staging::{MultipartStaging, WriteStagingBudget};
use super::{Cache, CacheBuilder, FileHandle};
use crate::cache::bounded_path_map::ObservedPathMap;
use crate::cache::cache_stores::CacheStore;
use crate::cache::network::RangeReader;
use crate::cache::policy::ReadIntent;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::{FileVersion, PathRetirement, PathTable};
use crate::io::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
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

    #[inline]
    pub(super) fn can_probe_local_cache_directly(&self) -> bool {
        self.inner.cache_store.is_local_owner() && !self.inner.backend.known.has_client_unverified()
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
    ) -> Option<Bytes> {
        self.inner
            .cache_store
            .try_read_memory(path, e_tag, size, range)
    }

    #[inline]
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
        let before = known.before(location, self.inner.cache_store.next_version_id());
        let options = GetOptions::new().with_head(true);
        let head = self
            .inner
            .backend
            .inner
            .get_opts(location, options)
            .await
            .inspect_err(|error| {
                if matches!(error, object_store::Error::NotFound { .. }) {
                    known.forget_not_found(location, Some(&before));
                }
            })?;
        let told = Arc::new(KnownFile::told_by(location, &head));
        known.remember(&told, &before);
        Ok(told)
    }

    /// `file` once its attributes are known, with a HEAD if nothing told them yet. The store may
    /// answer with another version.
    async fn with_attributes(&self, file: &Arc<KnownFile>) -> object_store::Result<Arc<KnownFile>> {
        let known = &self.inner.backend.known;
        let file = known.refreshed(file);
        if file.attributes.is_some() {
            return Ok(file);
        }
        self.ask_store(&file.meta.location).await
    }

    /// As `get_range` reads, without fetching attributes that `get_range` discards.
    async fn read_bytes(&self, location: &Path, range: Range<u64>) -> object_store::Result<Bytes> {
        let (mut file, cached) = self.known_file_tracked(location).await?;
        if cached
            && range.start < range.end
            && (range.start >= file.meta.size || range.end > file.meta.size)
        {
            file = self.ask_store(location).await?;
        }
        if file.meta.e_tag.is_some()
            && let Ok(known) = Self::bounded_bytes_of(range.clone(), file.meta.size)
        {
            let reader = ObjectRead {
                cache: self,
                file: &file,
                extensions: &Extensions::new(),
            };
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
        let known = Self::bytes_of(&GetRange::Bounded(range), file.meta.size)?;
        let extensions = Extensions::new();
        let reader = ObjectRead {
            cache: self,
            file,
            extensions: &extensions,
        };
        if let Some(bytes) = reader.read_cached(known.clone()).await? {
            return Ok(bytes);
        }
        let body = reader.get(known.clone()).await?;
        ReadOutput::collect_range(&reader, body, known).await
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
            meta: file.meta.clone(),
            range,
            attributes: file.attributes.clone().unwrap_or_default(),
            // The cache answers, not a response from the store: nothing to pass on.
            extensions: Extensions::new(),
        }
    }

    /// The store's answer to a read the cache can't serve: it may find the file changed, so it is
    /// kept.
    async fn forward(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let known = &self.inner.backend.known;
        let before = known.before(location, self.inner.cache_store.next_version_id());
        let conditions = options.clone();
        let answer = self.inner.backend.inner.get_opts(location, options).await;
        let answer = answer.inspect_err(|error| {
            known.forget_on_error(location, &conditions, error, Some(&before));
        })?;
        known.remember_answer(location, &answer, &before);
        Ok(answer)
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
        let mut admission = staged
            .is_some()
            .then(|| self.inner.backend.known.begin_write_admission(location));
        let update_etag = match &opts.mode {
            PutMode::Update(v) if v.version.is_none() => {
                KnownFiles::single_etag(v.e_tag.as_deref()).map(str::to_owned)
            }
            _ => None,
        };
        let mut forget = ForgetOnDrop::new(
            &self.inner.backend.known,
            [location],
            admission.as_ref().map(WriteAdmissionGuard::ticket),
        );
        let result = self
            .inner
            .backend
            .inner
            .put_opts(location, payload, opts)
            .await;
        match &result {
            Ok(_) => forget.mark_created(location),
            Err(object_store::Error::AlreadyExists { .. }) => forget.keep_path_table(),
            Err(object_store::Error::Precondition { .. }) => {
                if let Some(ref tag) = update_etag {
                    forget.retire_only_etag(tag);
                }
            }
            Err(_) => {}
        }
        // Invalidate KnownFiles (and PathTable unless AlreadyExists, or narrowed to the rejected
        // ETag on single-tag PutMode::Update Precondition) before checking `result?` or awaiting
        // `admit_written`: cancellation during `admit_written` must never leave stale metadata
        // behind, and failed writes still drop any cached metadata conservatively.
        if let (Ok(put_result), Some(staged), Some(admission)) =
            (&result, staged.as_ref(), admission.as_mut())
            && let Some(e_tag) = put_result.e_tag.as_deref()
        {
            let version = forget.finish_write_admission(
                &self.inner.cache_store,
                admission,
                e_tag,
                staged.total_bytes(),
            );
            let put_result = result?;
            if let Some(version) = version {
                self.inner
                    .cache_store
                    .admit_written_version(location.as_ref().as_bytes(), version, staged.pieces())
                    .await;
            }
            return Ok(put_result);
        }
        drop(forget);
        result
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
            return Ok(Self::answer(&file, 0..file.meta.size, Bytes::new()));
        }
        let (file, is_listed) = if let Some(expected) = options.if_match.as_deref() {
            match self.inner.backend.known.get_if_match(location, expected) {
                Some((file, false)) => (file, false),
                Some((file, true))
                    if file.meta.size > 0
                        && !options.range.as_ref().is_some_and(|range| {
                            Self::range_crosses_eof(range, file.meta.size)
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
                    .is_some_and(|range| Self::range_crosses_eof(range, file.meta.size))
            {
                file = self.ask_store(location).await?;
            }
            if file.meta.e_tag.is_none() {
                return self.forward(location, options).await;
            }
            (file, false)
        };
        let range = match &options.range {
            Some(range) => match Self::bytes_of(range, file.meta.size) {
                Ok(range) => range,
                // Store-verified `If-Match` fails against the pinned version's size; unverified
                // `Listed` metadata and unconditional reads fall through to the store so deleted,
                // overwritten, or externally grown objects return the store's true response.
                Err(error) if options.if_match.is_some() && !is_listed => return Err(error),
                Err(_) => return self.forward(location, options).await,
            },
            None => 0..file.meta.size,
        };
        if !is_listed || !range.is_empty() {
            let reader = ObjectRead {
                cache: self,
                file: &file,
                extensions: &options.extensions,
            };
            match reader.read_cached(range.clone()).await {
                Ok(Some(bytes)) => {
                    let told = if is_listed {
                        // Its caller opened it to ask the store nothing (`open_listed`).
                        self.inner.backend.known.refreshed(&file)
                    } else {
                        self.with_attributes(&file).await?
                    };
                    if told.has_bytes_of(&file.meta) {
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
                    Self::range_crosses_eof(&GetRange::Bounded(range.clone()), file.meta.size)
                })
            {
                file = self.ask_store(location).await?;
            }
            cached = false;
            let clamped: Vec<Range<u64>> = ranges
                .iter()
                .map(|range| Self::bytes_of(&GetRange::Bounded(range.clone()), file.meta.size))
                .collect::<object_store::Result<_>>()?;
            let result = if file.meta.e_tag.is_some() {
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
            } else if let Some(expected_version) = file.meta.version.as_deref() {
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
                let expected_size = file.meta.size;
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
        let in_flight = Arc::new(InFlightDeletes::new(&self.inner.backend.known));
        let taken = Arc::clone(&in_flight);
        let locations = locations
            .inspect(move |location| match location {
                Ok(path) => taken.started(path),
                Err(_) => taken.failed(),
            })
            .boxed();
        let output = DeleteOutputGuard(in_flight);
        self.inner
            .backend
            .inner
            .delete_stream(locations)
            .map(move |deleted| {
                match &deleted {
                    Ok(path) => output.0.completed(path),
                    Err(_) => output.0.failed(),
                }
                deleted
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let before = self
            .inner
            .backend
            .known
            .before_listing(self.inner.cache_store.next_version_id());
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
        let before = self
            .inner
            .backend
            .known
            .before_listing(self.inner.cache_store.next_version_id());
        self.inner.backend.known.remembering(
            before,
            self.inner.backend.inner.list_with_offset(prefix, offset),
        )
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let before = self
            .inner
            .backend
            .known
            .before_listing(self.inner.cache_store.next_version_id());
        let listed = self.inner.backend.inner.list_with_delimiter(prefix).await?;
        for meta in &listed.objects {
            let told = Arc::new(KnownFile::from(meta.clone()));
            self.inner.backend.known.remember(&told, &before);
        }
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let mut forget = ForgetOnDrop::new(&self.inner.backend.known, [to], None);
        let result = self.inner.backend.inner.copy_opts(from, to, options).await;
        if result.is_ok() {
            forget.mark_created(to);
        } else if matches!(&result, Err(object_store::Error::AlreadyExists { .. })) {
            forget.keep_path_table();
        }
        result
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        let mut forget = ForgetOnDrop::new(&self.inner.backend.known, [from, to], None);
        let result = self
            .inner
            .backend
            .inner
            .rename_opts(from, to, options)
            .await;
        if result.is_ok() {
            forget.mark_created(to);
        } else if matches!(&result, Err(object_store::Error::AlreadyExists { .. })) {
            forget.keep_path_table();
        }
        result
    }
}

/// Forgets on drop, not on success: a write given up on may have landed all the same.
struct ForgetOnDrop<'a, const N: usize> {
    known: &'a KnownFiles,
    paths: [&'a Path; N],
    retirement: Option<PathRetirement<'a>>,
    admission_ticket: Option<u64>,
    created_path: Option<&'a Path>,
    disarmed: bool,
}

impl<'a, const N: usize> ForgetOnDrop<'a, N> {
    fn new(known: &'a KnownFiles, paths: [&'a Path; N], admission_ticket: Option<u64>) -> Self {
        Self {
            known,
            paths,
            retirement: Some(PathRetirement::All),
            admission_ticket,
            created_path: None,
            disarmed: false,
        }
    }

    fn keep_path_table(&mut self) {
        self.retirement = None;
    }

    fn retire_only_etag(&mut self, e_tag: &'a str) {
        self.retirement = Some(PathRetirement::OnlyETag(e_tag));
    }

    fn mark_created(&mut self, path: &'a Path) {
        self.created_path = Some(path);
    }
}

impl<'a> ForgetOnDrop<'a, 1> {
    fn finish_write_admission(
        mut self,
        cache_store: &Arc<dyn CacheStore>,
        admission: &mut WriteAdmissionGuard<'_>,
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        self.disarmed = true;
        let ticket = admission.disarm();
        self.known
            .finish_write_admission(self.paths[0], cache_store, ticket, e_tag, size)
    }
}

impl<const N: usize> Drop for ForgetOnDrop<'_, N> {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        for path in self.paths {
            let created = self.created_path == Some(path);
            self.known.forget_write_with_ticket(
                path,
                self.retirement,
                self.admission_ticket,
                created,
            );
        }
    }
}

/// Fences a write-through admission against concurrent or subsequent local mutations on the
/// same path (or a global `clear_all`), publishing the `FileVersion` in `PathTable` atomically
/// under `KnownFiles::writes` only while the ticket is current so a delayed write-through can
/// never resurrect a deleted or overwritten version in `PathTable`.
struct WriteAdmissionGuard<'a> {
    known: &'a KnownFiles,
    key: &'a [u8],
    ticket: u64,
    active: bool,
}

impl WriteAdmissionGuard<'_> {
    fn ticket(&self) -> u64 {
        self.ticket
    }

    fn disarm(&mut self) -> u64 {
        debug_assert!(self.active, "WriteAdmissionGuard disarmed twice");
        self.active = false;
        self.ticket
    }
}

impl Drop for WriteAdmissionGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.known.active_admissions.fetch_sub(1, Ordering::AcqRel);
        let mut writes = self.known.lock_writes();
        if let Some(track) = writes.in_flight_admissions.get_mut(self.key) {
            track.active -= 1;
            if track.active == 0 {
                writes.in_flight_admissions.remove(self.key);
            }
        }
    }
}

/// Bounds in-flight `delete_stream` path tracking while forgetting paths on start, completion,
/// mid-stream error, or early stream drop.
///
/// Lock order: `state` -> `KnownFiles::writes` -> `PersistenceLog::append` ->
/// `PathTable::provisional` -> `BoundedPathMap::eviction`.
struct InFlightDeletes {
    known: Arc<KnownFiles>,
    state: Mutex<InFlightDeleteState>,
}

#[derive(Default)]
struct InFlightDeleteState {
    paths: HashMap<Path, usize>,
    pending: usize,
    overflowed: bool,
}

impl InFlightDeletes {
    const MAX_IN_FLIGHT: usize = 4_096;

    fn new(known: &Arc<KnownFiles>) -> Self {
        Self {
            known: Arc::clone(known),
            state: Mutex::new(InFlightDeleteState::default()),
        }
    }

    fn started(&self, path: &Path) {
        let mut state = self.lock_state();
        state.pending += 1;
        if !state.overflowed {
            if let Some(count) = state.paths.get_mut(path) {
                *count += 1;
            } else if state.paths.len() < Self::MAX_IN_FLIGHT {
                state.paths.insert(path.clone(), 1);
            } else {
                state.paths.clear();
                state.paths.shrink_to_fit();
                state.overflowed = true;
            }
        }
        self.known.forget_write(path, true);
    }

    fn completed(&self, path: &Path) {
        let mut state = self.lock_state();
        state.pending = state.pending.saturating_sub(1);
        if let Some(count) = state.paths.get_mut(path) {
            if *count > 1 {
                *count -= 1;
            } else {
                state.paths.remove(path);
            }
        }
        if state.paths.is_empty() && state.paths.capacity() > 64 {
            state.paths.shrink_to_fit();
        }
        if state.pending == 0 {
            state.overflowed = false;
        }
        self.known.forget_write(path, true);
    }

    fn failed(&self) {
        let state = self.lock_state();
        if state.pending == 0 {
            return;
        }
        self.known
            .forget_in_flight(state.overflowed, state.paths.keys());
    }

    fn lock_state(&self) -> MutexGuard<'_, InFlightDeleteState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for InFlightDeletes {
    fn drop(&mut self) {
        self.failed();
    }
}

/// Invalidates outstanding in-flight deletes as soon as the caller drops the output stream, even
/// if the inner store retains the input stream on a background task.
struct DeleteOutputGuard(Arc<InFlightDeletes>);

impl Drop for DeleteOutputGuard {
    fn drop(&mut self) {
        self.0.failed();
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
        let mut admission = staged
            .is_some()
            .then(|| self.known.begin_write_admission(&self.location));
        let mut forget = ForgetOnDrop::new(
            &self.known,
            [&self.location],
            admission.as_ref().map(WriteAdmissionGuard::ticket),
        );
        let result = self.upload.complete().await;
        if result.is_ok() {
            forget.mark_created(&self.location);
        } else if matches!(&result, Err(object_store::Error::AlreadyExists { .. })) {
            forget.keep_path_table();
        }
        // Invalidate KnownFiles before checking `result?` or awaiting `admit_written`.
        if let (Ok(put_result), Some(staged), Some(cache_store), Some(admission)) = (
            &result,
            staged.as_ref(),
            cache_store.and_then(|store| store.upgrade()),
            admission.as_mut(),
        ) && let Some(e_tag) = put_result.e_tag.as_deref()
        {
            let version =
                forget.finish_write_admission(&cache_store, admission, e_tag, staged.total_bytes());
            let put_result = result?;
            if let Some(version) = version {
                cache_store
                    .admit_written_version(
                        self.location.as_ref().as_bytes(),
                        version,
                        staged.pieces(),
                    )
                    .await;
            }
            return Ok(put_result);
        }
        drop(forget);
        result
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.cache_store = None;
        if let Some(staging) = self.staging.take() {
            staging.poison();
        }
        self.upload.abort().await
    }
}

/// What one answer of the store told of a file.
#[derive(Debug)]
pub(super) struct KnownFile {
    pub(super) meta: ObjectMeta,
    /// `None` from a listing, which doesn't tell them.
    attributes: Option<Attributes>,
    /// What a GET for this one's readers told, if more or other than this. Not a `KnownFile`: each
    /// would hold the next, and the first reader's handle all of them.
    later: OnceLock<(ObjectMeta, Attributes)>,
    /// Non-zero monotonic observation generation while this version is currently the live
    /// `Verified` entry in `KnownFiles::metas` (cleared to `0` on replacement, removal, or FIFO
    /// eviction), enabling shared-read-only L1 checks without `BBTreeMap` leaf-latch contention.
    verified_obs: AtomicU64,
}

impl KnownFile {
    fn told_by(location: &Path, answer: &GetResult) -> Self {
        let location = location.clone();
        Self {
            meta: ObjectMeta {
                location,
                ..answer.meta.clone()
            },
            attributes: Some(answer.attributes.clone()),
            later: OnceLock::new(),
            verified_obs: AtomicU64::new(0),
        }
    }

    #[inline]
    pub(super) fn is_live_verified(&self) -> bool {
        self.verified_obs.load(Ordering::Acquire) != 0 && self.meta.e_tag.is_some()
    }

    fn live_observation(&self) -> u64 {
        self.verified_obs.load(Ordering::Acquire)
    }

    fn meta_matches_answer(meta: &ObjectMeta, location: &Path, answer: &GetResult) -> bool {
        meta.location == *location
            && meta.last_modified == answer.meta.last_modified
            && meta.size == answer.meta.size
            && meta.e_tag == answer.meta.e_tag
            && meta.version == answer.meta.version
    }

    fn tells_as_much(&self, told: &Self) -> bool {
        self.meta == told.meta && self.attributes == told.attributes
    }

    fn tells_as_much_as_answer(&self, location: &Path, answer: &GetResult) -> bool {
        Self::meta_matches_answer(&self.meta, location, answer)
            && self.attributes.as_ref() == Some(&answer.attributes)
    }

    fn already_captured_answer(&self, answer: &GetResult) -> bool {
        if self.tells_as_much_as_answer(&self.meta.location, answer) {
            return true;
        }
        self.later.get().is_some_and(|(meta, attrs)| {
            Self::meta_matches_answer(meta, &self.meta.location, answer)
                && attrs == &answer.attributes
        })
    }

    /// False without an e_tag: nothing tells then.
    fn has_bytes_of(&self, meta: &ObjectMeta) -> bool {
        meta.e_tag.is_some() && self.meta.e_tag == meta.e_tag && self.meta.size == meta.size
    }

    fn answer_has_bytes_of(answer: &GetResult, meta: &ObjectMeta) -> bool {
        meta.e_tag.is_some() && answer.meta.e_tag == meta.e_tag && answer.meta.size == meta.size
    }
}

impl From<ObjectMeta> for KnownFile {
    fn from(meta: ObjectMeta) -> Self {
        Self {
            meta,
            attributes: None,
            later: OnceLock::new(),
            verified_obs: AtomicU64::new(0),
        }
    }
}

enum KnownEntry {
    /// Store-verified metadata (`HEAD`, `LIST`, or `GET` response) with any promoted `open_listed`
    /// handle sharing the same bytes and the most recent local-write sequence recorded for this
    /// path when it was verified (`0` if none).
    Verified {
        file: Arc<KnownFile>,
        listed: Option<Arc<KnownFile>>,
        write_seq: u64,
    },
    /// Caller-supplied metadata from `open_listed`: satisfies HEAD-free `If-Match` reads on
    /// unwritten paths while requiring `HEAD` for ordinary `open`, `head`, and unconditional
    /// `get_opts`.
    Listed(Arc<KnownFile>),
}

impl KnownEntry {
    fn new_verified(
        file: Arc<KnownFile>,
        listed: Option<Arc<KnownFile>>,
        write_seq: u64,
        observed_gen: u64,
    ) -> Self {
        file.verified_obs.store(observed_gen, Ordering::Release);
        if let Some(ref listed) = listed {
            listed.verified_obs.store(observed_gen, Ordering::Release);
        }
        Self::Verified {
            file,
            listed,
            write_seq,
        }
    }

    fn clear_live(&self) {
        if let Self::Verified { file, listed, .. } = self {
            file.verified_obs.store(0, Ordering::Release);
            if let Some(listed) = listed {
                listed.verified_obs.store(0, Ordering::Release);
            }
        }
    }

    fn file(&self) -> &Arc<KnownFile> {
        match self {
            Self::Verified { file, .. } | Self::Listed(file) => file,
        }
    }

    fn e_tag(&self) -> Option<&str> {
        self.file().meta.e_tag.as_deref()
    }
}

impl Drop for KnownEntry {
    fn drop(&mut self) {
        self.clear_live();
    }
}

struct AdmissionTrack {
    active: usize,
    latest_ticket: u64,
}

#[derive(Default)]
struct LocalWriteHistory {
    /// Maps path -> `(fifo_seq, latest_seq)`.
    by_path: HashMap<Arc<[u8]>, (u64, u64)>,
    order: VecDeque<(Arc<[u8]>, u64)>,
}

impl LocalWriteHistory {
    fn get(&self, key: &[u8]) -> u64 {
        self.by_path.get(key).map_or(0, |&(_, latest)| latest)
    }

    fn record(&mut self, key: &[u8], seq: u64, capacity: usize) {
        if let Some((_, latest)) = self.by_path.get_mut(key) {
            *latest = seq;
            return;
        }
        let shared: Arc<[u8]> = Arc::from(key);
        self.by_path.insert(Arc::clone(&shared), (seq, seq));
        self.order.push_back((shared, seq));
        while self.by_path.len() > capacity {
            let Some((old_key, old_fifo)) = self.order.pop_front() else {
                break;
            };
            if self
                .by_path
                .get(&old_key)
                .is_some_and(|&(fifo, _)| fifo == old_fifo)
            {
                self.by_path.remove(&old_key);
            }
        }
        if self.order.len() > capacity.saturating_mul(2) {
            self.order.retain(|(k, fifo)| {
                self.by_path
                    .get(k)
                    .is_some_and(|&(cur_fifo, _)| cur_fifo == *fifo)
            });
        }
    }

    fn remove_through(&mut self, key: &[u8], max_seq: Option<u64>) {
        if max_seq.is_none_or(|max_seq| self.get(key) <= max_seq) {
            self.by_path.remove(key);
        }
    }

    fn clear(&mut self) {
        self.by_path.clear();
        self.order.clear();
        if self.by_path.capacity() > 64 {
            self.by_path.shrink_to_fit();
        }
        if self.order.capacity() > 64 {
            self.order.shrink_to_fit();
        }
    }
}

#[derive(Default)]
struct WriteState {
    next_ticket: u64,
    last_clear_all: u64,
    in_flight_admissions: HashMap<Box<[u8]>, AdmissionTrack>,
    local_writes: LocalWriteHistory,
    /// Shared-mode client only (`!is_local_owner()`): paths whose `Listed` metadata must verify
    /// against the store before consulting the owner's `CacheStore`. Bounded by `metas.capacity()`,
    /// latching `client_overflowed = true` atomically under this mutex on overflow.
    client_unverified: HashSet<Box<[u8]>>,
    client_overflowed: bool,
}

impl WriteState {
    fn next_ticket(&mut self) -> u64 {
        self.next_ticket += 1;
        self.next_ticket
    }

    fn complete_admission(&mut self, key: &[u8], ticket: u64) -> bool {
        let mut current = false;
        if let Some(track) = self.in_flight_admissions.get_mut(key) {
            current = self.last_clear_all < ticket && track.latest_ticket == ticket;
            track.active -= 1;
            if track.active == 0 {
                self.in_flight_admissions.remove(key);
            } else if !current {
                self.next_ticket += 1;
                track.latest_ticket = self.next_ticket;
            }
        }
        current
    }

    fn note_mutation(&mut self, key: &[u8], source_ticket: Option<u64>) {
        if self.in_flight_admissions.is_empty() {
            return;
        }
        if let Some(track) = self.in_flight_admissions.get_mut(key)
            && source_ticket != Some(track.latest_ticket)
        {
            self.next_ticket += 1;
            track.latest_ticket = self.next_ticket;
        }
    }
}

/// What was known when a request was sent: its answer is newer.
#[derive(Clone, Copy)]
struct KnownBefore {
    kept_observation: Option<u64>,
    epoch: u64,
    observation: u64,
    next_version_id: Option<u64>,
    write_seq: u64,
}

/// Lock order invariant: whenever `writes` is held alongside `PersistenceLog`, `PathTable`, or
/// `metas`, `writes` is always acquired first (`writes` -> `PersistenceLog::append` ->
/// `PathTable::provisional` -> `BoundedPathMap::eviction` -> `BBTreeMap` leaf latch).
struct KnownFiles {
    metas: ObservedPathMap<KnownEntry>,
    cache_store: Weak<dyn CacheStore>,
    writes: Mutex<WriteState>,
    /// Fast-path flag avoiding `writes` lock on pure owners and on shared clients with no
    /// unverified local writes.
    has_client_unverified: AtomicBool,
    /// Number of active `WriteAdmissionGuard`s in flight; `0` lets duplicate metadata answers take
    /// the lock-free fast path without missing ticket revocations.
    active_admissions: AtomicUsize,
    /// One for every path. Moves on only under `writes`, with each write or entry forgotten.
    epoch: AtomicU64,
    /// Monotonic local-write counter proving a `Verified` entry was observed after a local write
    /// that completed after an in-flight `NotFound` request began.
    write_seq: AtomicU64,
}

impl KnownFiles {
    fn new(capacity: NonZeroUsize, cache_store: Weak<dyn CacheStore>) -> Self {
        Self {
            metas: ObservedPathMap::new_observed(capacity),
            cache_store,
            writes: Mutex::new(WriteState::default()),
            has_client_unverified: AtomicBool::new(false),
            active_admissions: AtomicUsize::new(0),
            epoch: AtomicU64::new(0),
            write_seq: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    fn with_capacity(capacity: NonZeroUsize) -> Self {
        Self::new(
            capacity,
            Weak::<crate::cache::cache_stores::InProcessCacheStore>::new(),
        )
    }

    fn get(&self, location: &Path) -> Option<Arc<KnownFile>> {
        self.metas
            .read(Self::key(location), |entry| match entry {
                KnownEntry::Verified { file, .. } => Some(Arc::clone(file)),
                KnownEntry::Listed(_) => None,
            })
            .flatten()
    }

    /// `file`, or what the store has told of the same bytes since.
    fn refreshed(&self, file: &Arc<KnownFile>) -> Arc<KnownFile> {
        if let Some((meta, attributes)) = file.later.get() {
            return Arc::new(KnownFile {
                meta: meta.clone(),
                attributes: Some(attributes.clone()),
                later: OnceLock::new(),
                verified_obs: AtomicU64::new(0),
            });
        }
        if file.attributes.is_some() {
            return Arc::clone(file);
        }
        self.get(&file.meta.location)
            .filter(|known| known.has_bytes_of(&file.meta))
            .unwrap_or_else(|| Arc::clone(file))
    }

    fn has_client_unverified(&self) -> bool {
        self.has_client_unverified.load(Ordering::Acquire)
    }

    /// Checked when no `Verified` entry exists for `key`. Pure owners never set
    /// `has_client_unverified`, so their common path is one `Acquire` load with no `Weak::upgrade`
    /// or dyn call. A client that later takes over ownership keeps its pre-takeover entries until
    /// retired locally, staying protected against stale log-replayed versions.
    fn is_client_unverified(&self, key: &[u8]) -> bool {
        if !self.has_client_unverified() {
            return false;
        }
        let writes = self.lock_writes();
        writes.client_overflowed || writes.client_unverified.contains(key)
    }

    /// Whether a reader pinned to `meta` may consult `CacheStore`:
    /// - If `KnownFiles` holds a `Verified` entry for `meta.location`, it must match `meta`
    ///   (preventing stale handles from touching `CacheStore` once a newer version is known).
    /// - Otherwise (`Listed` or evicted), allowed unless `meta.location` is marked in
    ///   `client_unverified`.
    fn can_read_cache(&self, meta: &ObjectMeta) -> bool {
        let key = Self::key(&meta.location);
        match self
            .metas
            .read(key, |entry| match entry {
                KnownEntry::Verified { file, .. } => Some(file.has_bytes_of(meta)),
                KnownEntry::Listed(_) => None,
            })
            .flatten()
        {
            Some(matches_verified) => matches_verified,
            None => !self.is_client_unverified(key),
        }
    }

    fn get_if_match(
        &self,
        location: &Path,
        expected_e_tag: &str,
    ) -> Option<(Arc<KnownFile>, bool)> {
        let key = Self::key(location);
        let (file, is_listed) = self.metas.read(key, |entry| {
            if entry.e_tag() != Some(expected_e_tag) {
                return None;
            }
            match entry {
                KnownEntry::Verified { file, .. } => Some((Arc::clone(file), false)),
                KnownEntry::Listed(file) => Some((Arc::clone(file), true)),
            }
        })??;
        if is_listed && self.is_client_unverified(key) {
            return None;
        }
        Some((file, is_listed))
    }

    /// To take before a request about `location` is sent. Without the lock, which all readers of a
    /// file would wait for: an epoch or observation read too early only keeps less.
    fn before(&self, location: &Path, next_version_id: Option<u64>) -> KnownBefore {
        let write_seq = self.write_seq.load(Ordering::Acquire);
        let epoch = self.epoch.load(Ordering::Acquire);
        let observation = self.metas.current_observation();
        KnownBefore {
            kept_observation: self.metas.observation_of(Self::key(location)),
            epoch,
            observation,
            next_version_id,
            write_seq,
        }
    }

    fn before_for_file(&self, file: &KnownFile, next_version_id: Option<u64>) -> KnownBefore {
        let write_seq = self.write_seq.load(Ordering::Acquire);
        let epoch = self.epoch.load(Ordering::Acquire);
        let observation = self.metas.current_observation();
        let live_obs = file.live_observation();
        let kept_observation = if live_obs != 0 {
            Some(live_obs)
        } else {
            self.metas.observation_of(Self::key(&file.meta.location))
        };
        KnownBefore {
            kept_observation,
            epoch,
            observation,
            next_version_id,
            write_seq,
        }
    }

    /// To take before a listing is sent: avoids reading per-path `metas` while capturing `epoch`,
    /// `observation`, and `write_seq`.
    fn before_listing(&self, next_version_id: Option<u64>) -> KnownBefore {
        let write_seq = self.write_seq.load(Ordering::Acquire);
        KnownBefore {
            kept_observation: None,
            epoch: self.epoch.load(Ordering::Acquire),
            observation: self.metas.current_observation(),
            next_version_id,
            write_seq,
        }
    }

    fn remember_answer_for_file(&self, file: &KnownFile, answer: &GetResult, before: &KnownBefore) {
        if self.active_admissions.load(Ordering::Acquire) == 0
            && file.is_live_verified()
            && file.already_captured_answer(answer)
        {
            return;
        }
        self.remember_answer(&file.meta.location, answer, before);
    }

    fn remember_answer(&self, location: &Path, answer: &GetResult, before: &KnownBefore) {
        let key = Self::key(location);
        let tells_nothing_new = |kept: &KnownEntry| {
            matches!(
                kept,
                KnownEntry::Verified { file, .. }
                    if file.tells_as_much_as_answer(location, answer)
            )
        };
        if self.active_admissions.load(Ordering::Acquire) == 0
            && self.metas.read(key, tells_nothing_new) == Some(true)
        {
            return;
        }
        let told = Arc::new(KnownFile::told_by(location, answer));
        self.remember(&told, before);
    }

    /// Keeps `told` where it is surely the newest answer: in place of the very entry kept `before`
    /// its request, or where nothing was kept before and neither `epoch` moved nor any entry with
    /// an observation newer than `before.observation` was FIFO-evicted since. Any other answer may
    /// be newer, and one gone since may have been.
    fn remember(&self, told: &Arc<KnownFile>, before: &KnownBefore) {
        let key = Self::key(&told.meta.location);
        // Most answers tell nothing new. Checked without the lock when no write-through admission
        // is in flight.
        let tells_nothing_new = |kept: &KnownEntry| {
            matches!(
                kept,
                KnownEntry::Verified { file, .. } if file.tells_as_much(told)
            )
        };
        if self.active_admissions.load(Ordering::Acquire) == 0
            && self.metas.read(key, tells_nothing_new) == Some(true)
        {
            return;
        }
        let mut writes = self.lock_writes();
        writes.note_mutation(key, None);
        let mut promoted_listed = None;
        let current = self.metas.read_with_observation(key, |obs, entry| {
            let is_verified = match entry {
                KnownEntry::Verified { .. } => true,
                KnownEntry::Listed(listed) => {
                    if told.has_bytes_of(&listed.meta) {
                        promoted_listed = Some(Arc::clone(listed));
                    }
                    false
                }
            };
            (obs, is_verified, tells_nothing_new(entry))
        });
        if matches!(current, Some((_, _, true))) {
            return;
        }
        let keeps_told = match (before.kept_observation, current) {
            // Its path wasn't written or replaced since: a write forgets the entry and any update
            // advances the slot's monotonic observation generation.
            (Some(before_obs), Some((kept_obs, _, _))) if before_obs == kept_obs => true,
            (Some(_), _) => false,
            (None, Some((_, true, _))) => false,
            (None, None | Some((_, false, _))) => {
                self.epoch.load(Ordering::Acquire) == before.epoch
                    && self.metas.max_evicted_observation() <= before.observation
            }
        };
        if !keeps_told {
            return;
        }
        if let Some(cache_store) = self.cache_store.upgrade()
            && cache_store.is_local_owner()
        {
            let scope = told
                .meta
                .e_tag
                .as_deref()
                .map_or(PathRetirement::All, |e_tag| PathRetirement::ExceptVersion {
                    e_tag,
                    size: told.meta.size,
                });
            cache_store.forget_path(key, scope);
        }
        // Do not clear `writes.client_unverified` here: a client HEAD/GET does not retire the
        // owner's `PathTable`, so evicting this `Verified` entry later must still guard
        // `open_listed` against stale owner versions.
        let local_write_seq = writes.local_writes.get(key);
        let previous = self.metas.insert_observed(key, |obs| {
            KnownEntry::new_verified(Arc::clone(told), promoted_listed, local_write_seq, obs)
        });
        if let Some(ref prev) = previous {
            prev.clear_live();
        }
        drop(writes);
        drop(previous);
    }

    fn remember_listed(&self, file: Arc<KnownFile>) -> Arc<KnownFile> {
        let writes = self.lock_writes();
        let key = Self::key(&file.meta.location);
        let kept = self.metas.read(key, |entry| match entry {
            KnownEntry::Verified { file: kept, .. } => Some(Arc::clone(kept)),
            // Opened before: a GET may have told its attributes.
            KnownEntry::Listed(kept) if kept.meta == file.meta => Some(Arc::clone(kept)),
            KnownEntry::Listed(_) => None,
        });
        if let Some(kept) = kept.flatten() {
            drop(writes);
            drop(file);
            return kept;
        }
        let previous = self
            .metas
            .insert(key, KnownEntry::Listed(Arc::clone(&file)));
        if let Some(ref prev) = previous {
            prev.clear_live();
        }
        drop(writes);
        drop(previous);
        file
    }

    fn begin_write_admission<'a>(&'a self, location: &'a Path) -> WriteAdmissionGuard<'a> {
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        let ticket = writes.next_ticket();
        if let Some(track) = writes.in_flight_admissions.get_mut(key) {
            track.active += 1;
            track.latest_ticket = ticket;
        } else {
            writes.in_flight_admissions.insert(
                Box::from(key),
                AdmissionTrack {
                    active: 1,
                    latest_ticket: ticket,
                },
            );
        }
        self.active_admissions.fetch_add(1, Ordering::AcqRel);
        drop(writes);
        WriteAdmissionGuard {
            known: self,
            key,
            ticket,
            active: true,
        }
    }

    fn finish_write_admission(
        &self,
        location: &Path,
        cache_store: &Arc<dyn CacheStore>,
        ticket: u64,
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        let key = Self::key(location);
        self.active_admissions.fetch_sub(1, Ordering::AcqRel);
        let mut writes = self.lock_writes();
        let ticket_current = writes.complete_admission(key, ticket);
        let seq = self.write_seq.fetch_add(1, Ordering::Release) + 1;
        writes
            .local_writes
            .record(key, seq, self.metas.capacity().get());
        let removed = self.metas.remove(key);
        if let Some(ref entry) = removed {
            entry.clear_live();
        }
        let version = if ticket_current && cache_store.is_local_owner() {
            cache_store.begin_admit_written(key, e_tag, size)
        } else {
            None
        };
        if version.is_none() {
            self.retire_cache_path(&mut writes, key, PathRetirement::All);
        }
        self.epoch.fetch_add(1, Ordering::Release);
        drop(writes);
        drop(removed);
        version
    }

    fn forget_write(&self, location: &Path, retire_cache: bool) {
        let retirement = retire_cache.then_some(PathRetirement::All);
        self.forget_write_with_ticket(location, retirement, None, false);
    }

    fn forget_write_with_ticket(
        &self,
        location: &Path,
        retirement: Option<PathRetirement<'_>>,
        source_ticket: Option<u64>,
        created: bool,
    ) {
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        writes.note_mutation(key, source_ticket);
        if created {
            let seq = self.write_seq.fetch_add(1, Ordering::Release) + 1;
            writes
                .local_writes
                .record(key, seq, self.metas.capacity().get());
        } else {
            writes.local_writes.remove_through(key, None);
        }
        let removed = self.metas.remove(key);
        if let Some(ref entry) = removed {
            entry.clear_live();
        }
        if let Some(scope) = retirement {
            self.retire_cache_path(&mut writes, key, scope);
        }
        self.epoch.fetch_add(1, Ordering::Release);
        drop(writes);
        drop(removed);
    }

    fn forget_in_flight<'p>(&self, clear_all: bool, paths: impl IntoIterator<Item = &'p Path>) {
        let mut writes = self.lock_writes();
        if clear_all {
            let ticket = writes.next_ticket();
            writes.last_clear_all = ticket;
            writes.local_writes.clear();
            self.metas.retain(|_, _| false);
            self.retire_all_cache_paths(&mut writes);
            self.epoch.fetch_add(1, Ordering::Release);
            drop(writes);
        } else {
            let mut removed = Vec::new();
            for path in paths {
                let key = Self::key(path);
                writes.note_mutation(key, None);
                writes.local_writes.remove_through(key, None);
                if let Some(entry) = self.metas.remove(key) {
                    entry.clear_live();
                    removed.push(entry);
                }
                self.retire_cache_path(&mut writes, key, PathRetirement::All);
            }
            self.epoch.fetch_add(1, Ordering::Release);
            drop(writes);
            drop(removed);
        }
    }

    /// Invalidates a path after `NotFound`, revoking any active `WriteAdmissionGuard` ticket on
    /// `location`, retiring `PathTable` versions allocated before `before`, and evicting any
    /// `Verified` entry unless a local write to `location` completed after `before` and before
    /// that entry was verified.
    fn forget_not_found(&self, location: &Path, before: Option<&KnownBefore>) {
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        writes.note_mutation(key, None);
        let scope = before
            .and_then(|b| b.next_version_id)
            .map_or(PathRetirement::All, PathRetirement::BeforeVersionId);
        let newer_local_write = before.is_some_and(|before| {
            self.metas.read(key, |entry| {
                matches!(
                    entry,
                    KnownEntry::Verified { write_seq, .. } if *write_seq > before.write_seq
                )
            }) == Some(true)
        });
        if newer_local_write {
            self.retire_cache_path(&mut writes, key, scope);
            return;
        }
        writes
            .local_writes
            .remove_through(key, before.map(|b| b.write_seq));
        let removed = self.metas.remove(key);
        if let Some(ref entry) = removed {
            entry.clear_live();
        }
        self.retire_cache_path(&mut writes, key, scope);
        self.epoch.fetch_add(1, Ordering::Release);
        drop(writes);
        drop(removed);
    }

    fn single_etag(raw: Option<&str>) -> Option<&str> {
        raw.filter(|tag| *tag != "*" && !tag.contains(','))
    }

    /// Forgets an entry that shows to be of another version than the store's: of it, a read under
    /// `conditions` wouldn't have failed with `error`. Even when `KnownFiles` already holds a
    /// newer `Verified` version, a rejected `If-Match` ETag is still retired from `PathTable`.
    fn forget_on_error(
        &self,
        location: &Path,
        conditions: &GetOptions,
        error: &object_store::Error,
        before: Option<&KnownBefore>,
    ) {
        use object_store::Error::{NotFound, NotModified, Precondition};
        if !matches!(
            error,
            NotFound { .. } | NotModified { .. } | Precondition { .. }
        ) {
            return;
        }
        let single_if_match = (conditions.if_unmodified_since.is_none()
            && conditions.if_none_match.is_none()
            && conditions.if_modified_since.is_none())
        .then(|| Self::single_etag(conditions.if_match.as_deref()))
        .flatten();
        let single_if_none_match = (conditions.if_unmodified_since.is_none()
            && conditions.if_match.is_none()
            && conditions.if_modified_since.is_none())
        .then(|| Self::single_etag(conditions.if_none_match.as_deref()))
        .flatten();
        if matches!(error, NotFound { .. }) {
            self.forget_not_found(location, before);
            return;
        }
        let retirement = match error {
            Precondition { .. } => {
                Some(single_if_match.map_or(PathRetirement::All, PathRetirement::OnlyETag))
            }
            NotModified { .. } => {
                if let Some(matching_tag) = single_if_none_match {
                    Some(PathRetirement::ExceptETag(matching_tag))
                } else if conditions.if_none_match.is_some() {
                    Some(PathRetirement::All)
                } else {
                    None
                }
            }
            _ => Some(PathRetirement::All),
        };
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        writes.note_mutation(key, None);
        let kept_state = self.metas.read(key, |entry| {
            let failed = conditions.check_preconditions(&entry.file().meta).err();
            let stale = failed.map(|failed| discriminant(&failed)) != Some(discriminant(error));
            let verified_tag = match entry {
                KnownEntry::Verified { file, .. } => Some(file.meta.e_tag.clone()),
                KnownEntry::Listed(_) => None,
            };
            (stale, verified_tag)
        });
        if let Some((false, verified_tag)) = kept_state {
            let scope = match verified_tag {
                Some(Some(ref cur_tag)) => Some(PathRetirement::ExceptETag(cur_tag)),
                Some(None) => Some(PathRetirement::All),
                None => retirement,
            };
            self.retire_optional_cache_path(&mut writes, key, scope);
            return;
        }
        let removed = self.metas.remove(key);
        if let Some(ref entry) = removed {
            entry.clear_live();
        }
        let scope = retirement.or_else(|| {
            removed
                .as_ref()
                .and_then(KnownEntry::e_tag)
                .map(PathRetirement::OnlyETag)
        });
        self.retire_optional_cache_path(&mut writes, key, scope);
        self.epoch.fetch_add(1, Ordering::Release);
        drop(writes);
        drop(removed);
    }

    fn retire_cache_path(&self, writes: &mut WriteState, key: &[u8], scope: PathRetirement<'_>) {
        self.retire_optional_cache_path(writes, key, Some(scope));
    }

    fn retire_optional_cache_path(
        &self,
        writes: &mut WriteState,
        key: &[u8],
        scope: Option<PathRetirement<'_>>,
    ) {
        if let Some(cache_store) = self.cache_store.upgrade()
            && cache_store.is_local_owner()
        {
            if let Some(scope) = scope {
                cache_store.forget_path(key, scope);
            }
            return;
        }
        self.mark_client_unverified(writes, key);
    }

    fn mark_client_unverified(&self, writes: &mut WriteState, key: &[u8]) {
        if !writes.client_overflowed && !writes.client_unverified.contains(key) {
            if writes.client_unverified.len() < self.metas.capacity().get() {
                writes.client_unverified.insert(Box::from(key));
            } else {
                writes.client_unverified.clear();
                writes.client_unverified.shrink_to_fit();
                writes.client_overflowed = true;
            }
        }
        self.has_client_unverified.store(true, Ordering::Release);
    }

    fn retire_all_cache_paths(&self, writes: &mut WriteState) {
        if let Some(cache_store) = self.cache_store.upgrade()
            && cache_store.is_local_owner()
        {
            cache_store.forget_all_paths();
            writes.client_unverified.clear();
            writes.client_overflowed = false;
            self.has_client_unverified.store(false, Ordering::Release);
            return;
        }
        writes.client_unverified.clear();
        writes.client_overflowed = true;
        self.has_client_unverified.store(true, Ordering::Release);
    }

    fn remembering(
        self: &Arc<Self>,
        before: KnownBefore,
        listed: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let known = Arc::clone(self);
        listed
            .inspect(move |listed| {
                if let Ok(meta) = listed {
                    known.remember(&Arc::new(KnownFile::from(meta.clone())), &before);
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
    pub(super) file: &'a Arc<KnownFile>,
    pub(super) extensions: &'a Extensions,
}

impl ObjectRead<'_> {
    /// `range` through the cache, or `None` if it can't serve the file: without an e_tag,
    /// uncacheable, or bypassed because `KnownFiles` already knows a different version.
    async fn read_cached(&self, range: Range<u64>) -> object_store::Result<Option<Bytes>> {
        let meta = &self.file.meta;
        if !self.file.is_live_verified() && !self.cache.can_read_cache(meta) {
            return Ok(None);
        }
        let Some(e_tag) = meta.e_tag.as_deref() else {
            return Ok(None);
        };
        let path = meta.location.as_ref().as_bytes();
        let intent = self.extensions.get::<ReadIntent>().copied();
        let resident =
            self.cache
                .try_read_resident_block(path, e_tag, meta.size, range.clone(), intent);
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
        let meta = &self.file.meta;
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
    type Body = BoxStream<'static, object_store::Result<Bytes>>;

    fn path(&self) -> &str {
        self.file.meta.location.as_ref()
    }

    async fn get(&self, range: Range<u64>) -> object_store::Result<Self::Body> {
        let known = &self.cache.inner.backend.known;
        let next_version_id = self.cache.inner.cache_store.next_version_id();
        let before = known.before_for_file(self.file, next_version_id);
        let options = GetOptions {
            range: Some(GetRange::Bounded(range.clone())),
            if_match: self.file.meta.e_tag.clone(),
            extensions: self.extensions.clone(),
            ..Default::default()
        };
        let answer = match self
            .cache
            .inner
            .backend
            .inner
            .get_opts(&self.file.meta.location, options)
            .await
        {
            Ok(answer) => answer,
            Err(error) => {
                let conditions = GetOptions::new().with_if_match(self.file.meta.e_tag.clone());
                known.forget_on_error(&self.file.meta.location, &conditions, &error, Some(&before));
                return Err(error);
            }
        };
        known.remember_answer_for_file(self.file, &answer, &before);
        let matches_bytes = KnownFile::answer_has_bytes_of(&answer, &self.file.meta);
        if self.file.meta.e_tag.is_some() && (!matches_bytes || answer.range != range) {
            let error = object_store::Error::Precondition {
                path: self.file.meta.location.to_string(),
                source: format!(
                    "inner store response mismatched pinned version for {}: expected e_tag {:?} size {} range {:?}, got e_tag {:?} size {} range {:?}",
                    self.file.meta.location,
                    self.file.meta.e_tag,
                    self.file.meta.size,
                    range,
                    answer.meta.e_tag,
                    answer.meta.size,
                    answer.range,
                )
                .into(),
            };
            let conditions = GetOptions::new().with_if_match(self.file.meta.e_tag.clone());
            known.forget_on_error(&self.file.meta.location, &conditions, &error, Some(&before));
            return Err(error);
        }
        if matches_bytes
            && self.file.later.get().is_none()
            && !self
                .file
                .tells_as_much_as_answer(&self.file.meta.location, &answer)
        {
            // Its own readers take it from here, whatever becomes of the entry remembered.
            let meta = ObjectMeta {
                location: self.file.meta.location.clone(),
                ..answer.meta.clone()
            };
            let _ = self.file.later.set((meta, answer.attributes.clone()));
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

    fn stream_failed(&self, error: &object_store::Error) {
        let conditions = GetOptions::new().with_if_match(self.file.meta.e_tag.clone());
        self.cache.inner.backend.known.forget_on_error(
            &self.file.meta.location,
            &conditions,
            error,
            None,
        );
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    fn verified(path: &str) -> Arc<KnownFile> {
        Arc::new(KnownFile::from(ObjectMeta {
            location: Path::from(path),
            size: 16,
            e_tag: Some("v1".to_owned()),
            last_modified: std::time::UNIX_EPOCH.into(),
            version: None,
        }))
    }

    #[test]
    fn in_flight_deletes_bound_memory_and_clear_only_on_overflowed_error_or_drop() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(8).unwrap()));
            let deletes = InFlightDeletes::new(&known);

            // An input error while an earlier valid delete is pending must not poison later clean
            // overflows once that pending delete completes.
            let pre = Path::from("pre");
            deletes.started(&pre);
            deletes.failed();
            deletes.completed(&pre);
            deletes.failed();

            let keep = Path::from("keep");
            known.remember(&verified("keep"), &known.before(&keep, None));
            let burst = InFlightDeletes::MAX_IN_FLIGHT + 8;
            for i in 0..burst {
                deletes.started(&Path::from(format!("ok/{i}")));
            }
            assert!(deletes.lock_state().paths.is_empty(), "bounded on overflow");
            for i in 0..burst {
                deletes.completed(&Path::from(format!("ok/{i}")));
            }
            drop(deletes);
            assert!(known.get(&keep).is_some(), "clean overflow keeps unrelated");

            let failing = InFlightDeletes::new(&known);
            for i in 0..burst {
                failing.started(&Path::from(format!("err/{i}")));
            }
            let stale_before = known.before(&keep, None);
            failing.failed();
            assert!(known.get(&keep).is_none(), "overflowed error clears metas");
            known.remember(&verified("keep"), &stale_before);
            assert!(
                known.get(&keep).is_none(),
                "cold HEAD started before overflowed error must not install stale entry"
            );
        });
    }

    #[test]
    fn local_write_history_compacts_duplicate_rewrites_without_leaking_older_paths() {
        let mut history = LocalWriteHistory::default();
        history.record(b"a", 1, 2);
        for seq in 2..=6 {
            history.record(b"b", seq, 2);
        }
        assert_eq!(history.get(b"a"), 1);
        assert_eq!(history.get(b"b"), 6);
        assert!(history.order.len() <= 4);

        // Inserting a 3rd distinct path now evicts `a` (oldest live write) rather than `b`.
        history.record(b"c", 7, 2);
        assert_eq!(history.get(b"a"), 0);
        assert_eq!(history.get(b"b"), 6);
        assert_eq!(history.get(b"c"), 7);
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
                    Arc::new(KnownFile::from(ObjectMeta {
                        location: Path::from(path),
                        size: 42,
                        e_tag: Some("t".to_string()),
                        last_modified: std::time::UNIX_EPOCH.into(),
                        version: None,
                    }))
                };
                files.remember_listed(meta("a"));
                files.remember_listed(meta("b"));
                files.remember_listed(meta("a"));
                let reader = Arc::clone(&files);
                let job = shuttle::thread::spawn(move || {
                    let _ = reader.get_if_match(&Path::from("a"), "t");
                });
                files.forget_write(&Path::from("a"), true);
                job.join().unwrap();
            },
            Some(100),
        );
    }
}
