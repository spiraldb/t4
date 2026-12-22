use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::mem::discriminant;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::{OnceLock, PoisonError, Weak};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::ready;
use futures_util::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, Extensions, GetOptions, GetRange, GetResult, GetResultPayload,
    ListResult, MultipartUpload, OBJECT_STORE_COALESCE_DEFAULT, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, UploadPart,
    coalesce_ranges,
};

use super::write_staging::{MultipartStaging, WriteStagingBudget};
use super::{Cache, CacheBuilder, FileHandle};
use crate::cache::bounded_path_map::BoundedPathMap;
use crate::cache::cache_stores::CacheStore;
use crate::cache::network::RangeReader;
use crate::cache::policy::ReadIntent;
use crate::cache::storage::PathTable;
use crate::io::sync::atomic::{AtomicU64, Ordering};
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
        CacheBuilder::new("T4CachingBuilder", |resources| Self {
            inner: Cache::new(
                ObjectBackend {
                    inner,
                    known: Arc::new(KnownFiles::with_capacity(resources.known_files_capacity)),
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
        let file = self.known_file(location).await?;
        Ok(FileHandle::new(self.clone(), file, false))
    }

    /// Opens the file `listed` names with no `HEAD`; a path with store-verified metadata cached
    /// keeps that cached metadata, and otherwise the handle uses `listed` (whereas `open`, `head`,
    /// and unconditional `get` consult the store whenever store-verified metadata is absent).
    /// Without an `e_tag`, reads bypass the cache because the object can change.
    ///
    /// A `get_opts` with `If-Match` that the cache serves returns the object's [`Attributes`] if
    /// a `GET` or `HEAD` previously returned them, and empty attributes otherwise: it does not
    /// query the store for attributes unless a list through the cache named the file.
    pub fn open_listed(&self, listed: ObjectMeta) -> FileHandle {
        let listed = Arc::new(KnownFile::from(listed));
        let (file, bypass_cache) = self.inner.backend.known.remember_listed(listed);
        FileHandle::new(self.clone(), file, bypass_cache)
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

    async fn known_file(&self, location: &Path) -> object_store::Result<Arc<KnownFile>> {
        let known = &self.inner.backend.known;
        if let Some(file) = known.get(location) {
            return Ok(file);
        }
        let told = self.ask_store(location).await?;
        Ok(known.get(location).unwrap_or(told))
    }

    /// The store's own answer, whether or not it is kept.
    async fn ask_store(&self, location: &Path) -> object_store::Result<Arc<KnownFile>> {
        let before = self.inner.backend.known.before(location);
        let options = GetOptions::new().with_head(true);
        let head = self.inner.backend.inner.get_opts(location, options).await?;
        let told = Arc::new(KnownFile::told_by(location, &head));
        self.inner.backend.known.remember(&told, &before);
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
        let location = &file.meta.location;
        self.ask_store(location).await.inspect_err(|error| {
            if matches!(error, object_store::Error::NotFound { .. }) {
                known.forget_if(location, |entry| Arc::ptr_eq(entry.file(), &file));
            }
        })
    }

    /// As `get_range` reads, but without the attributes its answer tells, which can cost a HEAD.
    async fn read_bytes(&self, location: &Path, range: Range<u64>) -> object_store::Result<Bytes> {
        let file = self.known_file(location).await?;
        if file.meta.e_tag.is_some() {
            let known = Self::bytes_of(&GetRange::Bounded(range.clone()), file.meta.size)?;
            let reader = ObjectRead {
                cache: self,
                file: &file,
                extensions: &Extensions::new(),
            };
            if let Some(bytes) = reader.read_cached(known).await? {
                return Ok(bytes);
            }
        }
        let options = GetOptions::new().with_range(Some(range));
        self.forward(location, options).await?.bytes().await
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
        let before = known.before(location);
        let conditions = options.clone();
        let answer = self.inner.backend.inner.get_opts(location, options).await;
        let answer =
            answer.inspect_err(|error| known.forget_on_error(location, &conditions, error))?;
        known.remember(&Arc::new(KnownFile::told_by(location, &answer)), &before);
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
        if options.version.is_some() {
            // Of a version named, not of the file as it is: nothing to keep.
            return self.inner.backend.inner.get_opts(location, options).await;
        }
        if !Self::serves(&options) {
            return self.forward(location, options).await;
        }
        if !options.head
            && let Some(expected) = options.if_match.clone()
        {
            let (file, is_listed) = match self.inner.backend.known.get_if_match(location, &expected)
            {
                Some(KnownEntry::Verified(file)) => (file, false),
                Some(KnownEntry::Listed(file)) if file.meta.size > 0 => (file, true),
                Some(KnownEntry::Listed(_)) | None => {
                    return self.forward(location, options).await;
                }
            };
            let range = match &options.range {
                Some(range) => Self::bytes_of(range, file.meta.size)?,
                None => 0..file.meta.size,
            };
            if !is_listed || !range.is_empty() {
                let reader = ObjectRead {
                    cache: self,
                    file: &file,
                    extensions: &options.extensions,
                };
                if let Some(bytes) = reader.read_cached(range.clone()).await? {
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
            }
            return self.forward(location, options).await;
        }
        let file = self.known_file(location).await?;
        if options.head {
            let file = self.with_attributes(&file).await?;
            return Ok(Self::answer(&file, 0..file.meta.size, Bytes::new()));
        }
        let meta = &file.meta;
        let (Some(_), true) = (
            meta.e_tag.as_deref(),
            options.if_match.is_none() || options.if_match == meta.e_tag,
        ) else {
            return self.forward(location, options).await;
        };
        let range = match &options.range {
            Some(range) => Self::bytes_of(range, meta.size)?,
            None => 0..meta.size,
        };
        let reader = ObjectRead {
            cache: self,
            file: &file,
            extensions: &options.extensions,
        };
        if let Some(bytes) = reader.read_cached(range.clone()).await? {
            let told = self.with_attributes(&file).await?;
            if told.has_bytes_of(meta) {
                return Ok(Self::answer(&told, range, bytes));
            }
        }
        self.forward(location, options).await
    }

    /// Merges ranges as the trait's default does, but fails on an empty range or one past the
    /// file's end, which `coalesce_ranges` would slice out of the merged bytes, or panic on.
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        let empty = ranges.iter().find(|range| range.is_empty());
        let fetch = |merged: Range<u64>| async move {
            let bytes = self.read_bytes(location, merged.clone()).await?;
            if let Some(empty) = empty {
                Self::bytes_of(&GetRange::Bounded(empty.clone()), merged.end)?;
            }
            // Short only where the file ends. Its known size won't do: the file may have changed.
            let end = merged.start + bytes.len() as u64;
            if end < merged.end {
                for range in ranges.iter().filter(|range| merged.contains(&range.start)) {
                    Self::bytes_of(&GetRange::Bounded(range.clone()), end)?;
                }
            }
            Ok(bytes)
        };
        coalesce_ranges(ranges, fetch, OBJECT_STORE_COALESCE_DEFAULT).await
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
struct ForgetOnDrop<'a, const N: usize> {
    known: &'a KnownFiles,
    paths: [&'a Path; N],
}

impl<'a, const N: usize> ForgetOnDrop<'a, N> {
    fn new(known: &'a KnownFiles, paths: [&'a Path; N]) -> Self {
        Self { known, paths }
    }
}

impl<const N: usize> Drop for ForgetOnDrop<'_, N> {
    fn drop(&mut self) {
        for path in self.paths {
            self.known.forget_write(path);
        }
    }
}

/// Bounds in-flight `delete_stream` path tracking while forgetting paths on start, completion,
/// mid-stream error, or early stream drop.
///
/// Lock order: `state` -> `KnownFiles::writes` -> `BoundedPathMap::eviction`.
struct InFlightDeletes {
    known: Arc<KnownFiles>,
    state: Mutex<InFlightDeleteState>,
}

#[derive(Default)]
struct InFlightDeleteState {
    paths: HashMap<Path, usize>,
    pending: usize,
    overflowed: bool,
    swept_inserts: Option<u64>,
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
                state.swept_inserts = None;
            }
        }
        self.known.forget_write(path);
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
            state.swept_inserts = None;
        }
        self.known.forget_write(path);
    }

    fn failed(&self) {
        let mut state = self.lock_state();
        if state.pending == 0 {
            return;
        }
        state.swept_inserts = Some(self.known.forget_in_flight(
            state.overflowed,
            state.paths.keys(),
            state.swept_inserts,
        ));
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

/// What one answer of the store told of a file.
#[derive(Debug)]
pub(super) struct KnownFile {
    pub(super) meta: ObjectMeta,
    /// `None` from a listing, which doesn't tell them.
    attributes: Option<Attributes>,
    /// What a GET for this one's readers told, if more or other than this. Not a `KnownFile`: each
    /// would hold the next, and the first reader's handle all of them.
    later: OnceLock<(ObjectMeta, Attributes)>,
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
        }
    }

    fn tells_as_much(&self, told: &Self) -> bool {
        self.meta == told.meta && self.attributes == told.attributes
    }

    /// False without an e_tag: nothing tells then.
    fn has_bytes_of(&self, meta: &ObjectMeta) -> bool {
        meta.e_tag.is_some() && self.meta.e_tag == meta.e_tag && self.meta.size == meta.size
    }
}

impl From<ObjectMeta> for KnownFile {
    fn from(meta: ObjectMeta) -> Self {
        Self {
            meta,
            attributes: None,
            later: OnceLock::new(),
        }
    }
}

#[derive(Clone)]
enum KnownEntry {
    /// Store-verified metadata (`HEAD`, `LIST`, or `GET` response).
    Verified(Arc<KnownFile>),
    /// Caller-supplied metadata from `open_listed`: satisfies HEAD-free `If-Match` reads on
    /// unwritten paths while requiring `HEAD` for ordinary `open`, `head`, and unconditional
    /// `get_opts`.
    Listed(Arc<KnownFile>),
}

impl KnownEntry {
    fn file(&self) -> &Arc<KnownFile> {
        match self {
            Self::Verified(file) | Self::Listed(file) => file,
        }
    }

    fn e_tag(&self) -> Option<&str> {
        self.file().meta.e_tag.as_deref()
    }
}

/// Bounded tracking of paths written through this [`T4Caching`] instance.
///
/// Once more than `capacity` distinct paths are locally written on this instance, `overflowed`
/// latches `true` and caller-supplied `Listed` metadata conservatively bypasses cached blocks
/// until a store read, `HEAD`, or listing re-establishes `Verified` metadata for that path.
struct WriteState {
    capacity: usize,
    overflowed: bool,
    written_paths: HashSet<Box<[u8]>>,
    inserts: u64,
}

impl WriteState {
    fn new(capacity: NonZeroUsize) -> Self {
        Self {
            capacity: capacity.get(),
            overflowed: false,
            written_paths: HashSet::new(),
            inserts: 0,
        }
    }

    fn is_written(&self, key: &[u8]) -> bool {
        self.overflowed || self.written_paths.contains(key)
    }

    fn record_write(&mut self, key: &[u8]) {
        if !self.overflowed && !self.written_paths.contains(key) {
            if self.written_paths.len() >= self.capacity {
                self.written_paths.clear();
                self.overflowed = true;
            } else {
                self.written_paths.insert(key.into());
            }
        }
    }
}

/// What was known when a request was sent: its answer is newer.
struct KnownBefore {
    kept: Option<KnownEntry>,
    epoch: u64,
}

/// Lock order invariant: whenever both `writes` and `metas` are touched, `writes` is always
/// acquired first (`writes` -> `BoundedPathMap::eviction` -> `BBTreeMap` leaf latch).
struct KnownFiles {
    metas: BoundedPathMap<KnownEntry>,
    writes: Mutex<WriteState>,
    /// One for every path. Moves on only under `writes`, with each write or entry forgotten.
    epoch: AtomicU64,
}

impl KnownFiles {
    fn with_capacity(capacity: NonZeroUsize) -> Self {
        Self {
            metas: BoundedPathMap::new(capacity),
            writes: Mutex::new(WriteState::new(capacity)),
            epoch: AtomicU64::new(0),
        }
    }

    fn get(&self, location: &Path) -> Option<Arc<KnownFile>> {
        self.metas
            .read(Self::key(location), |entry| match entry {
                KnownEntry::Verified(file) => Some(Arc::clone(file)),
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
            });
        }
        if file.attributes.is_some() {
            return Arc::clone(file);
        }
        self.get(&file.meta.location)
            .filter(|known| known.has_bytes_of(&file.meta))
            .unwrap_or_else(|| Arc::clone(file))
    }

    fn get_if_match(&self, location: &Path, expected_e_tag: &str) -> Option<KnownEntry> {
        let key = Self::key(location);
        let writes = self.lock_writes();
        let written = writes.is_written(key);
        let entry = self.metas.read(key, Clone::clone);
        drop(writes);
        match entry {
            Some(KnownEntry::Listed(_)) if written => None,
            entry => entry.filter(|entry| entry.e_tag() == Some(expected_e_tag)),
        }
    }

    /// To take before a request about `location` is sent. Without the lock, which all readers of a
    /// file would wait for: an epoch read too early only keeps less.
    fn before(&self, location: &Path) -> KnownBefore {
        let epoch = self.epoch.load(Ordering::Acquire);
        KnownBefore {
            kept: self.metas.read(Self::key(location), Clone::clone),
            epoch,
        }
    }

    /// To take before a listing is sent: it may answer from before anything kept.
    fn before_listing(&self) -> KnownBefore {
        KnownBefore {
            kept: None,
            epoch: self.epoch.load(Ordering::Acquire),
        }
    }

    /// Keeps `told` where it is surely the newest answer: in place of the very entry kept `before`
    /// its request, or where the store has told nothing, then or since, and nothing was written
    /// since. Any other answer may be newer, and one gone since may have been. Unseen: where
    /// nothing was kept before, a newer answer both kept and evicted meanwhile.
    fn remember(&self, told: &Arc<KnownFile>, before: &KnownBefore) {
        use KnownEntry::Verified;
        let key = Self::key(&told.meta.location);
        // Most answers tell nothing new. Checked without the lock, for the reason `before` gives.
        let tells_nothing_new =
            |kept: &KnownEntry| matches!(kept, Verified(kept) if kept.tells_as_much(told));
        if self.metas.read(key, tells_nothing_new) == Some(true) {
            return;
        }
        let mut writes = self.lock_writes();
        let kept = self.metas.read(key, Clone::clone);
        let keeps_told = match (&before.kept, &kept) {
            // Its path wasn't written since: a write forgets the entry.
            (Some(before), Some(kept)) if Arc::ptr_eq(before.file(), kept.file()) => true,
            (Some(Verified(_)), _) | (_, Some(Verified(_))) => false,
            _ => self.epoch.load(Ordering::Acquire) == before.epoch,
        };
        if !keeps_told {
            return;
        }
        writes.inserts += 1;
        let previous = self.metas.insert(key, Verified(Arc::clone(told)));
        drop(writes);
        drop(previous);
    }

    fn remember_listed(&self, file: Arc<KnownFile>) -> (Arc<KnownFile>, bool) {
        let mut writes = self.lock_writes();
        let key = Self::key(&file.meta.location);
        let bypass_cache = writes.is_written(key);
        let kept = self.metas.read(key, |entry| match entry {
            KnownEntry::Verified(kept) => Some((Arc::clone(kept), false)),
            // Opened before: a GET may have told its attributes.
            KnownEntry::Listed(kept) if kept.meta == file.meta => {
                Some((Arc::clone(kept), bypass_cache))
            }
            KnownEntry::Listed(_) => None,
        });
        if let Some(kept) = kept.flatten() {
            drop(writes);
            drop(file);
            return kept;
        }
        writes.inserts += 1;
        let previous = self
            .metas
            .insert(key, KnownEntry::Listed(Arc::clone(&file)));
        drop(writes);
        drop(previous);
        (file, bypass_cache)
    }

    fn forget_write(&self, location: &Path) {
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        writes.record_write(key);
        self.epoch.fetch_add(1, Ordering::Release);
        let removed = self.metas.remove(key);
        drop(writes);
        drop(removed);
    }

    fn forget_in_flight<'p>(
        &self,
        clear_all: bool,
        paths: impl IntoIterator<Item = &'p Path>,
        swept_inserts: Option<u64>,
    ) -> u64 {
        let writes = self.lock_writes();
        let inserts = writes.inserts;
        self.epoch.fetch_add(1, Ordering::Release);
        if swept_inserts == Some(inserts) {
            return inserts;
        }
        if clear_all {
            self.metas.retain(|_, _| false);
            drop(writes);
        } else {
            let mut removed = Vec::new();
            for path in paths {
                if let Some(entry) = self.metas.remove(Self::key(path)) {
                    removed.push(entry);
                }
            }
            drop(writes);
            drop(removed);
        }
        inserts
    }

    /// Forgets the path's entry if `stale`. With no entry, answers under way are not kept either.
    fn forget_if(&self, location: &Path, stale: impl FnOnce(&KnownEntry) -> bool) {
        let key = Self::key(location);
        let writes = self.lock_writes();
        if self.metas.read(key, stale) == Some(false) {
            return;
        }
        self.epoch.fetch_add(1, Ordering::Release);
        let removed = self.metas.remove(key);
        drop(writes);
        drop(removed);
    }

    /// Forgets an entry that shows to be of another version than the store's: of it, a read under
    /// `conditions` wouldn't have failed with `error`.
    fn forget_on_error(
        &self,
        location: &Path,
        conditions: &GetOptions,
        error: &object_store::Error,
    ) {
        use object_store::Error::{NotFound, NotModified, Precondition};
        if matches!(
            error,
            NotFound { .. } | NotModified { .. } | Precondition { .. }
        ) {
            self.forget_if(location, |entry| {
                let failed = conditions.check_preconditions(&entry.file().meta).err();
                failed.map(|failed| discriminant(&failed)) != Some(discriminant(error))
            });
        }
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
    /// `range` through the cache, or `None` if it can't serve the file: without an e_tag, or once
    /// it has changed.
    async fn read_cached(&self, range: Range<u64>) -> object_store::Result<Option<Bytes>> {
        let meta = &self.file.meta;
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
        self.read_through_slow(range, intent).await
    }

    /// As `read_cached`, after its look for a resident block.
    pub(super) async fn read_through_slow(
        &self,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> object_store::Result<Option<Bytes>> {
        let meta = &self.file.meta;
        let Some(e_tag) = meta.e_tag.as_deref() else {
            return Ok(None);
        };
        let path = meta.location.as_ref().as_bytes();
        let read = self
            .cache
            .read_through_slow(self, path, e_tag, meta.size, range, intent);
        match read.await {
            Err(object_store::Error::Precondition { .. }) => Ok(None),
            result => result,
        }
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
        let before = known.before(&self.file.meta.location);
        let options = GetOptions {
            range: Some(GetRange::Bounded(range)),
            if_match: self.file.meta.e_tag.clone(),
            extensions: self.extensions.clone(),
            ..Default::default()
        };
        let answer = self
            .cache
            .inner
            .backend
            .inner
            .get_opts(&self.file.meta.location, options)
            .await?;
        let told = Arc::new(KnownFile::told_by(&self.file.meta.location, &answer));
        known.remember(&told, &before);
        if told.has_bytes_of(&self.file.meta) && !self.file.tells_as_much(&told) {
            // Its own readers take it from here, whatever becomes of the entry remembered.
            let later = (told.meta.clone(), answer.attributes.clone());
            let _ = self.file.later.set(later);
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
        let known = &self.cache.inner.backend.known;
        let conditions = GetOptions::new().with_if_match(self.file.meta.e_tag.clone());
        known.forget_on_error(&self.file.meta.location, &conditions, error);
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
            known.remember(&verified("keep"), &known.before(&keep));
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
            failing.failed();
            assert!(known.get(&keep).is_none(), "overflowed error clears metas");
        });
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
                files.forget_write(&Path::from("a"));
                job.join().unwrap();
            },
            Some(100),
        );
    }
}
