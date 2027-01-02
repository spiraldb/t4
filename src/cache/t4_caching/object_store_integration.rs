use std::fmt;
use std::future::poll_fn;
use std::ops::Range;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::future::ready;
use futures_util::stream::BoxStream;
use futures_util::stream::StreamExt;
use futures_util::stream::{self};
use futures_util::task::ArcWake;
use futures_util::task::waker_ref;
use object_store::CopyOptions;
use object_store::Extensions;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::OBJECT_STORE_COALESCE_DEFAULT;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::PutMode;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::PutResult;
use object_store::RenameOptions;
use object_store::UploadPart;
use object_store::coalesce_ranges;
use object_store::path::Path;

use super::Cache;
use super::CacheBuilder;
use super::known_files::EntityTag;
use super::known_files::ForgetOnDrop;
use super::known_files::HeadGeneration;
use super::known_files::InFlightDeletes;
use super::known_files::KnownBeforeSnapshot;
use super::known_files::KnownFile;
use super::known_files::KnownFiles;
use super::known_files::ObservedFileStream;
use super::write_staging::MultipartStaging;
use super::write_staging::WriteStagingBudget;
use crate::cache::BLOCK_SIZE_U64;
#[cfg(all(
    unix,
    any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated))
))]
use crate::cache::cache_stores::CacheStore;
use crate::cache::network::RangeReader;
use crate::cache::policy::ReadIntent;
#[cfg(feature = "__verify")]
use crate::cache::policy::Tier;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::ObjectCache;
use crate::cache::storage::PathTable;
#[cfg(feature = "__fuzz")]
use crate::cache::storage::VersionBytes;
use crate::cache::storage::VersionHint;
use crate::io::WakerSlots;
use crate::io::error as io_error;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::Ordering;

pub(super) struct ObjectBackend {
    inner: Arc<dyn ObjectStore>,
    known: Arc<KnownFiles>,
    heads: Box<[HeadStripe]>,
    staging: WriteStagingBudget,
    cache: Cache,
}

enum KnownProbe {
    Cold,
    NeedsSync(Arc<KnownFile>),
    Ready(Arc<KnownFile>),
}

type HeadResult = object_store::Result<Arc<KnownFile>>;
type HeadRequest = BoxFuture<'static, object_store::Result<GetResult>>;
type HeadStripe = Mutex<Vec<Arc<HeadFlight>>>;

struct HeadFlight {
    location: Path,
    generation: HeadGeneration,
    before: KnownBeforeSnapshot,
    state: Mutex<FlightState>,
}

#[derive(Clone)]
enum FlightAnswer {
    Found(Arc<KnownFile>),
    Failed,
    Panicked,
}

#[derive(Default)]
struct FlightState {
    request: Option<HeadRequest>,
    notified: bool,
    active: usize,
    parked: WakerSlots,
    answer: Option<FlightAnswer>,
}

impl FlightState {
    // A wake during poll stays pending until the driver puts the request back.
    fn ready_waiters(&mut self) -> Vec<Waker> {
        if self.notified && self.request.is_some() {
            self.parked.take_all()
        } else {
            Vec::new()
        }
    }
}

impl HeadFlight {
    fn lock(&self) -> MutexGuard<'_, FlightState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl ArcWake for HeadFlight {
    fn wake_by_ref(flight: &Arc<Self>) {
        let waiters = {
            let mut state = flight.lock();
            state.notified = true;
            state.ready_waiters()
        };
        WakerSlots::wake_all(waiters);
    }
}

struct HeadWaiter<'a> {
    stripe: &'a HeadStripe,
    flight: Arc<HeadFlight>,
    slot: Option<u64>,
    driving: bool,
    answer: FlightAnswer,
}

impl ObjectBackend {
    fn join_head(&self, location: &Path) -> HeadWaiter<'_> {
        let (before, generation) = self.known.before_head(location);
        let stripe = &self.heads[generation.stripe() % self.heads.len()];
        let mut flights = stripe.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(flight) = flights
            .iter()
            .find(|flight| flight.location == *location && flight.generation == generation)
        {
            flight.lock().active += 1;
            return HeadWaiter {
                stripe,
                flight: Arc::clone(flight),
                slot: None,
                driving: false,
                answer: FlightAnswer::Panicked,
            };
        }
        let flight = Arc::new(HeadFlight {
            location: location.clone(),
            generation,
            before,
            state: Mutex::new(FlightState {
                active: 1,
                ..FlightState::default()
            }),
        });
        flights.push(Arc::clone(&flight));
        HeadWaiter {
            stripe,
            flight,
            slot: None,
            driving: true,
            answer: FlightAnswer::Panicked,
        }
    }

    fn record_head(
        &self,
        location: &Path,
        before: &KnownBeforeSnapshot,
        result: object_store::Result<GetResult>,
    ) -> HeadResult {
        match result {
            Ok(head) => Ok(self.known.remember_answer(location, &head, before)),
            Err(error) => {
                if matches!(error, object_store::Error::NotFound { .. }) {
                    self.known.forget_path(location);
                }
                Err(error)
            }
        }
    }
}

impl HeadWaiter<'_> {
    fn poll(
        &mut self,
        backend: &ObjectBackend,
        cx: &mut Context<'_>,
    ) -> Poll<object_store::Result<FlightAnswer>> {
        let mut request: HeadRequest = if self.driving {
            // get_opts borrows both arguments. Keep them alive across driver changes.
            let store = Arc::clone(&backend.inner);
            let flight = Arc::clone(&self.flight);
            Box::pin(async move {
                store
                    .as_ref()
                    .get_opts(&flight.location, GetOptions::new().with_head(true))
                    .await
            })
        } else {
            let mut state = self.flight.lock();
            if let Some(answer) = &state.answer {
                return Poll::Ready(Ok(answer.clone()));
            }
            let notified = state.notified;
            let Some(request) = state.request.take_if(|_| notified) else {
                if state.parked.is_current(self.slot, cx.waker()) {
                    return Poll::Pending;
                }
                drop(state);
                return self.park(cx, None);
            };
            state.notified = false;
            self.driving = true;
            request
        };

        let waker = waker_ref(&self.flight);
        match request.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Pending => self.park(cx, Some(request)),
            Poll::Ready(result) => {
                let result =
                    backend.record_head(&self.flight.location, &self.flight.before, result);
                self.answer = result
                    .as_ref()
                    .ok()
                    .cloned()
                    .map_or(FlightAnswer::Failed, FlightAnswer::Found);
                Poll::Ready(result.map(FlightAnswer::Found))
            }
        }
    }

    fn park(
        &mut self,
        cx: &Context<'_>,
        request: Option<HeadRequest>,
    ) -> Poll<object_store::Result<FlightAnswer>> {
        // Waker callbacks can reenter the store. Check completion again after the clone.
        let waker = cx.waker().clone();
        let mut state = self.flight.lock();
        if let Some(answer) = &state.answer {
            return Poll::Ready(Ok(answer.clone()));
        }
        if let Some(request) = request {
            state.request = Some(request);
            self.driving = false;
        }
        let old = state.parked.register(&mut self.slot, waker);
        let waiters = state.ready_waiters();
        drop(state);
        drop(old);
        WakerSlots::wake_all(waiters);
        Poll::Pending
    }
}

impl Drop for HeadWaiter<'_> {
    fn drop(&mut self) {
        // Join and last drop both lock the stripe first. A waiter cannot join a cancelled HEAD.
        let mut flights = self.stripe.lock().unwrap_or_else(PoisonError::into_inner);
        if self.driving {
            flights.retain(|flight| !Arc::ptr_eq(flight, &self.flight));
            // Without peers or retained wakers, the last Arc drops the entire state.
            if Arc::get_mut(&mut self.flight).is_some() {
                return;
            }
        }
        let mut state = self.flight.lock();
        state.active -= 1;
        if !self.driving && state.active == 0 {
            flights.retain(|flight| !Arc::ptr_eq(flight, &self.flight));
        }
        drop(flights);

        if state.active == 0 {
            // Break the request/waker cycle and release the answer even if the store keeps a waker.
            let retired = std::mem::take(&mut *state);
            drop(state);
            drop(retired);
        } else if self.driving {
            // A panic leaves the default answer in place.
            state.answer = Some(std::mem::replace(&mut self.answer, FlightAnswer::Panicked));
            let waiters = state.parked.take_all();
            drop(state);
            WakerSlots::wake_all(waiters);
        } else {
            let old = state.parked.clear_slot(&mut self.slot);
            drop(state);
            drop(old);
        }
    }
}

/// Caches reads from an [`ObjectStore`] in memory and optionally on disk, and implements
/// [`ObjectStore`] itself. A clone shares the cache.
///
/// Concurrent cold metadata probes (`HEAD`) for the same path share one in-flight `HEAD` when
/// [`Extensions`] is empty.
/// Sharing applies within one observation and invalidation generation.
/// Waiters receive the probe's metadata unless the cache holds a newer verified entry when they
/// poll.
/// If that probe fails, each waiting caller issues its own `HEAD` request so store errors do not
/// serialize.
/// An intervening write or invalidation advances the generation so later metadata requests use a
/// new probe.
/// Probes with non-empty [`Extensions`] run independently.
///
/// With a strong ETag, [`ObjectStore::get_ranges`] merges ranges that overlap or occupy adjacent pages.
/// Otherwise it merges gaps up to [`OBJECT_STORE_COALESCE_DEFAULT`] (1 MiB).
/// When [`CacheBuilder::with_zero_copy_min_bytes`] is nonzero, `get_ranges` copies split
/// sub-slices shorter than that threshold into tight page-aligned buffers.
#[derive(Clone)]
pub struct T4Caching {
    backend: Arc<ObjectBackend>,
}

impl CacheBuilder<T4Caching> {
    /// Sets the byte budget for best-effort write-through across this cache and its clones.
    /// Zero disables write-through by default. A positive budget such as `64 << 20` enables it.
    ///
    /// The cache can admit committed single-part and multipart writes with a strong ETag of at most 1,024 bytes.
    /// All clones share the byte budget and a limit of 16,384 pieces.
    /// A cache error or a budget limit cannot cause a committed remote write to fail.
    ///
    /// [`PutResult`] carries no `last_modified`, so writes invalidate cached metadata, and
    /// write-through admits data blocks and does not populate the metadata cache.
    /// On cold metadata, the first valid in-bounds unconditional read issues one `HEAD` and zero
    /// body `GET`s while blocks stay resident.
    /// Any conditional read on cold metadata forwards to the inner store.
    /// Concurrent writes to the same path can displace the cached mapping and require a `GET`.
    ///
    /// The metadata cache can hold a verified strong-ETag entry with cached attributes, such as
    /// after one `HEAD`.
    /// While that metadata and its blocks stay cached, valid in-bounds unconditional reads issue
    /// zero inner requests.
    /// Body reads with that single matching strong `If-Match` ETag also issue zero inner requests
    /// while metadata and blocks stay cached.
    /// If only `LIST` supplied metadata and all requested blocks remain resident, `get` and
    /// `get_opts` issue one `HEAD` for attributes.
    /// [`T4Caching::get_range`] and [`FileHandle::read`](crate::FileHandle::read) need no
    /// attributes.
    ///
    /// Unconditional reads whose range crosses the cached size refresh metadata via `HEAD`.
    /// With a verified entry, matching `If-Match` reads clamp the range end to the pinned size.
    /// Those reads reject a range start at or beyond EOF locally without a `HEAD`.
    /// All other conditional options, including `If-Match: *`, multi-tag or weak `If-Match`, and
    /// conditional `HEAD`, forward to the inner store.
    /// Any request with an explicit [`GetOptions::version`] also forwards to the inner store.
    ///
    /// If a concurrent probe or listing runs during a write, the cache can issue a `HEAD` before
    /// admission.
    /// A failed probe skips admission and preserves the result of the write.
    ///
    /// Write-through populates the local cache or the cache in the shared owner process.
    /// Connected shared clients skip payload staging and queue path retirement on the owner.
    pub fn with_write_through(mut self, max_staged_bytes: u64) -> Self {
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
    /// Creates a [`CacheBuilder`] that wraps `inner`.
    ///
    /// The cache treats objects as immutable outside this instance. Writes through this instance
    /// invalidate old data. Conditional responses and reads past EOF can also reveal external
    /// changes. A handle from [`Self::open_listed`] can pin a different ETag and size without a
    /// metadata request.
    ///
    /// Call [`Self::invalidate`] or [`Self::invalidate_all`] after external writes or deletes.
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
    pub fn builder(inner: Arc<dyn ObjectStore>) -> CacheBuilder<Self> {
        CacheBuilder::new(|resources| {
            let known = Arc::new(KnownFiles::new(
                resources.known_files_capacity,
                Arc::downgrade(&resources.cache.cache_store),
            ));
            Self {
                backend: Arc::new(ObjectBackend {
                    inner,
                    known,
                    heads: (0..64).map(|_| HeadStripe::default()).collect(),
                    staging: WriteStagingBudget::new(resources.write_through_limit),
                    cache: resources.cache,
                }),
            }
        })
        .with_write_through(0)
    }

    /// This method returns a lock-free snapshot of this cache and its clones without I/O or IPC.
    /// [`CacheStats`](crate::CacheStats) describes the scope and cost of the snapshot.
    pub fn stats(&self) -> crate::CacheStats {
        self.backend.cache.stats()
    }

    /// Reads `range` of `location` and skips [`Attributes`](object_store::Attributes) that
    /// `get_range` discards.
    /// When only a listing supplied metadata and all requested blocks stay resident, this avoids
    /// the extra `HEAD` that [`object_store::ObjectStoreExt::get_range`] sends via
    /// [`ObjectStore::get_opts`].
    pub async fn get_range(
        &self,
        location: &Path,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        let mut probe = self.probe_known_file(location);
        let mut checked = false;
        // Bound retries under repeated writes. Only a miss checks the final snapshot.
        for _ in 0..2 {
            let KnownProbe::Ready(file) = &probe else {
                break;
            };
            if range.start >= range.end || Self::bounded_crosses_eof(&range, file.meta().size) {
                break;
            }
            match self.backend.cached_block(file, range.clone(), None) {
                CachedBlock::Hit(bytes) => return Ok(bytes),
                CachedBlock::Miss => {
                    checked = true;
                    break;
                }
                CachedBlock::Uncacheable => break,
                CachedBlock::Superseded => probe = self.probe_known_file(location),
            }
        }
        self.read_bytes_miss(location, range, probe, checked).await
    }

    /// Returns the size of `location` from the block-cache path index and sends no request to the
    /// inner store.
    ///
    /// A shared client queries the owner and returns `None` when absent or when the owner is
    /// unavailable. This queries block-cache entries rather than object metadata. A `HEAD` or
    /// listing alone does not populate the path index unless a read, write-through admission, or
    /// persistence-log replay indexed the path. A file changed externally reports the cached
    /// version's size.
    pub async fn known_size(&self, location: &Path) -> Option<u64> {
        self.backend
            .cache
            .known_size(location.as_ref().as_bytes(), None)
            .await
    }

    /// Invalidates all cached versions of `location` without a change to the underlying object.
    ///
    /// Use this method after an external write or delete.
    ///
    /// This instance and its clones discard the metadata and retire the blocks for the path.
    /// Earlier metadata probes cannot restore the old entry. Pending writes lose admission to the cache.
    /// Existing handles retain their metadata and their original read conditions.
    ///
    /// A connected shared client waits for the owner to confirm retirement.
    /// If the owner is unavailable, the client retains the request for retry.
    /// Other instances keep their own metadata.
    pub async fn invalidate(&self, location: &Path) {
        self.backend.known.forget_path(location);
        self.backend.known.sync_forgets().await;
    }

    /// Invalidates all cached metadata and blocks without a change to the underlying objects.
    ///
    /// This method applies the guarantees of [`Self::invalidate`] to every path at once.
    /// It fences earlier metadata probes and cancels all pending write admissions for this instance.
    /// A connected shared client waits for the owner to confirm retirement of all blocks.
    /// Other instances keep their own metadata.
    pub async fn invalidate_all(&self) {
        self.backend.known.forget_all_paths();
        self.backend.known.sync_forgets().await;
    }

    /// Drains pending disk writes, closes disk allocation, and flushes the persistence log.
    ///
    /// In simulation mode, this performs a clean shutdown, unlike `Drop` or
    /// `Simulation::crash_process`.
    /// In multiprocess shared mode, the owner shuts down the disk tier.
    /// A shared client flushes pending retirements on best effort when an owner is reachable, then
    /// disconnects cleanly.
    /// If disconnected with no reachable owner, a shared client still returns `Ok(())`.
    pub async fn shutdown(&self) -> crate::Result<()> {
        self.backend.cache.shutdown().await
    }

    pub(super) fn handle_backend(&self) -> Arc<ObjectBackend> {
        Arc::clone(&self.backend)
    }

    #[cfg(feature = "__verify")]
    pub(super) fn check_at_rest(&self) -> Result<Vec<(Tier, crate::cache::ChunkId)>, String> {
        self.backend
            .staging
            .wait_until_at_rest(std::time::Duration::ZERO)?;
        self.backend.cache.check_at_rest()
    }

    #[cfg(feature = "__verify")]
    pub(super) fn wait_until_at_rest(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Vec<(Tier, crate::cache::ChunkId)>, String> {
        let start = std::time::Instant::now();
        self.backend.staging.wait_until_at_rest(timeout)?;
        self.backend
            .cache
            .wait_until_at_rest(timeout.saturating_sub(start.elapsed()))
    }

    #[cfg(feature = "__fuzz")]
    pub(super) async fn check_what_a_kill_keeps(
        &self,
        expected: &VersionBytes<'_>,
    ) -> Result<(), String> {
        self.backend.cache.check_what_a_kill_keeps(expected).await
    }

    #[cfg(feature = "__verify")]
    pub(super) fn abandon_persistence(&self) {
        self.backend.cache.abandon_persistence();
    }

    #[cfg(all(
        unix,
        any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated))
    ))]
    pub(in crate::cache) fn cache_store(&self) -> Arc<CacheStore> {
        self.backend.cache.cache_store()
    }

    #[cfg(all(unix, test, feature = "shuttle"))]
    pub(super) fn network(&self) -> &super::Network {
        &self.backend.cache.network
    }

    #[cfg(all(unix, test))]
    pub(super) fn known_files_len(&self) -> usize {
        self.backend.known.len()
    }

    #[cfg(all(unix, test))]
    pub(in crate::cache) fn known_files_capacity(&self) -> usize {
        self.backend.known.capacity().get()
    }

    #[cfg(all(unix, test))]
    pub(super) fn known_files_queue_len(&self) -> usize {
        self.backend.known.queue_len()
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

    #[cfg(all(
        unix,
        feature = "shuttle",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    pub(super) fn verified_file(&self, path: &Path) -> Option<Arc<KnownFile>> {
        self.backend.known.get(path)
    }

    #[cfg(all(unix, test, feature = "shuttle"))]
    pub(super) fn remember_without_sync(&self, path: &Path, answer: &GetResult) {
        let known = &self.backend.known;
        known.remember_answer(path, answer, &known.before(path));
    }

    #[cold]
    async fn get_ranges_miss(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
        probe: KnownProbe,
    ) -> object_store::Result<Vec<Bytes>> {
        const MAX_ATTEMPTS: usize = 3;
        let (mut file, mut cached) = self
            .resolve_known_file(location, probe, &Extensions::default())
            .await?;
        for attempt in 0..MAX_ATTEMPTS {
            if cached
                && ranges
                    .iter()
                    .any(|range| Self::bounded_crosses_eof(range, file.meta().size))
            {
                file = self
                    .refresh_metadata(location, &Extensions::default())
                    .await?;
            }
            cached = false;
            let clamped: Vec<Range<u64>> = ranges
                .iter()
                .map(|range| {
                    ObjectRead::bytes_of(&GetRange::Bounded(range.clone()), file.meta().size)
                })
                .collect::<object_store::Result<_>>()?;
            let tagged = file.strong_etag().is_some();
            let result = if tagged {
                let extensions = Extensions::new();
                let reader = ObjectRead::new(&self.backend, &file, &extensions, None);
                let cacheable = file.is_live_verified() || self.backend.can_read_cache(file.meta());
                reader.read_ranges(&clamped, cacheable).await
            } else {
                let reader = UntaggedSpans {
                    store: &self.backend,
                    file: &file,
                    observed_version: OnceLock::new(),
                };
                reader.read_ranges(&clamped).await
            };
            match result {
                Ok(results) => return Ok(results),
                Err(error) if attempt + 1 == MAX_ATTEMPTS => return Err(error),
                Err(object_store::Error::Precondition { .. }) => {}
                Err(object_store::Error::NotFound { .. })
                    if !tagged && file.meta().version.is_some() => {}
                Err(error) => return Err(error),
            }
            file = self
                .refresh_metadata(location, &Extensions::default())
                .await?;
        }
        unreachable!("final attempt returns directly")
    }

    fn bounded_crosses_eof(range: &Range<u64>, size: u64) -> bool {
        !range.is_empty() && range.end > size
    }

    fn range_crosses_eof(range: &GetRange, size: u64) -> bool {
        match range {
            GetRange::Bounded(range) => Self::bounded_crosses_eof(range, size),
            GetRange::Offset(off) => *off >= size,
            GetRange::Suffix(n) => *n > size || size == 0,
        }
    }

    pub(super) fn remember_listed(&self, listed: ObjectMeta) -> Arc<KnownFile> {
        self.backend.known.remember_listed(listed)
    }

    // Keep the HEAD and shared barrier futures out of warm adapter reads.
    #[inline]
    fn probe_known_file(&self, location: &Path) -> KnownProbe {
        match self.backend.known.get(location) {
            None => KnownProbe::Cold,
            Some(file) if self.backend.needs_retirement_sync(&file) => KnownProbe::NeedsSync(file),
            Some(file) => KnownProbe::Ready(file),
        }
    }

    #[inline]
    pub(super) async fn known_file(
        &self,
        location: &Path,
        extensions: &Extensions,
    ) -> object_store::Result<(Arc<KnownFile>, bool)> {
        match self.probe_known_file(location) {
            KnownProbe::Ready(file) => Ok((file, true)),
            probe => Box::pin(self.resolve_known_file(location, probe, extensions)).await,
        }
    }

    /// A canceled probe can publish metadata before the owner acknowledges its retirement.
    #[cold]
    async fn resolve_known_file(
        &self,
        location: &Path,
        probe: KnownProbe,
        extensions: &Extensions,
    ) -> object_store::Result<(Arc<KnownFile>, bool)> {
        let (file, cached) = match probe {
            KnownProbe::Ready(file) => return Ok((file, true)),
            KnownProbe::NeedsSync(file) => (file, true),
            KnownProbe::Cold => {
                let told = self.ask_store(location, extensions).await?;
                (self.backend.known.get(location).unwrap_or(told), false)
            }
        };
        self.backend.sync_retirement(&file).await;
        Ok((file, cached))
    }

    #[cold]
    fn refresh_metadata<'a>(
        &'a self,
        location: &'a Path,
        extensions: &'a Extensions,
    ) -> BoxFuture<'a, object_store::Result<Arc<KnownFile>>> {
        Box::pin(self.ask_store(location, extensions))
    }

    /// The store's own answer, whether or not it is kept.
    async fn ask_store(
        &self,
        location: &Path,
        extensions: &Extensions,
    ) -> object_store::Result<Arc<KnownFile>> {
        let backend = &self.backend;
        let result = loop {
            if extensions.is_empty() {
                let mut waiter = backend.join_head(location);
                match poll_fn(|cx| waiter.poll(backend, cx)).await {
                    Ok(FlightAnswer::Found(file)) => break Ok(file),
                    Err(error) => break Err(error),
                    Ok(FlightAnswer::Panicked) => continue,
                    // Each peer needs its own store error. A second flight serializes failures.
                    Ok(FlightAnswer::Failed) => {}
                }
            }
            let before = backend.known.before(location);
            let options = GetOptions::new()
                .with_head(true)
                .with_extensions(extensions.clone());
            let head = backend.inner.as_ref().get_opts(location, options).await;
            break backend.record_head(location, &before, head);
        };
        if result.is_ok() || matches!(result, Err(object_store::Error::NotFound { .. })) {
            backend.cache.cache_store.sync_forgets().await;
        }
        result
    }

    /// `file` once its attributes are known, with a HEAD if nothing told them yet. The store may
    /// answer with another version.
    async fn with_attributes(
        &self,
        file: &Arc<KnownFile>,
        extensions: &Extensions,
    ) -> object_store::Result<Arc<KnownFile>> {
        if file.attributes().is_some() {
            return Ok(Arc::clone(file));
        }
        let file = self.backend.known.refreshed(file);
        if file.attributes().is_some() {
            self.backend.sync_retirement(&file).await;
            return Ok(file);
        }
        self.refresh_metadata(&file.meta().location, extensions)
            .await
    }

    #[cold]
    fn read_bytes_miss<'a>(
        &'a self,
        location: &'a Path,
        range: Range<u64>,
        probe: KnownProbe,
        checked: bool,
    ) -> BoxFuture<'a, object_store::Result<Bytes>> {
        Box::pin(async move {
            let (mut file, cached) = self
                .resolve_known_file(location, probe, &Extensions::default())
                .await?;
            let refresh = cached && Self::bounded_crosses_eof(&range, file.meta().size);
            if refresh {
                file = self.ask_store(location, &Extensions::default()).await?;
            }
            if let Ok(known) = ObjectRead::bounded_bytes_of(range.clone(), file.meta().size) {
                let extensions = Extensions::new();
                let reader = ObjectRead::new(&self.backend, &file, &extensions, None)
                    .with_clamped_eof(known.end < range.end);
                let result = if checked && !refresh {
                    // Keep the network future out of the allocation for a cold HEAD and a RAM hit.
                    match reader.read_through_checked_miss(known.clone()).await {
                        Ok(Some(bytes)) => Ok(bytes),
                        Ok(None) => reader.fetch_direct(known).await,
                        Err(error) => Err(error),
                    }
                } else {
                    reader.read_pinned(known).await
                };
                match result {
                    Ok(bytes) => return Ok(bytes),
                    Err(object_store::Error::Precondition { .. }) => {}
                    Err(error) => return Err(error),
                }
            }
            Box::pin(self.forward_bytes(location, range)).await
        })
    }

    #[cold]
    async fn forward_bytes(
        &self,
        location: &Path,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        let options = GetOptions::new().with_range(Some(range));
        self.forward_checked(location, options).await?.bytes().await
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

    /// The first window supplies the headers. Each later poll reads at most one window.
    fn stream_file(
        &self,
        file: Arc<KnownFile>,
        range: Range<u64>,
        first: Bytes,
        extensions: Extensions,
    ) -> GetResult {
        let next = range.start + first.len() as u64;
        let meta = file.meta().clone();
        let attributes = file.attributes().cloned().unwrap_or_default();
        let state = (self.clone(), file, extensions, next..range.end);
        let rest = stream::try_unfold(state, |(store, file, extensions, remaining)| async move {
            if remaining.is_empty() {
                return Ok(None);
            }
            let end = remaining
                .end
                .min(remaining.start.saturating_add(Self::WINDOW));
            store.backend.sync_retirement(&file).await;
            let reader = ObjectRead::new(&store.backend, &file, &extensions, None);
            let bytes = reader.read_pinned(remaining.start..end).await?;
            Ok(Some((bytes, (store, file, extensions, end..remaining.end))))
        });
        GetResult {
            payload: GetResultPayload::Stream(stream::once(ready(Ok(first))).chain(rest).boxed()),
            range,
            meta,
            attributes,
            extensions: Extensions::new(),
        }
    }

    /// Only a request for the current version can update or invalidate the cache.
    #[cold]
    fn forward<'a>(
        &'a self,
        location: &'a Path,
        options: GetOptions,
    ) -> BoxFuture<'a, object_store::Result<GetResult>> {
        Box::pin(self.forward_checked(location, options))
    }

    async fn forward_checked(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let known = &self.backend.known;
        // A historical GET cannot establish the current version or prove its absence.
        let before = options.version.is_none().then(|| known.before(location));
        let conditions = options.clone();
        let response = self.backend.inner.get_opts(location, options).await;
        let answer = match response.and_then(|answer| {
            if let Some(condition) = &conditions.if_match
                && !EntityTag::matches(condition, answer.meta.e_tag.as_deref())
            {
                return Err(object_store::Error::Precondition {
                    path: location.to_string(),
                    source: format!(
                        "ETag {:?} does not match If-Match {condition}",
                        answer.meta.e_tag
                    )
                    .into(),
                });
            }
            Ok(answer)
        }) {
            Ok(answer) => answer,
            Err(error) => {
                if before.is_some() && known.forget_on_error(location, &conditions, &error) {
                    known.sync_forgets().await;
                }
                return Err(error);
            }
        };
        if !conditions.head {
            let expected = match &conditions.range {
                Some(range) => ObjectRead::bytes_of(range, answer.meta.size)?,
                None => 0..answer.meta.size,
            };
            ObjectRead::validate_extent(&answer, &expected).map_err(|reason| {
                object_store::Error::Generic {
                    store: "t4",
                    source: format!("{reason} for {location}").into(),
                }
            })?;
        }
        if let Some(before) = before {
            known.remember_answer(location, &answer, &before);
            known.sync_forgets().await;
        }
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
        let backend = &self.backend;
        let staged = if backend.cache.is_local_owner() {
            backend
                .staging
                .stage_payload(location.as_ref().as_bytes(), &payload)
        } else {
            None
        };
        // Only a staged write can require a HEAD to confirm its admission.
        let can_recheck = staged.is_some();
        let reservation = backend.known.reserve_write(location, staged);
        let update_etag = match &opts.mode {
            // A shared owner can hold a stale version other than the rejected tag.
            PutMode::Update(v) if v.version.is_none() && backend.cache.is_local_owner() => {
                KnownFiles::single_etag(v.e_tag.as_deref()).map(str::to_owned)
            }
            _ => None,
        };
        let extensions = if can_recheck && !opts.extensions.is_empty() {
            opts.extensions.clone()
        } else {
            Extensions::new()
        };
        let result = backend.inner.put_opts(location, payload, opts).await;
        reservation
            .complete(
                result,
                update_etag.as_deref(),
                backend.inner.as_ref(),
                extensions,
            )
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let extensions = opts.extensions.clone();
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
            origin: Arc::clone(&self.backend.inner),
            extensions,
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
        if options.version.is_some() || !Self::serves(&options) {
            return self.forward(location, options).await;
        }
        if options.head {
            let (file, _) = self.known_file(location, &options.extensions).await?;
            let file = self.with_attributes(&file, &options.extensions).await?;
            return Ok(Self::answer(&file, 0..file.meta().size, Bytes::new()));
        }
        let (file, is_listed) = if let Some(expected) = options.if_match.as_deref() {
            let Some((file, listed)) = self.backend.known.get_if_match(location, expected) else {
                return self.forward(location, options).await;
            };
            self.backend.sync_retirement(&file).await;
            // Only the store knows where a suffix starts or whether a caller hint truncates the read.
            if listed
                && match &options.range {
                    None => file.meta().size == 0,
                    Some(GetRange::Suffix(_)) => true,
                    Some(range) => Self::range_crosses_eof(range, file.meta().size),
                }
            {
                return self.forward(location, options).await;
            }
            (file, listed)
        } else {
            let (mut file, cached) = self.known_file(location, &options.extensions).await?;
            if cached
                && options
                    .range
                    .as_ref()
                    .is_some_and(|range| Self::range_crosses_eof(range, file.meta().size))
            {
                file = self.refresh_metadata(location, &options.extensions).await?;
            }
            if file.strong_etag().is_none() {
                return self.forward(location, options).await;
            }
            (file, false)
        };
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

        // Validate the first window before the caller sees the headers.
        let first_end = range.end.min(range.start.saturating_add(Self::WINDOW));
        let capture = ReadCapture::default();
        let bytes = if range.is_empty() {
            // A verified empty read still needs attributes and the retirement barrier below.
            Bytes::new()
        } else {
            let reader = ObjectRead::new(&self.backend, &file, &options.extensions, None)
                .with_capture(&capture);
            match reader.read_cached(range.start..first_end).await {
                Ok(Some(bytes)) => bytes,
                Ok(None) => return self.forward(location, options).await,
                // get_if_match accepts only the exact pinned tag. A store rejection is final.
                // A local mismatch can instead mean that the caller supplied the wrong size.
                Err(object_store::Error::Precondition { .. })
                    if options.if_match.is_none() || (is_listed && capture.saw_mismatch()) =>
                {
                    return self.forward(location, options).await;
                }
                // A speculative block can start past EOF before any GET validates the hint.
                // Stores can report this as a generic error. Retry the caller's exact request.
                Err(object_store::Error::Generic { .. })
                    if is_listed && capture.origin_failed_before_headers() =>
                {
                    let result = self.forward(location, options).await;
                    if result.is_err() {
                        // Discard the hint. A transient error does not invalidate cached bytes.
                        self.backend.known.forget_unverified_hint(&file);
                    }
                    return result;
                }
                Err(error) => return Err(error),
            }
        };

        let told = match capture.into_answer() {
            Some(answer) => answer,
            // A caller hint does not require a HEAD for attributes.
            None if is_listed => self.backend.known.refreshed(&file),
            None => self.with_attributes(&file, &options.extensions).await?,
        };
        self.backend.sync_retirement(&told).await;
        if !told.has_bytes_of(file.meta()) {
            return self.forward(location, options).await;
        }
        if first_end < range.end {
            return Ok(self.stream_file(told, range, bytes, options.extensions));
        }
        Ok(Self::answer(&told, range, bytes))
    }

    /// A strong ETag or a version pins all spans to one object.
    /// Otherwise each span must agree with the initial metadata.
    /// The adapter makes up to three attempts if a condition fails or the pinned version disappears.
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        let mut probe = self.probe_known_file(location);
        for _ in 0..2 {
            let KnownProbe::Ready(file) = &probe else {
                break;
            };
            if ranges
                .iter()
                .any(|range| range.is_empty() || Self::bounded_crosses_eof(range, file.meta().size))
            {
                break;
            }
            match self.backend.cached_read(file, |cache, tag, hint| {
                cache.try_read_resident_ranges(
                    location.as_ref().as_bytes(),
                    tag,
                    file.meta().size,
                    ranges,
                    None,
                    Some(hint),
                )
            }) {
                CachedBlock::Hit(bytes) => return Ok(bytes),
                CachedBlock::Superseded => probe = self.probe_known_file(location),
                CachedBlock::Miss | CachedBlock::Uncacheable => break,
            }
        }
        Box::pin(self.get_ranges_miss(location, ranges, probe)).await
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
    origin: Arc<dyn ObjectStore>,
    extensions: Extensions,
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
        reservation
            .complete(result, None, self.origin.as_ref(), self.extensions.clone())
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        if let Some(staging) = self.staging.take() {
            staging.poison();
        }
        self.upload.abort().await
    }
}

enum CachedBlock<T = Bytes> {
    Hit(T),
    Miss,
    Uncacheable,
    Superseded,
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
        self.cached_read(file, |cache, e_tag, hint| {
            let meta = file.meta();
            cache.try_read_resident_block(
                meta.location.as_ref().as_bytes(),
                e_tag,
                meta.size,
                range,
                intent,
                Some(hint),
            )
        })
    }

    #[inline]
    fn cached_read<T>(
        &self,
        file: &KnownFile,
        read: impl FnOnce(&ObjectCache, &str, &VersionHint) -> Option<T>,
    ) -> CachedBlock<T> {
        let meta = file.meta();
        let Some((e_tag, hint)) = file.cache_identity() else {
            return CachedBlock::Uncacheable;
        };
        if !file.is_live_verified() && !self.can_read_cache(meta) {
            return CachedBlock::Superseded;
        }
        let Some(cache) = self.local_cache() else {
            return CachedBlock::Miss;
        };
        read(cache, e_tag, hint).map_or(CachedBlock::Miss, CachedBlock::Hit)
    }

    #[inline]
    pub(super) async fn sync_retirement(&self, file: &KnownFile) {
        file.sync_retirement(&self.cache.cache_store).await;
    }

    #[inline]
    pub(super) fn direct_local_cache(&self) -> Option<Arc<ObjectCache>> {
        self.cache.direct_local_cache()
    }

    #[inline]
    pub(super) fn local_cache(&self) -> Option<&ObjectCache> {
        self.cache.local_cache()
    }

    pub(super) fn can_read_cache(&self, meta: &ObjectMeta) -> bool {
        self.known.can_read_cache(meta)
    }
}

/// All spans in one attempt must agree with the HEAD and with each other.
struct UntaggedSpans<'a> {
    store: &'a ObjectBackend,
    file: &'a Arc<KnownFile>,
    observed_version: OnceLock<String>,
}

impl UntaggedSpans<'_> {
    async fn read_ranges(&self, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        let min = self.store.cache.zero_copy_min_bytes;
        let mut spans = Vec::new();
        let mut results = coalesce_ranges(
            ranges,
            |merged| {
                if min > 0 {
                    spans.push(merged.clone());
                }
                self.fetch(merged)
            },
            OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await?;
        for (asked, bytes) in ranges.iter().zip(&mut results) {
            if bytes.is_empty() || bytes.len() >= min {
                continue;
            }
            let index = spans.partition_point(|span| span.end <= asked.start);
            if spans[index] != *asked
                && let Ok(copy) = ReadOutput::copy_slice(asked.clone(), bytes)
            {
                *bytes = copy;
            }
        }
        Ok(results)
    }

    async fn fetch(&self, range: Range<u64>) -> object_store::Result<Bytes> {
        let result = self.store.cache.fetch_direct(self, range).await;
        if let Err(error) = &result {
            let known = &self.store.known;
            let meta = self.file.meta();
            if meta.version.is_none() && matches!(error, object_store::Error::NotFound { .. }) {
                known.forget_path(&meta.location);
            } else if !known.forget_if_current(self.file) {
                return result;
            }
            known.sync_forgets().await;
        }
        result
    }
}

impl RangeReader for UntaggedSpans<'_> {
    type Error = object_store::Error;
    type Body<'a>
        = BoxStream<'static, object_store::Result<Bytes>>
    where
        Self: 'a;

    fn path(&self) -> &str {
        self.file.meta().location.as_ref()
    }

    async fn get(&self, range: Range<u64>) -> object_store::Result<Self::Body<'_>> {
        let meta = self.file.meta();
        let options = GetOptions::new()
            .with_range(Some(range.clone()))
            .with_version(meta.version.clone());
        let answer = self.store.inner.get_opts(&meta.location, options).await?;
        let mismatch = |reason: String| object_store::Error::Precondition {
            path: meta.location.to_string(),
            source: reason.into(),
        };
        ObjectRead::validate_extent(&answer, &range).map_err(mismatch)?;
        if !self.file.matches_untagged(&answer.meta) {
            return Err(mismatch("object metadata changed during get_ranges".into()));
        }
        if let Some(version) = &answer.meta.version
            && self.observed_version.get_or_init(|| version.clone()) != version
        {
            return Err(mismatch("object version changed between spans".into()));
        }
        Ok(answer.into_stream())
    }

    fn cache_error(error: io_error::Error) -> object_store::Error {
        ObjectRead::cache_error(error)
    }

    fn wrong_length(message: String) -> object_store::Error {
        ObjectRead::wrong_length(message)
    }
}

/// Concurrent GETs in the first window share the first valid answer and the source of any error.
#[derive(Default)]
struct ReadCapture {
    answer: OnceLock<Arc<KnownFile>>,
    mismatch: AtomicBool,
    origin_generic: AtomicBool,
}

impl ReadCapture {
    fn record_answer(&self, answer: Arc<KnownFile>) {
        drop(self.answer.set(answer));
    }

    fn into_answer(self) -> Option<Arc<KnownFile>> {
        self.answer.into_inner()
    }

    fn note_mismatch(&self) {
        self.mismatch.store(true, Ordering::Relaxed);
    }

    fn saw_mismatch(&self) -> bool {
        self.mismatch.load(Ordering::Relaxed)
    }

    fn note_origin_error(&self, error: &object_store::Error) {
        if matches!(error, object_store::Error::Generic { .. }) {
            self.origin_generic.store(true, Ordering::Relaxed);
        }
    }

    fn origin_failed_before_headers(&self) -> bool {
        self.answer.get().is_none() && self.origin_generic.load(Ordering::Relaxed)
    }
}

pub(super) struct ObjectRead<'a> {
    capture: Option<&'a ReadCapture>,
    // Only get_range must recover the original range if the object grows.
    clamped_eof: bool,
    store: &'a ObjectBackend,
    file: &'a Arc<KnownFile>,
    extensions: &'a Extensions,
    intent: Option<ReadIntent>,
}

impl<'a> ObjectRead<'a> {
    fn validate_extent(answer: &GetResult, expected: &Range<u64>) -> Result<(), String> {
        if answer.range != *expected {
            return Err(format!(
                "inner store returned range {:?}, expected {expected:?}",
                answer.range
            ));
        }
        Ok(())
    }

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
            capture: None,
            clamped_eof: false,
            store,
            file,
            extensions,
            intent: intent.or_else(|| extensions.get::<ReadIntent>().copied()),
        }
    }

    fn with_clamped_eof(mut self, clamped_eof: bool) -> Self {
        self.clamped_eof = clamped_eof;
        self
    }

    fn with_capture(mut self, capture: &'a ReadCapture) -> Self {
        self.capture = Some(capture);
        self
    }

    pub(super) async fn read_ranges(
        &self,
        ranges: &[Range<u64>],
        cacheable: bool,
    ) -> object_store::Result<Vec<Bytes>> {
        let meta = self.file.meta();
        let tag = self.file.strong_etag().filter(|_| cacheable);
        self.store
            .cache
            .read_ranges_miss(
                self,
                meta.location.as_ref().as_bytes(),
                tag,
                meta.size,
                ranges,
                self.intent,
            )
            .await
    }

    async fn read_pinned(&self, range: Range<u64>) -> object_store::Result<Bytes> {
        if let Some(bytes) = self.read_cached(range.clone()).await? {
            return Ok(bytes);
        }
        self.fetch_direct(range).await
    }

    /// Returns `None` for a file without a strong ETag or a file that the cache cannot serve.
    /// A different verified version in `KnownFiles` also bypasses the cache.
    pub(super) async fn read_cached(
        &self,
        range: Range<u64>,
    ) -> object_store::Result<Option<Bytes>> {
        match self
            .store
            .cached_block(self.file, range.clone(), self.intent)
        {
            CachedBlock::Hit(bytes) => return Ok(Some(bytes)),
            CachedBlock::Uncacheable | CachedBlock::Superseded => return Ok(None),
            CachedBlock::Miss => {}
        }
        // Keep the CachedBlock out of the future across the await.
        self.read_through_checked_miss(range).await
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
        let Some(e_tag) = self.file.strong_etag() else {
            return Ok(None);
        };
        let path = meta.location.as_ref().as_bytes();
        self.store
            .cache
            .read_through_slow(self, path, e_tag, meta.size, range, self.intent)
            .await
    }

    #[cold]
    pub(super) fn fetch_direct(
        &self,
        range: Range<u64>,
    ) -> BoxFuture<'_, object_store::Result<Bytes>> {
        self.store.cache.fetch_direct(self, range)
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
        let tag = self.file.strong_etag();
        let options = GetOptions {
            range: Some(GetRange::Bounded(range.clone())),
            if_match: tag.map(str::to_owned),
            extensions,
            ..Default::default()
        };
        let answer = match self.store.inner.get_opts(&meta.location, options).await {
            Ok(answer) => answer,
            Err(error) => {
                if let Some(capture) = self.capture {
                    capture.note_origin_error(&error);
                }
                let conditions = GetOptions::new().with_if_match(tag);
                if known.forget_on_error(&meta.location, &conditions, &error) {
                    self.file.clear_detached_hint();
                    known.sync_forgets().await;
                }
                return Err(error);
            }
        };
        self.file.clear_detached_hint();
        let mismatch = match Self::validate_extent(&answer, &range) {
            Err(reason) => Some(reason),
            Ok(()) if tag.is_none() && self.clamped_eof && answer.meta.size > range.end => {
                Some(format!(
                    "object grew from {} to {} during clamped range read",
                    range.end, answer.meta.size
                ))
            }
            Ok(()) if tag.is_some() && !self.file.has_bytes_of(&answer.meta) => Some(format!(
                "expected ETag {:?} and size {}, got ETag {:?} and size {}",
                tag, meta.size, answer.meta.e_tag, answer.meta.size,
            )),
            Ok(()) => None,
        };
        if let Some(reason) = mismatch {
            if tag.is_some() {
                known.forget_rejected_read(meta);
            } else {
                known.forget_if_current(self.file);
            }
            known.sync_forgets().await;
            if let Some(capture) = self.capture {
                capture.note_mismatch();
            }
            return Err(object_store::Error::Precondition {
                path: meta.location.to_string(),
                source: reason.into(),
            });
        }
        let snapshot = known.remember_answer(&meta.location, &answer, &before);
        self.store.sync_retirement(&snapshot).await;
        if let Some(capture) = self.capture {
            capture.record_answer(snapshot);
        }
        Ok(known.observe_file_stream(self.file, answer.into_stream()))
    }

    fn cache_error(error: io_error::Error) -> object_store::Error {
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

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use object_store::memory::InMemory;

    use super::*;
    #[cfg(unix)]
    use crate::cache::test_waker::ReentrantWaker;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn read_pinned_future_stays_small() {
        TestSchedule::once(|| {
            let store = T4Caching::builder(Arc::new(InMemory::new()))
                .with_memory_capacity(BLOCK_SIZE_U64)
                .build()
                .unwrap();
            let file = store.remember_listed(ObjectMeta {
                location: Path::from("pinned"),
                size: 1,
                e_tag: Some("v1".into()),
                last_modified: std::time::UNIX_EPOCH.into(),
                version: None,
            });
            let extensions = Extensions::new();
            let reader = ObjectRead::new(&store.backend, &file, &extensions, None);

            let handle = store.open_listed(file.meta().clone());
            let size = size_of_val(&handle.read_ranges(&[0..1, 0..1], None));
            assert!(
                size <= 128,
                "FileHandle::read_ranges future occupies {size} bytes"
            );
            let miss = store.read_bytes_miss(&file.meta().location, 0..1, KnownProbe::Cold, false);
            let size = size_of_val(&*miss);
            assert!(size <= 1024, "read_bytes_miss future occupies {size} bytes");
            let size = size_of_val(&reader.read_pinned(0..1));
            assert!(size <= 128, "read_pinned future occupies {size} bytes");
        });
    }

    #[cfg(unix)]
    #[test]
    fn head_waiter_reuses_its_waker_until_a_broadcast_drains_the_slot() {
        TestSchedule::once(|| {
            let store = T4Caching::builder(Arc::new(InMemory::new()))
                .with_memory_capacity(BLOCK_SIZE_U64)
                .build()
                .unwrap();
            let backend = &store.backend;
            let path = Path::from("pending");
            let mut driver = backend.join_head(&path);
            let request: HeadRequest = Box::pin(std::future::pending());
            assert!(
                driver
                    .park(&Context::from_waker(Waker::noop()), Some(request))
                    .is_pending()
            );

            let mut peer = backend.join_head(&path);
            let flight = Arc::clone(&peer.flight);
            let on_clone = Arc::clone(&flight);
            let (probe, waker) = ReentrantWaker::new(
                Some(Box::new(move || assert!(on_clone.state.try_lock().is_ok()))),
                None,
            );
            let mut cx = Context::from_waker(&waker);
            assert!(peer.poll(backend, &mut cx).is_pending());
            let stale = peer.slot.unwrap();
            assert!(peer.poll(backend, &mut cx).is_pending());
            assert_eq!(probe.clone_count(), 1);
            assert!(!probe.was_dropped());

            HeadFlight::wake_by_ref(&flight);
            assert!(flight.lock().parked.is_empty());
            assert_eq!(Arc::strong_count(&probe), 2);
            assert!(peer.poll(backend, &mut cx).is_pending());
            assert_ne!(peer.slot.unwrap(), stale);
            assert_eq!(probe.clone_count(), 2);
            drop(driver);
            assert!(flight.lock().parked.is_current(peer.slot, &waker));

            // Cancel the registered peer while another waiter keeps the flight alive.
            let survivor = backend.join_head(&path);
            let on_drop = Arc::clone(&flight);
            probe.arm_drop(move || assert!(on_drop.state.try_lock().is_ok()));
            drop(peer);
            assert!(probe.was_dropped());
            assert!(flight.lock().parked.is_empty());
            drop(survivor);
            drop(waker);
            assert_eq!(Arc::strong_count(&probe), 1);
        });
    }
}
