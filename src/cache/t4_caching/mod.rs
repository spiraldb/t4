use std::fmt;
use std::num::NonZeroU32;
use std::num::NonZeroU64;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::path::PathBuf;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
#[cfg(all(unix, test, feature = "shuttle", feature = "object-store"))]
use futures_util::future::join;
#[cfg(all(unix, test, feature = "object-store"))]
use futures_util::future::join_all;

use super::BLOCK_SIZE_U64;
use super::CacheMode;
use super::CacheStats;
#[cfg(any(test, feature = "__verify"))]
use super::ChunkId;
use super::Sleep;
use super::cache_stores::CacheStore;
use super::cache_stores::InProcessCacheStore;
use super::cache_stores::PlacementMaker;
use super::cache_stores::ReadFallback;
use super::cache_stores::RoundEnd;
use super::cache_stores::RoundFetches;
#[cfg(unix)]
use super::cache_stores::SharedCacheStore;
use super::cache_stores::StoreOutput;
use super::cache_stores::StoreRound;
use super::cache_stores::TierSettings;
use super::network::Network;
use super::network::RangeReader;
use super::policy::FetchRuns;
#[cfg(any(test, feature = "unstable-placement-policy"))]
use super::policy::PlacementPolicy;
use super::policy::RaceStragglers;
use super::policy::ReadIntent;
use super::policy::ReadPolicy;
#[cfg(any(test, feature = "__verify"))]
use super::policy::Tier;
#[cfg(any(test, feature = "unstable-placement-policy"))]
use super::policy::TierSizes;
use super::storage::CacheFiles;
use super::storage::DiskFile;
use super::storage::ObjectCache;
use super::storage::ReadSpans;
#[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
use crate::cache::cache_stores::TestTransport;
use crate::io::file_system::FileSystem;
use crate::io::sync::Arc;
use crate::io::time::Clock;

struct Cache {
    /// Inline handle for in-process caches (`None` in shared mode), declared before `cache_store`
    /// so any direct reference drops first and avoids chasing `Arc<CacheStore>` across cache lines
    /// on memory hits.
    direct_local_cache: Option<Arc<ObjectCache>>,
    cache_store: Arc<CacheStore>,
    network: Network,
    reads: Arc<dyn ReadPolicy>,
    zero_copy_min_bytes: usize,
}

struct CacheResources {
    cache: Cache,
    #[cfg(feature = "object-store")]
    known_files_capacity: NonZeroUsize,
    #[cfg(feature = "object-store")]
    write_through_limit: u64,
}

/// Configures a [`RemoteCache`] or (with `object-store`) a `T4Caching`.
///
/// Set [`Self::with_memory_capacity`] alone for a memory-only cache.
/// On Unix or with simulation, use [`Self::with_disk_file`] alone for a disk-only cache.
/// Set both capacities for a two-tier cache.
///
/// With `T4Caching`, write-through admits blocks only in a local cache or on the shared owner.
/// Connected clients queue path retirement on the owner and skip payload staging.
#[must_use]
pub struct CacheBuilder<T> {
    clock: Option<Clock>,
    #[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
    transport: TestTransport,
    file_system: FileSystem,
    #[cfg(feature = "simulation")]
    simulation: Option<crate::sim::Simulation>,
    finish: Box<dyn FnOnce(CacheResources) -> T + Send>,
    memory_capacity: u64,
    zero_copy_min_bytes: usize,
    disk_files: Vec<DiskFile>,
    log_file: Option<PathBuf>,
    max_log_bytes: u64,
    max_tracked_paths: Option<usize>,
    queue_depth: Option<u32>,
    direct_io: bool,
    placement: Option<PlacementMaker>,
    bypass_below: u64,
    reads: Option<Arc<dyn ReadPolicy>>,
    straggler_quantile: Option<Option<f64>>,
    footer_racing: bool,
    sleep: Option<Sleep>,
    in_flight_wait_timeout: Option<Duration>,
    network_bytes_in_flight: u64,
    merged_up_to: u64,
    sharing: bool,
    #[cfg(feature = "object-store")]
    write_through_limit: Option<u64>,
}

impl<T> CacheBuilder<T> {
    fn new(finish: impl FnOnce(CacheResources) -> T + Send + 'static) -> Self {
        Self {
            clock: None,
            #[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
            transport: Default::default(),
            file_system: Default::default(),
            #[cfg(feature = "simulation")]
            simulation: None,
            finish: Box::new(finish),
            memory_capacity: 0,
            zero_copy_min_bytes: Self::DEFAULT_ZERO_COPY_MIN_BYTES,
            disk_files: Vec::new(),
            log_file: None,
            max_log_bytes: Self::DEFAULT_MAX_LOG_BYTES,
            max_tracked_paths: None,
            queue_depth: None,
            direct_io: true,
            placement: None,
            bypass_below: 0,
            reads: None,
            straggler_quantile: None,
            footer_racing: false,
            sleep: None,
            in_flight_wait_timeout: None,
            network_bytes_in_flight: Self::DEFAULT_NETWORK_BYTES_IN_FLIGHT,
            merged_up_to: Self::DEFAULT_MERGED_UP_TO,
            sharing: false,
            #[cfg(feature = "object-store")]
            write_through_limit: None,
        }
    }

    #[cfg(all(unix, test, feature = "shuttle", feature = "object-store"))]
    fn with_test_clock(mut self, clock: Clock) -> Self {
        self.clock = Some(clock);
        self
    }

    #[cfg(all(
        unix,
        feature = "shuttle",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    pub(in crate::cache) fn with_test_transport(mut self, transport: TestTransport) -> Self {
        self.clock = Some(transport.clock().clone());
        self.transport = transport;
        self
    }

    /// The simulated disk the cache's files and log live on, shared with the other
    /// processes a test builds, or built again, on its files.
    #[cfg(all(
        unix,
        feature = "shuttle",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    pub(in crate::cache) fn with_test_file_system(mut self, file_system: FileSystem) -> Self {
        self.file_system = file_system;
        self
    }

    /// By default, even a one-byte read can use zero-copy output.
    const DEFAULT_ZERO_COPY_MIN_BYTES: usize = 0;
    // 50 Gbit/s for 32 ms.
    const DEFAULT_NETWORK_BYTES_IN_FLIGHT: u64 = 200_000_000;
    /// Sets the 4 MiB default merged-GET cap to match the default read policy's normal GET limit.
    const DEFAULT_MERGED_UP_TO: u64 = FetchRuns::NORMAL_GET_MOST;
    /// Sets the default 64 MiB appended log record threshold before online compaction runs.
    const DEFAULT_MAX_LOG_BYTES: u64 = CacheFiles::DEFAULT_MAX_LOG_BYTES;
    /// Sets the 10-second timeout for a shared client to reach its owner before
    /// [`crate::Error::Busy`].
    #[cfg(unix)]
    pub(in crate::cache) const OWNER_WAIT: Duration = Duration::from_secs(10);

    /// The cache uses whole 1 MiB blocks. A positive capacity must hold at least one block.
    /// The memory tier holds at most `2^32 - 1` blocks.
    /// The default of zero disables the memory tier and requires a disk file.
    pub fn with_memory_capacity(mut self, bytes: u64) -> Self {
        self.memory_capacity = bytes;
        self
    }

    /// Copies results shorter than `min_bytes` into a tight page-aligned buffer.
    /// Larger results can return a zero-copy slice of a 1 MiB memory chunk or shared client span.
    ///
    /// The threshold applies to shared client spans and memory hits, including batches that span multiple blocks.
    /// These methods apply the threshold.
    ///
    /// - [`RemoteFile::try_read_memory`], [`RemoteFile::read`], and [`RemoteFile::read_ranges`]
    /// - `FileHandle::try_read_memory`, `FileHandle::read`, and `FileHandle::read_ranges`
    /// - `T4Caching::get_range`, `ObjectStore::get_opts`, and `ObjectStore::get_ranges`
    ///
    /// After a batch read merges ranges, the threshold applies to each result slice.
    /// If copy allocation fails, the result retains the original buffer.
    ///
    /// The copy uses only the 4 KiB pages that cover the result.
    /// Even a short result can cross a page boundary.
    /// The address satisfies `bytes.as_ptr() as u64 % 4096 == offset % 4096`.
    ///
    /// A copy immediately releases the caller's pin on the 1 MiB memory chunk or shared span.
    /// In shared mode, the client retains the protocol span until the read finishes.
    /// If copy allocation fails, the client returns the shared span instead.
    ///
    /// The default is zero.
    /// Results at or above the threshold use zero-copy [`Bytes`] when the memory pool or shared
    /// region reserve permits it.
    /// Retained slices can pin roughly 7/8 of the memory pool, fragment the 1 GiB client region,
    /// and keep memory mappings alive after the cache drops.
    ///
    /// If callers retain raw Parquet or Vortex footer slices, try `16 * 1024` or `32 * 1024`.
    /// To copy every eligible result, use `usize::MAX`.
    pub fn with_zero_copy_min_bytes(mut self, min_bytes: usize) -> Self {
        self.zero_copy_min_bytes = min_bytes;
        self
    }

    /// Adds a cache file with a capacity of at least 1 MiB, one file per drive.
    /// Native disk files require Unix. On non-Unix targets, a disk tier requires `with_simulation`.
    /// The cache stripes blocks equally across files. Every file must specify the same
    /// number of whole 1 MiB blocks ([`crate::Error::InvalidArgument`] otherwise). Trailing
    /// sub-block bytes stay unused.
    ///
    /// `build` locks each file and fails if another process replaces the path while `build` opens
    /// it. If another process truncates or replaces a file between runs, the cache starts cold.
    /// While the cache is open, other processes must not write, truncate, or replace its files:
    /// `t4` does not detect external changes.
    ///
    /// Cache files allocate space on demand without upfront extent preallocation.
    /// New allocations require at least 66 MiB (64 MiB plus two blocks) of free filesystem space
    /// before each write.
    /// In-place filesystems reuse already-allocated extents when free space drops below that
    /// threshold.
    /// Copy-on-write and unknown filesystems skip extent reuse and require that headroom before
    /// every write.
    /// The check is best effort: another writer on the same filesystem can still fill it.
    pub fn with_disk_file(mut self, path: impl Into<PathBuf>, capacity: u64) -> Self {
        self.disk_files.push(DiskFile::new(path.into(), capacity));
        self
    }

    /// Configures the disk tier's persistence log so a later build can reuse logged blocks on the
    /// same files during the same boot.
    /// When unset, the cache keeps no log and each build starts cold.
    /// Native persistence logs require Linux or macOS and at least one disk file.
    /// On other platforms, a log requires `with_simulation`.
    ///
    /// The log's parent directory must exist, and compaction rewrites the log through `<log>.tmp`
    /// beside it. The running cache (or shared-mode owner) must exclusively own both pathnames
    /// while open. External processes must not modify or replace them. A log names its cache
    /// files, so a build on other files never takes it back.
    ///
    /// Each log must serve one backing [`RemoteStorage`] or `ObjectStore` namespace across
    /// restarts. The cache identifies objects by `(path, e_tag, size)` (or `(path, size)` for
    /// [`ObjectVersion::Immutable`](crate::ObjectVersion::Immutable)). Two stores can assign the
    /// same key to different bytes.
    pub fn with_log_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.log_file = Some(path.into());
        self
    }

    /// Sets the size trigger for online log compaction, in bytes of appended records. Defaults to
    /// 64 MiB, and must be greater than 0.
    ///
    /// The disk writer compacts the log through `<log>.tmp` between batches.
    /// Appended records trigger compaction at `max_bytes.max(base_bytes)`.
    /// The limits for registered versions and distinct paths can trigger compaction sooner.
    /// If rotation fails repeatedly, the writer can pause new registrations until a retry succeeds.
    ///
    /// If [`Self::with_max_tracked_paths`] is small relative to a dense log base, the tracked-path
    /// limit overrides `base_bytes` amortization.
    /// That keeps path memory bounded.
    /// A batch record or the final flush can exceed `max_bytes` before the next compaction or
    /// build.
    #[cfg(any(test, feature = "__internal"))]
    #[doc(hidden)]
    pub fn with_max_log_bytes(mut self, max_bytes: u64) -> Self {
        self.max_log_bytes = max_bytes;
        self
    }

    /// Bounds the number of live entries in the path index.
    /// With `object-store`, this limit also bounds `ObjectMeta` and `Attributes` entries in
    /// `T4Caching`.
    ///
    /// The path index gives recently read paths a second chance at eviction.
    /// Eviction frees blocks unless the persistence log records their version.
    /// A later lookup can recover a logged ID and reuse its resident blocks.
    /// The metadata cache uses strict FIFO order.
    ///
    /// The limit must exceed zero.
    /// When unset, each capacity defaults to `max(65_536, 4 * total_chunks)`,
    /// where `total_chunks` counts whole blocks across memory and all disk files.
    /// [`Self::build`] applies the same limit to the path index and to path retirements
    /// that await confirmation on a shared client.
    pub fn with_max_tracked_paths(mut self, max_paths: usize) -> Self {
        self.max_tracked_paths = Some(max_paths);
        self
    }

    /// Sets the maximum number of concurrent disk I/O operations across all cache files.
    ///
    /// The default is `(devices * 32).clamp(64, 256)`.
    /// The cache counts the distinct storage devices for the configured disk files.
    /// The count excludes the log file.
    ///
    /// The queue depth must exceed zero.
    /// If it is zero, [`Self::build`] returns [`crate::Error::InvalidArgument`].
    pub fn with_disk_queue_depth(mut self, queue_depth: u32) -> Self {
        self.queue_depth = Some(queue_depth);
        self
    }

    /// Sets whether cache files bypass the OS page cache. Defaults to `true`.
    ///
    /// Uses `O_DIRECT` on Linux and `F_NOCACHE` on macOS.
    /// Other Unix platforms do not support direct I/O.
    /// On those platforms, [`Self::build`] returns [`crate::Error::InvalidArgument`] when it opens
    /// native disk files unless `direct_io` is `false`.
    /// Memory-only and simulated caches do not open native disk files.
    pub fn with_direct_io(mut self, direct_io: bool) -> Self {
        self.direct_io = direct_io;
        self
    }

    /// Sets the threshold for cold reads in bytes. The default of zero disables the size rule.
    /// For reads below this threshold, the cache fetches only the requested bytes on a cold miss and stores no blocks.
    /// [`ReadIntent::Warm`] never bypasses a cold miss. [`ReadIntent::Bypass`] bypasses cold misses of any size.
    /// Both intents reuse resident blocks, concurrent fills, and blocks that the log restores.
    pub fn with_bypass_below(mut self, bytes: u64) -> Self {
        self.bypass_below = bytes;
        self
    }

    /// The cache calls `build` with the tier sizes to construct a custom
    /// [`PlacementPolicy`](crate::policy::PlacementPolicy) in place of the default CLOCK policy.
    ///
    /// In multiprocess mode, a client defers this call until it takes over as the owner.
    /// The call can run on another thread.
    ///
    /// The `unstable-placement-policy` feature exposes this method without SemVer guarantees.
    /// The method can change in minor releases.
    #[cfg(any(test, feature = "unstable-placement-policy"))]
    pub fn with_placement_policy<P: PlacementPolicy + 'static>(
        mut self,
        build: impl FnOnce(TierSizes) -> P + Send + 'static,
    ) -> Self {
        self.placement = Some(Box::new(move |sizes| Arc::new(build(sizes))));
        self
    }

    /// Overrides the default read policy.
    /// This override conflicts with an explicit quantile choice or enabled footer races.
    #[cfg(any(test, feature = "__internal"))]
    #[doc(hidden)]
    pub fn with_read_policy(mut self, policy: impl ReadPolicy + 'static) -> Self {
        self.reads = Some(Arc::new(policy));
        self
    }

    /// Sets the latency quantile for one late backup GET on normal and [`ReadIntent::Latency`] reads.
    /// The delay depends on recent GET times and the request size.
    /// A quantile must be strictly between zero and one and requires [`Self::with_sleep`] or `with_simulation`.
    ///
    /// By default, [`Self::with_sleep`] selects `Some(0.9)`. Simulation alone leaves late races off.
    /// An explicit `None` disables late races and keeps the timer available for timeouts.
    pub fn with_straggler_quantile(mut self, quantile: Option<f64>) -> Self {
        self.straggler_quantile = Some(quantile);
        self
    }

    /// Enables two parallel GETs for blocks that overlap the last 2 MiB of a `.parquet` or `.vortex` file.
    /// The first successful response can cancel its peer before that request reaches storage.
    /// This option applies only to normal and [`ReadIntent::Latency`] reads. The default is `false`.
    /// This option requires no timer and can combine with [`Self::with_straggler_quantile`].
    pub fn with_footer_racing(mut self, enabled: bool) -> Self {
        self.footer_racing = enabled;
        self
    }

    /// Sets the timer for late GET races and [`Self::with_in_flight_wait_timeout`].
    /// For example, a Tokio caller can supply a boxed `tokio::time::sleep` future.
    /// This timer overrides the simulation timer. See [`Self::with_straggler_quantile`] for the default.
    pub fn with_sleep(
        mut self,
        sleep: impl Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) -> Self {
        self.sleep = Some(Arc::new(sleep));
        self
    }

    /// Bounds how long an in-flight block fetch or an active network GET can make no progress
    /// before its waiters stop waiting on it.
    ///
    /// A wait on in-flight blocks has one shared timer, which each completed block resets. When
    /// a full `timeout` elapses with no block complete, the waiter evicts the claims still
    /// stalled and fetches those blocks itself. In the network queue, each active GET counts its
    /// own progress as chunks of its body land, after its time to first byte (TTFB). The queue
    /// freezes a GET that makes none for a full `timeout`: admission stops counting its bytes,
    /// but its HTTP stream stays open. So the network byte cap is a soft limit on admission
    /// until the GETs that resume drain below it.
    ///
    /// A reader claims its in-flight blocks before the network queue admits its GET.
    /// A GET reports progress only once body chunks land, after the remote's TTFB.
    ///
    /// Set `timeout` to several seconds to bound how long a dead owner stalls its waiters.
    /// Choose a `timeout` longer than a normal queue wait, plus the remote's TTFB, plus a 1 MiB
    /// transfer.
    /// For tail latency under a second, use [`Self::with_straggler_quantile`].
    ///
    /// Requires a nonzero `timeout` and a timer from [`Self::with_sleep`] or simulation.
    /// A stalled reader that later resumes or drops finishes cleanly without corrupting cached blocks.
    ///
    /// In multiprocess sharing, the active owner's timeout governs shared in-flight block waits.
    /// A client's timeout takes effect for shared block waits only after it takes over ownership.
    /// Each process's own timeout always governs its local network queue stall recovery.
    ///
    /// Without this setting, waiting readers block until the in-flight owner finishes or drops.
    pub fn with_in_flight_wait_timeout(mut self, timeout: Duration) -> Self {
        self.in_flight_wait_timeout = Some(timeout);
        self
    }

    /// Sets a positive soft limit on GET bytes in flight.
    /// The default is 200 MB, the data that a 50 Gbit/s link transfers in 32 ms.
    /// Primary and parallel GETs wait until the budget permits them.
    /// Late backup GETs bypass the limit.
    /// If no other GET consumes the budget, the queue admits one oversized GET.
    pub fn with_network_bytes_in_flight(mut self, bytes: u64) -> Self {
        self.network_bytes_in_flight = bytes;
        self
    }

    /// Merges queued single-request GETs for adjacent bytes of the same file version into one GET
    /// of at most `up_to` bytes.
    /// The in-flight byte cap from [`Self::with_network_bytes_in_flight`] also bounds merged GETs.
    ///
    /// Defaults to 4 MiB.
    ///
    /// Set `0` to send each queued GET separately.
    #[cfg(any(test, feature = "__internal"))]
    #[doc(hidden)]
    pub fn with_waiting_gets_merged(mut self, up_to: u64) -> Self {
        self.merged_up_to = up_to;
        self
    }

    /// Shares the disk cache across processes on Unix. The first process owns the cache. Other
    /// processes on the same files connect as clients. A client's tier settings apply only after it
    /// takes ownership.
    ///
    /// Requires Unix and at least one disk file via [`Self::with_disk_file`].
    /// If a builder also sets `with_simulation`, [`Self::build`] returns
    /// [`crate::Error::InvalidArgument`].
    ///
    /// All processes on the shared socket must use the same backing [`RemoteStorage`] or
    /// `ObjectStore` namespace. The owner identifies objects by `(path, e_tag, size)` (or
    /// `(path, size)` for [`ObjectVersion::Immutable`](crate::ObjectVersion::Immutable)) without a
    /// store identifier.
    pub fn with_multiprocess_sharing(mut self) -> Self {
        self.sharing = true;
        self
    }

    /// Runs this cache on a deterministic [`crate::sim::Simulation`] without background OS threads.
    /// The simulation supplies a virtual clock and in-memory disk I/O.
    /// File identities and boot IDs are deterministic.
    ///
    /// The virtual timer supports timeouts and explicit [`Self::with_straggler_quantile`] values.
    /// Simulation alone leaves late races off. [`Self::with_sleep`] overrides the virtual timer.
    ///
    /// If a builder also sets [`Self::with_multiprocess_sharing`], [`Self::build`] returns
    /// [`crate::Error::InvalidArgument`].
    #[cfg(feature = "simulation")]
    pub fn with_simulation(mut self, sim: &crate::sim::Simulation) -> Self {
        self.clock = Some(sim.clock());
        self.file_system = sim.file_system();
        self.simulation = Some(sim.clone());
        self
    }

    /// Validates the configuration, opens any configured disk files or shared socket, and builds
    /// the cache.
    ///
    /// Returns [`crate::Error::InvalidArgument`] for invalid capacities, unsupported options, or
    /// incompatible settings.
    /// Without multiprocess sharing, `build` returns [`crate::Error::Busy`] if another cache owns
    /// a file.
    /// In shared mode, the builder first tries to acquire ownership.
    /// If the files are busy, it tries to connect to the owner and returns [`crate::Error::Busy`]
    /// if no owner responds within 10 seconds.
    /// Returns [`crate::Error::Io`] on filesystem or socket errors.
    pub fn build(mut self) -> crate::Result<T> {
        let memory_chunks = self.memory_chunks()?;
        if self.bypass_below > 0 && self.placement.is_some() {
            return Err(crate::Error::InvalidArgument(
                "with_bypass_below cannot be combined with a custom placement policy",
            ));
        }
        let has_explicit_sleep = self.sleep.is_some();
        #[cfg(feature = "simulation")]
        if let Some(sim) = &self.simulation {
            if self.sharing {
                return Err(crate::Error::InvalidArgument(
                    "multiprocess sharing is not supported in simulation mode",
                ));
            }
            if self.sleep.is_none() {
                let sim_for_sleep = sim.clone();
                self.sleep = Some(Arc::new(move |duration| sim_for_sleep.sleep(duration)));
            }
        }
        let reads = self.resolve_reads(has_explicit_sleep)?;
        #[cfg(not(unix))]
        let allow_disk = {
            #[cfg(feature = "simulation")]
            {
                self.simulation.is_some()
            }
            #[cfg(not(feature = "simulation"))]
            {
                false
            }
        };
        #[cfg(not(unix))]
        if !self.disk_files.is_empty() && !allow_disk {
            return Err(crate::Error::InvalidArgument("the disk tier requires Unix"));
        }
        if self.disk_files.is_empty() && (self.sharing || self.log_file.is_some()) {
            return Err(crate::Error::InvalidArgument(
                "persistence and multiprocess sharing require a disk file",
            ));
        }
        let max_log_bytes = NonZeroU64::new(self.max_log_bytes)
            .ok_or(crate::Error::InvalidArgument("max log bytes must be > 0"))?;
        let max_tracked_paths = match self.max_tracked_paths {
            Some(max_paths) => Some(NonZeroUsize::new(max_paths).ok_or(
                crate::Error::InvalidArgument("max tracked paths must be > 0"),
            )?),
            None => None,
        };
        let queue_depth = match self.queue_depth {
            Some(depth) => Some(
                NonZeroU32::new(depth)
                    .ok_or(crate::Error::InvalidArgument("queue depth must be > 0"))?,
            ),
            None => None,
        };
        if let Some(timeout) = self.in_flight_wait_timeout {
            if timeout.is_zero() {
                return Err(crate::Error::InvalidArgument(
                    "in-flight wait timeout must be > 0",
                ));
            }
            if self.sleep.is_none() {
                return Err(crate::Error::InvalidArgument(
                    "in-flight wait timeout requires with_sleep",
                ));
            }
        }
        let bytes_in_flight = NonZeroU64::new(self.network_bytes_in_flight).ok_or(
            crate::Error::InvalidArgument("the network's bytes in flight must be > 0"),
        )?;
        let disk_chunks = CacheFiles::disk_chunks(&self.disk_files)?;
        let tracked_paths_capacity = max_tracked_paths
            .unwrap_or_else(|| ObjectCache::default_tracked_paths(memory_chunks, disk_chunks));
        let clock = self.clock.unwrap_or_default();
        let mut tiers = TierSettings::new(
            self.file_system,
            memory_chunks,
            self.zero_copy_min_bytes,
            self.disk_files,
            self.log_file,
            max_log_bytes,
            tracked_paths_capacity,
            queue_depth,
            self.direct_io,
            self.placement,
            self.bypass_below,
            clock.clone(),
            self.in_flight_wait_timeout,
            self.sleep.clone(),
            #[cfg(feature = "simulation")]
            self.simulation,
        );
        #[cfg(unix)]
        let cache_store = if self.sharing {
            CacheStore::Shared(SharedCacheStore::open(
                tiers,
                Self::OWNER_WAIT,
                clock.clone(),
                #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
                self.transport,
            )?)
        } else {
            CacheStore::InProcess(InProcessCacheStore::open(&mut tiers)?)
        };
        #[cfg(not(unix))]
        let cache_store = CacheStore::InProcess(InProcessCacheStore::open(&mut tiers)?);
        let network = Network::new(
            Arc::clone(&reads),
            bytes_in_flight,
            self.merged_up_to,
            self.sleep,
            self.in_flight_wait_timeout,
            clock,
        );
        let direct_local_cache = cache_store.direct_local_cache();
        Ok((self.finish)(CacheResources {
            cache: Cache {
                direct_local_cache,
                cache_store: Arc::new(cache_store),
                network,
                reads,
                zero_copy_min_bytes: self.zero_copy_min_bytes,
            },
            #[cfg(feature = "object-store")]
            known_files_capacity: tracked_paths_capacity,
            #[cfg(feature = "object-store")]
            write_through_limit: self.write_through_limit.unwrap_or(0),
        }))
    }

    fn resolve_reads(&mut self, has_explicit_sleep: bool) -> crate::Result<Arc<dyn ReadPolicy>> {
        if let Some(reads) = self.reads.take() {
            if self.straggler_quantile.is_some() || self.footer_racing {
                return Err(crate::Error::InvalidArgument(
                    "with_read_policy cannot be combined with straggler quantile or footer racing",
                ));
            }
            return Ok(reads);
        }
        let quantile = self
            .straggler_quantile
            .unwrap_or_else(|| has_explicit_sleep.then_some(0.9));
        let fetches = if self.footer_racing {
            FetchRuns::racing_footers(FetchRuns::FOOTER_RACE)
        } else {
            FetchRuns::default()
        };
        let Some(q) = quantile else {
            return Ok(Arc::new(fetches));
        };
        if !(q > 0.0 && q < 1.0) {
            return Err(crate::Error::InvalidArgument(
                "straggler quantile must be strictly between 0 and 1",
            ));
        }
        if self.sleep.is_none() {
            return Err(crate::Error::InvalidArgument(
                "straggler racing requires with_sleep or with_simulation",
            ));
        }
        Ok(Arc::new(RaceStragglers::at(q).planning_as(fetches)))
    }

    fn memory_chunks(&self) -> crate::Result<u32> {
        match self.memory_capacity {
            0 if self.disk_files.is_empty() => Err(crate::Error::InvalidArgument(
                "the cache needs a memory capacity or a disk file",
            )),
            0 => Ok(0),
            bytes if bytes < BLOCK_SIZE_U64 => Err(crate::Error::InvalidArgument(
                "a positive memory capacity must be at least 1 MiB",
            )),
            bytes => u32::try_from(bytes / BLOCK_SIZE_U64).map_err(|_| {
                crate::Error::InvalidArgument("a memory tier holds at most 2^32 - 1 chunks")
            }),
        }
    }
}

impl<T> fmt::Debug for CacheBuilder<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("CacheBuilder");
        s.field("memory_capacity", &self.memory_capacity)
            .field("zero_copy_min_bytes", &self.zero_copy_min_bytes)
            .field("disk_files", &self.disk_files)
            .field("log_file", &self.log_file)
            .field("max_log_bytes", &self.max_log_bytes)
            .field("max_tracked_paths", &self.max_tracked_paths)
            .field("queue_depth", &self.queue_depth)
            .field("direct_io", &self.direct_io)
            .field("bypass_below", &self.bypass_below)
            .field("in_flight_wait_timeout", &self.in_flight_wait_timeout)
            .field("network_bytes_in_flight", &self.network_bytes_in_flight)
            .field("straggler_quantile", &self.straggler_quantile)
            .field("footer_racing", &self.footer_racing)
            .field("merged_up_to", &self.merged_up_to)
            .field("sharing", &self.sharing);
        #[cfg(feature = "object-store")]
        if let Some(limit) = self.write_through_limit {
            s.field("write_through_limit", &limit);
        }
        s.finish_non_exhaustive()
    }
}

impl Cache {
    fn stats(&self) -> CacheStats {
        let store = self.cache_store.as_ref();
        let local = store.local_cache();
        let mode = match store {
            CacheStore::InProcess(_) => CacheMode::InProcess,
            #[cfg(unix)]
            CacheStore::Shared(_) if local.is_some() => CacheMode::SharedOwner,
            #[cfg(unix)]
            CacheStore::Shared(shared) if shared.connected() => CacheMode::SharedClient,
            #[cfg(unix)]
            CacheStore::Shared(_) => CacheMode::SharedDisconnected,
        };
        CacheStats::new(
            mode,
            local.map(|cache| cache.stats()).unwrap_or_default(),
            self.network.stats(),
        )
    }

    pub(super) async fn known_size(&self, path: &[u8], e_tag: Option<&str>) -> Option<u64> {
        if let Some(cache) = &self.direct_local_cache {
            return cache.known_size(path, e_tag);
        }
        self.cache_store.known_size(path, e_tag).await
    }

    async fn shutdown(&self) -> crate::Result<()> {
        self.cache_store.shutdown().await
    }

    #[inline]
    fn direct_local_cache(&self) -> Option<Arc<ObjectCache>> {
        self.direct_local_cache.clone()
    }

    #[inline]
    fn local_cache(&self) -> Option<&ObjectCache> {
        match &self.direct_local_cache {
            Some(cache) => Some(cache),
            None => self.cache_store.local_cache(),
        }
    }

    /// Boxes the cold direct-GET fallback so warm-cache futures (`ObjectStore::get_ranges`
    /// spans, `FileHandle::read`, `RemoteFile::read`) do not carry `Network::fetch_direct`'s
    /// queue, racer, and body-collector state on cache hits.
    #[cold]
    #[inline(never)]
    fn fetch_direct<'a, R: RangeReader>(
        &'a self,
        reader: &'a R,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes, R::Error>> {
        Box::pin(self.network.fetch_direct(reader, range))
    }

    #[expect(
        clippy::manual_async_fn,
        reason = "explicit + Send bound avoids rustc higher-ranked Send inference failure across ObjectRead<'a>"
    )]
    fn read_through_slow<'a, R: RangeReader>(
        &'a self,
        reader: &'a R,
        path: &'a [u8],
        e_tag: &'a str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> impl Future<Output = Result<Option<Bytes>, R::Error>> + Send + 'a {
        async move {
            let started = self
                .cache_store
                .start_read(path, e_tag, size, range, intent, &*self.reads)
                .await;
            let round = match started {
                Ok(Err(ReadFallback::Bypass(range))) => {
                    return self.fetch_direct(reader, range).await.map(Some);
                }
                Ok(Ok(round)) => round,
                Ok(Err(ReadFallback::Uncacheable)) | Err(_) => return Ok(None),
            };
            Ok(self
                .drive_read(reader, round)
                .await?
                .and_then(StoreOutput::into_bytes))
        }
    }

    /// A cold read uses the same rounds for a single span and a sparse batch.
    #[cold]
    fn read_ranges_miss<'a, R: RangeReader>(
        &'a self,
        reader: &'a R,
        path: &'a [u8],
        tag: Option<&'a str>,
        size: u64,
        ranges: &'a [Range<u64>],
        intent: Option<ReadIntent>,
    ) -> BoxFuture<'a, Result<Vec<Bytes>, R::Error>> {
        Box::pin(async move {
            let direct = if let Some(tag) = tag {
                match self
                    .cache_store
                    .start_read_ranges(path, tag, size, ranges, intent, &*self.reads)
                    .await
                {
                    Ok(Ok(round)) => {
                        if let Some(bytes) = self
                            .drive_read(reader, round)
                            .await?
                            .and_then(StoreOutput::into_ranges)
                        {
                            return Ok(bytes);
                        }
                        ReadSpans::new(size, ranges)
                    }
                    Ok(Err(ReadFallback::Bypass(spans))) => spans,
                    Ok(Err(ReadFallback::Uncacheable)) | Err(_) => ReadSpans::new(size, ranges),
                }
            } else {
                ReadSpans::new(size, ranges)
            };
            let mut bytes = futures_util::future::try_join_all(
                direct
                    .spans()
                    .iter()
                    .cloned()
                    .map(|span| self.fetch_direct(reader, span)),
            )
            .await?
            .into_iter();
            direct
                .try_map(|span| {
                    let part = bytes.next().ok_or(crate::Error::RangeOutOfBounds)?;
                    Ok((span, part, self.zero_copy_min_bytes))
                })
                .map(ReadSpans::into_ranges)
                .map_err(R::cache_error)
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "The branch checks for exactly one fetch."
    )]
    async fn drive_read<R: RangeReader>(
        &self,
        reader: &R,
        mut round: StoreRound<'_>,
    ) -> Result<Option<StoreOutput>, R::Error> {
        loop {
            let Ok(RoundFetches { fetches, ended }) = round.plan_gets().await else {
                return Ok(None);
            };
            // The GETs are polled first, so they are sent before the tier work is waited on; each
            // poll pass polls every remaining active fetch once so sibling invalidations in the
            // same turn run before any fetch error short-circuits remaining stalled GETs.
            let ended = match fetches.len() {
                0 => ended.await,
                1 => {
                    let blocks = fetches.into_iter().next().expect("checked single fetch");
                    let mut fetch = std::pin::pin!(self.network.fetch(reader, blocks));
                    let mut done = false;
                    Self::drive_round_fetches(ended, |cx| {
                        if !done && let Poll::Ready(res) = fetch.as_mut().poll(cx) {
                            res?;
                            done = true;
                        }
                        Ok(done)
                    })
                    .await?
                }
                _ => {
                    let mut fetches: Vec<_> = fetches
                        .into_iter()
                        .map(|blocks| Box::pin(self.network.fetch(reader, blocks)))
                        .collect();
                    Self::drive_round_fetches(ended, |cx| {
                        let mut first_err = None;
                        fetches.retain_mut(|fetch| match fetch.as_mut().poll(cx) {
                            Poll::Ready(Ok(())) => false,
                            Poll::Ready(Err(err)) => {
                                first_err.get_or_insert(err);
                                false
                            }
                            Poll::Pending => true,
                        });
                        first_err.map_or(Ok(fetches.is_empty()), Err)
                    })
                    .await?
                }
            };
            match ended {
                Ok(RoundEnd::Retry(next)) => round = next,
                Ok(RoundEnd::Served(output)) => return Ok(Some(output)),
                Err(_) => return Ok(None),
            }
        }
    }

    #[cfg(feature = "object-store")]
    #[inline]
    fn is_local_owner(&self) -> bool {
        self.local_cache().is_some()
    }

    async fn drive_round_fetches<End, E>(
        mut ended: BoxFuture<'_, crate::Result<End>>,
        mut poll_fetches: impl FnMut(&mut Context<'_>) -> Result<bool, E>,
    ) -> Result<crate::Result<End>, E> {
        let mut ended_ok = None;
        std::future::poll_fn(|cx| {
            let fetches_done = poll_fetches(cx)?;
            if ended_ok.is_none() {
                match ended.as_mut().poll(cx) {
                    Poll::Ready(Ok(end)) => ended_ok = Some(end),
                    // Any `ended` error immediately aborts this read's in-flight GETs for the round.
                    // A shared owner can disconnect, or an in-process disk page read can fail.
                    Poll::Ready(Err(err)) => return Poll::Ready(Ok(Err(err))),
                    Poll::Pending => {}
                }
            }
            match ended_ok.take_if(|_| fetches_done) {
                Some(end) => Poll::Ready(Ok(Ok(end))),
                None => Poll::Pending,
            }
        })
        .await
    }

    #[cfg(any(test, feature = "__verify"))]
    fn check_at_rest(&self) -> Result<Vec<(Tier, ChunkId)>, String> {
        self.wait_until_at_rest(Duration::ZERO)
    }

    #[cfg(any(test, feature = "__verify"))]
    fn wait_until_at_rest(&self, timeout: Duration) -> Result<Vec<(Tier, ChunkId)>, String> {
        match self.cache_store.local_cache() {
            Some(cache) => cache
                .wait_until_at_rest(timeout)
                .map_err(|error| error.to_string()),
            None => Err("a client holds no cache: its owner does".to_owned()),
        }
    }

    #[cfg(all(feature = "__fuzz", feature = "object-store"))]
    async fn check_what_a_kill_keeps(
        &self,
        expected: &super::storage::VersionBytes<'_>,
    ) -> Result<(), String> {
        match self.cache_store.local_cache() {
            Some(cache) => cache.check_what_a_kill_keeps(expected).await,
            None => Err("a client holds no cache: its owner does".to_owned()),
        }
    }

    #[cfg(all(feature = "__verify", feature = "object-store"))]
    fn abandon_persistence(&self) {
        if let Some(cache) = self.cache_store.local_cache() {
            cache.abandon_persistence();
        }
    }

    #[cfg(all(unix, test, feature = "shuttle", feature = "object-store"))]
    fn unconfirmed_client_retirements(&self) -> usize {
        self.cache_store.unconfirmed_retirements()
    }

    #[cfg(any(
        all(test, not(feature = "shuttle")),
        all(
            unix,
            feature = "object-store",
            any(test, all(feature = "__fuzz", feature = "shuttle", t4_simulated))
        )
    ))]
    fn cache_store(&self) -> Arc<CacheStore> {
        Arc::clone(&self.cache_store)
    }
}

#[cfg(feature = "__verify")]
type AtRest = Result<Vec<(Tier, ChunkId)>, String>;

#[cfg(feature = "__verify")]
#[doc(hidden)]
pub struct CacheVerifier;

#[cfg(feature = "__verify")]
#[doc(hidden)]
impl CacheVerifier {
    pub fn remote_tracked_paths_capacity(cache: &RemoteCache) -> usize {
        cache.tracked_paths_capacity()
    }

    pub fn check_remote_at_rest(cache: &RemoteCache) -> AtRest {
        cache.check_at_rest()
    }

    pub fn wait_remote_until_at_rest(cache: &RemoteCache, timeout: Duration) -> AtRest {
        cache.wait_until_at_rest(timeout)
    }
}

#[cfg(all(feature = "__verify", feature = "object-store"))]
#[doc(hidden)]
impl CacheVerifier {
    pub fn check_at_rest(cache: &T4Caching) -> AtRest {
        cache.check_at_rest()
    }

    pub fn wait_until_at_rest(cache: &T4Caching, timeout: Duration) -> AtRest {
        cache.wait_until_at_rest(timeout)
    }

    pub fn abandon_persistence(cache: &T4Caching) {
        cache.abandon_persistence();
    }

    #[cfg(feature = "__fuzz")]
    pub async fn check_what_a_kill_keeps(
        cache: &T4Caching,
        expected: &super::storage::VersionBytes<'_>,
    ) -> Result<(), String> {
        cache.check_what_a_kill_keeps(expected).await
    }
}

#[cfg(feature = "object-store")]
mod file_handle;
#[cfg(feature = "object-store")]
mod known_files;
#[cfg(feature = "object-store")]
mod object_store_integration;
mod remote;
#[cfg(all(
    unix,
    feature = "shuttle",
    feature = "object-store",
    any(test, all(feature = "__fuzz", t4_simulated))
))]
mod shared_fuzzing;
#[cfg(all(
    unix,
    feature = "shuttle",
    feature = "object-store",
    any(test, all(feature = "__fuzz", t4_simulated))
))]
mod shared_scenario;
#[cfg(feature = "object-store")]
mod write_staging;

#[cfg(feature = "object-store")]
pub use file_handle::FileHandle;
#[cfg(feature = "object-store")]
pub use object_store_integration::T4Caching;
pub use remote::RemoteCache;
pub use remote::RemoteFile;
pub use remote::RemoteStorage;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use shared_fuzzing::FuzzedSession;
#[cfg(all(
    unix,
    feature = "__fuzz",
    feature = "shuttle",
    feature = "object-store",
    t4_simulated
))]
pub use shared_scenario::SharedScenario;

#[cfg(test)]
mod queue_depth_tests {
    use super::*;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn debug_shows_the_configured_depth() {
        TestSchedule::once(|| {
            let builder = CacheBuilder::new(|resources| resources.cache);
            assert!(format!("{builder:?}").contains("queue_depth: None,"));
            let builder = builder.with_disk_queue_depth(17);
            assert!(format!("{builder:?}").contains("queue_depth: Some(17),"));
        });
    }

    #[cfg(any(unix, feature = "simulation"))]
    fn disks(
        paths: impl IntoIterator<Item = PathBuf>,
        depth: Option<u32>,
        depth_first: bool,
    ) -> CacheBuilder<Cache> {
        let mut builder = CacheBuilder::new(|resources| resources.cache).with_direct_io(false);
        if let Some(depth) = depth.filter(|_| depth_first) {
            builder = builder.with_disk_queue_depth(depth);
        }
        for path in paths {
            builder = builder.with_disk_file(path, BLOCK_SIZE_U64);
        }
        if let Some(depth) = depth.filter(|_| !depth_first) {
            builder = builder.with_disk_queue_depth(depth);
        }
        builder
    }

    #[cfg(unix)]
    #[test]
    fn one_device_sets_the_worker_depth_across_ownership_changes() {
        #[cfg(not(feature = "shuttle"))]
        use pollster::block_on;
        #[cfg(feature = "shuttle")]
        use shuttle::future::block_on;

        use crate::io::sync::thread;

        // Give the client a different setting so that takeover must use its own builder.
        for (depth, client_depth, first) in [
            (None, Some(17), true),
            (None, Some(17), false),
            (Some(17), None, true),
            (Some(17), None, false),
        ] {
            TestSchedule::check(move || {
                let dir = tempfile::tempdir().unwrap();
                #[cfg(feature = "shuttle")]
                let files = FileSystem::default();
                #[cfg(feature = "shuttle")]
                let transport = TestTransport::default();
                let builder = |depth| {
                    let paths = (0..4).map(|i| dir.path().join(format!("cache{i}")));
                    let builder = disks(paths, depth, first);
                    #[cfg(feature = "shuttle")]
                    let builder = builder
                        .with_test_file_system(files.clone())
                        .with_test_transport(transport.clone());
                    builder
                };
                let expected = depth.unwrap_or(64);
                let local = builder(depth).build().unwrap();
                assert_eq!(local.local_cache().unwrap().disk_queue_depth(), expected);
                drop(local);

                let owner = builder(depth).with_multiprocess_sharing().build().unwrap();
                assert_eq!(owner.local_cache().unwrap().disk_queue_depth(), expected);
                let client = builder(client_depth)
                    .with_multiprocess_sharing()
                    .build()
                    .unwrap();
                assert!(client.local_cache().is_none());
                drop(owner);
                let store = &client.cache_store;
                while !store.owner_connection().unwrap().owner_gone() {
                    thread::yield_now();
                }
                store.forget_all_paths();
                block_on(store.sync_forgets());
                assert_eq!(
                    client.local_cache().unwrap().disk_queue_depth(),
                    client_depth.unwrap_or(64)
                );
            });
        }
    }

    #[cfg(feature = "simulation")]
    #[test]
    fn worker_depth_counts_distinct_devices_unless_overridden() {
        use std::collections::BTreeSet;

        TestSchedule::once(|| {
            let check = |devices: &[u64], depth, first| {
                let sim = crate::sim::Simulation::new(1);
                let paths = devices.iter().enumerate().map(|(file, &device)| {
                    let path = PathBuf::from(format!("cache{file}"));
                    sim.set_path_device(&path, device);
                    path
                });
                let cache = disks(paths, depth, first)
                    .with_simulation(&sim)
                    .build()
                    .unwrap();
                let count = devices.iter().collect::<BTreeSet<_>>().len();
                let expected =
                    depth.unwrap_or_else(|| (32 * u32::try_from(count).unwrap()).clamp(64, 256));
                assert_eq!(
                    cache.local_cache().unwrap().disk_queue_depth(),
                    expected,
                    "{devices:?}"
                );
            };
            check(&[1, 1, 1, 1], None, false);
            check(&[1, 4, 9, 1, 4, 9], None, false);
            check(&[0, 1, 2, 3, 4, 5, 6, 7, 8], None, false);
            for first in [false, true] {
                check(&[0, 1, 2, 3], Some(17), first);
            }
            arbtest::arbtest(|u| {
                let files = u.int_in_range(1..=10)?;
                // The endpoints force one shared device or a fresh ID for every file.
                let reuse = u.int_in_range(0..=4)?;
                let mut devices = Vec::new();
                for _ in 0..files {
                    let device = if devices.is_empty() || u.int_in_range(0..=3)? >= reuse {
                        u.arbitrary::<u64>()?
                    } else {
                        *u.choose(&devices)?
                    };
                    devices.push(device);
                }
                let depth = if u.arbitrary()? {
                    Some(u.int_in_range(1..=300)?)
                } else {
                    None
                };
                check(&devices, depth, u.arbitrary()?);
                Ok(())
            })
            .size_min(128)
            .budget_ms(100)
            .run();
        });
    }

    #[test]
    fn explicit_zero_is_invalid() {
        TestSchedule::once(|| {
            let builder = CacheBuilder::new(|resources| resources.cache)
                .with_memory_capacity(BLOCK_SIZE_U64)
                .with_disk_queue_depth(0);
            assert!(matches!(
                builder.build(),
                Err(crate::Error::InvalidArgument("queue depth must be > 0"))
            ));
        });
    }
}

#[cfg(all(
    test,
    any(not(feature = "shuttle"), all(unix, feature = "object-store"))
))]
#[expect(
    clippy::unwrap_used,
    reason = "An unexpected result fails the scenario."
)]
mod test_support {
    use std::future::poll_fn;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::Poll;
    use std::task::Wake;
    use std::task::Waker;

    use crate::io::sync::Mutex;

    #[derive(Default)]
    pub(super) struct ManualGate {
        state: Mutex<ManualGateState>,
    }

    #[derive(Default)]
    struct ManualGateState {
        open: bool,
        wakers: Vec<Waker>,
    }

    impl ManualGate {
        pub(super) async fn wait(&self) {
            poll_fn(|cx| {
                let mut state = self.state.lock().unwrap();
                if state.open {
                    Poll::Ready(())
                } else {
                    state.wakers.push(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await
        }

        pub(super) fn open(&self) {
            let wakers = {
                let mut state = self.state.lock().unwrap();
                state.open = true;
                std::mem::take(&mut state.wakers)
            };
            for waker in wakers {
                waker.wake();
            }
        }
    }

    #[derive(Default)]
    pub(super) struct CountingWaker(AtomicUsize);

    impl CountingWaker {
        pub(super) fn new() -> (std::sync::Arc<Self>, Waker) {
            let counter = std::sync::Arc::new(Self::default());
            let waker = Waker::from(std::sync::Arc::clone(&counter));
            (counter, waker)
        }

        pub(super) fn waker() -> Waker {
            Self::new().1
        }

        #[cfg(not(feature = "shuttle"))]
        pub(super) fn take(&self) -> usize {
            self.0.swap(0, Ordering::AcqRel)
        }
    }

    impl Wake for CountingWaker {
        fn wake(self: std::sync::Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod builder_tests {
    use super::*;
    use crate::io::test_schedule::TestSchedule;

    fn builder() -> CacheBuilder<Cache> {
        CacheBuilder::new(|resources| resources.cache)
    }

    #[test]
    fn default_path_limit_counts_whole_chunks_across_both_tiers() {
        TestSchedule::once(|| {
            arbtest::arbtest(|u| {
                let small = u.int_in_range(1..=16_383u32)?;
                let tail = u.int_in_range(0..=BLOCK_SIZE_U64 - 1)?;
                // Check the counts before build allocates a pool or opens a file.
                for (memory, disk) in [
                    (0, small),
                    (small, 0),
                    (small, 16_384 - small),
                    (small, 16_385 - small),
                    (u.arbitrary()?, u.int_in_range(1..=u32::MAX)?),
                    (u32::MAX, u32::MAX),
                ] {
                    let mut cache = builder();
                    if memory != 0 {
                        cache =
                            cache.with_memory_capacity(u64::from(memory) * BLOCK_SIZE_U64 + tail);
                    }
                    if disk != 0 {
                        cache =
                            cache.with_disk_file("disk", u64::from(disk) * BLOCK_SIZE_U64 + tail);
                    }
                    let memory_chunks = cache.memory_chunks().unwrap();
                    let disk_chunks = CacheFiles::disk_chunks(&cache.disk_files).unwrap();
                    assert_eq!(memory_chunks, memory);
                    assert_eq!(disk_chunks, disk as usize);
                    let paths = 4 * (u64::from(memory) + u64::from(disk));
                    assert_eq!(
                        ObjectCache::default_tracked_paths(memory_chunks, disk_chunks).get(),
                        usize::try_from(paths.max(65_536)).unwrap_or(usize::MAX)
                    );
                }
                Ok(())
            })
            .budget_ms(50)
            .run();
        });
    }

    #[test]
    fn tier_limits_reject_invalid_sizes_before_open() {
        TestSchedule::once(|| {
            arbtest::arbtest(|u| {
                let block = BLOCK_SIZE_U64;
                let overflow = (u64::from(u32::MAX) + 1) * block;
                let short = u.int_in_range(1..=block - 1)?;
                for bytes in [0, short, overflow, u64::MAX] {
                    assert!(
                        builder()
                            .with_memory_capacity(bytes)
                            .memory_chunks()
                            .is_err()
                    );
                    let cache = builder().with_disk_file("disk", bytes);
                    assert!(CacheFiles::disk_chunks(&cache.disk_files).is_err());
                }

                let chunks = u.int_in_range(1..=u32::MAX / 2)?;
                let bytes = u64::from(chunks) * block;
                let disks = |second| {
                    let cache = builder()
                        .with_disk_file("first", bytes)
                        .with_disk_file("second", second);
                    CacheFiles::disk_chunks(&cache.disk_files)
                };
                assert_eq!(disks(bytes + short).unwrap(), 2 * chunks as usize);
                assert!(disks(bytes + block).is_err());
                Ok(())
            })
            .budget_ms(50)
            .run();
        });
    }

    #[test]
    fn memory_capacity_counts_whole_blocks_without_truncation() {
        TestSchedule::once(|| {
            let overflow = (u64::from(u32::MAX) + 1) * BLOCK_SIZE_U64;
            let largest = builder().with_memory_capacity(overflow - 1);
            assert_eq!(largest.memory_chunks().unwrap(), u32::MAX);
            for bytes in [overflow, u64::MAX] {
                assert!(matches!(
                    builder().with_memory_capacity(bytes).build(),
                    Err(crate::Error::InvalidArgument(
                        "a memory tier holds at most 2^32 - 1 chunks"
                    ))
                ));
            }
        });
    }

    #[cfg(unix)]
    #[test]
    fn invalid_disk_settings_fail_even_with_a_shared_owner() {
        TestSchedule::check(|| {
            let dir = tempfile::tempdir().unwrap();
            let first = dir.path().join("first");
            let second = dir.path().join("second");
            #[cfg(feature = "shuttle")]
            let files = FileSystem::default();
            #[cfg(feature = "shuttle")]
            let transport = TestTransport::default();
            let disks = |a, b| {
                let cache = builder()
                    .with_disk_file(&first, a)
                    .with_disk_file(&second, b)
                    .with_direct_io(false);
                #[cfg(feature = "shuttle")]
                let cache = cache
                    .with_test_file_system(files.clone())
                    .with_test_transport(transport.clone());
                cache
            };

            let block = BLOCK_SIZE_U64;
            let half = (1_u64 << 31) * block;
            for shared in [false, true] {
                let _owner = shared.then(|| {
                    disks(block, block)
                        .with_multiprocess_sharing()
                        .build()
                        .unwrap()
                });
                if shared {
                    assert!(matches!(
                        disks(block, block)
                            .with_multiprocess_sharing()
                            .with_disk_queue_depth(0)
                            .build(),
                        Err(crate::Error::InvalidArgument("queue depth must be > 0"))
                    ));
                }
                for (a, b) in [
                    (0, 0),
                    (block - 1, block - 1),
                    (block, 2 * block),
                    (half, half),
                    (u64::MAX, u64::MAX),
                ] {
                    let cache = disks(a, b).with_max_tracked_paths(1);
                    let cache = if shared {
                        cache.with_multiprocess_sharing()
                    } else {
                        cache
                    };
                    assert!(matches!(
                        cache.build(),
                        Err(crate::Error::InvalidArgument(_))
                    ));
                }
            }
        });
    }
}

#[cfg(test)]
#[cfg(all(unix, feature = "object-store"))]
#[allow(dead_code, unused_imports)] // OS process tests use a subset of these fixtures.
mod tests;
