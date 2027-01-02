//! Tiers are exclusive: a block is in one at a time, and the index names it there.

#[cfg(all(test, feature = "shuttle"))]
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::atomic::AtomicU64 as StdAtomicU64;
use std::time::Duration;

use disk_writer::DiskTier;
use disk_writer::DiskWriter;

use super::chunks::ChunkTier;
use super::disk::CacheFiles;
use super::in_flight::InFlight;
#[cfg(unix)]
use super::in_flight::WaitDeadline;
use super::index::BlockTable;
use super::index::FileVersion;
use super::index::Location;
use super::index::PathRetirement;
use super::index::PathTable;
use super::index::PlannedBlock;
use super::index::ReadPlan;
use super::index::RetiredVersions;
use super::index::UncacheableObject;
use super::index::VersionHint;
use super::memory::MemoryChunkReader;
use super::memory::MemoryPool;
#[cfg(all(unix, test, feature = "object-store", not(feature = "shuttle")))]
use super::persistence::LogBase;
use super::persistence::VersionOnDisk;
use crate::cache::BlockKey;
use crate::cache::CachePath;
use crate::cache::FileVersionId;
use crate::cache::policy::PlacementPolicy;
use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPolicy;
use crate::cache::policy::Tier;
#[cfg(unix)]
use crate::cache::read_output::ReadOutput;
use crate::cache::stats::LocalStats;
#[cfg(all(unix, test, feature = "object-store"))]
use crate::io::backend_loop::ReadPause;
use crate::io::error::Result;
#[cfg(all(unix, test, feature = "object-store", not(feature = "shuttle")))]
use crate::io::file_system::FileSystem;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::Ordering;
#[cfg(all(test, feature = "shuttle"))]
use crate::io::sync::cooperative_yield;
use crate::io::time::Clock;

#[cfg(any(test, feature = "__verify"))]
mod at_rest;
#[cfg(all(test, feature = "shuttle"))]
pub(in crate::cache) use at_rest::AtRestError;
mod disk_writer;
mod eviction;
mod fill;
#[cfg(all(unix, feature = "__fuzz"))]
mod fuzzing;
mod locate;
mod located_run;
mod partial_read;
mod publication;
mod spans;
mod tier_work;
mod write_through;

pub(in crate::cache) use fill::FetchedBlocks;
#[cfg(all(unix, feature = "__fuzz"))]
pub use fuzzing::FuzzedLogBase;
#[cfg(all(unix, feature = "__fuzz"))]
pub use fuzzing::FuzzedLogRecords;
#[cfg(unix)]
pub(in crate::cache) use located_run::LocatedRun;
pub(in crate::cache) use partial_read::PartialRead;
use partial_read::ReadDestination;
pub(in crate::cache) use spans::ReadSpans;
pub(in crate::cache) use tier_work::HeldRun;
pub(in crate::cache) use tier_work::TierWork;

type ResolvedRead<'p> = (CacheableFile<'p>, Option<Arc<ProvisionalRead>>);

pub(in crate::cache) struct ObjectCache {
    clock: Clock,
    in_flight_wait_timeout: Option<Duration>,
    zero_copy_min_bytes: usize,
    tiers: Arc<Tiers>,
    in_flight: Arc<InFlight>,
    writer: Option<DiskWriter>,
}

/// The index and the two tiers it names: what reads and the disk writer share.
struct Tiers {
    paths: PathTable,
    evicted_blocks: StdAtomicU64,
    blocks: BlockTable,
    memory: Arc<MemoryPool>,
    disk: Option<DiskTier>,
    /// Serializes retirement and provisional-commit completion on caches without a persistence log
    /// (giving memory-only and unlogged disk caches the same linearizable retirement fence that
    /// `PersistenceLog::changes()` provides when `<log>` is configured).
    retire_lock: Mutex<()>,
    placement: Arc<dyn PlacementPolicy>,
}

impl ObjectCache {
    #[cfg(all(test, any(unix, feature = "simulation")))]
    pub(in crate::cache) fn disk_queue_depth(&self) -> u32 {
        self.tiers.disk().files.queue_depth().get()
    }

    #[cfg(any(test, feature = "__verify"))]
    pub(in crate::cache) fn wait_for_disk_writes(&self) {
        if let Some(disk) = &self.tiers.disk {
            disk.wait_for_idle();
        }
    }

    #[cfg(all(unix, test, feature = "object-store"))]
    pub(in crate::cache) fn pausing_next_read(&self) -> ReadPause {
        self.tiers.disk().files.pausing_next_read()
    }

    pub(in crate::cache) fn with_in_flight_wait_timeout(
        mut self,
        timeout: Option<Duration>,
    ) -> Self {
        self.in_flight_wait_timeout = timeout;
        self
    }

    #[cfg(unix)]
    pub(in crate::cache) fn new_wait_deadline(&self) -> Option<WaitDeadline> {
        self.in_flight_wait_timeout.map(|_| WaitDeadline::default())
    }

    #[cfg(unix)]
    pub(in crate::cache) fn wake_due_wait_deadlines<'a>(
        &self,
        deadlines: impl Iterator<Item = &'a WaitDeadline>,
    ) {
        if self.in_flight_wait_timeout.is_some() {
            let now = self.clock.now();
            for deadline in deadlines {
                deadline.wake_if_due(now);
            }
        }
    }

    #[cfg(unix)]
    pub(in crate::cache) fn next_wait_timeout<'a>(
        &self,
        deadlines: impl Iterator<Item = &'a WaitDeadline>,
    ) -> Option<Duration> {
        self.in_flight_wait_timeout?;
        let now = self.clock.now();
        deadlines
            .filter_map(|deadline| deadline.remaining(now))
            .min()
    }

    #[cfg(any(test, all(unix, feature = "__fuzz", feature = "shuttle", t4_simulated)))]
    pub(in crate::cache) fn in_flight_blocks(&self) -> usize {
        self.in_flight.count()
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub(in crate::cache) fn in_flight_is_empty(&self) -> bool {
        self.in_flight.is_empty()
    }
    #[cfg(all(test, any(unix, not(feature = "shuttle"))))]
    pub(in crate::cache) fn waiting_reads(&self) -> usize {
        self.in_flight.waiting_reads()
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(in crate::cache) fn next_version_id(&self) -> u64 {
        self.tiers.paths.next_id()
    }

    #[cfg(all(
        test,
        any(not(feature = "shuttle"), all(unix, feature = "object-store"))
    ))]
    pub(in crate::cache) fn tracked_paths_len(&self) -> usize {
        self.tiers.paths.len()
    }

    #[cfg(any(test, feature = "__verify"))]
    pub(in crate::cache) fn tracked_paths_capacity(&self) -> usize {
        self.tiers.paths.capacity().get()
    }

    #[cfg(all(unix, test, feature = "object-store"))]
    pub(in crate::cache) fn pending_log_metadata_counts(&self) -> (usize, usize) {
        self.tiers
            .disk
            .as_ref()
            .map_or((0, 0), |disk| disk.files.pending_log_metadata_counts())
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) fn new(
        memory_chunks: NonZeroU32,
        disk: impl Into<Option<CacheFiles>>,
        placement: Arc<dyn PlacementPolicy>,
    ) -> Result<Self> {
        Self::open(
            memory_chunks.get(),
            disk.into(),
            placement,
            None,
            Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
    }

    #[cfg(any(
        all(test, any(unix, feature = "shuttle", feature = "simulation")),
        all(unix, feature = "__fuzz")
    ))]
    pub(in crate::cache) fn open(
        memory_chunks: u32,
        disk: Option<CacheFiles>,
        placement: Arc<dyn PlacementPolicy>,
        max_tracked_paths: Option<NonZeroUsize>,
        clock: Clock,
        #[cfg(feature = "simulation")] sim: Option<(crate::sim::Simulation, u64)>,
    ) -> Result<Self> {
        let capacity = max_tracked_paths.unwrap_or_else(|| {
            let disk_chunks = disk
                .as_ref()
                .map_or(0, |files| files.chunk_count() as usize);
            Self::default_tracked_paths(memory_chunks, disk_chunks)
        });
        Self::open_with_path_capacity(
            memory_chunks,
            disk,
            placement,
            capacity,
            clock,
            #[cfg(feature = "simulation")]
            sim,
        )
    }

    pub(in crate::cache) fn open_with_path_capacity(
        memory_chunks: u32,
        mut disk: Option<CacheFiles>,
        placement: Arc<dyn PlacementPolicy>,
        tracked_paths_capacity: NonZeroUsize,
        clock: Clock,
        #[cfg(feature = "simulation")] sim: Option<(crate::sim::Simulation, u64)>,
    ) -> Result<Self> {
        #[cfg(feature = "simulation")]
        if let Some((sim, open_epoch)) = &sim
            && sim.core().process_epoch() != *open_epoch
        {
            return Err(crate::Error::Io(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "simulated process crashed or rebooted during cache open",
            )));
        }
        let paths = PathTable::with_capacity(tracked_paths_capacity);
        let kept = disk
            .as_mut()
            .map(|files| files.restore_paths(&paths))
            .unwrap_or_default();
        let tiers = Arc::new(Tiers {
            paths,
            blocks: BlockTable::new(),
            evicted_blocks: Default::default(),
            memory: Arc::new(MemoryPool::new(memory_chunks)?),
            disk: disk.map(|files| {
                DiskTier::new(
                    files,
                    memory_chunks,
                    #[cfg(feature = "simulation")]
                    sim.as_ref().map(|(sim, _)| sim.clone()),
                )
            }),
            retire_lock: Mutex::new(()),
            placement,
        });
        // A failed writer start must leave the shared placement policy intact.
        let writer = if tiers.disk.is_some() {
            #[cfg(feature = "simulation")]
            let writer = match sim {
                Some((sim, open_epoch)) => {
                    DiskWriter::start_simulated(Arc::clone(&tiers), sim, open_epoch)?
                }
                None => DiskWriter::start(Arc::clone(&tiers))?,
            };
            #[cfg(not(feature = "simulation"))]
            let writer = DiskWriter::start(Arc::clone(&tiers))?;
            Some(writer)
        } else {
            None
        };
        let cache = Self {
            clock,
            in_flight_wait_timeout: None,
            zero_copy_min_bytes: 0,
            tiers,
            in_flight: Arc::default(),
            writer,
        };
        cache.tiers.restore_blocks(&kept);
        Ok(cache)
    }

    #[cfg(all(unix, test, feature = "object-store", not(feature = "shuttle")))]
    #[expect(
        clippy::unwrap_used,
        reason = "The test fixture requires a live persistence log."
    )]
    pub(in crate::cache) fn replay_log(
        log: &std::path::Path,
        first: &std::path::Path,
        chunks: u32,
    ) -> Option<LogBase> {
        let file_system = FileSystem::default();
        let file = file_system.open_existing(first, false).unwrap();
        super::persistence::PersistenceLog::at(&file_system, log, &[file], chunks)
            .unwrap()?
            .replay()
    }

    #[cfg(all(unix, test, feature = "object-store", not(feature = "shuttle")))]
    pub(in crate::cache) fn flush_persistence_log(&self) {
        if let Some(disk) = &self.tiers.disk {
            disk.files.flush_log();
        }
    }

    #[cfg(all(feature = "object-store", any(all(unix, test), feature = "__verify")))]
    pub(in crate::cache) fn abandon_persistence(&self) {
        if let Some(disk) = &self.tiers.disk {
            disk.files.abandon_log();
        }
    }

    #[cfg(all(test, any(feature = "shuttle", all(unix, feature = "object-store"))))]
    pub(in crate::cache) fn persistence_throttled(&self) -> bool {
        self.tiers
            .disk
            .as_ref()
            .is_some_and(|disk| disk.files.persistence_throttled())
    }

    pub(in crate::cache) fn stats(&self) -> LocalStats {
        let memory = &self.tiers.memory;
        let disk = self.tiers.disk.as_ref().map(|tier| &tier.files);
        LocalStats {
            memory_chunks: memory.chunk_count(),
            memory_free: memory.free_count(),
            pinned_chunks: memory.caller_pinned_chunks(),
            disk_chunks: disk.map_or(0, CacheFiles::chunk_count),
            disk_free: disk.map_or(0, CacheFiles::free_chunk_count),
            disk_failed: disk.is_some_and(CacheFiles::failed),
            persistence_failed: disk.is_some_and(CacheFiles::persistence_failed),
            tracked_paths: self.tiers.paths.len(),
            evicted_blocks: self.tiers.evicted_blocks.load(Ordering::Relaxed),
        }
    }

    pub(in crate::cache) fn known_size(&self, path: &[u8], e_tag: Option<&str>) -> Option<u64> {
        self.tiers.paths.known_size(path, e_tag)
    }

    /// Cleanly drains pending disk writes, closes the disk tier for new writes, and flushes
    /// remaining persistence log records. Idempotent with [`Drop`].
    pub(in crate::cache) async fn shutdown(&self) -> Result<()> {
        let Some(writer) = &self.writer else {
            return Ok(());
        };
        writer.shutdown().await?;
        self.tiers
            .disk()
            .files
            .seal()
            .inspect_err(|_| self.tiers.retire_unreachable())
    }

    #[expect(clippy::expect_used, reason = "The default path limit is positive.")]
    pub(in crate::cache) fn default_tracked_paths(
        memory_chunks: u32,
        disk_chunks: usize,
    ) -> NonZeroUsize {
        let total_chunks = (memory_chunks as usize).saturating_add(disk_chunks);
        let default = PathTable::DEFAULT_MIN_CAPACITY.max(total_chunks.saturating_mul(4));
        NonZeroUsize::new(default).expect("default tracked paths is non-zero")
    }

    #[cfg(all(
        test,
        any(unix, feature = "shuttle", feature = "simulation", feature = "__fuzz")
    ))]
    pub(in crate::cache) fn resolve<'p>(
        &self,
        path: &'p [u8],
        e_tag: Option<&str>,
        size: u64,
    ) -> std::result::Result<CacheableFile<'p>, UncacheableObject> {
        let (file, provisional) = self.resolve_provisional(path, e_tag, size)?;
        if let Some(provisional) = provisional {
            provisional.commit();
        }
        Ok(file)
    }

    /// An empty range requests a version for the test without a placement decision.
    #[cfg(all(
        test,
        any(unix, feature = "shuttle", feature = "simulation", feature = "__fuzz")
    ))]
    #[expect(
        clippy::expect_used,
        reason = "An empty range cannot bypass resolution."
    )]
    pub(in crate::cache) fn resolve_provisional<'p>(
        &self,
        path: &'p [u8],
        e_tag: Option<&str>,
        size: u64,
    ) -> std::result::Result<ResolvedRead<'p>, UncacheableObject> {
        Ok(self
            .resolve_for_read(path, e_tag, size, &(0..0), None)?
            .expect("empty ranges never bypass resolution"))
    }

    pub(in crate::cache) fn resolve_for_ranges<'p>(
        &self,
        path: &'p [u8],
        e_tag: Option<&str>,
        size: u64,
        ranges: &ReadSpans,
        intent: Option<ReadIntent>,
    ) -> std::result::Result<Option<ResolvedRead<'p>>, UncacheableObject> {
        self.resolve_for_read(path, e_tag, size, &ranges.summary(), intent)
    }

    /// A cold bypass joins a matching fill or returns `None` for a direct fetch.
    /// Other cold misses can stage a new version.
    /// Each reader of a staged version holds a lease. Only an admitted block can commit it.
    pub(in crate::cache) fn resolve_for_read<'p>(
        &self,
        path: &'p [u8],
        e_tag: Option<&str>,
        size: u64,
        range: &Range<u64>,
        intent: Option<ReadIntent>,
    ) -> std::result::Result<Option<ResolvedRead<'p>>, UncacheableObject> {
        let e_tag = PathTable::cacheable(path, e_tag, size)?;
        let paths = &self.tiers.paths;
        // A zero from the last commit makes its path visible to find.
        // Otherwise a bypass must recheck even if that fill commits after the miss.
        let had_provisional = paths.has_provisional();
        if let Some(version) = paths.find(path, e_tag, size) {
            return Ok(Some((CacheableFile { path, version }, None)));
        }
        let start = range.start.min(size);
        let end = range.end.min(size).max(start);
        let bypass = start < end && self.tiers.placement.bypasses_cold_read(start..end, intent);

        // A first eviction can race a miss. Keep the log lock through stage_read
        // whenever this read can create a new identity.
        let mut changes = (!bypass || paths.has_evicted()).then(|| self.tiers.changes_guard());
        if let Some(guard) = &mut changes
            && let Some(version) = self.tiers.adopt_matching(guard, path, e_tag, size)
        {
            return Ok(Some((CacheableFile { path, version }, None)));
        }
        let resolved = |(version, staged): (FileVersion, bool)| {
            let provisional = staged.then(|| {
                Arc::new(ProvisionalRead {
                    tiers: Arc::clone(&self.tiers),
                    path: Box::from(path),
                    e_tag: Box::from(e_tag),
                    version,
                    committed: AtomicBool::new(false),
                })
            });
            (CacheableFile { path, version }, provisional)
        };
        if bypass {
            drop(changes);
            return Ok(paths
                .join_provisional(path, e_tag, size, had_provisional)
                .map(resolved));
        }
        let staged_read = paths.stage_read(path, e_tag, size)?;
        drop(changes);
        Ok(Some(resolved(staged_read)))
    }

    #[cfg(all(test, feature = "object-store"))]
    pub(in crate::cache) fn write_admission_tracks(&self) -> usize {
        self.tiers.paths.write_admission_tracks()
    }

    #[cfg(unix)]
    pub(in crate::cache) fn retire_oversized_fetch(&self, id: FileVersionId, path: &[u8]) {
        self.tiers.retire_oversized_fetch(id, Some(path));
    }

    pub(in crate::cache) fn forget_committed(&self, logical_path: &[u8]) {
        self.tiers.forget_committed(logical_path);
    }

    #[cfg(any(unix, feature = "object-store", all(test, feature = "shuttle")))]
    pub(in crate::cache) fn forget_path(&self, path: &[u8], scope: PathRetirement<'_>) {
        self.tiers.forget_path(path, scope);
    }

    pub(in crate::cache) fn forget_all_paths(&self) {
        self.tiers.forget_all_paths();
    }

    pub(in crate::cache) fn start_read<'c>(
        &'c self,
        file: &CacheableFile<'c>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'c dyn ReadPolicy,
    ) -> (PartialRead, TierWork<'c>) {
        let plan = ReadPlan::new(&self.tiers.blocks, file.version, range);
        let range = plan.bytes();
        let read = PartialRead::deferred(file.version, range.clone(), self.zero_copy_min_bytes);
        let work = self.tier_work(reads, *file, range, intent, plan.into_blocks());
        (read, work)
    }

    pub(in crate::cache) fn start_read_ranges<'c>(
        &'c self,
        file: &CacheableFile<'c>,
        ranges: ReadSpans,
        intent: Option<ReadIntent>,
        reads: &'c dyn ReadPolicy,
    ) -> (PartialRead, TierWork<'c>) {
        if let ReadSpans::Single(span) = ranges {
            return self.start_read(file, span, intent, reads);
        }
        let summary = ranges.summary();
        let (read, blocks) = self.plan_ranges(file.version, ranges);
        (read, self.tier_work(reads, *file, summary, intent, blocks))
    }

    fn plan_ranges(
        &self,
        version: FileVersion,
        ranges: ReadSpans,
    ) -> (PartialRead, Vec<PlannedBlock>) {
        let blocks = ReadPlan::sparse(&self.tiers.blocks, version, ranges.spans());
        let destinations = match ranges {
            ReadSpans::Single(span) => ReadSpans::Single(ReadDestination::Deferred(span)),
            ReadSpans::Batch { spans, ranges } => ReadSpans::Batch {
                spans: spans.into_iter().map(ReadDestination::Deferred).collect(),
                ranges,
            },
        };
        (
            PartialRead::new(version, destinations, self.zero_copy_min_bytes),
            blocks,
        )
    }

    #[cfg(unix)]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(in crate::cache) fn start_read_ranges_into<'c>(
        &'c self,
        file: &CacheableFile<'c>,
        ranges: ReadSpans,
        intent: Option<ReadIntent>,
        reads: &'c dyn ReadPolicy,
        output: impl FnMut(Range<u64>) -> Result<ReadOutput>,
    ) -> Result<(PartialRead, TierWork<'c>)> {
        let (mut read, work) = self.start_read_ranges(file, ranges, intent, reads);
        read.supply_outputs(output)?;
        Ok((read, work))
    }

    #[cfg(unix)]
    pub(in crate::cache) fn start_read_into<'c>(
        &'c self,
        file: &CacheableFile<'c>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'c dyn ReadPolicy,
        output: impl FnOnce(Range<u64>) -> Result<ReadOutput>,
    ) -> Result<(PartialRead, TierWork<'c>)> {
        let plan = ReadPlan::new(&self.tiers.blocks, file.version, range);
        let range = plan.bytes();
        let read = PartialRead::into_output(file.version, output(range.clone())?);
        let work = self.tier_work(reads, *file, range, intent, plan.into_blocks());
        Ok((read, work))
    }

    pub(in crate::cache) fn retry<'c>(
        &'c self,
        file: &CacheableFile<'c>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        blocks: BlocksToFetch,
        reads: &'c dyn ReadPolicy,
    ) -> TierWork<'c> {
        let relocated = blocks
            .0
            .iter()
            .map(|block| block.relocated(self.tiers.blocks.get(block.key())))
            .collect();
        let range = file.version.clamp_range(range);
        self.tier_work(reads, *file, range, intent, relocated)
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) fn start_planned_read<'c>(
        &'c self,
        file: &CacheableFile<'c>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'c dyn ReadPolicy,
    ) -> Result<(PartialRead, TierWork<'c>)> {
        let (mut read, mut work) = self.start_read(file, range, intent, reads);
        Self::plan_gets(&mut read, &mut work, file, intent, reads)?;
        Ok((read, work))
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) fn retry_planned<'c>(
        &'c self,
        read: &mut PartialRead,
        file: &CacheableFile<'c>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        blocks: BlocksToFetch,
        reads: &'c dyn ReadPolicy,
    ) -> Result<TierWork<'c>> {
        let mut work = self.retry(file, range, intent, blocks, reads);
        Self::plan_gets(read, &mut work, file, intent, reads)?;
        Ok(work)
    }

    #[cfg(all(test, feature = "shuttle"))]
    fn plan_gets(
        read: &mut PartialRead,
        work: &mut TierWork<'_>,
        file: &CacheableFile<'_>,
        intent: Option<ReadIntent>,
        reads: &dyn ReadPolicy,
    ) -> Result<()> {
        if let Some(held) = work.locate(read)? {
            let gets = held.run().planned_by(reads, file, intent);
            work.take_gets(read, held, &gets);
        }
        Ok(())
    }

    /// Blocks until another test thread fills any fetch this read waits for.
    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) async fn read(
        &self,
        file: &CacheableFile<'_>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &dyn ReadPolicy,
    ) -> Result<PartialRead> {
        let (mut read, mut work) = self.start_planned_read(file, range.clone(), intent, reads)?;
        loop {
            let retry = work.finish(&mut read, None).await?;
            if retry.is_empty() {
                return Ok(read);
            }
            work = self.retry_planned(&mut read, file, range.clone(), intent, retry, reads)?;
        }
    }
}

use changes::ChangesGuard;

mod changes {
    use std::sync::PoisonError;

    use super::CacheFiles;
    use super::Tiers;
    use crate::cache::storage::persistence::LogChanges;
    use crate::io::sync::MutexGuard;

    pub(super) enum ChangesGuard<'a> {
        Logged(LogChanges<'a>),
        Unlogged(Unlogged<'a>),
    }

    /// Only this module can establish that a tier needs no log.
    pub(super) struct Unlogged<'a>(Option<MutexGuard<'a, ()>>);

    impl<'a> ChangesGuard<'a> {
        fn new(log: Option<LogChanges<'a>>) -> Self {
            match log {
                Some(log) => Self::Logged(log),
                None => Self::Unlogged(Unlogged(None)),
            }
        }

        pub(super) fn log(&self) -> Option<&LogChanges<'a>> {
            match self {
                Self::Logged(log) => Some(log),
                Self::Unlogged(_) => None,
            }
        }

        pub(super) fn log_mut(&mut self) -> Option<&mut LogChanges<'a>> {
            match self {
                Self::Logged(log) => Some(log),
                Self::Unlogged(_) => None,
            }
        }
    }

    impl CacheFiles {
        pub(super) fn changes_guard(&self) -> ChangesGuard<'_> {
            ChangesGuard::new(self.log_changes())
        }
    }

    impl Tiers {
        pub(super) fn changes_guard(&self) -> ChangesGuard<'_> {
            ChangesGuard::new(self.log_changes())
        }

        pub(super) fn changes_lock(&self) -> ChangesGuard<'_> {
            let mut changes = self.changes_guard();
            if let ChangesGuard::Unlogged(Unlogged(retirement)) = &mut changes {
                *retirement = Some(
                    self.retire_lock
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner),
                );
            }
            changes
        }
    }
}

impl Drop for ObjectCache {
    fn drop(&mut self) {
        if let Some(writer) = &self.writer {
            writer.stop();
        }
    }
}

impl Tiers {
    /// Replay checks that each chunk occurs once and belongs to this tier.
    fn restore_blocks(&self, versions: &[VersionOnDisk]) {
        for on_disk in versions {
            let version = on_disk.version();
            for &(index, chunk) in on_disk.blocks() {
                let key = BlockKey::new(version.id(), index);
                self.disk().files.restore_chunk(chunk, key);
                let placed = self.blocks.install(key, None, Location::Disk(chunk));
                assert!(placed, "a base names a block once");
                self.placement.on_admit(Tier::Disk, chunk, key);
            }
        }
    }

    /// Eviction closes a chunk before it removes the index entry. The producer
    /// already holds its own chunk, but a different location needs a fresh pin.
    fn published_location(
        &self,
        key: BlockKey,
        producer: Option<&MemoryChunkReader<'_>>,
    ) -> Option<Location> {
        self.blocks.get(key).filter(|&location| match location {
            Location::Memory(chunk) if producer.is_some_and(|reader| chunk == reader.chunk()) => {
                self.memory.chunk_table().has_published_block(chunk, key)
            }
            Location::Memory(chunk) => self.memory.read(chunk, key).is_some(),
            Location::Disk(chunk) => self.disk().files.read_chunk_handle(chunk, key).is_some(),
        })
    }

    /// Only disk locations, restored entries, and the disk writer can take this path.
    #[expect(
        clippy::expect_used,
        reason = "Only a cache with a disk tier issues disk operations."
    )]
    fn disk(&self) -> &DiskTier {
        self.disk
            .as_ref()
            .expect("a disk operation has a disk tier")
    }

    fn log_changes(&self) -> Option<super::persistence::LogChanges<'_>> {
        self.disk.as_ref().and_then(|disk| disk.files.log_changes())
    }

    fn adopt_matching(
        &self,
        changes: &mut ChangesGuard<'_>,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        let (version, evicted) = changes
            .log()?
            .adopt_matching(&self.paths, path, e_tag, size)?;
        if let Some(id) = evicted {
            self.retire_if_unlogged(id, changes);
        }
        Some(version)
    }

    fn admit_committed(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> std::result::Result<(FileVersion, VersionHint), UncacheableObject> {
        let e_tag = PathTable::cacheable(path, Some(e_tag), size)?;
        let prepared = self.paths.opposite_key_if_seen(path);
        let mut changes = self.changes_lock();
        if !CachePath::is_immutable(path) {
            // The log lock excludes other writes and cold reads through publication.
            self.adopt_matching(&mut changes, path, e_tag, size);
        }
        let (outcome, retired, other) = self.paths.admit_committed(path, e_tag, size, prepared);
        let resolved = outcome.map(|version| (version, self.paths.write_hint(version)));
        self.retire_committed_locked(
            path,
            other.as_deref(),
            outcome.ok().map(|v| v.id()),
            retired,
            changes,
        );
        resolved
    }

    fn forget_committed(&self, logical_path: &[u8]) {
        if logical_path.len() > PathTable::MAX_PATH_LEN {
            return;
        }
        let other = CachePath::opposite_key(logical_path);
        let changes = self.changes_lock();
        let retired = self.paths.forget_committed(logical_path, other.as_deref());
        self.retire_committed_locked(logical_path, other.as_deref(), None, retired, changes);
    }

    /// Both keys share one flush, even when the log alone still names a version.
    fn retire_committed_locked(
        &self,
        path: &[u8],
        other: Option<&[u8]>,
        keep: Option<FileVersionId>,
        mut retired: RetiredVersions,
        changes: ChangesGuard<'_>,
    ) {
        if let (Some(log), Some(key)) = (changes.log(), other) {
            log.collect_path_with(key, PathRetirement::All, |id| retired.push_unique(id));
        }
        self.retire_path_locked(path, PathRetirement::All, keep, retired, changes);
    }

    #[cfg(any(unix, feature = "object-store", all(test, feature = "shuttle")))]
    fn forget_path(&self, path: &[u8], scope: PathRetirement<'_>) {
        let changes = self.changes_lock();
        let retired = self.paths.forget(path, scope);
        self.retire_path_locked(path, scope, None, retired, changes);
    }

    fn forget_all_paths(&self) {
        let changes = self.changes_lock();
        let mut retired = self.paths.clear();
        if let Some(log) = changes.log() {
            log.collect_all(&mut retired);
        }
        self.retire_versions_locked(&retired, changes);
    }

    /// A fresh write retires every previous ID, even for an identical ETag.
    #[cfg(feature = "object-store")]
    pub(super) fn resolve_fresh_write(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        ticket: u64,
    ) -> Option<FileVersion> {
        let Ok(e_tag) = PathTable::cacheable(path, Some(e_tag), size) else {
            self.paths.cancel_write_admission(path);
            return None;
        };
        let changes = self.changes_lock();
        let (version, retired) = self.paths.replace_for_write(path, e_tag, size, ticket)?;
        self.retire_path_locked(path, PathRetirement::All, None, retired, changes);
        version
    }

    /// Single owner of the one-persisted-ID-per-path invariant across single-path mutations:
    /// merges any matching persisted ID that eviction removed from `PathTable` into `retired`
    /// before retiring memory/disk blocks and updating `<log>` under `changes`.
    fn retire_path_locked(
        &self,
        path: &[u8],
        scope: PathRetirement<'_>,
        keep: Option<FileVersionId>,
        mut retired: RetiredVersions,
        mut changes: ChangesGuard<'_>,
    ) {
        if let Some(log) = changes.log() {
            log.collect_path_with(path, scope, |id| {
                if Some(id) != keep {
                    retired.push_unique(id);
                }
            });
        }
        if let Some(id) = retired.evicted() {
            self.retire_if_unlogged(id, &mut changes);
        }
        if !retired.as_slice().is_empty() {
            self.retire_versions_locked(retired.as_slice(), changes);
        }
    }

    /// A queued disk write must lose both names for the ID before it can publish.
    fn retire_oversized_fetch(&self, id: FileVersionId, provisional_path: Option<&[u8]>) {
        let changes = self.changes_lock();
        self.paths.forget_version(id, provisional_path);
        self.retire_versions_locked(&[id], changes);
    }

    /// A log reset can remove the last name of an earlier capacity victim.
    /// Check both indexes under the same lock as adoption and publication.
    fn retire_unreachable(&self) {
        if !self.disk().files.has_log() {
            return;
        }
        let ids = self.blocks.untracked_versions(&self.paths);
        let mut changes = self.changes_guard();
        for id in ids {
            if !self.paths.contains_id(id) {
                self.retire_if_unlogged(id, &mut changes);
            }
        }
    }

    fn retire_if_unlogged(&self, id: FileVersionId, changes: &mut ChangesGuard<'_>) {
        if !changes.log().is_some_and(|log| log.retains_version(id)) {
            self.retire_blocks_locked(id, changes);
        }
    }

    /// Retirement frees disk chunks under the log lock before the writer can reuse them.
    /// The simulator can run the writer only after the lock release.
    fn retire_versions_locked(&self, retired: &[FileVersionId], mut changes: ChangesGuard<'_>) {
        for &id in retired {
            self.retire_blocks_locked(id, &mut changes);
        }
        if let Some(disk) = &self.disk
            && let Some(log) = changes.log_mut()
        {
            match disk.files.retire_logged_versions(log, &self.paths, retired) {
                Ok(true) => disk.request_compaction(changes),
                Ok(false) => {}
                Err(_) => {
                    drop(changes);
                    self.retire_unreachable();
                }
            }
        }
    }

    fn retire_blocks_locked(&self, id: FileVersionId, changes: &mut ChangesGuard<'_>) {
        self.blocks.remove_version_with(id, |block, location| {
            // Each Shuttle PCT yield demotes this thread. A stale reader can refill
            // the chunk before we pin it. RAM needs three demotions and disk needs six.
            #[cfg(all(test, feature = "shuttle"))]
            for _ in 0..8 {
                cooperative_yield();
            }
            // Route through reader eviction so closing a refilled chunk removes its
            // re-inserted `BlockTable` entry while the pin still prevents reuse.
            match location {
                Location::Memory(chunk) => {
                    if let Some(held) = self.memory.read_from_table(chunk, block) {
                        publication::PinnedBlock::Memory(&held).evict(&self.blocks);
                    }
                }
                Location::Disk(chunk) => {
                    if let Some(held) = self.disk().files.read_chunk_handle(chunk, block) {
                        self.evict_disk_reader_locked(held, changes);
                    }
                }
            }
        });
    }

    fn commit_provisional(&self, path: &[u8], e_tag: &str, version: FileVersion) {
        let changes = self.changes_lock();
        let (committed, retired) = self.paths.commit_provisional(path, e_tag, version);
        if committed {
            self.retire_path_locked(
                path,
                PathRetirement::All,
                Some(version.id()),
                retired,
                changes,
            );
        }
    }
}

/// The lease commits when the first admitted block settles in a tier or passes to waiters.
/// Bypassed blocks retain the lease for oversized responses. Drop releases an uncommitted lease.
pub(in crate::cache) struct ProvisionalRead {
    tiers: Arc<Tiers>,
    path: Box<[u8]>,
    e_tag: Box<str>,
    version: FileVersion,
    committed: AtomicBool,
}

impl std::fmt::Debug for ProvisionalRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProvisionalRead")
            .field("version", &self.version)
            .field("committed", &self.committed)
            .finish_non_exhaustive()
    }
}

impl ProvisionalRead {
    pub(super) fn path(&self) -> &[u8] {
        &self.path
    }

    pub(super) fn commit(&self) {
        if self.committed.load(Ordering::Acquire) {
            return;
        }
        self.tiers
            .commit_provisional(&self.path, &self.e_tag, self.version);
        self.committed.store(true, Ordering::Release);
    }
}

impl Drop for ProvisionalRead {
    fn drop(&mut self) {
        if !self.committed.load(Ordering::Acquire) {
            self.tiers
                .paths
                .release_provisional(&self.path, &self.e_tag, self.version);
        }
    }
}

impl FileVersion {
    fn clamp_range(self, range: Range<u64>) -> Range<u64> {
        let end = range.end.min(self.size());
        range.start.min(end)..end
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::cache) struct CacheableFile<'p> {
    path: &'p [u8],
    version: FileVersion,
}

impl<'p> CacheableFile<'p> {
    #[cfg(unix)]
    pub(in crate::cache) fn named(path: &'p [u8], version: FileVersion) -> Self {
        Self { path, version }
    }

    #[cfg(any(unix, all(test, feature = "shuttle")))]
    pub(in crate::cache) fn version(&self) -> FileVersion {
        self.version
    }
}

/// Its caller learns only whether any is left: the cache finds each block again.
#[derive(Debug)]
pub(in crate::cache) struct BlocksToFetch(Vec<PlannedBlock>);

impl BlocksToFetch {
    pub(in crate::cache) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) fn len(&self) -> usize {
        self.0.len()
    }
}

#[cfg(test)]
#[cfg(feature = "shuttle")]
mod test_policy;

#[cfg(test)]
#[cfg(feature = "shuttle")]
mod shuttle_tests;

// `[0..MIB]` is a list of one fetch, not the range's offsets.
#[allow(clippy::single_range_in_vec_init)]
#[cfg(test)]
#[cfg(feature = "shuttle")]
mod tests;
