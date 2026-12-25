//! Tiers are exclusive: a block is in one at a time, and the index names it there.

use std::num::{NonZeroU32, NonZeroUsize};
use std::ops::Range;
use std::time::Duration;

use super::disk::CacheFiles;
use super::in_flight::InFlight;
use super::index::{
    ActiveVersion, BlockTable, FileVersion, Location, PathRetirement, PathTable, PlannedBlock,
    UncacheableObject,
};
use super::memory::MemoryPool;
use crate::cache::FileVersionId;
use crate::cache::policy::{PlacementPolicy, ReadIntent, ReadPolicy};
#[cfg(unix)]
use crate::cache::read_output::ReadOutput;
use crate::io::error::Result;
#[cfg(unix)]
use crate::io::file_system::FileIdentity;
use crate::io::sync::Arc;
use crate::io::sync::atomic::{AtomicBool, Ordering};
use disk_writer::{DiskWriter, PendingDisk};

#[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
mod at_rest;
#[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
pub(in crate::cache) use at_rest::AtRestError;
mod disk_writer;
mod eviction;
mod fill;
#[cfg(all(unix, feature = "__fuzz"))]
mod fuzzing;
mod locate;
mod located_run;
mod partial_read;
mod restart;
mod tier_work;
mod write_through;

#[cfg(all(feature = "__fuzz", feature = "object-store"))]
pub use at_rest::VersionBytes;
pub(in crate::cache) use fill::FetchedBlocks;
#[cfg(all(unix, feature = "__fuzz"))]
pub use fuzzing::{FuzzedLogBase, FuzzedLogEntry, FuzzedLogRecords, FuzzedVersion};
#[cfg(unix)]
pub(in crate::cache) use located_run::LocatedRun;
pub(in crate::cache) use partial_read::PartialRead;
pub(in crate::cache) use tier_work::{HeldRun, TierWork};

pub(in crate::cache) struct ObjectCache {
    clock: crate::io::time::Clock,
    in_flight_wait_timeout: Option<Duration>,
    tiers: Arc<Tiers>,
    in_flight: Arc<InFlight>,
    writer: Option<DiskWriter>,
}

/// The index and the two tiers it names: what reads and the disk writer share.
struct Tiers {
    paths: PathTable,
    blocks: Arc<BlockTable>,
    memory: Arc<MemoryPool>,
    disk: Option<DiskTier>,
    placement: Arc<dyn PlacementPolicy>,
}

struct DiskTier {
    files: CacheFiles,
    pending: Arc<PendingDisk>,
}

impl ObjectCache {
    #[cfg(any(all(unix, test), all(test, feature = "shuttle"), feature = "__fuzz"))]
    pub(in crate::cache) fn wait_for_disk_writes(&self) {
        if let Some(disk) = &self.tiers.disk {
            disk.pending.wait_for_idle();
        }
    }

    pub(in crate::cache) fn with_in_flight_wait_timeout(
        mut self,
        timeout: Option<Duration>,
    ) -> Self {
        self.in_flight_wait_timeout = timeout;
        self
    }

    #[cfg(unix)]
    pub(in crate::cache) fn clock(&self) -> &crate::io::time::Clock {
        &self.clock
    }

    #[cfg(unix)]
    pub(in crate::cache) fn in_flight_wait_timeout(&self) -> Option<Duration> {
        self.in_flight_wait_timeout
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub(in crate::cache) fn in_flight_is_empty(&self) -> bool {
        self.in_flight.is_empty()
    }
    #[cfg(all(test, any(unix, not(feature = "shuttle"))))]
    pub(in crate::cache) fn waiting_reads(&self) -> usize {
        self.in_flight.waiting_reads()
    }

    #[cfg(all(
        test,
        any(not(feature = "shuttle"), all(unix, feature = "object-store"))
    ))]
    pub(in crate::cache) fn tracked_paths_len(&self) -> usize {
        self.tiers.paths.len()
    }

    #[cfg(all(
        test,
        any(not(feature = "shuttle"), all(unix, feature = "object-store"))
    ))]
    pub(in crate::cache) fn tracked_paths_capacity(&self) -> usize {
        self.tiers.paths.capacity().get()
    }

    #[cfg(all(unix, test, feature = "object-store"))]
    pub(in crate::cache) fn pending_log_metadata_counts(&self) -> (usize, usize) {
        self.tiers
            .disk
            .as_ref()
            .and_then(|disk| disk.files.log())
            .map_or(
                (0, 0),
                super::persistence::PersistenceLog::pending_metadata_counts,
            )
    }

    #[cfg(all(unix, test, feature = "object-store", not(feature = "shuttle")))]
    pub(in crate::cache) fn pending_log_prune_scans(&self) -> usize {
        self.tiers
            .disk
            .as_ref()
            .and_then(|disk| disk.files.log())
            .map_or(0, super::persistence::PersistenceLog::pending_prune_scans)
    }

    #[cfg(any(all(test, feature = "shuttle"), all(unix, feature = "__fuzz")))]
    pub(in crate::cache) fn new(
        memory_chunks: NonZeroU32,
        disk: impl Into<Option<CacheFiles>>,
        placement: Arc<dyn PlacementPolicy>,
    ) -> Result<Self> {
        Self::open(
            memory_chunks,
            disk.into(),
            placement,
            None,
            crate::io::time::Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
    }

    pub(in crate::cache) fn open(
        memory_chunks: NonZeroU32,
        mut disk: Option<CacheFiles>,
        placement: Arc<dyn PlacementPolicy>,
        max_tracked_paths: Option<NonZeroUsize>,
        clock: crate::io::time::Clock,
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
        let disk_chunks = disk
            .as_ref()
            .map_or(0, |files| files.chunks().chunk_count() as usize);
        let max_paths = max_tracked_paths
            .unwrap_or_else(|| Self::default_tracked_paths(memory_chunks, disk_chunks));
        if let Some(files) = &mut disk {
            files.set_paths_capacity(max_paths);
        }
        let kept = disk.as_mut().and_then(CacheFiles::take_kept);
        let blocks = Arc::new(BlockTable::new());
        let logged_blocks = disk
            .as_ref()
            .and_then(CacheFiles::log)
            .map(|_| Arc::clone(&blocks));
        let tiers = Arc::new(Tiers {
            paths: PathTable::build(max_paths, logged_blocks),
            blocks,
            memory: Arc::new(MemoryPool::new(memory_chunks)?),
            disk: disk.map(|files| DiskTier {
                pending: Arc::new(PendingDisk::new(
                    memory_chunks.get(),
                    files.queue_depth(),
                    #[cfg(feature = "simulation")]
                    sim.as_ref().map(|(sim, _)| sim.clone()),
                )),
                files,
            }),
            placement,
        });
        // Start fallible `DiskWriter` before `tiers.restore(&kept)` calls `placement.on_admit`,
        // so a spawn failure never mutates a retained `PlacementPolicy`.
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
            tiers,
            in_flight: Arc::default(),
            writer,
        };
        if let Some(kept) = kept {
            cache.tiers.restore(&kept);
        }
        Ok(cache)
    }

    pub(in crate::cache) fn default_tracked_paths(
        memory_chunks: NonZeroU32,
        disk_chunks: usize,
    ) -> NonZeroUsize {
        let total_chunks = (memory_chunks.get() as usize).saturating_add(disk_chunks);
        let default = PathTable::DEFAULT_MIN_CAPACITY.max(total_chunks.saturating_mul(4));
        NonZeroUsize::new(default).expect("default tracked paths is non-zero")
    }

    /// Names its owner's address (`doc/11-shared-mode.md`, decision 6).
    #[cfg(unix)]
    pub(in crate::cache) fn first_file(&self) -> Option<FileIdentity> {
        self.tiers.disk.as_ref()?.files.first_file()
    }

    #[cfg(all(test, any(unix, feature = "shuttle")))]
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

    /// Resolves `path` for a read without overwriting an existing committed version in `PathTable`
    /// until remote bytes actually settle. Returns `(file, Some(lease))` when a provisional entry
    /// was staged; `lease` commits on the first settled block and releases automatically on drop.
    pub(in crate::cache) fn resolve_provisional<'p>(
        &self,
        path: &'p [u8],
        e_tag: Option<&str>,
        size: u64,
    ) -> std::result::Result<(CacheableFile<'p>, Option<Arc<ProvisionalRead>>), UncacheableObject>
    {
        let e_tag = PathTable::cacheable(path, e_tag, size)?;
        let paths = &self.tiers.paths;
        let (version, staged) = if let Some(version) = paths.find(path, e_tag, size) {
            (version, false)
        } else {
            let changes = self.tiers.log_changes();
            self.tiers
                .readopt_version(changes.as_ref(), path, e_tag, size);
            paths.stage_read(path, e_tag, size)?
        };
        let provisional = staged.then(|| {
            Arc::new(ProvisionalRead {
                tiers: Arc::clone(&self.tiers),
                path: Box::from(path),
                e_tag: Box::from(e_tag),
                version,
                committed: AtomicBool::new(false),
            })
        });
        Ok((CacheableFile { path, version }, provisional))
    }

    #[cfg(any(unix, feature = "object-store"))]
    pub(in crate::cache) fn forget_path(&self, path: &[u8], scope: PathRetirement<'_>) {
        self.tiers.forget_path(path, scope);
    }

    #[cfg(any(unix, feature = "object-store"))]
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
        let plan = self.tiers.blocks.plan_read(file.version, range.clone());
        let read = PartialRead::deferred(file.version, plan.bytes());
        let work = TierWork::new(self, reads, *file, range, intent, plan.into_blocks());
        (read, work)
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
        let plan = self.tiers.blocks.plan_read(file.version, range.clone());
        let read = PartialRead::into_output(file.version, output(plan.bytes())?);
        let work = TierWork::new(self, reads, *file, range, intent, plan.into_blocks());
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
        TierWork::new(self, reads, *file, range, intent, relocated)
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

impl Tiers {
    /// Only disk locations, restored entries, and the disk writer can take this path.
    fn disk(&self) -> &DiskTier {
        self.disk
            .as_ref()
            .expect("a disk operation has a disk tier")
    }

    fn log_changes(&self) -> Option<super::persistence::LogChanges<'_>> {
        self.disk
            .as_ref()
            .and_then(|disk| disk.files.log())
            .map(|log| log.changes())
    }

    fn readopt_version(
        &self,
        changes: Option<&super::persistence::LogChanges<'_>>,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) {
        if let Some(version) = changes.and_then(|log| log.matching_version(path, e_tag, size)) {
            self.paths.readopt(path, e_tag, version);
        }
    }

    pub(super) fn resolve_for_write(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> std::result::Result<(ActiveVersion, bool), UncacheableObject> {
        let e_tag = PathTable::cacheable(path, Some(e_tag), size)?;
        let changes = self.log_changes();
        if self.paths.find(path, e_tag, size).is_none() {
            self.readopt_version(changes.as_ref(), path, e_tag, size);
        }
        let (outcome, retired) = self.paths.name_for_write(path, e_tag, size);
        let scope = if outcome.is_ok() {
            PathRetirement::ExceptVersion { e_tag, size }
        } else {
            PathRetirement::All
        };
        let retired = retired.with_logged(changes.as_ref(), path, scope);
        let publish = match outcome {
            Ok((version, naming)) if naming.published_now() => Some((path, e_tag, version)),
            _ => None,
        };
        let admission =
            outcome.map(|(version, naming)| (self.paths.activate(version), naming.has_fresh_id()));
        self.retire_versions_locked(retired.as_slice(), changes, publish);
        admission
    }

    #[cfg(any(unix, feature = "object-store"))]
    fn forget_path(&self, path: &[u8], scope: PathRetirement<'_>) {
        let changes = self.log_changes();
        let retired = self
            .paths
            .forget(path, scope)
            .with_logged(changes.as_ref(), path, scope);
        self.retire_versions_locked(retired.as_slice(), changes, None);
    }

    #[cfg(any(unix, feature = "object-store"))]
    fn forget_all_paths(&self) {
        let changes = self.log_changes();
        let mut retired = self.paths.clear();
        if let Some(log) = &changes {
            log.collect_all(&mut retired);
        }
        self.retire_versions_locked(&retired, changes, None);
    }

    /// Publishes a newly completed write under a fresh `FileVersionId` in place (retiring all
    /// prior committed and provisional versions of `path`) and records `LogEntry::Path`.
    #[cfg(feature = "object-store")]
    pub(super) fn resolve_fresh_write(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        ticket: Option<u64>,
    ) -> Option<ActiveVersion> {
        let Ok(e_tag) = PathTable::cacheable(path, Some(e_tag), size) else {
            if ticket.is_some() {
                self.paths.cancel_write_admission(path);
            }
            return None;
        };
        let changes = self.log_changes();
        let (version, retired) = self.paths.replace_for_write(path, e_tag, size, ticket)?;
        let admission = version.map(|version| self.paths.activate(version));
        let retired = retired.with_logged(changes.as_ref(), path, PathRetirement::All);
        self.retire_versions_locked(
            retired.as_slice(),
            changes,
            version.map(|v| (path, e_tag, v)),
        );
        admission
    }

    /// Reclaims retired chunks and logs their frees. A live disk writer takes compaction
    /// requests even when idle. Release the log lock before the simulator runs the writer
    /// or drains a partial batch.
    fn retire_versions_locked(
        &self,
        retired: &[FileVersionId],
        mut changes: Option<super::persistence::LogChanges<'_>>,
        publish: Option<(&[u8], &str, FileVersion)>,
    ) {
        for &id in retired {
            self.blocks.remove_version_with(id, |block, location| {
                // Under Shuttle PCT, each yield demotes this thread so a concurrent stale
                // reader can evict and refill `chunk` between `remove_version_with`'s unindex
                // and our pin below (memory refill needs >= 3 demotions; disk needs >= 6).
                for _ in 0..8 {
                    crate::io::sync::cooperative_yield();
                }
                // Route through reader eviction so closing a refilled chunk removes its
                // re-inserted `BlockTable` entry while the pin still prevents reuse.
                match location {
                    Location::Memory(chunk) => {
                        if let Some(held) = self.memory.read_from_table(chunk, block) {
                            self.evict_memory_reader(held);
                        }
                    }
                    Location::Disk(chunk) => {
                        if let Some(held) = self.disk().files.chunks().read(chunk, block) {
                            self.evict_disk_reader_locked(held, changes.as_mut());
                        }
                    }
                }
            });
        }
        let mut woke_writer = false;
        if let Some(disk) = &self.disk
            && let Some(log) = changes.as_mut()
        {
            // Compaction drops paths without disk blocks. Keep the new ID until record_path
            // queues it after compaction, under the same lock as the first Add.
            if !log.retire_versions(
                retired,
                &self.paths,
                publish.map(|(_, _, version)| version.id()),
                || match disk.pending.hand_off_compaction() {
                    disk_writer::CompactionHandOff::Inline => true,
                    disk_writer::CompactionHandOff::Deferred => false,
                    disk_writer::CompactionHandOff::WokeWriter => {
                        woke_writer = true;
                        false
                    }
                },
            ) {
                disk.files.chunks().close();
            }
            if let Some((path, e_tag, version)) = publish {
                log.record_path(path, e_tag, version, &self.paths);
            }
        }
        drop(changes);
        if woke_writer {
            #[cfg(feature = "simulation")]
            if let Some(disk) = &self.disk {
                disk.pending.auto_step_if_enabled();
            }
        }
    }

    /// Commits a provisional version into `PathTable` and logs `LogEntry::Path` under the log lock
    /// before its first settled block can enter `BlockTable` or `PendingDisk`.
    fn commit_provisional(&self, path: &[u8], e_tag: &str, version: FileVersion) {
        let changes = self.log_changes();
        let (committed, retired) = self.paths.commit_provisional(path, e_tag, version);
        if committed {
            let retired = retired.with_logged(changes.as_ref(), path, PathRetirement::All);
            self.retire_versions_locked(retired.as_slice(), changes, Some((path, e_tag, version)));
        } else if !retired.as_slice().is_empty() {
            self.retire_versions_locked(retired.as_slice(), changes, None);
        }
    }
}

/// RAII lease for a staged cold-miss version in `PathTable`. Commits on the first settled remote
/// block and releases its provisional slot on drop if the read ends without landing valid bytes.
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
            .field("committed", &self.committed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl ProvisionalRead {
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

#[cfg(all(test, feature = "shuttle"))]
mod test_policy;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

// `[0..MIB]` is a list of one fetch, not the range's offsets.
#[allow(clippy::single_range_in_vec_init)]
#[cfg(all(test, feature = "shuttle"))]
mod tests;
