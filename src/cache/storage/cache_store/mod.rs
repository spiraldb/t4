//! Tiers are exclusive: a block is in one at a time, and the index names it there.

use std::num::{NonZeroU32, NonZeroUsize};
use std::ops::Range;
use std::time::Duration;

use super::disk::CacheFiles;
use super::in_flight::InFlight;
#[cfg(feature = "object-store")]
use super::index::ForgetCondition;
use super::index::{BlockTable, FileVersion, PathTable, PlannedBlock, UncacheableObject};
use super::memory::MemoryPool;
use crate::cache::policy::{PlacementPolicy, ReadIntent, ReadPolicy};
#[cfg(unix)]
use crate::cache::read_output::ReadOutput;
use crate::io::error::Result;
#[cfg(unix)]
use crate::io::file_system::FileIdentity;
use crate::io::sync::Arc;
use disk_writer::{DiskWriter, PendingDisk};

#[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
mod at_rest;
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
    blocks: BlockTable,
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
        let tiers = Arc::new(Tiers {
            paths: PathTable::with_capacity(max_paths),
            blocks: BlockTable::new(),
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
        if let Some(kept) = kept {
            tiers.restore(&kept);
        }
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
        Ok(Self {
            clock,
            in_flight_wait_timeout: None,
            tiers,
            in_flight: Arc::default(),
            writer,
        })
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

    pub(in crate::cache) fn resolve<'p>(
        &self,
        path: &'p [u8],
        e_tag: Option<&str>,
        size: u64,
    ) -> std::result::Result<CacheableFile<'p>, UncacheableObject> {
        let version = self.tiers.resolve(path, e_tag, size)?;
        Ok(CacheableFile { path, version })
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn forget_matching(&self, path: &[u8], condition: &ForgetCondition) {
        self.tiers.forget_matching(path, condition);
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn population_epoch(&self) -> u64 {
        self.tiers.paths.population_epoch()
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

    /// A new version's path is logged under the log's lock, which every add takes too: no add
    /// can name a version before its path. A lookup that finds its version takes no lock.
    fn resolve(
        &self,
        path: &[u8],
        e_tag: Option<&str>,
        size: u64,
    ) -> std::result::Result<FileVersion, UncacheableObject> {
        let e_tag = PathTable::cacheable(path, e_tag, size)?;
        if let Some(version) = self.paths.find(path, e_tag, size) {
            return Ok(version);
        }
        let mut changes = self
            .disk
            .as_ref()
            .and_then(|disk| disk.files.log())
            .map(|log| log.changes());
        if changes.is_some()
            && let Some(version) = self.paths.find(path, e_tag, size)
        {
            return Ok(version);
        }
        if let Some(log) = &mut changes {
            log.retire_persisted_before_naming(path, &self.paths);
        }
        let (version, named_here, superseded) = self.paths.name_version(path, e_tag, size);
        if named_here && let Some(log) = &mut changes {
            log.record_path_version(path, e_tag, version, superseded, &self.paths);
        }
        Ok(version)
    }

    #[cfg(feature = "object-store")]
    fn forget_matching(&self, path: &[u8], condition: &ForgetCondition) {
        if path.len() > PathTable::MAX_PATH_LEN {
            return;
        }
        if let Some(log) = self.disk.as_ref().and_then(|disk| disk.files.log()) {
            log.forget_matching(path, condition, &self.paths);
        } else {
            self.paths.forget_matching(path, condition);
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
