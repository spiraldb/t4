use std::num::{NonZeroU8, NonZeroU32, NonZeroU64, NonZeroUsize};
use std::ops::Range;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;

use super::{
    BoxedRoundEnd, CacheStore, CacheStoreFetch, FileVersionKey, ReadRound, RoundEnd, RoundFetches,
    ServedOutput, VersionIdSource,
};
use crate::cache::network::Sleep;
use crate::cache::policy::{
    ClockPolicy, PlacementPolicy, ReadIntent, ReadPlan, ReadPolicy, TierSizes,
};
#[cfg(unix)]
use crate::cache::read_output::ReadOutput;
#[cfg(feature = "object-store")]
use crate::cache::storage::FileVersion;
#[cfg(unix)]
use crate::cache::storage::WaitDeadline;
use crate::cache::storage::{
    CacheFiles, CacheableFile, DiskFile, FetchedBlocks, HeldRun, ObjectCache, PartialRead,
    PersistenceLog, ProvisionalRead, TierWork, WaitTimer,
};
use crate::io::error::{Error, Result};
use crate::io::file_system::FileSystem;
use crate::io::sync::Arc;

pub(in crate::cache) type PlacementMaker =
    Box<dyn FnOnce(TierSizes) -> Arc<dyn PlacementPolicy> + Send>;

enum PlacementSource {
    Clock,
    Given(PlacementMaker),
    /// Built for a failed open attempt; reused if a later takeover retry succeeds.
    Ready(Arc<dyn PlacementPolicy>),
    /// Handed to an opened cache.
    Spent,
}

pub(in crate::cache) struct TierSettings {
    clock: Option<crate::io::time::Clock>,
    in_flight_wait_timeout: Option<Duration>,
    sleep: Option<Sleep>,
    file_system: FileSystem,
    #[cfg(feature = "simulation")]
    simulation: Option<crate::sim::Simulation>,
    memory_chunks: NonZeroU32,
    disk_files: Vec<DiskFile>,
    log_file: Option<PathBuf>,
    max_log_bytes: NonZeroU64,
    max_tracked_paths: Option<NonZeroUsize>,
    queue_depth: NonZeroU32,
    direct_io: bool,
    placement: PlacementSource,
}

impl TierSettings {
    pub(in crate::cache) fn set_clock(&mut self, clock: crate::io::time::Clock) {
        self.clock = Some(clock);
    }

    #[cfg(feature = "simulation")]
    pub(in crate::cache) fn set_simulation(&mut self, simulation: Option<crate::sim::Simulation>) {
        self.simulation = simulation;
    }

    pub(in crate::cache) fn set_max_log_bytes(&mut self, max_log_bytes: NonZeroU64) {
        self.max_log_bytes = max_log_bytes;
    }

    pub(in crate::cache) fn set_max_tracked_paths(
        &mut self,
        max_tracked_paths: Option<NonZeroUsize>,
    ) {
        self.max_tracked_paths = max_tracked_paths;
    }

    pub(in crate::cache) fn set_in_flight_wait_timeout(&mut self, timeout: Option<Duration>) {
        self.in_flight_wait_timeout = timeout;
    }

    pub(in crate::cache) fn set_sleep(&mut self, sleep: Option<Sleep>) {
        self.sleep = sleep;
    }

    pub(in crate::cache) fn new(
        file_system: FileSystem,
        memory_chunks: NonZeroU32,
        disk_files: Vec<DiskFile>,
        log_file: Option<PathBuf>,
        queue_depth: NonZeroU32,
        direct_io: bool,
        placement: Option<PlacementMaker>,
    ) -> Self {
        Self {
            clock: None,
            in_flight_wait_timeout: None,
            sleep: None,
            file_system,
            #[cfg(feature = "simulation")]
            simulation: None,
            memory_chunks,
            disk_files,
            log_file,
            max_log_bytes: NonZeroU64::new(PersistenceLog::DEFAULT_MAX_LOG_BYTES)
                .expect("default max log bytes is non-zero"),
            max_tracked_paths: None,
            queue_depth,
            direct_io,
            placement: placement.map_or(PlacementSource::Clock, PlacementSource::Given),
        }
    }

    #[cfg(unix)]
    pub(super) fn file_system(&self) -> &FileSystem {
        &self.file_system
    }

    #[cfg(unix)]
    pub(super) fn first_file(&self) -> &Path {
        self.disk_files[0].path()
    }

    fn take_placement(
        &mut self,
        disk_chunks: Option<NonZeroU32>,
    ) -> Result<Arc<dyn PlacementPolicy>> {
        let sizes = TierSizes::new(self.memory_chunks, disk_chunks);
        match std::mem::replace(&mut self.placement, PlacementSource::Spent) {
            PlacementSource::Clock => {
                self.placement = PlacementSource::Clock;
                Ok(Arc::new(ClockPolicy::new(self.memory_chunks, disk_chunks)))
            }
            PlacementSource::Given(make) => Ok(make(sizes)),
            PlacementSource::Ready(policy) => Ok(policy),
            PlacementSource::Spent => Err(Error::InvalidArgument(
                "the placement policy was spent on a cache that failed to open",
            )),
        }
    }

    fn restore_placement(&mut self, policy: Arc<dyn PlacementPolicy>) {
        if matches!(self.placement, PlacementSource::Spent) {
            self.placement = PlacementSource::Ready(policy);
        }
    }
}

pub(in crate::cache) struct InProcessCacheStore {
    cache: Arc<ObjectCache>,
    sleep: Option<Sleep>,
}

impl InProcessCacheStore {
    pub(in crate::cache) fn open(tiers: &mut TierSettings) -> Result<Self> {
        #[cfg(feature = "simulation")]
        let open_epoch = tiers
            .simulation
            .as_ref()
            .map(|sim| (sim.clone(), sim.core().process_epoch()));
        let disk = if tiers.disk_files.is_empty() {
            None
        } else {
            Some(
                CacheFiles::open(
                    &tiers.file_system,
                    &tiers.disk_files,
                    tiers.log_file.as_deref(),
                    tiers.queue_depth,
                    tiers.direct_io,
                )?
                .with_max_log_bytes(tiers.max_log_bytes),
            )
        };
        let disk_chunks = disk.as_ref().map(|files| {
            NonZeroU32::new(files.chunks().chunk_count())
                .expect("a disk file holds at least one chunk")
        });
        let placement = tiers.take_placement(disk_chunks)?;
        let clock = tiers.clock.clone().unwrap_or_default();
        let cache = match ObjectCache::open(
            tiers.memory_chunks,
            disk,
            Arc::clone(&placement),
            tiers.max_tracked_paths,
            clock,
            #[cfg(feature = "simulation")]
            open_epoch,
        ) {
            Ok(cache) => cache.with_in_flight_wait_timeout(tiers.in_flight_wait_timeout),
            Err(error) => {
                tiers.restore_placement(placement);
                return Err(error);
            }
        };
        Ok(Self {
            cache: Arc::new(cache),
            sleep: tiers.sleep.clone(),
        })
    }

    #[cfg(unix)]
    pub(super) fn cache(&self) -> &Arc<ObjectCache> {
        &self.cache
    }
}

impl CacheStore for InProcessCacheStore {
    fn try_read_resident_block(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        self.cache
            .try_read_resident_block(path, e_tag, size, range, intent)
    }

    fn start_read<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> BoxFuture<'s, Result<Option<Box<dyn ReadRound<'s> + 's>>>> {
        Box::pin(async move {
            let Ok((file, provisional)) = self.cache.resolve_provisional(path, Some(e_tag), size)
            else {
                return Ok(None);
            };
            let round = InProcessRound::start(
                &self.cache,
                self.sleep.as_ref(),
                reads,
                file,
                provisional,
                range,
                intent,
            );
            let round: Box<dyn ReadRound<'s> + 's> = Box::new(round);
            Ok(Some(round))
        })
    }

    fn try_read_memory(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
    ) -> Option<Bytes> {
        self.cache.try_read_memory(path, e_tag, size, range)
    }

    fn admit_written<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        pieces: &'s [Bytes],
    ) -> BoxFuture<'s, ()> {
        Box::pin(self.cache.admit_written(path, e_tag, size, pieces))
    }

    #[cfg(feature = "object-store")]
    fn begin_admit_written(&self, path: &[u8], e_tag: &str, size: u64) -> Option<FileVersion> {
        self.cache.begin_admit_written(path, e_tag, size)
    }

    #[cfg(feature = "object-store")]
    fn admit_written_version<'s>(
        &'s self,
        path: &'s [u8],
        version: FileVersion,
        pieces: &'s [Bytes],
    ) -> BoxFuture<'s, ()> {
        Box::pin(self.cache.admit_written_version(path, version, pieces))
    }

    #[cfg(feature = "object-store")]
    fn known_size<'s>(&'s self, path: &'s [u8]) -> BoxFuture<'s, Option<u64>> {
        Box::pin(std::future::ready(self.cache.known_size(path)))
    }

    #[cfg(feature = "object-store")]
    fn next_version_id(&self) -> Option<u64> {
        Some(self.cache.next_version_id())
    }

    #[cfg(feature = "object-store")]
    fn forget_path(&self, path: &[u8], scope: crate::cache::storage::PathRetirement<'_>) {
        self.cache.forget_path(path, scope);
    }

    #[cfg(feature = "object-store")]
    fn forget_all_paths(&self) {
        self.cache.forget_all_paths();
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.cache.shutdown())
    }

    #[cfg(any(
        all(test, not(feature = "shuttle")),
        all(unix, test, feature = "object-store"),
        all(feature = "__fuzz", feature = "object-store")
    ))]
    fn owned(&self) -> Option<&ObjectCache> {
        Some(&self.cache)
    }
}

/// The owner serves a client's read through it as well, with the client's plan.
pub(in crate::cache::cache_stores) struct InProcessRound<'s> {
    cache: &'s ObjectCache,
    sleep: Option<&'s Sleep>,
    reads: &'s dyn ReadPolicy,
    file: CacheableFile<'s>,
    range: Range<u64>,
    intent: Option<ReadIntent>,
    read: PartialRead,
    work: TierWork<'s>,
}

impl<'s> InProcessRound<'s> {
    pub(in crate::cache::cache_stores) fn start(
        cache: &'s ObjectCache,
        sleep: Option<&'s Sleep>,
        reads: &'s dyn ReadPolicy,
        file: CacheableFile<'s>,
        provisional: Option<Arc<ProvisionalRead>>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Self {
        let (read, work) = cache.start_read(&file, range.clone(), intent, reads);
        Self {
            cache,
            sleep,
            reads,
            file,
            range,
            intent,
            read: read.with_provisional(provisional),
            work,
        }
    }

    #[cfg(unix)]
    pub(in crate::cache::cache_stores) fn start_into(
        cache: &'s ObjectCache,
        reads: &'s dyn ReadPolicy,
        file: CacheableFile<'s>,
        provisional: Option<Arc<ProvisionalRead>>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        output: impl FnOnce(Range<u64>) -> Result<ReadOutput>,
    ) -> Result<Self> {
        let (read, work) = cache.start_read_into(&file, range.clone(), intent, reads, output)?;
        Ok(Self {
            cache,
            sleep: None,
            reads,
            file,
            range,
            intent,
            read: read.with_provisional(provisional),
            work,
        })
    }

    /// Takes the round's hits; the run is `None` if it leaves nothing to fetch.
    pub(in crate::cache::cache_stores) fn locate(&mut self) -> Result<Option<HeldRun>> {
        self.work.locate(&mut self.read)
    }

    pub(in crate::cache::cache_stores) fn take_gets(&mut self, held: HeldRun, gets: &ReadPlan) {
        self.work.take_gets(&mut self.read, held, gets);
    }

    pub(in crate::cache::cache_stores) fn into_fetches(
        mut self,
    ) -> Result<(Vec<FetchedBlocks<'s>>, FetchingRound<'s>)> {
        let fetches = (self.read.fetches().into_iter())
            .map(|fetch| self.cache.receive(&mut self.read, fetch))
            .collect::<Result<_>>()?;
        Ok((fetches, FetchingRound(self)))
    }

    fn plan_gets_by_policy(mut self) -> Result<RoundFetches<'s>> {
        if let Some(held) = self.locate()? {
            let gets = held.run().planned_by(self.reads, &self.file, self.intent);
            self.take_gets(held, &gets);
        }
        let (fetches, fetching) = self.into_fetches()?;
        let fetches = (fetches.into_iter())
            .map(|blocks| Box::new(blocks) as Box<dyn CacheStoreFetch<'s> + 's>)
            .collect();
        let ended = Box::pin(async move {
            let ended: BoxedRoundEnd<'s> = match fetching.ended().await? {
                RoundEnd::Retry(next) => RoundEnd::Retry(Box::new(next)),
                RoundEnd::Served(read) => RoundEnd::Served(Box::new(read)),
            };
            Ok(ended)
        });
        Ok(RoundFetches { fetches, ended })
    }
}

/// A round whose fetches are out.
pub(in crate::cache::cache_stores) struct FetchingRound<'s>(InProcessRound<'s>);

impl<'s> FetchingRound<'s> {
    /// Done once the round's fetches and its reads from the tiers are.
    async fn ended(self) -> Result<RoundEnd<InProcessRound<'s>, PartialRead>> {
        let timer = self.0.sleep.map(WaitTimer::sleep);
        self.ended_with(timer).await
    }

    /// Done once the round's fetches and its reads from the tiers are, sharing the wait batch's
    /// deadline with the calling session poll loop when configured.
    #[cfg(unix)]
    pub(in crate::cache::cache_stores) async fn ended_for_session(
        self,
        deadline: Option<&WaitDeadline>,
    ) -> Result<RoundEnd<InProcessRound<'s>, PartialRead>> {
        self.ended_with(deadline.map(WaitTimer::session)).await
    }

    async fn ended_with(
        self,
        wait_timer: Option<WaitTimer<'_>>,
    ) -> Result<RoundEnd<InProcessRound<'s>, PartialRead>> {
        let InProcessRound {
            cache,
            sleep,
            reads,
            file,
            range,
            intent,
            mut read,
            work,
        } = self.0;
        let left = work.finish(&mut read, wait_timer).await?;
        if left.is_empty() {
            return Ok(RoundEnd::Served(read));
        }
        let work = cache.retry(&file, range.clone(), intent, left, reads);
        Ok(RoundEnd::Retry(InProcessRound {
            cache,
            sleep,
            reads,
            file,
            range,
            intent,
            read,
            work,
        }))
    }
}

impl<'s> ReadRound<'s> for InProcessRound<'s> {
    fn plan_gets(self: Box<Self>) -> BoxFuture<'s, Result<RoundFetches<'s>>> {
        Box::pin(std::future::ready(self.plan_gets_by_policy()))
    }
}

impl ServedOutput for PartialRead {
    fn into_bytes(self: Box<Self>) -> Option<Bytes> {
        PartialRead::into_bytes(*self)
    }
}

impl<'s> CacheStoreFetch<'s> for FetchedBlocks<'s> {
    fn range(&self) -> Range<u64> {
        FetchedBlocks::range(self)
    }

    fn file(&self) -> FileVersionKey {
        FileVersionKey::new(VersionIdSource::OwnCache, FetchedBlocks::file(self))
    }

    fn race(&self) -> NonZeroU8 {
        FetchedBlocks::race(self)
    }

    fn late_race(&self) -> Option<Duration> {
        FetchedBlocks::late_race(self)
    }

    fn land(&mut self, piece: Bytes) -> BoxFuture<'_, Result<()>> {
        Box::pin(FetchedBlocks::land(self, piece))
    }

    fn finish(self: Box<Self>) -> BoxFuture<'s, Result<()>> {
        Box::pin(FetchedBlocks::finish(*self))
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::{InProcessCacheStore, TierSettings};
    use crate::cache::policy::ClockPolicy;
    use crate::io::file_system::FileSystem;
    use crate::io::sync::Arc;
    use crate::io::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn placement_maker_survives_failed_open_and_is_reused_on_retry() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let calls = Arc::new(AtomicUsize::new(0));
            let made = Arc::clone(&calls);
            let mut tiers = TierSettings::new(
                FileSystem::default(),
                NonZeroU32::MAX,
                Vec::new(),
                None,
                NonZeroU32::MIN,
                false,
                Some(Box::new(move |sizes| {
                    made.fetch_add(1, Ordering::Relaxed);
                    Arc::new(ClockPolicy::new(NonZeroU32::MIN, sizes.disk_chunks()))
                })),
            );

            assert!(
                InProcessCacheStore::open(&mut tiers).is_err(),
                "unmappable memory pool fails ObjectCache::open"
            );
            assert_eq!(calls.load(Ordering::Relaxed), 1);

            tiers.memory_chunks = NonZeroU32::MIN;
            let opened = InProcessCacheStore::open(&mut tiers);
            assert!(
                opened.is_ok(),
                "retry after failed open must reuse placement instead of bricking with Spent"
            );
            assert_eq!(
                calls.load(Ordering::Relaxed),
                1,
                "FnOnce placement maker runs at most once"
            );
        });
    }
}
