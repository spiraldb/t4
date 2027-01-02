use std::num::NonZeroU32;
use std::num::NonZeroU64;
use std::num::NonZeroUsize;
use std::ops::Range;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use super::ReadFallback;
use super::ReadStart;
use super::RoundEnd;
use super::StoreRound;
use crate::cache::Sleep;
use crate::cache::policy::ClockPolicy;
use crate::cache::policy::PlacementPolicy;
use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::ReadPolicy;
use crate::cache::policy::TierSizes;
#[cfg(unix)]
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::CacheFiles;
use crate::cache::storage::CacheableFile;
use crate::cache::storage::DiskFile;
use crate::cache::storage::FetchedBlocks;
use crate::cache::storage::HeldRun;
use crate::cache::storage::ObjectCache;
use crate::cache::storage::PartialRead;
use crate::cache::storage::ProvisionalRead;
use crate::cache::storage::ReadSpans;
use crate::cache::storage::TierWork;
#[cfg(unix)]
use crate::cache::storage::WaitDeadline;
use crate::cache::storage::WaitTimer;
use crate::io::error::Error;
use crate::io::error::Result;
#[cfg(unix)]
use crate::io::file_system::FileIdentity;
use crate::io::file_system::FileSystem;
use crate::io::sync::Arc;
use crate::io::time::Clock;

pub(in crate::cache) type PlacementMaker =
    Box<dyn FnOnce(TierSizes) -> Arc<dyn PlacementPolicy> + Send>;

enum PlacementSource {
    Clock {
        bypass_below: u64,
    },
    Given(PlacementMaker),
    /// Built for a failed open or listener attempt; reused if a later takeover retry succeeds
    /// (`PlacementPolicy` tolerates stale `on_admit` notifications from the discarded cache).
    Ready(Arc<dyn PlacementPolicy>),
    /// Handed to an opened cache.
    Spent,
}

pub(in crate::cache) struct TierSettings {
    clock: Clock,
    in_flight_wait_timeout: Option<Duration>,
    sleep: Option<Sleep>,
    #[cfg(feature = "simulation")]
    simulation: Option<crate::sim::Simulation>,
    max_log_bytes: NonZeroU64,
    tracked_paths_capacity: NonZeroUsize,
    file_system: FileSystem,
    memory_chunks: u32,
    zero_copy_min_bytes: usize,
    disk_files: Vec<DiskFile>,
    log_file: Option<PathBuf>,
    queue_depth: Option<NonZeroU32>,
    direct_io: bool,
    placement: PlacementSource,
}

impl TierSettings {
    #[expect(
        clippy::too_many_arguments,
        reason = "aggregates validated builder settings once so TierSettings needs no cross-module setters"
    )]
    pub(in crate::cache) fn new(
        file_system: FileSystem,
        memory_chunks: u32,
        zero_copy_min_bytes: usize,
        disk_files: Vec<DiskFile>,
        log_file: Option<PathBuf>,
        max_log_bytes: NonZeroU64,
        tracked_paths_capacity: NonZeroUsize,
        queue_depth: Option<NonZeroU32>,
        direct_io: bool,
        placement: Option<PlacementMaker>,
        bypass_below: u64,
        clock: Clock,
        in_flight_wait_timeout: Option<Duration>,
        sleep: Option<Sleep>,
        #[cfg(feature = "simulation")] simulation: Option<crate::sim::Simulation>,
    ) -> Self {
        Self {
            clock,
            in_flight_wait_timeout,
            sleep,
            #[cfg(feature = "simulation")]
            simulation,
            max_log_bytes,
            tracked_paths_capacity,
            file_system,
            memory_chunks,
            zero_copy_min_bytes,
            disk_files,
            log_file,
            queue_depth,
            direct_io,
            placement: placement.map_or(
                PlacementSource::Clock { bypass_below },
                PlacementSource::Given,
            ),
        }
    }

    #[cfg(test)]
    pub(in crate::cache) fn for_test(
        file_system: FileSystem,
        memory_chunks: NonZeroU32,
        disk_files: Vec<DiskFile>,
        log_file: Option<PathBuf>,
        queue_depth: NonZeroU32,
        direct_io: bool,
        placement: Option<PlacementMaker>,
    ) -> Self {
        let disk_chunks = CacheFiles::disk_chunks(&disk_files).expect("valid test disk files");
        Self::new(
            file_system,
            memory_chunks.get(),
            0,
            disk_files,
            log_file,
            NonZeroU64::new(CacheFiles::DEFAULT_MAX_LOG_BYTES).expect("nonzero log limit"),
            ObjectCache::default_tracked_paths(memory_chunks.get(), disk_chunks),
            Some(queue_depth),
            direct_io,
            placement,
            0,
            Clock::default(),
            None,
            None,
            #[cfg(feature = "simulation")]
            None,
        )
    }

    #[cfg(unix)]
    pub(super) fn zero_copy_min_bytes(&self) -> usize {
        self.zero_copy_min_bytes
    }

    #[cfg(unix)]
    pub(super) fn owner_socket_target(&self) -> (&FileSystem, &Path) {
        (&self.file_system, self.disk_files[0].path())
    }

    #[cfg(unix)]
    pub(super) fn client_retirement_capacity(&self) -> usize {
        self.tracked_paths_capacity.get()
    }

    fn take_placement(
        &mut self,
        disk_chunks: Option<NonZeroU32>,
    ) -> Result<Arc<dyn PlacementPolicy>> {
        let sizes = TierSizes::new(self.memory_chunks, disk_chunks);
        match std::mem::replace(&mut self.placement, PlacementSource::Spent) {
            PlacementSource::Clock { bypass_below } => {
                self.placement = PlacementSource::Clock { bypass_below };
                Ok(Arc::new(
                    ClockPolicy::new(self.memory_chunks, disk_chunks)
                        .with_bypass_below(bypass_below),
                ))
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

    fn open_cache(&mut self) -> Result<InProcessCacheStore> {
        #[cfg(unix)]
        {
            self.open_cache_with(|_, _| Ok(())).map(|(store, ())| store)
        }
        #[cfg(not(unix))]
        {
            let disk = self.open_disk_files()?;
            let (placement, store) = self.build_store(disk)?;
            drop(placement);
            Ok(store)
        }
    }

    fn open_disk_files(&self) -> Result<Option<CacheFiles>> {
        if self.disk_files.is_empty() {
            return Ok(None);
        }
        Ok(Some(
            CacheFiles::open(
                &self.file_system,
                &self.disk_files,
                self.log_file.as_deref(),
                self.queue_depth,
                self.direct_io,
            )?
            .with_max_log_bytes(self.max_log_bytes),
        ))
    }

    #[cfg(unix)]
    fn open_cache_with<L>(
        &mut self,
        prepare: impl FnOnce(&InProcessCacheStore, Option<FileIdentity>) -> Result<L>,
    ) -> Result<(InProcessCacheStore, L)> {
        let disk = self.open_disk_files()?;
        let first_file = disk.as_ref().and_then(CacheFiles::first_file);
        let (placement, store) = self.build_store(disk)?;
        // Run `prepare` while `store` still holds the disk file lock so any listener cleanup
        // unlinks under the lock and restores the user's placement policy before `store` drops.
        let prepared = match prepare(&store, first_file) {
            Ok(prepared) => prepared,
            Err(error) => {
                self.restore_placement(placement);
                return Err(error);
            }
        };
        Ok((store, prepared))
    }

    #[expect(
        clippy::expect_used,
        reason = "Each disk file holds at least one chunk."
    )]
    fn build_store(
        &mut self,
        disk: Option<CacheFiles>,
    ) -> Result<(Arc<dyn PlacementPolicy>, InProcessCacheStore)> {
        #[cfg(feature = "simulation")]
        let open_epoch = self
            .simulation
            .as_ref()
            .map(|sim| (sim.clone(), sim.core().process_epoch()));
        let disk_chunks = disk.as_ref().map(|files| {
            NonZeroU32::new(files.chunk_count()).expect("a disk file holds at least one chunk")
        });
        let placement = self.take_placement(disk_chunks)?;
        let cache = match ObjectCache::open_with_path_capacity(
            self.memory_chunks,
            disk,
            Arc::clone(&placement),
            self.tracked_paths_capacity,
            self.clock.clone(),
            #[cfg(feature = "simulation")]
            open_epoch,
        ) {
            Ok(cache) => cache
                .with_in_flight_wait_timeout(self.in_flight_wait_timeout)
                .with_zero_copy_min_bytes(self.zero_copy_min_bytes),
            Err(error) => {
                self.restore_placement(placement);
                return Err(error);
            }
        };
        let store = InProcessCacheStore {
            cache: Arc::new(cache),
            sleep: self.sleep.clone(),
        };
        Ok((placement, store))
    }
}

pub(in crate::cache) struct InProcessCacheStore {
    cache: Arc<ObjectCache>,
    sleep: Option<Sleep>,
}

impl InProcessCacheStore {
    pub(in crate::cache) fn open(tiers: &mut TierSettings) -> Result<Self> {
        tiers.open_cache()
    }

    #[cfg(unix)]
    pub(super) fn open_with<L>(
        tiers: &mut TierSettings,
        prepare: impl FnOnce(&Self, Option<FileIdentity>) -> Result<L>,
    ) -> Result<(Self, L)> {
        tiers.open_cache_with(prepare)
    }

    pub(super) fn cache_arc(&self) -> Arc<ObjectCache> {
        Arc::clone(&self.cache)
    }

    #[inline]
    pub(super) fn local_cache(&self) -> &ObjectCache {
        &self.cache
    }

    /// A cold bypass returns the canonical spans for direct GETs.
    pub(in crate::cache) fn start_read_ranges<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &str,
        size: u64,
        ranges: &[Range<u64>],
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> ReadStart<InProcessRound<'s>, ReadSpans> {
        let ranges = ReadSpans::new(size, ranges);
        let Some((file, provisional)) = self
            .cache
            .resolve_for_ranges(path, Some(e_tag), size, &ranges, intent)
            .map_err(|_| ReadFallback::Uncacheable)?
        else {
            return Err(ReadFallback::Bypass(ranges));
        };
        Ok(InProcessRound::start(
            &self.cache,
            self.sleep.as_ref(),
            reads,
            file,
            provisional,
            ranges,
            intent,
        ))
    }

    pub(super) fn start_read<'s>(
        &'s self,
        path: &'s [u8],
        e_tag: &'s str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        reads: &'s dyn ReadPolicy,
    ) -> Result<ReadStart<StoreRound<'s>>> {
        Ok(
            match self.start_read_ranges(
                path,
                e_tag,
                size,
                std::slice::from_ref(&range),
                intent,
                reads,
            ) {
                Ok(round) => Ok(StoreRound::InProcess(round)),
                Err(ReadFallback::Bypass(_)) => Err(ReadFallback::Bypass(range)),
                Err(ReadFallback::Uncacheable) => Err(ReadFallback::Uncacheable),
            },
        )
    }
}

/// The owner serves a client's read through it as well, with the client's plan.
pub(in crate::cache) struct InProcessRound<'s> {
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
    fn start(
        cache: &'s ObjectCache,
        sleep: Option<&'s Sleep>,
        reads: &'s dyn ReadPolicy,
        file: CacheableFile<'s>,
        provisional: Option<Arc<ProvisionalRead>>,
        ranges: ReadSpans,
        intent: Option<ReadIntent>,
    ) -> Self {
        let range = ranges.summary();
        let (read, work) = cache.start_read_ranges(&file, ranges, intent, reads);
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

    /// Returns the next run that needs a plan.
    pub(in crate::cache::cache_stores) fn locate(&mut self) -> Result<Option<HeldRun>> {
        self.work.locate(&mut self.read)
    }

    pub(in crate::cache::cache_stores) fn take_gets(&mut self, held: HeldRun, gets: &ReadPlan) {
        self.work.take_gets(&mut self.read, held, gets);
    }

    pub(in crate::cache::cache_stores) fn into_fetches(
        mut self,
    ) -> Result<(Vec<FetchedBlocks<'s>>, FetchingRound<'s>)> {
        let fetches = self.cache.prepare_fetches(&mut self.read)?;
        Ok((fetches, FetchingRound(self)))
    }

    pub(in crate::cache) fn plan_gets_by_policy(
        mut self,
    ) -> Result<(Vec<FetchedBlocks<'s>>, FetchingRound<'s>)> {
        while let Some(held) = self.locate()? {
            let gets = held.run().planned_by(self.reads, &self.file, self.intent);
            self.take_gets(held, &gets);
        }
        self.into_fetches()
    }
}

/// A round whose fetches are out.
pub(in crate::cache) struct FetchingRound<'s>(InProcessRound<'s>);

impl<'s> FetchingRound<'s> {
    /// Done once the round's fetches and its reads from the tiers are.
    pub(in crate::cache) async fn ended(self) -> Result<RoundEnd<InProcessRound<'s>, PartialRead>> {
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
        let mut round = self.0;
        let left = round.work.finish(&mut round.read, wait_timer).await?;
        if left.is_empty() {
            return Ok(RoundEnd::Served(round.read));
        }
        round.work = round.cache.retry(
            &round.file,
            round.range.clone(),
            round.intent,
            left,
            round.reads,
        );
        Ok(RoundEnd::Retry(round))
    }
}

#[cfg(test)]
#[cfg_attr(
    feature = "shuttle",
    expect(
        clippy::cast_possible_truncation,
        reason = "The test fixtures use bounded ranges and low bytes for data patterns."
    )
)]
mod tests {
    use std::num::NonZeroU32;

    use super::InProcessCacheStore;
    use super::TierSettings;
    use crate::cache::policy::ClockPolicy;
    use crate::io::file_system::FileSystem;
    use crate::io::sync::Arc;
    use crate::io::sync::atomic::AtomicUsize;
    use crate::io::sync::atomic::Ordering;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn placement_maker_survives_failed_open_and_is_reused_on_retry() {
        TestSchedule::once(|| {
            let calls = Arc::new(AtomicUsize::new(0));
            let made = Arc::clone(&calls);
            let mut tiers = TierSettings::for_test(
                FileSystem::default(),
                NonZeroU32::MAX,
                Vec::new(),
                None,
                NonZeroU32::MIN,
                false,
                Some(Box::new(move |sizes| {
                    made.fetch_add(1, Ordering::Relaxed);
                    Arc::new(ClockPolicy::new(1, sizes.disk_chunks()))
                })),
            );

            assert!(
                InProcessCacheStore::open(&mut tiers).is_err(),
                "unmappable memory pool fails ObjectCache::open"
            );
            assert_eq!(calls.load(Ordering::Relaxed), 1);

            tiers.memory_chunks = 1;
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

    #[cfg(feature = "shuttle")]
    #[test]
    fn fragmented_fetch_transfer_releases_every_claim_on_output_error() {
        use super::InProcessRound;
        use crate::cache::BLOCK_SIZE_U64 as MIB;
        use crate::cache::policy::FetchRuns;
        use crate::cache::policy::PlannedGet;
        use crate::cache::policy::ReadPlan;
        use crate::cache::storage::ObjectCache;

        TestSchedule::once(|| {
            let policy = Arc::new(ClockPolicy::new(1, None));
            let cache = ObjectCache::new(NonZeroU32::MIN, None, policy).unwrap();
            let file = cache.resolve(b"fragmented", Some("v1"), 64 * MIB).unwrap();
            let reads = FetchRuns::default();
            let plan = ReadPlan::new((0..64).map(|i| PlannedGet::once(i..i + 1)).collect());
            for fail in [false, true] {
                let mut round = InProcessRound::start(
                    &cache,
                    None,
                    &reads,
                    file,
                    None,
                    super::ReadSpans::Single(MIB..2 * MIB),
                    None,
                );
                let held = round.locate().unwrap().unwrap();
                round.take_gets(held, &plan);
                if fail {
                    // The first widened GET needs no output. The second GET must borrow pages.
                    round.read.fail_output_allocation();
                    assert!(matches!(
                        round.into_fetches(),
                        Err(crate::Error::InvalidArgument("read range overflows u64"))
                    ));
                } else {
                    let (fetches, mut round) = round.into_fetches().unwrap();
                    assert!(
                        round
                            .0
                            .cache
                            .prepare_fetches(&mut round.0.read)
                            .unwrap()
                            .is_empty()
                    );
                    assert_eq!(fetches.len(), 64);
                    for (i, fetch) in (0u64..).zip(fetches) {
                        assert_eq!(fetch.range(), i * MIB..(i + 1) * MIB);
                    }
                }
                cache.check_at_rest().unwrap();
            }
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn in_process_plans_both_sparse_runs_without_cross_run_widening() {
        use shuttle::future::block_on;

        use super::FetchingRound;
        use super::InProcessRound;
        use super::RoundEnd;
        use crate::cache::BLOCK_SIZE_U64 as MIB;
        use crate::cache::cache_stores::CacheStoreFetch;
        use crate::cache::policy::FetchRuns;
        use crate::cache::policy::IoEvent;
        use crate::cache::policy::LocatedRead;
        use crate::cache::policy::PlannedGet;
        use crate::cache::policy::ReadPlan;
        use crate::cache::policy::ReadPolicy;
        use crate::cache::storage::ObjectCache;

        struct Widen;
        impl ReadPolicy for Widen {
            fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
                assert_eq!(read.blocks().len(), 1);
                ReadPlan::new(vec![PlannedGet::once(0..read.file_blocks())])
            }

            fn on_io(&self, _: &IoEvent<'_>) {}
        }

        TestSchedule::once(|| {
            let policy = Arc::new(ClockPolicy::new(1, None));
            let cache = ObjectCache::new(NonZeroU32::MIN, None, policy).unwrap();
            let size = 258 * MIB;
            let file = cache.resolve(b"sparse", Some("v1"), size).unwrap();
            let reads = FetchRuns::default();
            let leaders = [0..MIB, size - MIB..size].map(|range| {
                cache
                    .start_planned_read(&file, range, None, &reads)
                    .unwrap()
            });
            let mut round = InProcessRound::start(
                &cache,
                None,
                &Widen,
                file,
                None,
                super::ReadSpans::Single(0..size),
                None,
            );
            let held = round.locate().unwrap().unwrap();
            let plan = held.run().planned_by(&reads, &file, None);
            round.take_gets(held, &plan);
            // Only the two waits affect retry selection. Skip the interior payload.
            round.read.clear_fetches();
            drop(leaders);
            let RoundEnd::Retry(next) = block_on(FetchingRound(round).ended()).unwrap() else {
                panic!("both abandoned blocks need a retry");
            };
            let planned = block_on(super::StoreRound::InProcess(next).plan_gets()).unwrap();
            let ranges: Vec<_> = planned.fetches.iter().map(|fetch| fetch.range()).collect();
            assert_eq!(ranges, [0..MIB, size - MIB..size]);
            for mut fetch in planned.fetches {
                block_on(fetch.land(bytes::Bytes::from(vec![7; MIB as usize]))).unwrap();
                block_on(fetch.finish()).unwrap();
            }
            assert!(matches!(
                block_on(planned.ended).unwrap(),
                RoundEnd::Served(_)
            ));
            cache.check_at_rest().unwrap();
        });
    }

    #[test]
    fn sparse_round_serves_caller_order_and_shared_outputs() {
        #[cfg(not(feature = "shuttle"))]
        use pollster::block_on;
        #[cfg(feature = "shuttle")]
        use shuttle::future::block_on;

        #[cfg(unix)]
        use super::ReadSpans;
        use super::RoundEnd;
        use crate::cache::policy::FetchRuns;
        use crate::cache::policy::ReadIntent;
        #[cfg(unix)]
        use crate::cache::read_output::ReadOutput;

        TestSchedule::once(|| {
            let mut tiers = TierSettings::for_test(
                FileSystem::default(),
                NonZeroU32::new(3).unwrap(),
                Vec::new(),
                None,
                NonZeroU32::MIN,
                false,
                None,
            );
            tiers.placement = super::PlacementSource::Clock { bypass_below: 14 };
            let store = InProcessCacheStore::open(&mut tiers).unwrap();
            let reads = FetchRuns::default();
            let path = b"ranges";
            let size = 16389;
            let ranges = [16385..u64::MAX, 5..12, 7..13, 5..12, 9..9, size..size + 1];
            assert!(matches!(
                store.start_read_ranges(
                    path,
                    "v",
                    u64::MAX,
                    &[0..u64::MAX, 1..u64::MAX],
                    None,
                    &reads
                ),
                Err(super::ReadFallback::Uncacheable)
            ));
            let start = |intent| store.start_read_ranges(path, "v", size, &ranges, intent, &reads);
            let Err(super::ReadFallback::Bypass(bypass)) = start(None) else {
                panic!("12 canonical bytes bypass")
            };
            assert_eq!(bypass.spans(), [5..13, 16385..size]);
            assert!(
                store
                    .cache
                    .try_read_resident_ranges(path, "v", size, &ranges, None, None)
                    .is_none()
            );
            let round = start(Some(ReadIntent::Warm)).unwrap();
            let (mut fetches, pending) = round.plan_gets_by_policy().unwrap();
            assert_eq!(fetches.len(), 1);
            let mut fetch = fetches.pop().unwrap();
            assert_eq!(fetch.range(), 0..size);
            let data = (0..size)
                .map(|i| u8::try_from(i % 251).unwrap())
                .collect::<Vec<_>>();
            for piece in data.chunks(997) {
                block_on(fetch.land(piece)).unwrap();
            }
            block_on(fetch.finish()).unwrap();
            let RoundEnd::Served(read) = block_on(pending.ended()).unwrap() else {
                panic!("no waits")
            };
            let bytes = read.into_ranges().unwrap();
            assert_eq!(
                bytes,
                [
                    &data[16385..],
                    &data[5..12],
                    &data[7..13],
                    &data[5..12],
                    &[],
                    &[]
                ]
            );
            for (part, range) in bytes.iter().zip(&ranges) {
                if !part.is_empty() {
                    assert_eq!(part.as_ptr() as u64 % 4096, range.start % 4096);
                }
            }
            assert_eq!(
                store
                    .cache
                    .try_read_resident_ranges(path, "v", size, &ranges, None, None)
                    .unwrap(),
                bytes
            );
            assert_eq!(
                store
                    .cache
                    .try_read_resident_ranges(path, "v", size, &ranges, None, None)
                    .unwrap(),
                bytes
            );
            #[cfg(unix)]
            {
                let spans = ReadSpans::new(size, &ranges);
                let (file, _) = store
                    .cache
                    .resolve_for_ranges(path, Some("v"), size, &spans, None)
                    .unwrap()
                    .unwrap();
                let mut supplied = Vec::new();
                let (mut read, mut work) = store
                    .cache
                    .start_read_ranges_into(&file, spans, None, &reads, |span| {
                        supplied.push(span.clone());
                        ReadOutput::new(span)
                    })
                    .unwrap();
                assert_eq!(supplied, [5..13, 16385..size]);
                assert!(work.locate(&mut read).unwrap().is_none());
                assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
                assert!(read.filled_in_place());
            }
            drop(bytes);
            store.cache.check_at_rest().unwrap();
        });
    }
}
