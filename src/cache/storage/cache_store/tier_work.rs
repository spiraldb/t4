use std::future::Future;
use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::try_join;
use futures_util::stream::FuturesUnordered;

use super::BlocksToFetch;
use super::CacheableFile;
use super::ObjectCache;
use super::Tiers;
use super::eviction::Promotion;
use super::locate::HeldBlock;
use super::locate::Located;
use super::located_run::LocatedRun;
use super::partial_read::BlockFate;
use super::partial_read::FetchBlockPlan;
use super::partial_read::PartialRead;
use crate::cache::BlockKey;
use crate::cache::io_report::IoReport;
use crate::cache::policy::Admit;
use crate::cache::policy::BlockRead;
use crate::cache::policy::BlockSource;
use crate::cache::policy::DiskHit;
use crate::cache::policy::FetchRuns;
use crate::cache::policy::Io;
use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::ReadPolicy;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::disk::DiskChunkReader;
use crate::cache::storage::in_flight::BlockFetch;
use crate::cache::storage::in_flight::FetchClaim;
use crate::cache::storage::in_flight::FetchEnd;
use crate::cache::storage::in_flight::InFlight;
use crate::cache::storage::in_flight::WaitTimer;
use crate::cache::storage::index::PlannedBlock;
use crate::cache::storage::memory::MemoryChunkReader;
use crate::io::error::Result;
use crate::io::sync::Arc;
use crate::io::time::Clock;

impl Tiers {
    /// Submitted now, so reads started together run at once.
    fn read_pages(
        &self,
        output: &mut ReadOutput,
        on_disk: &DiskChunkReader<'_>,
        block: &PlannedBlock,
    ) -> Result<impl Future<Output = Result<()>> + use<>> {
        let pages = block.window().pages();
        let start = block.object_range().start;
        let (into, fill) = output
            .lend_to_disk_read(start + u64::from(pages.start)..start + u64::from(pages.end))?;
        let reading = self.disk().files.read_into(on_disk, pages.start, into)?;
        Ok(async move {
            reading.await?;
            // SAFETY: `read_into` succeeded after verifying `read_len == buf.len()` across all lent pages.
            unsafe { fill.assume_filled() };
            Ok(())
        })
    }
}

pub(in crate::cache) struct TierWork<'c> {
    tiers: &'c Tiers,
    in_flight: &'c Arc<InFlight>,
    clock: &'c Clock,
    in_flight_wait_timeout: Option<Duration>,
    reads: &'c dyn ReadPolicy,
    file: CacheableFile<'c>,
    range: Range<u64>,
    intent: Option<ReadIntent>,
    /// A cursor keeps sparse runs in order without repeated copies of the tail.
    blocks: Vec<PlannedBlock>,
    next: usize,
    locate_error: Option<crate::Error>,
    page_reads: Vec<(DiskChunkReader<'c>, BoxFuture<'c, Result<()>>)>,
    promotions: Vec<(DiskChunkReader<'c>, PlannedBlock)>,
    waits: Vec<(PlannedBlock, Arc<BlockFetch>)>,
}

impl ObjectCache {
    pub(super) fn tier_work<'c>(
        &'c self,
        reads: &'c dyn ReadPolicy,
        file: CacheableFile<'c>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        unlocated: Vec<PlannedBlock>,
    ) -> TierWork<'c> {
        TierWork {
            tiers: &self.tiers,
            in_flight: &self.in_flight,
            clock: &self.clock,
            in_flight_wait_timeout: self.in_flight_wait_timeout,
            reads,
            file,
            range,
            intent,
            blocks: unlocated,
            next: 0,
            locate_error: None,
            page_reads: Vec::new(),
            promotions: Vec::new(),
            waits: Vec::new(),
        }
    }
}

impl<'c> TierWork<'c> {
    // A source takes at most five bytes on the wire. Limit both dense runs and sparse retries.
    const MAX_LOCATED_SPAN: u32 = 65_536;
    const MAX_LOCATED_GAP: u32 = 256;

    fn next_run(&mut self) -> Option<Range<usize>> {
        let start = self.next;
        let first = self.blocks.get(start)?.key().index();
        let mut last = first;
        for block in &self.blocks[start..] {
            let index = block.key().index();
            if index - first >= Self::MAX_LOCATED_SPAN || index - last > Self::MAX_LOCATED_GAP {
                break;
            }
            last = index;
            self.next += 1;
        }
        Some(start..self.next)
    }

    /// Skip runs that need no policy decision. A bypass-only read needs no plan exchange.
    pub(in crate::cache) fn locate(&mut self, read: &mut PartialRead) -> Result<Option<HeldRun>> {
        while let Some(blocks) = self.next_run() {
            match self.locate_run(read, blocks) {
                Ok(None) => continue,
                Err(error) if !self.page_reads.is_empty() => {
                    // A synchronous error skips finish. Stop the plan and drain submitted reads there.
                    read.clear_fetches();
                    self.next = self.blocks.len();
                    self.locate_error = Some(error);
                    return Ok(None);
                }
                result => return result,
            }
        }
        Ok(None)
    }

    fn locate_run(
        &mut self,
        read: &mut PartialRead,
        blocks: Range<usize>,
    ) -> Result<Option<HeldRun>> {
        let first = self.blocks[blocks.start].key().index();
        let last = self.blocks[blocks.end - 1].key().index();
        let span = (last - first + 1) as usize;
        // A gap is a memory hit to the policy: the read holds its bytes already.
        let mut sources = vec![BlockSource::Memory; span];
        let mut remote: Vec<_> = std::iter::repeat_with(|| None).take(span).collect();
        for i in blocks.clone() {
            let block = self.blocks[i];
            let context = self.context(block.key(), true);
            let at = (block.key().index() - first) as usize;
            let located = self.tiers.locate(self.in_flight, &block, &context);
            (sources[at], remote[at]) = match located {
                Located::Memory(reader) => {
                    self.take_memory_hit(read, &block, reader)?;
                    (BlockSource::Memory, None)
                }
                Located::Disk(reader) => {
                    self.take_disk_hit(read, &block, reader)?;
                    (BlockSource::Disk, None)
                }
                Located::Landed(bytes) => {
                    read.place_landed(&block, bytes)?;
                    (BlockSource::Memory, None)
                }
                Located::InFlight(fetch) => (
                    BlockSource::InFlight {
                        requests: fetch.requests(),
                    },
                    Some(RemoteBlock::InFlight(fetch)),
                ),
                Located::Remote { admit, claim } => (
                    BlockSource::Remote,
                    Some(RemoteBlock::Fetched { admit, claim }),
                ),
                Located::Bypass => {
                    read.plan_bypass(&block);
                    continue;
                }
            };
        }
        if remote.iter().all(Option::is_none) {
            return Ok(None);
        }
        let located = LocatedRun {
            first,
            asked: Self::asked_within(read.bytes(), &self.blocks[blocks.clone()]),
            sources,
        };
        Ok(Some(HeldRun {
            located,
            blocks,
            remote,
        }))
    }

    /// Falls back to the default's GETs: a policy's mistake, wherever it ran, costs a read nothing.
    #[expect(
        clippy::expect_used,
        reason = "The plan assigns each block to at most one GET."
    )]
    pub(in crate::cache) fn take_gets(
        &mut self,
        read: &mut PartialRead,
        held: HeldRun,
        gets: &ReadPlan,
    ) {
        let HeldRun {
            located: run,
            blocks,
            mut remote,
        } = held;
        let first = run.first;
        let located = run.located(&self.file, self.intent);
        let default;
        let gets = if located.accepts(gets) {
            gets
        } else {
            default = FetchRuns::default().plan(&located);
            &default
        };
        // Only the outer runs can widen past the read. A GET must not claim another run's blocks.
        let left = if blocks.start == 0 { 0 } else { first };
        let right = if blocks.end == self.blocks.len() {
            located.file_blocks()
        } else {
            located.blocks().end
        };
        read.plan_gets(gets, left..right, &run, |index, race| {
            match located.source(index) {
                Some(BlockSource::Memory | BlockSource::Disk) => FetchBlockPlan::dropped(),
                Some(BlockSource::Remote | BlockSource::InFlight { .. }) => {
                    let slot = &mut remote[(index - first) as usize];
                    // A failed join leaves the fetch here for the wait batch below.
                    let Some(plan) = slot
                        .as_mut()
                        .expect("a plan fetches a block in one GET at most")
                        .fetched_by(self.in_flight, race)
                    else {
                        return FetchBlockPlan::dropped();
                    };
                    *slot = None;
                    plan
                }
                None => {
                    let key = BlockKey::new(self.file.version.id(), index);
                    self.tiers
                        .widened_block(self.in_flight, &self.context(key, false), race)
                }
            }
        });
        for block in &self.blocks[blocks] {
            let at = (block.key().index() - first) as usize;
            if let Some(RemoteBlock::InFlight(fetch)) = remote[at].take() {
                self.waits.push((*block, fetch));
            }
        }
    }

    fn take_memory_hit(
        &self,
        read: &mut PartialRead,
        block: &PlannedBlock,
        reader: MemoryChunkReader<'_>,
    ) -> Result<()> {
        let context = self.context(block.key(), true);
        self.tiers.placement.on_memory_hit(reader.chunk(), &context);
        read.place_memory_hit(block, reader)
    }

    fn take_disk_hit(
        &mut self,
        read: &mut PartialRead,
        block: &PlannedBlock,
        reader: DiskChunkReader<'c>,
    ) -> Result<()> {
        let context = self.context(block.key(), true);
        match self.tiers.placement.on_disk_hit(reader.chunk(), &context) {
            DiskHit::Stay => self.queue_page_read(read, block, reader)?,
            DiskHit::Promote => self.promotions.push((reader, *block)),
        }
        Ok(())
    }

    fn queue_page_read(
        &mut self,
        read: &mut PartialRead,
        block: &PlannedBlock,
        reader: DiskChunkReader<'c>,
    ) -> Result<()> {
        let output = read.output_mut()?;
        let pages = block.window().pages();
        let report = IoReport::start(
            self.reads,
            Io::DiskRead {
                drive: reader.position().file(),
                bytes: pages.end - pages.start,
            },
            self.clock,
        );
        let pages = match self.tiers.read_pages(output, &reader, block) {
            Ok(pages) => pages,
            Err(err) => {
                report.failed();
                return Err(err);
            }
        };
        self.page_reads
            .push((reader, report.awaiting(pages).boxed()));
        Ok(())
    }

    fn context(&self, key: BlockKey, asked: bool) -> BlockRead<'c> {
        BlockRead::new(
            key,
            self.file.version.size(),
            self.range.clone(),
            self.file.path,
            self.intent,
            asked,
        )
    }

    fn asked_within(bytes: Range<u64>, blocks: &[PlannedBlock]) -> Range<u64> {
        let start = blocks[0].object_range().start;
        let end = blocks[blocks.len() - 1].object_range().end;
        bytes.start.max(start)..bytes.end.min(end)
    }

    #[expect(clippy::expect_used, reason = "A waiter requested this block.")]
    pub(in crate::cache) async fn finish(
        mut self,
        read: &mut PartialRead,
        wait_timer: Option<WaitTimer<'_>>,
    ) -> Result<BlocksToFetch> {
        if let Some(error) = self.locate_error {
            Self::page_reads_done(self.tiers, self.page_reads).await?;
            return Err(error);
        }
        if self.waits.is_empty() && self.page_reads.is_empty() && self.promotions.is_empty() {
            return Ok(BlocksToFetch(self.blocks[self.next..].to_vec()));
        }
        let waits = std::mem::take(&mut self.waits);
        let ended =
            self.in_flight
                .wait_batch(waits, self.in_flight_wait_timeout, wait_timer, self.clock);
        // A disk error cancels the remote wait only after all local reads finish.
        let ((), waited) = try_join(self.finish_local(read, Ok(())), ended.map(Ok)).await?;
        let mut retry = Vec::new();
        let waited_placement = waited.into_iter().try_for_each(|(block, end)| {
            let held = match end {
                FetchEnd::Cached(location) => self.tiers.hold(block.key(), Some(location)),
                FetchEnd::Passed(bytes) => {
                    return read.place_from_chunk(&block, &bytes);
                }
                FetchEnd::Pieces(pieces) => {
                    let range = block.object_range();
                    read.lend_for_block(range.clone())?
                        .expect("a waiter requested this block")
                        .fill_from(range, &pieces);
                    return Ok(());
                }
                FetchEnd::Abandoned => HeldBlock::Remote,
            };
            match held {
                HeldBlock::Memory(reader) => self.take_memory_hit(read, &block, reader),
                HeldBlock::Disk(reader) => self.take_disk_hit(read, &block, reader),
                HeldBlock::Remote => {
                    retry.push(block);
                    Ok(())
                }
            }
        });
        self.finish_local(read, waited_placement).await?;
        // WaitBatch preserves input order. Every unvisited block follows the waited prefix.
        retry.extend_from_slice(&self.blocks[self.next..]);
        Ok(BlocksToFetch(retry))
    }

    async fn finish_local(&mut self, read: &mut PartialRead, placement: Result<()>) -> Result<()> {
        let page_reads = Self::page_reads_done(self.tiers, std::mem::take(&mut self.page_reads));
        // Page reads already started. A placement error can still skip promotions.
        if placement.is_err() || self.promotions.is_empty() {
            page_reads.await?;
            return placement;
        }
        // Box the promotion future so other rounds do not reserve its full size.
        let (pages, promotions) = join(page_reads, self.finish_promotions(read).boxed()).await;
        pages?;
        promotions
    }

    async fn finish_promotions(&mut self, read: &mut PartialRead) -> Result<()> {
        const MAX_IN_FLIGHT_PROMOTIONS: usize = 16;
        let mut promotions = std::mem::take(&mut self.promotions).into_iter();
        let (tiers, reads, clock) = (self.tiers, self.reads, self.clock);
        let mut pending = FuturesUnordered::new();
        let mut placement = Ok(());
        loop {
            while placement.is_ok()
                && pending.len() < MAX_IN_FLIGHT_PROMOTIONS
                && let Some((on_disk, block)) = promotions.next()
            {
                pending.push(
                    async move { (tiers.promote(on_disk, &block, reads, clock).await, block) },
                );
            }
            let Some((promotion, block)) = pending.next().await else {
                break;
            };
            // Drain the window after an error so each failed read evicts its chunk.
            if placement.is_ok() {
                placement = match promotion {
                    Ok(Promotion::InMemory(reader)) => read.place_memory_hit(&block, reader),
                    Ok(Promotion::NoRoom(on_disk)) => self.queue_page_read(read, &block, on_disk),
                    Err(error) => Err(error),
                };
            }
        }
        // A later error must not cancel earlier reads or skip eviction of their failed chunks.
        Self::page_reads_done(self.tiers, std::mem::take(&mut self.page_reads)).await?;
        placement
    }

    /// Awaited together, so each reports its end as its bytes land, not after those before it.
    /// Evicts any disk chunk whose read fails so later reads refetch fresh bytes from remote.
    async fn page_reads_done(
        tiers: &Tiers,
        page_reads: Vec<(DiskChunkReader<'c>, BoxFuture<'c, Result<()>>)>,
    ) -> Result<()> {
        join_all(page_reads.into_iter().map(|(held, pages)| async move {
            pages.await.inspect_err(|_| {
                tiers.evict_disk_reader(held);
            })
        }))
        .await
        .into_iter()
        .collect()
    }
}

/// A located run and the claims on its remote blocks, held until its GETs are taken.
pub(in crate::cache) struct HeldRun {
    located: LocatedRun,
    blocks: Range<usize>,
    remote: Vec<Option<RemoteBlock>>,
}

impl HeldRun {
    pub(in crate::cache) fn run(&self) -> &LocatedRun {
        &self.located
    }
}

enum RemoteBlock {
    Fetched {
        admit: Admit,
        claim: Option<FetchClaim>,
    },
    InFlight(Arc<BlockFetch>),
}

impl RemoteBlock {
    fn fetched_by(&mut self, in_flight: &Arc<InFlight>, race: NonZeroU8) -> Option<FetchBlockPlan> {
        let (admit, claim) = match self {
            Self::Fetched { admit, claim } => {
                if let Some(claim) = claim {
                    claim.fetched_by(race);
                }
                (*admit, claim.take())
            }
            Self::InFlight(fetch) => (fetch.admit(), Some(fetch.try_join(in_flight, race)?)),
        };
        Some(FetchBlockPlan::new(BlockFate::Asked(admit), claim))
    }
}

#[cfg(test)]
#[cfg(feature = "shuttle")]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod tests {
    use std::num::NonZeroU32;
    use std::time::Duration;

    use shuttle::future::block_on;

    use super::super::test_policy::TestPolicy;
    use super::*;
    use crate::cache::BLOCK_SIZE_U64 as MIB;
    use crate::cache::policy::IoEvent;
    use crate::cache::policy::IoPhase;
    use crate::cache::policy::LocatedRead;
    use crate::cache::policy::PlannedGet;
    use crate::cache::storage::CacheFiles;
    use crate::cache::storage::index::ReadPlan as IndexReadPlan;
    use crate::io::file_system::FileSystem;
    use crate::io::sync::Mutex;
    use crate::io::test_schedule::TestSchedule;

    #[derive(Default)]
    struct DiskReads(Mutex<Vec<IoPhase>>);

    impl ReadPolicy for DiskReads {
        fn plan(&self, _: &LocatedRead<'_>) -> ReadPlan {
            panic!("all blocks must hit disk")
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            assert!(matches!(event.io(), Io::DiskRead { .. }));
            self.0.lock().unwrap().push(event.phase());
        }
    }

    #[test]
    fn standalone_policy_gets_on_either_side_of_the_run_survive_a_stale_join() {
        TestSchedule::once(|| {
            let cache = ObjectCache::new(
                NonZeroU32::new(3).unwrap(),
                None,
                Arc::new(TestPolicy::new()),
            )
            .unwrap();
            let file = cache.resolve(b"standalone", Some("v1"), 3 * MIB).unwrap();
            let key = BlockKey::new(file.version.id(), 1);
            let primary = cache.in_flight.claim(key, Admit::Memory).unwrap();
            let reads = FetchRuns::default();
            let (mut read, mut work) = cache.start_read(&file, MIB..2 * MIB, None, &reads);
            let held = work.locate(&mut read).unwrap().unwrap();
            let plan = ReadPlan::new(vec![
                PlannedGet::once(0..1),
                PlannedGet::new(1..2, NonZeroU8::new(2).unwrap()),
                PlannedGet::once(2..3),
            ]);
            drop(primary);
            work.take_gets(&mut read, held, &plan);
            assert_eq!(read.fetches(), [0..MIB, 2 * MIB..3 * MIB]);
            for get in read.fetches() {
                block_on(cache.take_fetched(&mut read, get, &vec![7; MIB as usize])).unwrap();
            }
            let retry = block_on(work.finish(&mut read, None)).unwrap();
            assert_eq!(retry.len(), 1);
            assert_eq!(retry.0[0].key(), key);
            cache.check_at_rest().unwrap();
        });
    }

    #[test]
    fn stale_hedges_skip_widened_blocks_before_placement() {
        TestSchedule::once(|| {
            for admit in [Admit::Memory, Admit::Discard] {
                check_widened_hedge(admit, 1, false);
            }
        });
    }

    #[test]
    fn stale_hedges_skip_only_the_targetless_bypass_fragment() {
        TestSchedule::once(|| check_widened_hedge(Admit::Memory, 3, true));
    }

    #[test]
    fn stale_hedges_keep_widened_blocks_around_a_live_target() {
        TestSchedule::once(|| check_widened_hedge(Admit::Memory, 2, false));
    }

    fn check_widened_hedge(admit: Admit, last: u32, bypass_middle: bool) {
        use super::super::test_policy::Heard;

        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(admit);
        let cache = ObjectCache::new(
            NonZeroU32::new(4).unwrap(),
            None,
            Arc::<TestPolicy>::clone(&policy),
        )
        .unwrap();
        let file = cache.resolve(b"wide", Some("v1"), 4 * MIB).unwrap();
        let key = |i| BlockKey::new(file.version.id(), i);
        let reads = FetchRuns::default();
        let range = MIB..u64::from(last + 1) * MIB;
        let data: Vec<_> = (0..4)
            .flat_map(|i| std::iter::repeat_n(i, MIB as usize))
            .collect();
        let primary = cache.in_flight.claim(key(1), admit).unwrap();
        let (mut read, mut work) = cache.start_read(&file, range.clone(), None, &reads);
        if bypass_middle {
            // A prior round reserved block two for an exact-range GET.
            read.plan_bypass(&work.blocks.remove(1));
        }
        let held = work.locate(&mut read).unwrap().unwrap();
        let race = NonZeroU8::new(2).unwrap();
        let plan = ReadPlan::new(vec![PlannedGet::new(0..4, race)]);
        let fetch = cache.in_flight.get(key(1)).unwrap();
        let competitor = fetch.try_join(&cache.in_flight, race).unwrap();
        let before = policy.heard().len();
        work.take_gets(&mut read, held, &plan);
        if last == 2 {
            assert_eq!(
                &policy.heard()[before..],
                &[Heard::Remote(key(0)), Heard::Remote(key(3))]
            );
            assert_eq!(read.planned_races(), [(0..4 * MIB, 2, None)]);
        } else {
            assert_eq!(policy.heard().len(), before);
            assert!(cache.in_flight.get(key(0)).is_none());
            if bypass_middle {
                assert_eq!(
                    read.planned_races(),
                    [(2 * MIB..3 * MIB, 1, None), (3 * MIB..4 * MIB, 2, None)]
                );
            } else {
                assert!(cache.in_flight.get(key(3)).is_none());
                assert!(read.fetches().is_empty());
            }
        }
        for get in read.fetches() {
            let bytes = &data[get.start as usize..get.end as usize];
            block_on(cache.take_fetched(&mut read, get, bytes)).unwrap();
        }
        let mut waited = Box::pin(work.finish(&mut read, None));
        assert!(waited.as_mut().now_or_never().is_none());
        competitor.pass_if_shared(&data[MIB as usize..2 * MIB as usize]);
        assert!(waited.now_or_never().unwrap().unwrap().is_empty());
        assert_eq!(
            read.into_bytes().unwrap(),
            data[range.start as usize..range.end as usize]
        );
        drop(primary);
        cache.check_at_rest().unwrap();
    }

    #[test]
    fn concurrent_hedges_share_one_race_and_retry_after_abandonment() {
        TestSchedule::check(|| {
            for abandon in [false, true] {
                check_hedges(&[0, 0, 0], abandon);
            }
        });
    }

    #[test]
    fn a_mixed_hedge_wakes_the_first_waiter_before_the_second_block_lands() {
        TestSchedule::check(|| check_hedges(&[1], false));
    }

    #[test]
    fn concurrent_mixed_hedges_keep_their_remote_blocks_and_share_the_first() {
        TestSchedule::check(|| {
            for abandon in [false, true] {
                check_hedges(&[1, 2], abandon);
            }
        });
    }

    /// Each reader asks for block zero and its own last block.
    fn check_hedges(last_blocks: &[u32], abandon: bool) {
        use crate::io::sync::Barrier;
        use crate::io::sync::thread;

        let cache = ObjectCache::new(
            NonZeroU32::new(3).unwrap(),
            None,
            Arc::new(TestPolicy::new()),
        )
        .unwrap();
        let file = cache.resolve(b"hedges", Some("v1"), 3 * MIB).unwrap();
        let reads = FetchRuns::default();
        let key = |i| BlockKey::new(file.version.id(), i);
        let data: Vec<_> = (1..=3)
            .flat_map(|i| std::iter::repeat_n(i, MIB as usize))
            .collect();
        let primary = cache.in_flight.claim(key(0), Admit::Memory).unwrap();
        let fetch = cache.in_flight.get(key(0)).unwrap();
        let located = Barrier::new(last_blocks.len());
        let plan_hedge = |last: u32| {
            let end = u64::from(last + 1) * MIB;
            let (mut read, mut work) = cache.start_read(&file, 0..end, None, &reads);
            if last == 2 {
                // A sparse retry already owns the middle block.
                let middle = work.blocks.remove(1);
                read.place_from_chunk(&middle, &data[MIB as usize..])
                    .unwrap();
            }
            let held = work.locate(&mut read).unwrap().unwrap();
            assert_eq!(held.run().sources[0], BlockSource::InFlight { requests: 1 });
            if last != 0 {
                assert_eq!(held.run().sources[last as usize], BlockSource::Remote);
            }
            let plan = ReadPlan::new(vec![PlannedGet::new(
                0..last + 1,
                NonZeroU8::new(2).unwrap(),
            )]);
            located.wait();
            work.take_gets(&mut read, held, &plan);
            assert_eq!(fetch.requests(), 3);
            if last != 0 {
                assert_eq!(cache.in_flight.get(key(last)).unwrap().requests(), 2);
            }
            if last == 0 && !work.waits.is_empty() {
                assert!(read.fetches().is_empty());
            } else {
                assert_eq!(read.planned_races(), [(0..end, 2, None)]);
            }
            (read, work)
        };
        let (mut readers, first_waiter) = thread::scope(|scope| {
            let threads: Vec<_> = last_blocks
                .iter()
                .map(|last| scope.spawn(|| plan_hedge(*last)))
                .collect();
            let first_waiter = cache
                .start_planned_read(&file, 0..MIB, None, &reads)
                .unwrap();
            let readers = threads
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .collect::<Vec<_>>();
            (readers, first_waiter)
        });

        let winner = readers
            .iter()
            .position(|(_, work)| work.waits.is_empty())
            .unwrap();
        let (mut winner_read, winner_work) = readers.swap_remove(winner);
        assert!(
            block_on(winner_work.finish(&mut winner_read, None))
                .unwrap()
                .is_empty()
        );
        let mut waiters = FuturesUnordered::new();
        readers.push(first_waiter);
        for (mut read, work) in readers {
            assert_eq!(work.waits.len(), 1);
            assert!(Arc::ptr_eq(&work.waits[0].1, &fetch));
            // Hold each remote output loan while the wait batch fills block zero.
            let remote = cache.prepare_fetches(&mut read).unwrap();
            waiters.push(async move {
                let retry = work.finish(&mut read, None).await.unwrap();
                (read, retry, remote)
            });
        }
        assert!(waiters.next().now_or_never().is_none());
        let mut hedge = cache
            .prepare_fetches(&mut winner_read)
            .unwrap()
            .pop()
            .unwrap();
        let end = hedge.range().end as usize;
        let tail = if abandon {
            drop(hedge);
            assert_eq!(fetch.requests(), 1);
            assert!(waiters.next().now_or_never().is_none());
            drop(primary);
            None
        } else {
            block_on(hedge.land(&data[..MIB as usize])).unwrap();
            if end == MIB as usize {
                block_on(hedge.finish()).unwrap();
                None
            } else {
                Some(hedge)
            }
        };
        let ready = waiters
            .collect::<Vec<_>>()
            .now_or_never()
            .expect("the hedge or last abandonment wakes every waiter");
        if let Some(mut hedge) = tail {
            block_on(hedge.land(&data[MIB as usize..end])).unwrap();
            block_on(hedge.finish()).unwrap();
        }
        assert_eq!(fetch.requests(), u32::from(!abandon));
        for (mut read, retry, remote) in ready {
            assert_eq!(retry.len(), usize::from(abandon));
            if abandon {
                assert_eq!(retry.0[0].key(), key(0));
                let range = read.bytes();
                let work = cache
                    .retry_planned(&mut read, &file, range, None, retry, &reads)
                    .unwrap();
                for fetch in read.fetches() {
                    assert_eq!(fetch, 0..MIB);
                    block_on(cache.take_fetched(&mut read, fetch, &data[..MIB as usize])).unwrap();
                }
                assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
            }
            for mut get in remote {
                block_on(get.land(&data[..get.range().end as usize])).unwrap();
                block_on(get.finish()).unwrap();
            }
            let range = read.bytes();
            assert_eq!(read.into_bytes().unwrap(), data[..range.end as usize]);
        }
        if abandon {
            winner_read = block_on(cache.read(&file, winner_read.bytes(), None, &reads)).unwrap();
            for range in winner_read.fetches() {
                let bytes = &data[range.start as usize..range.end as usize];
                block_on(cache.take_fetched(&mut winner_read, range, bytes)).unwrap();
            }
        }
        assert_eq!(winner_read.into_bytes().unwrap(), data[..end]);
        cache.check_at_rest().unwrap();
    }

    #[test]
    fn synchronous_page_read_error_reports_failure() {
        use std::path::Path;

        use crate::io::io_worker::IoWorker;

        TestSchedule::once(|| {
            let disk_file = FileSystem::default()
                .open_cache_file(Path::new("cache"), false)
                .unwrap();
            let worker = IoWorker::new(NonZeroU32::MIN, vec![disk_file]).unwrap();
            worker.fail_read_relay_start();
            let disk = CacheFiles::on(worker, NonZeroU32::MIN, 1).unwrap();
            let cache =
                ObjectCache::new(NonZeroU32::MIN, disk, Arc::new(TestPolicy::new())).unwrap();
            let file = cache.resolve(b"file", Some("v1"), MIB).unwrap();
            let events = DiskReads::default();
            let (mut read, mut work) = cache.start_read(&file, 0..1, None, &events);
            let block = work.blocks[0];
            let chunk = cache.tiers.disk().files.allocate_chunk().unwrap();
            let reader = chunk.publish(block.key());
            let err = work.queue_page_read(&mut read, &block, reader).unwrap_err();
            assert!(
                matches!(err, crate::Error::Io(e) if e.kind() == std::io::ErrorKind::WouldBlock)
            );
            assert!(matches!(
                events.0.lock().unwrap().as_slice(),
                [IoPhase::Started, IoPhase::Failed { .. }]
            ));
        });
    }

    #[test]
    fn no_room_submits_all_page_reads_and_evicts_each_failed_chunk() {
        use std::path::Path;

        use crate::cache::storage::DiskFile;
        use crate::cache::storage::index::Location;

        TestSchedule::once(|| {
            let fs = FileSystem::default();
            let path = Path::new("cache");
            let size = 3 * MIB;
            let disk = CacheFiles::open(
                &fs,
                &[DiskFile::new(path.into(), size)],
                None,
                NonZeroU32::new(3).unwrap(),
                true,
            )
            .unwrap();
            let policy = Arc::new(TestPolicy::new());
            policy.set_admit(Admit::Disk);
            policy.set_disk_hit(DiskHit::Promote);
            let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();
            let file = cache.resolve(b"fallback", Some("v1"), size + 1).unwrap();
            let data: Vec<_> = (0..size).map(|i| (i % 251) as u8).collect();
            let reads = FetchRuns::default();
            for i in 0..3 {
                let range = file.version.block_range(i);
                let mut read = block_on(cache.read(&file, range.clone(), None, &reads)).unwrap();
                let bytes = &data[range.start as usize..range.end as usize];
                block_on(cache.take_fetched(&mut read, range, bytes)).unwrap();
                cache.wait_for_disk_writes();
            }

            // Reserve the sole memory chunk so that every promotion falls back to disk.
            let reserved = cache.tiers.memory.allocate().unwrap();
            let events = DiskReads::default();
            let read = block_on(cache.read(&file, 17..size - 12, None, &events)).unwrap();
            assert_eq!(read.into_bytes().unwrap(), data[17..data.len() - 12]);
            assert!(matches!(
                events.0.lock().unwrap().as_slice(),
                [
                    IoPhase::Started,
                    IoPhase::Started,
                    IoPhase::Started,
                    IoPhase::Finished { .. },
                    IoPhase::Finished { .. },
                    IoPhase::Finished { .. }
                ]
            ));

            // Two short reads in one batch must both evict their chunks.
            fs.open_existing(path, true)
                .unwrap()
                .set_size(crate::PAGE_SIZE_U64 + MIB)
                .unwrap();
            // Block 3 stalls. Both failed fallback reads must finish before the wait ends.
            let stalled = cache
                .in_flight
                .claim(BlockKey::new(file.version.id(), 3), Admit::Disk)
                .unwrap();
            let err = block_on(cache.read(&file, 0..size + 1, None, &reads)).unwrap_err();
            drop(stalled);
            assert!(
                matches!(err, crate::Error::Io(e) if e.kind() == std::io::ErrorKind::UnexpectedEof)
            );
            let location = |i| cache.tiers.blocks.get(BlockKey::new(file.version.id(), i));
            assert!(matches!(location(0), Some(Location::Disk(_))));
            assert_eq!(location(1), None);
            assert_eq!(location(2), None);
            drop(reserved);

            // A direct promotion must also report its error while another fetch stalls.
            let stalled = cache
                .in_flight
                .claim(BlockKey::new(file.version.id(), 1), Admit::Disk)
                .unwrap();
            fs.open_existing(path, true)
                .unwrap()
                .set_size(crate::PAGE_SIZE_U64)
                .unwrap();
            let err = block_on(cache.read(&file, 0..2 * MIB, None, &reads)).unwrap_err();
            assert!(
                matches!(err, crate::Error::Io(e) if e.kind() == std::io::ErrorKind::UnexpectedEof)
            );
            assert_eq!(location(0), None);
            drop(stalled);
            cache.check_at_rest().unwrap();
        });
    }

    #[test]
    fn locate_error_drains_and_evicts_an_earlier_short_read() {
        use crate::cache::storage::index::Location;

        TestSchedule::check(|| {
            let disk = CacheFiles::in_memory(NonZeroU32::MIN, NonZeroU32::MIN, 2).unwrap();
            let cache =
                ObjectCache::new(NonZeroU32::MIN, disk, Arc::new(TestPolicy::new())).unwrap();
            let file = cache.resolve(b"short", Some("v1"), MIB + 1).unwrap();
            let key = |i| BlockKey::new(file.version.id(), i);
            for i in 0..2 {
                let writer = cache.tiers.disk().files.allocate_chunk().unwrap();
                let reader = writer.publish(key(i));
                cache
                    .tiers
                    .blocks
                    .insert(key(i), Location::Disk(reader.chunk()));
            }
            let reads = DiskReads::default();
            let (mut read, mut work) = cache.start_read(&file, MIB - 1..MIB + 1, None, &reads);
            // Split the run so allocation can fail after the first submission.
            assert!(work.locate_run(&mut read, 0..1).unwrap().is_none());
            work.next = 1;
            read.fail_output_allocation();
            assert!(work.locate(&mut read).unwrap().is_none());
            assert!(read.prepare_fetches().unwrap().is_empty());
            let error = block_on(work.finish(&mut read, None)).unwrap_err();
            assert!(
                matches!(error, crate::Error::Io(err) if err.kind() == std::io::ErrorKind::UnexpectedEof)
            );
            assert_eq!(cache.tiers.blocks.get(key(0)), None);
            assert!(cache.tiers.blocks.get(key(1)).is_some());
            assert!(matches!(
                reads.0.lock().unwrap().as_slice(),
                [IoPhase::Started, IoPhase::Failed { .. }]
            ));
        });
    }

    struct Bridge;

    impl ReadPolicy for Bridge {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            let plan = ReadPlan::new(vec![
                PlannedGet::new(5..6, NonZeroU8::new(3).unwrap()),
                PlannedGet::new(0..4, NonZeroU8::new(2).unwrap())
                    .with_late_race(Duration::from_millis(25)),
                PlannedGet::new(4..5, NonZeroU8::new(4).unwrap())
                    .with_late_race(Duration::from_millis(10)),
            ]);
            assert!(read.accepts(&plan));
            plan
        }

        fn on_io(&self, _: &IoEvent<'_>) {}
    }

    #[test]
    fn bypass_preserves_policy_order_splits_and_races_now_and_on_retry() {
        TestSchedule::once(|| {
            for retry in [false, true] {
                let policy = Arc::new(TestPolicy::new());
                let cache = ObjectCache::new(
                    NonZeroU32::new(4).unwrap(),
                    None,
                    Arc::<TestPolicy>::clone(&policy),
                )
                .unwrap();
                let file = cache.resolve(b"bridge", Some("v1"), 6 * MIB).unwrap();
                let key = |i| BlockKey::new(file.version.id(), i);
                let claims =
                    [1, 3, 4, 5].map(|i| cache.in_flight.claim(key(i), Admit::Memory).unwrap());
                policy.set_admit(Admit::Bypass);
                let range = 500..6 * MIB;
                let (mut read, mut work) = cache.start_read(&file, range.clone(), None, &Bridge);
                let mut held = work.locate(&mut read).unwrap().unwrap();
                assert_eq!(read.fetches(), [500..MIB, 2 * MIB..3 * MIB]);
                for i in [0, 2] {
                    assert!(cache.in_flight.get(key(i)).is_none());
                }
                let data: Vec<_> = (0..6)
                    .flat_map(|i| std::iter::repeat_n(i, MIB as usize))
                    .collect();
                for fetch in read.fetches() {
                    let bytes = &data[fetch.start as usize..fetch.end as usize];
                    block_on(cache.take_fetched(&mut read, fetch, bytes)).unwrap();
                }
                if retry {
                    work.take_gets(&mut read, held, &ReadPlan::default());
                    drop(claims);
                    let left = block_on(work.finish(&mut read, None)).unwrap();
                    policy.set_admit(Admit::Memory);
                    work = cache.retry(&file, range, None, left, &Bridge);
                    held = work.locate(&mut read).unwrap().unwrap();
                }
                let gets = held.run().planned_by(&Bridge, &file, None);
                work.take_gets(&mut read, held, &gets);
                let planned = read.planned_races();
                let late = Some(Duration::from_millis(25));
                assert_eq!(
                    planned,
                    [
                        (5 * MIB..6 * MIB, 3, None),
                        (MIB..2 * MIB, 2, late),
                        (3 * MIB..4 * MIB, 2, late),
                        (4 * MIB..5 * MIB, 4, Some(Duration::from_millis(10))),
                    ]
                );
                for fetch in read.fetches() {
                    let bytes = &data[fetch.start as usize..fetch.end as usize];
                    block_on(cache.take_fetched(&mut read, fetch, bytes)).unwrap();
                }
                assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
                assert_eq!(read.into_bytes().unwrap(), data[500..]);
                for i in 0..6 {
                    assert_eq!(
                        cache.tiers.blocks.get(key(i)).is_some(),
                        !matches!(i, 0 | 2)
                    );
                }
                cache.check_at_rest().unwrap();
            }
        });
    }

    #[test]
    fn dense_runs_stop_at_the_span_limit_and_skip_a_bypass_only_prefix() {
        TestSchedule::once(|| {
            let policy = Arc::new(TestPolicy::new());
            policy.set_admit(Admit::Bypass);
            let cache = ObjectCache::new(NonZeroU32::MIN, None, policy).unwrap();
            let last = TierWork::MAX_LOCATED_SPAN + 1;
            let size = (u64::from(last) + 1) * MIB;
            let file = cache.resolve(b"dense", Some("v1"), size).unwrap();
            let reads = FetchRuns::default();
            let (mut read, mut work) = cache.start_read(&file, 17..size, None, &reads);
            // Keep the block after the boundary in flight so that only the last run needs a plan.
            let _claim = cache
                .in_flight
                .claim(BlockKey::new(file.version.id(), last), Admit::Memory)
                .unwrap();
            let held = work.locate(&mut read).unwrap().unwrap();
            assert_eq!(held.run().first, TierWork::MAX_LOCATED_SPAN);
            assert_eq!(held.run().sources.len(), 2);
            assert_eq!(read.fetches(), std::slice::from_ref(&(17..size - MIB)));
        });
    }

    #[test]
    fn sparse_retry_keeps_abandoned_waits_before_the_unvisited_tail() {
        TestSchedule::once(|| {
            let policy = Arc::new(TestPolicy::new());
            let cache = ObjectCache::new(NonZeroU32::MIN, None, policy).unwrap();
            let far = 1_000_000;
            let size = (u64::from(far) + 1) * MIB;
            let file = cache.resolve(b"sparse", Some("v1"), size).unwrap();
            let reads = FetchRuns::default();
            // Only the first and last blocks remain. No file-sized plan or output allocation.
            let blocks = [0, far]
                .into_iter()
                .flat_map(|i| {
                    IndexReadPlan::new(
                        &cache.tiers.blocks,
                        file.version,
                        file.version.block_range(i),
                    )
                    .into_blocks()
                })
                .collect();
            let mut read = PartialRead::deferred(file.version, 0..size);
            let mut work = cache.retry(&file, 0..size, None, BlocksToFetch(blocks), &reads);
            let claim = cache
                .in_flight
                .claim(BlockKey::new(file.version.id(), 0), Admit::Memory)
                .unwrap();
            let held = work.locate(&mut read).unwrap().unwrap();
            assert_eq!(held.run().sources.len(), 1);
            work.take_gets(&mut read, held, &ReadPlan::default());
            drop(claim);
            let left = block_on(work.finish(&mut read, None)).unwrap();
            assert_eq!(
                left.0.iter().map(|b| b.key().index()).collect::<Vec<_>>(),
                [0, far]
            );

            let mut work = cache.retry(&file, 0..size, None, left, &reads);
            for i in [0, far] {
                let held = work.locate(&mut read).unwrap().unwrap();
                assert_eq!(held.run().sources, [BlockSource::Remote]);
                assert_eq!(held.run().asked, file.version.block_range(i));
                let plan = ReadPlan::new(vec![PlannedGet::once(i..i + 1)]);
                work.take_gets(&mut read, held, &plan);
                let left = block_on(work.finish(&mut read, None)).unwrap();
                assert_eq!(left.is_empty(), i == far);
                work = cache.retry(&file, 0..size, None, left, &reads);
            }
            assert_eq!(read.fetches(), [0..MIB, size - MIB..size]);
            drop(read);
            cache.check_at_rest().unwrap();
        });
    }

    #[test]
    fn bypass_carving_drops_fragments_without_remote_or_raced_targets() {
        struct SpanZeroToFour;
        impl ReadPolicy for SpanZeroToFour {
            fn plan(&self, _read: &LocatedRead<'_>) -> ReadPlan {
                ReadPlan::new(vec![PlannedGet::once(0..4)])
            }

            fn on_io(&self, _: &IoEvent<'_>) {}
        }

        TestSchedule::once(|| {
            let policy = Arc::new(TestPolicy::new());
            let cache = ObjectCache::new(
                NonZeroU32::new(4).unwrap(),
                None,
                Arc::<TestPolicy>::clone(&policy),
            )
            .unwrap();
            let file = cache
                .resolve(b"warm_fragment", Some("v1"), 4 * MIB)
                .unwrap();
            let data: Vec<_> = (0..4)
                .flat_map(|i| std::iter::repeat_n(i, MIB as usize))
                .collect();

            // Warm block 1 in memory before issuing a 0..4 read where blocks 0 and 2 bypass.
            policy.set_admit(Admit::Memory);
            let reads = FetchRuns::default();
            let (mut warm_read, warm_work) = cache
                .start_planned_read(&file, MIB..2 * MIB, None, &reads)
                .unwrap();
            block_on(cache.take_fetched(
                &mut warm_read,
                MIB..2 * MIB,
                &data[MIB as usize..2 * MIB as usize],
            ))
            .unwrap();
            assert!(
                block_on(warm_work.finish(&mut warm_read, None))
                    .unwrap()
                    .is_empty()
            );

            // Pre-claim block 3 in flight so round 1 bypasses blocks 0 and 2 while block 1 hits RAM;
            // then retry block 3 with `SpanZeroToFour` so carving `0..4` produces `[1..2, 3..4]`.
            let claim3 = cache
                .in_flight
                .claim(BlockKey::new(file.version.id(), 3), Admit::Memory)
                .unwrap();
            policy.set_admit(Admit::Bypass);
            let (mut read, mut work) = cache.start_read(&file, 0..4 * MIB, None, &SpanZeroToFour);
            let held = work.locate(&mut read).unwrap().unwrap();
            assert_eq!(read.fetches(), [0..MIB, 2 * MIB..3 * MIB]);
            for fetch in read.fetches() {
                let bytes = &data[fetch.start as usize..fetch.end as usize];
                block_on(cache.take_fetched(&mut read, fetch, bytes)).unwrap();
            }
            work.take_gets(&mut read, held, &ReadPlan::default());
            drop(claim3);
            let left = block_on(work.finish(&mut read, None)).unwrap();

            policy.set_admit(Admit::Memory);
            let mut work = cache.retry(&file, 0..4 * MIB, None, left, &SpanZeroToFour);
            let held = work.locate(&mut read).unwrap().unwrap();
            let gets = held.run().planned_by(&SpanZeroToFour, &file, None);
            work.take_gets(&mut read, held, &gets);
            // The carved `1..2` fragment covers no remote or raced block and must be dropped.
            assert_eq!(
                read.fetches().as_slice(),
                std::slice::from_ref(&(3 * MIB..4 * MIB))
            );
            block_on(cache.take_fetched(
                &mut read,
                3 * MIB..4 * MIB,
                &data[3 * MIB as usize..4 * MIB as usize],
            ))
            .unwrap();
            assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
            assert_eq!(read.into_bytes().unwrap(), data);
            cache.check_at_rest().unwrap();
        });
    }

    #[test]
    fn runs_stay_merged_at_the_gap_limit_and_split_past_it() {
        TestSchedule::once(|| {
            let policy = Arc::new(TestPolicy::new());
            let cache = ObjectCache::new(NonZeroU32::MIN, None, policy).unwrap();
            let reads = FetchRuns::default();
            for (second, expected_span) in [
                (
                    TierWork::MAX_LOCATED_GAP,
                    TierWork::MAX_LOCATED_GAP as usize + 1,
                ),
                (TierWork::MAX_LOCATED_GAP + 1, 1),
            ] {
                let size = (u64::from(second) + 1) * MIB;
                let file = cache.resolve(b"gap_bound", Some("v1"), size).unwrap();
                let blocks = [0, second]
                    .into_iter()
                    .flat_map(|i| {
                        IndexReadPlan::new(
                            &cache.tiers.blocks,
                            file.version,
                            file.version.block_range(i),
                        )
                        .into_blocks()
                    })
                    .collect();
                let mut read = PartialRead::deferred(file.version, 0..size);
                let mut work = cache.retry(&file, 0..size, None, BlocksToFetch(blocks), &reads);
                let held = work.locate(&mut read).unwrap().unwrap();
                assert_eq!(held.run().sources.len(), expected_span);
                drop((held, work, read));
                cache.check_at_rest().unwrap();
            }
        });
    }

    #[test]
    fn arbtest_sparse_located_runs_clamp_widening_and_preserve_order() {
        if TestSchedule::concurrent_only() {
            return;
        }
        struct Widen {
            extra: u32,
            race: NonZeroU8,
            late: Option<Duration>,
        }
        impl ReadPolicy for Widen {
            fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
                let blocks = read.blocks();
                let start = blocks.start.saturating_sub(self.extra);
                let end = (blocks.end + self.extra).min(read.file_blocks());
                let mut get = PlannedGet::new(start..end, self.race);
                if let Some(delay) = self.late {
                    get = get.with_late_race(delay);
                }
                ReadPlan::new(vec![get])
            }
            fn on_io(&self, _: &IoEvent<'_>) {}
        }

        arbtest::arbtest(|u| {
            let span = TierWork::MAX_LOCATED_SPAN;
            let gap_limit = TierWork::MAX_LOCATED_GAP;
            let span_chain = u.choose_index(4)? == 0;
            let mut indices = vec![u.int_in_range(0u32..=16)?];
            if span_chain {
                let base = indices[0];
                let steps = (span / gap_limit) + u.int_in_range(1u32..=3)?;
                for step in 1..=steps {
                    indices.push(base + step * gap_limit);
                }
            } else {
                for _ in 1..u.int_in_range(2..=10)? {
                    let last = *indices.last().unwrap();
                    let gap = *u.choose(&[1, 2, 255, 256, 257, 512])?;
                    let next = match u.choose_index(5)? {
                        0 => span + u.int_in_range(0..=2)? - 1,
                        1 => u.int_in_range(0..=1023)?,
                        _ => (last + gap) % 1024,
                    };
                    indices.push(next);
                }
            }
            indices.sort_unstable();
            indices.dedup();
            if indices.len() == 1 {
                indices.push(indices[0] + 1);
            }
            let claims = u.arbitrary::<u16>()?;
            let bypass = u.arbitrary::<u16>()?;
            let wait = u.arbitrary::<u16>()?;
            let competing = u.arbitrary::<u16>()?;
            let fail = u.choose_index(4)? == 0;
            let reads = Widen {
                extra: u.int_in_range(1..=8)?,
                race: NonZeroU8::new(u.int_in_range(2..=4)?).unwrap(),
                late: u
                    .arbitrary::<bool>()?
                    .then_some(Duration::from_millis(u.int_in_range(0..=25)?)),
            };
            TestSchedule::once(move || {
                let policy = Arc::new(TestPolicy::new());
                let cache =
                    ObjectCache::new(NonZeroU32::MIN, None, Arc::<TestPolicy>::clone(&policy))
                        .unwrap();
                let size = (u64::from(*indices.last().unwrap()) + 10) * MIB;
                let file = cache.resolve(b"sparse", Some("v1"), size).unwrap();
                let blocks = indices
                    .iter()
                    .flat_map(|&i| {
                        IndexReadPlan::new(
                            &cache.tiers.blocks,
                            file.version,
                            file.version.block_range(i),
                        )
                        .into_blocks()
                    })
                    .collect();
                let is_claimed = |pos: usize| claims & (1u16 << (pos % 16)) != 0;
                let mut holders: Vec<_> = indices
                    .iter()
                    .enumerate()
                    .filter(|&(n, _)| is_claimed(n))
                    .map(|(_, &i)| {
                        cache
                            .in_flight
                            .claim(BlockKey::new(file.version.id(), i), Admit::Memory)
                            .unwrap()
                    })
                    .collect();
                let mut read = PartialRead::deferred(file.version, 0..size);
                let mut work = cache.retry(&file, 0..size, None, BlocksToFetch(blocks), &reads);
                let mut retry = Vec::new();
                let mut consumed_end = 0usize;
                let mut end = 0;
                while let Some(run) = work.next_run() {
                    assert_eq!(run.start, consumed_end);
                    consumed_end = run.end;
                    let first = indices[run.start];
                    let last = indices[run.end - 1];
                    assert!(last - first < TierWork::MAX_LOCATED_SPAN);
                    assert!(
                        indices[run.clone()]
                            .windows(2)
                            .all(|w| w[1] - w[0] <= TierWork::MAX_LOCATED_GAP)
                    );
                    if let Some(&next) = indices.get(run.end) {
                        assert!(
                            next - last > TierWork::MAX_LOCATED_GAP
                                || next - first >= TierWork::MAX_LOCATED_SPAN
                        );
                    }
                    let bit = 1u16 << (run.start % 16);
                    let run_bypassed = bypass & bit != 0;
                    policy.set_admit(if run_bypassed {
                        Admit::Bypass
                    } else {
                        Admit::Memory
                    });
                    let Some(held) = work.locate_run(&mut read, run.clone()).unwrap() else {
                        continue;
                    };
                    assert_eq!(held.run().sources.len(), (last - first + 1) as usize);
                    assert!(held.run().sources.len() <= TierWork::MAX_LOCATED_SPAN as usize);
                    if wait & bit != 0 {
                        retry.extend(run.filter(|&n| is_claimed(n)).map(|n| indices[n]));
                        let plan = held.run().planned_by(&FetchRuns::default(), &file, None);
                        work.take_gets(&mut read, held, &plan);
                        if !retry.is_empty() {
                            break;
                        }
                        continue;
                    }
                    let before = read.planned_races().len();
                    let plan = held.run().planned_by(&reads, &file, None);
                    // Another reader can join any subset of the in-flight blocks after the snapshot.
                    let stale = |n: usize| is_claimed(n) && competing & (1u16 << (n % 16)) != 0;
                    for n in run.clone().filter(|&n| stale(n)) {
                        let key = BlockKey::new(file.version.id(), indices[n]);
                        let fetch = cache.in_flight.get(key).unwrap();
                        holders.push(fetch.try_join(&cache.in_flight, reads.race).unwrap());
                        retry.push(indices[n]);
                    }
                    work.take_gets(&mut read, held, &plan);
                    let left = if run.start == 0 {
                        first.saturating_sub(reads.extra)
                    } else {
                        first
                    };
                    let right = last
                        + 1
                        + if run.end == indices.len() {
                            reads.extra
                        } else {
                            0
                        };
                    let planned = read.planned_races();
                    let gets = &planned[before..];
                    for (range, race, late) in gets {
                        assert!(range.start >= end && range.start >= u64::from(left) * MIB);
                        assert!(range.end <= u64::from(right) * MIB);
                        assert_eq!((*race, *late), (reads.race.get(), reads.late));
                        end = range.end;
                    }
                    // Only requested blocks can keep a fragment alive, even if the policy admits extra blocks.
                    let bypassed = |n| run_bypassed && !is_claimed(n);
                    let bypassed_blocks: std::collections::BTreeSet<u32> = run
                        .clone()
                        .filter(|&n| bypassed(n))
                        .map(|n| indices[n])
                        .collect();
                    let live_targets: std::collections::BTreeSet<u32> = run
                        .filter(|&n| !bypassed(n) && !stale(n))
                        .map(|n| indices[n])
                        .collect();
                    let wide: Vec<u32> = (left..right).collect();
                    let expected: Vec<_> = wide
                        .split(|b| bypassed_blocks.contains(b))
                        .filter_map(|part| {
                            let (&s, &e) = part.first().zip(part.last())?;
                            part.iter()
                                .any(|b| live_targets.contains(b))
                                .then(|| u64::from(s) * MIB..u64::from(e + 1) * MIB)
                        })
                        .collect();
                    let actual: Vec<_> = gets.iter().map(|(r, ..)| r.clone()).collect();
                    assert_eq!(actual, expected);
                }
                retry.extend_from_slice(&indices[consumed_end..]);
                drop(holders);
                let left = block_on(work.finish(&mut read, None)).unwrap();
                assert_eq!(
                    left.0.iter().map(|b| b.key().index()).collect::<Vec<_>>(),
                    retry
                );
                if fail && !read.fetches().is_empty() {
                    read.fail_output_allocation();
                    assert!(read.prepare_fetches().is_err());
                }
                drop(read);
                cache.check_at_rest().unwrap();
            });
            Ok(())
        })
        .size_min(32)
        .budget_ms(125)
        .run();
    }
}
