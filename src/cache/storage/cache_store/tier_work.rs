use std::future::poll_fn;
use std::num::NonZeroU8;
use std::ops::Range;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::future::join;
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
use crate::cache::read_output::OutputFill;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::disk::DiskChunkReader;
use crate::cache::storage::disk::DiskRead;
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
    ) -> Result<(DiskRead, OutputFill)> {
        let pages = block.window().pages();
        let start = block.object_range().start;
        let (into, fill) = output
            .lend_to_disk_read(start + u64::from(pages.start)..start + u64::from(pages.end))?;
        let reading = self.disk().files.read_into(on_disk, pages.start, into)?;
        Ok((reading, fill))
    }
}

struct SinglePageRead<'c> {
    task: DiskRead,
    completion: Option<(OutputFill, IoReport<'c>)>,
}

impl SinglePageRead<'_> {
    #[expect(clippy::expect_used, reason = "Each read completes once.")]
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let result = ready!(self.task.poll_unpin(cx));
        let (fill, report) = self.completion.take().expect("a pending read");
        if result.is_ok() {
            // SAFETY: DiskRead checked the full length of this loan.
            unsafe { fill.assume_filled() };
        }
        Poll::Ready(report.complete(result))
    }
}

enum PageRead<'c> {
    Single(SinglePageRead<'c>),
    Many(Vec<Submitted<SinglePageRead<'c>>>),
}

/// Keep each result in its original slot until all windows or blocks finish.
enum Submitted<T> {
    Pending(T),
    Done(Result<()>),
}

impl<T> Submitted<T> {
    fn poll_all(
        reads: &mut Vec<Self>,
        mut poll: impl FnMut(&mut T) -> Poll<Result<()>>,
    ) -> Poll<Result<()>> {
        if let [Self::Pending(read)] = reads.as_mut_slice() {
            return poll(read);
        }
        let mut pending = false;
        for entry in &mut *reads {
            if let Self::Pending(read) = entry {
                match poll(read) {
                    Poll::Pending => pending = true,
                    Poll::Ready(result) => *entry = Self::Done(result),
                }
            }
        }
        if pending {
            return Poll::Pending;
        }
        Poll::Ready(reads.drain(..).try_for_each(|entry| match entry {
            Self::Done(result) => result,
            Self::Pending(_) => unreachable!("all reads completed"),
        }))
    }
}

struct ChunkRead<'c> {
    reader: Option<DiskChunkReader<'c>>,
    pages: PageRead<'c>,
}

impl ChunkRead<'_> {
    #[expect(clippy::expect_used, reason = "Each chunk completes once.")]
    fn poll(&mut self, tiers: &Tiers, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let result = ready!(match &mut self.pages {
            PageRead::Single(read) => read.poll(cx),
            PageRead::Many(reads) => Submitted::poll_all(reads, |read| read.poll(cx)),
        });
        let reader = self.reader.take().expect("a pending chunk");
        if result.is_err() {
            tiers.evict_disk_reader(reader);
        }
        Poll::Ready(result)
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
    page_reads: Vec<Submitted<ChunkRead<'c>>>,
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
        let first_read = self.page_reads.len();
        let first_promotion = self.promotions.len();
        let mut held = None;
        for i in blocks.clone() {
            let block = self.blocks[i];
            let context = self.context(block.key(), true);
            let (source, remote) = match self.tiers.locate(self.in_flight, &block, &context) {
                Located::Memory(reader) => {
                    self.take_memory_hit(read, &block, reader)?;
                    continue;
                }
                Located::Disk(reader) => {
                    self.take_disk_hit(read, &block, reader)?;
                    continue;
                }
                Located::Landed(bytes) => {
                    read.place_landed(&block, bytes)?;
                    continue;
                }
                Located::Bypass => {
                    read.plan_bypass(&block);
                    continue;
                }
                Located::InFlight(fetch) => (
                    BlockSource::InFlight {
                        requests: fetch.requests(),
                    },
                    RemoteBlock::InFlight(fetch),
                ),
                Located::Remote { admit, claim } => {
                    (BlockSource::Remote, RemoteBlock::Fetched { admit, claim })
                }
            };
            let run = held.get_or_insert_with(|| HeldRun {
                located: LocatedRun {
                    first,
                    asked: Self::asked_within(&self.blocks[blocks.clone()]),
                    // Unrequested gaps count as memory. A GET can widen into them.
                    sources: vec![BlockSource::Memory; span],
                },
                blocks: blocks.clone(),
                remote: std::iter::repeat_with(|| None).take(span).collect(),
            });
            let at = (block.key().index() - first) as usize;
            run.located.sources[at] = source;
            run.remote[at] = Some(remote);
        }
        // Use the actual hits in this run. A block's original location can be stale.
        if let Some(run) = &mut held {
            let reads = self.page_reads[first_read..]
                .iter()
                .map(|entry| match entry {
                    Submitted::Pending(ChunkRead {
                        reader: Some(reader),
                        ..
                    }) => reader,
                    _ => unreachable!("location precedes the first poll"),
                });
            let promotions = self.promotions[first_promotion..]
                .iter()
                .map(|(reader, _)| reader);
            for reader in reads.chain(promotions) {
                run.located.sources[(reader.block().index() - first) as usize] = BlockSource::Disk;
            }
        }
        Ok(held)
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
        let asked = &self.blocks[blocks];
        read.plan_gets(
            gets,
            left..right,
            &run,
            |index, race| {
                match located.source(index) {
                    Some(BlockSource::Remote | BlockSource::InFlight { .. }) => {
                        let slot = &mut remote[(index - first) as usize];
                        // A failed join leaves the fetch here for the wait batch below.
                        let Some(plan) = slot
                            .as_mut()
                            .expect("a plan fetches a block in one GET at most")
                            .fetched_by(self.in_flight, race)
                        else {
                            return Some(FetchBlockPlan::dropped());
                        };
                        *slot = None;
                        Some(plan)
                    }
                    Some(BlockSource::Disk) => Some(FetchBlockPlan::dropped()),
                    Some(BlockSource::Memory)
                        if asked
                            .binary_search_by_key(&index, |block| block.key().index())
                            .is_ok() =>
                    {
                        Some(FetchBlockPlan::dropped())
                    }
                    Some(BlockSource::Memory) | None => None,
                }
            },
            |index, race| {
                let key = BlockKey::new(self.file.version.id(), index);
                self.tiers
                    .widened_block(self.in_flight, &self.context(key, false), race)
            },
        );
        for block in asked {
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
        let windows = read.windows(block);
        let submit = |part: &mut super::ReadDestination| {
            let requested = block.within(part.asked());
            let output = part.output_mut()?;
            let pages = requested.window().pages();
            let report = IoReport::start(
                self.reads,
                Io::DiskRead {
                    drive: reader.position().file(),
                    bytes: pages.end - pages.start,
                },
                self.clock,
            );
            match self.tiers.read_pages(output, &reader, &requested) {
                Ok((task, fill)) => Ok(SinglePageRead {
                    task,
                    completion: Some((fill, report)),
                }),
                Err(err) => {
                    report.failed();
                    Err(err)
                }
            }
        };
        let (pages, result) = if let [part] = windows {
            (PageRead::Single(submit(part)?), Ok(()))
        } else {
            // Retain the reader until all submissions drain, even after a later error.
            let mut pending = Vec::with_capacity(windows.len());
            let result = windows.iter_mut().try_for_each(|part| {
                pending.push(Submitted::Pending(submit(part)?));
                Ok(())
            });
            if pending.is_empty() {
                return result;
            }
            (PageRead::Many(pending), result)
        };
        if self.page_reads.is_empty() {
            // A single disk hit needs one slot. Other rounds need none.
            self.page_reads.reserve_exact(1);
        }
        self.page_reads.push(Submitted::Pending(ChunkRead {
            reader: Some(reader),
            pages,
        }));
        result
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

    fn asked_within(blocks: &[PlannedBlock]) -> Range<u64> {
        let first = &blocks[0];
        let last = &blocks[blocks.len() - 1];
        let start = first.object_range().start + u64::from(first.window().bytes().start);
        let end = last.object_range().start + u64::from(last.window().bytes().end);
        start..end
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
        if self.waits.is_empty() {
            self.finish_local(read, Ok(())).await?;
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
                    read.lend_for_block(range.clone(), range.clone())?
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

    /// Report each read as its bytes arrive. Evict each failed chunk after its windows finish.
    fn page_reads_done(
        tiers: &'c Tiers,
        mut reads: Vec<Submitted<ChunkRead<'c>>>,
    ) -> impl Future<Output = Result<()>> + 'c {
        poll_fn(move |cx| Submitted::poll_all(&mut reads, |read| read.poll(tiers, cx)))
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
    fn a_stale_join_skips_widened_blocks_but_keeps_standalone_gets() {
        use super::super::test_policy::Heard;

        TestSchedule::once(|| {
            for admit in [Admit::Memory, Admit::Discard] {
                let policy = Arc::new(TestPolicy::new());
                policy.set_admit(admit);
                let placement = Arc::<TestPolicy>::clone(&policy);
                let cache = ObjectCache::new(NonZeroU32::MIN, None, placement).unwrap();
                let file = cache.resolve(b"wide", Some("v1"), 5 * MIB).unwrap();
                let key = |i| BlockKey::new(file.version.id(), i);
                let primary = cache.in_flight.claim(key(2), admit).unwrap();
                let reads = FetchRuns::default();
                let (mut read, mut work) = cache.start_read(&file, 2 * MIB..3 * MIB, None, &reads);
                let held = work.locate(&mut read).unwrap().unwrap();
                let plan = ReadPlan::new(vec![
                    PlannedGet::once(0..1),
                    PlannedGet::new(1..4, NonZeroU8::new(2).unwrap()),
                    PlannedGet::once(4..5),
                ]);
                drop(primary);
                work.take_gets(&mut read, held, &plan);
                assert_eq!(read.fetches(), [0..MIB, 4 * MIB..5 * MIB]);
                let outer = [0, 4].map(|i| Heard::Widened(key(i)));
                assert_eq!(policy.heard(), outer);
                assert!(cache.in_flight.get(key(1)).is_none());
                assert!(cache.in_flight.get(key(3)).is_none());
                let retry = block_on(work.finish(&mut read, None)).unwrap();
                assert_eq!(retry.len(), 1);
                assert_eq!(retry.0[0].key(), key(2));
            }
        });
    }

    #[test]
    fn one_hedge_joins_and_a_mixed_get_wakes_the_other_readers() {
        use crate::io::sync::Barrier;
        use crate::io::sync::thread;

        TestSchedule::check(|| {
            let cache =
                ObjectCache::new(NonZeroU32::MIN, None, Arc::new(TestPolicy::new())).unwrap();
            let file = cache.resolve(b"hedge", Some("v1"), 2 * MIB).unwrap();
            let key = BlockKey::new(file.version.id(), 0);
            let _primary = cache.in_flight.claim(key, Admit::Discard).unwrap();
            let fetch = cache.in_flight.get(key).unwrap();
            let reads = FetchRuns::default();
            let plan =
                |end| ReadPlan::new(vec![PlannedGet::new(0..end, NonZeroU8::new(2).unwrap())]);
            let located = Barrier::new(3);
            let hedge = || {
                let (mut read, mut work) = cache.start_read(&file, 0..MIB, None, &reads);
                let held = work.locate(&mut read).unwrap().unwrap();
                assert_eq!(held.run().sources, [BlockSource::InFlight { requests: 1 }]);
                located.wait();
                work.take_gets(&mut read, held, &plan(1));
                (read, work)
            };
            let readers = thread::scope(|scope| {
                let threads = [(); 3].map(|_| scope.spawn(hedge));
                threads.map(|reader| reader.join().unwrap())
            });
            assert_eq!(fetch.requests(), 3);
            let mut waiters = FuturesUnordered::new();
            for (mut read, work) in readers {
                if work.waits.is_empty() {
                    assert_eq!(read.planned_races(), [(0..MIB, 2, None)]);
                    // Drop the winning hedge. The primary still owns block zero.
                    continue;
                }
                assert!(read.fetches().is_empty());
                waiters.push(async move {
                    assert!(work.finish(&mut read, None).await.unwrap().is_empty());
                    read.into_bytes().unwrap()
                });
            }
            assert_eq!(waiters.len(), 2);
            assert!(waiters.next().now_or_never().is_none());
            assert_eq!(fetch.requests(), 1);

            let (mut read, mut work) = cache.start_read(&file, 0..2 * MIB, None, &reads);
            let held = work.locate(&mut read).unwrap().unwrap();
            work.take_gets(&mut read, held, &plan(2));
            let data = [vec![7; MIB as usize], vec![9; MIB as usize]].concat();
            block_on(cache.take_fetched(&mut read, 0..2 * MIB, &data)).unwrap();
            for _ in 0..2 {
                let bytes = waiters.next().now_or_never().unwrap().unwrap();
                assert_eq!(bytes, data[..MIB as usize]);
            }
            assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
            assert_eq!(read.into_bytes().unwrap(), data);
            cache.check_at_rest().unwrap();
        });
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
    fn page_reads_drain_in_reverse_order_and_return_the_first_submitted_error() {
        let mut reads: Vec<_> = (0..32).map(Submitted::Pending).collect();
        for first_ready in (0..32).rev() {
            let mut polled = Vec::new();
            let result = Submitted::poll_all(&mut reads, |&mut index| {
                polled.push(index);
                if index < first_ready {
                    Poll::Pending
                } else if index == 0 {
                    Poll::Ready(Err(crate::Error::RangeOutOfBounds))
                } else {
                    Poll::Ready(Err(crate::Error::Busy))
                }
            });
            assert_eq!(polled, (0..=first_ready).collect::<Vec<_>>());
            if first_ready == 0 {
                assert!(matches!(
                    result,
                    Poll::Ready(Err(crate::Error::RangeOutOfBounds))
                ));
            } else {
                assert!(result.is_pending());
            }
        }
    }

    #[test]
    fn sparse_run_reports_only_its_own_disk_hits_around_a_remote_target() {
        use crate::cache::storage::ReadSpans;
        use crate::cache::storage::index::Location;

        TestSchedule::once(|| {
            for hit in [DiskHit::Stay, DiskHit::Promote] {
                let disk = CacheFiles::in_memory(NonZeroU32::MIN, NonZeroU32::MIN, 3).unwrap();
                let policy = Arc::new(TestPolicy::new());
                policy.set_disk_hit(hit);
                let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();
                let size = 305 * MIB;
                let file = cache.resolve(b"sparse", Some("v1"), size).unwrap();
                let key = |i| BlockKey::new(file.version.id(), i);
                for i in [0, 300, 304] {
                    let chunk = cache.tiers.disk().files.allocate_chunk().unwrap();
                    let reader = chunk.publish(key(i));
                    cache
                        .tiers
                        .blocks
                        .insert(key(i), Location::Disk(reader.chunk()));
                }
                for claimed in [false, true] {
                    let _claim =
                        claimed.then(|| cache.in_flight.claim(key(302), Admit::Disk).unwrap());
                    let ranges = [0, 300, 302, 304].map(|i| i * MIB..i * MIB + 1);
                    let spans = ReadSpans::new(size, &ranges);
                    let reads = FetchRuns::default();
                    let (mut read, mut work) = cache.start_read_ranges(&file, spans, None, &reads);
                    let held = work.locate(&mut read).unwrap().unwrap();
                    let target = if claimed {
                        BlockSource::InFlight { requests: 1 }
                    } else {
                        BlockSource::Remote
                    };
                    assert_eq!(held.run().first, 300);
                    assert_eq!(
                        held.run().sources,
                        [
                            BlockSource::Disk,
                            BlockSource::Memory,
                            target,
                            BlockSource::Memory,
                            BlockSource::Disk
                        ]
                    );
                }
            }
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
                NonZeroU32::new(3),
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
            let mut read = PartialRead::deferred(file.version(), 0..size, 0);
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
                let mut read = PartialRead::deferred(file.version(), 0..size, 0);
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
            let size = (u64::from(*indices.last().unwrap()) + 10) * MIB;
            let requested_end = if u.arbitrary::<bool>()? {
                u64::MAX
            } else {
                size
            };
            // The largest run can claim and release 65,536 blocks on one thread.
            let mut config = shuttle::Config::new();
            config.max_steps = shuttle::MaxSteps::FailAfter(4_000_000);
            let scheduler = shuttle::scheduler::RoundRobinScheduler::new(1);
            shuttle::Runner::new(scheduler, config).run(move || {
                let policy = Arc::new(TestPolicy::new());
                let cache =
                    ObjectCache::new(NonZeroU32::MIN, None, Arc::<TestPolicy>::clone(&policy))
                        .unwrap();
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
                let mut read = PartialRead::deferred(file.version(), 0..size, 0);
                let mut work =
                    cache.retry(&file, 0..requested_end, None, BlocksToFetch(blocks), &reads);
                let first = BlockKey::new(file.version().id(), indices[0]);
                assert_eq!(work.context(first, true).read(), 0..size);
                let mut retry = Vec::new();
                let mut expected_widened = Vec::new();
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
                            part.iter().any(|b| live_targets.contains(b)).then(|| {
                                expected_widened.extend(
                                    part.iter()
                                        .copied()
                                        .filter(|i| indices.binary_search(i).is_err()),
                                );
                                u64::from(s) * MIB..u64::from(e + 1) * MIB
                            })
                        })
                        .collect();
                    let actual: Vec<_> = gets.iter().map(|(r, ..)| r.clone()).collect();
                    assert_eq!(actual, expected);
                }
                assert_eq!(policy.widened_indices(), expected_widened);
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
