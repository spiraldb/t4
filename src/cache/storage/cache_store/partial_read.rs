use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;

use super::ProvisionalRead;
use super::located_run::LocatedRun;
use crate::cache::policy::Admit;
use crate::cache::policy::PlannedGet;
use crate::cache::policy::ReadPlan;
use crate::cache::read_output::OutputFill;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::in_flight::FetchClaim;
use crate::cache::storage::index::FileVersion;
use crate::cache::storage::index::PlannedBlock;
use crate::cache::storage::memory::MemoryChunkReader;
use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::Result;
use crate::io::sync::Arc;

pub(super) struct FetchedOutput {
    pages: AlignedBuf,
    fill: OutputFill,
    start: u64,
}

impl FetchedOutput {
    #[expect(clippy::expect_used, reason = "The read fits in memory.")]
    fn offset(within_read: u64) -> usize {
        usize::try_from(within_read).expect("a read's bytes fit in memory")
    }

    fn new(pages: AlignedBuf, fill: OutputFill, start: u64) -> Self {
        Self { pages, fill, start }
    }

    pub(super) fn fill_from(mut self, block: Range<u64>, pieces: &[Bytes]) {
        let mut at = block.start;
        for piece in pieces {
            self.copy_in(at, piece);
            at += piece.len() as u64;
        }
        assert_eq!(at, block.end, "the pieces cover the whole block");
        self.finish();
    }

    pub(super) fn copy_in(&mut self, at: u64, bytes: &[u8]) {
        let end = self.start + self.pages.len() as u64;
        let overlap = at.max(self.start)..(at + bytes.len() as u64).min(end);
        if overlap.is_empty() {
            return;
        }
        let from = Self::offset(overlap.start - at);
        let len = Self::offset(overlap.end - overlap.start);
        self.fill
            .copy_in(&mut self.pages, overlap.start, &bytes[from..from + len]);
    }

    pub(super) fn finish(self) {
        self.fill.finish();
    }
}

#[derive(Debug)]
enum ReadDestination {
    /// No output buffer allocated yet; allocates a `ReadOutput` on demand unless the entire read
    /// finishes zero-copy from a single resident memory chunk, landed block, or empty range.
    Deferred(Range<u64>),
    /// The entire read was satisfied zero-copy without allocating a `ReadOutput`.
    Ready { asked: Range<u64>, bytes: Bytes },
    /// A caller-provided or lazily allocated page-aligned buffer.
    Output(ReadOutput),
}

#[derive(Debug)]
pub(in crate::cache) struct PartialRead {
    version: FileVersion,
    provisional: Option<Arc<ProvisionalRead>>,
    destination: ReadDestination,
    fetches: Vec<PlannedFetch>,
    /// Sorted block indices fetched via `Admit::Bypass` across all rounds of this read.
    bypassed: Vec<u32>,
}

impl PartialRead {
    const SMALL_COLD_COPY_MAX: usize = 64 * 1024;

    pub(super) fn deferred(version: FileVersion, asked: Range<u64>) -> Self {
        let destination = if asked.is_empty() {
            ReadDestination::Ready {
                asked,
                bytes: Bytes::new(),
            }
        } else {
            ReadDestination::Deferred(asked)
        };
        Self {
            version,
            provisional: None,
            destination,
            fetches: Vec::new(),
            bypassed: Vec::new(),
        }
    }

    #[cfg(unix)]
    pub(super) fn into_output(version: FileVersion, output: ReadOutput) -> Self {
        Self {
            version,
            provisional: None,
            destination: ReadDestination::Output(output),
            fetches: Vec::new(),
            bypassed: Vec::new(),
        }
    }

    pub(in crate::cache) fn with_provisional(
        mut self,
        provisional: Option<Arc<ProvisionalRead>>,
    ) -> Self {
        self.provisional = provisional;
        self
    }

    /// Adjacent bypass blocks share one exact-range GET, even across run boundaries.
    pub(super) fn plan_bypass(&mut self, block: &PlannedBlock) {
        let index = block.key().index();
        if let Err(at) = self.bypassed.binary_search(&index) {
            self.bypassed.insert(at, index);
        }
        let wanted = block.window().bytes();
        let start = block.object_range().start;
        let bytes = start + u64::from(wanted.start)..start + u64::from(wanted.end);
        if let Some(last) = self.fetches.last_mut()
            && last.bytes.end == bytes.start
            && matches!(last.blocks[0].fate, BlockFate::Bypass)
        {
            last.bytes.end = bytes.end;
            last.blocks.push(FetchBlockPlan::bypass());
        } else {
            self.fetches.push(PlannedFetch::bypass(index, bytes));
        }
    }

    pub(super) fn plan_gets(
        &mut self,
        plan: &ReadPlan,
        bounds: Range<u32>,
        run: &LocatedRun,
        mut plan_block: impl FnMut(u32, NonZeroU8) -> FetchBlockPlan,
    ) {
        self.fetches.reserve(plan.gets().len());
        for get in plan.gets() {
            self.plan_get(get, bounds.clone(), run, |index| {
                plan_block(index, get.race())
            });
        }
    }

    /// A bypass reservation lasts across retries. Each piece keeps the original GET's race settings.
    #[expect(clippy::expect_used, reason = "A located run fits within one file.")]
    fn plan_get(
        &mut self,
        get: &PlannedGet,
        bounds: Range<u32>,
        run: &LocatedRun,
        mut plan_block: impl FnMut(u32) -> FetchBlockPlan,
    ) {
        let run_end = run.first + u32::try_from(run.sources.len()).expect("a run fits in a file");
        let blocks = get.blocks();
        let mut start = blocks.start.max(bounds.start);
        let end = blocks.end.min(bounds.end);
        let at = self.bypassed.partition_point(|&index| index < start);
        let cuts = self.bypassed[at..]
            .iter()
            .copied()
            .take_while(|&index| index < end);
        for stop in cuts.chain(std::iter::once(end)) {
            let part = start..stop;
            start = stop + 1;
            if part.is_empty() {
                continue;
            }
            // Resolve the requested blocks before any widened block can claim a slot.
            let inside = run.first.clamp(part.start, part.end)..run_end.clamp(part.start, part.end);
            let mut fetched = Vec::with_capacity(part.len());
            let mut has_asked = false;
            for index in inside.clone() {
                let block = plan_block(index);
                has_asked |= matches!(block.fate, BlockFate::Asked(_));
                fetched.push(block);
            }
            // Only a standalone policy GET that never had a target can survive without one.
            if !has_asked && (part != blocks || run.has_target(part.clone())) {
                continue;
            }
            if part.start < inside.start {
                fetched.splice(..0, (part.start..inside.start).map(&mut plan_block));
            }
            fetched.extend((inside.end..part.end).map(&mut plan_block));
            self.fetches
                .push(PlannedFetch::new(&self.version, get, part, fetched));
        }
    }

    pub(super) fn prepare_fetches(&mut self) -> Result<Vec<PreparedFetch>> {
        std::mem::take(&mut self.fetches)
            .into_iter()
            .map(|plan| self.prepare_planned_fetch(plan))
            .collect()
    }

    #[cfg(all(test, any(unix, feature = "shuttle")))]
    #[expect(
        clippy::expect_used,
        reason = "The read plan supplies each fetch exactly once."
    )]
    pub(super) fn prepare_fetch(&mut self, bytes: Range<u64>) -> Result<PreparedFetch> {
        let at = self
            .fetches
            .iter()
            .position(|planned| planned.bytes == bytes)
            .expect("a fetch is one the read planned, taken once");
        let plan = self.fetches.remove(at);
        self.prepare_planned_fetch(plan)
    }

    fn prepare_planned_fetch(&mut self, plan: PlannedFetch) -> Result<PreparedFetch> {
        let mut has_landing = false;
        let blocks = (plan.first..)
            .zip(plan.blocks)
            .map(|(index, FetchBlockPlan { fate, claim })| {
                let output = self.lend_for_fetch(index, fate)?;
                let admission = match fate {
                    BlockFate::Asked(admit) | BlockFate::Widened(admit) => Some(admit),
                    BlockFate::Bypass | BlockFate::Dropped => None,
                };
                has_landing |= admission.is_some();
                Ok((admission, output, claim))
            })
            .collect::<Result<_>>()?;
        Ok(PreparedFetch {
            version: self.version,
            provisional: self.provisional.as_ref().filter(|_| has_landing).cloned(),
            bytes: plan.bytes,
            race: plan.race,
            late: plan.late,
            first: plan.first,
            blocks,
        })
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn planned_races(&self) -> Vec<(Range<u64>, u8, Option<Duration>)> {
        self.fetches
            .iter()
            .map(|f| (f.bytes.clone(), f.race.get(), f.late))
            .collect()
    }

    pub(in crate::cache) fn bytes(&self) -> Range<u64> {
        match &self.destination {
            ReadDestination::Deferred(asked) | ReadDestination::Ready { asked, .. } => {
                asked.clone()
            }
            ReadDestination::Output(output) => output.asked(),
        }
    }

    pub(in crate::cache) fn clear_fetches(&mut self) {
        self.fetches.clear();
    }

    #[cfg(all(test, any(unix, feature = "shuttle")))]
    pub(super) fn fetches(&self) -> Vec<Range<u64>> {
        self.fetches
            .iter()
            .map(|planned| planned.bytes.clone())
            .collect()
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) fn fail_output_allocation(&mut self) {
        self.destination = ReadDestination::Deferred(0..u64::MAX);
    }

    pub(super) fn output_mut(&mut self) -> Result<&mut ReadOutput> {
        if let ReadDestination::Deferred(asked) = &self.destination {
            let output = ReadOutput::new(asked.clone())?;
            self.destination = ReadDestination::Output(output);
        }
        match &mut self.destination {
            ReadDestination::Output(output) => Ok(output),
            ReadDestination::Deferred(_) => unreachable!("transitioned above"),
            ReadDestination::Ready { .. } => {
                unreachable!("a zero-copy single-block read has no other blocks to write")
            }
        }
    }

    fn lend_for_fetch(&mut self, index: u32, fate: BlockFate) -> Result<Option<FetchedOutput>> {
        match fate {
            BlockFate::Asked(_) | BlockFate::Bypass => {
                self.lend_for_block(self.version.block_range(index))
            }
            BlockFate::Widened(_) | BlockFate::Dropped => Ok(None),
        }
    }

    pub(super) fn lend_for_block(&mut self, block: Range<u64>) -> Result<Option<FetchedOutput>> {
        let output = self.output_mut()?;
        let Some(pages) = output.pages_over(block) else {
            return Ok(None);
        };
        let start = pages.start;
        let (pages, fill) = output.lend(pages)?;
        Ok(Some(FetchedOutput::new(pages, fill, start)))
    }

    /// `None` while a read from disk it started still writes them, as after one failed.
    pub(in crate::cache) fn into_bytes(self) -> Option<Bytes> {
        match self.destination {
            ReadDestination::Deferred(asked) => asked.is_empty().then(Bytes::new),
            ReadDestination::Ready { bytes, .. } => Some(bytes),
            ReadDestination::Output(output) => output.into_bytes(),
        }
    }

    #[cfg(unix)]
    pub(in crate::cache) fn filled_in_place(self) -> bool {
        match self.destination {
            ReadDestination::Output(output) => output.filled_in_place(),
            ReadDestination::Deferred(_) | ReadDestination::Ready { .. } => false,
        }
    }

    pub(super) fn place_memory_hit(
        &mut self,
        block: &PlannedBlock,
        reader: MemoryChunkReader<'_>,
    ) -> Result<()> {
        let wanted = block.window().bytes();
        let at = block.object_range().start + u64::from(wanted.start);
        let end = block.object_range().start + u64::from(wanted.end);
        let slice = wanted.start as usize..wanted.end as usize;
        let reader = if self.covers_deferred(at..end) {
            match reader.try_into_bytes(slice.clone()) {
                Ok(bytes) => {
                    self.destination = ReadDestination::Ready {
                        asked: at..end,
                        bytes,
                    };
                    return Ok(());
                }
                Err(reader) => reader,
            }
        } else {
            reader
        };
        self.output_mut()?.copy_in(at, &reader.bytes()[slice]);
        Ok(())
    }

    /// Copy small slices so callers cannot retain a large block outside the pin budget.
    pub(super) fn place_landed(&mut self, block: &PlannedBlock, chunk: Bytes) -> Result<()> {
        let wanted = block.window().bytes();
        let at = block.object_range().start + u64::from(wanted.start);
        let end = block.object_range().start + u64::from(wanted.end);
        let slice = wanted.start as usize..wanted.end as usize;
        let small_slice =
            slice.len() <= Self::SMALL_COLD_COPY_MAX && chunk.len() > Self::SMALL_COLD_COPY_MAX;
        if !small_slice && self.covers_deferred(at..end) {
            debug_assert!((chunk.as_ptr() as usize).is_multiple_of(crate::PAGE_SIZE));
            self.destination = ReadDestination::Ready {
                asked: at..end,
                bytes: chunk.slice(slice),
            };
            return Ok(());
        }
        self.output_mut()?.copy_in(at, &chunk[slice]);
        Ok(())
    }

    pub(super) fn place_from_chunk(&mut self, block: &PlannedBlock, chunk: &[u8]) -> Result<()> {
        let wanted = block.window().bytes();
        let at = block.object_range().start + u64::from(wanted.start);
        self.output_mut()?
            .copy_in(at, &chunk[wanted.start as usize..wanted.end as usize]);
        Ok(())
    }

    fn covers_deferred(&self, block_asked: Range<u64>) -> bool {
        matches!(&self.destination, ReadDestination::Deferred(asked) if *asked == block_asked)
    }
}

#[derive(Debug)]
struct PlannedFetch {
    bytes: Range<u64>,
    race: NonZeroU8,
    late: Option<Duration>,
    first: u32,
    blocks: Vec<FetchBlockPlan>,
}

impl PlannedFetch {
    fn new(
        version: &FileVersion,
        get: &PlannedGet,
        range: Range<u32>,
        blocks: Vec<FetchBlockPlan>,
    ) -> Self {
        Self {
            bytes: version.block_range(range.start).start..version.block_range(range.end - 1).end,
            race: get.race(),
            late: get.late_race(),
            first: range.start,
            blocks,
        }
    }

    fn bypass(first: u32, bytes: Range<u64>) -> Self {
        Self {
            bytes,
            race: NonZeroU8::MIN,
            late: None,
            first,
            blocks: vec![FetchBlockPlan::bypass()],
        }
    }
}

pub(super) struct PreparedFetch {
    pub(super) version: FileVersion,
    pub(super) provisional: Option<Arc<ProvisionalRead>>,
    pub(super) bytes: Range<u64>,
    pub(super) race: NonZeroU8,
    pub(super) late: Option<Duration>,
    pub(super) first: u32,
    pub(super) blocks: Vec<(Option<Admit>, Option<FetchedOutput>, Option<FetchClaim>)>,
}

#[derive(Debug)]
pub(super) struct FetchBlockPlan {
    fate: BlockFate,
    claim: Option<FetchClaim>,
}

impl FetchBlockPlan {
    pub(super) fn new(fate: BlockFate, claim: Option<FetchClaim>) -> Self {
        Self { fate, claim }
    }

    pub(super) fn dropped() -> Self {
        Self::new(BlockFate::Dropped, None)
    }

    fn bypass() -> Self {
        Self::new(BlockFate::Bypass, None)
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum BlockFate {
    Asked(Admit),
    Widened(Admit),
    Bypass,
    Dropped,
}
