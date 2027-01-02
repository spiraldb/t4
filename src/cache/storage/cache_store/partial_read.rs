use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;

use super::ProvisionalRead;
use super::ReadSpans;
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

pub(super) enum FetchedOutput {
    Single(FetchedPages),
    Many(Vec<FetchedPages>),
}

impl FetchedOutput {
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
        let parts = match self {
            Self::Single(part) => return part.copy_in(at, bytes),
            Self::Many(parts) => parts,
        };
        let first = parts.partition_point(|part| part.end() <= at);
        for part in &mut parts[first..] {
            if part.start >= at + bytes.len() as u64 {
                break;
            }
            part.copy_in(at, bytes);
        }
    }

    pub(super) fn finish(self) {
        match self {
            Self::Single(part) => part.fill.finish(),
            Self::Many(parts) => parts.into_iter().for_each(|part| part.fill.finish()),
        }
    }
}

pub(super) struct FetchedPages {
    pages: AlignedBuf,
    fill: OutputFill,
    start: u64,
}

impl FetchedPages {
    fn end(&self) -> u64 {
        self.start + self.pages.len() as u64
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "Both offsets fit in the input slice."
    )]
    fn copy_in(&mut self, at: u64, bytes: &[u8]) {
        let overlap = at.max(self.start)..(at + bytes.len() as u64).min(self.end());
        if !overlap.is_empty() {
            let from = (overlap.start - at) as usize;
            let to = (overlap.end - at) as usize;
            self.fill
                .copy_in(&mut self.pages, overlap.start, &bytes[from..to]);
        }
    }
}

#[derive(Debug)]
pub(super) enum ReadDestination {
    /// No output buffer allocated yet; allocates a `ReadOutput` on demand unless the entire read
    /// finishes zero-copy from a single resident memory chunk, landed block, or empty range.
    Deferred(Range<u64>),
    /// The span can share its source. Each caller range must also meet the source threshold.
    Ready {
        asked: Range<u64>,
        bytes: Bytes,
        copy_below: usize,
    },
    /// A caller-provided or lazily allocated page-aligned buffer.
    Output(ReadOutput),
}

#[derive(Debug)]
pub(in crate::cache) struct PartialRead {
    version: FileVersion,
    provisional: Option<Arc<ProvisionalRead>>,
    destinations: ReadSpans<ReadDestination>,
    zero_copy_min_bytes: usize,
    fetches: Vec<PlannedFetch>,
    /// Sorted block indices fetched via `Admit::Bypass` across all rounds of this read.
    bypassed: Vec<u32>,
}

impl PartialRead {
    const SMALL_COLD_COPY_MAX: usize = 64 * 1024;

    pub(super) fn deferred(
        version: FileVersion,
        asked: Range<u64>,
        zero_copy_min_bytes: usize,
    ) -> Self {
        Self::new(
            version,
            ReadSpans::Single(ReadDestination::Deferred(asked)),
            zero_copy_min_bytes,
        )
    }

    pub(super) fn new(
        version: FileVersion,
        destinations: ReadSpans<ReadDestination>,
        zero_copy_min_bytes: usize,
    ) -> Self {
        Self {
            version,
            provisional: None,
            destinations,
            zero_copy_min_bytes,
            fetches: Vec::new(),
            bypassed: Vec::new(),
        }
    }

    #[cfg(unix)]
    pub(super) fn supply_outputs(
        &mut self,
        mut output: impl FnMut(Range<u64>) -> Result<ReadOutput>,
    ) -> Result<()> {
        for destination in self.destinations.spans_mut() {
            let asked = destination.asked();
            let supplied = if asked.is_empty() {
                ReadOutput::new(asked.clone())?
            } else {
                output(asked.clone())?
            };
            if supplied.asked() != asked {
                return Err(crate::Error::InvalidArgument(
                    "output does not match the requested span",
                ));
            }
            *destination = ReadDestination::Output(supplied);
        }
        Ok(())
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
        for destination in self.destinations.overlapping(block.object_range()) {
            let bytes = destination.intersection(block);
            if let Some(last) = self
                .fetches
                .iter_mut()
                .rfind(|fetch| matches!(fetch.blocks[0].fate, BlockFate::Bypass))
                && last.bytes.end == bytes.start
            {
                last.bytes.end = bytes.end;
                if u64::from(last.first) + last.blocks.len() as u64 == u64::from(index) {
                    last.blocks.push(FetchBlockPlan::bypass());
                }
            } else {
                self.fetches.push(PlannedFetch::bypass(index, bytes));
            }
        }
    }

    pub(super) fn plan_gets(
        &mut self,
        plan: &ReadPlan,
        bounds: Range<u32>,
        run: &LocatedRun,
        mut plan_asked: impl FnMut(u32, NonZeroU8) -> Option<FetchBlockPlan>,
        mut plan_widened: impl FnMut(u32, NonZeroU8) -> FetchBlockPlan,
    ) {
        self.fetches.reserve(plan.gets().len());
        for get in plan.gets() {
            self.plan_get(get, bounds.clone(), run, &mut plan_asked, &mut plan_widened);
        }
    }

    /// A bypass reservation lasts across retries. Each piece keeps the original GET's race settings.
    #[expect(clippy::expect_used, reason = "A located run fits within one file.")]
    fn plan_get(
        &mut self,
        get: &PlannedGet,
        bounds: Range<u32>,
        run: &LocatedRun,
        plan_asked: &mut impl FnMut(u32, NonZeroU8) -> Option<FetchBlockPlan>,
        plan_widened: &mut impl FnMut(u32, NonZeroU8) -> FetchBlockPlan,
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
            let slots: Vec<_> = inside
                .clone()
                .map(|index| plan_asked(index, get.race()))
                .collect();
            let has_asked = slots
                .iter()
                .flatten()
                .any(|block| matches!(block.fate, BlockFate::Asked(_)));
            // Only a standalone policy GET that never had a target can survive without one.
            if !has_asked && (part != blocks || run.has_target(part.clone())) {
                continue;
            }
            let mut slots = slots.into_iter();
            let fetched = part
                .clone()
                .map(|index| {
                    if inside.contains(&index)
                        && let Some(block) = slots.next().flatten()
                    {
                        return block;
                    }
                    plan_widened(index, get.race())
                })
                .collect();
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
        let blocks = (plan.first..)
            .zip(plan.blocks)
            .map(|(index, FetchBlockPlan { fate, claim })| {
                let output = match fate {
                    BlockFate::Asked(_) | BlockFate::Bypass => {
                        let block = self.version.block_range(index);
                        // Two bypass GETs can share a block, but never a span.
                        let asked =
                            block.start.max(plan.bytes.start)..block.end.min(plan.bytes.end);
                        self.lend_for_block(block, asked)?
                    }
                    BlockFate::Widened(_) | BlockFate::Dropped => None,
                };
                Ok((fate, output, claim))
            })
            .collect::<Result<_>>()?;
        Ok(PreparedFetch {
            version: self.version,
            provisional: self.provisional.clone(),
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

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) fn bytes(&self) -> Range<u64> {
        let spans = self.destinations.spans();
        match (spans.first(), spans.last()) {
            (Some(first), Some(last)) => first.asked().start..last.asked().end,
            _ => 0..0,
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
        self.destinations = ReadSpans::Single(ReadDestination::Deferred(0..u64::MAX));
    }

    pub(super) fn lend_for_block(
        &mut self,
        block: Range<u64>,
        asked: Range<u64>,
    ) -> Result<Option<FetchedOutput>> {
        Ok(match self.destinations.overlapping(asked) {
            [] => None,
            [part] => Some(FetchedOutput::Single(part.lend(block)?)),
            parts => Some(FetchedOutput::Many(
                parts
                    .iter_mut()
                    .map(|part| part.lend(block.clone()))
                    .collect::<Result<_>>()?,
            )),
        })
    }

    /// A live or incomplete loan prevents the caller from taking the output.
    pub(in crate::cache) fn into_bytes(self) -> Option<Bytes> {
        let ReadSpans::Single(destination) = self.destinations else {
            return None;
        };
        destination.into_bytes()
    }

    pub(in crate::cache) fn into_ranges(self) -> Option<Vec<Bytes>> {
        let (mut spans, ranges) = match self.destinations {
            ReadSpans::Single(span) => return Some(vec![span.into_bytes()?]),
            ReadSpans::Batch { spans, ranges } => (spans, ranges),
        };
        // Finish each span in place. Several caller ranges can share its bytes.
        for span in &mut spans {
            if !matches!(span, ReadDestination::Ready { .. }) {
                let destination = std::mem::replace(span, ReadDestination::Deferred(0..0));
                *span = ReadDestination::Ready {
                    asked: destination.asked(),
                    bytes: destination.into_bytes()?,
                    copy_below: self.zero_copy_min_bytes,
                };
            }
        }
        Some(ReadSpans::batch_bytes(&spans, ranges, |span| match span {
            ReadDestination::Ready {
                asked,
                bytes,
                copy_below,
            } => (asked, bytes, *copy_below),
            _ => unreachable!("all destinations are ready"),
        }))
    }

    /// The owner sends only the canonical bytes, without page margins or gap bytes.
    #[cfg(unix)]
    pub(in crate::cache) fn into_span_bytes(self) -> Option<(usize, Vec<Bytes>)> {
        let ReadSpans::Batch { spans, .. } = self.destinations else {
            return None;
        };
        let mut total = 0usize;
        let mut bytes = Vec::with_capacity(spans.len());
        for span in spans {
            let span = span.into_bytes()?;
            total = total.checked_add(span.len())?;
            bytes.push(span);
        }
        Some((total, bytes))
    }

    #[cfg(unix)]
    pub(in crate::cache) fn filled_in_place(self) -> bool {
        let filled = |destination| match destination {
            ReadDestination::Output(output) => output.filled_in_place(),
            _ => false,
        };
        match self.destinations {
            ReadSpans::Single(destination) => filled(destination),
            ReadSpans::Batch { spans, .. } => spans.into_iter().all(filled),
        }
    }

    pub(super) fn windows(&mut self, block: &PlannedBlock) -> &mut [ReadDestination] {
        self.destinations.overlapping(block.object_range())
    }

    pub(super) fn place_memory_hit(
        &mut self,
        block: &PlannedBlock,
        reader: MemoryChunkReader<'_>,
    ) -> Result<()> {
        let min = self.zero_copy_min_bytes;
        let windows = self.windows(block);
        if let [part] = windows {
            if part.can_slice(block, min) {
                return match reader.try_into_bytes(part.window(block)) {
                    Ok(bytes) => {
                        *part = ReadDestination::Ready {
                            asked: part.asked(),
                            bytes,
                            copy_below: min,
                        };
                        Ok(())
                    }
                    Err(reader) => part.copy_window(block, reader.bytes()),
                };
            }
            return part.copy_window(block, reader.bytes());
        }
        // Convert the reader to one shared pin only if a complete span can use it.
        if windows.iter().any(|part| part.can_slice(block, min)) {
            let len = reader.bytes().len();
            match reader.try_into_bytes(0..len) {
                Ok(bytes) => return Self::place_slices(windows, block, bytes, min),
                Err(reader) => return Self::copy_windows(windows, block, reader.bytes()),
            }
        }
        Self::copy_windows(windows, block, reader.bytes())
    }

    pub(super) fn place_landed(&mut self, block: &PlannedBlock, chunk: Bytes) -> Result<()> {
        let mut min = self.zero_copy_min_bytes;
        if chunk.len() > Self::SMALL_COLD_COPY_MAX {
            min = min.max(Self::SMALL_COLD_COPY_MAX + 1);
        }
        debug_assert!((chunk.as_ptr() as usize).is_multiple_of(crate::PAGE_SIZE));
        Self::place_slices(self.windows(block), block, chunk, min)
    }

    fn place_slices(
        windows: &mut [ReadDestination],
        block: &PlannedBlock,
        chunk: Bytes,
        min: usize,
    ) -> Result<()> {
        for part in windows {
            if part.can_slice(block, min) {
                *part = ReadDestination::Ready {
                    asked: part.asked(),
                    bytes: chunk.slice(part.window(block)),
                    copy_below: min,
                };
            } else {
                part.copy_window(block, &chunk)?;
            }
        }
        Ok(())
    }

    pub(super) fn place_from_chunk(&mut self, block: &PlannedBlock, chunk: &[u8]) -> Result<()> {
        Self::copy_windows(self.windows(block), block, chunk)
    }

    fn copy_windows(
        windows: &mut [ReadDestination],
        block: &PlannedBlock,
        chunk: &[u8],
    ) -> Result<()> {
        for part in windows {
            part.copy_window(block, chunk)?;
        }
        Ok(())
    }
}

impl ReadSpans<ReadDestination> {
    fn overlapping(&mut self, bytes: Range<u64>) -> &mut [ReadDestination] {
        let spans = self.spans_mut();
        let first = spans.partition_point(|span| span.asked().end <= bytes.start);
        let count = spans[first..].partition_point(|span| span.asked().start < bytes.end);
        &mut spans[first..first + count]
    }
}

impl ReadDestination {
    pub(super) fn asked(&self) -> Range<u64> {
        match self {
            Self::Deferred(asked) | Self::Ready { asked, .. } => asked.clone(),
            Self::Output(output) => output.asked(),
        }
    }

    fn intersection(&self, block: &PlannedBlock) -> Range<u64> {
        let asked = self.asked();
        let bytes = block.object_range();
        asked.start.max(bytes.start)..asked.end.min(bytes.end)
    }

    fn window(&self, block: &PlannedBlock) -> Range<usize> {
        let wanted = block.within(self.asked()).window().bytes();
        wanted.start as usize..wanted.end as usize
    }

    fn can_slice(&self, block: &PlannedBlock, min: usize) -> bool {
        matches!(self, Self::Deferred(asked) if *asked == self.intersection(block) && asked.end - asked.start >= min as u64)
    }

    fn copy_window(&mut self, block: &PlannedBlock, chunk: &[u8]) -> Result<()> {
        let wanted = self.window(block);
        let at = block.object_range().start + wanted.start as u64;
        self.output_mut()?.copy_in(at, &chunk[wanted]);
        Ok(())
    }

    pub(super) fn output_mut(&mut self) -> Result<&mut ReadOutput> {
        if let Self::Deferred(asked) = self {
            *self = Self::Output(ReadOutput::new(asked.clone())?);
        }
        match self {
            Self::Output(output) => Ok(output),
            _ => unreachable!("a zero-copy span has no other blocks to write"),
        }
    }

    #[expect(clippy::expect_used, reason = "The span intersects the block.")]
    fn lend(&mut self, block: Range<u64>) -> Result<FetchedPages> {
        let output = self.output_mut()?;
        let pages = output
            .pages_over(block)
            .expect("the span intersects this block");
        let start = pages.start;
        let (pages, fill) = output.lend(pages)?;
        Ok(FetchedPages { pages, fill, start })
    }

    fn into_bytes(self) -> Option<Bytes> {
        match self {
            Self::Deferred(asked) => asked.is_empty().then(Bytes::new),
            Self::Ready { bytes, .. } => Some(bytes),
            Self::Output(output) => output.into_bytes(),
        }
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
    pub(super) blocks: Vec<(BlockFate, Option<FetchedOutput>, Option<FetchClaim>)>,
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
