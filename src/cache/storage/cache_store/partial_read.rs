use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;

use crate::cache::policy::{Admit, PlannedGet};
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::in_flight::FetchClaim;
use crate::cache::storage::index::{FileVersion, PlannedBlock};
use crate::cache::storage::memory::MemoryChunkReader;
use crate::io::error::Result;
use crate::io::sync::Arc;

use super::ProvisionalRead;
use super::located_run::LocatedRun;
use crate::cache::read_output::OutputFill;
use crate::io::aligned_buf::AlignedBuf;

pub(super) struct FetchedOutput {
    pages: AlignedBuf,
    fill: OutputFill,
    start: u64,
}

impl FetchedOutput {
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
        let from = PartialRead::offset(overlap.start - at);
        let len = PartialRead::offset(overlap.end - overlap.start);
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
    pub(super) version: FileVersion,
    pub(super) provisional: Option<Arc<ProvisionalRead>>,
    destination: ReadDestination,
    pub(super) fetches: Vec<PlannedFetch>,
    /// Sorted block indices fetched via `Admit::Bypass` across all rounds of this read.
    bypassed: Vec<u32>,
}

impl PartialRead {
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

    pub(super) fn note_bypassed(&mut self, index: u32) {
        if let Err(at) = self.bypassed.binary_search(&index) {
            self.bypassed.insert(at, index);
        }
    }

    /// A bypass reservation lasts across retries. Each piece keeps the original GET's race settings.
    pub(super) fn plan_get(
        &mut self,
        get: &PlannedGet,
        bounds: Range<u32>,
        run: &LocatedRun,
        mut plan_block: impl FnMut(u32) -> FetchBlockPlan,
    ) {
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
            // Keep standalone policy GETs. Discard a cut fragment if it lost all its targets.
            if part != blocks && !run.has_target(part.clone()) {
                continue;
            }
            let fetched = part.clone().map(&mut plan_block).collect();
            self.fetches
                .push(PlannedFetch::new(&self.version, get, part, fetched));
        }
    }

    pub(in crate::cache) fn bytes(&self) -> Range<u64> {
        match &self.destination {
            ReadDestination::Deferred(asked) | ReadDestination::Ready { asked, .. } => {
                asked.clone()
            }
            ReadDestination::Output(output) => output.asked(),
        }
    }

    #[cfg(all(test, feature = "shuttle"))]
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

    /// A landed block's `Bytes` starts at a page boundary, so slicing it preserves 4 KiB
    /// offset alignment without copying.
    pub(super) fn place_landed(&mut self, block: &PlannedBlock, chunk: Bytes) -> Result<()> {
        let wanted = block.window().bytes();
        let at = block.object_range().start + u64::from(wanted.start);
        let end = block.object_range().start + u64::from(wanted.end);
        let slice = wanted.start as usize..wanted.end as usize;
        if self.covers_deferred(at..end) {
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

    pub(super) fn offset(within_read: u64) -> usize {
        usize::try_from(within_read).expect("a read's bytes fit in memory")
    }
}

#[derive(Debug)]
pub(super) struct PlannedFetch {
    pub(super) bytes: Range<u64>,
    pub(super) race: NonZeroU8,
    pub(super) late: Option<Duration>,
    pub(super) first: u32,
    pub(super) blocks: Vec<FetchBlockPlan>,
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

    pub(super) fn bypass(first: u32, bytes: Range<u64>, block_count: usize) -> Self {
        Self {
            bytes,
            race: NonZeroU8::MIN,
            late: None,
            first,
            blocks: (0..block_count).map(|_| FetchBlockPlan::bypass()).collect(),
        }
    }
}

#[derive(Debug)]
pub(super) struct FetchBlockPlan {
    pub(super) fate: BlockFate,
    pub(super) claim: Option<FetchClaim>,
}

impl FetchBlockPlan {
    pub(super) fn new(fate: BlockFate, claim: Option<FetchClaim>) -> Self {
        Self { fate, claim }
    }

    pub(super) fn dropped() -> Self {
        Self::new(BlockFate::Dropped, None)
    }

    pub(super) fn bypass() -> Self {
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
