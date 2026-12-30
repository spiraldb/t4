use std::ops::Range;

use object_store::GetRange;

use super::model::Content;
use super::model::Model;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::read_output::ReadOutput;

pub(super) enum ReadRequest {
    Path(Option<GetRange>),
    Listed(Content, Range<u64>),
    Canceled(Option<GetRange>),
    // A conditional GET has its own disruption. Only reserve its output here.
    Conditional(Content),
}

#[derive(Clone, Copy)]
pub(super) enum Allowance {
    Cached,
    Direct,
    Uncached,
}

pub(super) struct PendingRead {
    pub(super) file: usize,
    pub(super) request: ReadRequest,
    pub(super) started: usize,
    /// Last possible step, or usize::MAX until the next quiet step.
    pub(super) through: usize,
    pub(super) client: Option<(usize, usize)>,
    pub(super) allowance: Allowance,
    pub(super) held_region: bool,
}

impl PendingRead {
    pub(super) fn allow_uncached(&mut self) {
        self.allowance = Allowance::Uncached;
    }

    pub(super) fn allow_direct(&mut self) {
        if matches!(self.allowance, Allowance::Cached) {
            self.allowance = Allowance::Direct;
        }
    }

    pub(super) fn on_client(&self, slot: Option<usize>) -> bool {
        self.client
            .is_some_and(|(reader, _)| slot.is_none_or(|s| s == reader))
    }

    pub(super) fn resolve(&self, model: &Model) -> Option<ReadWindow<'_>> {
        match &self.request {
            ReadRequest::Conditional(content) => {
                Some(ReadWindow::new(self, *content, 0..content.size()))
            }
            ReadRequest::Listed(content, range) => {
                Some(ReadWindow::new(self, *content, range.clone()))
            }
            ReadRequest::Path(asked) | ReadRequest::Canceled(asked) => {
                // KnownFiles can retain a larger version since the client began.
                // StartRead reserves its output before a precondition retry.
                let from = self.client.map_or(self.started, |(_, built)| built);
                model
                    .contents_during(self.file, from, self.through)
                    .filter_map(|content| {
                        let size = content.size();
                        let range = asked
                            .as_ref()
                            .map_or(Ok(0..size), |r| r.as_range(size))
                            .ok()?;
                        Some(ReadWindow::new(self, content, range))
                    })
                    .max_by_key(|w| (w.output, w.total_output, w.output_spans, w.staged_blocks))
            }
        }
    }
}

pub(super) struct ReadWindow<'a> {
    pub(super) read: &'a PendingRead,
    content: Content,
    allowance: Allowance,
    output: u64,
    total_output: u64,
    output_spans: u64,
    direct_from: u64,
    range: Range<u64>,
    staged_blocks: u64,
    pub(super) uncached: Range<u64>,
}

impl<'a> ReadWindow<'a> {
    // Match ClientReads::MAX_HEAP_OUTPUT_BYTES per connection.
    const MAX_HEAP_OUTPUT_BYTES: u64 = 32 << 20;
    // Match T4Caching::WINDOW. Successive windows reuse the same output budget.
    const WINDOW: u64 = 32 * BLOCK_SIZE_U64;

    fn new(read: &'a PendingRead, content: Content, range: Range<u64>) -> Self {
        let blocks = range.start / BLOCK_SIZE_U64..range.end.div_ceil(BLOCK_SIZE_U64);
        let listed = matches!(read.request, ReadRequest::Listed(..));
        let first_end = if listed {
            range.end
        } else {
            range.end.min(range.start + Self::WINDOW)
        };
        // Heap reservations are sequential, but each window can still await Ended.
        let output = ReadOutput::padded_len(&(range.start..first_end)).unwrap();
        let mut total_output = output;
        let mut output_spans = u64::from(output > 0);
        let mut start = first_end;
        while start < range.end {
            let end = range.end.min(start + Self::WINDOW);
            total_output += ReadOutput::padded_len(&(start..end)).unwrap();
            output_spans += 1;
            start = end;
        }
        // Only listed reads and stream tails keep If-Match on a direct GET.
        // Cancellation already counts as a disruption, even if a disk worker
        // retains the heap output after EndRead.
        let canceled = matches!(read.request, ReadRequest::Canceled(_));
        let conditional = matches!(read.request, ReadRequest::Conditional(_));
        let direct_from = if conditional {
            blocks.end
        } else if listed {
            blocks.start
        } else if first_end < range.end {
            first_end / BLOCK_SIZE_U64
        } else {
            blocks.end
        };
        let start = match read.allowance {
            _ if canceled || conditional => blocks.end,
            Allowance::Uncached => blocks.start,
            Allowance::Direct => direct_from,
            _ => blocks.end,
        };
        Self {
            read,
            content,
            allowance: read.allowance,
            direct_from,
            uncached: start..blocks.end,
            output,
            total_output,
            output_spans,
            range,
            staged_blocks: blocks.end - blocks.start,
        }
    }

    fn is_shared_window_boundary(&self, block: u64) -> bool {
        let offset = self.range.start % BLOCK_SIZE_U64;
        let boundary = block * BLOCK_SIZE_U64 + offset;
        offset != 0
            && boundary > self.range.start
            && boundary < self.range.end
            && (boundary - self.range.start).is_multiple_of(Self::WINDOW)
    }

    pub(super) fn permitted_gets(&self, content: Content, block: u64) -> usize {
        if self.content != content {
            return 0;
        }
        let uncached = matches!(self.allowance, Allowance::Uncached);
        // Cancellation already covers one GET per block. Two windows can share a block.
        if matches!(self.read.request, ReadRequest::Canceled(_)) {
            let direct = matches!(self.allowance, Allowance::Direct);
            return usize::from(
                (uncached || (direct && block > self.direct_from))
                    && self.is_shared_window_boundary(block),
            );
        }
        if !self.uncached.contains(&block) {
            return 0;
        }
        // Direct fallback skips the first window because its GET has no If-Match.
        1 + usize::from(
            matches!(self.read.request, ReadRequest::Path(_))
                && (uncached || block > self.direct_from)
                && self.is_shared_window_boundary(block),
        )
    }

    pub(super) fn check_heap_output(&mut self, previous: &mut [Self], region: u64) {
        let Some(client) = self.read.client else {
            return;
        };
        let step = self.read.started;
        let active = |r: &Self| r.read.client == Some(client) && r.read.through >= step;
        let mut in_use = 0u64;
        let mut max_need = self.output;
        let mut bytes = 0u64;
        let mut holes = 1u64;
        let mut held = false;
        // LentSpans can await Ended even after a synchronous reply. Each block
        // can need a separate ClientFetch span. Each span adds at most one hole.
        for r in previous
            .iter()
            .chain(std::iter::once(&*self))
            .filter(|r| r.read.client == Some(client))
        {
            let staged = r.staged_blocks.saturating_mul(BLOCK_SIZE_U64);
            bytes = bytes.saturating_add(r.total_output).saturating_add(staged);
            holes = holes
                .saturating_add(r.output_spans)
                .saturating_add(r.staged_blocks);
            held |= r.read.held_region;
            // The owner drops the reply batch before it accepts the next StartRead.
            if r.read.through >= step {
                in_use = in_use.saturating_add(r.output);
                max_need = max_need.max(r.output);
            }
        }
        // At least one hole must fit even the largest active output.
        if !held && bytes.saturating_add(holes.saturating_mul(max_need)) <= region {
            return;
        }
        if in_use > Self::MAX_HEAP_OUTPUT_BYTES {
            self.allow_direct();
            // The scheduler can start any overlapping call last.
            for read in previous.iter_mut().filter(|r| active(r)) {
                read.allow_direct();
            }
        }
    }

    fn allow_direct(&mut self) {
        if matches!(self.allowance, Allowance::Cached) {
            self.allowance = Allowance::Direct;
        }
        if !matches!(
            self.read.request,
            ReadRequest::Canceled(_) | ReadRequest::Conditional(_)
        ) {
            self.uncached.start = self.uncached.start.min(self.direct_from);
        }
    }
}
