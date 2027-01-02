use std::ops::Range;
use std::time::Duration;

use object_store::GetRange;

use super::PinnedFile;
use super::ReadIntent;
use super::model::Content;
use super::model::Model;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::read_output::ReadOutput;

pub(super) enum ReadRequest {
    Path(Option<GetRange>, Option<ReadIntent>),
    Ranges(GetRange),
    Listed(Content, Range<u64>),
    Canceled(Option<GetRange>, Option<ReadIntent>),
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
    pub(super) process: (usize, usize),
    pub(super) was_client: bool,
    pub(super) allowance: Allowance,
    pub(super) held_region: bool,
    pub(super) can_fill: bool,
    pub(super) earliest_timeout: Option<Duration>,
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

    fn client(&self) -> Option<(usize, usize)> {
        self.was_client.then_some(self.process)
    }

    pub(super) fn on_client(&self, slot: Option<usize>) -> bool {
        self.was_client && slot.is_none_or(|s| s == self.process.0)
    }

    pub(super) fn resolve(&self, model: &Model) -> Option<ReadWindow<'_>> {
        let asked = match &self.request {
            ReadRequest::Conditional(content) => {
                return Some(ReadWindow::new(self, *content, 0..content.size()));
            }
            ReadRequest::Listed(content, range) => {
                return Some(ReadWindow::new(self, *content, range.clone()));
            }
            ReadRequest::Ranges(range) => Some(range),
            ReadRequest::Path(range, _) | ReadRequest::Canceled(range, _) => range.as_ref(),
        };
        // KnownFiles can retain a larger version since the client began.
        // StartRead reserves its output before a precondition retry.
        let from = self.client().map_or(self.started, |(_, built)| built);
        model
            .contents_during(self.file, from, self.through)
            .filter_map(|content| {
                let size = content.size();
                let range = asked.map_or(Ok(0..size), |r| r.as_range(size)).ok()?;
                Some(ReadWindow::new(self, content, range))
            })
            .max_by_key(|w| (w.output, w.total_output, w.output_spans, w.staged_blocks))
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
    uncached: Range<u64>,
}

impl<'a> ReadWindow<'a> {
    // Match ClientReads::MAX_HEAP_OUTPUT_BYTES per connection.
    const MAX_HEAP_OUTPUT_BYTES: u64 = 32 << 20;
    // Match T4Caching::WINDOW. Successive windows reuse the same output budget.
    const WINDOW: u64 = 32 * BLOCK_SIZE_U64;

    fn new(read: &'a PendingRead, content: Content, range: Range<u64>) -> Self {
        let blocks = range.start / BLOCK_SIZE_U64..range.end.div_ceil(BLOCK_SIZE_U64);
        let pinned = matches!(
            read.request,
            ReadRequest::Listed(..) | ReadRequest::Ranges(_)
        );
        let first_end = if pinned {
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
        // Only pinned reads and stream tails keep If-Match on a direct GET.
        // Cancellation already counts as a disruption, even if a disk worker
        // retains the heap output after EndRead.
        let canceled = matches!(read.request, ReadRequest::Canceled(..));
        let conditional = matches!(read.request, ReadRequest::Conditional(_));
        let direct_from = if conditional {
            blocks.end
        } else if pinned {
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

    pub(super) fn apply_bypass(&mut self, threshold: u64) {
        let intent = match &self.read.request {
            ReadRequest::Path(_, intent) | ReadRequest::Canceled(_, intent) => *intent,
            ReadRequest::Listed(_, range) => PinnedFile::intent(range.start),
            ReadRequest::Ranges(_) | ReadRequest::Conditional(_) => None,
        };
        if self.range.is_empty() || intent == Some(ReadIntent::Warm) {
            return;
        }
        if intent == Some(ReadIntent::Bypass) {
            self.uncached = self.blocks();
            return;
        }
        let len = self.range.end - self.range.start;
        let stream = matches!(
            self.read.request,
            ReadRequest::Path(..) | ReadRequest::Canceled(..)
        );
        if len < threshold || (stream && Self::WINDOW < threshold) {
            self.uncached = self.blocks();
        } else if stream {
            let tail = len % Self::WINDOW;
            if tail > 0 && tail < threshold {
                let first = (self.range.end - tail) / BLOCK_SIZE_U64;
                self.uncached.start = self.uncached.start.min(first);
            }
        }
    }

    pub(super) fn cached(&self, content: Content, block: u64) -> bool {
        self.content == content
            && matches!(self.allowance, Allowance::Cached)
            && self.read.can_fill
            && !self.range.is_empty()
            && self.blocks().contains(&block)
            && !self.uncached.contains(&block)
    }

    #[cfg(test)]
    pub(super) fn uncached(&self, block: u64) -> bool {
        self.uncached.contains(&block)
    }

    fn blocks(&self) -> Range<u64> {
        self.range.start / BLOCK_SIZE_U64..self.range.end.div_ceil(BLOCK_SIZE_U64)
    }

    fn can_time_out(&self, content: Content, now: Duration) -> bool {
        self.content == content
            && !self.range.is_empty()
            && self
                .read
                .earliest_timeout
                .is_some_and(|deadline| deadline <= now)
    }

    // GetQueue can chain adjacent GETs. Only the highest one sends the merged
    // request. Each lower reader can time out and retry once without a merge.
    pub(super) fn merge_timeout_retries(
        reads: &[Self],
        content: Content,
        block: u64,
        now: Duration,
        max_merge_blocks: u64,
    ) -> usize {
        if max_merge_blocks <= 1 {
            return 0;
        }
        let mut retries = 0;
        for window in reads {
            if !window.can_time_out(content, now) || !window.blocks().contains(&block) {
                continue;
            }
            let read = window.read;
            if reads.iter().any(|other| {
                let peer = other.read;
                let higher = other.blocks();
                !std::ptr::eq(read, peer)
                    && peer.process == read.process
                    && peer.started <= read.through
                    && read.started <= peer.through
                    && other.can_time_out(content, now)
                    && higher.end > block + 1
                    && higher.start < block + max_merge_blocks
            }) {
                retries += 1 + usize::from(window.is_shared_window_boundary(block));
            }
        }
        retries
    }

    // A timeout can replace one stalled claim per block in each read window.
    // The first reader cannot wait unless another read overlaps it.
    pub(super) fn timeout_retries(
        reads: &[Self],
        content: Content,
        block: u64,
        now: Duration,
    ) -> usize {
        let mut through = None;
        let mut retries = 0;
        for window in reads {
            let read = window.read;
            if !window.can_time_out(content, now) || !window.blocks().contains(&block) {
                continue;
            }
            if through.is_some_and(|end| end >= read.started) {
                retries += 1 + usize::from(window.is_shared_window_boundary(block));
            }
            through = Some(through.unwrap_or(0).max(read.through));
        }
        retries
    }

    pub(super) fn permitted_gets(&self, content: Content, block: u64) -> usize {
        if self.content != content {
            return 0;
        }
        // Two uncached windows can each fetch part of the block at their boundary.
        // Direct fallback skips the first window because its GET has no If-Match.
        let both_windows = self.is_shared_window_boundary(block)
            && (self.uncached.start < block
                || matches!(self.allowance, Allowance::Uncached)
                || (matches!(self.allowance, Allowance::Direct) && block > self.direct_from));
        // Cancellation already covers one GET per block.
        if matches!(self.read.request, ReadRequest::Canceled(..)) {
            return usize::from(both_windows);
        }
        if !self.uncached.contains(&block) {
            return 0;
        }
        1 + usize::from(matches!(self.read.request, ReadRequest::Path(..)) && both_windows)
    }

    pub(super) fn check_heap_output(&mut self, previous: &mut [Self], region: u64) {
        let Some(client) = self.read.client() else {
            return;
        };
        let step = self.read.started;
        let active = |r: &Self| r.read.client() == Some(client) && r.read.through >= step;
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
            .filter(|r| r.read.client() == Some(client))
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
            ReadRequest::Canceled(..) | ReadRequest::Conditional(_)
        ) {
            self.uncached.start = self.uncached.start.min(self.direct_from);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bypass_counts_each_uncached_window_at_block_boundaries() {
        // The window only needs an identity. Avoid a 64 MiB allocation for its extent.
        let content = Model::default().write(0, 1, Some(1)).unwrap().content();
        for request in [
            ReadRequest::Path(None, None),
            ReadRequest::Canceled(None, None),
        ] {
            let mut read = PendingRead {
                file: 0,
                request,
                started: 1,
                through: 1,
                process: (0, 0),
                was_client: false,
                allowance: Allowance::Cached,
                held_region: false,
                can_fill: true,
                earliest_timeout: None,
            };
            let mut empty = ReadWindow::new(&read, content, 10..10);
            empty.apply_bypass(8192);
            assert!(!empty.uncached(0));
            let end = 10 + 2 * ReadWindow::WINDOW;
            for tail in [0, 1, 8191, 8192] {
                let mut window = ReadWindow::new(&read, content, 10..end + tail);
                window.apply_bypass(8192);
                assert!(!window.uncached(63));
                assert_eq!(window.uncached(64), tail > 0 && tail < 8192);
            }
            let canceled = matches!(read.request, ReadRequest::Canceled(..));
            let intent = Some(ReadIntent::Bypass);
            read.request = if canceled {
                ReadRequest::Canceled(None, intent)
            } else {
                ReadRequest::Path(None, intent)
            };
            let mut window = ReadWindow::new(&read, content, 10..end + 1);
            window.apply_bypass(0);
            for block in 0..=64 {
                assert!(window.uncached(block));
                let overlap = usize::from(block == 32 || block == 64);
                assert_eq!(
                    window.permitted_gets(content, block),
                    usize::from(!canceled) + overlap
                );
            }
        }
    }
}
