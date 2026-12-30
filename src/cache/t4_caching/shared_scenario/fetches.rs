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
}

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
                    .max_by_key(|window| window.output)
            }
        }
    }
}

pub(super) struct ReadWindow<'a> {
    pub(super) read: &'a PendingRead,
    content: Content,
    output: u64,
    direct_from: u64,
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
        // Only listed reads and stream tails keep If-Match on a direct GET.
        // Cancellation already counts as a disruption, even if a disk worker
        // retains the heap output after EndRead.
        let canceled = matches!(read.request, ReadRequest::Canceled(_));
        let direct_from = if canceled {
            blocks.end
        } else if listed {
            blocks.start
        } else if first_end < range.end {
            first_end / BLOCK_SIZE_U64
        } else {
            blocks.end
        };
        let start = match read.allowance {
            Allowance::Uncached if !canceled => blocks.start,
            Allowance::Direct => direct_from,
            _ => blocks.end,
        };
        Self {
            read,
            content,
            direct_from,
            uncached: start..blocks.end,
            output: ReadOutput::padded_len(&(range.start..first_end)).unwrap(),
        }
    }

    pub(super) fn permits_get(&self, content: Content, block: u64) -> bool {
        self.content == content && self.uncached.contains(&block)
    }

    // At each start, count all earlier reservations that can still overlap it.
    pub(super) fn check_heap_output(&mut self, previous: &mut [Self]) {
        let Some(client) = self.read.client else {
            return;
        };
        let step = self.read.started;
        let overlaps = |r: &Self| r.read.client == Some(client) && r.read.through >= step;
        let in_use = previous
            .iter()
            .filter(|r| overlaps(r))
            .map(|r| r.output)
            .sum::<u64>();
        if in_use + self.output > Self::MAX_HEAP_OUTPUT_BYTES {
            self.allow_direct();
            for read in previous.iter_mut().filter(|r| overlaps(r)) {
                read.allow_direct();
            }
        }
    }

    fn allow_direct(&mut self) {
        self.uncached.start = self.uncached.start.min(self.direct_from);
    }
}
