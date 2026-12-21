use std::alloc::{Layout, alloc, dealloc};
#[cfg(any(unix, test))]
use std::any::Any;
use std::num::NonZeroU32;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
#[cfg(verus_only)]
use vstd::prelude::*;

use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::{PAGE_SIZE, PAGE_SIZE_U64};

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LayoutError {
    StartExceedsEnd,
    OverflowsU64,
    TooLargeToAllocate,
}

impl From<LayoutError> for Error {
    fn from(err: LayoutError) -> Self {
        match err {
            LayoutError::StartExceedsEnd => Self::InvalidArgument("read range start exceeds end"),
            LayoutError::OverflowsU64 => Self::InvalidArgument("read range overflows u64"),
            LayoutError::TooLargeToAllocate => {
                Self::InvalidArgument("an output too large to allocate")
            }
        }
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LoanError {
    InvalidLength,
    OutsideOutputPages,
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CopyError {
    OverflowsU64,
    OutOfBounds { copy_end: u64 },
}

/// Verified page-rounded bounds and slice-offset arithmetic for [`ReadOutput`] and [`OutputFill`].
#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct OutputLayout {
    start: u64,
    end: u64,
    asked_start: u64,
    asked_end: u64,
    alloc_len: usize,
}

#[cfg_attr(verus_only, verus_verify)]
impl OutputLayout {
    #[cfg(verus_only)]
    verus_impl! {
        spec fn is_padded_bounds(asked_start: u64, asked_end: u64, start: u64, end: u64) -> bool {
            &&& start <= asked_start <= asked_end <= end
            &&& start % PAGE_SIZE_U64 == 0
            &&& end % PAGE_SIZE_U64 == 0
            &&& asked_start - start < PAGE_SIZE_U64
            &&& end >= start + PAGE_SIZE_U64
            &&& if asked_end == start {
                end == start + PAGE_SIZE_U64
            } else {
                &&& end - asked_end < PAGE_SIZE_U64
                &&& (asked_end % PAGE_SIZE_U64 == 0 ==> end == asked_end)
            }
        }

        spec fn padded_bounds_overflow_u64(asked_start: u64, asked_end: u64) -> bool {
            let start = asked_start - asked_start % PAGE_SIZE_U64;
            start + PAGE_SIZE_U64 > u64::MAX || asked_end + PAGE_SIZE_U64 - 1 > u64::MAX
        }

        #[verifier::type_invariant]
        spec fn wf(self) -> bool {
            &&& Self::is_padded_bounds(self.asked_start, self.asked_end, self.start, self.end)
            &&& self.end - self.start == self.alloc_len
        }

        proof fn lemma_page_mask(value: u64)
            ensures
                ((value & sub(PAGE_SIZE_U64, 1)) == 0) <==> (value % PAGE_SIZE_U64 == 0),
                (value & !sub(PAGE_SIZE_U64, 1)) == value - value % PAGE_SIZE_U64,
                (value & !sub(PAGE_SIZE_U64, 1)) % PAGE_SIZE_U64 == 0,
        {
            let mask = sub(PAGE_SIZE_U64, 1);
            assert((((value & mask) == 0) <==> (value % 4096u64 == 0))
                && (value & !mask) == sub(value, value % 4096u64)
                && (value & !mask) % 4096u64 == 0) by (bit_vector)
                requires
                    mask == 4095u64,
            ;
        }
    }

    #[cfg_attr(verus_only, verus_spec(aligned =>
        ensures
            aligned <==> value % PAGE_SIZE_U64 == 0,
    ))]
    fn is_page_aligned(value: u64) -> bool {
        #[cfg(verus_only)]
        proof! {
            Self::lemma_page_mask(value);
        }
        (value & (PAGE_SIZE_U64 - 1)) == 0
    }

    #[cfg_attr(verus_only, verus_spec(result =>
        ensures
            result == value - value % PAGE_SIZE_U64,
            result % PAGE_SIZE_U64 == 0,
    ))]
    fn align_down_page(value: u64) -> u64 {
        #[cfg(verus_only)]
        proof! {
            Self::lemma_page_mask(value);
        }
        value & !(PAGE_SIZE_U64 - 1)
    }

    #[cfg_attr(verus_only, verus_spec(result =>
        ensures
            match result {
                Some(aligned) => {
                    &&& aligned >= value
                    &&& aligned % PAGE_SIZE_U64 == 0
                    &&& aligned - value < PAGE_SIZE_U64
                    &&& (value % PAGE_SIZE_U64 == 0 ==> aligned == value)
                }
                None => value + PAGE_SIZE_U64 - 1 > u64::MAX,
            },
    ))]
    fn align_up_page(value: u64) -> Option<u64> {
        let sum = value.checked_add(PAGE_SIZE_U64 - 1)?;
        Some(Self::align_down_page(sum))
    }

    #[cfg_attr(verus_only, verus_spec(bounds =>
        ensures
            match bounds {
                Ok((start, end)) => {
                    &&& Self::is_padded_bounds(asked_start, asked_end, start, end)
                    &&& !Self::padded_bounds_overflow_u64(asked_start, asked_end)
                }
                Err(LayoutError::StartExceedsEnd) => asked_start > asked_end,
                Err(LayoutError::OverflowsU64) => {
                    &&& asked_start <= asked_end
                    &&& Self::padded_bounds_overflow_u64(asked_start, asked_end)
                }
                Err(LayoutError::TooLargeToAllocate) => false,
            },
    ))]
    fn padded_bounds(
        asked_start: u64,
        asked_end: u64,
    ) -> std::result::Result<(u64, u64), LayoutError> {
        if asked_start > asked_end {
            return Err(LayoutError::StartExceedsEnd);
        }
        let start = Self::align_down_page(asked_start);
        let Some(min_end) = start.checked_add(PAGE_SIZE_U64) else {
            return Err(LayoutError::OverflowsU64);
        };
        let Some(rounded_end) = Self::align_up_page(asked_end) else {
            return Err(LayoutError::OverflowsU64);
        };
        let end = rounded_end.max(min_end);
        #[cfg(verus_only)]
        proof! {
            if asked_end > start {
                assert(rounded_end / 4096 > start / 4096);
                assert(rounded_end >= min_end);
            }
        }
        Ok((start, end))
    }

    #[cfg_attr(verus_only, verus_spec(result =>
        ensures
            match result {
                Ok(layout) => {
                    &&& layout.wf()
                    &&& layout.asked_start == asked_start
                    &&& layout.asked_end == asked_end
                }
                Err(LayoutError::StartExceedsEnd) => asked_start > asked_end,
                Err(LayoutError::OverflowsU64) => {
                    &&& asked_start <= asked_end
                    &&& Self::padded_bounds_overflow_u64(asked_start, asked_end)
                }
                Err(LayoutError::TooLargeToAllocate) => {
                    &&& asked_start <= asked_end
                    &&& !Self::padded_bounds_overflow_u64(asked_start, asked_end)
                    &&& exists|start: u64, end: u64|
                        #[trigger] Self::is_padded_bounds(asked_start, asked_end, start, end)
                            && end - start > usize::MAX
                }
            },
    ))]
    fn for_asked(asked_start: u64, asked_end: u64) -> std::result::Result<Self, LayoutError> {
        let (start, end) = Self::padded_bounds(asked_start, asked_end)?;
        let Ok(alloc_len) = usize::try_from(end - start) else {
            return Err(LayoutError::TooLargeToAllocate);
        };
        Ok(Self {
            start,
            end,
            asked_start,
            asked_end,
            alloc_len,
        })
    }

    fn asked(self) -> Range<u64> {
        self.asked_start..self.asked_end
    }

    fn alloc_len(self) -> usize {
        self.alloc_len
    }

    #[cfg_attr(verus_only, verus_spec(pad =>
        ensures
            pad.0 == self.asked_start - self.start,
            pad.0 < PAGE_SIZE,
            pad.0 <= pad.1,
            pad.1 == self.asked_end - self.start,
            pad.2 == self.end - self.asked_end,
            pad.1 + pad.2 == self.alloc_len,
    ))]
    fn padding(self) -> (usize, usize, usize) {
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
        }
        (
            (self.asked_start - self.start) as usize,
            (self.asked_end - self.start) as usize,
            (self.end - self.asked_end) as usize,
        )
    }

    #[cfg_attr(verus_only, verus_spec(slice =>
        ensures
            slice.0 == self.asked_start - self.start,
            slice.1 == self.asked_end - self.asked_start,
            slice.0 + slice.1 <= self.alloc_len,
    ))]
    fn asked_slice(self) -> (usize, usize) {
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
        }
        let at = (self.asked_start - self.start) as usize;
        let len = (self.asked_end - self.asked_start) as usize;
        (at, len)
    }

    #[cfg_attr(verus_only, verus_spec(span =>
        requires
            window_start <= window_end,
            window_end - window_start <= usize::MAX,
        ensures
            match span {
                Ok((copy_end, offset)) => {
                    &&& copy_end == at + bytes_len
                    &&& window_start <= at
                    &&& copy_end <= window_end
                    &&& offset == at - window_start
                    &&& offset + bytes_len <= window_end - window_start
                }
                Err(CopyError::OverflowsU64) => at + bytes_len > u64::MAX,
                Err(CopyError::OutOfBounds { copy_end }) => {
                    &&& copy_end == at + bytes_len
                    &&& (at < window_start || copy_end > window_end)
                }
            },
    ))]
    fn checked_span_offset(
        window_start: u64,
        window_end: u64,
        at: u64,
        bytes_len: usize,
    ) -> std::result::Result<(u64, usize), CopyError> {
        let Ok(len_u64) = u64::try_from(bytes_len) else {
            return Err(CopyError::OverflowsU64);
        };
        let Some(copy_end) = at.checked_add(len_u64) else {
            return Err(CopyError::OverflowsU64);
        };
        if at < window_start || copy_end > window_end {
            return Err(CopyError::OutOfBounds { copy_end });
        }
        let offset = (at - window_start) as usize;
        Ok((copy_end, offset))
    }

    #[cfg_attr(verus_only, verus_spec(copy =>
        ensures
            match copy {
                Ok((copy_end, dst_offset)) => {
                    &&& copy_end == at + bytes_len
                    &&& self.start <= at
                    &&& copy_end <= self.end
                    &&& dst_offset == at - self.start
                    &&& dst_offset + bytes_len <= self.alloc_len
                }
                Err(CopyError::OverflowsU64) => at + bytes_len > u64::MAX,
                Err(CopyError::OutOfBounds { copy_end }) => {
                    &&& copy_end == at + bytes_len
                    &&& (at < self.start || copy_end > self.end)
                }
            },
    ))]
    fn checked_copy(
        self,
        at: u64,
        bytes_len: usize,
    ) -> std::result::Result<(u64, usize), CopyError> {
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
        }
        Self::checked_span_offset(self.start, self.end, at, bytes_len)
    }

    #[cfg_attr(verus_only, verus_spec(loan =>
        ensures
            match loan {
                Ok((offset, len)) => {
                    &&& pages_start < pages_end
                    &&& pages_start % PAGE_SIZE_U64 == 0
                    &&& pages_end % PAGE_SIZE_U64 == 0
                    &&& self.start <= pages_start
                    &&& pages_end <= self.end
                    &&& offset == pages_start - self.start
                    &&& len.get() == pages_end - pages_start
                    &&& offset + len.get() <= self.alloc_len
                }
                Err(LoanError::InvalidLength) => {
                    pages_start >= pages_end || pages_end - pages_start > u32::MAX
                }
                Err(LoanError::OutsideOutputPages) => {
                    &&& pages_start < pages_end
                    &&& pages_end - pages_start <= u32::MAX
                    &&& (pages_start % PAGE_SIZE_U64 != 0
                        || pages_end % PAGE_SIZE_U64 != 0
                        || pages_start < self.start
                        || pages_end > self.end)
                }
            },
    ))]
    fn checked_loan(
        self,
        pages_start: u64,
        pages_end: u64,
    ) -> std::result::Result<(usize, NonZeroU32), LoanError> {
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
        }
        let Some(span) = pages_end.checked_sub(pages_start) else {
            return Err(LoanError::InvalidLength);
        };
        let Ok(len) = u32::try_from(span) else {
            return Err(LoanError::InvalidLength);
        };
        let Some(len) = NonZeroU32::new(len) else {
            return Err(LoanError::InvalidLength);
        };
        if !Self::is_page_aligned(pages_start)
            || !Self::is_page_aligned(pages_end)
            || pages_start < self.start
            || pages_end > self.end
        {
            return Err(LoanError::OutsideOutputPages);
        }
        let offset = (pages_start - self.start) as usize;
        Ok((offset, len))
    }

    #[cfg_attr(verus_only, verus_spec(pages =>
        requires
            bytes_start % PAGE_SIZE_U64 == 0,
        ensures
            match pages {
                Some((p_start, p_end)) => {
                    &&& self.start <= p_start < p_end <= self.end
                    &&& p_start % PAGE_SIZE_U64 == 0
                    &&& p_end % PAGE_SIZE_U64 == 0
                    &&& p_start == vstd::math::max(bytes_start as int, self.start as int)
                    &&& p_end >= vstd::math::min(bytes_end as int, self.end as int)
                }
                None => {
                    ||| bytes_start >= self.end
                    ||| bytes_end <= self.start
                    ||| bytes_end <= bytes_start
                }
            },
    ))]
    fn pages_over(self, bytes_start: u64, bytes_end: u64) -> Option<(u64, u64)> {
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
        }
        let start = bytes_start.max(self.start);
        let rounded_end = match Self::align_up_page(bytes_end) {
            Some(aligned) => aligned,
            None => self.end,
        };
        let end = rounded_end.min(self.end);
        if start < end {
            Some((start, end))
        } else {
            None
        }
    }
}

/// Disjoint, sorted, coalesced non-empty byte ranges.
#[derive(Debug, Default)]
struct WrittenRanges {
    ranges: Vec<Range<u64>>,
}

impl WrittenRanges {
    fn add_checked_non_overlapping(&mut self, range: Range<u64>) {
        if range.is_empty() {
            return;
        }
        // Fast path: sequential or forward writes append in O(1).
        match self.ranges.last_mut() {
            None => {
                self.ranges.push(range);
                return;
            }
            Some(last) if last.end == range.start => {
                last.end = range.end;
                return;
            }
            Some(last) if last.end < range.start => {
                self.ranges.push(range);
                return;
            }
            Some(_) => {}
        }

        let pos = self
            .ranges
            .partition_point(|existing| existing.start < range.start);
        let merge_prev = if let Some(prev) = pos.checked_sub(1).and_then(|i| self.ranges.get(i)) {
            assert!(
                prev.end <= range.start,
                "{range:?} overlaps a write before it"
            );
            prev.end == range.start
        } else {
            false
        };
        let merge_next = if let Some(next) = self.ranges.get(pos) {
            assert!(
                range.end <= next.start,
                "{range:?} overlaps a write before it"
            );
            range.end == next.start
        } else {
            false
        };

        match (merge_prev, merge_next) {
            (true, true) => {
                let next_end = self.ranges.remove(pos).end;
                self.ranges[pos - 1].end = next_end;
            }
            (true, false) => self.ranges[pos - 1].end = range.end,
            (false, true) => self.ranges[pos].start = range.start,
            (false, false) => self.ranges.insert(pos, range),
        }
    }

    /// Because `self.ranges` coalesces adjacent intervals, `range` is 100% covered iff it
    /// is empty or contained within a single coalesced interval.
    fn covers(&self, range: &Range<u64>) -> bool {
        range.is_empty()
            || self
                .ranges
                .iter()
                .any(|written| written.start <= range.start && range.end <= written.end)
    }
}

/// Page-aligned to the file's pages, so a direct read from a disk chunk
/// lands in place.
#[derive(Debug)]
pub(super) struct ReadOutput {
    memory: Arc<OutputMemory>,
    layout: OutputLayout,
    padding_zeroed: bool,
    /// Disjoint byte ranges covered by `copy_in`, `new_zeroed_padding`, or `lend`.
    written: WrittenRanges,
}

impl ReadOutput {
    pub(super) fn new(asked: Range<u64>) -> Result<Self> {
        let layout = OutputLayout::for_asked(asked.start, asked.end)?;
        let memory = OutputMemory::new(layout.alloc_len())?;
        Ok(Self::over_memory(layout, memory))
    }

    /// Allocates page-rounded output and zeroes its head and tail padding, for direct writes
    /// that flush whole pages to disk (`LandedBlock`).
    pub(super) fn new_zeroed_padding(asked: Range<u64>) -> Result<Self> {
        let layout = OutputLayout::for_asked(asked.start, asked.end)?;
        let memory = OutputMemory::new(layout.alloc_len())?;
        let (head_len, tail_offset, tail_len) = layout.padding();
        // SAFETY: `padding` proves `head_len <= tail_offset` and `tail_offset + tail_len == alloc_len`;
        // nothing else holds `memory` yet.
        unsafe {
            let base = memory.ptr.as_ptr();
            base.write_bytes(0, head_len);
            base.add(tail_offset).write_bytes(0, tail_len);
        }
        let mut output = Self::over_memory(layout, memory);
        output.padding_zeroed = true;
        Ok(output)
    }

    /// # Safety
    ///
    /// `memory` is page-aligned, valid for `len` bytes while `keeper` lives,
    /// and touched by nothing else of this process meanwhile.
    #[cfg(any(unix, test))]
    pub(super) unsafe fn over(
        asked: Range<u64>,
        memory: NonNull<u8>,
        len: usize,
        keeper: Box<dyn Any + Send + Sync>,
    ) -> Result<Self> {
        let layout = match OutputLayout::for_asked(asked.start, asked.end) {
            Ok(layout) if len >= layout.alloc_len() => layout,
            Ok(_) | Err(LayoutError::TooLargeToAllocate) => {
                return Err(Error::InvalidArgument(
                    "an output's memory is shorter than its bytes",
                ));
            }
            Err(err) => return Err(err.into()),
        };
        let memory = OutputMemory {
            ptr: memory,
            len,
            place: OutputPlace::Kept { _keeper: keeper },
            incomplete: AtomicBool::new(false),
        };
        Ok(Self::over_memory(layout, memory))
    }

    pub(super) fn padded_len(asked: &Range<u64>) -> Result<u64> {
        let (start, end) = OutputLayout::padded_bounds(asked.start, asked.end)?;
        Ok(end - start)
    }

    fn over_memory(layout: OutputLayout, memory: OutputMemory) -> Self {
        Self {
            memory: Arc::new(memory),
            layout,
            padding_zeroed: false,
            written: WrittenRanges::default(),
        }
    }

    pub(super) fn lend(&mut self, pages: Range<u64>) -> Result<(AlignedBuf, OutputFill)> {
        let (offset, len) = match self.layout.checked_loan(pages.start, pages.end) {
            Ok(loan) => loan,
            Err(LoanError::InvalidLength) => {
                return Err(Error::InvalidArgument("a read fills a page or more"));
            }
            Err(LoanError::OutsideOutputPages) => {
                panic!("{pages:?} are whole pages within the output");
            }
        };
        self.written.add_checked_non_overlapping(pages.clone());
        // SAFETY: `checked_loan` proves `pages` are page-aligned with `offset + len <= alloc_len`,
        // and `written` ensures no other write touches this range.
        let buffer = unsafe {
            let at = self.memory.ptr.add(offset);
            AlignedBuf::lent(at, len, Arc::clone(&self.memory) as _)
        };
        let asked = self.layout.asked();
        let required = pages.start.max(asked.start)..pages.end.min(asked.end);
        let fill = OutputFill {
            memory: Some(Arc::clone(&self.memory)),
            pages,
            required,
            offset,
            filled: 0..0,
        };
        Ok((buffer, fill))
    }

    /// Faulted in on the reading task: a direct read pins its pages on the one I/O worker,
    /// and zeroing every read's fresh pages there caps the disk tier
    /// (`doc/04-multi-device.md`, "Measured"). A copy faults in its own.
    ///
    /// On slice-based backends (`blocking` / `simulated`), the lent pages are also zeroed here
    /// before being passed as `&mut [u8]`.
    pub(super) fn lend_to_disk_read(
        &mut self,
        pages: Range<u64>,
    ) -> Result<(AlignedBuf, OutputFill)> {
        let (lent, fill) = self.lend(pages)?;
        self.memory.prepare_for_disk_read(fill.offset, lent.len());
        Ok((lent, fill))
    }

    pub(super) fn pages_over(&self, bytes: Range<u64>) -> Option<Range<u64>> {
        assert!(
            OutputLayout::is_page_aligned(bytes.start),
            "{bytes:?} start on a page"
        );
        self.layout
            .pages_over(bytes.start, bytes.end)
            .map(|(start, end)| start..end)
    }

    pub(super) fn copy_in(&mut self, at: u64, bytes: &[u8]) {
        let (end, dst_offset) = match self.layout.checked_copy(at, bytes.len()) {
            Ok(copy) => copy,
            Err(CopyError::OverflowsU64) => panic!("copy_in range overflows u64"),
            Err(CopyError::OutOfBounds { copy_end }) => {
                panic!("{at}..{copy_end} lie within the output");
            }
        };
        self.written.add_checked_non_overlapping(at..end);
        // SAFETY: `checked_copy` proves `dst_offset + bytes.len() <= alloc_len`, and
        // `written` ensures no other write touches this range.
        unsafe {
            let to = self.memory.ptr.add(dst_offset);
            to.as_ptr()
                .copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
        }
    }

    #[cfg(any(unix, test))]
    pub(super) fn filled_in_place(self) -> bool {
        self.take_filled().is_some()
    }

    pub(super) fn into_bytes(self) -> Option<Bytes> {
        let (memory, at, len) = self.take_filled()?;
        if len == 0 {
            return Some(Bytes::new());
        }
        Some(Bytes::from_owner(FilledOutput { memory, at, len }))
    }

    /// Returns the full page-rounded `Bytes` (length `padded_len`), keeping provenance over
    /// the zeroed tail padding for whole-page direct disk writes (`LandedBlock`).
    pub(super) fn into_padded_bytes(self) -> Option<Bytes> {
        assert!(
            self.padding_zeroed,
            "into_padded_bytes requires zeroed padding"
        );
        let (memory, _, _) = self.take_filled()?;
        Some(Bytes::from_owner(PaddedFilledOutput(memory)))
    }

    fn take_filled(self) -> Option<(OutputMemory, usize, usize)> {
        let asked = self.asked();
        let mut memory = Arc::try_unwrap(self.memory).ok()?;
        if *memory.incomplete.get_mut() || !self.written.covers(&asked) {
            return None;
        }
        let (at, len) = self.layout.asked_slice();
        Some((memory, at, len))
    }

    pub(super) fn asked(&self) -> Range<u64> {
        self.layout.asked()
    }
}

/// Tracks contiguous initialization of a lent `AlignedBuf`; dropping without covering `required`
/// via `finish` or calling `assume_filled` marks the output incomplete.
#[derive(Debug)]
pub(super) struct OutputFill {
    memory: Option<Arc<OutputMemory>>,
    pages: Range<u64>,
    required: Range<u64>,
    offset: usize,
    filled: Range<u64>,
}

impl OutputFill {
    pub(super) fn copy_in(&mut self, buf: &mut AlignedBuf, at: u64, bytes: &[u8]) {
        let memory = self
            .memory
            .as_ref()
            .expect("OutputFill::copy_in called after finish");
        // `checked_loan` validated `self.pages.start < self.pages.end` and
        // `self.pages.end - self.pages.start <= alloc_len <= usize::MAX` when lent.
        let (end, buf_offset) = match OutputLayout::checked_span_offset(
            self.pages.start,
            self.pages.end,
            at,
            bytes.len(),
        ) {
            Ok(copy) => copy,
            Err(CopyError::OverflowsU64) => {
                panic!("OutputFill::copy_in range overflows u64");
            }
            Err(CopyError::OutOfBounds { copy_end }) => {
                panic!("{at}..{copy_end} lies within lent pages {:?}", self.pages);
            }
        };
        assert_eq!(
            buf.len() as u64,
            self.pages.end - self.pages.start,
            "lent buffer length must match OutputFill pages"
        );
        // SAFETY: `self.offset` was validated inside `memory` when this fill was lent.
        let expected_ptr = unsafe { memory.ptr.add(self.offset).as_ptr() };
        assert!(
            std::ptr::eq(buf.as_ptr(), expected_ptr),
            "OutputFill::copy_in must receive the AlignedBuf lent with this OutputFill"
        );
        if !bytes.is_empty() {
            assert!(
                self.filled.is_empty() || self.filled.end == at,
                "{at}..{end} must append contiguously to {:?}",
                self.filled
            );
            self.filled = if self.filled.is_empty() {
                at..end
            } else {
                self.filled.start..end
            };
            buf.copy_in(buf_offset, bytes);
        }
    }

    pub(super) fn finish(mut self) {
        if self.required.is_empty()
            || (!self.filled.is_empty()
                && self.filled.start <= self.required.start
                && self.required.end <= self.filled.end)
        {
            self.memory = None;
        }
    }

    /// Marks the entire lent page range (`self.pages`) as initialized and finishes the fill.
    ///
    /// # Safety
    ///
    /// Every byte of the lent `AlignedBuf` (`self.pages`) must have been initialized.
    pub(super) unsafe fn assume_filled(mut self) {
        self.memory = None;
    }
}

impl Drop for OutputFill {
    fn drop(&mut self) {
        if let Some(memory) = self.memory.take() {
            memory.incomplete.store(true, Ordering::Release);
        }
    }
}

#[derive(Debug)]
struct OutputMemory {
    ptr: NonNull<u8>,
    len: usize,
    place: OutputPlace,
    incomplete: AtomicBool,
}

enum OutputPlace {
    Allocated(Layout),
    #[cfg(any(unix, test))]
    Kept {
        _keeper: Box<dyn Any + Send + Sync>,
    },
}

impl std::fmt::Debug for OutputPlace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Allocated(layout) => f.debug_tuple("Allocated").field(layout).finish(),
            #[cfg(any(unix, test))]
            Self::Kept { .. } => f.debug_struct("Kept").finish_non_exhaustive(),
        }
    }
}

// SAFETY: writes are to disjoint ranges, and reads come after every write (`into_bytes`).
unsafe impl Send for OutputMemory {}
unsafe impl Sync for OutputMemory {}

impl OutputMemory {
    fn new(len: usize) -> Result<Self> {
        let layout = Layout::from_size_align(len, PAGE_SIZE)
            .map_err(|_| Error::InvalidArgument("an output too large to allocate"))?;
        // SAFETY: the layout is a page or more, never empty.
        let ptr = NonNull::new(unsafe { alloc(layout) }).ok_or_else(|| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                "output allocation failed",
            ))
        })?;
        Ok(Self {
            ptr,
            len,
            place: OutputPlace::Allocated(layout),
            incomplete: AtomicBool::new(false),
        })
    }

    fn prepare_for_disk_read(&self, at: usize, len: usize) {
        #[cfg(all(
            feature = "io-uring",
            target_os = "linux",
            not(all(feature = "shuttle", any(test, t4_simulated)))
        ))]
        // SAFETY: the output's own pages; populating them changes none of their bytes.
        unsafe {
            libc::madvise(
                self.ptr.add(at).as_ptr().cast(),
                len,
                libc::MADV_POPULATE_WRITE,
            );
        }
        #[cfg(not(all(
            feature = "io-uring",
            target_os = "linux",
            not(all(feature = "shuttle", any(test, t4_simulated)))
        )))]
        // SAFETY: `at..at + len` lies within this allocation and belongs exclusively to the
        // just-lent disk read (`claimed`); zeroing initializes it before slice-based
        // backends (`blocking` / `simulated`) form `&mut [u8]`.
        unsafe {
            self.ptr.add(at).as_ptr().write_bytes(0, len);
        }
    }
}

impl Drop for OutputMemory {
    fn drop(&mut self) {
        match self.place {
            // SAFETY: allocated with this layout, and freed once, here.
            OutputPlace::Allocated(layout) => unsafe { dealloc(self.ptr.as_ptr(), layout) },
            #[cfg(any(unix, test))]
            OutputPlace::Kept { .. } => {}
        }
    }
}

struct FilledOutput {
    memory: OutputMemory,
    at: usize,
    len: usize,
}

impl AsRef<[u8]> for FilledOutput {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: `at..at + len` lies within the allocation, every byte in it was written,
        // and no lent buffer is left to write more (`into_bytes`).
        unsafe { std::slice::from_raw_parts(self.memory.ptr.add(self.at).as_ptr(), self.len) }
    }
}

struct PaddedFilledOutput(OutputMemory);

impl AsRef<[u8]> for PaddedFilledOutput {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: every byte in the allocation is written or zeroed (`new_zeroed_padding`),
        // and no lent buffer is left to write more (`into_padded_bytes`).
        unsafe { std::slice::from_raw_parts(self.0.ptr.as_ptr(), self.0.len) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE: u64 = PAGE_SIZE_U64;

    #[test]
    fn copies_and_lent_reads_land_where_their_bytes_go() {
        let mut output = ReadOutput::new(100..3 * PAGE + 50).unwrap();
        output.copy_in(100, &[1; PAGE as usize - 100]);
        let (mut lent, fill) = output.lend_to_disk_read(PAGE..3 * PAGE).unwrap();
        // SAFETY: the lent pages are this test's to write, as a read would.
        unsafe { lent.as_mut_ptr().write_bytes(2, 2 * PAGE as usize) };
        // SAFETY: all lent pages were written above.
        unsafe { fill.assume_filled() };
        drop(lent);
        output.copy_in(3 * PAGE, &[3; 50]);
        let bytes = output.into_bytes().unwrap();
        let mut expected = vec![1; PAGE as usize - 100];
        expected.extend(vec![2; 2 * PAGE as usize]);
        expected.extend(vec![3; 50]);
        assert_eq!(bytes, expected);
    }

    #[test]
    fn finishing_lent_fill_without_writing_rejects_uninitialized_output() {
        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        fill.finish();
        drop(lent);
        assert!(output.into_bytes().is_none());

        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        fill.finish();
        drop(lent);
        assert!(!output.filled_in_place());

        let mut output = ReadOutput::new_zeroed_padding(0..100).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        fill.finish();
        drop(lent);
        assert!(output.into_padded_bytes().is_none());

        let mut partial = ReadOutput::new(0..PAGE).unwrap();
        let (mut lent, mut fill) = partial.lend(0..PAGE).unwrap();
        fill.copy_in(&mut lent, 0, &[4; 100]);
        fill.finish();
        drop(lent);
        assert!(partial.into_bytes().is_none());

        let mut exact = ReadOutput::new(10..110).unwrap();
        let (mut lent, mut fill) = exact.lend(0..PAGE).unwrap();
        fill.copy_in(&mut lent, 10, &[9; 100]);
        fill.finish();
        drop(lent);
        assert_eq!(exact.into_bytes().unwrap(), vec![9; 100]);
    }

    #[test]
    fn a_lent_buffer_still_out_keeps_the_bytes() {
        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        assert!(output.into_bytes().is_none(), "a read may still write them");
        drop((lent, fill));
    }

    #[test]
    fn an_unfinished_lent_fill_poisons_the_output() {
        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        drop((lent, fill));
        assert!(output.into_bytes().is_none());

        let mut output = ReadOutput::new(0..PAGE).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        drop((lent, fill));
        assert!(!output.filled_in_place());

        let mut output = ReadOutput::new_zeroed_padding(0..100).unwrap();
        let (lent, fill) = output.lend(0..PAGE).unwrap();
        drop((lent, fill));
        assert!(output.into_padded_bytes().is_none());
    }

    #[test]
    fn an_output_over_kept_memory_drops_its_keeper_last() {
        struct Keeper {
            _memory: OutputMemory,
            dropped: std::sync::mpsc::Sender<()>,
        }
        impl Drop for Keeper {
            fn drop(&mut self) {
                let _ = self.dropped.send(());
            }
        }
        let memory = OutputMemory::new(2 * PAGE as usize).unwrap();
        let ptr = memory.ptr;
        let (dropped, keeper_gone) = std::sync::mpsc::channel();
        let keeper = Box::new(Keeper {
            _memory: memory,
            dropped,
        });
        // SAFETY: the keeper holds the two pages, page-aligned, and nothing else touches them.
        let output = unsafe { ReadOutput::over(0..2 * PAGE, ptr, 2 * PAGE as usize, keeper) };
        let mut output = output.unwrap();
        output.copy_in(0, &[1; PAGE as usize]);
        let (lent, fill) = output.lend(PAGE..2 * PAGE).unwrap();
        drop(output);
        assert!(keeper_gone.try_recv().is_err(), "the lent buffer holds it");
        drop((lent, fill));
        assert!(keeper_gone.try_recv().is_ok());

        let short = OutputMemory::new(PAGE as usize).unwrap();
        let ptr = short.ptr;
        // SAFETY: as above, a page.
        let refused = unsafe { ReadOutput::over(0..2 * PAGE, ptr, PAGE as usize, Box::new(short)) };
        assert!(refused.is_err(), "a page holds no two");
    }

    #[test]
    fn an_empty_read_takes_no_bytes() {
        let output = ReadOutput::new(5..5).unwrap();
        assert_eq!(output.into_bytes().unwrap(), Bytes::new());
    }

    #[test]
    fn into_bytes_preserves_page_offset_alignment_without_padding_zeroing() {
        let mut output = ReadOutput::new(137..PAGE + 29).unwrap();
        let data: Vec<u8> = (0..(PAGE + 29 - 137) as usize)
            .map(|i| (i % 251) as u8)
            .collect();
        output.copy_in(137, &data);
        let bytes = output.into_bytes().unwrap();
        assert_eq!(bytes, data);
        assert_eq!(bytes.as_ptr() as u64 % PAGE, 137 % PAGE);
    }

    #[test]
    fn zeroed_padding_output_zeroes_tail_and_returns_full_padded_pages() {
        let mut output = ReadOutput::new_zeroed_padding(0..100).unwrap();
        output.copy_in(0, &[7; 100]);
        let full_page = output.into_padded_bytes().unwrap();
        assert_eq!(full_page.len(), PAGE as usize);
        assert_eq!(full_page.as_ptr() as u64 % PAGE, 0);
        assert_eq!(&full_page[..100], &[7; 100]);
        assert!(full_page[100..].iter().all(|&byte| byte == 0));
    }

    #[test]
    #[should_panic(expected = "overlaps a write before it")]
    fn overlapping_writes_are_refused() {
        let mut output = ReadOutput::new(0..2 * PAGE).unwrap();
        let (_lent, _fill) = output.lend(0..PAGE).unwrap();
        output.copy_in(PAGE - 1, &[0; 2]);
    }

    #[test]
    #[should_panic(expected = "overlaps a write before it")]
    fn overlapping_higher_offset_write_is_refused() {
        let mut output = ReadOutput::new(0..2 * PAGE).unwrap();
        let (_lent, _fill) = output.lend(PAGE..2 * PAGE).unwrap();
        output.copy_in(PAGE - 1, &[0; 2]);
    }

    #[test]
    fn ranges_near_u64_max_are_checked_without_overflow() {
        let top_page_boundary = u64::MAX - (PAGE - 1);

        for invalid in [
            (u64::MAX - 8191)..(u64::MAX - 10),
            (u64::MAX - 100)..u64::MAX,
            top_page_boundary..top_page_boundary,
            top_page_boundary..u64::MAX,
            Range {
                start: 100,
                end: 50,
            },
        ] {
            assert!(
                matches!(
                    ReadOutput::padded_len(&invalid),
                    Err(Error::InvalidArgument(_))
                ),
                "expected InvalidArgument for {invalid:?}"
            );
            assert!(
                matches!(
                    ReadOutput::new(invalid.clone()),
                    Err(Error::InvalidArgument(_))
                ),
                "expected ReadOutput::new Err for {invalid:?}"
            );
        }

        // Highest representable single-page range ends at `top_page_boundary`.
        let high_asked = (top_page_boundary - PAGE + 13)..(top_page_boundary - 7);
        assert_eq!(ReadOutput::padded_len(&high_asked).unwrap(), PAGE);
        let mut output = ReadOutput::new(high_asked.clone()).unwrap();
        let payload = vec![0xAB; (high_asked.end - high_asked.start) as usize];
        output.copy_in(high_asked.start, &payload);
        assert_eq!(output.into_bytes().unwrap(), payload);
    }

    #[test]
    fn pages_over_near_u64_max_does_not_overflow() {
        let top_end = u64::MAX - (PAGE - 1);
        let top_start = top_end - 2 * PAGE;
        let output = ReadOutput::new((top_start + 5)..(top_end - 3)).unwrap();

        assert_eq!(
            output.pages_over(top_start..u64::MAX),
            Some(top_start..top_end)
        );
        assert_eq!(
            output.pages_over((top_start + PAGE)..(u64::MAX - 10)),
            Some((top_start + PAGE)..top_end)
        );
        assert_eq!(output.pages_over(top_end..u64::MAX), None);
        assert_eq!(output.pages_over(top_start..top_start), None);
    }

    #[test]
    fn incomplete_fills_are_rejected_in_all_builds() {
        assert!(ReadOutput::new(0..100).unwrap().into_bytes().is_none());
        assert!(!ReadOutput::new(0..100).unwrap().filled_in_place());
        assert!(
            ReadOutput::new_zeroed_padding(0..100)
                .unwrap()
                .into_padded_bytes()
                .is_none()
        );

        // Missing head byte.
        let mut missing_head = ReadOutput::new(10..100).unwrap();
        missing_head.copy_in(11, &[1; 89]);
        assert!(missing_head.into_bytes().is_none());

        // Missing tail byte.
        let mut missing_tail = ReadOutput::new(10..100).unwrap();
        missing_tail.copy_in(10, &[2; 89]);
        assert!(missing_tail.into_bytes().is_none());

        // Missing interior byte.
        let mut missing_middle = ReadOutput::new(0..200).unwrap();
        missing_middle.copy_in(0, &[3; 100]);
        missing_middle.copy_in(101, &[4; 99]);
        assert!(missing_middle.into_bytes().is_none());

        // Bridging an interior gap coalesces intervals and succeeds.
        let mut bridged = ReadOutput::new(0..200).unwrap();
        bridged.copy_in(0, &[3; 100]);
        bridged.copy_in(101, &[4; 99]);
        bridged.copy_in(100, &[5; 1]);
        assert_eq!(bridged.written.ranges.len(), 1);
        let bytes = bridged.into_bytes().unwrap();
        assert_eq!(&bytes[..100], &[3; 100]);
        assert_eq!(bytes[100], 5);
        assert_eq!(&bytes[101..], &[4; 99]);
    }
}
