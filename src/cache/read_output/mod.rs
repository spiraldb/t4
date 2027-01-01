use std::alloc::Layout;
use std::alloc::alloc;
use std::alloc::dealloc;
#[cfg(any(unix, test))]
use std::any::Any;
use std::num::NonZeroU32;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::Arc;

use bytes::Bytes;
#[cfg(verus_only)]
use vstd::prelude::*;

use super::page_align::PageAlign;
use crate::PAGE_SIZE;
use crate::PAGE_SIZE_U64;
use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::Ordering;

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
        let start = PageAlign::down(asked_start);
        let Some(min_end) = start.checked_add(PAGE_SIZE_U64) else {
            return Err(LayoutError::OverflowsU64);
        };
        let Some(rounded_end) = PageAlign::up(asked_end) else {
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

    #[cfg(test)]
    fn start(self) -> u64 {
        self.start
    }

    #[cfg(test)]
    fn end(self) -> u64 {
        self.end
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
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The layout fits the allocation that backs the output."
    )]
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
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The layout fits the allocation that backs the output."
    )]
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
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The layout fits the allocation that backs the output."
    )]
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
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The layout fits the allocation that backs the output."
    )]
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
        if !PageAlign::is_aligned(pages_start)
            || !PageAlign::is_aligned(pages_end)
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
                    &&& 0 <= p_end - vstd::math::min(bytes_end as int, self.end as int) < PAGE_SIZE_U64
                }
                None => {
                    ||| bytes_start >= self.end
                    ||| bytes_end <= self.start
                    ||| bytes_end <= bytes_start
                }
            },
    ))]
    #[expect(
        clippy::if_then_some_else_none,
        reason = "Verus cannot verify bool::then_some."
    )]
    fn pages_over(self, bytes_start: u64, bytes_end: u64) -> Option<(u64, u64)> {
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
        }
        let start = bytes_start.max(self.start);
        let rounded_end = match PageAlign::up(bytes_end) {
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
#[cfg_attr(verus_only, verus_verify)]
#[derive(Debug)]
struct WrittenRanges {
    ranges: Vec<Range<u64>>,
}

#[cfg_attr(verus_only, verus_verify)]
impl WrittenRanges {
    #[cfg(verus_only)]
    verus_impl! {
        spec fn in_range(r: Range<u64>, b: int) -> bool {
            r.start <= b < r.end
        }

        spec fn range_set(start: u64, end: u64) -> Set<int> {
            Set::range(start as int, end as int)
        }

        spec fn seq_covered(ranges: Seq<Range<u64>>) -> Set<int> {
            Set::range(0, u64::MAX as int + 1).filter(|b: int| exists|i: int|
                0 <= i < ranges.len() && #[trigger] Self::in_range(ranges[i], b))
        }

        spec fn covered_bytes(self) -> Set<int> {
            Self::seq_covered(self.ranges@)
        }

        spec fn seq_wf(ranges: Seq<Range<u64>>) -> bool {
            &&& forall|i: int| #![trigger ranges[i]]
                0 <= i < ranges.len() ==> ranges[i].start < ranges[i].end
            &&& forall|i: int, j: int| #![trigger ranges[i], ranges[j]]
                0 <= i < j < ranges.len() ==> ranges[i].end < ranges[j].start
        }

        spec fn wf(self) -> bool {
            Self::seq_wf(self.ranges@)
        }

        spec fn is_spliced(
            old_r: Seq<Range<u64>>,
            new_r: Seq<Range<u64>>,
            cut_start: int,
            cut_end: int,
            start: u64,
            end: u64,
        ) -> bool {
            &&& start < end
            &&& 0 <= cut_start <= cut_end <= old_r.len()
            &&& cut_end - cut_start <= 2
            &&& new_r.len() == old_r.len() + 1 - (cut_end - cut_start)
            &&& forall|k: int| #![trigger new_r[k]] 0 <= k < cut_start ==> new_r[k] == old_r[k]
            &&& forall|k: int|
                #![trigger new_r[k]]
                cut_start < k < new_r.len() ==> new_r[k] == old_r[k - 1 + (cut_end - cut_start)]
            &&& if cut_end == cut_start {
                new_r[cut_start] == (Range { start, end })
            } else if cut_end == cut_start + 1 {
                (old_r[cut_start].end == start
                    && new_r[cut_start] == Range { start: old_r[cut_start].start, end })
                    || (end == old_r[cut_start].start
                        && new_r[cut_start] == Range { start, end: old_r[cut_start].end })
            } else {
                &&& old_r[cut_start].end == start
                &&& end == old_r[cut_start + 1].start
                &&& new_r[cut_start] == Range {
                    start: old_r[cut_start].start,
                    end: old_r[cut_start + 1].end,
                }
            }
        }

        proof fn lemma_splice_bytes(
            old_r: Seq<Range<u64>>,
            new_r: Seq<Range<u64>>,
            cut_start: int,
            cut_end: int,
            start: u64,
            end: u64,
        )
            requires
                Self::is_spliced(old_r, new_r, cut_start, cut_end, start, end),
                cut_end > cut_start ==> old_r[cut_start].start < old_r[cut_start].end,
                cut_end == cut_start + 2 ==> old_r[cut_start + 1].start < old_r[cut_start + 1].end,
            ensures
                Self::seq_covered(new_r)
                    == Self::seq_covered(old_r).union(Self::range_set(start, end)),
        {
            let shift = cut_end - cut_start - 1;
            assert forall|b: int|
                #[trigger] Self::seq_covered(new_r).contains(b) <==> (
                    Self::seq_covered(old_r).contains(b) || (start <= b < end)
                ) by {
                if Self::seq_covered(new_r).contains(b) {
                    let i = choose|i: int|
                        0 <= i < new_r.len() && #[trigger] Self::in_range(new_r[i], b);
                    if i < cut_start {
                        assert(Self::in_range(old_r[i], b));
                    } else if i > cut_start {
                        assert(Self::in_range(old_r[i + shift], b));
                    } else if b < start {
                        assert(Self::in_range(old_r[cut_start], b));
                    } else if b >= end {
                        assert(Self::in_range(old_r[cut_end - 1], b));
                    }
                }
                if Self::seq_covered(old_r).contains(b) {
                    let i = choose|i: int|
                        0 <= i < old_r.len() && #[trigger] Self::in_range(old_r[i], b);
                    let ni = if i < cut_start {
                        i
                    } else if i < cut_end {
                        cut_start
                    } else {
                        i - shift
                    };
                    assert(Self::in_range(new_r[ni], b));
                } else if start <= b < end {
                    assert(Self::in_range(new_r[cut_start], b));
                }
            };
            assert(Self::seq_covered(new_r)
                =~= Self::seq_covered(old_r).union(Self::range_set(start, end)));
        }

        proof fn lemma_splice_covered(
            old_r: Seq<Range<u64>>,
            new_r: Seq<Range<u64>>,
            cut_start: int,
            cut_end: int,
            start: u64,
            end: u64,
        )
            requires
                Self::seq_wf(old_r),
                Self::is_spliced(old_r, new_r, cut_start, cut_end, start, end),
                cut_start > 0 ==> old_r[cut_start - 1].end < new_r[cut_start].start,
                cut_end < old_r.len() ==> new_r[cut_start].end < old_r[cut_end].start,
            ensures
                Self::seq_wf(new_r),
                Self::seq_covered(new_r)
                    == Self::seq_covered(old_r).union(Self::range_set(start, end)),
        {
            let shift = cut_end - cut_start - 1;
            assert forall|k: int|
                #![trigger new_r[k]]
                0 <= k < new_r.len() implies new_r[k].start < new_r[k].end by {
                if k < cut_start {
                    assert(old_r[k].start < old_r[k].end);
                } else if k > cut_start {
                    assert(old_r[k + shift].start < old_r[k + shift].end);
                } else if cut_end > cut_start {
                    assert(old_r[cut_start].start < old_r[cut_start].end);
                    if cut_end == cut_start + 2 {
                        assert(old_r[cut_start + 1].start < old_r[cut_start + 1].end);
                    }
                }
            };
            assert forall|i: int, j: int|
                #![trigger new_r[i], new_r[j]]
                0 <= i < j < new_r.len() implies new_r[i].end < new_r[j].start by {
                if j < cut_start {
                    assert(old_r[i].end < old_r[j].start);
                } else if i > cut_start {
                    assert(old_r[i + shift].end < old_r[j + shift].start);
                } else {
                    if i < cut_start - 1 {
                        assert(old_r[i].end < old_r[cut_start - 1].start);
                    }
                    if j > cut_start + 1 {
                        assert(old_r[cut_end].end < old_r[j + shift].start);
                    }
                }
            };
            Self::lemma_splice_bytes(old_r, new_r, cut_start, cut_end, start, end);
        }

        proof fn lemma_disjoint_at_pos(
            ranges: Seq<Range<u64>>,
            pos: int,
            start: u64,
            end: u64,
        )
            requires
                Self::seq_wf(ranges),
                start < end,
                0 <= pos <= ranges.len(),
                pos > 0 ==> ranges[pos - 1].end <= start,
                pos < ranges.len() ==> end <= ranges[pos].start,
            ensures
                Self::seq_covered(ranges).disjoint(Self::range_set(start, end)),
        {
            assert forall|b: int|
                !(#[trigger] Self::seq_covered(ranges).contains(b)
                    && Self::range_set(start, end).contains(b))
            by {
                if Self::seq_covered(ranges).contains(b) && start <= b < end {
                    let i = choose|i: int|
                        0 <= i < ranges.len() && #[trigger] Self::in_range(ranges[i], b);
                    if i < pos - 1 {
                        assert(ranges[i].end < ranges[pos - 1].start);
                    } else if i > pos {
                        assert(ranges[pos].end < ranges[i].start);
                    }
                }
            };
        }
    }

    #[cfg_attr(verus_only, verus_spec(empty =>
        ensures
            empty.wf(),
            empty.covered_bytes() == Set::<int>::empty(),
    ))]
    fn new() -> Self {
        let empty = Self { ranges: Vec::new() };
        #[cfg(verus_only)]
        proof! {
            assert(empty.covered_bytes() =~= Set::<int>::empty());
        }
        empty
    }

    #[cfg_attr(verus_only, verifier::loop_isolation(false))]
    #[cfg_attr(verus_only, verus_spec(pos =>
        requires
            self.wf(),
        ensures
            pos <= self.ranges@.len(),
            forall|k: int| #![trigger self.ranges@[k]]
                0 <= k < pos ==> self.ranges@[k].start < start,
            forall|k: int| #![trigger self.ranges@[k]]
                pos <= k < self.ranges@.len() ==> start <= self.ranges@[k].start,
    ))]
    fn find_insert_pos(&self, start: u64) -> usize {
        let len = self.ranges.len();
        let mut lo: usize = 0;
        let mut hi: usize = len;
        #[cfg_attr(verus_only, verus_spec(
            invariant
                len == self.ranges@.len(),
                lo <= hi <= len,
                forall|k: int| #![trigger self.ranges@[k]]
                    0 <= k < lo ==> self.ranges@[k].start < start,
                forall|k: int| #![trigger self.ranges@[k]]
                    hi <= k < len ==> start <= self.ranges@[k].start,
            decreases hi - lo,
        ))]
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.ranges[mid].start < start {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    #[cfg_attr(verus_only, verus_spec(added =>
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            added <==> old(self)
                .covered_bytes()
                .disjoint(Self::range_set(range.start, range.end)),
            added ==> final(self).covered_bytes()
                == old(self)
                    .covered_bytes()
                    .union(Self::range_set(range.start, range.end)),
            !added ==> final(self).covered_bytes() == old(self).covered_bytes(),
    ))]
    fn try_add_non_overlapping(&mut self, range: Range<u64>) -> bool {
        let start = range.start;
        let end = range.end;
        if start >= end {
            #[cfg(verus_only)]
            proof! {
                assert(Self::range_set(start, end) =~= Set::empty());
                assert(old(self).covered_bytes().union(Set::empty()) =~= old(self).covered_bytes());
            }
            return true;
        }

        let len = self.ranges.len();
        if len == 0 {
            self.ranges.push(start..end);
            #[cfg(verus_only)]
            proof! {
                Self::lemma_splice_covered(old(self).ranges@, self.ranges@, 0, 0, start, end);
            }
            return true;
        }

        // Fast path: sequential or forward writes append in O(1).
        let last_idx = len - 1;
        let last_start = self.ranges[last_idx].start;
        let last_end = self.ranges[last_idx].end;
        if last_end <= start {
            #[cfg(verus_only)]
            proof! {
                Self::lemma_disjoint_at_pos(old(self).ranges@, len as int, start, end);
            }
            if last_end == start {
                self.ranges[last_idx] = last_start..end;
            } else {
                self.ranges.push(start..end);
            }
            #[cfg(verus_only)]
            proof! {
                let from = if last_end == start { last_idx as int } else { len as int };
                Self::lemma_splice_covered(old(self).ranges@, self.ranges@, from, len as int, start, end);
            }
            return true;
        }

        let pos = self.find_insert_pos(start);

        if pos > 0 && self.ranges[pos - 1].end > start {
            #[cfg(verus_only)]
            proof! {
                assert(Self::in_range(self.ranges@[(pos - 1) as int], start as int));
                assert(old(self).covered_bytes().contains(start as int));
                assert(Self::range_set(start, end).contains(start as int));
            }
            return false;
        }
        if pos < len && end > self.ranges[pos].start {
            #[cfg(verus_only)]
            proof! {
                let witness = self.ranges@[pos as int].start as int;
                assert(Self::in_range(self.ranges@[pos as int], witness));
                assert(old(self).covered_bytes().contains(witness));
                assert(Self::range_set(start, end).contains(witness));
            }
            return false;
        }

        #[cfg(verus_only)]
        proof! {
            Self::lemma_disjoint_at_pos(old(self).ranges@, pos as int, start, end);
        }

        let merge_prev = pos > 0 && self.ranges[pos - 1].end == start;
        let merge_next = pos < len && end == self.ranges[pos].start;

        match (merge_prev, merge_next) {
            (true, true) => {
                let prev_start = self.ranges[pos - 1].start;
                let next_end = self.ranges.remove(pos).end;
                self.ranges[pos - 1] = prev_start..next_end;
            }
            (true, false) => {
                let prev_start = self.ranges[pos - 1].start;
                self.ranges[pos - 1] = prev_start..end;
            }
            (false, true) => {
                let next_end = self.ranges[pos].end;
                self.ranges[pos] = start..next_end;
            }
            (false, false) => {
                self.ranges.insert(pos, start..end);
            }
        }
        #[cfg(verus_only)]
        proof! {
            let from = if merge_prev { pos as int - 1 } else { pos as int };
            let to = if merge_next { pos as int + 1 } else { pos as int };
            Self::lemma_splice_covered(old(self).ranges@, self.ranges@, from, to, start, end);
        }
        true
    }

    #[cfg_attr(verus_only, verus_spec(
        requires
            old(self).wf(),
            old(self)
                .covered_bytes()
                .disjoint(Self::range_set(range.start, range.end)),
        ensures
            final(self).wf(),
            final(self).covered_bytes()
                == old(self)
                    .covered_bytes()
                    .union(Self::range_set(range.start, range.end)),
    ))]
    fn add_checked_non_overlapping(&mut self, range: Range<u64>) {
        let start = range.start;
        let end = range.end;
        assert!(
            self.try_add_non_overlapping(start..end),
            "{start}..{end} overlaps a write before it"
        );
    }

    /// Because `self.ranges` coalesces adjacent intervals, `range` is 100% covered iff it
    /// is empty or contained within a single coalesced interval.
    #[cfg_attr(verus_only, verifier::loop_isolation(false))]
    #[cfg_attr(verus_only, verus_spec(covered =>
        requires
            self.wf(),
        ensures
            covered <==> Self::range_set(range.start, range.end).subset_of(self.covered_bytes()),
    ))]
    fn covers(&self, range: &Range<u64>) -> bool {
        let start = range.start;
        let end = range.end;
        if start >= end {
            #[cfg(verus_only)]
            proof! {
                assert(Self::range_set(start, end) =~= Set::empty());
            }
            return true;
        }
        let mut lo: usize = 0;
        let mut hi: usize = self.ranges.len();
        #[cfg_attr(verus_only, verus_spec(
            invariant
                lo <= hi <= self.ranges@.len(),
                forall|k: int| #![trigger self.ranges@[k]]
                    0 <= k < lo ==> self.ranges@[k].end <= start,
                forall|k: int| #![trigger self.ranges@[k]]
                    hi <= k < self.ranges@.len() ==> start < self.ranges@[k].end,
            decreases hi - lo,
        ))]
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.ranges[mid].end <= start {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let covered =
            lo < self.ranges.len() && self.ranges[lo].start <= start && end <= self.ranges[lo].end;
        #[cfg(verus_only)]
        proof! {
            if covered {
                assert forall|b: int|
                    #[trigger] Self::range_set(start, end).contains(b)
                    implies self.covered_bytes().contains(b) by {
                    assert(Self::in_range(self.ranges@[lo as int], b));
                };
            } else if Self::range_set(start, end).subset_of(self.covered_bytes()) {
                assert(Self::range_set(start, end).contains(start as int));
                assert(self.covered_bytes().contains(start as int));
                let k = choose|k: int|
                    0 <= k < self.ranges@.len()
                        && #[trigger] Self::in_range(self.ranges@[k], start as int);
                if k > lo as int {
                    assert(self.ranges@[lo as int].end < self.ranges@[k].start);
                }
                assert(k == lo as int);
                let gap = self.ranges@[k].end as int;
                assert(Self::range_set(start, end).contains(gap));
                assert(self.covered_bytes().contains(gap));
                let m = choose|m: int|
                    0 <= m < self.ranges@.len()
                        && #[trigger] Self::in_range(self.ranges@[m], gap);
                if m < k {
                    assert(self.ranges@[m].end < self.ranges@[k].start);
                } else if m > k {
                    assert(self.ranges@[k].end < self.ranges@[m].start);
                }
            }
        }
        covered
    }
}

/// Page-aligned to the file's pages, so a direct read from a disk chunk
/// lands in place.
#[derive(Debug)]
pub(super) struct ReadOutput {
    // An empty read needs storage only if a caller writes its padding.
    memory: Option<Arc<OutputMemory>>,
    layout: OutputLayout,
    padding_zeroed: bool,
    /// Disjoint byte ranges covered by `copy_in`, `new_zeroed_padding`, or `lend`.
    written: WrittenRanges,
}

impl ReadOutput {
    pub(super) fn new(asked: Range<u64>) -> Result<Self> {
        let layout = OutputLayout::for_asked(asked.start, asked.end)?;
        let memory = (!asked.is_empty())
            .then(|| OutputMemory::new(layout.alloc_len()))
            .transpose()?;
        Ok(Self::over_memory(layout, memory))
    }

    /// Copies one contiguous slice covering `asked` into a page-aligned [`Bytes`] without
    /// intermediate [`Arc`] or range-tracking allocations.
    pub(super) fn copy_slice(asked: Range<u64>, bytes: &[u8]) -> Result<Bytes> {
        if asked.start > asked.end {
            return Err(LayoutError::StartExceedsEnd.into());
        }
        // Keep the page offset without rounding the absolute file end past u64::MAX.
        let base = PageAlign::down(asked.start);
        let layout = OutputLayout::for_asked(asked.start - base, asked.end - base)?;
        let (at, len) = layout.asked_slice();
        assert_eq!(
            bytes.len(),
            len,
            "copy_slice length ({}) must match asked range ({len})",
            bytes.len()
        );
        if len == 0 {
            return Ok(Bytes::new());
        }
        let memory = OutputMemory::new(layout.alloc_len())?;
        // SAFETY: `asked_slice` proves `at + len <= alloc_len`, and `memory` is freshly allocated
        // and uniquely owned here.
        unsafe {
            memory
                .ptr
                .add(at)
                .as_ptr()
                .copy_from_nonoverlapping(bytes.as_ptr(), len);
        }
        Ok(Bytes::from_owner(FilledOutput { memory, at, len }))
    }

    #[cfg(any(unix, test))]
    pub(super) fn new_with_guard(
        asked: Range<u64>,
        guard: Box<dyn Any + Send + Sync>,
    ) -> Result<Self> {
        let layout = OutputLayout::for_asked(asked.start, asked.end)?;
        let memory = OutputMemory::new_with_guard(layout.alloc_len(), guard)?;
        Ok(Self::over_memory(layout, Some(memory)))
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
        let mut output = Self::over_memory(layout, Some(memory));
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
        Ok(Self::over_memory(layout, Some(memory)))
    }

    pub(super) fn padded_len(asked: &Range<u64>) -> Result<u64> {
        let (start, end) = OutputLayout::padded_bounds(asked.start, asked.end)?;
        Ok(end - start)
    }

    fn over_memory(layout: OutputLayout, memory: Option<OutputMemory>) -> Self {
        Self {
            memory: memory.map(Arc::new),
            layout,
            padding_zeroed: false,
            written: WrittenRanges::new(),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The caller must keep the output loan live and respect its bounds."
    )]
    fn memory_for_write(&mut self) -> Result<&Arc<OutputMemory>> {
        if self.memory.is_none() {
            self.memory = Some(Arc::new(OutputMemory::new(self.layout.alloc_len())?));
        }
        Ok(self.memory.as_ref().expect("output storage"))
    }

    #[expect(
        clippy::panic,
        reason = "The caller must keep the output loan live and respect its bounds."
    )]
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
        let asked = self.layout.asked();
        let memory = Arc::clone(self.memory_for_write()?);
        self.written.add_checked_non_overlapping(pages.clone());
        // SAFETY: `checked_loan` proves `pages` are page-aligned with `offset + len <= alloc_len`,
        // and `written` ensures no other write touches this range.
        let buffer = unsafe {
            let at = memory.ptr.add(offset);
            AlignedBuf::lent(at, len, Arc::clone(&memory) as _)
        };
        let required = pages.start.max(asked.start)..pages.end.min(asked.end);
        let fill = OutputFill {
            memory: Some(memory),
            pages,
            required,
            offset,
            filled: 0..0,
        };
        Ok((buffer, fill))
    }

    /// On Linux, the caller faults in large loans before the I/O worker pins them.
    /// Small loans skip the extra system call. See `doc/04-multi-device.md`.
    #[expect(
        clippy::expect_used,
        reason = "The caller must keep the output loan live and respect its bounds."
    )]
    pub(super) fn lend_to_disk_read(
        &mut self,
        pages: Range<u64>,
    ) -> Result<(AlignedBuf, OutputFill)> {
        let (lent, fill) = self.lend(pages)?;
        if lent.len() > 64 * 1024 {
            fill.memory
                .as_ref()
                .expect("active loan")
                .prepare_for_disk_read(fill.offset, lent.len());
        }
        Ok((lent, fill))
    }

    pub(super) fn pages_over(&self, bytes: Range<u64>) -> Option<Range<u64>> {
        assert!(
            PageAlign::is_aligned(bytes.start),
            "{bytes:?} start on a page"
        );
        self.layout
            .pages_over(bytes.start, bytes.end)
            .map(|(start, end)| start..end)
    }

    #[expect(
        clippy::expect_used,
        clippy::panic,
        reason = "The caller must keep the output loan live and respect its bounds."
    )]
    pub(super) fn copy_in(&mut self, at: u64, bytes: &[u8]) {
        let (end, dst_offset) = match self.layout.checked_copy(at, bytes.len()) {
            Ok(copy) => copy,
            Err(CopyError::OverflowsU64) => panic!("copy_in range overflows u64"),
            Err(CopyError::OutOfBounds { copy_end }) => {
                panic!("{at}..{copy_end} lie within the output");
            }
        };
        if bytes.is_empty() {
            return;
        }
        self.written.add_checked_non_overlapping(at..end);
        let memory = self.memory_for_write().expect("storage for output padding");
        // SAFETY: `checked_copy` proves `dst_offset + bytes.len() <= alloc_len`, and
        // `written` ensures no other write touches this range.
        unsafe {
            let to = memory.ptr.add(dst_offset);
            to.as_ptr()
                .copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
        }
    }

    #[cfg(any(unix, test))]
    pub(super) fn filled_in_place(self) -> bool {
        self.memory.is_none() || self.take_filled().is_some()
    }

    pub(super) fn into_bytes(self) -> Option<Bytes> {
        if self.memory.is_none() {
            return Some(Bytes::new());
        }
        let (memory, at, len) = self.take_allocated_filled()?;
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
        let (memory, ..) = self.take_allocated_filled()?;
        let len = memory.len;
        Some(Bytes::from_owner(FilledOutput { memory, at: 0, len }))
    }

    fn take_allocated_filled(self) -> Option<(OutputMemory, usize, usize)> {
        assert!(
            self.memory.as_ref()?.place.is_allocated(),
            "ReadOutput::over memory cannot become Bytes"
        );
        self.take_filled()
    }

    fn take_filled(self) -> Option<(OutputMemory, usize, usize)> {
        let asked = self.asked();
        let memory = Arc::try_unwrap(self.memory?).ok()?;
        if memory.incomplete.load(Ordering::Acquire) || !self.written.covers(&asked) {
            return None;
        }
        let (at, len) = self.layout.asked_slice();
        Some((memory, at, len))
    }

    pub(super) fn asked(&self) -> Range<u64> {
        self.layout.asked()
    }

    #[cfg(test)]
    fn start(&self) -> u64 {
        self.layout.start()
    }

    #[cfg(test)]
    fn end(&self) -> u64 {
        self.layout.end()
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
    #[expect(
        clippy::expect_used,
        clippy::panic,
        reason = "The caller must keep the output loan live and respect its bounds."
    )]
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
    Allocated {
        layout: Layout,
        #[cfg(any(unix, test))]
        _guard: Option<Box<dyn Any + Send + Sync>>,
    },
    #[cfg(any(unix, test))]
    Kept { _keeper: Box<dyn Any + Send + Sync> },
}

impl OutputPlace {
    fn is_allocated(&self) -> bool {
        match self {
            Self::Allocated { .. } => true,
            #[cfg(any(unix, test))]
            Self::Kept { .. } => false,
        }
    }
}

impl std::fmt::Debug for OutputPlace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Allocated { layout, .. } => f.debug_tuple("Allocated").field(layout).finish(),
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
        Self::allocate(
            len,
            #[cfg(any(unix, test))]
            None,
        )
    }

    #[cfg(any(unix, test))]
    fn new_with_guard(len: usize, guard: Box<dyn Any + Send + Sync>) -> Result<Self> {
        Self::allocate(len, Some(guard))
    }

    fn allocate(
        len: usize,
        #[cfg(any(unix, test))] guard: Option<Box<dyn Any + Send + Sync>>,
    ) -> Result<Self> {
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
            place: OutputPlace::Allocated {
                layout,
                #[cfg(any(unix, test))]
                _guard: guard,
            },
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
        {
            // Non-`io_uring` backends (`blocking` via raw `libc::pread`, and the in-memory
            // simulated drivers via `&mut [MaybeUninit<u8>]`) write directly into uninitialized
            // pages without forming `&mut [u8]`, and `ReadOutput` only slices bytes whose
            // initialization was verified (`assume_filled`, `copy_in`, or `new_zeroed_padding`).
            let _ = (at, len);
        }
    }
}

impl Drop for OutputMemory {
    fn drop(&mut self) {
        match self.place {
            // SAFETY: allocated with this layout, and freed once, here.
            OutputPlace::Allocated { layout, .. } => unsafe { dealloc(self.ptr.as_ptr(), layout) },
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
        // SAFETY: `at..at + len` lies within the allocation, every byte in it was written or
        // zeroed (`into_bytes` / `into_padded_bytes`), and no lent buffer is left to write more.
        unsafe { std::slice::from_raw_parts(self.memory.ptr.add(self.at).as_ptr(), self.len) }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod prop_tests {
    use super::tests;
    use super::tests::ScheduledCase;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn prop_padded_len_and_pages_over_never_overflow() {
        if TestSchedule::concurrent_only() {
            return;
        }
        arbtest::arbtest(|u| ScheduledCase(tests::check_padded_len_and_pages_over).run(u));
    }

    #[test]
    fn prop_fragmented_copy_in_and_lend_fills() {
        if TestSchedule::concurrent_only() {
            return;
        }
        arbtest::arbtest(|u| ScheduledCase(tests::check_fragmented_copy_in_and_lend_fills).run(u));
    }
}
