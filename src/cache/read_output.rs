use crate::io::sync::atomic::{AtomicBool, Ordering};
use std::alloc::{Layout, alloc, dealloc};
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

        proof fn lemma_insert_covered(
            old_r: Seq<Range<u64>>,
            new_r: Seq<Range<u64>>,
            pos: int,
            start: u64,
            end: u64,
        )
            requires
                Self::seq_wf(old_r),
                start < end,
                0 <= pos <= old_r.len(),
                pos > 0 ==> old_r[pos - 1].end < start,
                pos < old_r.len() ==> end < old_r[pos].start,
                new_r.len() == old_r.len() + 1,
                forall|k: int| 0 <= k < pos ==> new_r[k] == old_r[k],
                new_r[pos] == (Range { start, end }),
                forall|k: int| pos < k < new_r.len() ==> new_r[k] == old_r[k - 1],
            ensures
                Self::seq_wf(new_r),
                Self::seq_covered(new_r)
                    == Self::seq_covered(old_r).union(Self::range_set(start, end)),
        {
            assert forall|i: int, j: int|
                #![trigger new_r[i], new_r[j]]
                0 <= i < j < new_r.len() implies new_r[i].end < new_r[j].start by {
                if j < pos {
                    assert(old_r[i].end < old_r[j].start);
                } else if i > pos {
                    assert(old_r[i - 1].end < old_r[j - 1].start);
                } else if j == pos {
                    if i < pos - 1 {
                        assert(old_r[i].end < old_r[pos - 1].start);
                    }
                } else if i == pos {
                    if j > pos + 1 {
                        assert(old_r[pos].end < old_r[j - 1].start);
                    }
                } else {
                    if i < pos - 1 {
                        assert(old_r[i].end < old_r[pos - 1].start);
                    }
                    if j > pos + 1 {
                        assert(old_r[pos].end < old_r[j - 1].start);
                    }
                }
            };
            assert forall|b: int|
                #[trigger] Self::seq_covered(new_r).contains(b) <==> (
                    Self::seq_covered(old_r).contains(b) || (start <= b < end)
                ) by {
                if Self::seq_covered(new_r).contains(b) {
                    let i = choose|i: int|
                        0 <= i < new_r.len() && #[trigger] Self::in_range(new_r[i], b);
                    if i < pos {
                        assert(Self::in_range(old_r[i], b));
                    } else if i > pos {
                        assert(Self::in_range(old_r[i - 1], b));
                    }
                }
                if Self::seq_covered(old_r).contains(b) {
                    let i = choose|i: int|
                        0 <= i < old_r.len() && #[trigger] Self::in_range(old_r[i], b);
                    let ni = if i < pos { i } else { i + 1 };
                    assert(Self::in_range(new_r[ni], b));
                } else if start <= b < end {
                    assert(Self::in_range(new_r[pos], b));
                }
            };
            assert(Self::seq_covered(new_r)
                =~= Self::seq_covered(old_r).union(Self::range_set(start, end)));
        }

        proof fn lemma_extend_covered(
            old_r: Seq<Range<u64>>,
            new_r: Seq<Range<u64>>,
            idx: int,
            start: u64,
            end: u64,
        )
            requires
                Self::seq_wf(old_r),
                start < end,
                0 <= idx < old_r.len(),
                new_r.len() == old_r.len(),
                forall|k: int| 0 <= k < old_r.len() && k != idx ==> new_r[k] == old_r[k],
                (old_r[idx].end == start
                    && (idx + 1 < old_r.len() ==> end < old_r[idx + 1].start)
                    && new_r[idx] == Range { start: old_r[idx].start, end })
                    || (end == old_r[idx].start
                        && (idx > 0 ==> old_r[idx - 1].end < start)
                        && new_r[idx] == Range { start, end: old_r[idx].end }),
            ensures
                Self::seq_wf(new_r),
                Self::seq_covered(new_r)
                    == Self::seq_covered(old_r).union(Self::range_set(start, end)),
        {
            assert forall|i: int, j: int|
                #![trigger new_r[i], new_r[j]]
                0 <= i < j < new_r.len() implies new_r[i].end < new_r[j].start by {
                if i != idx && j != idx {
                    assert(old_r[i].end < old_r[j].start);
                } else if i == idx && j > idx + 1 {
                    assert(old_r[idx + 1].end < old_r[j].start);
                } else if j == idx && i < idx - 1 {
                    assert(old_r[i].end < old_r[idx - 1].start);
                }
            };
            assert forall|b: int|
                #[trigger] Self::seq_covered(new_r).contains(b) <==> (
                    Self::seq_covered(old_r).contains(b) || (start <= b < end)
                ) by {
                if Self::seq_covered(new_r).contains(b) {
                    let i = choose|i: int|
                        0 <= i < new_r.len() && #[trigger] Self::in_range(new_r[i], b);
                    if i != idx || !(start <= b < end) {
                        assert(Self::in_range(old_r[i], b));
                    }
                }
                if Self::seq_covered(old_r).contains(b) {
                    let i = choose|i: int|
                        0 <= i < old_r.len() && #[trigger] Self::in_range(old_r[i], b);
                    assert(Self::in_range(new_r[i], b));
                } else if start <= b < end {
                    assert(Self::in_range(new_r[idx], b));
                }
            };
            assert(Self::seq_covered(new_r)
                =~= Self::seq_covered(old_r).union(Self::range_set(start, end)));
        }

        proof fn lemma_bridge_covered(
            old_r: Seq<Range<u64>>,
            new_r: Seq<Range<u64>>,
            pos: int,
            start: u64,
            end: u64,
        )
            requires
                Self::seq_wf(old_r),
                start < end,
                1 <= pos < old_r.len(),
                old_r[pos - 1].end == start,
                end == old_r[pos].start,
                new_r.len() == old_r.len() - 1,
                forall|k: int| 0 <= k < pos - 1 ==> new_r[k] == old_r[k],
                new_r[pos - 1] == (Range { start: old_r[pos - 1].start, end: old_r[pos].end }),
                forall|k: int| pos <= k < new_r.len() ==> new_r[k] == old_r[k + 1],
            ensures
                Self::seq_wf(new_r),
                Self::seq_covered(new_r)
                    == Self::seq_covered(old_r).union(Self::range_set(start, end)),
        {
            assert forall|i: int, j: int|
                #![trigger new_r[i], new_r[j]]
                0 <= i < j < new_r.len() implies new_r[i].end < new_r[j].start by {
                let oi_end = if i < pos - 1 { i } else { i + 1 };
                let oj_start = if j <= pos - 1 { j } else { j + 1 };
                assert(old_r[oi_end].end < old_r[oj_start].start);
            };
            assert forall|b: int|
                #[trigger] Self::seq_covered(new_r).contains(b) <==> (
                    Self::seq_covered(old_r).contains(b) || (start <= b < end)
                ) by {
                if Self::seq_covered(new_r).contains(b) {
                    let i = choose|i: int|
                        0 <= i < new_r.len() && #[trigger] Self::in_range(new_r[i], b);
                    if i < pos - 1 {
                        assert(Self::in_range(old_r[i], b));
                    } else if i == pos - 1 {
                        if b < start {
                            assert(Self::in_range(old_r[pos - 1], b));
                        } else if b >= end {
                            assert(Self::in_range(old_r[pos], b));
                        }
                    } else {
                        assert(Self::in_range(old_r[i + 1], b));
                    }
                }
                if Self::seq_covered(old_r).contains(b) {
                    let i = choose|i: int|
                        0 <= i < old_r.len() && #[trigger] Self::in_range(old_r[i], b);
                    let ni = if i < pos { i } else { i - 1 };
                    assert(Self::in_range(new_r[ni], b));
                } else if start <= b < end {
                    assert(Self::in_range(new_r[pos - 1], b));
                }
            };
            assert(Self::seq_covered(new_r)
                =~= Self::seq_covered(old_r).union(Self::range_set(start, end)));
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
                Self::lemma_insert_covered(old(self).ranges@, self.ranges@, 0, start, end);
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
                #[cfg(verus_only)]
                proof! {
                    Self::lemma_extend_covered(
                        old(self).ranges@,
                        self.ranges@,
                        last_idx as int,
                        start,
                        end,
                    );
                }
            } else {
                self.ranges.push(start..end);
                #[cfg(verus_only)]
                proof! {
                    Self::lemma_insert_covered(
                        old(self).ranges@,
                        self.ranges@,
                        len as int,
                        start,
                        end,
                    );
                }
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
                #[cfg(verus_only)]
                proof! {
                    Self::lemma_bridge_covered(
                        old(self).ranges@,
                        self.ranges@,
                        pos as int,
                        start,
                        end,
                    );
                }
            }
            (true, false) => {
                let prev_start = self.ranges[pos - 1].start;
                self.ranges[pos - 1] = prev_start..end;
                #[cfg(verus_only)]
                proof! {
                    Self::lemma_extend_covered(
                        old(self).ranges@,
                        self.ranges@,
                        (pos - 1) as int,
                        start,
                        end,
                    );
                }
            }
            (false, true) => {
                let next_end = self.ranges[pos].end;
                self.ranges[pos] = start..next_end;
                #[cfg(verus_only)]
                proof! {
                    Self::lemma_extend_covered(
                        old(self).ranges@,
                        self.ranges@,
                        pos as int,
                        start,
                        end,
                    );
                }
            }
            (false, false) => {
                self.ranges.insert(pos, start..end);
                #[cfg(verus_only)]
                proof! {
                    Self::lemma_insert_covered(
                        old(self).ranges@,
                        self.ranges@,
                        pos as int,
                        start,
                        end,
                    );
                }
            }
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
        #[cfg(not(verus_only))]
        {
            lo < self.ranges.len() && self.ranges[lo].start <= start && end <= self.ranges[lo].end
        }
        #[cfg(verus_only)]
        {
            if lo < self.ranges.len()
                && self.ranges[lo].start <= start
                && end <= self.ranges[lo].end
            {
                proof! {
                    assert forall|b: int|
                        #[trigger] Self::range_set(start, end).contains(b)
                        implies self.covered_bytes().contains(b) by {
                        assert(Self::in_range(self.ranges@[lo as int], b));
                    };
                }
                true
            } else {
                proof! {
                    if Self::range_set(start, end).subset_of(self.covered_bytes()) {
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
                false
            }
        }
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

    /// Copies one contiguous slice covering `asked` into a page-aligned [`Bytes`] without
    /// intermediate [`Arc`] or range-tracking allocations.
    pub(super) fn copy_slice(asked: Range<u64>, bytes: &[u8]) -> Result<Bytes> {
        let layout = OutputLayout::for_asked(asked.start, asked.end)?;
        let (end, dst_offset) = match layout.checked_copy(asked.start, bytes.len()) {
            Ok(copy) => copy,
            Err(CopyError::OverflowsU64) => panic!("copy_slice range overflows u64"),
            Err(CopyError::OutOfBounds { copy_end }) => {
                panic!("{}..{copy_end} lie within the output", asked.start);
            }
        };
        assert_eq!(end, asked.end, "copy_slice must cover the full asked range");
        let (at, len) = layout.asked_slice();
        if len == 0 {
            return Ok(Bytes::new());
        }
        let memory = OutputMemory::new(layout.alloc_len())?;
        // SAFETY: `checked_copy` proves `dst_offset + bytes.len() <= alloc_len`, and `memory` is
        // freshly allocated and uniquely owned here.
        unsafe {
            memory
                .ptr
                .add(dst_offset)
                .as_ptr()
                .copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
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
            written: WrittenRanges::new(),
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

    /// Faulted in on the reading task when running on Linux `io_uring`: a direct read pins its
    /// pages on the one I/O worker, and zeroing every read's fresh pages there caps the disk tier
    /// (`doc/04-multi-device.md`, "Measured"). A copy faults in its own.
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
            PageAlign::is_aligned(bytes.start),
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
        let (memory, _, _) = self.take_allocated_filled()?;
        let len = memory.len;
        Some(Bytes::from_owner(FilledOutput { memory, at: 0, len }))
    }

    fn take_allocated_filled(self) -> Option<(OutputMemory, usize, usize)> {
        assert!(
            self.memory.place.is_allocated(),
            "ReadOutput::over memory cannot become Bytes"
        );
        self.take_filled()
    }

    fn take_filled(self) -> Option<(OutputMemory, usize, usize)> {
        let asked = self.asked();
        let memory = Arc::try_unwrap(self.memory).ok()?;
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
mod tests {
    use super::*;
    use crate::io::test_schedule::TestSchedule;

    const PAGE: u64 = PAGE_SIZE_U64;

    #[test]
    fn copies_and_lent_reads_land_where_their_bytes_go() {
        TestSchedule::once(|| {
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
        });
    }

    #[test]
    fn finishing_lent_fill_without_writing_rejects_uninitialized_output() {
        TestSchedule::once(|| {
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
        });
    }

    #[test]
    fn a_lent_buffer_still_out_keeps_the_bytes() {
        TestSchedule::once(|| {
            let mut output = ReadOutput::new(0..PAGE).unwrap();
            let (lent, fill) = output.lend(0..PAGE).unwrap();
            assert!(output.into_bytes().is_none(), "a read may still write them");
            drop((lent, fill));
        });
    }

    #[test]
    fn an_unfinished_lent_fill_poisons_the_output() {
        TestSchedule::once(|| {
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
        });
    }

    #[test]
    fn an_output_over_kept_memory_drops_its_keeper_last() {
        TestSchedule::once(|| {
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
            let refused =
                unsafe { ReadOutput::over(0..2 * PAGE, ptr, PAGE as usize, Box::new(short)) };
            assert!(refused.is_err(), "a page holds no two");
        });
    }

    #[test]
    fn guarded_allocated_output_holds_guard_until_last_memory_reference_drops() {
        TestSchedule::once(|| {
            struct DropFlag(Arc<AtomicBool>);
            impl Drop for DropFlag {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::Release);
                }
            }

            // Lent buffer outlives ReadOutput: guard drops only after the lent buffer drops.
            let dropped = Arc::new(AtomicBool::new(false));
            let mut output =
                ReadOutput::new_with_guard(0..PAGE, Box::new(DropFlag(Arc::clone(&dropped))))
                    .unwrap();
            let (lent, fill) = output.lend(0..PAGE).unwrap();
            drop((output, fill));
            assert!(
                !dropped.load(Ordering::Acquire),
                "guard must remain held while a lent AlignedBuf retains OutputMemory"
            );
            drop(lent);
            assert!(dropped.load(Ordering::Acquire));

            // Filled Bytes owns OutputMemory: guard drops only once the returned Bytes drops.
            let dropped = Arc::new(AtomicBool::new(false));
            let mut output =
                ReadOutput::new_with_guard(0..100, Box::new(DropFlag(Arc::clone(&dropped))))
                    .unwrap();
            output.copy_in(0, &[0x3C; 100]);
            let bytes = output.into_bytes().unwrap();
            assert_eq!(bytes.as_ref(), &[0x3C; 100]);
            assert!(
                !dropped.load(Ordering::Acquire),
                "guard must remain held while FilledOutput backs Bytes"
            );
            drop(bytes);
            assert!(dropped.load(Ordering::Acquire));
        });
    }

    #[test]
    #[should_panic(expected = "ReadOutput::over memory cannot become Bytes")]
    fn into_bytes_rejects_kept_memory() {
        TestSchedule::once(|| {
            let memory = OutputMemory::new(PAGE as usize).unwrap();
            let ptr = memory.ptr;
            // SAFETY: `memory` owns one page-aligned page for the lifetime of `output`.
            let mut output =
                unsafe { ReadOutput::over(0..PAGE, ptr, PAGE as usize, Box::new(memory)) }.unwrap();
            output.copy_in(0, &[5; PAGE as usize]);
            let _ = output.into_bytes();
        });
    }

    #[test]
    fn an_empty_read_takes_no_bytes() {
        TestSchedule::once(|| {
            let output = ReadOutput::new(5..5).unwrap();
            assert_eq!(output.into_bytes().unwrap(), Bytes::new());
        });
    }

    #[test]
    fn into_bytes_preserves_page_offset_alignment_without_padding_zeroing() {
        TestSchedule::once(|| {
            let mut output = ReadOutput::new(137..PAGE + 29).unwrap();
            let data: Vec<u8> = (0..(PAGE + 29 - 137) as usize)
                .map(|i| (i % 251) as u8)
                .collect();
            output.copy_in(137, &data);
            let bytes = output.into_bytes().unwrap();
            assert_eq!(bytes, data);
            assert_eq!(bytes.as_ptr() as u64 % PAGE, 137 % PAGE);

            let direct = ReadOutput::copy_slice(137..PAGE + 29, &data).unwrap();
            assert_eq!(direct, data);
            assert_eq!(direct.as_ptr() as u64 % PAGE, 137 % PAGE);
            assert_eq!(ReadOutput::copy_slice(137..137, &[]).unwrap(), Bytes::new());
        });
    }

    #[test]
    fn zeroed_padding_output_zeroes_tail_and_returns_full_padded_pages() {
        TestSchedule::once(|| {
            let mut output = ReadOutput::new_zeroed_padding(0..100).unwrap();
            output.copy_in(0, &[7; 100]);
            let full_page = output.into_padded_bytes().unwrap();
            assert_eq!(full_page.len(), PAGE as usize);
            assert_eq!(full_page.as_ptr() as u64 % PAGE, 0);
            assert_eq!(&full_page[..100], &[7; 100]);
            assert!(full_page[100..].iter().all(|&byte| byte == 0));
        });
    }

    #[test]
    #[should_panic(expected = "overlaps a write before it")]
    fn overlapping_writes_are_refused() {
        TestSchedule::once(|| {
            let mut output = ReadOutput::new(0..2 * PAGE).unwrap();
            let (_lent, _fill) = output.lend(0..PAGE).unwrap();
            output.copy_in(PAGE - 1, &[0; 2]);
        });
    }

    #[test]
    #[should_panic(expected = "overlaps a write before it")]
    fn overlapping_higher_offset_write_is_refused() {
        TestSchedule::once(|| {
            let mut output = ReadOutput::new(0..2 * PAGE).unwrap();
            let (_lent, _fill) = output.lend(PAGE..2 * PAGE).unwrap();
            output.copy_in(PAGE - 1, &[0; 2]);
        });
    }

    #[test]
    fn ranges_near_u64_max_are_checked_without_overflow() {
        TestSchedule::once(|| {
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
        });
    }

    #[test]
    fn pages_over_near_u64_max_does_not_overflow() {
        TestSchedule::once(|| {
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
        });
    }

    #[test]
    fn incomplete_fills_are_rejected_in_all_builds() {
        TestSchedule::once(|| {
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
        });
    }

    pub(super) fn check_padded_len_and_pages_over(
        u: &mut arbtest::arbitrary::Unstructured<'_>,
    ) -> arbtest::arbitrary::Result<()> {
        let pick_u64 =
            |u: &mut arbtest::arbitrary::Unstructured<'_>| -> arbtest::arbitrary::Result<u64> {
                match u.int_in_range(0u8..=4)? {
                    0 => Ok(u.int_in_range(0..=4 * PAGE)?),
                    1 => Ok(u.int_in_range((u64::MAX - 4 * PAGE)..=u64::MAX)?),
                    2 => Ok(u.int_in_range(0..=32)? * PAGE),
                    3 => Ok((u64::MAX / PAGE - u.int_in_range(0..=4)?) * PAGE),
                    _ => u.arbitrary(),
                }
            };
        let start = pick_u64(u)?;
        let end = pick_u64(u)?;
        let range = start..end;
        let result = ReadOutput::padded_len(&range);
        let aligned_start = start / PAGE * PAGE;
        let expected_ok = start <= end
            && aligned_start.checked_add(PAGE).is_some()
            && end.checked_next_multiple_of(PAGE).is_some();
        assert_eq!(result.is_ok(), expected_ok, "range={range:?}");
        if let Ok(len) = result {
            assert!(len >= PAGE);
            assert!(len.is_multiple_of(PAGE));
            assert!(aligned_start.checked_add(len).is_some_and(|e| e >= end));
        }

        // Exercise `pages_over` on valid small ranges, including near `u64::MAX`.
        let top_boundary = u64::MAX - (PAGE - 1);
        let page_base = if u.arbitrary::<bool>()? {
            top_boundary - u.int_in_range(1..=4)? * PAGE
        } else {
            u.int_in_range(0..=8)? * PAGE
        };
        let span_pages = u.int_in_range(1..=3)?;
        let max_span = (top_boundary - page_base).min(span_pages * PAGE);
        let asked_start = page_base + u.int_in_range(0..=max_span)?;
        let asked_end = u.int_in_range(asked_start..=page_base + max_span)?;
        if let Ok(output) = ReadOutput::new(asked_start..asked_end) {
            let query_start = (pick_u64(u)? / PAGE) * PAGE;
            let query_end = pick_u64(u)?;
            if let Some(pages) = output.pages_over(query_start..query_end) {
                assert!(pages.start < pages.end);
                assert!(pages.start.is_multiple_of(PAGE));
                assert!(pages.end.is_multiple_of(PAGE));
                assert!(output.start() <= pages.start && pages.end <= output.end());
            }
        }
        Ok(())
    }

    pub(super) fn check_fragmented_copy_in_and_lend_fills(
        u: &mut arbtest::arbitrary::Unstructured<'_>,
    ) -> arbtest::arbitrary::Result<()> {
        let top_boundary = u64::MAX - (PAGE - 1);
        let base_page = if u.arbitrary::<bool>()? {
            top_boundary - 4 * PAGE
        } else {
            u.int_in_range(0..=4)? * PAGE
        };
        let asked_start = base_page + u.int_in_range(0..=PAGE)?;
        let asked_len = u.int_in_range(0..=3 * PAGE)?;
        let asked = asked_start..(asked_start + asked_len);
        let zeroed = u.arbitrary::<bool>()?;
        let mut output = if zeroed {
            ReadOutput::new_zeroed_padding(asked.clone()).unwrap()
        } else {
            ReadOutput::new(asked.clone()).unwrap()
        };

        let start = output.start();
        let end = output.end();
        let total_pages = ((end - start) / PAGE) as usize;
        let expected_full: Vec<u8> = (0..(end - start) as usize)
            .map(|i| ((i.wrapping_mul(31) ^ 0x5A) & 0xFF) as u8)
            .collect();

        // Build disjoint chunks covering `start..end`, mixing whole-page `lend` and `copy_in`.
        enum WritePiece {
            Lend(Range<u64>),
            Copy(Range<u64>),
        }
        let mut pieces = Vec::new();
        for page_idx in 0..total_pages {
            let page_start = start + page_idx as u64 * PAGE;
            let page_end = page_start + PAGE;
            if u.arbitrary::<bool>()? {
                pieces.push(WritePiece::Lend(page_start..page_end));
            } else {
                let mut cursor = page_start;
                while cursor < page_end {
                    let remaining = page_end - cursor;
                    let step = u.int_in_range(1..=remaining.min(1024))?;
                    pieces.push(WritePiece::Copy(cursor..cursor + step));
                    cursor += step;
                }
            }
        }

        // Shuffle pieces to exercise arbitrary out-of-order interval merging.
        for i in (1..pieces.len()).rev() {
            let j = u.int_in_range(0..=i)?;
            pieces.swap(i, j);
        }

        // Optionally omit one piece that intersects `asked` to verify incomplete rejection.
        let omit_index = if !asked.is_empty() && u.arbitrary::<bool>()? {
            let intersecting: Vec<usize> = pieces
                .iter()
                .enumerate()
                .filter_map(|(idx, piece)| {
                    let r = match piece {
                        WritePiece::Lend(r) | WritePiece::Copy(r) => r,
                    };
                    (r.start < asked.end && asked.start < r.end).then_some(idx)
                })
                .collect();
            if intersecting.is_empty() {
                None
            } else {
                Some(intersecting[u.int_in_range(0..=intersecting.len() - 1)?])
            }
        } else {
            None
        };

        for (idx, piece) in pieces.into_iter().enumerate() {
            if Some(idx) == omit_index {
                continue;
            }
            match piece {
                WritePiece::Lend(pages) => {
                    let (mut buf, mut fill) = output.lend(pages.clone()).unwrap();
                    let off = (pages.start - start) as usize;
                    let len = (pages.end - pages.start) as usize;
                    if u.arbitrary::<bool>()? {
                        fill.copy_in(&mut buf, pages.start, &expected_full[off..off + len]);
                        fill.finish();
                    } else {
                        // SAFETY: lent pages belong exclusively to this fill until `assume_filled`.
                        unsafe {
                            std::ptr::copy_nonoverlapping(
                                expected_full[off..off + len].as_ptr(),
                                buf.as_mut_ptr(),
                                len,
                            );
                            fill.assume_filled();
                        }
                    }
                }
                WritePiece::Copy(range) => {
                    let off = (range.start - start) as usize;
                    let len = (range.end - range.start) as usize;
                    output.copy_in(range.start, &expected_full[off..off + len]);
                }
            }
        }

        if omit_index.is_some() {
            assert!(output.into_bytes().is_none());
        } else {
            assert_eq!(output.written.ranges, vec![start..end]);
            let expected_asked =
                &expected_full[(asked.start - start) as usize..(asked.end - start) as usize];
            if zeroed && u.arbitrary::<bool>()? {
                let padded = output.into_padded_bytes().unwrap();
                assert_eq!(padded.len(), (end - start) as usize);
                assert_eq!(
                    &padded[(asked.start - start) as usize..(asked.end - start) as usize],
                    expected_asked
                );
            } else {
                assert_eq!(output.into_bytes().unwrap(), expected_asked);
            }
        }
        Ok(())
    }

    #[test]
    fn seeded_properties_hold_without_host_clock() {
        TestSchedule::once(|| {
            for seed in [
                0x5eed_0001_0000_0100,
                0x5eed_0002_0000_0200,
                0x5eed_0003_0000_0400,
            ] {
                arbtest::arbtest(check_padded_len_and_pages_over)
                    .budget_ms(1)
                    .seed(seed);
                arbtest::arbtest(check_fragmented_copy_in_and_lend_fills)
                    .budget_ms(1)
                    .seed(seed);
            }
        });
    }
}

#[cfg(test)]
mod prop_tests {
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn prop_padded_len_and_pages_over_never_overflow() {
        TestSchedule::once(|| {
            arbtest::arbtest(super::tests::check_padded_len_and_pages_over);
        });
    }

    #[test]
    fn prop_fragmented_copy_in_and_lend_fills() {
        TestSchedule::once(|| {
            arbtest::arbtest(super::tests::check_fragmented_copy_in_and_lend_fills);
        });
    }
}
