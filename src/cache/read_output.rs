use std::alloc::{Layout, alloc, dealloc};
#[cfg(any(unix, test))]
use std::any::Any;
use std::num::NonZeroU32;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;

use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::{PAGE_SIZE, PAGE_SIZE_U64};

/// Disjoint, sorted, coalesced non-empty byte ranges.
#[derive(Debug, Default)]
struct WrittenRanges {
    ranges: Vec<Range<u64>>,
}

impl WrittenRanges {
    fn add(&mut self, range: Range<u64>) {
        if range.is_empty() {
            return;
        }
        match self.ranges.last_mut() {
            Some(last) if last.end < range.start => {
                self.ranges.push(range);
                return;
            }
            Some(last) if last.end == range.start => {
                last.end = range.end;
                return;
            }
            None => {
                self.ranges.push(range);
                return;
            }
            Some(_) => {}
        }

        let pos = self.ranges.partition_point(|other| other.end < range.start);
        let mut merged = range;
        let mut end_idx = pos;
        while let Some(existing) = self.ranges.get(end_idx) {
            if existing.start > merged.end {
                break;
            }
            merged.start = merged.start.min(existing.start);
            merged.end = merged.end.max(existing.end);
            end_idx += 1;
        }
        if end_idx == pos {
            self.ranges.insert(pos, merged);
        } else {
            self.ranges[pos] = merged;
            if end_idx > pos + 1 {
                self.ranges.drain(pos + 1..end_idx);
            }
        }
    }

    fn add_checked_non_overlapping(&mut self, range: Range<u64>) {
        if range.is_empty() {
            return;
        }
        // Fast path: appending at or past the end covers normal sequential reads in O(1).
        let pos = match self.ranges.last() {
            Some(last) if last.end <= range.start => self.ranges.len(),
            None => 0,
            Some(_) => self
                .ranges
                .partition_point(|other| other.start < range.start),
        };
        if let Some(prev) = pos.checked_sub(1).and_then(|i| self.ranges.get(i)) {
            assert!(
                prev.end <= range.start,
                "{range:?} overlaps a write before it"
            );
        }
        if let Some(next) = self.ranges.get(pos) {
            assert!(
                range.end <= next.start,
                "{range:?} overlaps a write before it"
            );
        }
        self.add(range);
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
    start: u64,
    end: u64,
    asked: Range<u64>,
    padding_zeroed: bool,
    /// Disjoint byte ranges claimed by `copy_in` or `lend` for overlap enforcement.
    claimed: WrittenRanges,
    /// Byte ranges synchronously initialized (`copy_in` and `new_zeroed_padding`).
    /// Lent fills merge into this on `take_filled`.
    written: WrittenRanges,
}

impl ReadOutput {
    pub(super) fn new(asked: Range<u64>) -> Result<Self> {
        let bounds = Self::padded_bounds(&asked)?;
        let memory = OutputMemory::new(Self::alloc_len(&bounds)?)?;
        Ok(Self::over_memory(asked, bounds, memory))
    }

    /// Allocates page-rounded output and zeroes its head and tail padding, for direct writes
    /// that flush whole pages to disk (`LandedBlock`).
    pub(super) fn new_zeroed_padding(asked: Range<u64>) -> Result<Self> {
        let bounds = Self::padded_bounds(&asked)?;
        let memory = OutputMemory::new(Self::alloc_len(&bounds)?)?;
        // SAFETY: both runs lie within the allocation, which nothing else holds yet.
        unsafe {
            let base = memory.ptr.as_ptr();
            base.write_bytes(0, Self::index(asked.start - bounds.start));
            base.add(Self::index(asked.end - bounds.start))
                .write_bytes(0, Self::index(bounds.end - asked.end));
        }
        let head_padding = bounds.start..asked.start;
        let tail_padding = asked.end..bounds.end;
        let mut output = Self::over_memory(asked, bounds, memory);
        output.padding_zeroed = true;
        output.written.add(head_padding);
        output.written.add(tail_padding);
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
        let bounds = Self::padded_bounds(&asked)?;
        if (len as u64) < bounds.end - bounds.start {
            return Err(Error::InvalidArgument(
                "an output's memory is shorter than its bytes",
            ));
        }
        let memory = OutputMemory {
            ptr: memory,
            len,
            place: OutputPlace::Kept { _keeper: keeper },
            incomplete: AtomicBool::new(false),
            lent_written: Mutex::new(Vec::new()),
        };
        Ok(Self::over_memory(asked, bounds, memory))
    }

    pub(super) fn padded_len(asked: &Range<u64>) -> Result<u64> {
        let bounds = Self::padded_bounds(asked)?;
        Ok(bounds.end - bounds.start)
    }

    fn padded_bounds(asked: &Range<u64>) -> Result<Range<u64>> {
        if asked.start > asked.end {
            return Err(Error::InvalidArgument("read range start exceeds end"));
        }
        let start = asked.start / PAGE_SIZE_U64 * PAGE_SIZE_U64;
        let min_end = start
            .checked_add(PAGE_SIZE_U64)
            .ok_or(Error::InvalidArgument("read range overflows u64"))?;
        let rounded_end = asked
            .end
            .checked_next_multiple_of(PAGE_SIZE_U64)
            .ok_or(Error::InvalidArgument("read range overflows u64"))?;
        let end = rounded_end.max(min_end);
        Ok(start..end)
    }

    fn alloc_len(bounds: &Range<u64>) -> Result<usize> {
        usize::try_from(bounds.end - bounds.start)
            .map_err(|_| Error::InvalidArgument("an output too large to allocate"))
    }

    fn over_memory(asked: Range<u64>, bounds: Range<u64>, memory: OutputMemory) -> Self {
        Self {
            memory: Arc::new(memory),
            start: bounds.start,
            end: bounds.end,
            asked,
            padding_zeroed: false,
            claimed: WrittenRanges::default(),
            written: WrittenRanges::default(),
        }
    }

    pub(super) fn lend(&mut self, pages: Range<u64>) -> Result<(AlignedBuf, OutputFill)> {
        let len = pages
            .end
            .checked_sub(pages.start)
            .and_then(|n| u32::try_from(n).ok())
            .and_then(NonZeroU32::new)
            .ok_or(Error::InvalidArgument("a read fills a page or more"))?;
        assert!(
            pages.start.is_multiple_of(PAGE_SIZE_U64)
                && pages.end.is_multiple_of(PAGE_SIZE_U64)
                && self.start <= pages.start
                && pages.end <= self.end(),
            "{pages:?} are whole pages within the output"
        );
        self.claimed.add_checked_non_overlapping(pages.clone());
        let offset = Self::index(pages.start - self.start);
        // SAFETY: whole pages inside the allocation, which no other write touches (`claimed`).
        let buffer = unsafe {
            let at = self.memory.ptr.add(offset);
            AlignedBuf::lent(at, len, Arc::clone(&self.memory) as _)
        };
        let fill = OutputFill {
            memory: Some(Arc::clone(&self.memory)),
            pages,
            offset,
            written: WrittenRanges::default(),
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
        let (lent, fill) = self.lend(pages.clone())?;
        self.memory
            .prepare_for_disk_read(Self::index(pages.start - self.start), lent.len());
        Ok((lent, fill))
    }

    pub(super) fn pages_over(&self, bytes: Range<u64>) -> Option<Range<u64>> {
        assert!(
            bytes.start.is_multiple_of(PAGE_SIZE_U64),
            "{bytes:?} start on a page"
        );
        let start = bytes.start.max(self.start);
        let end = bytes
            .end
            .checked_next_multiple_of(PAGE_SIZE_U64)
            .unwrap_or(self.end())
            .min(self.end());
        (start < end).then_some(start..end)
    }

    pub(super) fn copy_in(&mut self, at: u64, bytes: &[u8]) {
        let end = at
            .checked_add(bytes.len() as u64)
            .expect("copy_in range overflows u64");
        let range = at..end;
        assert!(
            self.start <= range.start && range.end <= self.end(),
            "{range:?} lie within the output"
        );
        self.claimed.add_checked_non_overlapping(range.clone());
        // SAFETY: inside the allocation, and no other write touches the range (`claimed`).
        unsafe {
            let to = self.memory.ptr.add(Self::index(at - self.start));
            to.as_ptr()
                .copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
        }
        self.written.add(range);
    }

    #[cfg(any(unix, test))]
    pub(super) fn filled_in_place(self) -> bool {
        self.take_filled(false).is_some()
    }

    pub(super) fn into_bytes(self) -> Option<Bytes> {
        let (memory, at, len) = self.take_filled(false)?;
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
        let (memory, _, _) = self.take_filled(true)?;
        Some(Bytes::from_owner(PaddedFilledOutput(memory)))
    }

    fn take_filled(mut self, require_padded: bool) -> Option<(OutputMemory, usize, usize)> {
        let mut memory = Arc::try_unwrap(self.memory).ok()?;
        if *memory.incomplete.get_mut() {
            return None;
        }
        let lent_written = memory
            .lent_written
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for range in lent_written.drain(..) {
            self.written.add(range);
        }
        let required = if require_padded {
            self.start..self.end
        } else {
            self.asked.clone()
        };
        if !self.written.covers(&required) {
            return None;
        }
        let at = Self::index(self.asked.start - self.start);
        let len = Self::index(self.asked.end - self.asked.start);
        Some((memory, at, len))
    }

    pub(super) fn asked(&self) -> Range<u64> {
        self.asked.clone()
    }

    fn end(&self) -> u64 {
        self.end
    }

    fn index(within: u64) -> usize {
        usize::try_from(within).expect("an output fits in memory")
    }
}

/// Tracks initialized bytes for a lent `AlignedBuf`; dropping without `finish` or
/// `assume_filled` poisons the output.
#[derive(Debug)]
pub(super) struct OutputFill {
    memory: Option<Arc<OutputMemory>>,
    pages: Range<u64>,
    offset: usize,
    written: WrittenRanges,
}

impl OutputFill {
    pub(super) fn copy_in(&mut self, buf: &mut AlignedBuf, at: u64, bytes: &[u8]) {
        let memory = self
            .memory
            .as_ref()
            .expect("OutputFill::copy_in called after finish");
        let end = at
            .checked_add(bytes.len() as u64)
            .expect("OutputFill::copy_in range overflows u64");
        assert!(
            self.pages.start <= at && end <= self.pages.end,
            "{at}..{end} lies within lent pages {:?}",
            self.pages
        );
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
        self.written.add_checked_non_overlapping(at..end);
        buf.copy_in(ReadOutput::index(at - self.pages.start), bytes);
    }

    pub(super) fn finish(mut self) {
        if let Some(memory) = self.memory.take()
            && !self.written.ranges.is_empty()
        {
            let mut lent_written = memory
                .lent_written
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            lent_written.extend(self.written.ranges.drain(..));
        }
    }

    /// Marks the entire lent page range (`self.pages`) as initialized and finishes the fill.
    ///
    /// # Safety
    ///
    /// Every byte of the lent `AlignedBuf` (`self.pages`) must have been initialized.
    pub(super) unsafe fn assume_filled(mut self) {
        if let Some(memory) = self.memory.take() {
            let mut lent_written = memory
                .lent_written
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            lent_written.push(self.pages.clone());
        }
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
    lent_written: Mutex<Vec<Range<u64>>>,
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
            lent_written: Mutex::new(Vec::new()),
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
                assert!(output.start <= pages.start && pages.end <= output.end());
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

        let start = output.start;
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
            assert_eq!(output.claimed.ranges, vec![start..end]);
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
    }
}

#[cfg(test)]
mod prop_tests {
    #[test]
    fn prop_padded_len_and_pages_over_never_overflow() {
        arbtest::arbtest(super::tests::check_padded_len_and_pages_over);
    }

    #[test]
    fn prop_fragmented_copy_in_and_lend_fills() {
        arbtest::arbtest(super::tests::check_fragmented_copy_in_and_lend_fills);
    }
}
