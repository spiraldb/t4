use std::alloc::{Layout, alloc, dealloc};
#[cfg(any(unix, test))]
use std::any::Any;
use std::num::NonZeroU32;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;

use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::{PAGE_SIZE, PAGE_SIZE_U64};

/// Page-aligned to the file's pages, so a direct read from a disk chunk
/// lands in place.
#[derive(Debug)]
pub(super) struct ReadOutput {
    memory: Arc<OutputMemory>,
    start: u64,
    asked: Range<u64>,
    #[cfg(debug_assertions)]
    padding_zeroed: bool,
    #[cfg(debug_assertions)]
    written: Vec<Range<u64>>,
}

impl ReadOutput {
    pub(super) fn new(asked: Range<u64>) -> Result<Self> {
        let memory = OutputMemory::new(Self::index(Self::padded_len(&asked)))?;
        Self::over_memory(asked, memory)
    }

    /// Allocates page-rounded output and zeroes its head and tail padding, for direct writes
    /// that flush whole pages to disk (`LandedBlock`).
    pub(super) fn new_zeroed_padding(asked: Range<u64>) -> Result<Self> {
        let memory = OutputMemory::new(Self::index(Self::padded_len(&asked)))?;
        let start = asked.start / PAGE_SIZE_U64 * PAGE_SIZE_U64;
        let end = start + Self::padded_len(&asked);
        // SAFETY: both runs lie within the allocation, which nothing else holds yet.
        unsafe {
            let base = memory.ptr.as_ptr();
            base.write_bytes(0, Self::index(asked.start - start));
            base.add(Self::index(asked.end - start))
                .write_bytes(0, Self::index(end - asked.end));
        }
        let output = Self::over_memory(asked, memory)?;
        #[cfg(debug_assertions)]
        let output = Self {
            padding_zeroed: true,
            ..output
        };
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
        if (len as u64) < Self::padded_len(&asked) {
            return Err(Error::InvalidArgument(
                "an output's memory is shorter than its bytes",
            ));
        }
        let memory = OutputMemory {
            ptr: memory,
            len,
            place: OutputPlace::Kept { _keeper: keeper },
            incomplete: AtomicBool::new(false),
        };
        Self::over_memory(asked, memory)
    }

    pub(super) fn padded_len(asked: &Range<u64>) -> u64 {
        let start = asked.start / PAGE_SIZE_U64 * PAGE_SIZE_U64;
        let end = (asked.end.div_ceil(PAGE_SIZE_U64) * PAGE_SIZE_U64).max(start + PAGE_SIZE_U64);
        end - start
    }

    fn over_memory(asked: Range<u64>, memory: OutputMemory) -> Result<Self> {
        let start = asked.start / PAGE_SIZE_U64 * PAGE_SIZE_U64;
        Ok(Self {
            memory: Arc::new(memory),
            start,
            asked,
            #[cfg(debug_assertions)]
            padding_zeroed: false,
            #[cfg(debug_assertions)]
            written: Vec::new(),
        })
    }

    pub(super) fn lend(&mut self, pages: Range<u64>) -> Result<(AlignedBuf, OutputFill)> {
        let len = u32::try_from(pages.end - pages.start)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or(Error::InvalidArgument("a read fills a page or more"))?;
        assert!(
            pages.start.is_multiple_of(PAGE_SIZE_U64)
                && pages.end.is_multiple_of(PAGE_SIZE_U64)
                && self.start <= pages.start
                && pages.end <= self.end(),
            "{pages:?} are whole pages within the output"
        );
        self.note_written(pages.clone());
        // SAFETY: whole pages inside the allocation, which no other write touches (`note_written`).
        let buffer = unsafe {
            let at = self.memory.ptr.add(Self::index(pages.start - self.start));
            AlignedBuf::lent(at, len, Arc::clone(&self.memory) as _)
        };
        let fill = OutputFill(Some(Arc::clone(&self.memory)));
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
        let end = bytes.end.next_multiple_of(PAGE_SIZE_U64).min(self.end());
        (start < end).then_some(start..end)
    }

    pub(super) fn copy_in(&mut self, at: u64, bytes: &[u8]) {
        let range = at..at + bytes.len() as u64;
        assert!(
            self.start <= range.start && range.end <= self.end(),
            "{range:?} lie within the output"
        );
        self.note_written(range);
        // SAFETY: inside the allocation, and no other write touches the range (`note_written`).
        unsafe {
            let to = self.memory.ptr.add(Self::index(at - self.start));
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
        #[cfg(debug_assertions)]
        debug_assert!(
            self.padding_zeroed,
            "into_padded_bytes requires zeroed padding"
        );
        let (memory, _, _) = self.take_filled()?;
        Some(Bytes::from_owner(PaddedFilledOutput(memory)))
    }

    fn take_filled(self) -> Option<(OutputMemory, usize, usize)> {
        let mut memory = Arc::try_unwrap(self.memory).ok()?;
        if *memory.incomplete.get_mut() {
            return None;
        }
        #[cfg(debug_assertions)]
        Self::assert_asked_written(&self.asked, &self.written);
        let at = Self::index(self.asked.start - self.start);
        let len = Self::index(self.asked.end - self.asked.start);
        Some((memory, at, len))
    }

    pub(super) fn asked(&self) -> Range<u64> {
        self.asked.clone()
    }

    fn end(&self) -> u64 {
        self.start + Self::padded_len(&self.asked)
    }

    fn index(within: u64) -> usize {
        usize::try_from(within).expect("an output fits in memory")
    }

    #[cfg(debug_assertions)]
    fn note_written(&mut self, range: Range<u64>) {
        assert!(
            self.written
                .iter()
                .all(|other| other.end <= range.start || range.end <= other.start),
            "{range:?} overlaps a write before it"
        );
        self.written.push(range);
    }

    #[cfg(not(debug_assertions))]
    fn note_written(&mut self, _range: Range<u64>) {}

    #[cfg(debug_assertions)]
    fn assert_asked_written(asked: &Range<u64>, written: &[Range<u64>]) {
        let mut written = written.to_vec();
        written.sort_by_key(|range| range.start);
        let mut covered = asked.start;
        for range in written {
            if range.start <= covered {
                covered = covered.max(range.end);
            }
        }
        assert!(
            covered >= asked.end,
            "{asked:?} written up to {covered} only",
        );
    }
}

/// Drops unwritten if a lent fill fails or is abandoned, poisoning the output.
#[derive(Debug)]
pub(super) struct OutputFill(Option<Arc<OutputMemory>>);

impl OutputFill {
    pub(super) fn finish(mut self) {
        self.0 = None;
    }
}

impl Drop for OutputFill {
    fn drop(&mut self) {
        if let Some(memory) = self.0.take() {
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
        // just-lent disk read (`note_written`); zeroing initializes it before slice-based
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
        fill.finish();
        drop(lent);
        output.copy_in(3 * PAGE, &[3; 50]);
        let bytes = output.into_bytes().unwrap();
        let mut expected = vec![1; PAGE as usize - 100];
        expected.extend(vec![2; 2 * PAGE as usize]);
        expected.extend(vec![3; 50]);
        assert_eq!(bytes, expected);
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
    #[cfg(debug_assertions)]
    fn overlapping_writes_are_refused() {
        let mut output = ReadOutput::new(0..2 * PAGE).unwrap();
        let (_lent, _fill) = output.lend(0..PAGE).unwrap();
        output.copy_in(PAGE - 1, &[0; 2]);
    }
}
