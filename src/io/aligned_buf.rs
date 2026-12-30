#[cfg(any(test, feature = "__fuzz"))]
use std::alloc::Layout;
#[cfg(any(test, feature = "__fuzz"))]
use std::alloc::alloc_zeroed;
#[cfg(any(test, feature = "__fuzz"))]
use std::alloc::dealloc;
use std::any::Any;
use std::num::NonZeroU32;
use std::ptr::NonNull;
use std::sync::Arc;

use crate::PAGE_SIZE;
#[cfg(any(test, feature = "__fuzz"))]
use crate::io::error::Error;
#[cfg(any(test, feature = "__fuzz"))]
use crate::io::error::Result;

#[derive(Debug)]
pub(crate) struct AlignedBuf {
    ptr: NonNull<u8>,
    len_u32: NonZeroU32,
    memory: BufMemory,
}

#[derive(Debug)]
enum BufMemory {
    #[cfg(any(test, feature = "__fuzz"))]
    Owned(Layout),
    Lent {
        _guard: Arc<dyn Any + Send + Sync>,
    },
}

// SAFETY: the bytes are mutated only through `&mut self`, and a lent buffer's guard is `Send`.
unsafe impl Send for AlignedBuf {}

impl AlignedBuf {
    #[cfg(any(test, feature = "__fuzz"))]
    pub(crate) fn new_zeroed(len_u32: NonZeroU32) -> Result<Self> {
        let len = len_u32.get() as usize;
        let layout = Layout::from_size_align(len, PAGE_SIZE)
            .map_err(|_| Error::InvalidArgument("invalid aligned buffer layout"))?;
        let ptr = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(ptr).ok_or_else(|| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                "aligned allocation failed",
            ))
        })?;
        Ok(Self {
            ptr,
            len_u32,
            memory: BufMemory::Owned(layout),
        })
    }

    /// Safety: `ptr` is page-aligned and valid for `len_u32` bytes while `guard` lives; only the
    /// buffer's I/O writes them, but others may read them alongside its reads, so never slice it.
    pub(crate) unsafe fn lent(
        ptr: NonNull<u8>,
        len_u32: NonZeroU32,
        guard: Arc<dyn Any + Send + Sync>,
    ) -> Self {
        debug_assert!((ptr.as_ptr() as usize).is_multiple_of(PAGE_SIZE));
        Self {
            ptr,
            len_u32,
            memory: BufMemory::Lent { _guard: guard },
        }
    }

    #[allow(clippy::len_without_is_empty)]
    pub(crate) fn len(&self) -> usize {
        self.len_u32.get() as usize
    }

    pub(crate) fn len_u32(&self) -> u32 {
        self.len_u32.get()
    }

    pub(crate) fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }

    pub(crate) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    #[cfg(any(test, feature = "__fuzz"))]
    pub(crate) fn as_slice(&self) -> &[u8] {
        debug_assert!(
            self.is_owned(),
            "a lent buffer is only touched by raw pointers"
        );
        unsafe { std::slice::from_raw_parts(self.as_ptr(), self.len()) }
    }

    #[cfg(test)]
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        debug_assert!(
            self.is_owned(),
            "a lent buffer is only touched by raw pointers"
        );
        unsafe { std::slice::from_raw_parts_mut(self.as_mut_ptr(), self.len()) }
    }

    pub(crate) fn copy_in(&mut self, at: usize, bytes: &[u8]) {
        assert!(
            at.checked_add(bytes.len())
                .is_some_and(|end| end <= self.len()),
            "{} bytes at {at} fit in {}",
            bytes.len(),
            self.len()
        );
        // SAFETY: in bounds as asserted; `&mut self` and the lender's promise make this the one writer.
        unsafe {
            self.as_mut_ptr()
                .add(at)
                .copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
        }
    }

    #[cfg(any(test, feature = "__fuzz"))]
    fn is_owned(&self) -> bool {
        matches!(self.memory, BufMemory::Owned(_))
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        match self.memory {
            #[cfg(any(test, feature = "__fuzz"))]
            BufMemory::Owned(layout) => unsafe { dealloc(self.ptr.as_ptr(), layout) },
            BufMemory::Lent { .. } => {}
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use super::*;

    struct PageAlignedGuard {
        ptr: NonNull<u8>,
        layout: Layout,
        dropped: Arc<AtomicBool>,
    }

    // SAFETY: owns an exclusively allocated heap buffer freed only when the final `Arc` drops.
    unsafe impl Send for PageAlignedGuard {}
    unsafe impl Sync for PageAlignedGuard {}

    impl PageAlignedGuard {
        fn new(len: usize, dropped: Arc<AtomicBool>) -> Arc<Self> {
            let layout = Layout::from_size_align(len, PAGE_SIZE).expect("valid page layout");
            let ptr = NonNull::new(unsafe { alloc_zeroed(layout) }).expect("heap allocation");
            Arc::new(Self {
                ptr,
                layout,
                dropped,
            })
        }

        fn ptr(&self) -> NonNull<u8> {
            self.ptr
        }
    }

    impl Drop for PageAlignedGuard {
        fn drop(&mut self) {
            unsafe {
                dealloc(self.ptr.as_ptr(), self.layout);
            }
            self.dropped.store(true, Ordering::Release);
        }
    }

    #[test]
    fn new_zeroed_is_page_aligned_zero_filled_and_supports_copy_in_and_slices() {
        let len_bytes = 2 * PAGE_SIZE;
        let len_u32 = NonZeroU32::new(len_bytes as u32).unwrap();
        let mut buf = AlignedBuf::new_zeroed(len_u32).unwrap();

        assert_eq!(buf.len(), len_bytes);
        assert_eq!(buf.len_u32(), len_bytes as u32);
        assert!((buf.as_ptr() as usize).is_multiple_of(PAGE_SIZE));
        assert!(buf.as_slice().iter().all(|&b| b == 0));

        buf.copy_in(0, b"header");
        buf.copy_in(PAGE_SIZE - 3, b"cross-page");
        buf.copy_in(len_bytes - 4, b"tail");
        buf.copy_in(len_bytes, &[]);
        buf.as_mut_slice()[16..20].copy_from_slice(b"edit");

        assert_eq!(&buf.as_slice()[..6], b"header");
        assert_eq!(&buf.as_slice()[6..16], &[0; 10]);
        assert_eq!(&buf.as_slice()[16..20], b"edit");
        assert_eq!(&buf.as_slice()[PAGE_SIZE - 3..PAGE_SIZE + 7], b"cross-page");
        assert_eq!(&buf.as_slice()[len_bytes - 4..], b"tail");
    }

    #[test]
    #[should_panic(expected = "fit in")]
    fn copy_in_panics_past_buffer_end() {
        let mut buf = AlignedBuf::new_zeroed(NonZeroU32::new(PAGE_SIZE as u32).unwrap()).unwrap();
        buf.copy_in(PAGE_SIZE - 2, b"abc");
    }

    #[test]
    #[should_panic(expected = "fit in")]
    fn copy_in_panics_on_overflowing_offset() {
        let mut buf = AlignedBuf::new_zeroed(NonZeroU32::new(PAGE_SIZE as u32).unwrap()).unwrap();
        buf.copy_in(usize::MAX, &[1]);
    }

    #[test]
    fn lent_writes_through_raw_pointers_and_retains_arc_guard_until_drop() {
        let len_bytes = 2 * PAGE_SIZE;
        let len_u32 = NonZeroU32::new(len_bytes as u32).unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = PageAlignedGuard::new(len_bytes, Arc::clone(&dropped));

        // SAFETY: `guard.ptr()` is page-aligned and valid for `len_bytes` while `guard` lives.
        let mut buf = unsafe { AlignedBuf::lent(guard.ptr(), len_u32, Arc::clone(&guard) as _) };
        drop(guard);
        assert!(
            !dropped.load(Ordering::Acquire),
            "AlignedBuf must retain the lent guard while alive"
        );

        // Write exclusively via `copy_in` and `as_mut_ptr` without forming `&[u8]` over lent pages.
        buf.copy_in(0, b"lent-head");
        buf.copy_in(PAGE_SIZE + 17, b"lent-interior");
        unsafe {
            buf.as_mut_ptr().add(64).write_bytes(0xA5, 8);
        }

        let mut head = [0u8; 9];
        let mut raw_fill = [0u8; 8];
        let mut interior = [0u8; 13];
        let mut untouched = [0u8; 8];
        unsafe {
            head.as_mut_ptr().copy_from_nonoverlapping(buf.as_ptr(), 9);
            raw_fill
                .as_mut_ptr()
                .copy_from_nonoverlapping(buf.as_ptr().add(64), 8);
            interior
                .as_mut_ptr()
                .copy_from_nonoverlapping(buf.as_ptr().add(PAGE_SIZE + 17), 13);
            untouched
                .as_mut_ptr()
                .copy_from_nonoverlapping(buf.as_ptr().add(128), 8);
        }
        assert_eq!(&head, b"lent-head");
        assert_eq!(raw_fill, [0xA5; 8]);
        assert_eq!(&interior, b"lent-interior");
        assert_eq!(untouched, [0; 8]);

        drop(buf);
        assert!(
            dropped.load(Ordering::Acquire),
            "lent guard must drop once AlignedBuf drops"
        );
    }
}
