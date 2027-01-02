//! An owner maps a region only if it can't shrink: shrunk, it would crash the owner with `SIGBUS`.

use std::any::Any;
use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use std::os::fd::AsFd;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use std::os::fd::BorrowedFd;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use std::os::fd::OwnedFd;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::PoisonError;

use bytes::Bytes;
use rustix::mm::MapFlags;
use rustix::mm::ProtFlags;

use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(in crate::cache::cache_stores::shared) type RegionDescriptor = Arc<SharedMapping>;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
pub(in crate::cache::cache_stores::shared) type RegionDescriptor = OwnedFd;

use crate::PAGE_SIZE_U64;
use crate::cache::read_output::ReadOutput;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache::cache_stores::shared) struct SpanName {
    offset: u64,
    len: u64,
}

impl SpanName {
    pub(in crate::cache::cache_stores::shared) fn new(offset: u64, len: u64) -> Self {
        Self { offset, len }
    }

    pub(in crate::cache::cache_stores::shared) fn offset(self) -> u64 {
        self.offset
    }

    pub(in crate::cache::cache_stores::shared) fn len(self) -> u64 {
        self.len
    }

    /// Each output starts on the next page after its predecessor.
    pub(in crate::cache::cache_stores::shared) fn take_output(
        &mut self,
        asked: &Range<u64>,
    ) -> Result<Self> {
        let len = ReadOutput::padded_len(asked)?;
        let part = Self::new(self.offset, len);
        self.offset = self
            .offset
            .checked_add(len)
            .ok_or(Error::RangeOutOfBounds)?;
        self.len = self.len.checked_sub(len).ok_or(Error::RangeOutOfBounds)?;
        Ok(part)
    }

    pub(in crate::cache::cache_stores::shared) fn overlaps(self, other: Self) -> bool {
        let end = |span: Self| span.offset.saturating_add(span.len);
        self.len > 0 && other.len > 0 && self.offset < end(other) && other.offset < end(self)
    }
}

enum MappingBacking {
    Mmap,
    #[cfg(all(test, not(feature = "shuttle")))]
    Heap(std::alloc::Layout),
}

pub(in crate::cache::cache_stores::shared) struct SharedMapping {
    ptr: NonNull<u8>,
    len: usize,
    backing: MappingBacking,
}

// SAFETY: plain memory, valid until dropped; its holders order who writes which bytes when.
unsafe impl Send for SharedMapping {}
unsafe impl Sync for SharedMapping {}

impl SharedMapping {
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    fn map(memory: BorrowedFd<'_>, len: usize) -> io::Result<Self> {
        // SAFETY: a fresh mapping, at an address the kernel picks, aliases no memory of ours.
        let ptr = unsafe {
            rustix::mm::mmap(
                std::ptr::null_mut(),
                len,
                ProtFlags::READ | ProtFlags::WRITE,
                MapFlags::SHARED,
                memory,
                0,
            )?
        };
        let ptr = NonNull::new(ptr.cast()).ok_or(io::ErrorKind::OutOfMemory)?;
        Ok(Self {
            ptr,
            len,
            backing: MappingBacking::Mmap,
        })
    }

    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
    fn allocate(len: usize) -> io::Result<Self> {
        // SAFETY: a fresh private mapping owned until the final region drops.
        let ptr = unsafe {
            rustix::mm::mmap_anonymous(
                std::ptr::null_mut(),
                len,
                ProtFlags::READ | ProtFlags::WRITE,
                MapFlags::PRIVATE,
            )?
        };
        Ok(Self {
            ptr: NonNull::new(ptr.cast()).ok_or(io::ErrorKind::OutOfMemory)?,
            len,
            backing: MappingBacking::Mmap,
        })
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    fn heap_zeroed(len: usize) -> io::Result<Self> {
        if len == 0 || !len.is_multiple_of(crate::PAGE_SIZE) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "heap mapping size must be non-zero and page-aligned",
            ));
        }
        let layout = std::alloc::Layout::from_size_align(len, crate::PAGE_SIZE)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        // SAFETY: `layout` has non-zero page-aligned size.
        let ptr = NonNull::new(unsafe { std::alloc::alloc_zeroed(layout) })
            .ok_or(io::ErrorKind::OutOfMemory)?;
        Ok(Self {
            ptr,
            len,
            backing: MappingBacking::Heap(layout),
        })
    }

    /// # Safety
    /// The source and destination must span `len` disjoint bytes for reads and writes, respectively.
    unsafe fn copy_volatile(start: NonNull<u8>, mut dst: *mut u8, len: usize) {
        let word = size_of::<u128>();
        let mut src = start.as_ptr().cast_const();
        let mut remaining = len;

        let prefix = src.align_offset(align_of::<u128>()).min(remaining);
        for _ in 0..prefix {
            // SAFETY: `src` stays within `start..start+len` and `dst` within the destination.
            unsafe {
                dst.write(src.read_volatile());
                src = src.add(1);
                dst = dst.add(1);
            }
        }
        remaining -= prefix;

        let words = remaining / word;
        debug_assert!(words == 0 || src.cast::<u128>().is_aligned());
        for _ in 0..words {
            // SAFETY: when `words > 0`, `prefix == align_offset(align_of::<u128>())`, so `src`
            // is `u128`-aligned with at least `word` bytes left, and `dst` has at least `word`
            // bytes left in the destination.
            unsafe {
                dst.cast::<u128>()
                    .write_unaligned(src.cast::<u128>().read_volatile());
                src = src.add(word);
                dst = dst.add(word);
            }
        }
        remaining %= word;

        for _ in 0..remaining {
            // SAFETY: `src` stays within `start..start+len` and `dst` within the destination.
            unsafe {
                dst.write(src.read_volatile());
                src = src.add(1);
                dst = dst.add(1);
            }
        }
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The mapping bounds each span and its offsets."
    )]
    fn at(&self, span: SpanName) -> Option<NonNull<u8>> {
        let end = span.offset.checked_add(span.len)?;
        if end > self.len as u64 {
            return None;
        }
        // SAFETY: the span lies within the mapping.
        Some(unsafe { self.ptr.add(span.offset as usize) })
    }
}

impl Drop for SharedMapping {
    fn drop(&mut self) {
        match self.backing {
            MappingBacking::Mmap => {
                // SAFETY: mapped by `map` or `allocate` with this length; every pointer into it holds the mapping.
                unsafe {
                    let _ = rustix::mm::munmap(self.ptr.as_ptr().cast(), self.len);
                }
            }
            #[cfg(all(test, not(feature = "shuttle")))]
            MappingBacking::Heap(layout) => {
                // SAFETY: allocated by `alloc_zeroed` with `layout`; all borrows ended before final drop.
                unsafe {
                    std::alloc::dealloc(self.ptr.as_ptr(), layout);
                }
            }
        }
    }
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
enum RegionBacking {
    SharedMemory(OwnedFd),
    #[cfg(all(test, not(feature = "shuttle")))]
    Heap,
}

pub(in crate::cache::cache_stores::shared) struct ClientRegion {
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    backing: RegionBacking,
    mapping: Arc<SharedMapping>,
    free: Mutex<FreeSpans>,
    // The allocator publishes a hint for output retention under the same lock.
    free_pages: AtomicU64,
    reserve_pages: u64,
    zero_copy_min_bytes: usize,
}

#[cfg(all(
    any(target_os = "linux", test),
    not(all(feature = "shuttle", any(test, t4_simulated)))
))]
impl ClientRegion {
    // First fit reuses the low pages. Keep the first 8 MiB hot across large reads.
    pub(in crate::cache::cache_stores::shared) const HOT_BYTES: u64 = 8 << 20;

    fn punch_range(first_page: u64, pages: u64) -> Option<Range<u64>> {
        let start = first_page * PAGE_SIZE_U64;
        let len = pages * PAGE_SIZE_U64;
        let end = start + len;
        (len >= 2 << 20 && end > Self::HOT_BYTES).then_some(start.max(Self::HOT_BYTES)..end)
    }
}

impl ClientRegion {
    pub(in crate::cache::cache_stores::shared) fn zero_copy_min_bytes(&self) -> usize {
        self.zero_copy_min_bytes
    }

    /// Pages take memory only once touched.
    pub(in crate::cache::cache_stores::shared) const BYTES: u64 = 1 << 30;

    fn new(
        mapping: Arc<SharedMapping>,
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))] backing: RegionBacking,
    ) -> Arc<Self> {
        let pages = mapping.len as u64 / PAGE_SIZE_U64;
        Arc::new(Self {
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            backing,
            mapping,
            free: Mutex::new(FreeSpans::new(pages)),
            free_pages: AtomicU64::new(pages),
            reserve_pages: (pages / 8).max(1),
            zero_copy_min_bytes: 0,
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "Only the new connection owns the region."
    )]
    pub(in crate::cache::cache_stores::shared) fn set_zero_copy_min_bytes(
        self: &mut Arc<Self>,
        min_bytes: usize,
    ) {
        Arc::get_mut(self)
            .expect("the new connection owns the region")
            .zero_copy_min_bytes = min_bytes;
    }

    #[cfg_attr(
        not(all(feature = "shuttle", any(test, t4_simulated))),
        expect(
            clippy::cast_possible_truncation,
            reason = "The mapping bounds each span and its offsets."
        )
    )]
    pub(in crate::cache::cache_stores::shared) fn make() -> io::Result<Arc<Self>> {
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        {
            let memory = Self::shared_memory()?;
            let mapping = SharedMapping::map(memory.as_fd(), Self::BYTES as usize)?;
            Ok(Self::new(
                Arc::new(mapping),
                RegionBacking::SharedMemory(memory),
            ))
        }
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        {
            Self::with_bytes(Self::BYTES)
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    fn heap_pair(pages: u64) -> io::Result<(Arc<Self>, Arc<OwnerRegion>)> {
        let len = usize::try_from(pages.saturating_mul(PAGE_SIZE_U64))
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let mapping = Arc::new(SharedMapping::heap_zeroed(len)?);
        let client = Self::new(Arc::clone(&mapping), RegionBacking::Heap);
        let owner = Arc::new(OwnerRegion {
            mapping,
            active: Mutex::default(),
        });
        Ok((client, owner))
    }

    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
    pub(in crate::cache::cache_stores::shared) fn with_bytes(bytes: u64) -> io::Result<Arc<Self>> {
        if bytes == 0 || !bytes.is_multiple_of(PAGE_SIZE_U64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "simulated region size must be non-zero and page-aligned",
            ));
        }
        let len =
            usize::try_from(bytes).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let mapping = SharedMapping::allocate(len)?;
        Ok(Self::new(Arc::new(mapping)))
    }

    #[cfg(all(
        any(target_os = "linux", target_os = "freebsd"),
        not(all(feature = "shuttle", any(test, t4_simulated)))
    ))]
    fn shared_memory() -> io::Result<OwnedFd> {
        use rustix::fs::MemfdFlags;
        use rustix::fs::SealFlags;
        let flags = MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING;
        let memory = rustix::fs::memfd_create("t4-region", flags)?;
        rustix::fs::ftruncate(&memory, Self::BYTES)?;
        let seals = SealFlags::SHRINK | SealFlags::GROW | SealFlags::SEAL;
        rustix::fs::fcntl_add_seals(&memory, seals)?;
        Ok(memory)
    }

    // Android lacks POSIX shared memory.
    #[cfg(all(
        target_os = "android",
        not(all(feature = "shuttle", any(test, t4_simulated)))
    ))]
    fn shared_memory() -> io::Result<OwnedFd> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// Unlinked once open, so no other process opens it by name.
    #[cfg(all(
        not(any(target_os = "linux", target_os = "freebsd", target_os = "android")),
        not(all(feature = "shuttle", any(test, t4_simulated)))
    ))]
    fn shared_memory() -> io::Result<OwnedFd> {
        use rustix::fs::Mode;
        use rustix::shm::OFlags;
        use rustix::shm::{self};
        const NAME_TRIES: u32 = 16;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.subsec_nanos());
        for attempt in 0..NAME_TRIES {
            // macOS keeps a name to 31 bytes: this one is 25 at most.
            let name = format!("/t4-{}-{now:x}-{attempt}", std::process::id());
            let flags = OFlags::CREATE | OFlags::EXCL | OFlags::RDWR;
            match shm::open(name.as_str(), flags, Mode::RUSR | Mode::WUSR) {
                Ok(memory) => {
                    shm::unlink(name.as_str())?;
                    rustix::fs::ftruncate(&memory, Self::BYTES)?;
                    return Ok(memory);
                }
                // Another region of this process's took the name.
                Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(io::ErrorKind::AlreadyExists.into())
    }

    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    pub(in crate::cache::cache_stores::shared) fn descriptor(&self) -> BorrowedFd<'_> {
        match &self.backing {
            RegionBacking::SharedMemory(memory) => memory.as_fd(),
            #[cfg(all(test, not(feature = "shuttle")))]
            RegionBacking::Heap => unreachable!("heap-backed test regions have no OS fd"),
        }
    }

    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
    pub(in crate::cache::cache_stores::shared) fn descriptor(&self) -> RegionDescriptor {
        Arc::clone(&self.mapping)
    }

    pub(in crate::cache::cache_stores::shared) fn span(
        self: &Arc<Self>,
        len: u64,
    ) -> Option<RegionSpan> {
        let pages = len.div_ceil(PAGE_SIZE_U64).max(1);
        let first_page = {
            let mut free = self.free();
            let first = free.take(pages)?;
            self.free_pages.store(free.free_pages, Ordering::Relaxed);
            first
        };
        Some(RegionSpan {
            region: Arc::clone(self),
            first_page,
            pages,
            left_to_owner: AtomicBool::new(false),
        })
    }

    /// Release cold pages before another span can take them.
    fn give_back(&self, first_page: u64, pages: u64) {
        #[cfg(all(
            target_os = "linux",
            not(all(feature = "shuttle", any(test, t4_simulated)))
        ))]
        if let RegionBacking::SharedMemory(memory) = &self.backing
            && let Some(range) = Self::punch_range(first_page, pages)
        {
            use rustix::fs::FallocateFlags;
            // Unpunched, the memory stays taken; the next span overwrites the bytes.
            let _ = rustix::fs::fallocate(
                memory,
                FallocateFlags::PUNCH_HOLE | FallocateFlags::KEEP_SIZE,
                range.start,
                range.end - range.start,
            );
        }
        let mut free = self.free();
        free.give_back(first_page, pages);
        self.free_pages.store(free.free_pages, Ordering::Relaxed);
    }

    /// Writes the bytes `span` names, as a client may at any time, lent or not.
    #[cfg(all(
        feature = "shuttle",
        feature = "object-store",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The mapping bounds each span and its offsets."
    )]
    pub(in crate::cache::cache_stores::shared) fn scribble(&self, span: SpanName, byte: u8) {
        if let Some(start) = self.mapping.at(span) {
            // SAFETY: within the mapping, which the owner reads as another process's bytes.
            unsafe { start.as_ptr().write_bytes(byte, span.len as usize) };
        }
    }

    /// The owner keeps its mapping until every I/O into the region completes.
    #[cfg(all(
        feature = "shuttle",
        feature = "object-store",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    pub(in crate::cache::cache_stores::shared) fn lent_to_owner(&self) -> bool {
        Arc::strong_count(&self.mapping) > 1
    }

    #[cfg(all(
        feature = "shuttle",
        feature = "object-store",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    pub(in crate::cache::cache_stores::shared) fn total_pages(&self) -> u64 {
        self.mapping.len as u64 / PAGE_SIZE_U64
    }

    #[cfg(any(test, all(feature = "shuttle", feature = "__fuzz", t4_simulated)))]
    pub(in crate::cache::cache_stores::shared) fn free_pages(&self) -> u64 {
        self.free().runs.values().sum()
    }

    #[cfg(all(test, feature = "shuttle", feature = "object-store"))]
    pub(in crate::cache::cache_stores::shared) fn holds(&self, bytes: &[u8]) -> bool {
        let start = self.mapping.ptr.as_ptr() as usize;
        let at = bytes.as_ptr() as usize;
        start <= at && at + bytes.len() <= start + self.mapping.len
    }

    fn free(&self) -> MutexGuard<'_, FreeSpans> {
        self.free.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Lent to the owner, it must be kept until the owner says it's done with it.
pub(in crate::cache::cache_stores::shared) struct RegionSpan {
    region: Arc<ClientRegion>,
    first_page: u64,
    pages: u64,
    left_to_owner: AtomicBool,
}

impl RegionSpan {
    pub(in crate::cache::cache_stores::shared) fn name(&self) -> SpanName {
        SpanName::new(self.first_page * PAGE_SIZE_U64, self.pages * PAGE_SIZE_U64)
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::expect_used,
        reason = "The mapping bounds each span and its offsets."
    )]
    pub(in crate::cache::cache_stores::shared) fn copy_in(&mut self, at: usize, bytes: &[u8]) {
        let name = self.name();
        assert!(
            at.checked_add(bytes.len())
                .is_some_and(|end| end <= name.len() as usize),
            "{} bytes from {at} lie within the span",
            bytes.len()
        );
        let start = self
            .region
            .mapping
            .at(name)
            .expect("a span lies within its region");
        // SAFETY: within this span, this one's alone; it's lent to the owner only once written.
        unsafe {
            start
                .add(at)
                .as_ptr()
                .copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
        }
    }
}

impl RegionSpan {
    #[cfg(all(test, feature = "shuttle", feature = "object-store"))]
    pub(in crate::cache::cache_stores::shared) fn into_bytes(self, within: Range<usize>) -> Bytes {
        Arc::new(self).into_shared_bytes(within)
    }

    pub(in crate::cache::cache_stores::shared) fn copy_below(&self) -> usize {
        if self.region.free_pages.load(Ordering::Relaxed) >= self.region.reserve_pages {
            self.region.zero_copy_min_bytes
        } else {
            usize::MAX
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    fn into_output_bytes(self: Arc<Self>, asked: Range<u64>) -> Option<Bytes> {
        let min = self.copy_below();
        let name = self.name();
        self.output_bytes(name, asked, min)
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The mapping bounds each span and its offsets."
    )]
    pub(in crate::cache::cache_stores::shared) fn output_bytes(
        self: Arc<Self>,
        part: SpanName,
        asked: Range<u64>,
        copy_below: usize,
    ) -> Option<Bytes> {
        let at = (asked.start % PAGE_SIZE_U64) as usize;
        let len = usize::try_from(asked.end.checked_sub(asked.start)?).ok()?;
        let within = at..at.checked_add(len)?;
        let base = usize::try_from(part.offset.checked_sub(self.name().offset)?).ok()?;
        if within.end > part.len() as usize
            || base.checked_add(part.len() as usize)? > self.name().len() as usize
        {
            return None;
        }
        if len == 0 {
            return Some(Bytes::new());
        }
        if len >= copy_below {
            return Some(self.into_shared_bytes(base + at..base + within.end));
        }
        let Ok(mut out) = ReadOutput::new(asked.clone()) else {
            return Some(self.into_shared_bytes(base + at..base + within.end));
        };
        let start = self.region.mapping.at(part)?;
        let page = asked.start - at as u64;
        let (mut buf, fill) = out
            .lend(page..page + ReadOutput::padded_len(&asked).ok()?)
            .ok()?;
        // SAFETY: The span covers `within`. The fresh loan covers the same range
        // plus both margins. Initialize all three parts before the fill completes.
        unsafe {
            let dst = buf.as_mut_ptr();
            dst.write_bytes(0, at);
            SharedMapping::copy_volatile(start.add(at), dst.add(at), len);
            dst.add(within.end).write_bytes(0, buf.len() - within.end);
            fill.assume_filled();
        }
        drop(buf);
        // The protocol retains its own handle until Ended.
        drop(self);
        out.into_bytes()
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The mapping bounds each span and its offsets."
    )]
    fn into_shared_bytes(self: Arc<Self>, within: Range<usize>) -> Bytes {
        assert!(
            within.end <= self.name().len() as usize,
            "{within:?} lie within the span"
        );
        Bytes::from_owner(ServedSpan(self)).slice(within)
    }

    /// Marks the span so dropping its final handle skips freeing or hole-punching its pages: the
    /// owner may still touch them. Their memory goes once both processes have unmapped the region.
    pub(in crate::cache::cache_stores::shared) fn leave_to_owner(&self) {
        self.left_to_owner.store(true, Ordering::Release);
    }
}

impl Drop for RegionSpan {
    fn drop(&mut self) {
        if !self.left_to_owner.load(Ordering::Acquire) {
            self.region.give_back(self.first_page, self.pages);
        }
    }
}

struct ServedSpan(Arc<RegionSpan>);

impl AsRef<[u8]> for ServedSpan {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::expect_used,
        reason = "The mapping bounds each span and its offsets."
    )]
    fn as_ref(&self) -> &[u8] {
        let name = self.0.name();
        let start = self
            .0
            .region
            .mapping
            .at(name)
            .expect("a span lies within its region");
        // SAFETY: in the held mapping; no one writes it now, and a rogue owner only garbles it.
        unsafe { std::slice::from_raw_parts(start.as_ptr(), name.len() as usize) }
    }
}

pub(in crate::cache::cache_stores::shared) struct OwnerRegion {
    mapping: Arc<SharedMapping>,
    active: Mutex<BTreeMap<u64, u64>>,
}

struct ActiveOwnerSpan {
    region: Arc<OwnerRegion>,
    span: SpanName,
}

impl Drop for ActiveOwnerSpan {
    fn drop(&mut self) {
        self.region.leave_span(self.span);
    }
}

pub(in crate::cache::cache_stores::shared) struct BorrowedOwnerSpan<'a> {
    region: &'a OwnerRegion,
    span: SpanName,
    start: NonNull<u8>,
    copied: usize,
}

impl BorrowedOwnerSpan<'_> {
    /// The client can change its bytes at any time. Only the private
    /// snapshot permits a slice. The guard excludes owner writes.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The mapping bounds each span and its offsets."
    )]
    pub(in crate::cache::cache_stores::shared) fn copy_staged_into<'a>(
        &mut self,
        out: &'a mut Vec<u8>,
    ) -> Option<&'a [u8]> {
        let left = self.span.len as usize - self.copied;
        if left == 0 {
            return None;
        }
        // Reserve the full chunk even if the first piece is a short tail.
        const CHUNK: usize = 16 << 10;
        let len = left.min(CHUNK);
        out.clear();
        out.reserve(CHUNK);
        // SAFETY: enter_span checked the full range. The guard keeps the
        // mapping alive. The volatile copy initializes len reserved bytes.
        unsafe {
            SharedMapping::copy_volatile(self.start.add(self.copied), out.as_mut_ptr(), len);
            out.set_len(len);
        }
        self.copied += len;
        Some(out)
    }
}

impl Drop for BorrowedOwnerSpan<'_> {
    fn drop(&mut self) {
        self.region.leave_span(self.span);
    }
}

impl OwnerRegion {
    const MOST_BYTES: u64 = 16 << 30;

    #[cfg(test)]
    pub(in crate::cache::cache_stores::shared) fn test_page() -> Arc<Self> {
        #[cfg(not(feature = "shuttle"))]
        let mapping = SharedMapping::heap_zeroed(crate::PAGE_SIZE).unwrap();
        #[cfg(feature = "shuttle")]
        let mapping = SharedMapping::allocate(crate::PAGE_SIZE).unwrap();
        Arc::new(Self {
            mapping: Arc::new(mapping),
            active: Mutex::default(),
        })
    }

    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    pub(in crate::cache::cache_stores::shared) fn accept(memory: OwnedFd) -> Result<Self> {
        let bytes = Self::verified_size(&memory)?;
        let mapping = SharedMapping::map(memory.as_fd(), bytes)?;
        Ok(Self {
            mapping: Arc::new(mapping),
            active: Mutex::default(),
        })
    }

    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
    pub(in crate::cache::cache_stores::shared) fn accept(
        mapping: RegionDescriptor,
    ) -> Result<Self> {
        let bytes = mapping.len as u64;
        if bytes == 0 || !bytes.is_multiple_of(PAGE_SIZE_U64) || bytes > Self::MOST_BYTES {
            return Err(Self::refused("of a size no region has"));
        }
        Ok(Self {
            mapping,
            active: Mutex::default(),
        })
    }

    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    fn checked_size(memory: &OwnedFd) -> Result<usize> {
        let bytes = u64::try_from(rustix::fs::fstat(memory).map_err(io::Error::from)?.st_size)
            .map_err(|_| Self::refused("of a negative size"))?;
        if bytes == 0 || !bytes.is_multiple_of(PAGE_SIZE_U64) || bytes > Self::MOST_BYTES {
            return Err(Self::refused("of a size no region has"));
        }
        usize::try_from(bytes).map_err(|_| Self::refused("of a size no region has"))
    }

    /// Check the seal before `fstat`. A peer can shrink the region before it adds the seal.
    #[cfg(all(
        any(target_os = "linux", target_os = "freebsd"),
        not(all(feature = "shuttle", any(test, t4_simulated)))
    ))]
    fn verified_size(memory: &OwnedFd) -> Result<usize> {
        use rustix::fs::SealFlags;
        let seals = rustix::fs::fcntl_get_seals(memory)
            .map_err(|_| Self::refused("that takes no seals: not a memfd"))?;
        if !seals.contains(SealFlags::SHRINK) {
            return Err(Self::refused("not sealed against shrinking"));
        }
        // Unreserved huge pages on hugetlbfs can cause SIGBUS.
        #[cfg(target_os = "linux")]
        {
            let fs = rustix::fs::fstatfs(memory).map_err(io::Error::from)?;
            if i128::from(fs.f_type) != i128::from(libc::TMPFS_MAGIC) {
                return Err(Self::refused("not backed by regular tmpfs"));
            }
        }
        Self::checked_size(memory)
    }

    /// A sized POSIX shared memory object refuses any `ftruncate`, even to its own size,
    /// which a regular file takes; to its own size it changes nothing either way.
    #[cfg(all(
        not(any(target_os = "linux", target_os = "freebsd")),
        not(all(feature = "shuttle", any(test, t4_simulated)))
    ))]
    fn verified_size(memory: &OwnedFd) -> Result<usize> {
        let bytes = Self::checked_size(memory)?;
        match rustix::fs::ftruncate(memory, bytes as u64) {
            Err(rustix::io::Errno::INVAL) => Ok(bytes),
            Ok(()) => Err(Self::refused("that takes an ftruncate: it could shrink")),
            Err(error) => Err(io::Error::from(error).into()),
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    fn contains(&self, span: SpanName) -> Result<()> {
        self.mapping
            .at(span)
            .map(|_| ())
            .ok_or_else(|| Self::refused("span: past its end"))
    }

    pub(in crate::cache::cache_stores::shared) fn borrow_staged(
        &self,
        span: SpanName,
    ) -> Result<BorrowedOwnerSpan<'_>> {
        Ok(BorrowedOwnerSpan {
            region: self,
            span,
            start: self.enter_span(span)?,
            copied: 0,
        })
    }

    fn claim_span(self: &Arc<Self>, span: SpanName) -> Result<ActiveOwnerSpan> {
        self.enter_span(span)?;
        Ok(ActiveOwnerSpan {
            region: Arc::clone(self),
            span,
        })
    }

    fn enter_span(&self, span: SpanName) -> Result<NonNull<u8>> {
        let memory = self
            .mapping
            .at(span)
            .ok_or_else(|| Self::refused("span: past its end"))?;
        let start = span.offset;
        let end = start + span.len;
        let mut active = self.active();
        if Self::has_overlap(&active, start, end) {
            return Err(Self::refused("span: overlaps an active span"));
        }
        if span.len > 0 {
            active.insert(start, end);
        }
        Ok(memory)
    }

    fn leave_span(&self, span: SpanName) {
        if span.len > 0 {
            let removed = self.active().remove(&span.offset);
            debug_assert_eq!(removed, Some(span.offset + span.len));
        }
    }

    fn has_overlap(active: &BTreeMap<u64, u64>, start: u64, end: u64) -> bool {
        start < end
            && active
                .range(..end)
                .next_back()
                .is_some_and(|(_, &existing_end)| existing_end > start)
    }

    fn active(&self) -> MutexGuard<'_, BTreeMap<u64, u64>> {
        self.active.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The mapping bounds each span and its offsets."
    )]
    pub(in crate::cache::cache_stores::shared) fn copy_staged(
        &self,
        span: SpanName,
    ) -> Result<Bytes> {
        let mut source = self.borrow_staged(span)?;
        let mut scratch = Vec::new();
        let mut out = Vec::with_capacity(span.len as usize);
        while let Some(chunk) = source.copy_staged_into(&mut scratch) {
            out.extend_from_slice(chunk);
        }
        Ok(out.into())
    }

    /// `keeper` is held till the output and every buffer it lends drop: the span is done then.
    /// Page-aligned only: the output lends its pages to reads from disk, past the page cache.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::expect_used,
        reason = "The mapping bounds each span and its offsets."
    )]
    pub(in crate::cache::cache_stores::shared) fn output(
        self: &Arc<Self>,
        span: SpanName,
        asked: Range<u64>,
        keeper: impl Any + Send + Sync,
    ) -> Result<ReadOutput> {
        if !span.offset.is_multiple_of(PAGE_SIZE_U64) {
            return Err(Self::refused("span: off a page boundary"));
        }
        let active_span = self.claim_span(span)?;
        let memory = self
            .mapping
            .at(span)
            .expect("claim_span validated span bounds");
        // `active_span` drops before `keeper` so the span releases before `Ended` is queued.
        let kept = Box::new((active_span, keeper));
        // SAFETY: page-aligned, in the mapping `kept` holds, exclusively claimed by
        // `active_span` until `ReadOutput` and every buffer it lends drop (decision 8).
        unsafe { ReadOutput::over(asked, memory, span.len() as usize, kept) }
    }

    fn refused(why: &str) -> Error {
        Error::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a client's region {why}"),
        ))
    }
}

struct FreeSpans {
    free_pages: u64,
    runs: BTreeMap<u64, u64>,
}

impl FreeSpans {
    fn new(pages: u64) -> Self {
        Self {
            free_pages: pages,
            runs: BTreeMap::from([(0, pages)]),
        }
    }

    fn take(&mut self, pages: u64) -> Option<u64> {
        let (&first, &run) = self.runs.iter().find(|&(_, &run)| run >= pages)?;
        self.free_pages -= pages;
        self.runs.remove(&first);
        if run > pages {
            self.runs.insert(first + pages, run - pages);
        }
        Some(first)
    }

    fn give_back(&mut self, mut first: u64, mut pages: u64) {
        self.free_pages += pages;
        if let Some((&before, &run)) = self.runs.range(..first).next_back() {
            debug_assert!(before + run <= first, "pages given back twice");
            if before + run == first {
                self.runs.remove(&before);
                first = before;
                pages += run;
            }
        }
        if let Some(after) = self.runs.remove(&(first + pages)) {
            pages += after;
        }
        debug_assert!(
            self.runs.range(first..first + pages).next().is_none(),
            "pages given back twice"
        );
        self.runs.insert(first, pages);
    }
}

#[cfg(test)]
#[cfg(not(feature = "shuttle"))]
mod tests;
