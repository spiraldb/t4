#[cfg(any(miri, loom, not(any(unix, windows))))]
use std::alloc::Layout;
#[cfg(any(miri, loom, not(any(unix, windows))))]
use std::alloc::alloc_zeroed;
#[cfg(any(miri, loom, not(any(unix, windows))))]
use std::alloc::dealloc;
use std::any::Any;
use std::num::NonZeroU32;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
#[cfg(all(unix, not(any(miri, loom))))]
use rustix::mm::MapFlags;
#[cfg(all(unix, not(any(miri, loom))))]
use rustix::mm::ProtFlags;
#[cfg(all(windows, not(any(miri, loom))))]
use windows_sys::Win32::System::Memory::MEM_COMMIT;
#[cfg(all(windows, not(any(miri, loom))))]
use windows_sys::Win32::System::Memory::MEM_RELEASE;
#[cfg(all(windows, not(any(miri, loom))))]
use windows_sys::Win32::System::Memory::MEM_RESERVE;
#[cfg(all(windows, not(any(miri, loom))))]
use windows_sys::Win32::System::Memory::PAGE_READWRITE;
#[cfg(all(windows, not(any(miri, loom))))]
use windows_sys::Win32::System::Memory::VirtualAlloc;
#[cfg(all(windows, not(any(miri, loom))))]
use windows_sys::Win32::System::Memory::VirtualFree;

#[cfg(any(
    all(test, feature = "shuttle"),
    feature = "__fuzz",
    feature = "simulation"
))]
use super::chunks::ChunkAtRestError;
use super::chunks::ChunkLease;
use super::chunks::ChunkPin;
use super::chunks::ChunkTable;
use super::chunks::ChunkTier;
use super::chunks::OwnedChunkHold;
use crate::PAGE_SIZE;
use crate::cache::BLOCK_SIZE;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::sync::Arc;

mod caller_pins;

use caller_pins::CallerPins;
use caller_pins::PromoteOutcome;

struct PoolInner {
    memory: Option<PoolMemory>,
    table: ChunkTable,
    caller_pins: CallerPins,
    // The builder sets this once before publication. Reads need no synchronization.
    zero_copy_min_bytes: AtomicUsize,
}

impl PoolInner {
    #[expect(
        clippy::expect_used,
        reason = "Only a nonempty pool can lease a chunk."
    )]
    fn chunk_start(&self, chunk: ChunkId) -> NonNull<u8> {
        self.memory
            .as_ref()
            .expect("a chunk requires a memory tier")
            .chunk_start(chunk)
    }

    fn zero_copy_min_bytes(&self) -> usize {
        self.zero_copy_min_bytes.load(Ordering::Relaxed)
    }

    // Only the last drain token releases the shared table hold and its pool share.
    #[inline]
    fn release_striped_chunk(self: &Arc<Self>, chunk: ChunkId) {
        // SAFETY: The last drain token owns the donation. The caller holds another Arc.
        unsafe { PinnedMemorySlice::unpin(Arc::as_ptr(self), chunk) };
    }

    fn drain_chunk(self: &Arc<Self>, chunk: ChunkId) {
        self.caller_pins
            .drain_chunk(chunk, |c| self.release_striped_chunk(c));
    }
}

pub(in crate::cache) struct MemoryPool {
    inner: Arc<PoolInner>,
}

impl MemoryPool {
    pub(in crate::cache) fn new(count: u32) -> Result<Self> {
        let inner = Arc::new(PoolInner {
            memory: NonZeroU32::new(count).map(PoolMemory::map).transpose()?,
            table: ChunkTable::new(count),
            caller_pins: CallerPins::new(count),
            zero_copy_min_bytes: AtomicUsize::new(0),
        });
        Ok(Self { inner })
    }

    pub(in crate::cache::storage) fn set_zero_copy_min_bytes(&self, min_bytes: usize) {
        self.inner
            .zero_copy_min_bytes
            .store(min_bytes, Ordering::Relaxed);
    }

    pub(in crate::cache) fn chunk_count(&self) -> u32 {
        self.inner.table.chunk_count()
    }

    pub(in crate::cache::storage) fn is_published(&self, chunk: ChunkId) -> bool {
        self.inner.table.is_published(chunk)
    }

    pub(in crate::cache) fn free_count(&self) -> u32 {
        self.inner.table.free_count()
    }

    #[cfg(test)]
    pub(in crate::cache) fn chunk_addr(&self, chunk: ChunkId) -> usize {
        self.inner.chunk_start(chunk).as_ptr() as usize
    }

    pub(in crate::cache) fn caller_pinned_chunks(&self) -> u32 {
        self.inner.caller_pins.pinned_chunks()
    }

    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    pub(in crate::cache::storage) fn blocks_at_rest(
        &self,
    ) -> std::result::Result<Vec<Option<BlockKey>>, ChunkAtRestError> {
        // Release any idle striped holds before inspecting `ChunkTable` at rest.
        for id in 0..self.chunk_count() {
            self.inner.drain_chunk(ChunkId::new(id));
        }
        self.inner.table.blocks_at_rest()
    }

    pub(in crate::cache) fn allocate(&self) -> Option<MemoryChunkWriter<'_>> {
        let inner = &self.inner;
        let lease = inner.table.allocate()?;
        inner.caller_pins.on_allocate(lease.chunk());
        Some(MemoryChunkWriter { lease, inner })
    }

    #[inline]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed stripe count fits u8."
    )]
    pub(in crate::cache) fn read(
        &self,
        chunk: ChunkId,
        block: BlockKey,
    ) -> Option<MemoryChunkReader<'_>> {
        let inner = &self.inner;
        let stripe = inner.caller_pins.current_stripe();
        let acquired = inner.caller_pins.try_acquire_striped_on(
            stripe,
            chunk,
            block,
            |c, key| inner.table.has_published_block(c, key),
            |c| inner.release_striped_chunk(c),
        );
        if let Some(stripe) = acquired {
            return Some(MemoryChunkReader {
                inner,
                hold: ReaderHold::Striped {
                    chunk,
                    block,
                    stripe,
                },
            });
        }
        self.read_from_table_on_stripe(chunk, block, stripe as u8)
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed stripe count fits u8."
    )]
    pub(in crate::cache) fn read_from_table(
        &self,
        chunk: ChunkId,
        block: BlockKey,
    ) -> Option<MemoryChunkReader<'_>> {
        self.read_from_table_on_stripe(chunk, block, self.inner.caller_pins.current_stripe() as u8)
    }

    fn read_from_table_on_stripe(
        &self,
        chunk: ChunkId,
        block: BlockKey,
        stripe: u8,
    ) -> Option<MemoryChunkReader<'_>> {
        let inner = &self.inner;
        Some(MemoryChunkReader::from_table_on_stripe(
            inner,
            inner.table.pin_block(chunk, block)?,
            stripe,
        ))
    }

    pub(in crate::cache) fn pin_for_eviction(
        &self,
        chunk: ChunkId,
    ) -> Option<MemoryChunkReader<'_>> {
        let inner = &self.inner;
        Some(MemoryChunkReader::from_table(
            inner,
            inner.table.pin(chunk)?,
        ))
    }
}

impl Drop for MemoryPool {
    fn drop(&mut self) {
        // Drain every chunk's striped mode: idle chunks drop their `Arc` share synchronously here;
        // chunks with live caller `Bytes` retain their `Arc` share until the last `Bytes` drops.
        for id in 0..self.chunk_count() {
            self.inner.drain_chunk(ChunkId::new(id));
        }
    }
}

impl ChunkTier for MemoryPool {
    fn chunk_table(&self) -> &ChunkTable {
        &self.inner.table
    }
}

pub(in crate::cache) struct MemoryChunkWriter<'pool> {
    lease: ChunkLease<'pool>,
    inner: &'pool Arc<PoolInner>,
}

impl<'pool> MemoryChunkWriter<'pool> {
    #[cfg(test)]
    pub(in crate::cache) fn bytes_mut(&mut self) -> &mut [u8] {
        let start = self.inner.chunk_start(self.lease.chunk());
        // SAFETY: leased to this writer alone; the slice borrows it, so it ends before `publish`.
        unsafe { std::slice::from_raw_parts_mut(start.as_ptr(), BLOCK_SIZE) }
    }

    #[cfg(test)]
    pub(in crate::cache) fn publish(self, block: BlockKey) -> MemoryChunkReader<'pool> {
        MemoryChunkReader::from_table(self.inner, self.lease.publish(block))
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::expect_used,
        reason = "A page-aligned block length fits u32."
    )]
    pub(in crate::cache) fn prepare_fill(
        self,
        actual_len: NonZeroU32,
    ) -> FillingMemoryChunk<'pool> {
        let actual = actual_len.get() as usize;
        assert!(
            actual <= BLOCK_SIZE,
            "a read fills one chunk's bytes or fewer"
        );
        let len_bytes = actual.next_multiple_of(PAGE_SIZE);
        let len = NonZeroU32::new(len_bytes as u32).expect("non-zero actual_len rounds up > 0");
        // A disk spill includes the last page. Clear any bytes from the previous block.
        if actual < len_bytes {
            let start = self.inner.chunk_start(self.lease.chunk());
            // SAFETY: `self` exclusively owns this unpublished chunk (`actual < len_bytes <= BLOCK_SIZE`).
            unsafe {
                start
                    .add(actual)
                    .as_ptr()
                    .write_bytes(0, len_bytes - actual);
            }
        }
        FillingMemoryChunk {
            lease: self.lease,
            inner: self.inner,
            len,
        }
    }

    pub(in crate::cache) fn lend_for_read(
        self,
        pool: &Arc<MemoryPool>,
        actual_len: NonZeroU32,
    ) -> (AlignedBuf, LentMemoryChunk<'pool>) {
        let fill = self.prepare_fill(actual_len);
        let start = fill.inner.chunk_start(fill.lease.chunk());
        let hold = fill.lease.hold_owned(pool);
        // SAFETY: The lease grants exclusive access to these pages. The hold pins them for I/O.
        let buffer = unsafe { AlignedBuf::lent(start, fill.len, Arc::new(hold)) };
        (buffer, LentMemoryChunk(fill))
    }
}

pub(in crate::cache) struct FillingMemoryChunk<'pool> {
    lease: ChunkLease<'pool>,
    inner: &'pool Arc<PoolInner>,
    len: NonZeroU32,
}

impl<'pool> FillingMemoryChunk<'pool> {
    pub(in crate::cache) fn copy_in(&mut self, offset: usize, src: &[u8]) {
        assert!(
            offset
                .checked_add(src.len())
                .is_some_and(|end| end <= self.len.get() as usize)
        );
        if !src.is_empty() {
            let start = self.inner.chunk_start(self.lease.chunk());
            // SAFETY: The lease grants exclusive access. The range fits in the leased pages.
            unsafe {
                start
                    .as_ptr()
                    .add(offset)
                    .copy_from_nonoverlapping(src.as_ptr(), src.len());
            }
        }
    }

    pub(in crate::cache) fn publish(self, block: BlockKey) -> MemoryChunkReader<'pool> {
        MemoryChunkReader::from_table(self.inner, self.lease.publish_with_len(block, self.len))
    }
}

pub(in crate::cache) struct LentMemoryChunk<'pool>(FillingMemoryChunk<'pool>);

impl<'pool> LentMemoryChunk<'pool> {
    pub(in crate::cache) fn publish(
        self,
        filled: AlignedBuf,
        block: BlockKey,
    ) -> MemoryChunkReader<'pool> {
        let fill = self.0;
        let start = fill.inner.chunk_start(fill.lease.chunk());
        assert_eq!(
            filled.as_ptr(),
            start.as_ptr().cast_const(),
            "a lent chunk publishes once its own buffer is back"
        );
        assert_eq!(
            filled.len_u32(),
            fill.len.get(),
            "a lent chunk publishes with its lent page length"
        );
        drop(filled);
        fill.publish(block)
    }
}

enum ReaderHold<'pool> {
    Table {
        pin: ChunkPin<'pool>,
        stripe: u8,
    },
    Striped {
        chunk: ChunkId,
        block: BlockKey,
        stripe: u8,
    },
}

pub(in crate::cache) struct MemoryChunkReader<'pool> {
    inner: &'pool Arc<PoolInner>,
    hold: ReaderHold<'pool>,
}

impl<'pool> MemoryChunkReader<'pool> {
    #[inline]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed stripe count fits u8."
    )]
    fn from_table(inner: &'pool Arc<PoolInner>, pin: ChunkPin<'pool>) -> Self {
        Self::from_table_on_stripe(inner, pin, inner.caller_pins.current_stripe() as u8)
    }

    #[inline]
    fn from_table_on_stripe(
        inner: &'pool Arc<PoolInner>,
        pin: ChunkPin<'pool>,
        stripe: u8,
    ) -> Self {
        Self {
            inner,
            hold: ReaderHold::Table { pin, stripe },
        }
    }
}

impl MemoryChunkReader<'_> {
    #[inline]
    pub(in crate::cache) fn chunk(&self) -> ChunkId {
        match &self.hold {
            ReaderHold::Table { pin, .. } => pin.chunk(),
            ReaderHold::Striped { chunk, .. } => *chunk,
        }
    }

    #[inline]
    pub(in crate::cache) fn block(&self) -> BlockKey {
        match &self.hold {
            ReaderHold::Table { pin, .. } => pin.block(),
            ReaderHold::Striped { block, .. } => *block,
        }
    }

    pub(in crate::cache::storage) fn write_len(&self) -> u32 {
        self.inner.table.initialized_len(self.chunk()).get()
    }

    pub(in crate::cache) fn lend_for_write(
        &self,
        pool: &Arc<MemoryPool>,
        with: impl Any + Send + Sync,
    ) -> AlignedBuf {
        let chunk = self.chunk();
        let (hold, len): (OwnedChunkHold<MemoryPool>, NonZeroU32) = match &self.hold {
            ReaderHold::Table { pin, .. } => (pin.hold_owned(pool), pin.initialized_len()),
            ReaderHold::Striped { .. } => (
                self.inner.table.hold_owned_pinned(chunk, pool),
                self.inner.table.initialized_len(chunk),
            ),
        };
        let start = self.inner.chunk_start(chunk);
        // SAFETY: page-aligned whole pages; `hold` keeps it unfreed and mapped; nothing writes it.
        unsafe { AlignedBuf::lent(start, len, Arc::new((hold, with))) }
    }

    /// All `BLOCK_SIZE` bytes: only the block's length of them are `block`'s.
    #[inline]
    pub(in crate::cache) fn bytes(&self) -> &[u8] {
        let start = self.inner.chunk_start(self.chunk());
        // SAFETY: the pin keeps writers out, and saw the publish that followed their writes.
        unsafe { std::slice::from_raw_parts(start.as_ptr(), BLOCK_SIZE) }
    }

    /// Returns the reader for a copy if the slice is too short or the pin budget is full.
    #[inline]
    pub(in crate::cache) fn try_into_bytes(
        self,
        range: Range<usize>,
    ) -> std::result::Result<Bytes, Self> {
        PinnedMemorySlice::try_pin(self, range)
    }

    pub(in crate::cache) fn unpublish(&self) -> bool {
        let chunk = self.chunk();
        let closed = self.inner.table.unpublish_pinned(chunk);
        self.inner.drain_chunk(chunk);
        closed
    }
}

impl Drop for MemoryChunkReader<'_> {
    #[inline]
    fn drop(&mut self) {
        if let ReaderHold::Striped { chunk, stripe, .. } = self.hold {
            self.inner.caller_pins.release_striped(stripe, chunk, |c| {
                self.inner.release_striped_chunk(c);
            });
        }
    }
}

/// An unstriped slice owns one table pin and one pool share.
/// All stripes of a chunk share a single donation until the last drain token returns.
struct PinnedMemorySlice {
    raw: *const PoolInner,
    chunk: ChunkId,
    stripe: u8,
    offset: u32,
    len: u32,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<PinnedMemorySlice>() == 24);

// SAFETY: The pin keeps the pool live and excludes writers. PoolInner is Send + Sync.
unsafe impl Send for PinnedMemorySlice {}
unsafe impl Sync for PinnedMemorySlice {}

impl PinnedMemorySlice {
    #[inline]
    #[expect(
        clippy::cast_possible_truncation,
        clippy::mem_forget,
        reason = "The slice takes the reader pin and stores offsets within one block."
    )]
    fn try_pin(
        reader: MemoryChunkReader<'_>,
        range: Range<usize>,
    ) -> std::result::Result<Bytes, MemoryChunkReader<'_>> {
        assert!(
            range.start <= range.end && range.end <= BLOCK_SIZE,
            "{range:?} lies within a chunk"
        );
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        if range.len() < reader.inner.zero_copy_min_bytes() {
            return Err(reader);
        }
        let raw = Arc::as_ptr(reader.inner);
        let chunk = reader.chunk();
        let (stripe, donate) = match &reader.hold {
            ReaderHold::Striped { stripe, .. } => (*stripe, true),
            ReaderHold::Table { pin, stripe } => {
                if range.len() <= PAGE_SIZE && reader.inner.caller_pins.defer_small_read(chunk) {
                    return Err(reader);
                }
                match Self::promote(reader.inner, pin, usize::from(*stripe)) {
                    PromoteOutcome::AdoptedUnstriped => (CallerPins::UNSTRIPED_SLICE, true),
                    PromoteOutcome::AdoptedAndStriped { stripe } => (stripe, true),
                    PromoteOutcome::JoinedExisting { stripe } => (stripe, false),
                    PromoteOutcome::Exhausted => return Err(reader),
                }
            }
        };
        // Only a join leaves a temporary table pin for the reader to release.
        if donate {
            std::mem::forget(reader);
        } else {
            drop(reader);
        }
        Ok(Bytes::from_owner(Self {
            raw,
            chunk,
            stripe,
            offset: range.start as u32,
            len: (range.end - range.start) as u32,
        }))
    }

    #[cold]
    fn promote(inner: &Arc<PoolInner>, pin: &ChunkPin<'_>, stripe: usize) -> PromoteOutcome {
        inner.caller_pins.try_promote_or_join(
            pin.chunk(),
            pin.block(),
            stripe,
            |c, key| inner.table.has_published_block(c, key),
            |_| {
                // Publish the pool share before any stripe can accept readers.
                let _ = Arc::into_raw(Arc::clone(inner));
            },
            |c| inner.release_striped_chunk(c),
        )
    }

    /// # Safety
    /// The caller must own the donation for this chunk. The returned share
    /// must stay alive until all access to the pool ends.
    unsafe fn unpin(raw: *const PoolInner, chunk: ChunkId) -> Arc<PoolInner> {
        // SAFETY: Each adoption transfers one Arc and one table pin.
        let inner = unsafe { Arc::from_raw(raw) };
        inner.table.release_shared_hold(chunk);
        inner
    }
}

impl Drop for PinnedMemorySlice {
    #[inline]
    fn drop(&mut self) {
        let raw = self.raw;
        if self.stripe == CallerPins::UNSTRIPED_SLICE {
            // SAFETY: This slice owns the donation and the unstriped token.
            unsafe {
                let inner = Self::unpin(raw, self.chunk);
                CallerPins::release_unstriped_raw(&raw const inner.caller_pins, self.chunk);
            }
            return;
        }

        // SAFETY: A nonfinal decrement can free the pool on another thread.
        // Keep only raw pointers across it. The final drain holds the returned
        // share until the phase and token updates finish.
        unsafe {
            CallerPins::release_striped_raw(
                &raw const (*raw).caller_pins,
                self.stripe,
                self.chunk,
                |chunk| Self::unpin(raw, chunk),
            );
        }
    }
}

impl AsRef<[u8]> for PinnedMemorySlice {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: The pin keeps the pool mapped and the chunk immutable.
        // `try_pin` checked the range against BLOCK_SIZE.
        let inner = unsafe { &*self.raw };
        let start = inner.chunk_start(self.chunk);
        unsafe {
            std::slice::from_raw_parts(start.add(self.offset as usize).as_ptr(), self.len as usize)
        }
    }
}

/// Unix and Windows supply zeroed pages on first access. Miri, Loom, and other
/// platforms use the Rust allocator for aligned zeroed memory.
struct PoolMemory {
    #[cfg(all(any(unix, windows), not(any(miri, loom))))]
    mapping: NonNull<u8>,
    #[cfg(any(miri, loom, not(any(unix, windows))))]
    layout: Layout,
    start: NonNull<u8>,
    chunk_count: u32,
}

// SAFETY: plain memory, valid until drop; `MemoryPool` hands out chunks under `ChunkTable`'s rules.
unsafe impl Send for PoolMemory {}
unsafe impl Sync for PoolMemory {}

impl PoolMemory {
    /// x86-64's, and arm64's with 4 KiB pages.
    const HUGE_PAGE: usize = 2 << 20;

    #[cfg_attr(
        all(unix, not(any(miri, loom))),
        expect(clippy::expect_used, reason = "The pool requires a non-null mapping.")
    )]
    fn map(chunk_count: NonZeroU32) -> Result<Self> {
        #[cfg(all(any(unix, windows), not(any(miri, loom))))]
        let memory = {
            let mapping_len = Self::mapping_len(chunk_count.get()).ok_or(
                Error::InvalidArgument("memory pool larger than the address space"),
            )?;
            #[cfg(unix)]
            // SAFETY: a new private mapping, at an address the kernel picks, aliases nothing.
            let mapping = unsafe {
                rustix::mm::mmap_anonymous(
                    std::ptr::null_mut(),
                    mapping_len,
                    ProtFlags::READ | ProtFlags::WRITE,
                    MapFlags::PRIVATE,
                )
            }
            .map_err(std::io::Error::from)?;
            #[cfg(unix)]
            let mapping =
                NonNull::new(mapping.cast::<u8>()).expect("a mapping is never at address 0");
            #[cfg(windows)]
            let mapping = {
                // SAFETY: Windows selects an unused address range for this private allocation.
                let ptr = unsafe {
                    VirtualAlloc(
                        std::ptr::null(),
                        mapping_len,
                        MEM_RESERVE | MEM_COMMIT,
                        PAGE_READWRITE,
                    )
                };
                NonNull::new(ptr.cast::<u8>()).ok_or_else(std::io::Error::last_os_error)?
            };
            const _: () = assert!(PoolMemory::HUGE_PAGE.is_power_of_two());
            let skip = mapping.as_ptr().addr().wrapping_neg() & (Self::HUGE_PAGE - 1);
            // SAFETY: the mapping is a huge page longer than the chunks, and `skip` is less than one.
            let start = unsafe { mapping.add(skip) };
            Self {
                mapping,
                start,
                chunk_count: chunk_count.get(),
            }
        };
        #[cfg(any(miri, loom, not(any(unix, windows))))]
        let memory = {
            let len = Self::len_of(chunk_count.get()).ok_or(Error::InvalidArgument(
                "memory pool larger than the address space",
            ))?;
            let layout = Layout::from_size_align(len, Self::HUGE_PAGE)
                .map_err(|_| Error::InvalidArgument("memory pool larger than the address space"))?;
            // SAFETY: `len` is non-zero because `chunk_count` is `NonZeroU32` and `BLOCK_SIZE > 0`.
            let start = NonNull::new(unsafe { alloc_zeroed(layout) })
                .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::OutOfMemory))?;
            Self {
                layout,
                start,
                chunk_count: chunk_count.get(),
            }
        };
        memory.ask_for_huge_pages();
        Ok(memory)
    }

    /// Advice only: if refused, the chunks take small pages.
    #[cfg(all(target_os = "linux", not(any(miri, loom))))]
    #[expect(clippy::expect_used, reason = "The map operation checked the length.")]
    fn ask_for_huge_pages(&self) {
        let len = Self::len_of(self.chunk_count).expect("`map` checked the length");
        // SAFETY: the range is the chunks', within this mapping; advice changes no byte.
        let _ = unsafe {
            rustix::mm::madvise(
                self.start.as_ptr().cast(),
                len,
                rustix::mm::Advice::LinuxHugepage,
            )
        };
    }

    #[cfg(not(all(target_os = "linux", not(any(miri, loom)))))]
    fn ask_for_huge_pages(&self) {}

    fn len_of(chunk_count: u32) -> Option<usize> {
        usize::try_from(chunk_count).ok()?.checked_mul(BLOCK_SIZE)
    }

    /// A huge page more, to start the chunks at one's boundary.
    #[cfg(all(any(unix, windows), not(any(miri, loom))))]
    fn mapping_len(chunk_count: u32) -> Option<usize> {
        Self::len_of(chunk_count)?
            .checked_add(Self::HUGE_PAGE)
            .filter(|&len| len <= isize::MAX as usize)
    }

    fn chunk_start(&self, chunk: ChunkId) -> NonNull<u8> {
        assert!(
            chunk.index() < self.chunk_count,
            "{chunk:?} is past the pool"
        );
        // SAFETY: the chunk lies within the mapping, whose length fits in an `isize`.
        unsafe { self.start.add(chunk.index() as usize * BLOCK_SIZE) }
    }
}

#[cfg(all(unix, not(any(miri, loom))))]
impl Drop for PoolMemory {
    #[expect(clippy::expect_used, reason = "The map operation checked the length.")]
    fn drop(&mut self) {
        let len = Self::mapping_len(self.chunk_count).expect("`map` checked the length");
        // SAFETY: the mapping is this struct's, and every writer and reader borrows the pool.
        let _ = unsafe { rustix::mm::munmap(self.mapping.as_ptr().cast(), len) };
    }
}

#[cfg(all(windows, not(any(miri, loom))))]
impl Drop for PoolMemory {
    fn drop(&mut self) {
        // SAFETY: all pool borrows have ended. MEM_RELEASE requires the original base and size zero.
        let _ = unsafe { VirtualFree(self.mapping.as_ptr().cast(), 0, MEM_RELEASE) };
    }
}

#[cfg(any(miri, loom, not(any(unix, windows))))]
impl Drop for PoolMemory {
    fn drop(&mut self) {
        // SAFETY: allocated with `self.layout` in `PoolMemory::map`, and all pool borrows have ended.
        unsafe { dealloc(self.start.as_ptr(), self.layout) };
    }
}

#[cfg(test)]
#[cfg(feature = "shuttle")]
mod shuttle_tests;

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
#[expect(
    clippy::unwrap_in_result,
    reason = "An unexpected result fails the scenario."
)]
mod tests;
