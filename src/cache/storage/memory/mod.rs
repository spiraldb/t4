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
    memory: PoolMemory,
    table: ChunkTable,
    caller_pins: CallerPins,
    // The builder sets this once before publication. Reads need no synchronization.
    zero_copy_min_bytes: AtomicUsize,
}

impl PoolInner {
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
    pub(in crate::cache) fn new(chunk_count: NonZeroU32) -> Result<Self> {
        let count = chunk_count.get();
        let inner = Arc::new(PoolInner {
            memory: PoolMemory::map(chunk_count)?,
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

    #[cfg(test)]
    pub(in crate::cache) fn free_count(&self) -> u32 {
        self.inner.table.free_count()
    }

    #[cfg(test)]
    pub(in crate::cache) fn chunk_addr(&self, chunk: ChunkId) -> usize {
        self.inner.memory.chunk_start(chunk).as_ptr() as usize
    }

    #[cfg(test)]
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
        let start = self.inner.memory.chunk_start(self.lease.chunk());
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
            let start = self.inner.memory.chunk_start(self.lease.chunk());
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
        let start = fill.inner.memory.chunk_start(fill.lease.chunk());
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
            let start = self.inner.memory.chunk_start(self.lease.chunk());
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
        let start = fill.inner.memory.chunk_start(fill.lease.chunk());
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
        let start = self.inner.memory.chunk_start(chunk);
        // SAFETY: page-aligned whole pages; `hold` keeps it unfreed and mapped; nothing writes it.
        unsafe { AlignedBuf::lent(start, len, Arc::new((hold, with))) }
    }

    /// All `BLOCK_SIZE` bytes: only the block's length of them are `block`'s.
    #[inline]
    pub(in crate::cache) fn bytes(&self) -> &[u8] {
        let start = self.inner.memory.chunk_start(self.chunk());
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
        let start = inner.memory.chunk_start(self.chunk);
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
            let skip = mapping.as_ptr().align_offset(Self::HUGE_PAGE);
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
mod tests {
    use super::*;
    use crate::cache::FileVersionId;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::Mutex;
    #[cfg(not(loom))]
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;

    fn pool(chunk_count: u32) -> MemoryPool {
        MemoryPool::new(NonZeroU32::new(chunk_count).unwrap()).unwrap()
    }

    fn fill(writer: &mut MemoryChunkWriter<'_>, block: BlockKey) {
        let bytes = writer.bytes_mut();
        bytes.fill(block.file_version().get() as u8);
        bytes[..8].copy_from_slice(&block.file_version().get().to_le_bytes());
        bytes[8..12].copy_from_slice(&block.index().to_le_bytes());
    }

    fn holds_its_block(reader: &MemoryChunkReader<'_>) -> bool {
        let (block, bytes) = (reader.block(), reader.bytes());
        let tag = block.file_version().get() as u8;
        bytes[..8] == block.file_version().get().to_le_bytes()
            && bytes[8..12] == block.index().to_le_bytes()
            && bytes
                .chunks(PAGE_SIZE)
                .all(|page| page[PAGE_SIZE - 1] == tag)
    }

    fn publish(pool: &MemoryPool, block: BlockKey) -> ChunkId {
        let mut writer = pool.allocate().unwrap();
        fill(&mut writer, block);
        writer.publish(block).chunk()
    }

    fn striped_chunk() -> (Arc<MemoryPool>, ChunkId, BlockKey, Bytes) {
        let pool = Arc::new(pool(2));
        let block = BlockKey::new(FileVersionId::new(7), 0);
        let mut writer = pool.allocate().unwrap();
        writer.bytes_mut()[0] = 77;
        let reader = writer.publish(block);
        let chunk = reader.chunk();
        let unstriped = reader.try_into_bytes(0..1).ok().unwrap();
        let bytes = pool
            .read(chunk, block)
            .unwrap()
            .try_into_bytes(0..1)
            .ok()
            .unwrap();
        drop(unstriped);
        assert_eq!(bytes.as_ptr() as usize, pool.chunk_addr(chunk));
        (pool, chunk, block, bytes)
    }

    fn enable_stripe(pool: &Arc<MemoryPool>, chunk: ChunkId, block: BlockKey, stripe: usize) {
        let reader = pool
            .read_from_table_on_stripe(chunk, block, stripe as u8)
            .unwrap();
        drop(
            reader
                .try_into_bytes(0..1)
                .ok()
                .expect("stripe setup must succeed"),
        );
    }

    #[cfg(not(loom))]
    #[test]
    fn zero_copy_minimum_applies_even_when_the_chunk_already_has_a_caller_pin() {
        TestSchedule::once(|| {
            let limited = pool(2);
            let key = BlockKey::new(FileVersionId::new(1), 0);
            let min = 16 * 1024;
            limited.set_zero_copy_min_bytes(min);
            let chunk = publish(&limited, key);
            let read = |range| limited.read(chunk, key).unwrap().try_into_bytes(range);
            assert!(read(BLOCK_SIZE..BLOCK_SIZE).is_ok_and(|bytes| bytes.is_empty()));
            let first = read(0..min).ok().unwrap();
            let second = read(1..min + 2).ok().unwrap();
            assert_eq!(first.as_ptr() as usize, limited.chunk_addr(chunk));
            assert_eq!(second.as_ptr(), first.as_ptr().wrapping_add(1));
            assert_eq!(limited.caller_pinned_chunks(), 1);
            assert!(read(1..min).is_err());
            drop((first, second));
            assert_eq!(limited.caller_pinned_chunks(), 0);

            let always_copy = pool(2);
            always_copy.set_zero_copy_min_bytes(usize::MAX);
            let chunk = publish(&always_copy, key);
            let reader = always_copy.read(chunk, key).unwrap();
            assert!(reader.try_into_bytes(0..BLOCK_SIZE).is_err());
            assert_eq!(always_copy.caller_pinned_chunks(), 0);
        });
    }

    #[cfg(not(loom))]
    #[test]
    fn zero_copy_minimum_does_not_bypass_chunk_bounds() {
        TestSchedule::once_panics("lies within a chunk", || {
            let pool = pool(2);
            pool.set_zero_copy_min_bytes(usize::MAX);
            let key = BlockKey::new(FileVersionId::new(1), 0);
            let chunk = publish(&pool, key);
            let reader = pool.read(chunk, key).unwrap();
            drop(reader.try_into_bytes(BLOCK_SIZE..BLOCK_SIZE + 1));
        });
    }

    #[cfg(not(loom))]
    #[test]
    fn small_reads_share_a_bounded_delay_after_a_multi_stripe_drain() {
        TestSchedule::check(|| {
            let pool = Arc::new(pool(2));
            let key = BlockKey::new(FileVersionId::new(1), 0);
            let chunk = publish(&pool, key);
            let read = |len| pool.read(chunk, key).unwrap().try_into_bytes(0..len);
            drop(read(1).ok().unwrap());
            for stripe in 0..3 {
                enable_stripe(&pool, chunk, key, stripe);
            }

            // The other chunk takes the sole token and keeps it idle.
            let other_key = BlockKey::new(FileVersionId::new(2), 0);
            let other = pool.allocate().unwrap().publish(other_key);
            let other_chunk = other.chunk();
            drop(other.try_into_bytes(0..1).ok().unwrap());
            enable_stripe(&pool, other_chunk, other_key, 0);

            // Three displaced stripes defer exactly two page reads across threads.
            let peer = Arc::clone(&pool);
            let small = thread::spawn(move || {
                let reader = peer.read(chunk, key).unwrap();
                assert!(reader.try_into_bytes(0..PAGE_SIZE).is_err());
            });
            assert!(read(1).is_err());
            small.join().unwrap();
            let bytes = read(PAGE_SIZE).ok().unwrap();
            assert_eq!(bytes.as_ptr() as usize, pool.chunk_addr(chunk));
        });
    }

    #[cfg(not(loom))]
    #[test]
    fn promotion_across_stack_pages_enables_the_stripe_probed_by_read() {
        #[inline(never)]
        fn pin_across_stack_pages(reader: MemoryChunkReader<'_>, pages: usize) -> Bytes {
            let page = std::hint::black_box([0u8; PAGE_SIZE]);
            let bytes = if pages == 0 {
                reader.try_into_bytes(0..1).ok().unwrap()
            } else {
                pin_across_stack_pages(reader, pages - 1)
            };
            std::hint::black_box(&page);
            bytes
        }

        TestSchedule::once(|| {
            let pool = Arc::new(pool(2));
            let block = BlockKey::new(FileVersionId::new(1), 0);
            let chunk = publish(&pool, block);
            drop(
                pool.read(chunk, block)
                    .unwrap()
                    .try_into_bytes(0..1)
                    .ok()
                    .unwrap(),
            );

            for depth in 1..=3 {
                pool.inner.drain_chunk(chunk);
                let reader = pool.read(chunk, block).unwrap();
                let ReaderHold::Table {
                    stripe: probed_stripe,
                    ..
                } = reader.hold
                else {
                    panic!("drained chunk must take a table hold");
                };
                let slice = pin_across_stack_pages(reader, depth);
                let next = read_after_probe(&pool, chunk, block, usize::from(probed_stripe));
                assert!(
                    next.is_some(),
                    "promotion {depth} stack pages deeper must enable the stripe probed by read()"
                );
                drop((slice, next));
            }
        });
    }

    // Resume a reader that saw STRIPE_ENABLED before a possible eviction.
    fn read_after_probe(
        pool: &Arc<MemoryPool>,
        chunk: ChunkId,
        block: BlockKey,
        stripe: usize,
    ) -> Option<Bytes> {
        let inner = &pool.inner;
        let stripe = inner.caller_pins.acquire_enabled_for_test(
            stripe,
            chunk,
            block,
            |c, key| inner.table.has_published_block(c, key),
            |c| inner.release_striped_chunk(c),
        )?;
        let reader = MemoryChunkReader {
            inner,
            hold: ReaderHold::Striped {
                chunk,
                block,
                stripe,
            },
        };
        Some(reader.try_into_bytes(0..1).ok().unwrap())
    }

    #[test]
    fn two_stripes_keep_one_share_until_the_last_slice_drops() {
        TestSchedule::once(|| {
            let (pool, chunk, block, initial) = striped_chunk();
            enable_stripe(&pool, chunk, block, 0);
            enable_stripe(&pool, chunk, block, 1);
            let inner = Arc::downgrade(&pool.inner);
            let stale = BlockKey::new(FileVersionId::new(8), 0);
            assert!(read_after_probe(&pool, chunk, stale, 0).is_none());
            let first = read_after_probe(&pool, chunk, block, 0).unwrap();
            let second = read_after_probe(&pool, chunk, block, 1).unwrap();
            drop(initial);
            assert_eq!(inner.strong_count(), 2);
            assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
            assert!(pool.read(chunk, block).is_none());
            assert!(read_after_probe(&pool, chunk, block, 1).is_none());
            drop(first);
            assert!(read_after_probe(&pool, chunk, block, 0).is_none());
            assert_eq!(pool.free_count(), 1);
            drop(pool);
            assert_eq!(inner.strong_count(), 1);
            assert_eq!(&second[..], &[77]);
            drop(second);
            assert!(inner.upgrade().is_none());
        });
    }

    #[cfg(not(loom))]
    #[test]
    fn concurrent_two_stripe_slice_drop_after_pool_drop() {
        TestSchedule::check(|| {
            let (pool, chunk, block, initial) = striped_chunk();
            enable_stripe(&pool, chunk, block, 0);
            enable_stripe(&pool, chunk, block, 1);
            let first = read_after_probe(&pool, chunk, block, 0).unwrap();
            let second = read_after_probe(&pool, chunk, block, 1).unwrap();
            drop(initial);
            drop(pool);

            let one = thread::spawn(move || drop(first));
            let two = thread::spawn(move || drop(second));
            one.join().unwrap();
            two.join().unwrap();
        });
    }

    #[cfg(not(any(loom, feature = "shuttle")))]
    #[test]
    fn concurrent_same_stripe_slice_drop_after_pool_drop() {
        let (pool, chunk, block, initial) = striped_chunk();
        enable_stripe(&pool, chunk, block, 0);
        let first = read_after_probe(&pool, chunk, block, 0).unwrap();
        let second = read_after_probe(&pool, chunk, block, 0).unwrap();
        let inner = Arc::downgrade(&pool.inner);
        drop(initial);
        drop(pool);

        // Both slices share one pool reference. Only the last release can free it.
        assert_eq!(inner.strong_count(), 1);
        assert_eq!(&first[..], &[77]);
        assert_eq!(&second[..], &[77]);
        let gate = std::sync::Barrier::new(2);
        thread::scope(|scope| {
            for slice in [first, second] {
                let gate = &gate;
                scope.spawn(move || {
                    gate.wait();
                    drop(slice);
                });
            }
        });
        assert!(inner.upgrade().is_none());
    }

    #[test]
    fn late_speculation_cannot_release_a_second_share() {
        TestSchedule::once(|| {
            let (pool, chunk, block, bytes) = striped_chunk();
            assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
            drop(bytes);
            assert_eq!(pool.free_count(), 2);
            assert!(read_after_probe(&pool, chunk, block, 0).is_none());
            assert_eq!(Arc::strong_count(&pool.inner), 1);
            assert_eq!(pool.free_count(), 2);
        });
    }

    #[cfg(all(loom, not(feature = "shuttle")))]
    #[test]
    fn loom_memory_pool_last_slice_races_speculative_read_and_pool_drop() {
        loom::model(|| {
            let (pool, chunk, block, bytes) = striped_chunk();
            let inner = Arc::downgrade(&pool.inner);
            assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
            // Loom selects stripe zero for the original hold. The second reader
            // already passed the relaxed probe on that same stripe.
            let reader = loom::thread::spawn(move || {
                assert!(read_after_probe(&pool, chunk, block, 0).is_none());
                drop(pool);
            });
            assert_eq!(&bytes[..], &[77]);
            drop(bytes);
            reader.join().unwrap();
            assert!(inner.upgrade().is_none());
        });
    }

    #[cfg(all(loom, not(feature = "shuttle")))]
    #[test]
    fn loom_memory_pool_two_stripes_finish_after_pool_drop() {
        loom::model(|| {
            let (pool, chunk, block, first) = striped_chunk();
            enable_stripe(&pool, chunk, block, 1);
            let inner = Arc::downgrade(&pool.inner);
            let second = read_after_probe(&pool, chunk, block, 1).unwrap();
            drop(pool);
            assert_eq!(inner.strong_count(), 1);
            let reader = loom::thread::spawn(move || {
                assert_eq!(&second[..], &[77]);
                drop(second);
            });
            assert_eq!(&first[..], &[77]);
            drop(first);
            reader.join().unwrap();
            assert!(inner.upgrade().is_none());
        });
    }

    #[cfg(all(loom, not(feature = "shuttle")))]
    #[test]
    fn loom_memory_pool_mixed_unstriped_and_striped_drop_after_pool_drop() {
        loom::model(|| {
            let pool = Arc::new(pool(2));
            let block = BlockKey::new(FileVersionId::new(11), 0);
            let mut writer = pool.allocate().unwrap();
            writer.bytes_mut()[0] = 0x5C;
            let reader = writer.publish(block);
            let chunk = reader.chunk();
            // First zero-copy slice adopts `UNSTRIPED_SLICE`; second promotes `chunk` to `STRIPED`
            // while sharing the single budget token and holding separate `Arc<PoolInner>` shares.
            let unstriped = reader.try_into_bytes(0..1).ok().unwrap();
            let striped = pool
                .read(chunk, block)
                .unwrap()
                .try_into_bytes(0..1)
                .ok()
                .unwrap();
            let inner = Arc::downgrade(&pool.inner);
            drop(pool);

            let t = loom::thread::spawn(move || {
                assert_eq!(&striped[..], &[0x5C]);
                drop(striped);
            });
            assert_eq!(&unstriped[..], &[0x5C]);
            drop(unstriped);
            t.join().unwrap();
            assert!(inner.upgrade().is_none());
        });
    }

    #[cfg(all(loom, not(feature = "shuttle")))]
    #[test]
    fn loom_memory_pool_unstriped_drop_races_reallocate_and_repromote() {
        loom::model(|| {
            let pool = Arc::new(pool(2));
            let block_a = BlockKey::new(FileVersionId::new(1), 0);
            let block_b = BlockKey::new(FileVersionId::new(2), 0);

            let mut writer = pool.allocate().unwrap();
            writer.bytes_mut()[0] = 0x11;
            let reader_a = writer.publish(block_a);
            let chunk_a = reader_a.chunk();
            let unstriped_a = reader_a.try_into_bytes(0..1).ok().unwrap();
            // Unpublish `chunk_a` so `unstriped_a` owns the last `ChunkTable` hold on `chunk_a`.
            assert!(pool.pin_for_eviction(chunk_a).unwrap().unpublish());

            // Consume the second physical chunk so reallocating `chunk_a` requires `unstriped_a`
            // to release its `ChunkTable` hold first.
            let _held_other = pool.allocate().unwrap();

            let mover = Arc::clone(&pool);
            let t = loom::thread::spawn(move || {
                if let Some(mut reused) = mover.allocate() {
                    assert_eq!(reused.lease.chunk(), chunk_a);
                    reused.bytes_mut()[0] = 0x22;
                    let reader_b = reused.publish(block_b);
                    if let Ok(slice_b) = reader_b.try_into_bytes(0..1) {
                        assert_eq!(&slice_b[..], &[0x22]);
                    }
                }
            });

            assert_eq!(&unstriped_a[..], &[0x11]);
            drop(unstriped_a);
            t.join().unwrap();
            drop(_held_other);
            assert_eq!(pool.caller_pinned_chunks(), 0);
        });
    }

    #[test]
    fn the_chunks_start_at_a_huge_pages_boundary() {
        TestSchedule::once(|| {
            let pool = pool(3);
            let first = pool.inner.memory.chunk_start(ChunkId::new(0)).as_ptr() as usize;
            assert!(first.is_multiple_of(PoolMemory::HUGE_PAGE));
        });
    }

    #[test]
    fn chunks_are_page_aligned_and_apart() {
        TestSchedule::once(|| {
            let pool = pool(4);
            let mut writers: Vec<_> = std::iter::from_fn(|| pool.allocate()).collect();
            assert_eq!(writers.len(), 4);
            let mut starts: Vec<usize> = writers
                .iter_mut()
                .map(|writer| writer.bytes_mut().as_ptr() as usize)
                .collect();
            assert!(starts.iter().all(|start| start.is_multiple_of(PAGE_SIZE)));
            starts.sort_unstable();
            assert!(
                starts
                    .windows(2)
                    .all(|pair| pair[1] - pair[0] >= BLOCK_SIZE)
            );
        });
    }

    #[test]
    fn a_published_chunk_reads_back_its_block() {
        TestSchedule::once(|| {
            let pool = pool(2);
            let block = BlockKey::new(FileVersionId::new(7), 3);
            let chunk = publish(&pool, block);
            let reader = pool.read(chunk, block).unwrap();
            assert_eq!(reader.bytes().len(), BLOCK_SIZE);
            assert!(holds_its_block(&reader));
            assert!(
                pool.read(chunk, BlockKey::new(FileVersionId::new(7), 4))
                    .is_none()
            );
        });
    }

    #[test]
    fn an_evicted_chunk_is_freed_after_its_last_reader() {
        TestSchedule::once(|| {
            let pool = pool(1);
            let block = BlockKey::new(FileVersionId::new(1), 0);
            let chunk = publish(&pool, block);
            let reader = pool.read(chunk, block).unwrap();
            assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
            assert!(pool.allocate().is_none(), "the reader still copies from it");
            assert!(holds_its_block(&reader));
            drop(reader);
            assert_eq!(pool.free_count(), 1);
        });
    }

    #[test]
    fn table_held_reader_joining_striped_chunk_releases_its_table_pin_and_pool_share() {
        TestSchedule::once(|| {
            let pool = pool(2);
            let block = BlockKey::new(FileVersionId::new(1), 0);
            let chunk = publish(&pool, block);

            // First zero-copy read warms the chunk as `AdoptedUnstriped`.
            let unstriped = pool
                .read(chunk, block)
                .unwrap()
                .try_into_bytes(0..64)
                .ok()
                .unwrap();
            drop(unstriped);

            // Acquire two table-pinned readers before either promotes to `STRIPED`: the first
            // wins `AdoptedAndStriped`, and the second hits `JoinedExisting` (which must release
            // its own temporary `ChunkPin` rather than leaking a table hold).
            let r1 = pool.read_from_table(chunk, block).unwrap();
            let r2 = pool.read_from_table(chunk, block).unwrap();
            let s1 = r1.try_into_bytes(0..64).ok().unwrap();
            let s2 = r2.try_into_bytes(0..64).ok().unwrap();
            assert_eq!(Arc::strong_count(&pool.inner), 2);

            assert!(pool.pin_for_eviction(chunk).unwrap().unpublish());
            assert_eq!(pool.free_count(), 1, "chunk stays held while slices live");
            drop((s1, s2));
            assert_eq!(pool.free_count(), 2, "all table holds released after drain");
            assert_eq!(Arc::strong_count(&pool.inner), 1);
        });
    }

    #[test]
    fn try_into_bytes_is_zero_copy_releases_pin_on_drop_and_falls_back_at_limit() {
        TestSchedule::once(|| {
            let pool = Arc::new(pool(2));
            let block_a = BlockKey::new(FileVersionId::new(1), 0);
            let block_b = BlockKey::new(FileVersionId::new(2), 0);
            let chunk_a = publish(&pool, block_a);
            let chunk_b = publish(&pool, block_b);

            let offset = 4099;
            let len = 256;
            let expected_a =
                pool.read(chunk_a, block_a).unwrap().bytes()[offset..offset + len].to_vec();

            let reader_a = pool.read(chunk_a, block_a).unwrap();
            let bytes_a = reader_a
                .try_into_bytes(offset..offset + len)
                .ok()
                .expect("first chunk fits within pin limit");
            assert_eq!(bytes_a.as_ptr() as usize, pool.chunk_addr(chunk_a) + offset);
            assert_eq!(bytes_a.as_ptr() as usize % PAGE_SIZE, offset % PAGE_SIZE);
            assert_eq!(&bytes_a[..], &expected_a[..]);
            assert_eq!(pool.caller_pinned_chunks(), 1);

            // A second zero-copy slice of the same chunk shares its caller-pin slot.
            let reader_a2 = pool.read(chunk_a, block_a).unwrap();
            let bytes_a2 = reader_a2
                .try_into_bytes(100..200)
                .ok()
                .expect("same chunk reuses its slot");
            assert_eq!(bytes_a2.as_ptr() as usize, pool.chunk_addr(chunk_a) + 100);
            assert_eq!(pool.caller_pinned_chunks(), 1);

            // On a 2-chunk pool, the second chunk must stay evictable so try_into_bytes falls back.
            let reader_b = pool.read(chunk_b, block_b).unwrap();
            let returned_b = reader_b
                .try_into_bytes(0..64)
                .expect_err("pin budget reserves one chunk for eviction");
            assert!(holds_its_block(&returned_b));
            drop(returned_b);

            // Unpublishing chunk_a while held keeps it from freeing until every Bytes drops.
            assert!(pool.pin_for_eviction(chunk_a).unwrap().unpublish());
            assert_eq!(pool.free_count(), 0);
            drop(bytes_a2);
            assert_eq!(pool.free_count(), 0);
            assert_eq!(pool.caller_pinned_chunks(), 1);
            assert_eq!(&bytes_a[..], &expected_a[..]);

            // Cloning Bytes shares the underlying pin until the last clone drops.
            let bytes_keep = bytes_a.clone();
            drop(bytes_a);
            assert_eq!(pool.free_count(), 0);
            drop(bytes_keep);
            assert_eq!(pool.caller_pinned_chunks(), 0);
            assert_eq!(pool.free_count(), 1);

            // Dropping the caller's Arc<MemoryPool> keeps a zero-copy Bytes valid until dropped.
            let expected_b = pool.read(chunk_b, block_b).unwrap().bytes()[0..64].to_vec();
            let bytes_b = pool
                .read(chunk_b, block_b)
                .unwrap()
                .try_into_bytes(0..64)
                .ok()
                .expect("chunk_b now fits within pin limit");
            assert!(pool.pin_for_eviction(chunk_b).unwrap().unpublish());
            drop(pool);
            assert_eq!(&bytes_b[..], &expected_b[..]);
            drop(bytes_b);
        });
    }

    #[cfg(not(loom))]
    #[test]
    fn direct_fill_reclaims_partial_chunks_and_clears_only_the_final_page_tail() {
        TestSchedule::once(|| {
            let pool = pool(1);
            let mut partial = pool
                .allocate()
                .unwrap()
                .prepare_fill(NonZeroU32::new(BLOCK_SIZE as u32).unwrap());
            partial.copy_in(0, &[0xaa; 2 * PAGE_SIZE]);
            drop(partial);
            assert_eq!(pool.free_count(), 1);

            let len = NonZeroU32::new(PAGE_SIZE as u32 + 3).unwrap();
            let mut fill = pool.allocate().unwrap().prepare_fill(len);
            fill.copy_in(0, &[7; PAGE_SIZE - 1]);
            fill.copy_in(PAGE_SIZE - 1, b"last");
            fill.copy_in(2 * PAGE_SIZE, &[]);
            let key = BlockKey::new(FileVersionId::new(1), 0);
            let reader = fill.publish(key);
            assert_eq!(reader.block(), key);
            assert_eq!(reader.write_len() as usize, 2 * PAGE_SIZE);
            let bytes = reader.bytes();
            assert_eq!(&bytes[..PAGE_SIZE - 1], &[7; PAGE_SIZE - 1]);
            assert_eq!(&bytes[PAGE_SIZE - 1..PAGE_SIZE + 3], b"last");
            assert!(bytes[PAGE_SIZE + 3..2 * PAGE_SIZE].iter().all(|&b| b == 0));
            assert!(reader.unpublish());
            drop(reader);
            assert_eq!(pool.free_count(), 1);
        });
    }

    #[test]
    fn lend_for_write_uses_exact_lent_pages_and_zeros_tail_page_residue() {
        TestSchedule::once(|| {
            let pool = Arc::new(pool(1));
            let prior_block = BlockKey::new(FileVersionId::new(1), 0);
            let mut prior_writer = pool.allocate().unwrap();
            prior_writer.bytes_mut().fill(0xAA);
            let prior_reader = prior_writer.publish(prior_block);
            assert!(prior_reader.unpublish());
            drop(prior_reader);
            assert_eq!(pool.free_count(), 1);

            // Reuse the dirty 0xAA-filled 1 MiB chunk for a 100-byte tail block (1 page = 4096 B).
            let short_block = BlockKey::new(FileVersionId::new(2), 0);
            let actual_len = NonZeroU32::new(100).unwrap();
            let writer = pool.allocate().unwrap();
            let (mut read_buf, lent) = writer.lend_for_read(&pool, actual_len);
            let payload = [0x5Au8; 100];
            read_buf.copy_in(0, &payload);
            let reader = lent.publish(read_buf, short_block);

            let spill_buf = reader.lend_for_write(&pool, ());
            assert_eq!(
                spill_buf.len(),
                PAGE_SIZE,
                "spilling a 1-page block lends 4 KiB instead of 1 MiB"
            );
            // SAFETY: `spill_buf` keeps the published chunk pinned and immutable for `PAGE_SIZE` bytes.
            let spilled =
                unsafe { std::slice::from_raw_parts(spill_buf.as_ptr(), spill_buf.len()) };
            assert_eq!(&spilled[..100], &payload[..]);
            assert!(
                spilled[100..PAGE_SIZE].iter().all(|&b| b == 0),
                "tail of the lent 4 KiB page must contain zero residual bytes from prior occupant"
            );

            drop(spill_buf);
            assert!(reader.unpublish());
            drop(reader);
            assert_eq!(pool.free_count(), 1);
        });
    }

    /// A pool too small for every thread, so chunks are reused under readers with stale entries.
    #[cfg(feature = "shuttle")]
    #[test]
    fn concurrent_allocate_read_and_evict() {
        TestSchedule::check(|| {
            const THREADS: u64 = 4;
            const ROUNDS: u32 = 3;
            let pool = pool(4);
            // Stands in for the index.
            let published = Mutex::new(Vec::<(ChunkId, BlockKey)>::new());
            thread::scope(|scope| {
                for thread in 0..THREADS {
                    let (pool, published) = (&pool, &published);
                    scope.spawn(move || {
                        for round in 0..ROUNDS {
                            let block = BlockKey::new(FileVersionId::new(thread), round);
                            if let Some(mut writer) = pool.allocate() {
                                fill(&mut writer, block);
                                let reader = writer.publish(block);
                                assert!(holds_its_block(&reader));
                                published.lock().unwrap().push((reader.chunk(), block));
                            }
                            let entry = {
                                let published = published.lock().unwrap();
                                published
                                    .get(round as usize % published.len().max(1))
                                    .copied()
                            };
                            // Maybe evicted, and its chunk reused, by now.
                            if let Some((chunk, block)) = entry
                                && let Some(reader) = pool.read(chunk, block)
                            {
                                assert!(holds_its_block(&reader));
                            }
                            if round % 2 == 1 {
                                let oldest = {
                                    let mut published = published.lock().unwrap();
                                    (!published.is_empty()).then(|| published.remove(0))
                                };
                                if let Some((chunk, block)) = oldest {
                                    let victim = pool.pin_for_eviction(chunk).unwrap();
                                    assert_eq!(victim.block(), block);
                                    assert!(victim.unpublish());
                                }
                            }
                        }
                    });
                }
            });
            for (chunk, block) in published.into_inner().unwrap() {
                assert!(pool.read(chunk, block).unwrap().unpublish());
            }
            assert_eq!(pool.free_count(), pool.chunk_count());
        });
    }

    #[cfg(not(any(loom, feature = "shuttle")))]
    #[test]
    fn miri_concurrent_striped_memory_slice_drop_and_eviction_drain() {
        const ROUNDS: u32 = if cfg!(miri) { 16 } else { 256 };
        let pool = pool(2);
        for round in 0..ROUNDS {
            let block = BlockKey::new(FileVersionId::new(7), round);
            let mut writer = pool.allocate().unwrap();
            let expected = round.to_le_bytes();
            writer.bytes_mut()[..4].copy_from_slice(&expected);
            let reader = writer.publish(block);
            let chunk = reader.chunk();
            // The first slice warms the chunk. Independent hits then share one striped hold.
            drop(reader.try_into_bytes(0..4).ok().unwrap());
            let pin = |stripe| {
                pool.read_from_table_on_stripe(chunk, block, stripe)
                    .unwrap()
                    .try_into_bytes(0..4)
                    .ok()
                    .unwrap()
            };
            let first = pin(0);
            let victim = pool.pin_for_eviction(chunk).unwrap();
            let gate = std::sync::Barrier::new(2);
            thread::scope(|scope| {
                let gate = &gate;
                scope.spawn(move || {
                    // Race both a same-stripe decrement and a separate stripe's drain.
                    let second = pin((round % 2) as u8);
                    let clone = second.clone();
                    drop(second);
                    gate.wait();
                    assert_eq!(&clone[..], &expected);
                    drop(clone);
                });
                gate.wait();
                assert!(victim.unpublish());
                drop(victim);
                assert_eq!(pool.free_count(), 1);
                assert_eq!(&first[..], &expected);
                drop(first);
            });
            assert_eq!(pool.caller_pinned_chunks(), 0);
            assert_eq!(pool.free_count(), 2);
        }

        // Race the last slice against pool teardown, then force it to outlive the pool.
        for after_drop in [false, true] {
            let (pool, _, _, last) = striped_chunk();
            let inner = Arc::downgrade(&pool.inner);
            let gate = std::sync::Barrier::new(2);
            thread::scope(|scope| {
                scope.spawn(|| {
                    gate.wait();
                    assert_eq!(&last[..], &[77]);
                    drop(last);
                });
                if after_drop {
                    drop(pool);
                    assert_eq!(inner.strong_count(), 1);
                    gate.wait();
                } else {
                    gate.wait();
                    drop(pool);
                }
            });
            assert!(inner.upgrade().is_none());
        }
    }
}
