#[cfg(any(miri, loom, not(any(unix, windows))))]
use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::any::Any;
use std::num::NonZeroU32;
use std::ops::Range;
use std::ptr::NonNull;

use bytes::Bytes;
#[cfg(all(unix, not(any(miri, loom))))]
use rustix::mm::{MapFlags, ProtFlags};
#[cfg(all(windows, not(any(miri, loom))))]
use windows_sys::Win32::System::Memory::{
    MEM_COMMIT, MEM_RELEASE, MEM_RESERVE, PAGE_READWRITE, VirtualAlloc, VirtualFree,
};

use super::chunks::{ChunkLease, ChunkPin, ChunkTable, ChunkTier, OwnedChunkHold};
use crate::PAGE_SIZE;
use crate::cache::{BLOCK_SIZE, BlockKey, ChunkId};
#[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
use crate::cache::{policy::Tier, storage::AtRestError};
use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::io::sync::Arc;

mod caller_pins;

use caller_pins::{CallerPins, PromoteOutcome};

struct PoolInner {
    memory: PoolMemory,
    table: ChunkTable,
    caller_pins: CallerPins,
}

impl PoolInner {
    // Only the last drain token releases the shared table hold and its pool share.
    #[inline]
    fn release_striped_chunk(self: &Arc<Self>, chunk: ChunkId) {
        self.table.release_shared_hold(chunk);
        // SAFETY: Promotion added one strong reference before it enabled the stripes.
        // The pool owns a separate Arc for the duration of this callback.
        unsafe { Arc::decrement_strong_count(Arc::as_ptr(self)) };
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
        });
        Ok(Self { inner })
    }

    pub(in crate::cache) fn chunk_count(&self) -> u32 {
        self.inner.table.chunk_count()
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

    #[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
    pub(in crate::cache) fn blocks_at_rest(
        &self,
    ) -> std::result::Result<Vec<Option<BlockKey>>, AtRestError> {
        // Release any idle striped holds before inspecting `ChunkTable` at rest.
        for id in 0..self.chunk_count() {
            self.inner.drain_chunk(ChunkId::new(id));
        }
        self.inner.table.blocks_at_rest(Tier::Memory)
    }

    pub(in crate::cache) fn allocate(&self) -> Option<MemoryChunkWriter<'_>> {
        let inner = &self.inner;
        let lease = inner.table.allocate()?;
        inner.caller_pins.on_allocate(lease.chunk());
        Some(MemoryChunkWriter { lease, inner })
    }

    #[inline]
    pub(in crate::cache) fn read(
        &self,
        chunk: ChunkId,
        block: BlockKey,
    ) -> Option<MemoryChunkReader<'_>> {
        let inner = &self.inner;
        let acquired = inner.caller_pins.try_acquire_striped(
            chunk,
            block,
            |c| inner.table.has_published_flag(c),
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
        self.read_from_table(chunk, block)
    }

    pub(in crate::cache) fn read_from_table(
        &self,
        chunk: ChunkId,
        block: BlockKey,
    ) -> Option<MemoryChunkReader<'_>> {
        let inner = &self.inner;
        Some(MemoryChunkReader {
            inner,
            hold: ReaderHold::Table(inner.table.pin_block(chunk, block)?),
        })
    }

    pub(in crate::cache) fn pin_for_eviction(
        &self,
        chunk: ChunkId,
    ) -> Option<MemoryChunkReader<'_>> {
        let inner = &self.inner;
        Some(MemoryChunkReader {
            inner,
            hold: ReaderHold::Table(inner.table.pin(chunk)?),
        })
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
        MemoryChunkReader {
            inner: self.inner,
            hold: ReaderHold::Table(self.lease.publish(block)),
        }
    }

    pub(in crate::cache) fn lend_for_read(
        self,
        pool: &Arc<MemoryPool>,
        actual_len: NonZeroU32,
    ) -> (AlignedBuf, LentMemoryChunk<'pool>) {
        let actual = actual_len.get() as usize;
        assert!(
            actual <= BLOCK_SIZE,
            "a read fills one chunk's bytes or fewer"
        );
        let len_bytes = actual.next_multiple_of(PAGE_SIZE);
        let len = NonZeroU32::new(len_bytes as u32).expect("non-zero actual_len rounds up > 0");
        let start = self.inner.memory.chunk_start(self.lease.chunk());
        // Zero any sub-page tail padding before lending `start` so callers filling `0..actual`
        // never expose or spill residual bytes from a prior chunk occupant in `actual..len_bytes`.
        if actual < len_bytes {
            // SAFETY: `self` exclusively owns this unpublished chunk (`actual < len_bytes <= BLOCK_SIZE`).
            unsafe {
                start
                    .add(actual)
                    .as_ptr()
                    .write_bytes(0, len_bytes - actual);
            }
        }
        let hold = self.lease.hold_owned(pool);
        // SAFETY: page-aligned; unpublished, so only the read writes it; `hold` keeps it alive.
        let buffer = unsafe { AlignedBuf::lent(start, len, Arc::new(hold)) };
        let lent = LentMemoryChunk {
            lease: self.lease,
            inner: self.inner,
            len,
        };
        (buffer, lent)
    }
}

pub(in crate::cache) struct LentMemoryChunk<'pool> {
    lease: ChunkLease<'pool>,
    inner: &'pool Arc<PoolInner>,
    len: NonZeroU32,
}

impl<'pool> LentMemoryChunk<'pool> {
    pub(in crate::cache) fn publish(
        self,
        filled: AlignedBuf,
        block: BlockKey,
    ) -> MemoryChunkReader<'pool> {
        let start = self.inner.memory.chunk_start(self.lease.chunk());
        assert_eq!(
            filled.as_ptr(),
            start.as_ptr().cast_const(),
            "a lent chunk publishes once its own buffer is back"
        );
        assert_eq!(
            filled.len_u32(),
            self.len.get(),
            "a lent chunk publishes with its lent page length"
        );
        drop(filled);
        MemoryChunkReader {
            inner: self.inner,
            hold: ReaderHold::Table(self.lease.publish_with_len(block, self.len)),
        }
    }
}

enum ReaderHold<'pool> {
    Table(ChunkPin<'pool>),
    Striped {
        chunk: ChunkId,
        block: BlockKey,
        stripe: u8,
    },
    Taken,
}

pub(in crate::cache) struct MemoryChunkReader<'pool> {
    inner: &'pool Arc<PoolInner>,
    hold: ReaderHold<'pool>,
}

impl MemoryChunkReader<'_> {
    #[inline]
    pub(in crate::cache) fn chunk(&self) -> ChunkId {
        match &self.hold {
            ReaderHold::Table(pin) => pin.chunk(),
            ReaderHold::Striped { chunk, .. } => *chunk,
            ReaderHold::Taken => unreachable!("live reader holds a chunk"),
        }
    }

    #[inline]
    pub(in crate::cache) fn block(&self) -> BlockKey {
        match &self.hold {
            ReaderHold::Table(pin) => pin.block(),
            ReaderHold::Striped { block, .. } => *block,
            ReaderHold::Taken => unreachable!("live reader holds a chunk"),
        }
    }

    pub(in crate::cache) fn lend_for_write(
        &self,
        pool: &Arc<MemoryPool>,
        with: impl Any + Send + Sync,
    ) -> AlignedBuf {
        let chunk = self.chunk();
        let (hold, len): (OwnedChunkHold<MemoryPool>, NonZeroU32) = match &self.hold {
            ReaderHold::Table(pin) => (pin.hold_owned(pool), pin.initialized_len()),
            ReaderHold::Striped { .. } => (
                self.inner.table.hold_owned_pinned(chunk, pool),
                self.inner.table.initialized_len(chunk),
            ),
            ReaderHold::Taken => unreachable!("live reader holds a chunk"),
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

    /// Returns a zero-copy `Bytes` slice over `range` within this chunk when the pool's
    /// caller-pin budget allows; otherwise gives `self` back so the caller can copy.
    #[inline]
    pub(in crate::cache) fn try_into_bytes(
        mut self,
        pool: &Arc<MemoryPool>,
        range: Range<usize>,
    ) -> std::result::Result<Bytes, Self> {
        assert!(
            range.start <= range.end && range.end <= BLOCK_SIZE,
            "{range:?} lies within a chunk"
        );
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        assert!(
            Arc::ptr_eq(self.inner, &pool.inner),
            "a hold names the tier its chunk is in"
        );
        let (chunk, stripe) = match std::mem::replace(&mut self.hold, ReaderHold::Taken) {
            ReaderHold::Striped { chunk, stripe, .. } => (chunk, stripe),
            ReaderHold::Table(pin) => match self.promote_table_pin(pin) {
                Ok(promoted) => promoted,
                Err(pin) => {
                    self.hold = ReaderHold::Table(pin);
                    return Err(self);
                }
            },
            ReaderHold::Taken => unreachable!("live reader holds a chunk"),
        };
        let slice = PinnedMemorySlice {
            raw_arc: Arc::as_ptr(self.inner),
            chunk,
            stripe,
            offset: range.start as u32,
            len: (range.end - range.start) as u32,
        };
        Ok(Bytes::from_owner(slice))
    }

    #[cold]
    fn promote_table_pin<'p>(
        &self,
        pin: ChunkPin<'p>,
    ) -> std::result::Result<(ChunkId, u8), ChunkPin<'p>> {
        let chunk = pin.chunk();
        let block = pin.block();
        let stripe_idx = CallerPins::current_stripe();
        let outcome = self.inner.caller_pins.try_promote_or_join(
            chunk,
            block,
            stripe_idx,
            |c| self.inner.table.has_published_flag(c),
            |_| {
                // SAFETY: The borrowed Arc keeps the allocation live. The chunk owns
                // one extra reference until its last drain token returns.
                unsafe { Arc::increment_strong_count(Arc::as_ptr(self.inner)) };
            },
            |c| self.inner.release_striped_chunk(c),
        );
        match outcome {
            PromoteOutcome::AdoptedUnstriped => {
                std::mem::forget(pin);
                Ok((chunk, CallerPins::UNSTRIPED_SLICE))
            }
            PromoteOutcome::AdoptedAndStriped { stripe } => {
                std::mem::forget(pin);
                Ok((chunk, stripe))
            }
            PromoteOutcome::JoinedExisting { stripe } => {
                drop(pin);
                Ok((chunk, stripe))
            }
            PromoteOutcome::Exhausted => Err(pin),
        }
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

/// Keeps a memory chunk pinned and its pool mapped while a caller holds a zero-copy `Bytes`.
struct PinnedMemorySlice {
    raw_arc: *const PoolInner,
    chunk: ChunkId,
    stripe: u8,
    offset: u32,
    len: u32,
}

// SAFETY: `raw_arc` carries a keepalive share of `Arc<PoolInner>`, and `PoolInner: Send + Sync`.
unsafe impl Send for PinnedMemorySlice {}
unsafe impl Sync for PinnedMemorySlice {}

impl Drop for PinnedMemorySlice {
    #[inline]
    fn drop(&mut self) {
        let raw = self.raw_arc;
        if self.stripe == CallerPins::UNSTRIPED_SLICE {
            // SAFETY: `AdoptedUnstriped` gave this slice its own `ChunkTable` hold and its own
            // `Arc<PoolInner>` strong reference, so `raw` stays valid until `decrement_strong_count`.
            unsafe {
                (*raw).table.release_shared_hold(self.chunk);
                CallerPins::release_unstriped_raw(&raw const (*raw).caller_pins, self.chunk);
                Arc::decrement_strong_count(raw);
            }
            return;
        }
        let mut last = false;
        // SAFETY: Our striped hold (and any transferred drain token) keeps `raw` alive up to the
        // synchronizing atomic release inside `release_striped_raw`, and `on_unpin` runs only on
        // the single thread that consumes the final drain token before `decrement_strong_count`.
        unsafe {
            CallerPins::release_striped_raw(
                &raw const (*raw).caller_pins,
                self.stripe,
                self.chunk,
                |c| {
                    (*raw).table.release_shared_hold(c);
                    last = true;
                },
            );
        }
        if last {
            // SAFETY: The last drain token consumes the reference from promotion.
            // All pool accesses above finished before this can free the allocation.
            unsafe { Arc::decrement_strong_count(raw) };
        }
    }
}

impl AsRef<[u8]> for PinnedMemorySlice {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: `chunk`'s striped hold keeps `PoolInner` mapped and `chunk` pinned against reuse
        // after observing its publish; `offset..offset + len <= BLOCK_SIZE`.
        let inner = unsafe { &*self.raw_arc };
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

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::FileVersionId;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::Mutex;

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
        let unstriped = reader.try_into_bytes(&pool, 0..1).ok().unwrap();
        let bytes = pool
            .read(chunk, block)
            .unwrap()
            .try_into_bytes(&pool, 0..1)
            .ok()
            .unwrap();
        drop(unstriped);
        assert_eq!(bytes.as_ptr() as usize, pool.chunk_addr(chunk));
        (pool, chunk, block, bytes)
    }

    fn enable_stripe(pool: &Arc<MemoryPool>, chunk: ChunkId, block: BlockKey, stripe: usize) {
        let inner = &pool.inner;
        let pin = inner
            .table
            .pin_block(chunk, block)
            .expect("chunk remains published during setup");
        let outcome = inner.caller_pins.try_promote_or_join(
            chunk,
            block,
            stripe,
            |c| inner.table.has_published_flag(c),
            |_| unsafe { Arc::increment_strong_count(Arc::as_ptr(inner)) },
            |c| inner.release_striped_chunk(c),
        );
        match outcome {
            PromoteOutcome::AdoptedUnstriped => {
                std::mem::forget(pin);
                inner.table.release_shared_hold(chunk);
                unsafe {
                    CallerPins::release_unstriped_raw(&raw const inner.caller_pins, chunk);
                    Arc::decrement_strong_count(Arc::as_ptr(inner));
                }
            }
            PromoteOutcome::AdoptedAndStriped { stripe: s } => {
                std::mem::forget(pin);
                inner
                    .caller_pins
                    .release_striped(s, chunk, |c| inner.release_striped_chunk(c));
            }
            PromoteOutcome::JoinedExisting { stripe: s } => {
                drop(pin);
                inner
                    .caller_pins
                    .release_striped(s, chunk, |c| inner.release_striped_chunk(c));
            }
            PromoteOutcome::Exhausted => panic!("stripe setup join must succeed"),
        }
    }

    // Resume a reader that saw STRIPE_ENABLED before a possible eviction.
    fn read_after_probe(
        pool: &Arc<MemoryPool>,
        chunk: ChunkId,
        block: BlockKey,
        stripe: usize,
    ) -> Option<Bytes> {
        let inner = &pool.inner;
        let stripe = inner.caller_pins.acquire_after_probe(
            stripe,
            chunk,
            block,
            |c| inner.table.has_published_flag(c),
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
        Some(reader.try_into_bytes(pool, 0..1).ok().unwrap())
    }

    #[test]
    fn two_stripes_keep_one_share_until_the_last_slice_drops() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let (pool, chunk, block, initial) = striped_chunk();
            enable_stripe(&pool, chunk, block, 0);
            enable_stripe(&pool, chunk, block, 1);
            let inner = Arc::downgrade(&pool.inner);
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
        crate::io::test_schedule::TestSchedule::check(|| {
            let (pool, chunk, block, initial) = striped_chunk();
            enable_stripe(&pool, chunk, block, 0);
            enable_stripe(&pool, chunk, block, 1);
            let first = read_after_probe(&pool, chunk, block, 0).unwrap();
            let second = read_after_probe(&pool, chunk, block, 1).unwrap();
            drop(initial);
            drop(pool);

            let one = crate::io::sync::thread::spawn(move || drop(first));
            let two = crate::io::sync::thread::spawn(move || drop(second));
            one.join().unwrap();
            two.join().unwrap();
        });
    }

    #[test]
    fn late_speculation_cannot_release_a_second_share() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
            let unstriped = reader.try_into_bytes(&pool, 0..1).ok().unwrap();
            let striped = pool
                .read(chunk, block)
                .unwrap()
                .try_into_bytes(&pool, 0..1)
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
            let unstriped_a = reader_a.try_into_bytes(&pool, 0..1).ok().unwrap();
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
                    if let Ok(slice_b) = reader_b.try_into_bytes(&mover, 0..1) {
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
        crate::io::test_schedule::TestSchedule::once(|| {
            let pool = pool(3);
            let first = pool.inner.memory.chunk_start(ChunkId::new(0)).as_ptr() as usize;
            assert!(first.is_multiple_of(PoolMemory::HUGE_PAGE));
        });
    }

    #[test]
    fn chunks_are_page_aligned_and_apart() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::once(|| {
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
    fn try_into_bytes_is_zero_copy_releases_pin_on_drop_and_falls_back_at_limit() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
                .try_into_bytes(&pool, offset..offset + len)
                .ok()
                .expect("first chunk fits within pin limit");
            assert_eq!(bytes_a.as_ptr() as usize, pool.chunk_addr(chunk_a) + offset);
            assert_eq!(bytes_a.as_ptr() as usize % PAGE_SIZE, offset % PAGE_SIZE);
            assert_eq!(&bytes_a[..], &expected_a[..]);
            assert_eq!(pool.caller_pinned_chunks(), 1);

            // A second zero-copy slice of the same chunk shares its caller-pin slot.
            let reader_a2 = pool.read(chunk_a, block_a).unwrap();
            let bytes_a2 = reader_a2
                .try_into_bytes(&pool, 100..200)
                .ok()
                .expect("same chunk reuses its slot");
            assert_eq!(bytes_a2.as_ptr() as usize, pool.chunk_addr(chunk_a) + 100);
            assert_eq!(pool.caller_pinned_chunks(), 1);

            // On a 2-chunk pool, the second chunk must stay evictable so try_into_bytes falls back.
            let reader_b = pool.read(chunk_b, block_b).unwrap();
            let returned_b = reader_b
                .try_into_bytes(&pool, 0..64)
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
                .try_into_bytes(&pool, 0..64)
                .ok()
                .expect("chunk_b now fits within pin limit");
            assert!(pool.pin_for_eviction(chunk_b).unwrap().unpublish());
            drop(pool);
            assert_eq!(&bytes_b[..], &expected_b[..]);
            drop(bytes_b);
        });
    }

    #[test]
    fn lend_for_write_uses_exact_lent_pages_and_zeros_tail_page_residue() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::check(|| {
            const THREADS: u64 = 4;
            const ROUNDS: u32 = 3;
            let pool = pool(4);
            // Stands in for the index.
            let published = Mutex::new(Vec::<(ChunkId, BlockKey)>::new());
            crate::io::sync::thread::scope(|scope| {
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
}
