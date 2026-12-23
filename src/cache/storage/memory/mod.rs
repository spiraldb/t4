#[cfg(any(miri, not(any(unix, windows))))]
use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::any::Any;
use std::num::NonZeroU32;
use std::ops::Range;
use std::ptr::NonNull;

use bytes::Bytes;
#[cfg(all(unix, not(miri)))]
use rustix::mm::{MapFlags, ProtFlags};
#[cfg(all(windows, not(miri)))]
use windows_sys::Win32::System::Memory::{
    MEM_COMMIT, MEM_RELEASE, MEM_RESERVE, PAGE_READWRITE, VirtualAlloc, VirtualFree,
};

use super::chunks::{ChunkLease, ChunkPin, ChunkTable, ChunkTier, OwnedChunkHold};
use crate::PAGE_SIZE;
use crate::cache::{BLOCK_SIZE, BlockKey, ChunkId};
use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::io::sync::Arc;

mod caller_pins;

use caller_pins::CallerPins;

pub(in crate::cache) struct MemoryPool {
    memory: PoolMemory,
    table: ChunkTable,
    caller_pins: CallerPins,
}

impl MemoryPool {
    pub(in crate::cache) fn new(chunk_count: NonZeroU32) -> Result<Self> {
        Ok(Self {
            memory: PoolMemory::map(chunk_count)?,
            table: ChunkTable::new(chunk_count.get()),
            caller_pins: CallerPins::new(chunk_count.get()),
        })
    }

    pub(in crate::cache) fn chunk_count(&self) -> u32 {
        self.table.chunk_count()
    }

    #[cfg(test)]
    pub(in crate::cache) fn free_count(&self) -> u32 {
        self.table.free_count()
    }

    #[cfg(test)]
    pub(in crate::cache) fn chunk_addr(&self, chunk: ChunkId) -> usize {
        self.memory.chunk_start(chunk).as_ptr() as usize
    }

    #[cfg(test)]
    pub(in crate::cache) fn caller_pinned_chunks(&self) -> u32 {
        self.caller_pins.pinned_chunks()
    }

    #[cfg(any(all(test, feature = "shuttle"), feature = "__fuzz"))]
    pub(in crate::cache) fn blocks_at_rest(
        &self,
    ) -> std::result::Result<Vec<Option<BlockKey>>, String> {
        self.table.blocks_at_rest()
    }

    pub(in crate::cache) fn allocate(&self) -> Option<MemoryChunkWriter<'_>> {
        Some(MemoryChunkWriter {
            lease: self.table.allocate()?,
            memory: &self.memory,
        })
    }

    pub(in crate::cache) fn read(
        &self,
        chunk: ChunkId,
        block: BlockKey,
    ) -> Option<MemoryChunkReader<'_>> {
        Some(MemoryChunkReader {
            pin: self.table.pin_block(chunk, block)?,
            memory: &self.memory,
        })
    }

    pub(in crate::cache) fn pin_for_eviction(
        &self,
        chunk: ChunkId,
    ) -> Option<MemoryChunkReader<'_>> {
        Some(MemoryChunkReader {
            pin: self.table.pin(chunk)?,
            memory: &self.memory,
        })
    }
}

impl ChunkTier for MemoryPool {
    fn chunk_table(&self) -> &ChunkTable {
        &self.table
    }
}

pub(in crate::cache) struct MemoryChunkWriter<'pool> {
    lease: ChunkLease<'pool>,
    memory: &'pool PoolMemory,
}

impl<'pool> MemoryChunkWriter<'pool> {
    #[cfg(test)]
    pub(in crate::cache) fn bytes_mut(&mut self) -> &mut [u8] {
        let start = self.memory.chunk_start(self.lease.chunk());
        // SAFETY: leased to this writer alone; the slice borrows it, so it ends before `publish`.
        unsafe { std::slice::from_raw_parts_mut(start.as_ptr(), BLOCK_SIZE) }
    }

    #[cfg(test)]
    pub(in crate::cache) fn publish(self, block: BlockKey) -> MemoryChunkReader<'pool> {
        MemoryChunkReader {
            pin: self.lease.publish(block),
            memory: self.memory,
        }
    }

    pub(in crate::cache) fn lend_for_read(
        self,
        pool: &Arc<MemoryPool>,
        len: NonZeroU32,
    ) -> (AlignedBuf, LentMemoryChunk<'pool>) {
        let len_bytes = len.get() as usize;
        assert!(
            len_bytes <= BLOCK_SIZE && len_bytes.is_multiple_of(PAGE_SIZE),
            "a read fills whole pages of one chunk"
        );
        let hold = self.lease.hold_owned(pool);
        let start = self.memory.chunk_start(self.lease.chunk());
        // SAFETY: page-aligned; unpublished, so only the read writes it; `hold` keeps it alive.
        let buffer = unsafe { AlignedBuf::lent(start, len, Arc::new(hold)) };
        let lent = LentMemoryChunk {
            lease: self.lease,
            memory: self.memory,
        };
        (buffer, lent)
    }
}

pub(in crate::cache) struct LentMemoryChunk<'pool> {
    lease: ChunkLease<'pool>,
    memory: &'pool PoolMemory,
}

impl<'pool> LentMemoryChunk<'pool> {
    pub(in crate::cache) fn publish(
        self,
        filled: AlignedBuf,
        block: BlockKey,
    ) -> MemoryChunkReader<'pool> {
        let start = self.memory.chunk_start(self.lease.chunk());
        assert_eq!(
            filled.as_ptr(),
            start.as_ptr().cast_const(),
            "a lent chunk publishes once its own buffer is back"
        );
        drop(filled);
        MemoryChunkReader {
            pin: self.lease.publish(block),
            memory: self.memory,
        }
    }
}

pub(in crate::cache) struct MemoryChunkReader<'pool> {
    pin: ChunkPin<'pool>,
    memory: &'pool PoolMemory,
}

impl MemoryChunkReader<'_> {
    #[inline]
    pub(in crate::cache) fn chunk(&self) -> ChunkId {
        self.pin.chunk()
    }

    #[inline]
    pub(in crate::cache) fn block(&self) -> BlockKey {
        self.pin.block()
    }

    pub(in crate::cache) fn lend_for_write(
        &self,
        pool: &Arc<MemoryPool>,
        with: impl Any + Send + Sync,
    ) -> AlignedBuf {
        let hold = self.pin.hold_owned(pool);
        let start = self.memory.chunk_start(self.pin.chunk());
        // SAFETY: page-aligned whole pages; `hold` keeps it unfreed and mapped; nothing writes it.
        unsafe { AlignedBuf::lent(start, PoolMemory::CHUNK_LEN, Arc::new((hold, with))) }
    }

    /// All `BLOCK_SIZE` bytes: only the block's length of them are `block`'s.
    #[inline]
    pub(in crate::cache) fn bytes(&self) -> &[u8] {
        let start = self.memory.chunk_start(self.pin.chunk());
        // SAFETY: the pin keeps writers out, and saw the publish that followed their writes.
        unsafe { std::slice::from_raw_parts(start.as_ptr(), BLOCK_SIZE) }
    }

    /// Returns a zero-copy `Bytes` slice over `range` within this chunk when the pool's
    /// caller-pin budget allows; otherwise gives `self` back so the caller can copy.
    #[inline]
    pub(in crate::cache) fn try_into_bytes(
        self,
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
        if !pool.caller_pins.try_acquire(self.chunk()) {
            return Err(self);
        }
        let hold = self.pin.into_owned(pool);
        let slice = PinnedMemorySlice {
            hold: Some(hold),
            offset: range.start,
            len: range.end - range.start,
        };
        Ok(Bytes::from_owner(slice))
    }

    pub(in crate::cache) fn unpublish(&self) -> bool {
        self.pin.unpublish()
    }
}

/// Keeps a memory chunk pinned and its pool mapped while a caller holds a zero-copy `Bytes`.
struct PinnedMemorySlice {
    hold: Option<OwnedChunkHold<MemoryPool>>,
    offset: usize,
    len: usize,
}

impl Drop for PinnedMemorySlice {
    fn drop(&mut self) {
        if let Some(hold) = self.hold.take() {
            let pool = Arc::clone(hold.tier());
            let chunk = hold.chunk();
            // Release the physical chunk pin before returning the CallerPins budget slot, so the
            // number of physically caller-pinned chunks never transiently exceeds `limit`.
            drop(hold);
            pool.caller_pins.release(chunk);
        }
    }
}

impl AsRef<[u8]> for PinnedMemorySlice {
    fn as_ref(&self) -> &[u8] {
        let hold = self.hold.as_ref().expect("live slice holds its chunk pin");
        let start = hold.tier().memory.chunk_start(hold.chunk());
        // SAFETY: `offset..offset + len` lies within `BLOCK_SIZE`; `hold` keeps the pool mapped
        // and the chunk pinned against reuse, and the pin acquired after its publish.
        unsafe { std::slice::from_raw_parts(start.add(self.offset).as_ptr(), self.len) }
    }
}

/// On Unix and Windows, the OS supplies zeroed pages on first access; under Miri (and other
/// platforms) the pool allocates aligned zeroed memory through the Rust allocator.
struct PoolMemory {
    #[cfg(all(any(unix, windows), not(miri)))]
    mapping: NonNull<u8>,
    #[cfg(any(miri, not(any(unix, windows))))]
    layout: Layout,
    start: NonNull<u8>,
    chunk_count: u32,
}

// SAFETY: plain memory, valid until drop; `MemoryPool` hands out chunks under `ChunkTable`'s rules.
unsafe impl Send for PoolMemory {}
unsafe impl Sync for PoolMemory {}

impl PoolMemory {
    const CHUNK_LEN: NonZeroU32 = NonZeroU32::new(BLOCK_SIZE as u32).expect("a chunk has bytes");

    /// x86-64's, and arm64's with 4 KiB pages.
    const HUGE_PAGE: usize = 2 << 20;

    fn map(chunk_count: NonZeroU32) -> Result<Self> {
        #[cfg(all(any(unix, windows), not(miri)))]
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
        #[cfg(any(miri, not(any(unix, windows))))]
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
    #[cfg(all(target_os = "linux", not(miri)))]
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

    #[cfg(not(all(target_os = "linux", not(miri))))]
    fn ask_for_huge_pages(&self) {}

    fn len_of(chunk_count: u32) -> Option<usize> {
        usize::try_from(chunk_count).ok()?.checked_mul(BLOCK_SIZE)
    }

    /// A huge page more, to start the chunks at one's boundary.
    #[cfg(all(any(unix, windows), not(miri)))]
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

#[cfg(all(unix, not(miri)))]
impl Drop for PoolMemory {
    fn drop(&mut self) {
        let len = Self::mapping_len(self.chunk_count).expect("`map` checked the length");
        // SAFETY: the mapping is this struct's, and every writer and reader borrows the pool.
        let _ = unsafe { rustix::mm::munmap(self.mapping.as_ptr().cast(), len) };
    }
}

#[cfg(all(windows, not(miri)))]
impl Drop for PoolMemory {
    fn drop(&mut self) {
        // SAFETY: all pool borrows have ended. MEM_RELEASE requires the original base and size zero.
        let _ = unsafe { VirtualFree(self.mapping.as_ptr().cast(), 0, MEM_RELEASE) };
    }
}

#[cfg(any(miri, not(any(unix, windows))))]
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

    #[test]
    fn the_chunks_start_at_a_huge_pages_boundary() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let pool = pool(3);
            let first = pool.memory.chunk_start(ChunkId::new(0)).as_ptr() as usize;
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
