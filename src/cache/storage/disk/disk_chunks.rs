use std::any::Any;
use std::num::NonZeroU32;

#[cfg(verus_only)]
use vstd::prelude::*;

use crate::cache::BLOCK_SIZE_U64;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::storage::cache_file_owner::CacheFileOwner;
#[cfg(any(
    all(test, feature = "shuttle"),
    feature = "__fuzz",
    feature = "simulation"
))]
use crate::cache::storage::chunks::ChunkAtRestError;
use crate::cache::storage::chunks::ChunkLease;
use crate::cache::storage::chunks::ChunkPin;
use crate::cache::storage::chunks::ChunkTable;
use crate::cache::storage::chunks::ChunkTier;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::io_task::FilePosition;
use crate::io::sync::Arc;

pub(super) struct DiskChunks {
    striping: ChunkStriping,
    table: ChunkTable,
}

impl DiskChunks {
    pub(super) fn new(files: NonZeroU32, chunks_per_file: u32) -> Result<Self> {
        let striping = ChunkStriping::new(files, chunks_per_file).ok_or(Error::InvalidArgument(
            "a disk tier holds at most 2^32 - 1 chunks",
        ))?;
        Ok(Self {
            striping,
            table: ChunkTable::new(striping.chunk_count()),
        })
    }

    pub(super) fn chunk_count(&self) -> u32 {
        self.table.chunk_count()
    }

    #[cfg(all(unix, test, feature = "object-store", feature = "shuttle"))]
    pub(super) fn is_published(&self, chunk: ChunkId) -> bool {
        self.table.is_published(chunk)
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn free_count(&self) -> u32 {
        self.table.free_count()
    }

    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    pub(super) fn blocks_at_rest(
        &self,
    ) -> std::result::Result<Vec<Option<BlockKey>>, ChunkAtRestError> {
        self.table.blocks_at_rest()
    }

    pub(super) fn restore_many(&self, blocks: impl IntoIterator<Item = (ChunkId, BlockKey)>) {
        self.table.restore_many(blocks);
    }

    pub(super) fn close(&self) {
        self.table.close();
    }

    pub(super) fn is_closed(&self) -> bool {
        self.table.is_closed()
    }

    pub(super) fn allocate(&self) -> Option<DiskChunkWriter<'_>> {
        let lease = self.table.allocate()?;
        Some(DiskChunkWriter {
            position: self.position(lease.chunk()),
            lease,
        })
    }

    pub(super) fn allocate_masked(
        &self,
        skip_if_free_at_most: Option<u32>,
        preferred: (usize, impl Fn(usize) -> u64),
        fallback: (usize, impl Fn(usize) -> u64),
        accept: impl FnMut(ChunkId) -> bool,
    ) -> std::result::Result<DiskChunkWriter<'_>, u32> {
        let lease =
            self.table
                .allocate_masked(skip_if_free_at_most, preferred, fallback, accept)?;
        Ok(DiskChunkWriter {
            position: self.position(lease.chunk()),
            lease,
        })
    }

    pub(super) fn read(&self, chunk: ChunkId, block: BlockKey) -> Option<DiskChunkReader<'_>> {
        Some(DiskChunkReader {
            pin: self.table.pin_block(chunk, block)?,
            position: self.position(chunk),
        })
    }

    pub(super) fn pin_for_eviction(&self, chunk: ChunkId) -> Option<DiskChunkReader<'_>> {
        Some(DiskChunkReader {
            pin: self.table.pin(chunk)?,
            position: self.position(chunk),
        })
    }

    pub(super) fn position(&self, chunk: ChunkId) -> FilePosition {
        let (file, offset) = self.striping.position(chunk.index());
        FilePosition::new(file, CacheFileOwner::PAGE + offset)
    }
}

#[derive(Clone, Copy)]
pub(super) struct DiskStriping(ChunkStriping);

impl DiskStriping {
    pub(super) fn new(files: NonZeroU32, chunks_per_file: u32) -> Option<Self> {
        ChunkStriping::new(files, chunks_per_file).map(Self)
    }

    pub(super) fn chunk_count(self) -> u32 {
        self.0.chunk_count()
    }

    pub(super) fn file_and_slot(self, chunk: ChunkId) -> (usize, usize) {
        let (file, offset) = self.0.position(chunk.index());
        (file as usize, (offset / BLOCK_SIZE_U64) as usize)
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy)]
struct ChunkStriping {
    files: u32,
    chunks_per_file: u32,
}

#[cfg_attr(verus_only, verus_verify)]
impl ChunkStriping {
    #[cfg(verus_only)]
    verus_impl! {
        #[verifier::type_invariant]
        spec fn numbers_chunks_in_u32(self) -> bool {
            0 < self.files && self.files * self.chunks_per_file <= u32::MAX
        }

        closed spec fn spec_files(self) -> u32 {
            self.files
        }

        closed spec fn spec_chunks_per_file(self) -> u32 {
            self.chunks_per_file
        }

        closed spec fn spec_chunk_count(self) -> u32 {
            (self.files * self.chunks_per_file) as u32
        }

        closed spec fn spec_file(self, chunk: u32) -> int {
            (chunk as int) % (self.files as int)
        }

        closed spec fn spec_offset(self, chunk: u32) -> int {
            ((chunk as int) / (self.files as int)) * (BLOCK_SIZE_U64 as int)
        }
    }

    #[cfg_attr(verus_only, verus_spec(striping =>
        ensures
            striping is Some <==> files.get() * chunks_per_file <= u32::MAX,
            striping is Some ==> {
                let s = striping->0;
                &&& s.spec_files() == files.get()
                &&& s.spec_chunks_per_file() == chunks_per_file
                &&& s.chunk_count() == files.get() * chunks_per_file
            },
    ))]
    fn new(files: NonZeroU32, chunks_per_file: u32) -> Option<Self> {
        let file_count = files.get();
        file_count.checked_mul(chunks_per_file)?;
        Some(Self {
            files: file_count,
            chunks_per_file,
        })
    }

    #[cfg_attr(verus_only, verifier::when_used_as_spec(spec_chunk_count))]
    #[cfg_attr(verus_only, verus_spec(count =>
        ensures
            count == self.spec_chunk_count(),
            count == self.spec_files() * self.spec_chunks_per_file(),
    ))]
    fn chunk_count(self) -> u32 {
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
        }
        self.files * self.chunks_per_file
    }

    #[cfg_attr(verus_only, verus_spec(position =>
        requires
            chunk < self.spec_files() * self.spec_chunks_per_file(),
        ensures
            position.0 == self.spec_file(chunk),
            position.1 == self.spec_offset(chunk),
            position.0 < self.spec_files(),
            position.1 + BLOCK_SIZE_U64 <= self.spec_chunks_per_file() * BLOCK_SIZE_U64,
            position.1 % crate::PAGE_SIZE_U64 == 0,
            (crate::PAGE_SIZE_U64 + position.1) % (crate::PAGE_SIZE_U64 as int) == 0,
            crate::PAGE_SIZE_U64 + position.1 + BLOCK_SIZE_U64 <= u64::MAX,
            (crate::PAGE_SIZE_U64 + position.1) + BLOCK_SIZE_U64
                <= crate::PAGE_SIZE_U64 + self.spec_chunks_per_file() * BLOCK_SIZE_U64,
            chunk == self.spec_files() * (position.1 / BLOCK_SIZE_U64) + position.0,
    ))]
    fn position(self, chunk: u32) -> (u32, u64) {
        let chunk_count = self.chunk_count();
        assert!(
            chunk < chunk_count,
            "chunk {chunk} is past the tier's {chunk_count} chunks"
        );
        #[cfg(verus_only)]
        proof! {
            use_type_invariant(self);
            vstd::arithmetic::div_mod::lemma_multiply_divide_lt(
                chunk as int,
                self.files as int,
                self.chunks_per_file as int,
            );
            vstd::arithmetic::div_mod::lemma_fundamental_div_mod(chunk as int, self.files as int);
        }
        (
            chunk % self.files,
            u64::from(chunk / self.files) * BLOCK_SIZE_U64,
        )
    }
}

impl ChunkTier for DiskChunks {
    fn chunk_table(&self) -> &ChunkTable {
        &self.table
    }
}

pub(in crate::cache::storage) struct DiskChunkWriter<'chunks> {
    lease: ChunkLease<'chunks>,
    position: FilePosition,
}

impl<'chunks> DiskChunkWriter<'chunks> {
    pub(in crate::cache::storage) fn chunk(&self) -> ChunkId {
        self.lease.chunk()
    }

    pub(in crate::cache::storage) fn position(&self) -> FilePosition {
        self.position
    }

    pub(super) fn hold_for_write(
        &self,
        chunks: &Arc<DiskChunks>,
    ) -> impl Any + Send + Sync + use<> {
        self.lease.hold_owned(chunks)
    }

    pub(in crate::cache::storage) fn publish(self, block: BlockKey) -> DiskChunkReader<'chunks> {
        DiskChunkReader {
            pin: self.lease.publish(block),
            position: self.position,
        }
    }
}

pub(in crate::cache::storage) struct DiskChunkReader<'chunks> {
    pin: ChunkPin<'chunks>,
    position: FilePosition,
}

impl DiskChunkReader<'_> {
    pub(super) fn hold_for_read(&self, chunks: &Arc<DiskChunks>) -> impl Any + Send + Sync + use<> {
        self.pin.hold_owned(chunks)
    }

    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    pub(in crate::cache::storage) fn initialized_len(&self) -> u32 {
        self.pin.initialized_len().get()
    }

    pub(in crate::cache::storage) fn chunk(&self) -> ChunkId {
        self.pin.chunk()
    }

    pub(in crate::cache::storage) fn block(&self) -> BlockKey {
        self.pin.block()
    }

    pub(in crate::cache::storage) fn position(&self) -> FilePosition {
        self.position
    }

    pub(in crate::cache::storage) fn is_published(&self) -> bool {
        self.pin.is_published()
    }

    pub(in crate::cache::storage) fn unpublish_if_sole_holder(&self) -> bool {
        self.pin.unpublish_if_sole_holder()
    }

    pub(in crate::cache::storage) fn unpublish(&self) -> bool {
        self.pin.unpublish()
    }
}

#[cfg(test)]
#[cfg(not(feature = "shuttle"))]
mod tests {
    use super::*;
    use crate::cache::FileVersionId;

    const TWO: NonZeroU32 = NonZeroU32::new(2).unwrap();

    #[test]
    fn chunks_stripe_over_the_files() {
        let chunks = DiskChunks::new(TWO, 2).unwrap();
        // Held, or each chunk would be freed as soon as it was allocated.
        let writers: Vec<_> = std::iter::from_fn(|| chunks.allocate()).collect();
        let mut positions: Vec<_> = writers
            .iter()
            .map(|writer| (writer.chunk().index(), writer.position()))
            .collect();
        positions.sort_unstable_by_key(|&(chunk, _)| chunk);
        let (page, block) = (CacheFileOwner::PAGE, BLOCK_SIZE_U64);
        assert_eq!(
            positions,
            [
                (0, FilePosition::new(0, page)),
                (1, FilePosition::new(1, page)),
                (2, FilePosition::new(0, page + block)),
                (3, FilePosition::new(1, page + block)),
            ]
        );
    }

    #[test]
    fn rejects_more_chunks_than_a_tier_numbers() {
        assert!(DiskChunks::new(TWO, u32::MAX).is_err());
        // Counted, not built: its chunk table would take 64 GiB, which CI's runners refuse.
        assert_eq!(
            ChunkStriping::new(TWO, u32::MAX / 2).unwrap().chunk_count(),
            u32::MAX - 1
        );
    }

    #[test]
    fn a_read_in_flight_keeps_its_chunk_from_reuse() {
        let chunks = DiskChunks::new(NonZeroU32::MIN, 1).unwrap();
        let block = BlockKey::new(FileVersionId::new(1), 0);
        let chunk = chunks.allocate().unwrap().publish(block).chunk();
        let reader = chunks.read(chunk, block).unwrap();
        assert_eq!(
            reader.position(),
            FilePosition::new(0, CacheFileOwner::PAGE)
        );

        assert!(chunks.pin_for_eviction(chunk).unwrap().unpublish());
        assert!(chunks.read(chunk, block).is_none());
        assert!(chunks.allocate().is_none(), "the read is still in flight");
        drop(reader);
        assert_eq!(chunks.allocate().unwrap().chunk(), chunk);
    }

    #[test]
    #[should_panic(expected = "is past the tier's")]
    fn position_rejects_out_of_bounds_chunk() {
        let chunks = DiskChunks::new(TWO, 2).unwrap();
        let _ = chunks.position(ChunkId::new(4));
    }
}
