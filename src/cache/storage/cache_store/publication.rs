use super::Tiers;
use crate::cache::policy::Tier;
use crate::cache::storage::disk::{CacheFiles, DiskChunkReader, DiskChunkWriter};
use crate::cache::storage::index::Location;
use crate::cache::storage::memory::MemoryChunkReader;
use crate::cache::storage::persistence::LogChanges;
use crate::cache::{BlockKey, ChunkId};
use crate::io::sync::catch_foreign_unwind;

impl Tiers {
    /// Batched: one eviction makes room for the insertions after it too.
    const EVICTION_BATCH: usize = 8;

    /// More than one: a victim's chunk goes free only once its readers have left.
    pub(super) const EVICTION_ROUNDS: usize = 4;

    pub(super) fn allocate_disk_chunk<'a>(
        &'a self,
        files: &'a CacheFiles,
    ) -> Option<DiskChunkWriter<'a>> {
        for _ in 0..Self::EVICTION_ROUNDS {
            if let Some(writer) = files.allocate_chunk() {
                return Some(writer);
            }
            let batch = Self::eviction_batch(files.chunk_count());
            let victims = self.placement.pick_disk_victims(batch);
            if victims.is_empty() {
                return None;
            }
            let mut changes = files.log_changes();
            for chunk in victims {
                if let Some(victim) = files.pin_chunk_for_eviction(chunk) {
                    self.evict_disk_reader_locked(victim, changes.as_mut());
                }
            }
        }
        files.allocate_chunk()
    }

    /// At most a sixteenth of the tier, so a small one isn't emptied for one block.
    pub(super) fn eviction_batch(chunk_count: u32) -> usize {
        (chunk_count as usize / 16).clamp(1, Self::EVICTION_BATCH)
    }

    pub(super) fn evict_from_memory(&self, chunk: ChunkId) -> bool {
        let Some(victim) = self.memory.pin_for_eviction(chunk) else {
            return false;
        };
        self.evict_memory_reader(victim)
    }

    pub(super) fn evict_memory_reader(&self, victim: MemoryChunkReader<'_>) -> bool {
        self.forget_if_closed(
            victim.unpublish(),
            victim.block(),
            Location::Memory(victim.chunk()),
        )
    }

    fn drop_memory_block(&self, chunk: ChunkId, block: BlockKey) {
        if let Some(held) = self.memory.read(chunk, block) {
            self.evict_memory_reader(held);
        }
    }

    /// Evicts the disk chunk pinned by `victim`, logging `Free` if this call closed it,
    /// and releases the reader pin.
    pub(super) fn evict_disk_reader(&self, victim: DiskChunkReader<'_>) -> bool {
        self.evict_disk_reader_locked(victim, self.log_changes().as_mut())
    }

    /// As `evict_disk_reader`, when the caller already holds the persistence log lock.
    pub(super) fn evict_disk_reader_locked(
        &self,
        victim: DiskChunkReader<'_>,
        changes: Option<&mut LogChanges<'_>>,
    ) -> bool {
        let chunk = victim.chunk();
        let closed = PinnedBlock::Disk(&victim).unpublish(changes);
        self.forget_if_closed(closed, victim.block(), Location::Disk(chunk))
    }

    pub(super) fn publish_memory(
        &self,
        reader: &MemoryChunkReader<'_>,
        from: Option<&DiskChunkReader<'_>>,
    ) {
        let mut changes = from.and_then(|_| self.log_changes());
        let admitted = self.publish_block(
            PinnedBlock::Memory(reader),
            from.map(PinnedBlock::Disk),
            changes.as_mut(),
        );
        drop(changes);
        if let Some((chunk, block)) = admitted {
            Victim::admit_memory(self, chunk, block);
        }
    }

    /// The pins prevent reuse until the index and the log agree.
    /// The caller reports the admission after it releases the log lock.
    pub(super) fn publish_block(
        &self,
        destination: PinnedBlock<'_>,
        source: Option<PinnedBlock<'_>>,
        mut changes: Option<&mut LogChanges<'_>>,
    ) -> Option<(ChunkId, BlockKey)> {
        let (block, to) = destination.identity();
        let expected = source.as_ref().map(|reader| {
            let (old_block, from) = reader.identity();
            debug_assert_eq!(old_block, block);
            from
        });
        if !self.blocks.install(block, expected, to) {
            destination.unpublish(None);
            return None;
        }
        if let Some(reader) = source {
            reader.unpublish(changes.as_deref_mut());
        }

        // Eviction can close the destination before the index names it.
        // The pin prevents reuse until remove_if clears the stale entry.
        let (chunk, published) = match destination {
            PinnedBlock::Memory(reader) => {
                (reader.chunk(), self.memory.is_published(reader.chunk()))
            }
            PinnedBlock::Disk(reader) => (reader.chunk(), reader.is_published()),
        };
        if !published {
            self.blocks.remove_if(block, to);
            return None;
        }
        if let Location::Disk(chunk) = to
            && let Some(log) = changes
        {
            log.add(block, chunk);
        }
        Some((chunk, block))
    }

    /// Closed first, so a read that finds the entry from then on finds the chunk closed.
    fn forget_if_closed(&self, closed: bool, block: BlockKey, location: Location) -> bool {
        if closed {
            self.blocks.remove_if(block, location);
        }
        closed
    }
}

pub(super) enum PinnedBlock<'a> {
    Memory(&'a MemoryChunkReader<'a>),
    Disk(&'a DiskChunkReader<'a>),
}

impl PinnedBlock<'_> {
    fn identity(&self) -> (BlockKey, Location) {
        match self {
            Self::Memory(reader) => (reader.block(), Location::Memory(reader.chunk())),
            Self::Disk(reader) => (reader.block(), Location::Disk(reader.chunk())),
        }
    }

    fn unpublish(self, changes: Option<&mut LogChanges<'_>>) -> bool {
        match self {
            Self::Memory(reader) => reader.unpublish(),
            Self::Disk(reader) => {
                let closed = reader.unpublish();
                if closed && let Some(log) = changes {
                    log.free(reader.block().file_version(), reader.chunk());
                }
                closed
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum VictimState {
    Unresolved,
    Admitting,
    Resolved,
}

/// CLOCK clears occupancy on selection. Until the move resolves, cancellation
/// must restore the bit if the same block still owns the chunk.
pub(super) struct Victim<'a> {
    tiers: &'a Tiers,
    chunk: ChunkId,
    block: BlockKey,
    state: VictimState,
}

impl<'a> Victim<'a> {
    pub(super) fn new(tiers: &'a Tiers, chunk: ChunkId, block: BlockKey) -> Self {
        Self {
            tiers,
            chunk,
            block,
            state: VictimState::Unresolved,
        }
    }

    /// Evict a newly published memory block if `on_admit` unwinds before tracking it.
    fn admit_memory(tiers: &'a Tiers, chunk: ChunkId, block: BlockKey) {
        let mut guard = Self {
            tiers,
            chunk,
            block,
            state: VictimState::Admitting,
        };
        tiers.placement.on_admit(Tier::Memory, chunk, block);
        guard.state = VictimState::Resolved;
    }

    pub(super) fn read(&self) -> Option<MemoryChunkReader<'a>> {
        self.tiers.memory.read(self.chunk, self.block)
    }

    /// The source moved, closed, or no longer belongs to this block.
    pub(super) fn resolved(mut self) {
        self.state = VictimState::Resolved;
    }

    pub(super) fn evict(self) {
        self.tiers.drop_memory_block(self.chunk, self.block);
        self.resolved();
    }

    pub(super) fn keep_in_memory(mut self) {
        self.state = VictimState::Admitting;
        self.return_to_policy();
        self.resolved();
    }

    fn return_to_policy(&self) {
        if let Some(_pin) = self.read() {
            self.tiers
                .placement
                .on_admit(Tier::Memory, self.chunk, self.block);
        }
    }
}

impl Drop for Victim<'_> {
    fn drop(&mut self) {
        match self.state {
            VictimState::Resolved => {}
            VictimState::Admitting => self.tiers.drop_memory_block(self.chunk, self.block),
            VictimState::Unresolved => {
                if catch_foreign_unwind(|| self.return_to_policy()).is_none() {
                    self.tiers.drop_memory_block(self.chunk, self.block);
                }
            }
        }
    }
}
