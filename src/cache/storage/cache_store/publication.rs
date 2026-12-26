use super::Tiers;
use crate::cache::policy::{PlacementPolicy, Tier};
use crate::cache::storage::disk::{CacheFiles, DiskChunkReader, DiskChunkWriter};
use crate::cache::storage::index::{BlockTable, Location};
use crate::cache::storage::memory::{MemoryChunkReader, MemoryPool};
use crate::cache::storage::persistence::LogChanges;
use crate::cache::{BlockKey, ChunkId};
use crate::io::sync::atomic::{Ordering, fence};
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

    pub(super) fn memory_placement(&self) -> MemoryPlacement<'_> {
        MemoryPlacement {
            pool: &self.memory,
            blocks: &self.blocks,
            policy: &*self.placement,
        }
    }

    pub(super) fn evict_memory_reader(&self, victim: MemoryChunkReader<'_>) -> bool {
        PinnedBlock::Memory(&victim).evict(&self.blocks, None)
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
        PinnedBlock::Disk(&victim).evict(&self.blocks, changes)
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
        if admitted {
            self.memory_placement()
                .victim(reader.chunk(), reader.block())
                .admit();
        }
    }

    /// The pins prevent reuse until the index and the log agree.
    /// The caller reports the admission after it releases the log lock.
    pub(super) fn publish_block(
        &self,
        destination: PinnedBlock<'_>,
        source: Option<PinnedBlock<'_>>,
        mut changes: Option<&mut LogChanges<'_>>,
    ) -> bool {
        let (block, to) = destination.identity();
        let expected = source.as_ref().map(|reader| {
            let (old_block, from) = reader.identity();
            debug_assert_eq!(old_block, block);
            from
        });
        // The log lock protects a registered disk ID even after FIFO eviction; memory promotions
        // check `paths.contains_id` (new reads re-adopt at resolve; older reads serve from disk).
        let version = block.file_version();
        let logged = match (&changes, to) {
            (Some(log), Location::Disk(_)) => Some(log.knows_version(version)),
            _ => None,
        };
        let live = || logged.unwrap_or_else(|| self.paths.contains_id(version));
        if !live() || !self.blocks.install(block, expected, to) {
            destination.unpublish(None);
            return false;
        }
        // Pairs with `BlockTable::remove_version_with`'s SeqCst fence so `install` -> `live()`
        // and `PathTable` retirement -> `remove_version_with` establish Dekker ordering.
        fence(Ordering::SeqCst);
        // A retirement scan can finish between the first check and install.
        let still_live = live();
        if let Some(reader) = source {
            reader.unpublish(changes.as_deref_mut());
        }
        if !still_live {
            destination.unpublish(None);
            self.blocks.remove_if(block, to);
            return false;
        }

        // Eviction can close the destination before the index names it.
        // The pin prevents reuse until remove_if clears the stale entry.
        let published = match destination {
            PinnedBlock::Memory(reader) => self.memory.is_published(reader.chunk()),
            PinnedBlock::Disk(reader) => reader.is_published(),
        };
        if !published {
            self.blocks.remove_if(block, to);
            return false;
        }
        if let Location::Disk(chunk) = to
            && let Some(log) = changes
        {
            log.add(block, chunk);
        }
        true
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

    pub(super) fn evict(self, blocks: &BlockTable, changes: Option<&mut LogChanges<'_>>) -> bool {
        let (block, location) = self.identity();
        let closed = self.unpublish(changes);
        if closed {
            blocks.remove_if(block, location);
        }
        closed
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

#[derive(Clone, Copy)]
pub(super) struct MemoryPlacement<'a> {
    pool: &'a MemoryPool,
    blocks: &'a BlockTable,
    policy: &'a dyn PlacementPolicy,
}

impl<'a> MemoryPlacement<'a> {
    pub(super) fn victim(self, chunk: ChunkId, block: BlockKey) -> Victim<'a> {
        Victim {
            memory: self,
            chunk,
            block,
            state: VictimState::Unresolved,
        }
    }

    pub(super) fn restore_selection(self, chunk: ChunkId) {
        if let Some(held) = self.pool.pin_for_eviction(chunk) {
            self.restore(&held);
        }
    }

    fn restore(self, held: &MemoryChunkReader<'_>) {
        if catch_foreign_unwind(|| {
            self.policy
                .on_admit(Tier::Memory, held.chunk(), held.block())
        })
        .is_none()
        {
            PinnedBlock::Memory(held).evict(self.blocks, None);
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
    memory: MemoryPlacement<'a>,
    chunk: ChunkId,
    block: BlockKey,
    state: VictimState,
}

impl<'a> Victim<'a> {
    fn admit(mut self) {
        self.state = VictimState::Admitting;
        self.memory
            .policy
            .on_admit(Tier::Memory, self.chunk, self.block);
        self.resolved();
    }

    fn drop_memory_block(&self) {
        if let Some(held) = self.read() {
            PinnedBlock::Memory(&held).evict(self.memory.blocks, None);
        }
    }

    pub(super) fn read(&self) -> Option<MemoryChunkReader<'a>> {
        self.memory.pool.read(self.chunk, self.block)
    }

    /// The source moved, closed, or no longer belongs to this block.
    pub(super) fn resolved(mut self) {
        self.state = VictimState::Resolved;
    }

    pub(super) fn evict(self) {
        self.drop_memory_block();
        self.resolved();
    }

    pub(super) fn keep_in_memory(self) {
        if let Some(_pin) = self.read() {
            self.admit();
        } else {
            self.resolved();
        }
    }
}

impl Drop for Victim<'_> {
    fn drop(&mut self) {
        match self.state {
            VictimState::Resolved => {}
            VictimState::Admitting => self.drop_memory_block(),
            VictimState::Unresolved => {
                if let Some(held) = self.read() {
                    self.memory.restore(&held);
                }
            }
        }
    }
}
