use super::ChangesGuard;
use super::Tiers;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::policy::PlacementPolicy;
use crate::cache::policy::Tier;
use crate::cache::storage::disk::DiskChunkReader;
use crate::cache::storage::index::BlockTable;
use crate::cache::storage::index::Location;
use crate::cache::storage::memory::MemoryChunkReader;
use crate::cache::storage::memory::MemoryPool;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::atomic::fence;
use crate::io::sync::catch_foreign_unwind;

impl Tiers {
    /// Batched: one eviction makes room for the insertions after it too.
    const EVICTION_BATCH: usize = 8;

    /// More than one: a victim's chunk goes free only once its readers have left.
    pub(super) const EVICTION_ROUNDS: usize = 4;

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
        let evicted = PinnedBlock::Memory(&victim).evict(&self.blocks);
        if evicted {
            self.evicted_blocks.fetch_add(1, Ordering::Relaxed);
        }
        evicted
    }

    /// Evicts the disk chunk pinned by `victim`, logging `Free` if this call closed it,
    /// and releases the reader pin.
    pub(super) fn evict_disk_reader(&self, victim: DiskChunkReader<'_>) -> bool {
        self.evict_disk_reader_locked(victim, &mut self.changes_guard())
    }

    /// As `evict_disk_reader`, when the caller already holds the persistence log lock.
    pub(super) fn evict_disk_reader_locked(
        &self,
        victim: DiskChunkReader<'_>,
        changes: &mut ChangesGuard<'_>,
    ) -> bool {
        PinnedBlock::Disk(&victim, changes).evict(&self.blocks)
    }

    /// A failed close leaves the reader and its log entry intact for the policy.
    pub(super) fn replace_disk_victim(
        &self,
        victim: &DiskChunkReader<'_>,
        changes: &mut ChangesGuard<'_>,
    ) -> bool {
        if !victim.unpublish_if_sole_holder() {
            return false;
        }
        self.evicted_blocks.fetch_add(1, Ordering::Relaxed);
        changes.free_disk_chunk(victim);
        self.blocks
            .remove_if(victim.block(), Location::Disk(victim.chunk()));
        true
    }

    pub(super) fn publish_memory(
        &self,
        reader: &MemoryChunkReader<'_>,
        from: Option<&DiskChunkReader<'_>>,
    ) {
        let destination = PinnedBlock::Memory(reader);
        let admitted = match from {
            Some(source) => self.publish_block(
                destination,
                Some(PinnedBlock::Disk(source, &mut self.changes_guard())),
            ),
            None => self.publish_block(destination, None),
        };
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
        destination: PinnedBlock<'_, '_>,
        source: Option<PinnedBlock<'_, '_>>,
    ) -> bool {
        let (block, to) = destination.identity();
        let expected = source.as_ref().map(|reader| {
            let (old_block, from) = reader.identity();
            debug_assert_eq!(old_block, block);
            from
        });
        // The log lock protects a registered disk ID even after path eviction. Memory promotions
        // check `paths.contains_id`. New reads can recover the ID from the log.
        let version = block.file_version();
        let logged = match &destination {
            PinnedBlock::Disk(_, changes) => changes.log().map(|log| log.accepts_version(version)),
            PinnedBlock::Memory(_) => None,
        };
        let live = || logged.unwrap_or_else(|| self.paths.contains_id(version));
        if !live() || !self.blocks.install(block, expected, to) {
            destination.cancel_before_add();
            return false;
        }
        // Pairs with `BlockTable::remove_version_with`'s SeqCst fence so `install` -> `live()`
        // and `PathTable` retirement -> `remove_version_with` establish Dekker ordering.
        fence(Ordering::SeqCst);
        // A retirement scan can finish between the first check and install.
        let still_live = live();
        if let Some(reader) = source {
            let demoted = matches!(reader, PinnedBlock::Memory(_));
            if reader.unpublish() && demoted {
                self.evicted_blocks.fetch_add(1, Ordering::Relaxed);
            }
        }
        if !still_live {
            destination.cancel_before_add();
            self.blocks.remove_if(block, to);
            return false;
        }

        // Eviction can close the destination before the index names it.
        // The pin prevents reuse until remove_if clears the stale entry.
        let published = match destination {
            PinnedBlock::Memory(reader) => self.memory.is_published(reader.chunk()),
            PinnedBlock::Disk(reader, _) => reader.is_published(),
        };
        if !published {
            self.blocks.remove_if(block, to);
            return false;
        }
        if let PinnedBlock::Disk(reader, changes) = destination
            && let Some(log) = changes.log_mut()
        {
            log.add(block, reader.chunk());
        }
        true
    }
}

pub(super) enum PinnedBlock<'a, 'log> {
    Memory(&'a MemoryChunkReader<'a>),
    Disk(&'a DiskChunkReader<'a>, &'a mut ChangesGuard<'log>),
}

impl PinnedBlock<'_, '_> {
    fn identity(&self) -> (BlockKey, Location) {
        match self {
            Self::Memory(reader) => (reader.block(), Location::Memory(reader.chunk())),
            Self::Disk(reader, _) => (reader.block(), Location::Disk(reader.chunk())),
        }
    }

    pub(super) fn evict(self, blocks: &BlockTable) -> bool {
        let (block, location) = self.identity();
        let closed = self.unpublish();
        if closed {
            blocks.remove_if(block, location);
        }
        closed
    }

    /// The log contains no `Add` for this destination, so cancellation needs no `Free`.
    fn cancel_before_add(&self) {
        match self {
            Self::Memory(reader) => reader.unpublish(),
            Self::Disk(reader, _) => reader.unpublish(),
        };
    }

    fn unpublish(self) -> bool {
        match self {
            Self::Memory(reader) => reader.unpublish(),
            Self::Disk(reader, changes) => {
                let closed = reader.unpublish();
                if closed {
                    changes.free_disk_chunk(reader);
                }
                closed
            }
        }
    }
}

impl ChangesGuard<'_> {
    fn free_disk_chunk(&mut self, reader: &DiskChunkReader<'_>) {
        if let Some(log) = self.log_mut() {
            log.free(reader.block().file_version(), reader.chunk());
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
            PinnedBlock::Memory(held).evict(self.blocks);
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
            PinnedBlock::Memory(&held).evict(self.memory.blocks);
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
