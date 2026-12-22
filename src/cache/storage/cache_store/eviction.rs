use std::num::NonZeroU32;

use crate::PAGE_SIZE_U32;
use crate::cache::io_report::IoReport;
use crate::cache::policy::{Io, MemoryVictim, ReadPolicy, Tier, VictimAction};
use crate::cache::storage::chunks::ChunkTier;
use crate::cache::storage::disk::{CacheFiles, DiskChunkReader, DiskChunkWriter};
use crate::cache::storage::index::{Location, PlannedBlock};
use crate::cache::storage::memory::{MemoryChunkReader, MemoryChunkWriter};
use crate::cache::{BlockKey, ChunkId};
use crate::io::error::Result;

use super::disk_writer::{LandedBlock, PendingWrite};
use super::{ObjectCache, Tiers};

impl ObjectCache {
    /// If the block left disk meanwhile, the memory copy still serves the caller, then goes back.
    pub(super) async fn promote<'c>(
        &'c self,
        on_disk: DiskChunkReader<'c>,
        block: &PlannedBlock,
        reads: &dyn ReadPolicy,
    ) -> Result<Promotion<'c>> {
        let tiers = &*self.tiers;
        let Some(writer) = tiers.allocate_memory() else {
            return Ok(Promotion::NoRoom(on_disk));
        };
        let range = block.object_range();
        let pages = u32::try_from(range.end - range.start)
            .ok()
            .and_then(|len| NonZeroU32::new(len.next_multiple_of(PAGE_SIZE_U32)))
            .expect("a block is a chunk's bytes or fewer, one or more");
        let (buffer, lent) = writer.lend_for_read(&tiers.memory, pages);
        let report = IoReport::start(
            reads,
            Io::DiskRead {
                drive: on_disk.position().file(),
                bytes: pages.get(),
            },
            &self.clock,
        );
        let filled = match report
            .awaiting(tiers.disk().files.read_chunk_start(&on_disk, buffer))
            .await
        {
            Ok(filled) => filled,
            Err(err) => {
                tiers.evict_disk_reader(on_disk);
                return Err(err);
            }
        };
        let block = on_disk.block();
        let in_memory = lent.publish(filled, block);
        let (from, to) = (
            Location::Disk(on_disk.chunk()),
            Location::Memory(in_memory.chunk()),
        );
        let mut changes = tiers.disk().files.log().map(|log| log.changes());
        let replaced = tiers.blocks.replace_if(block, from, to);
        if replaced {
            if on_disk.unpublish()
                && let Some(log) = &mut changes
            {
                log.free(block.file_version(), on_disk.chunk());
            }
            let still_published = tiers.confirm_chunk_published(block, to);
            drop(changes);
            if still_published {
                tiers
                    .placement
                    .on_admit(Tier::Memory, in_memory.chunk(), block);
            }
        } else {
            in_memory.unpublish();
            drop(changes);
        }
        Ok(Promotion::InMemory(in_memory))
    }
}

impl Tiers {
    /// Batched: one eviction makes room for the insertions after it too.
    const EVICTION_BATCH: usize = 8;

    /// More than one: a victim's chunk goes free only once its readers have left.
    const EVICTION_ROUNDS: usize = 4;

    pub(super) fn allocate_memory(&self) -> Option<MemoryChunkWriter<'_>> {
        for _ in 0..Self::EVICTION_ROUNDS {
            if let Some(writer) = self.memory.allocate() {
                return Some(writer);
            }
            let batch = Self::eviction_batch(self.memory.chunk_count());
            let victims = self.placement.pick_memory_victims(batch);
            if victims.is_empty() {
                return None;
            }
            self.evict_memory_victims(&victims);
        }
        self.memory.allocate()
    }

    /// Checks that the disk tier exists, is open, and every drive retains headroom for a block.
    pub(super) fn takes_disk_block(&self) -> bool {
        self.disk
            .as_ref()
            .is_some_and(|disk| disk.files.takes_a_block())
    }

    /// Evicts nothing if the tier takes no block: a freed chunk keeps its room in the file.
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn allocate_disk(&self) -> Option<DiskChunkWriter<'_>> {
        let files = &self.disk.as_ref()?.files;
        if !files.takes_a_block() {
            return None;
        }
        self.allocate_disk_chunk(files)
    }

    fn allocate_disk_chunk<'a>(&'a self, files: &'a CacheFiles) -> Option<DiskChunkWriter<'a>> {
        for _ in 0..Self::EVICTION_ROUNDS {
            if let Some(writer) = files.chunks().allocate() {
                return Some(writer);
            }
            let batch = Self::eviction_batch(files.chunks().chunk_count());
            let victims = self.placement.pick_disk_victims(batch);
            if victims.is_empty() {
                return None;
            }
            for chunk in victims {
                self.evict_from_disk(chunk);
            }
        }
        files.chunks().allocate()
    }

    /// At most a sixteenth of the tier, so a small one isn't emptied for one block.
    fn eviction_batch(chunk_count: u32) -> usize {
        (chunk_count as usize / 16).clamp(1, Self::EVICTION_BATCH)
    }

    fn evict_memory_victims(&self, victims: &[MemoryVictim]) {
        #[cfg(feature = "simulation")]
        let mut enqueued_for_disk = false;
        for victim in victims {
            match (victim.action(), &self.disk) {
                (VictimAction::Drop, _) | (_, None) => {
                    self.evict_from_memory(victim.chunk());
                }
                (VictimAction::ToDisk, Some(disk)) => {
                    if let Some(held) = self.memory.pin_for_eviction(victim.chunk()) {
                        match disk.pending.enqueue_victim(held.chunk(), held.block()) {
                            super::disk_writer::VictimEnqueue::Queued => {
                                #[cfg(feature = "simulation")]
                                {
                                    enqueued_for_disk = true;
                                }
                            }
                            super::disk_writer::VictimEnqueue::Full => {
                                self.placement
                                    .on_admit(Tier::Memory, held.chunk(), held.block());
                            }
                            super::disk_writer::VictimEnqueue::Closed => {
                                self.forget_if_closed(
                                    held.unpublish(),
                                    held.block(),
                                    Location::Memory(victim.chunk()),
                                );
                            }
                        }
                    }
                }
            }
        }
        #[cfg(feature = "simulation")]
        if enqueued_for_disk && let Some(disk) = &self.disk {
            disk.pending.auto_step_if_enabled();
        }
    }

    /// Gives back the victims it couldn't move, for memory to keep.
    pub(super) async fn write_disk_batch(&self, batch: Vec<PendingWrite>) {
        let mut batch_victims = super::disk_writer::UnwindVictims::new(self, &batch);
        let files = &self.disk().files;
        let mut headroom = files.begin_disk_batch();
        let mut moves = Vec::new();
        let mut writes = Vec::new();
        let mut kept = Vec::new();
        for write in batch {
            let moving = match write {
                PendingWrite::Victim { chunk, block } => match self.memory.read(chunk, block) {
                    Some(victim) => DiskMove::Victim(victim),
                    None => continue,
                },
                PendingWrite::Landed(landed) if self.blocks.get(landed.block()).is_some() => {
                    self.leave_uncached(landed);
                    continue;
                }
                PendingWrite::Landed(landed) => DiskMove::Landed(landed),
            };
            if files
                .log()
                .is_some_and(|log| !log.knows_version(moving.block().file_version()))
            {
                self.discard_unlogged(moving);
                continue;
            }
            let writer = if !files.chunks().is_closed() && headroom.has_free_space() {
                self.allocate_disk_chunk(files)
                    .filter(|writer| headroom.try_reserve(writer.position().file()))
            } else {
                None
            };
            let Some(writer) = writer else {
                self.leave_unmoved(moving, &mut kept);
                continue;
            };
            let hold = writer.hold_for_write(files.chunks());
            let buf = match &moving {
                DiskMove::Victim(victim) => victim.lend_for_write(&self.memory, hold),
                DiskMove::Landed(landed) => landed.write_buffer(hold),
            };
            writes.push(crate::io::io_task::PageWrite {
                buf,
                at: writer.position(),
            });
            moves.push((moving, writer));
        }
        let leave_all = |moves: Vec<(DiskMove<'_>, DiskChunkWriter<'_>)>,
                         kept: &mut Vec<(ChunkId, BlockKey)>| {
            for (moving, _) in moves {
                self.leave_unmoved(moving, kept);
            }
        };
        let frees_logged = files.log().is_none_or(|log| {
            let batch_versions: Vec<u64> = moves
                .iter()
                .map(|(moving, _)| moving.block().file_version().get())
                .collect();
            log.changes()
                .flush_for_batch(&self.paths, &batch_versions)
                .is_ok()
        });
        if !frees_logged {
            drop(headroom);
            files.chunks().close();
            leave_all(moves, &mut kept);
            batch_victims.return_kept(kept);
            return;
        }
        if writes.is_empty() {
            drop(headroom);
            leave_all(moves, &mut kept);
            self.compact_log_if_needed();
            batch_victims.return_kept(kept);
            return;
        }
        headroom.mark_writes_submitted();
        let write_ok = files.write_batch(writes).await.is_ok();
        drop(headroom);
        if !write_ok {
            leave_all(moves, &mut kept);
            self.compact_log_if_needed();
            batch_victims.return_kept(kept);
            return;
        }
        let mut admitted = Vec::with_capacity(moves.len());
        let mut landed_to_finish = Vec::new();
        let mut retired_unlogged = Vec::new();
        let mut changes = files.log().map(|log| log.changes());
        for (moving, writer) in moves {
            let block = moving.block();
            if changes
                .as_ref()
                .is_some_and(|log| !log.knows_version(block.file_version()))
            {
                drop(writer);
                retired_unlogged.push(moving);
                continue;
            }
            let on_disk = writer.publish(block);
            let to = Location::Disk(on_disk.chunk());
            let cached = match &moving {
                DiskMove::Victim(victim) => {
                    self.blocks
                        .replace_if(block, Location::Memory(victim.chunk()), to)
                }
                DiskMove::Landed(_) => self.blocks.insert_if_absent(block, to),
            };
            if cached {
                if let DiskMove::Victim(victim) = &moving {
                    victim.unpublish();
                }
                if self.confirm_chunk_published(block, to) {
                    if let Some(log) = &mut changes {
                        log.add(block, on_disk.chunk());
                    }
                    admitted.push((on_disk.chunk(), block));
                }
            } else {
                on_disk.unpublish();
            }
            if let DiskMove::Landed(landed) = moving {
                landed_to_finish.push(landed);
            }
        }
        drop(changes);
        for landed in landed_to_finish {
            self.leave_uncached(landed);
        }
        for moving in retired_unlogged {
            self.discard_unlogged(moving);
        }
        for (chunk, block) in admitted {
            self.placement.on_admit(Tier::Disk, chunk, block);
        }
        self.compact_log_if_needed();
        batch_victims.return_kept(kept);
    }

    fn discard_unlogged(&self, moving: DiskMove<'_>) {
        match moving {
            DiskMove::Victim(victim) => {
                self.forget_if_closed(
                    victim.unpublish(),
                    victim.block(),
                    Location::Memory(victim.chunk()),
                );
            }
            DiskMove::Landed(landed) => self.leave_uncached(landed),
        }
    }

    pub(super) fn compact_log_if_needed(&self) {
        let files = &self.disk().files;
        if let Some(log) = files.log()
            && log.compact_if_needed(&self.paths).is_err()
        {
            files.chunks().close();
        }
    }

    fn leave_unmoved(&self, moving: DiskMove<'_>, kept: &mut Vec<(ChunkId, BlockKey)>) {
        match moving {
            DiskMove::Victim(victim) => kept.push((victim.chunk(), victim.block())),
            DiskMove::Landed(landed) => self.leave_uncached(landed),
        }
    }

    pub(super) fn evict_from_memory(&self, chunk: ChunkId) -> bool {
        let Some(victim) = self.memory.pin_for_eviction(chunk) else {
            return false;
        };
        self.forget_if_closed(victim.unpublish(), victim.block(), Location::Memory(chunk))
    }

    pub(super) fn drop_memory_block(&self, chunk: ChunkId, block: BlockKey) {
        if let Some(held) = self.memory.read(chunk, block) {
            self.forget_if_closed(held.unpublish(), block, Location::Memory(chunk));
        }
    }

    pub(super) fn evict_from_disk(&self, chunk: ChunkId) -> bool {
        let Some(victim) = self.disk().files.chunks().pin_for_eviction(chunk) else {
            return false;
        };
        self.evict_disk_reader(victim)
    }

    /// Evicts the disk chunk pinned by `victim`, logging `Free` if this call closed it,
    /// and releases the reader pin.
    pub(super) fn evict_disk_reader(&self, victim: DiskChunkReader<'_>) -> bool {
        let files = &self.disk().files;
        let mut changes = files.log().map(|log| log.changes());
        let chunk = victim.chunk();
        let closed = victim.unpublish();
        if closed && let Some(log) = &mut changes {
            log.free(victim.block().file_version(), chunk);
        }
        self.forget_if_closed(closed, victim.block(), Location::Disk(chunk))
    }

    /// Confirms the pinned chunk named by `location` is still published after indexing `key`.
    /// If a concurrent eviction unpublished it before the index update, the caller's reader pin
    /// still holds `READERS >= 1` (preventing reuse/ABA until it drops), so `remove_if` clears
    /// only this stale entry and returns `false`.
    pub(super) fn confirm_chunk_published(&self, key: BlockKey, location: Location) -> bool {
        let published = match location {
            Location::Memory(chunk) => self.memory.chunk_table().is_published(chunk),
            Location::Disk(chunk) => self.disk().files.chunks().chunk_table().is_published(chunk),
        };
        if !published {
            self.blocks.remove_if(key, location);
        }
        published
    }

    /// Closed first, so a read that finds the entry from then on finds the chunk closed.
    fn forget_if_closed(&self, closed: bool, block: BlockKey, location: Location) -> bool {
        if closed {
            self.blocks.remove_if(block, location);
        }
        closed
    }
}

pub(super) enum Promotion<'cache> {
    InMemory(MemoryChunkReader<'cache>),
    NoRoom(DiskChunkReader<'cache>),
}

enum DiskMove<'c> {
    Victim(MemoryChunkReader<'c>),
    Landed(LandedBlock),
}

impl DiskMove<'_> {
    fn block(&self) -> BlockKey {
        match self {
            Self::Victim(victim) => victim.block(),
            Self::Landed(landed) => landed.block(),
        }
    }
}
