use std::num::NonZeroU32;

use crate::PAGE_SIZE_U32;
use crate::cache::io_report::IoReport;
use crate::cache::policy::{Io, MemoryVictim, ReadPolicy, Tier, VictimAction};
use crate::cache::storage::disk::{CacheFiles, DiskChunkReader, DiskChunkWriter};
use crate::cache::storage::index::{Location, PlannedBlock};
use crate::cache::storage::memory::{MemoryChunkReader, MemoryChunkWriter};
use crate::cache::{BlockKey, ChunkId, FileVersionId};
use crate::io::error::{Error, Result};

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
        let on_disk = tiers.ensure_disk_reader_intact(on_disk)?;
        let Some(writer) = tiers.allocate_memory().await? else {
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
                tiers.quarantine_disk_read_error(on_disk, &err);
                return Err(err);
            }
        };
        let on_disk = tiers.ensure_disk_reader_intact(on_disk)?;
        let block = on_disk.block();
        let in_memory = lent.publish(filled, block);
        let (from, to) = (
            Location::Disk(on_disk.chunk()),
            Location::Memory(in_memory.chunk()),
        );
        let mut changes = tiers.disk().files.log().map(|log| log.changes());
        if tiers.disk().files.is_truncated() {
            in_memory.unpublish();
            drop(changes);
            tiers.quarantine_truncated_disk(Some(on_disk));
            return Err(CacheFiles::truncated_error());
        }
        if tiers.blocks.replace_if(block, from, to) {
            if let Some(log) = &mut changes
                && log.knows_version(block.file_version())
            {
                log.free(on_disk.chunk());
            }
            on_disk.unpublish();
            tiers
                .placement
                .on_admit(Tier::Memory, in_memory.chunk(), block);
        } else {
            in_memory.unpublish();
            if tiers.disk().files.is_truncated() {
                drop(changes);
                tiers.quarantine_truncated_disk(Some(on_disk));
                return Err(CacheFiles::truncated_error());
            }
        }
        Ok(Promotion::InMemory(in_memory))
    }
}

impl Tiers {
    /// Batched: one eviction makes room for the insertions after it too.
    const EVICTION_BATCH: usize = 8;

    /// More than one: a victim's chunk goes free only once its readers have left.
    const EVICTION_ROUNDS: usize = 4;

    pub(super) async fn allocate_memory(&self) -> Result<Option<MemoryChunkWriter<'_>>> {
        for _ in 0..Self::EVICTION_ROUNDS {
            if let Some(writer) = self.memory.allocate() {
                return Ok(Some(writer));
            }
            let batch = Self::eviction_batch(self.memory.chunk_count());
            let victims = self.placement.pick_memory_victims(batch);
            if victims.is_empty() {
                return Ok(None);
            }
            self.evict_memory_victims(&victims).await?;
        }
        Ok(self.memory.allocate())
    }

    /// Checks that the disk tier exists, its cache files remain intact (quarantining and flushing
    /// `Free`s if truncated), and every drive retains headroom for a block.
    pub(super) fn takes_disk_block(&self) -> bool {
        self.verify_disk_intact() && self.disk().files.takes_a_block()
    }

    /// Evicts nothing if the tier takes no block: a freed chunk keeps its room in the file.
    pub(super) fn allocate_disk(&self) -> Option<DiskChunkWriter<'_>> {
        if !self.takes_disk_block() {
            return None;
        }
        let files = &self.disk.as_ref()?.files;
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

    async fn evict_memory_victims(&self, victims: &[MemoryVictim]) -> Result<()> {
        for victim in victims {
            match (victim.action(), &self.disk) {
                (VictimAction::Drop, _) | (_, None) => {
                    self.evict_from_memory(victim.chunk());
                }
                (VictimAction::ToDisk, Some(disk)) => {
                    if let Some(held) = self.memory.pin_for_eviction(victim.chunk())
                        && !disk.pending.enqueue(held.chunk(), held.block())
                    {
                        self.placement
                            .on_admit(Tier::Memory, held.chunk(), held.block());
                    }
                }
            }
        }
        Ok(())
    }

    /// Gives back the victims it couldn't move, for memory to keep.
    pub(super) async fn write_disk_batch(
        &self,
        batch: Vec<PendingWrite>,
    ) -> Vec<(ChunkId, BlockKey)> {
        let files = &self.disk().files;
        let mut moves = Vec::new();
        let mut writes = Vec::new();
        let mut kept = Vec::new();
        if !self.verify_disk_intact() {
            for write in batch {
                match write {
                    PendingWrite::Victim { chunk, block } => kept.push((chunk, block)),
                    PendingWrite::Landed(landed) => self.leave_uncached(landed),
                }
            }
            return kept;
        }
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
            let Some(writer) = self.allocate_disk() else {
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
        let frees_logged = files.log().is_none_or(|log| log.changes().flush().is_ok());
        if !frees_logged {
            files.chunks().close();
        }
        if !self.verify_disk_intact() || !frees_logged {
            leave_all(moves, &mut kept);
            return kept;
        }
        if writes.is_empty() {
            leave_all(moves, &mut kept);
            self.compact_log_if_needed();
            return kept;
        }
        let write_ok = files.write_batch(writes).await.is_ok();
        if !self.verify_disk_intact() {
            leave_all(moves, &mut kept);
            return kept;
        }
        if !write_ok {
            leave_all(moves, &mut kept);
            self.compact_log_if_needed();
            return kept;
        }
        let swept = files.lock_quarantine_gate();
        if *swept || files.is_truncated() {
            drop(swept);
            self.quarantine_truncated_disk(None);
            leave_all(moves, &mut kept);
            return kept;
        }
        let mut changes = files.log().map(|log| log.changes());
        for (moving, writer) in moves {
            let block = moving.block();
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
                if let Some(log) = &mut changes {
                    log.add(block, on_disk.chunk());
                }
                if let DiskMove::Victim(victim) = &moving {
                    victim.unpublish();
                }
                self.placement.on_admit(Tier::Disk, on_disk.chunk(), block);
            } else {
                on_disk.unpublish();
            }
            if let DiskMove::Landed(landed) = moving {
                self.leave_uncached(landed);
            }
        }
        drop(changes);
        drop(swept);
        self.compact_log_if_needed();
        kept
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

    fn compact_log_if_needed(&self) {
        let files = &self.disk().files;
        if let Some(log) = files.log()
            && !files.is_truncated()
            && let Err(error) = log.compact_if_needed(&self.paths)
        {
            files.chunks().close();
            if error.kind() == std::io::ErrorKind::InvalidData {
                files.invalidate_owners_for_restart();
            }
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

    pub(super) fn evict_from_disk(&self, chunk: ChunkId) -> bool {
        let Some(victim) = self.disk().files.chunks().pin_for_eviction(chunk) else {
            return false;
        };
        self.evict_disk_reader(victim)
    }

    /// Returns `true` if the disk tier exists and every cache file keeps its expected size.
    /// Otherwise runs the one-time truncation quarantine (or waits for it to finish) and returns
    /// `false`.
    pub(super) fn verify_disk_intact(&self) -> bool {
        let Some(disk) = &self.disk else {
            return false;
        };
        if disk.files.files_intact() {
            return true;
        }
        self.quarantine_truncated_disk(None);
        false
    }

    /// Checks that the disk tier's files remain intact for `reader`, quarantining `reader` and
    /// every remaining disk chunk if not.
    pub(super) fn ensure_disk_reader_intact<'c>(
        &self,
        reader: DiskChunkReader<'c>,
    ) -> Result<DiskChunkReader<'c>> {
        if self.disk().files.files_intact() {
            Ok(reader)
        } else {
            self.quarantine_truncated_disk(Some(reader));
            Err(CacheFiles::truncated_error())
        }
    }

    /// Evicts the disk chunk whose read failed. On a short read (`UnexpectedEof`), closes the
    /// disk tier and atomically sweeps every published disk chunk under one log guard so no
    /// later write can extend a shortened cache file across still-indexed chunks.
    pub(super) fn quarantine_disk_read_error(&self, victim: DiskChunkReader<'_>, err: &Error) {
        if matches!(err, Error::Io(io_err) if io_err.kind() == std::io::ErrorKind::UnexpectedEof) {
            self.quarantine_truncated_disk(Some(victim));
        } else {
            self.evict_disk_reader(victim);
        }
    }

    /// Marks the disk tier truncated, closes it, and runs the one-time sweep that unpublishes
    /// `victim` and every remaining published disk chunk, removes their index entries, and
    /// flushes `Free` records to the persistence log.
    pub(super) fn quarantine_truncated_disk(&self, victim: Option<DiskChunkReader<'_>>) {
        let files = &self.disk().files;
        files.mark_truncated();
        let mut swept = files.lock_quarantine_gate();
        if *swept {
            if let Some(victim) = victim {
                let closed = self.evict_disk_reader_with(victim, |_, _| {});
                debug_assert!(!closed, "sweep already unpublished every disk chunk");
            }
            return;
        }
        let mut changes = files.log().map(|log| log.changes());
        let first_chunk = victim.as_ref().map(DiskChunkReader::chunk);
        if let Some(victim) = victim {
            self.evict_disk_reader_with(victim, |chunk, version| {
                if let Some(log) = &mut changes
                    && log.knows_version(version)
                {
                    log.free(chunk);
                }
            });
        }
        for index in 0..files.chunks().chunk_count() {
            let chunk = ChunkId::new(index);
            if Some(chunk) == first_chunk {
                continue;
            }
            if let Some(victim) = files.chunks().pin_for_eviction(chunk) {
                self.evict_disk_reader_with(victim, |chunk, version| {
                    if let Some(log) = &mut changes
                        && log.knows_version(version)
                    {
                        log.free(chunk);
                    }
                });
            }
        }
        if let Some(log) = &mut changes {
            let _ = log.flush();
        }
        *swept = true;
    }

    /// Evicts the disk chunk pinned by `victim`, logging `Free` if this call closed it,
    /// and releases the reader pin.
    fn evict_disk_reader(&self, victim: DiskChunkReader<'_>) -> bool {
        let files = &self.disk().files;
        let mut changes = files.log().map(|log| log.changes());
        self.evict_disk_reader_with(victim, |chunk, version| {
            if let Some(log) = &mut changes
                && log.knows_version(version)
            {
                log.free(chunk);
            }
        })
    }

    fn evict_disk_reader_with(
        &self,
        victim: DiskChunkReader<'_>,
        on_close: impl FnOnce(ChunkId, FileVersionId),
    ) -> bool {
        let chunk = victim.chunk();
        let closed = victim.unpublish();
        if closed {
            on_close(chunk, victim.block().file_version());
        }
        self.forget_if_closed(closed, victim.block(), Location::Disk(chunk))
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
