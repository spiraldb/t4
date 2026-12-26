use std::collections::VecDeque;

use super::super::publication::{PinnedBlock, Victim};
use super::{LandedBlock, PendingWrite, Tiers};
use crate::cache::BlockKey;
use crate::cache::policy::{PlacementPolicy, Tier};
use crate::cache::storage::disk::{CacheFiles, DiskChunkReader, DiskChunkWriter};
use crate::cache::storage::index::BlockTable;
use crate::cache::storage::memory::MemoryChunkReader;

impl Tiers {
    pub(in crate::cache::storage::cache_store) async fn write_disk_batch(
        &self,
        batch: Vec<PendingWrite<'_>>,
    ) {
        let files = &self.disk().files;
        if batch.is_empty() {
            files.compact_log_if_needed(&self.paths);
            return;
        }
        let mut headroom = files.begin_disk_batch();
        let mut moves = Vec::new();
        let mut deferred = Vec::new();
        for write in batch {
            let moving = match write {
                PendingWrite::Victim(victim) => {
                    let Some(reader) = victim.read() else {
                        victim.resolved();
                        continue;
                    };
                    DiskMove::Victim { reader, victim }
                }
                PendingWrite::Landed(landed) if self.blocks.get(landed.block()).is_some() => {
                    self.leave_uncached(landed);
                    continue;
                }
                PendingWrite::Landed(landed) => DiskMove::Landed(landed),
            };
            if !files.can_persist_version(&self.paths, moving.block().file_version())
                || files.is_closed()
                || !headroom.has_free_space()
            {
                self.discard_unwritten(moving);
                continue;
            }
            let Some(writer) = self.allocate_disk_chunk(files) else {
                // A reader or another write can hold the last disk chunk.
                // Only a successful batch can return this victim to CLOCK.
                match moving {
                    DiskMove::Victim { victim, .. } => deferred.push(victim),
                    DiskMove::Landed(landed) => self.leave_uncached(landed),
                }
                continue;
            };
            if !headroom.try_reserve(writer.position().file()) {
                drop(writer);
                self.discard_unwritten(moving);
                continue;
            }
            moves.push((moving, writer));
        }
        let discard_all = |moves: Vec<(DiskMove<'_>, DiskChunkWriter<'_>)>| {
            for (moving, writer) in moves {
                drop(writer);
                self.discard_unwritten(moving);
            }
        };
        // On unwind the log guard must drop before a retired victim calls the policy.
        let mut retired = Vec::new();
        let flushed = files.flush_batch_paths(&self.paths, |ensure_path| {
            retired.extend(moves.extract_if(.., |(moving, _)| {
                !ensure_path(moving.block().file_version())
            }));
        });
        discard_all(retired);
        if flushed.is_err() {
            drop(headroom);
            discard_all(moves);
            for victim in deferred {
                victim.evict();
            }
            return;
        }
        let write_ok = if moves.is_empty() {
            true
        } else {
            let writes = moves
                .iter()
                .map(|(moving, writer)| {
                    let hold = files.hold_chunk_for_write(writer);
                    let buf = match moving {
                        DiskMove::Victim { reader, .. } => {
                            reader.lend_for_write(&self.memory, hold)
                        }
                        DiskMove::Landed(landed) => landed.write_buffer(hold),
                    };
                    crate::io::io_task::PageWrite {
                        buf,
                        at: writer.position(),
                    }
                })
                .collect();
            headroom.mark_writes_submitted();
            files.write_batch(writes).await.is_ok()
        };
        drop(headroom);
        if !write_ok {
            discard_all(moves);
        } else if !moves.is_empty() {
            self.publish_disk_moves(moves);
        }
        files.compact_log_if_needed(&self.paths);
        for victim in deferred {
            if write_ok {
                victim.keep_in_memory();
            } else {
                victim.evict();
            }
        }
    }

    fn publish_disk_moves(&self, moves: Vec<(DiskMove<'_>, DiskChunkWriter<'_>)>) {
        let mut admitted = DiskAdmissions {
            files: &self.disk().files,
            blocks: &self.blocks,
            pending: VecDeque::with_capacity(moves.len()),
        };
        let mut landed_to_finish = Vec::new();
        // The log guard must drop before unresolved victims call the policy on unwind.
        let mut pending = moves.into_iter();
        let mut moving;
        let mut changes = self.log_changes();
        for (next, writer) in &mut pending {
            moving = next;
            let block = moving.block();
            let on_disk = writer.publish(block);
            let source = match &moving {
                DiskMove::Victim { reader, .. } => Some(PinnedBlock::Memory(reader)),
                DiskMove::Landed(_) => None,
            };
            let published =
                self.publish_block(PinnedBlock::Disk(&on_disk), source, changes.as_mut());
            if published {
                admitted.pending.push_back(on_disk);
            }
            match moving {
                DiskMove::Victim { victim, reader } => {
                    if !published {
                        self.evict_memory_reader(reader);
                    }
                    victim.resolved();
                }
                DiskMove::Landed(landed) => landed_to_finish.push(landed),
            }
        }
        drop(changes);
        for landed in landed_to_finish {
            self.leave_uncached(landed);
        }
        admitted.finish(&*self.placement);
    }

    fn discard_unwritten(&self, moving: DiskMove<'_>) {
        match moving {
            DiskMove::Victim { reader, victim } => {
                self.evict_memory_reader(reader);
                victim.resolved();
            }
            DiskMove::Landed(landed) => self.leave_uncached(landed),
        }
    }
}

/// Keep each pin until its callback succeeds. Drop runs after the log lock releases.
struct DiskAdmissions<'a> {
    files: &'a CacheFiles,
    blocks: &'a BlockTable,
    pending: VecDeque<DiskChunkReader<'a>>,
}

impl DiskAdmissions<'_> {
    fn finish(mut self, policy: &dyn PlacementPolicy) {
        while let Some(reader) = self.pending.front() {
            policy.on_admit(Tier::Disk, reader.chunk(), reader.block());
            self.pending.pop_front();
        }
    }
}

impl Drop for DiskAdmissions<'_> {
    fn drop(&mut self) {
        if !self.pending.is_empty() {
            let mut changes = self.files.log_changes();
            for reader in self.pending.drain(..) {
                PinnedBlock::Disk(&reader).evict(self.blocks, changes.as_mut());
            }
        }
    }
}

enum DiskMove<'c> {
    Victim {
        reader: MemoryChunkReader<'c>,
        victim: Victim<'c>,
    },
    Landed(LandedBlock),
}

impl DiskMove<'_> {
    fn block(&self) -> BlockKey {
        match self {
            Self::Victim { reader, .. } => reader.block(),
            Self::Landed(landed) => landed.block(),
        }
    }
}
