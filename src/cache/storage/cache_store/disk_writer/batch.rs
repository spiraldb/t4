use std::collections::VecDeque;

use super::super::publication::PinnedBlock;
use super::super::publication::Victim;
use super::LandedBlock;
use super::PendingWrite;
use super::Tiers;
use crate::cache::BlockKey;
use crate::cache::policy::PlacementPolicy;
use crate::cache::policy::Tier;
use crate::cache::storage::disk::CacheFiles;
use crate::cache::storage::disk::DiskBatchHeadroom;
use crate::cache::storage::disk::DiskChunkReader;
use crate::cache::storage::disk::DiskChunkWriter;
use crate::cache::storage::index::BlockTable;
use crate::cache::storage::memory::MemoryChunkReader;
use crate::cache::storage::memory::MemoryPool;
use crate::io::aligned_buf::AlignedBuf;
use crate::io::io_task::PageWrite;
use crate::io::sync::Arc;

impl Tiers {
    pub(in crate::cache::storage::cache_store) async fn write_disk_batch(
        &self,
        batch: Vec<PendingWrite<'_>>,
    ) {
        let files = &self.disk().files;
        if batch.is_empty() {
            self.compact_log();
            return;
        }
        // Only this writer can start or finish a compaction retry.
        let throttled = files.log_changes().is_some_and(|log| log.is_throttled());
        let mut headroom = files.begin_disk_batch();
        let mut moves = Vec::new();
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
                    self.finish_landed(landed);
                    continue;
                }
                PendingWrite::Landed(landed) => DiskMove::Landed(landed),
            };
            let version = moving.block().file_version();
            if (!throttled && !files.can_persist_version(&self.paths, version)) || files.is_closed()
            {
                self.discard_unwritten(moving);
                continue;
            }
            let len = moving.write_len();
            let free = headroom.allocate_free(len);
            if throttled
                && !files.log_changes().is_some_and(|mut log| {
                    log.reserve_block(&self.paths, version, moves.len(), free.is_none())
                })
            {
                drop(free);
                self.discard_unwritten(moving);
                continue;
            }
            let Some(writer) =
                free.or_else(|| self.evict_for_write(files, &mut headroom, len, throttled))
            else {
                // A pinned disk tier must not send the same RAM victim back to the queue.
                self.discard_unwritten(moving);
                continue;
            };
            let hold = files.hold_chunk_for_write(&writer);
            let buf = moving.write_buffer(&self.memory, hold);
            debug_assert_eq!(len, buf.len_u32());
            headroom.reserve_selected_chunk(writer.chunk(), len);
            moves.push((moving, writer, buf, len));
        }
        // A closed tier already discarded these writes and retired lost versions.
        if moves.is_empty() && files.is_closed() {
            return;
        }
        let discard_all = |moves: Vec<(DiskMove<'_>, DiskChunkWriter<'_>, AlignedBuf, u32)>| {
            for (moving, writer, buf, _) in moves {
                drop(buf);
                drop(writer);
                self.discard_unwritten(moving);
            }
        };
        // On unwind the log guard must drop before a retired victim calls the policy.
        let mut retired = Vec::new();
        let flushed = files.flush_batch_paths(&self.paths, |ensure_path| {
            retired.extend(moves.extract_if(.., |(moving, ..)| {
                !ensure_path(moving.block().file_version())
            }));
        });
        discard_all(retired);
        let Ok(capacity) = flushed else {
            drop(headroom);
            discard_all(moves);
            self.retire_unreachable();
            return;
        };
        // The flush includes previous Adds and any frees from victim selection.
        if moves.len() > capacity {
            discard_all(moves.split_off(capacity));
        }
        let (moves, writes): (Vec<_>, Vec<_>) = moves
            .into_iter()
            .map(|(moving, writer, buf, len)| {
                let at = writer.position();
                ((moving, writer, len), PageWrite { buf, at })
            })
            .unzip();
        let write_ok = if writes.is_empty() {
            true
        } else {
            headroom.mark_writes_submitted();
            files.write_batch(writes).await.is_ok()
        };
        drop(headroom);
        if !write_ok {
            for (moving, writer, _) in moves {
                drop(writer);
                self.discard_unwritten(moving);
            }
        } else if !moves.is_empty() {
            for (_, writer, len) in &moves {
                files.record_write(writer.chunk(), *len);
            }
            self.publish_disk_moves(moves);
        }
        self.compact_log();
    }

    fn compact_log(&self) {
        if self.disk().files.compact_log_if_needed(&self.paths) {
            self.retire_unreachable();
        }
    }

    /// Evicts nothing if the tier takes no block: a freed chunk keeps its room in the file.
    #[cfg(all(test, feature = "shuttle"))]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed page and block sizes fit the destination type."
    )]
    pub(in crate::cache::storage::cache_store) fn allocate_disk(
        &self,
    ) -> Option<DiskChunkWriter<'_>> {
        let files = &self.disk.as_ref()?.files;
        let len = crate::cache::BLOCK_SIZE as u32;
        if !files.takes_a_block(len) {
            return None;
        }
        let mut headroom = files.begin_disk_batch();
        headroom
            .allocate_free(len)
            .or_else(|| self.evict_for_write(files, &mut headroom, len, false))
    }

    fn evict_for_write<'a>(
        &'a self,
        files: &'a CacheFiles,
        headroom: &mut DiskBatchHeadroom<'a>,
        len: u32,
        throttled: bool,
    ) -> Option<DiskChunkWriter<'a>> {
        if !headroom.can_place(len) {
            return None;
        }
        // CLOCK forgets each selected chunk. Restore skipped victims after the scan,
        // outside the log lock, so the next round cannot select them again.
        let mut skipped = DiskAdmissions {
            files,
            blocks: &self.blocks,
            pending: VecDeque::new(),
        };
        let mut selected = None;
        // During a retry the log budget covers one Free for this move.
        let batch = if throttled {
            1
        } else {
            Self::eviction_batch(files.chunk_count())
        };
        for _ in 0..Self::EVICTION_ROUNDS {
            let victims = self.placement.pick_disk_victims(batch);
            if victims.is_empty() {
                break;
            }
            let mut victims: Vec<_> = victims
                .iter()
                .enumerate()
                .filter(|(i, chunk)| !victims[..*i].contains(chunk))
                .filter_map(|(_, &chunk)| files.pin_chunk_for_eviction(chunk))
                .collect();
            skipped
                .pending
                .extend(victims.extract_if(.., |reader| !headroom.can_write(reader.chunk(), len)));
            let mut spent_free = false;
            if !victims.is_empty() {
                let mut changes = self.changes_guard();
                for victim in victims {
                    if spent_free || !self.replace_disk_victim(&victim, &mut changes) {
                        skipped.pending.push_back(victim);
                    } else {
                        spent_free = throttled;
                    }
                }
            }
            selected = headroom.allocate_free(len);
            if selected.is_some() || spent_free {
                break;
            }
        }
        skipped.finish(&*self.placement);
        selected
    }

    fn publish_disk_moves(&self, moves: Vec<(DiskMove<'_>, DiskChunkWriter<'_>, u32)>) {
        let mut admitted = DiskAdmissions {
            files: &self.disk().files,
            blocks: &self.blocks,
            pending: VecDeque::with_capacity(moves.len()),
        };
        let mut landed_to_finish = Vec::new();
        // The log guard must drop before unresolved victims call the policy on unwind.
        let mut pending = moves.into_iter();
        let mut moving;
        let mut changes = self.changes_guard();
        // A foreground retirement can flush frees while the data writes run.
        let capacity = changes
            .log()
            .map_or(usize::MAX, |log| log.block_write_capacity());
        for (next, writer, _) in pending.by_ref().take(capacity) {
            moving = next;
            let block = moving.block();
            let on_disk = writer.publish(block);
            let source = match &moving {
                DiskMove::Victim { reader, .. } => Some(PinnedBlock::Memory(reader)),
                DiskMove::Landed(_) => None,
            };
            let published = self.publish_block(PinnedBlock::Disk(&on_disk, &mut changes), source);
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
        for (moving, writer, _) in pending {
            drop(writer);
            self.discard_unwritten(moving);
        }
        for landed in landed_to_finish {
            self.finish_landed(landed);
        }
        admitted.finish(&*self.placement);
    }

    fn finish_landed(&self, landed: LandedBlock) {
        let location = self.published_location(landed.block(), None);
        landed.finish_at_published(location);
    }

    fn discard_unwritten(&self, moving: DiskMove<'_>) {
        match moving {
            DiskMove::Victim { reader, victim } => {
                self.evict_memory_reader(reader);
                victim.resolved();
            }
            DiskMove::Landed(landed) => self.finish_landed(landed),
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
            let mut changes = self.files.changes_guard();
            for reader in self.pending.drain(..) {
                PinnedBlock::Disk(&reader, &mut changes).evict(self.blocks);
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
    fn write_len(&self) -> u32 {
        match self {
            Self::Victim { reader, .. } => reader.write_len(),
            Self::Landed(landed) => landed.write_len(),
        }
    }

    fn write_buffer(
        &self,
        memory: &Arc<MemoryPool>,
        hold: impl std::any::Any + Send + Sync,
    ) -> AlignedBuf {
        match self {
            Self::Victim { reader, .. } => reader.lend_for_write(memory, hold),
            Self::Landed(landed) => landed.write_buffer(hold),
        }
    }

    fn block(&self) -> BlockKey {
        match self {
            Self::Victim { reader, .. } => reader.block(),
            Self::Landed(landed) => landed.block(),
        }
    }
}
