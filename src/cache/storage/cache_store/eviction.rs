use std::num::NonZeroU32;

use crate::cache::io_report::IoReport;
use crate::cache::policy::{Io, MemoryVictim, ReadPolicy, Tier, VictimAction};
use crate::cache::storage::disk::{CacheFiles, DiskChunkReader, DiskChunkWriter};
use crate::cache::storage::index::{Location, PlannedBlock};
use crate::cache::storage::memory::{MemoryChunkReader, MemoryChunkWriter};
use crate::cache::storage::persistence::LogChanges;
use crate::cache::{BlockKey, ChunkId};
use crate::io::error::Result;

use super::disk_writer::{LandedBlock, PendingWrite, Victim, VictimEnqueue};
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
        let actual_len = u32::try_from(range.end - range.start)
            .ok()
            .and_then(NonZeroU32::new)
            .expect("a block is a chunk's bytes or fewer, one or more");
        let (buffer, lent) = writer.lend_for_read(&tiers.memory, actual_len);
        let report = IoReport::start(
            reads,
            Io::DiskRead {
                drive: on_disk.position().file(),
                bytes: buffer.len_u32(),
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
        let in_memory = lent.publish(filled, on_disk.block());
        tiers.publish_memory(&in_memory, Some(&on_disk));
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
            if !self.evict_memory_victims(&victims) {
                break;
            }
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
            let mut changes = self.log_changes();
            for chunk in victims {
                if let Some(victim) = files.chunks().pin_for_eviction(chunk) {
                    self.evict_disk_reader_locked(victim, changes.as_mut());
                }
            }
        }
        files.chunks().allocate()
    }

    /// At most a sixteenth of the tier, so a small one isn't emptied for one block.
    fn eviction_batch(chunk_count: u32) -> usize {
        (chunk_count as usize / 16).clamp(1, Self::EVICTION_BATCH)
    }

    fn can_persist(&self, files: &CacheFiles, block: BlockKey) -> bool {
        let version = block.file_version();
        files
            .log()
            .is_none_or(|log| self.paths.contains_id(version) || log.knows_version(version))
    }

    /// Retry if this round freed a chunk or found only stale policy bits.
    fn evict_memory_victims(&self, victims: &[MemoryVictim]) -> bool {
        let mut enqueued_for_disk = false;
        let mut returned_full = false;
        let mut unpublished_any = false;
        for selection in victims {
            let disk = match (selection.action(), &self.disk) {
                (VictimAction::ToDisk, Some(disk)) if disk.files.takes_a_block() => disk,
                _ => {
                    unpublished_any |= self.evict_from_memory(selection.chunk());
                    continue;
                }
            };
            let Some(held) = self.memory.pin_for_eviction(selection.chunk()) else {
                continue;
            };
            if !self.can_persist(&disk.files, held.block()) {
                unpublished_any |= self.evict_memory_reader(held);
                continue;
            }
            match disk.pending.enqueue_victim(held.chunk(), held.block()) {
                VictimEnqueue::Queued => enqueued_for_disk = true,
                VictimEnqueue::Full if disk.files.takes_a_block() => {
                    returned_full = true;
                    Victim::new(self, held.chunk(), held.block()).keep_in_memory();
                }
                VictimEnqueue::Full | VictimEnqueue::Closed => {
                    unpublished_any |= self.evict_memory_reader(held);
                }
            }
        }
        #[cfg(feature = "simulation")]
        if enqueued_for_disk && let Some(disk) = &self.disk {
            disk.pending.auto_step_if_enabled();
        }
        unpublished_any || (!enqueued_for_disk && !returned_full)
    }

    pub(super) async fn write_disk_batch(&self, batch: Vec<PendingWrite<'_>>) {
        if batch.is_empty() {
            self.compact_log_if_needed();
            return;
        }
        let files = &self.disk().files;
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
            if !self.can_persist(files, moving.block())
                || files.chunks().is_closed()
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
        if let Some(log) = files.log() {
            let mut retired = Vec::new();
            let flushed = {
                let mut changes = log.changes();
                retired.extend(moves.extract_if(.., |(moving, _)| {
                    !changes.ensure_path(&self.paths, moving.block().file_version())
                }));
                changes.flush()
            };
            discard_all(retired);
            if flushed.is_err() {
                drop(headroom);
                files.chunks().close();
                discard_all(moves);
                for victim in deferred {
                    victim.evict();
                }
                return;
            }
        }
        let write_ok = if moves.is_empty() {
            true
        } else {
            let writes = moves
                .iter()
                .map(|(moving, writer)| {
                    let hold = writer.hold_for_write(files.chunks());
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
        self.compact_log_if_needed();
        for victim in deferred {
            if write_ok {
                victim.keep_in_memory();
            } else {
                victim.evict();
            }
        }
    }

    fn publish_disk_moves(&self, moves: Vec<(DiskMove<'_>, DiskChunkWriter<'_>)>) {
        let mut admitted = Vec::with_capacity(moves.len());
        let mut landed_to_finish = Vec::new();
        let mut retired_unlogged = Vec::new();
        // The log guard must drop before unresolved victims call the policy on unwind.
        let mut pending = moves.into_iter();
        let mut moving;
        let mut changes = self.log_changes();
        for (next, writer) in &mut pending {
            moving = next;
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
            let source = match &moving {
                DiskMove::Victim { reader, .. } => Some(PinnedBlock::Memory(reader)),
                DiskMove::Landed(_) => None,
            };
            if let Some(admission) =
                self.publish_block(PinnedBlock::Disk(&on_disk), source, changes.as_mut())
            {
                admitted.push(admission);
            }
            match moving {
                DiskMove::Victim { victim, reader } => {
                    victim.resolved();
                    drop(reader);
                }
                DiskMove::Landed(landed) => landed_to_finish.push(landed),
            }
        }
        drop(changes);
        for landed in landed_to_finish {
            self.leave_uncached(landed);
        }
        for moving in retired_unlogged {
            self.discard_unwritten(moving);
        }
        for (chunk, block) in admitted {
            self.placement.on_admit(Tier::Disk, chunk, block);
        }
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

    pub(super) fn compact_log_if_needed(&self) {
        let files = &self.disk().files;
        if let Some(log) = files.log()
            && log.compact_if_needed(&self.paths).is_err()
        {
            files.chunks().close();
        }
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

    pub(super) fn drop_memory_block(&self, chunk: ChunkId, block: BlockKey) {
        if let Some(held) = self.memory.read(chunk, block) {
            self.evict_memory_reader(held);
        }
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn evict_from_disk(&self, chunk: ChunkId) -> bool {
        let Some(victim) = self.disk().files.chunks().pin_for_eviction(chunk) else {
            return false;
        };
        self.evict_disk_reader(victim)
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
    fn publish_block(
        &self,
        destination: PinnedBlock<'_>,
        source: Option<PinnedBlock<'_>>,
        mut changes: Option<&mut LogChanges<'_>>,
    ) -> Option<(ChunkId, BlockKey)> {
        let (block, to) = destination.identity();
        let installed = match &source {
            None => self.blocks.insert_if_absent(block, to),
            Some(reader) => {
                let (old_block, from) = reader.identity();
                debug_assert_eq!(old_block, block);
                self.blocks.replace_if(block, from, to)
            }
        };
        if !installed {
            destination.unpublish(None);
            return None;
        }
        if let Some(reader) = source {
            reader.unpublish(changes.as_deref_mut());
        }

        // Eviction can close the destination before the index names it.
        // The pin prevents reuse until remove_if clears the stale entry.
        let (chunk, published) = match to {
            Location::Memory(chunk) => (chunk, self.memory.is_published(chunk)),
            Location::Disk(chunk) => (chunk, self.disk().files.chunks().is_published(chunk)),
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

enum PinnedBlock<'a> {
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

pub(super) enum Promotion<'cache> {
    InMemory(MemoryChunkReader<'cache>),
    NoRoom(DiskChunkReader<'cache>),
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

#[cfg(all(test, any(unix, feature = "shuttle")))]
mod tests {
    use std::num::NonZeroU32;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[cfg(not(feature = "shuttle"))]
    use pollster::block_on;
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    use super::*;
    use crate::cache::BLOCK_SIZE_U64;
    use crate::cache::policy::{
        Admit, BlockRead, ClockPolicy, DiskHit, FetchRuns, MemoryVictim, PlacementPolicy, Tier,
    };
    use crate::cache::storage::DiskFile;
    use crate::io::file_system::FileSystem;
    use crate::io::sync::{Arc, thread};

    struct CountingToDiskPolicy {
        inner: ClockPolicy,
        picks: AtomicUsize,
        admits: AtomicUsize,
        panic_on_memory_admit: AtomicBool,
    }

    impl PlacementPolicy for CountingToDiskPolicy {
        fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
            self.inner.on_memory_hit(chunk, read);
        }

        fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
            self.inner.on_disk_hit(chunk, read)
        }

        fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
            self.inner.on_remote_read(read)
        }

        fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
            if tier == Tier::Memory {
                self.admits.fetch_add(1, Ordering::AcqRel);
                assert!(
                    !self.panic_on_memory_admit.load(Ordering::Acquire),
                    "memory admit failed"
                );
            }
            self.inner.on_admit(tier, chunk, block);
        }

        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            self.picks.fetch_add(1, Ordering::AcqRel);
            self.inner.pick_memory_victims(count)
        }

        fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
            self.inner.pick_disk_victims(count)
        }

        fn spill_to_disk_when_memory_full(&self) -> bool {
            true
        }
    }

    fn open_test_disk(fs: &FileSystem, path: &Path, chunks: u32) -> CacheFiles {
        CacheFiles::open(
            fs,
            &[DiskFile::new(
                path.to_path_buf(),
                u64::from(chunks) * BLOCK_SIZE_U64,
            )],
            None,
            NonZeroU32::new(8).unwrap(),
            false,
        )
        .unwrap()
    }

    #[test]
    fn degraded_two_tier_evicts_memory_victims_and_bounds_async_eviction_rounds() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let fs = FileSystem::default();
            #[cfg(not(feature = "shuttle"))]
            let dir = tempfile::tempdir().unwrap();
            #[cfg(not(feature = "shuttle"))]
            let cache_path = dir.path().join("a1-degraded.cache");
            #[cfg(feature = "shuttle")]
            let cache_path = std::path::PathBuf::from("a1-degraded.cache");

            let mem_chunks = NonZeroU32::new(4).unwrap();
            let disk_chunks = NonZeroU32::new(8).unwrap();
            let disk = open_test_disk(&fs, &cache_path, disk_chunks.get());
            let policy = Arc::new(CountingToDiskPolicy {
                inner: ClockPolicy::new(mem_chunks, disk_chunks),
                picks: AtomicUsize::new(0),
                admits: AtomicUsize::new(0),
                panic_on_memory_admit: AtomicBool::new(false),
            });
            let cache = ObjectCache::open(
                mem_chunks,
                Some(disk),
                Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
                None,
                crate::io::time::Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap();

            let fill_one = |name: &[u8], byte: u8| {
                let file = cache.resolve(name, Some("v1"), 4096).unwrap();
                let reads = FetchRuns::default();
                let (mut read, mut work) = cache.start_read(&file, 0..4096, None, &reads);
                if let Some(held) = work.locate(&mut read).unwrap() {
                    let gets = held.run().planned_by(&reads, &file, None);
                    work.take_gets(&mut read, held, &gets);
                }
                let fetches = read.fetches().to_vec();
                for fetch in &fetches {
                    let mut blocks = cache.receive(&mut read, fetch.clone()).unwrap();
                    let payload = vec![byte; 4096];
                    block_on(blocks.land(payload.as_slice())).unwrap();
                    block_on(blocks.finish()).unwrap();
                }
                assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
                fetches.len()
            };

            // Fill all 4 memory chunks.
            for idx in 0..4u8 {
                assert_eq!(fill_one(&[b'a', idx], idx + 1), 1);
            }
            assert_eq!(policy.picks.load(Ordering::Acquire), 0);

            // 1. Healthy two-tier eviction queues 1 async `ToDisk` round without sweeping 4x.
            assert_eq!(fill_one(b"healthy-5", 0x55), 1);
            assert_eq!(
                policy.picks.load(Ordering::Acquire),
                1,
                "async ToDisk queue must not spin through all 4 EVICTION_ROUNDS"
            );
            cache.wait_for_disk_writes();

            // 2. Once disk closes (e.g. log compaction failure), memory victims degrade to
            //    synchronous eviction so fresh blocks continue caching and hitting in RAM!
            cache.tiers.disk().files.chunks().close();
            for step in 0..12u8 {
                let name = [b'd', step];
                assert_eq!(fill_one(&name, 0x80 + step), 1);
                assert_eq!(
                    fill_one(&name, 0x80 + step),
                    0,
                    "degraded two-tier cache froze RAM instead of admitting fresh block {step}"
                );
            }
        });
    }

    #[test]
    fn degraded_two_tier_full_pinned_memory_coalesces_concurrent_readers_via_passing() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let fs = FileSystem::default();
            #[cfg(not(feature = "shuttle"))]
            let dir = tempfile::tempdir().unwrap();
            #[cfg(not(feature = "shuttle"))]
            let cache_path = dir.path().join("a1-passing.cache");
            #[cfg(feature = "shuttle")]
            let cache_path = std::path::PathBuf::from("a1-passing.cache");

            let disk = open_test_disk(&fs, &cache_path, 2);
            let policy = Arc::new(ClockPolicy::new(
                NonZeroU32::MIN,
                NonZeroU32::new(2).unwrap(),
            ));
            let cache = Arc::new(
                ObjectCache::open(
                    NonZeroU32::MIN,
                    Some(disk),
                    policy,
                    None,
                    crate::io::time::Clock::default(),
                    #[cfg(feature = "simulation")]
                    None,
                )
                .unwrap(),
            );

            // Pin the sole memory chunk with an active reader and close disk writes so neither
            // tier can allocate a chunk for a subsequent `Admit::Memory` miss.
            let pinned_file = cache.resolve(b"pinned", Some("v1"), 4096).unwrap();
            let pinned_key = BlockKey::new(pinned_file.version().id(), 0);
            let mut writer = cache.tiers.memory.allocate().unwrap();
            writer.bytes_mut()[..4096].fill(0x11);
            let held_reader = writer.publish(pinned_key);
            assert!(
                cache
                    .tiers
                    .blocks
                    .insert_if_absent(pinned_key, Location::Memory(held_reader.chunk()))
            );
            cache
                .tiers
                .placement
                .on_admit(Tier::Memory, held_reader.chunk(), pinned_key);
            cache.tiers.disk().files.chunks().close();

            let _ = cache.resolve(b"coalesced", Some("v1"), 4096).unwrap();
            let (claimed_tx, claimed_rx) = crate::io::sync::mpsc::channel();
            let (release_tx, release_rx) = crate::io::sync::mpsc::channel();

            let leader_cache = Arc::clone(&cache);
            let leader = thread::spawn(move || {
                let file = leader_cache
                    .resolve(b"coalesced", Some("v1"), 4096)
                    .unwrap();
                let reads = FetchRuns::default();
                let (mut read, mut work) = leader_cache.start_read(&file, 0..4096, None, &reads);
                let held = work.locate(&mut read).unwrap().expect("cold miss");
                let gets = held.run().planned_by(&reads, &file, None);
                work.take_gets(&mut read, held, &gets);
                assert_eq!(read.fetches().len(), 1);
                assert_eq!(read.fetches()[0], 0..4096);
                claimed_tx.send(()).unwrap();
                release_rx.recv().unwrap();

                let mut blocks = leader_cache.receive(&mut read, 0..4096).unwrap();
                block_on(blocks.land([0x7E_u8; 4096].as_slice())).unwrap();
                block_on(blocks.finish()).unwrap();
                assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
                read.into_bytes().unwrap().to_vec()
            });

            claimed_rx.recv().unwrap();
            let waiter_cache = Arc::clone(&cache);
            let waiter = thread::spawn(move || {
                let file = waiter_cache
                    .resolve(b"coalesced", Some("v1"), 4096)
                    .unwrap();
                let reads = FetchRuns::default();
                let (mut read, mut work) = waiter_cache.start_read(&file, 0..4096, None, &reads);
                if let Some(held) = work.locate(&mut read).unwrap() {
                    let gets = held.run().planned_by(&reads, &file, None);
                    work.take_gets(&mut read, held, &gets);
                }
                assert!(
                    read.fetches().is_empty(),
                    "waiter must join leader's InFlight claim instead of issuing a second GET"
                );
                release_tx.send(()).unwrap();
                let retry = block_on(work.finish(&mut read, None)).unwrap();
                assert!(
                    retry.is_empty(),
                    "two-tier uncacheable miss must pass bytes via Landing::Passing without retry"
                );
                read.into_bytes().unwrap().to_vec()
            });

            assert_eq!(leader.join().unwrap(), vec![0x7E; 4096]);
            assert_eq!(waiter.join().unwrap(), vec![0x7E; 4096]);
            drop(held_reader);
        });
    }

    #[test]
    fn memory_admission_panic_calls_policy_once_and_evicts_block() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        crate::io::test_schedule::TestSchedule::once(|| {
            let policy = Arc::new(CountingToDiskPolicy {
                inner: ClockPolicy::new(NonZeroU32::MIN, NonZeroU32::MIN),
                picks: AtomicUsize::new(0),
                admits: AtomicUsize::new(0),
                panic_on_memory_admit: AtomicBool::new(true),
            });
            let cache = ObjectCache::open(
                NonZeroU32::MIN,
                None,
                Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
                None,
                crate::io::time::Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap();
            let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
            let block = BlockKey::new(file.version().id(), 0);

            // 1. `publish_memory` evicts the newly published chunk if `on_admit` unwinds.
            let reader = cache.tiers.memory.allocate().unwrap().publish(block);
            assert!(
                catch_unwind(AssertUnwindSafe(|| {
                    cache.tiers.publish_memory(&reader, None)
                }))
                .is_err()
            );
            drop(reader);
            assert_eq!(policy.admits.load(Ordering::Acquire), 1);
            assert_eq!(cache.tiers.blocks.get(block), None);
            assert_eq!(cache.tiers.memory.free_count(), 1);

            // 2. `Victim::keep_in_memory` does not re-enter `on_admit` on unwind and evicts the victim.
            policy.panic_on_memory_admit.store(false, Ordering::Release);
            let reader = cache.tiers.memory.allocate().unwrap().publish(block);
            let chunk = reader.chunk();
            cache.tiers.publish_memory(&reader, None);
            drop(reader);
            assert_eq!(policy.pick_memory_victims(1).len(), 1);

            policy.admits.store(0, Ordering::Release);
            policy.panic_on_memory_admit.store(true, Ordering::Release);
            assert!(
                catch_unwind(AssertUnwindSafe(|| {
                    Victim::new(&cache.tiers, chunk, block).keep_in_memory();
                }))
                .is_err()
            );
            assert_eq!(policy.admits.load(Ordering::Acquire), 1);
            assert_eq!(cache.tiers.blocks.get(block), None);
            assert_eq!(cache.tiers.memory.free_count(), 1);
        });
    }
}
