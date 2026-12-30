use std::num::NonZeroU32;

use super::Tiers;
use super::disk_writer::VictimEnqueue;
use super::publication::MemoryPlacement;
#[cfg(all(test, feature = "shuttle"))]
use crate::cache::ChunkId;
use crate::cache::io_report::IoReport;
use crate::cache::policy::Io;
use crate::cache::policy::MemoryVictim;
use crate::cache::policy::ReadPolicy;
use crate::cache::policy::VictimAction;
use crate::cache::storage::disk::DiskChunkReader;
use crate::cache::storage::index::PlannedBlock;
use crate::cache::storage::memory::MemoryChunkReader;
use crate::cache::storage::memory::MemoryChunkWriter;
use crate::io::error::Result;

impl Tiers {
    /// If the block left disk meanwhile, the memory copy still serves the caller, then goes back.
    pub(super) async fn promote<'c>(
        &'c self,
        on_disk: DiskChunkReader<'c>,
        block: &PlannedBlock,
        reads: &dyn ReadPolicy,
        clock: &crate::io::time::Clock,
    ) -> Result<Promotion<'c>> {
        let Some(writer) = self.allocate_memory() else {
            return Ok(Promotion::NoRoom(on_disk));
        };
        let range = block.object_range();
        let actual_len = u32::try_from(range.end - range.start)
            .ok()
            .and_then(NonZeroU32::new)
            .expect("a block is a chunk's bytes or fewer, one or more");
        let (buffer, lent) = writer.lend_for_read(&self.memory, actual_len);
        let report = IoReport::start(
            reads,
            Io::DiskRead {
                drive: on_disk.position().file(),
                bytes: buffer.len_u32(),
            },
            clock,
        );
        let filled = match report
            .awaiting(self.disk().files.read_chunk_start(&on_disk, buffer))
            .await
        {
            Ok(filled) => filled,
            Err(err) => {
                self.evict_disk_reader(on_disk);
                return Err(err);
            }
        };
        let in_memory = lent.publish(filled, on_disk.block());
        self.publish_memory(&in_memory, Some(&on_disk));
        Ok(Promotion::InMemory(in_memory))
    }
}

/// CLOCK clears the entire selection before the first callback.
struct PickedVictims<'a> {
    memory: MemoryPlacement<'a>,
    remaining: std::vec::IntoIter<MemoryVictim>,
}

impl Drop for PickedVictims<'_> {
    fn drop(&mut self) {
        for selection in &mut self.remaining {
            self.memory.restore_selection(selection.chunk());
        }
    }
}

impl Tiers {
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn evict_from_disk(&self, chunk: ChunkId) -> bool {
        let Some(victim) = self.disk().files.pin_chunk_for_eviction(chunk) else {
            return false;
        };
        self.evict_disk_reader(victim)
    }

    pub(super) fn allocate_memory(&self) -> Option<MemoryChunkWriter<'_>> {
        let mut queued_or_full = false;
        for _ in 0..Self::EVICTION_ROUNDS {
            if let Some(writer) = self.memory.allocate() {
                return Some(writer);
            }
            let batch = Self::eviction_batch(self.memory.chunk_count());
            let victims = PickedVictims {
                memory: self.memory_placement(),
                remaining: self.placement.pick_memory_victims(batch).into_iter(),
            };
            if victims.remaining.as_slice().is_empty() {
                break;
            }
            if !self.evict_memory_victims(victims) {
                queued_or_full = true;
                break;
            }
        }
        let writer = self.memory.allocate();
        // Flush any parked partial batch once eviction can queue no further victims toward a full batch.
        if writer.is_none()
            && !queued_or_full
            && let Some(disk) = &self.disk
        {
            disk.request_partial_flush();
        }
        writer
    }

    /// Checks that the disk tier exists, is open, and can take or overwrite `len` bytes.
    pub(super) fn takes_disk_block(&self, len: u32) -> bool {
        self.disk
            .as_ref()
            .is_some_and(|disk| disk.files.takes_a_block(len))
    }

    /// Retry if this round freed a chunk or found only stale policy bits.
    fn evict_memory_victims(&self, mut victims: PickedVictims<'_>) -> bool {
        let mut enqueued_for_disk = false;
        let mut returned_full = false;
        let mut unpublished_any = false;
        for selection in &mut victims.remaining {
            let (VictimAction::ToDisk, Some(disk)) = (selection.action(), &self.disk) else {
                unpublished_any |= self.evict_from_memory(selection.chunk());
                continue;
            };
            let Some(held) = self.memory.pin_for_eviction(selection.chunk()) else {
                continue;
            };
            let len = held.write_len();
            let victim = victims.memory.victim(held.chunk(), held.block());
            if disk.files.takes_a_block(len)
                && disk
                    .files
                    .can_persist_version(&self.paths, held.block().file_version())
            {
                match disk.enqueue_victim(held.chunk(), held.block()) {
                    VictimEnqueue::Queued => {
                        enqueued_for_disk = true;
                        victim.resolved();
                        continue;
                    }
                    VictimEnqueue::Full => {
                        returned_full = true;
                        victim.keep_in_memory();
                        continue;
                    }
                    VictimEnqueue::Closed => {}
                }
            }
            unpublished_any |= self.evict_memory_reader(held);
            victim.resolved();
        }
        #[cfg(feature = "simulation")]
        if enqueued_for_disk && let Some(disk) = &self.disk {
            disk.step_writer();
        }
        unpublished_any || (!enqueued_for_disk && !returned_full)
    }
}

pub(super) enum Promotion<'cache> {
    InMemory(MemoryChunkReader<'cache>),
    NoRoom(DiskChunkReader<'cache>),
}

#[cfg(all(test, any(unix, feature = "shuttle")))]
mod tests {
    use std::num::NonZeroU32;
    use std::path::Path;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    #[cfg(not(feature = "shuttle"))]
    use pollster::block_on;
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    use crate::cache::BLOCK_SIZE_U64;
    use crate::cache::BlockKey;
    use crate::cache::ChunkId;
    use crate::cache::policy::Admit;
    use crate::cache::policy::BlockRead;
    use crate::cache::policy::ClockPolicy;
    use crate::cache::policy::DiskHit;
    use crate::cache::policy::FetchRuns;
    use crate::cache::policy::MemoryVictim;
    use crate::cache::policy::PlacementPolicy;
    use crate::cache::policy::Tier;
    use crate::cache::storage::CacheFiles;
    use crate::cache::storage::DiskFile;
    use crate::cache::storage::ObjectCache;
    use crate::cache::storage::index::Location;
    use crate::io::file_system::FileSystem;
    use crate::io::sync::Arc;
    use crate::io::sync::thread;

    struct CountingToDiskPolicy {
        inner: ClockPolicy,
        picks: AtomicUsize,
        admits: AtomicUsize,
        panic_at: AtomicUsize,
        panic_span: AtomicUsize,
    }

    impl CountingToDiskPolicy {
        fn new(memory: NonZeroU32, disk: impl Into<Option<NonZeroU32>>, panic_at: usize) -> Self {
            Self {
                inner: ClockPolicy::new(memory, disk),
                picks: AtomicUsize::new(0),
                admits: AtomicUsize::new(0),
                panic_at: AtomicUsize::new(panic_at),
                panic_span: AtomicUsize::new(1),
            }
        }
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
            let call = self.admits.fetch_add(1, Ordering::AcqRel) + 1;
            let start = self.panic_at.load(Ordering::Acquire);
            let span = self.panic_span.load(Ordering::Acquire);
            assert!(
                start == 0 || !(start..start + span).contains(&call),
                "{tier:?} admit failed"
            );
            self.inner.on_admit(tier, chunk, block);
        }

        fn occupied_chunks_at_rest(&self, tier: Tier) -> Option<Vec<ChunkId>> {
            self.inner.occupied_chunks_at_rest(tier)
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
        crate::io::test_schedule::TestSchedule::check(|| {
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
            let policy = Arc::new(CountingToDiskPolicy::new(mem_chunks, disk_chunks, 0));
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
            cache.tiers.disk().files.close_writes();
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
        crate::io::test_schedule::TestSchedule::check(|| {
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
            assert!(cache.tiers.blocks.install(
                pinned_key,
                None,
                Location::Memory(held_reader.chunk())
            ));
            cache
                .tiers
                .placement
                .on_admit(Tier::Memory, held_reader.chunk(), pinned_key);
            cache.tiers.disk().files.close_writes();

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

    #[cfg(feature = "shuttle")]
    #[test]
    fn exhausted_memory_flushes_new_and_previously_queued_victims() {
        use crate::io::io_worker::IoWorker;

        for parked in [3, 4] {
            crate::io::test_schedule::TestSchedule::check(move || {
                let file = FileSystem::default()
                    .open_cache_file(Path::new("partial"), false)
                    .unwrap();
                let pause = file.pausing_next_write();
                let count = NonZeroU32::new(16).unwrap();
                let io = IoWorker::new(count, vec![file]).unwrap();
                let disk = CacheFiles::on(io, NonZeroU32::MIN, count.get()).unwrap();
                let policy = Arc::new(ClockPolicy::new(count, Some(count)));
                let cache = ObjectCache::new(count, disk, policy.clone()).unwrap();
                let tiers = &cache.tiers;
                let held: Vec<_> = (0..12).map(|_| tiers.memory.allocate().unwrap()).collect();
                let object = cache.resolve(b"a", Some("v1"), 4 * BLOCK_SIZE_U64).unwrap();
                let key = |index| BlockKey::new(object.version().id(), index);
                for index in 0..4 {
                    tiers.publish_memory(
                        &tiers.memory.allocate().unwrap().publish(key(index)),
                        None,
                    );
                }
                let victims = policy.pick_memory_victims(parked);
                assert_eq!(victims.len(), parked);
                for victim in victims {
                    let reader = tiers.memory.pin_for_eviction(victim.chunk()).unwrap();
                    assert!(tiers.disk().enqueue(reader.chunk(), reader.block()));
                }
                if parked == 3 {
                    // Enqueuing the 4th victim stays parked below the 16-block batch threshold.
                    assert!(tiers.allocate_memory().is_none());
                    assert_eq!(tiers.memory.free_count(), 0);
                }
                // Once no further victims remain to enqueue, `allocate_memory` flushes the partial batch.
                assert!(tiers.allocate_memory().is_none());
                // The idle helper requests a flush itself. Observe the write first.
                pause.wait_until_started();
                pause.resume();
                cache.wait_for_disk_writes();
                assert_eq!(tiers.memory.free_count(), 4);
                for index in 0..4 {
                    assert!(matches!(
                        tiers.blocks.get(key(index)),
                        Some(Location::Disk(_))
                    ));
                }
                assert!(tiers.allocate_memory().is_some());
                drop(held);
                cache.check_at_rest().unwrap();
            });
        }
    }

    #[cfg(all(feature = "simulation", not(feature = "shuttle")))]
    #[test]
    fn simulated_exhausted_memory_flushes_parked_partial_victims() {
        for manual in [true, false] {
            let sim = if manual {
                crate::sim::Simulation::manual(7)
            } else {
                crate::sim::Simulation::new(7)
            };
            let count = NonZeroU32::new(16).unwrap();
            let disk_file = DiskFile::new("partial.cache".into(), 16 * BLOCK_SIZE_U64);
            let disk =
                CacheFiles::open(&sim.file_system(), &[disk_file], None, count, false).unwrap();
            let policy = Arc::new(ClockPolicy::new(count, Some(count)));
            let epoch = sim.core().process_epoch();
            let cache = ObjectCache::open(
                count,
                Some(disk),
                policy,
                None,
                crate::io::time::Clock::default(),
                Some((sim.clone(), epoch)),
            )
            .unwrap();
            let tiers = &cache.tiers;

            let held: Vec<_> = (0..12).map(|_| tiers.memory.allocate().unwrap()).collect();
            let object = cache.resolve(b"a", Some("v1"), 4 * BLOCK_SIZE_U64).unwrap();
            let key = |index| BlockKey::new(object.version().id(), index);
            for index in 0..4 {
                tiers.publish_memory(&tiers.memory.allocate().unwrap().publish(key(index)), None);
            }
            // First four failed allocations each park one victim below the 16-block batch threshold.
            for _ in 0..4 {
                assert!(tiers.allocate_memory().is_none());
                assert!(!sim.has_pending_work());
            }
            // Fifth failed allocation finds zero remaining victims and wakes the partial batch.
            assert!(tiers.allocate_memory().is_none());
            if manual {
                assert!(sim.has_pending_work());
                sim.run_until_idle();
            } else {
                assert!(!sim.has_pending_work());
            }
            assert_eq!(tiers.memory.free_count(), 4);
            for index in 0..4 {
                assert!(matches!(
                    tiers.blocks.get(key(index)),
                    Some(Location::Disk(_))
                ));
            }
            assert!(tiers.allocate_memory().is_some());
            drop(held);
        }
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn full_queue_panic_restores_the_rest_of_the_memory_batch() {
        use std::panic::AssertUnwindSafe;
        use std::panic::catch_unwind;

        use crate::io::io_worker::IoWorker;

        for double_panic in [false, true] {
            crate::io::test_schedule::TestSchedule::check(move || {
                let file = FileSystem::default()
                    .open_cache_file(Path::new("cache"), false)
                    .unwrap();
                let pause = file.pausing_next_write();
                let io = IoWorker::new(NonZeroU32::new(2).unwrap(), vec![file]).unwrap();
                let disk = CacheFiles::on(io, NonZeroU32::MIN, 4).unwrap();
                let memory = NonZeroU32::new(32).unwrap();
                let policy = Arc::new(CountingToDiskPolicy::new(memory, NonZeroU32::new(4), 33));
                if double_panic {
                    policy.panic_span.store(2, Ordering::Release);
                }
                let cache = ObjectCache::new(memory, disk, policy).unwrap();
                let tiers = &cache.tiers;
                let file = cache
                    .resolve(b"a", Some("v1"), 32 * BLOCK_SIZE_U64)
                    .unwrap();
                for index in 0..32 {
                    let key = BlockKey::new(file.version().id(), index);
                    tiers.publish_memory(&tiers.memory.allocate().unwrap().publish(key), None);
                }
                // Hold two victims in the writer and two more in the queue.
                assert!(tiers.allocate_memory().is_none());
                pause.wait_until_started();
                assert!(tiers.allocate_memory().is_none());
                let result = catch_unwind(AssertUnwindSafe(|| tiers.allocate_memory()));
                pause.resume();
                assert!(result.is_err());
                cache.wait_for_disk_writes();
                cache.check_at_rest().unwrap();
                assert_eq!(tiers.memory.free_count(), 5 + u32::from(double_panic));
                tiers.disk().files.close_writes();
                let reclaimed: Vec<_> = (0..32).map(|_| tiers.allocate_memory().unwrap()).collect();
                drop(reclaimed);
                assert_eq!(tiers.memory.free_count(), 32);
                cache.check_at_rest().unwrap();
            });
        }
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn fifo_evicted_victim_rejected_on_unlogged_disk_write_evicts_memory_source() {
        use std::num::NonZeroUsize;

        use super::super::disk_writer::PendingWrite;
        use crate::io::io_worker::IoWorker;

        crate::io::test_schedule::TestSchedule::check(|| {
            let file = FileSystem::default()
                .open_cache_file(Path::new("unlogged"), false)
                .unwrap();
            let pause = file.pausing_next_write();
            let io = IoWorker::new(NonZeroU32::new(2).unwrap(), vec![file]).unwrap();
            let disk = CacheFiles::on(io, NonZeroU32::MIN, 2).unwrap();
            let policy = Arc::new(ClockPolicy::new(NonZeroU32::MIN, NonZeroU32::new(2)));
            let cache = Arc::new(
                ObjectCache::open(
                    NonZeroU32::MIN,
                    Some(disk),
                    policy.clone(),
                    Some(NonZeroUsize::MIN),
                    crate::io::time::Clock::default(),
                    #[cfg(feature = "simulation")]
                    None,
                )
                .unwrap(),
            );
            let old = cache.resolve(b"a", Some("v1"), BLOCK_SIZE_U64).unwrap();
            let old_key = BlockKey::new(old.version().id(), 0);
            let reader = cache.tiers.memory.allocate().unwrap().publish(old_key);
            let chunk = reader.chunk();
            cache.tiers.publish_memory(&reader, None);
            drop(reader);

            let picked = policy.pick_memory_victims(1);
            assert_eq!(picked.len(), 1);
            let writer_cache = Arc::clone(&cache);
            let writer = thread::spawn(move || {
                let victim = writer_cache.tiers.memory_placement().victim(chunk, old_key);
                block_on(
                    writer_cache
                        .tiers
                        .write_disk_batch(vec![PendingWrite::Victim(victim)]),
                );
            });
            pause.wait_until_started();
            // FIFO-evict `"a"` from the 1-entry `PathTable` by resolving `"b"` (no retirement scan
            // runs, so only `write_disk_batch`'s `!published` fallback can evict the memory source).
            let _ = cache.resolve(b"b", Some("v1"), BLOCK_SIZE_U64).unwrap();
            pause.resume();
            writer.join().unwrap();

            assert_eq!(cache.tiers.blocks.get(old_key), None);
            assert_eq!(cache.tiers.memory.free_count(), 1);
            assert_eq!(cache.tiers.disk().files.free_chunk_count(), 2);
            cache.check_at_rest().unwrap();
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn disk_admission_panic_keeps_only_the_completed_prefix_in_the_log() {
        use std::panic::AssertUnwindSafe;
        use std::panic::catch_unwind;

        use super::super::disk_writer::LandedBlock;
        use super::super::disk_writer::PendingWrite;
        use crate::cache::read_output::ReadOutput;

        crate::io::test_schedule::TestSchedule::check(|| {
            let disk = CacheFiles::open(
                &FileSystem::default(),
                &[DiskFile::new("cache".into(), 3 * BLOCK_SIZE_U64)],
                Some(Path::new("cache.log")),
                NonZeroU32::new(3).unwrap(),
                true,
            )
            .unwrap();
            let policy = Arc::new(CountingToDiskPolicy::new(
                NonZeroU32::MIN,
                NonZeroU32::new(3),
                2,
            ));
            let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();
            let tiers = &cache.tiers;
            let file = cache.resolve(b"a", Some("v1"), 3 * BLOCK_SIZE_U64).unwrap();
            let key = |index| BlockKey::new(file.version().id(), index);
            let writes = (0..3)
                .map(|index| {
                    let mut pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
                    pages.copy_in(0, &[42; 4096]);
                    PendingWrite::Landed(LandedBlock::new(key(index), pages, None).unwrap())
                })
                .collect();
            assert!(
                catch_unwind(AssertUnwindSafe(|| block_on(
                    tiers.write_disk_batch(writes)
                )))
                .is_err()
            );
            cache.check_at_rest().unwrap();
            let Some(Location::Disk(first)) = tiers.blocks.get(key(0)) else {
                panic!("the first admission completed");
            };
            assert_eq!(tiers.blocks.get(key(1)), None);
            assert_eq!(tiers.blocks.get(key(2)), None);
            let files = &tiers.disk().files;
            assert_eq!(files.free_chunk_count(), 2);
            files.flush_log();
            assert_eq!(
                files.replay_log().unwrap().versions()[0].blocks(),
                &[(0, first)]
            );
        });
    }

    #[test]
    fn memory_admission_panic_calls_policy_once_and_evicts_block() {
        use std::panic::AssertUnwindSafe;
        use std::panic::catch_unwind;

        crate::io::test_schedule::TestSchedule::once(|| {
            let policy = Arc::new(CountingToDiskPolicy::new(
                NonZeroU32::MIN,
                NonZeroU32::MIN,
                1,
            ));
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
            policy.panic_at.store(0, Ordering::Release);
            let reader = cache.tiers.memory.allocate().unwrap().publish(block);
            let chunk = reader.chunk();
            cache.tiers.publish_memory(&reader, None);
            drop(reader);
            assert_eq!(policy.pick_memory_victims(1).len(), 1);

            policy.admits.store(0, Ordering::Release);
            policy.panic_at.store(1, Ordering::Release);
            assert!(
                catch_unwind(AssertUnwindSafe(|| {
                    cache
                        .tiers
                        .memory_placement()
                        .victim(chunk, block)
                        .keep_in_memory();
                }))
                .is_err()
            );
            assert_eq!(policy.admits.load(Ordering::Acquire), 1);
            assert_eq!(cache.tiers.blocks.get(block), None);
            assert_eq!(cache.tiers.memory.free_count(), 1);
        });
    }
}
