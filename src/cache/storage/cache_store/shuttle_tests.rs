#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
//! Shuttle runs one thread at a time: it finds bad interleavings, not too-weak memory orderings.

use std::num::NonZeroU32;
use std::path::Path;

use futures_util::FutureExt;
use shuttle::future::block_on;

use super::CacheableFile;
use super::ObjectCache;
use super::test_policy::RacesInFlight;
use super::test_policy::TestPolicy;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::policy::Admit;
use crate::cache::policy::ClockPolicy;
use crate::cache::policy::DiskHit;
use crate::cache::policy::FetchRuns;
use crate::cache::policy::PlacementPolicy;
use crate::cache::policy::Tier;
use crate::cache::storage::CacheFiles;
use crate::cache::storage::index::Location;
use crate::io::file_system::FileSystem;
use crate::io::file_system::WritePause;
use crate::io::io_worker::IoWorker;
use crate::io::sync::Arc;
use crate::io::sync::Barrier;
use crate::io::sync::Mutex;
#[cfg(unix)]
use crate::io::sync::MutexGuard;
use crate::io::sync::cooperative_yield;
use crate::io::sync::mpsc;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

#[cfg(unix)]
impl ObjectCache {
    pub(in crate::cache) fn hold_unlogged_retirements(&self) -> MutexGuard<'_, ()> {
        self.tiers.retire_lock.lock().unwrap()
    }
}

/// Enough to tell files apart, little to copy.
const FILE_SIZE: u64 = 64;

fn explore(test: impl Fn() + Send + Sync + 'static) {
    TestSchedule::iterations(500, test);
}

fn cache(memory_chunks: u32, disk_chunks: u32) -> (Arc<ObjectCache>, Arc<TestPolicy>) {
    let files = if disk_chunks.is_multiple_of(2) { 2 } else { 1 };
    let files = NonZeroU32::new(files).unwrap();
    let disk =
        CacheFiles::in_memory(NonZeroU32::new(4).unwrap(), files, disk_chunks / files).unwrap();
    let policy = Arc::new(TestPolicy::new());
    let memory = NonZeroU32::new(memory_chunks).unwrap();
    let cache = ObjectCache::new(
        memory,
        disk,
        Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
    );
    (Arc::new(cache.unwrap()), policy)
}

/// One file, whose first write waits until the test resumes it.
fn paused_disk(queue_depth: u32, chunks: u32) -> (CacheFiles, WritePause) {
    let file = (FileSystem::default())
        .open_cache_file(Path::new("cache"), false)
        .unwrap();
    let pause = file.pausing_next_write();
    let io = IoWorker::new(NonZeroU32::new(queue_depth).unwrap(), vec![file]).unwrap();
    (CacheFiles::on(io, NonZeroU32::MIN, chunks).unwrap(), pause)
}

fn resolve(cache: &ObjectCache, path: &'static [u8]) -> CacheableFile<'static> {
    cache.resolve(path, Some("v1"), FILE_SIZE).unwrap()
}

fn contents(path: &[u8]) -> Vec<u8> {
    vec![path[0]; FILE_SIZE as usize]
}

fn read(cache: &ObjectCache, file: &CacheableFile<'static>, fill: bool) {
    read_fetching(cache, file, fill);
}

fn read_fetching(cache: &ObjectCache, file: &CacheableFile<'static>, fill: bool) -> bool {
    let mut read = block_on(cache.read(file, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
    if read.fetches().is_empty() {
        assert_eq!(
            read.into_bytes().unwrap(),
            contents(file.path),
            "a hit reads its own block's bytes"
        );
        return false;
    }
    assert_eq!(read.fetches().len(), 1);
    assert_eq!(
        read.fetches()[0],
        0..FILE_SIZE,
        "a remote read fetches the file"
    );
    if fill {
        block_on(cache.take_fetched(&mut read, 0..FILE_SIZE, &contents(file.path))).unwrap();
        assert_eq!(read.into_bytes().unwrap(), contents(file.path));
    }
    cache.wait_for_disk_writes();
    true
}

fn location(cache: &ObjectCache, file: &CacheableFile<'_>) -> Option<Location> {
    cache
        .tiers
        .blocks
        .get(BlockKey::new(file.version().id(), 0))
}

fn memory_chunk(cache: &ObjectCache, file: &CacheableFile<'_>) -> Option<ChunkId> {
    match location(cache, file) {
        Some(Location::Memory(chunk)) => Some(chunk),
        _ => None,
    }
}

fn disk_chunk(cache: &ObjectCache, file: &CacheableFile<'_>) -> Option<ChunkId> {
    match location(cache, file) {
        Some(Location::Disk(chunk)) => Some(chunk),
        _ => None,
    }
}

fn spawn<T: Send + 'static>(
    cache: &Arc<ObjectCache>,
    job: impl FnOnce(&ObjectCache) -> T + Send + 'static,
) -> thread::JoinHandle<T> {
    let cache = Arc::clone(cache);
    thread::spawn(move || job(&cache))
}

fn join_all<T>(handles: impl IntoIterator<Item = thread::JoinHandle<T>>) -> Vec<T> {
    let handles: Vec<_> = handles.into_iter().collect();
    handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect()
}

fn spawn_retire(cache: &Arc<ObjectCache>) -> thread::JoinHandle<()> {
    spawn(cache, |cache| {
        thread::yield_now();
        cache.tiers.admit_committed(b"a", "v2", FILE_SIZE).unwrap();
    })
}

fn assert_retire_racing_old_read(cache: &Arc<ObjectCache>, old: CacheableFile<'static>) {
    join_all([
        spawn_retire(cache),
        spawn(cache, move |cache| {
            thread::yield_now();
            read(cache, &old, true);
        }),
    ]);
    cache.wait_for_disk_writes();
    assert_eq!(location(cache, &old), None, "a retired block survived");
    cache.check_at_rest().unwrap();
}

#[test]
fn concurrent_fetches_wait_for_the_shared_commit_to_retire_the_previous_version() {
    for distinct_leases in [false, true] {
        explore(move || {
            let cache = memory_only_cache();
            let old = resolve(&cache, b"a");
            read(&cache, &old, true);
            let leases: Vec<_> = if distinct_leases {
                (0..2)
                    .map(|_| {
                        cache
                            .resolve_provisional(b"a", Some("v2"), FILE_SIZE)
                            .unwrap()
                            .1
                            .unwrap()
                    })
                    .collect()
            } else {
                let (_, lease) = cache
                    .resolve_provisional(b"a", Some("v2"), FILE_SIZE)
                    .unwrap();
                let lease = lease.unwrap();
                vec![Arc::clone(&lease), lease]
            };
            join_all(leases.into_iter().map(|lease| {
                spawn(&cache, move |cache| {
                    lease.commit();
                    assert_eq!(location(cache, &old), None);
                    assert_eq!(cache.tiers.memory.free_count(), 1);
                })
            }));
        });
    }
}

#[test]
fn retirement_rejects_late_memory_and_unlogged_disk_publications() {
    TestSchedule::check(|| {
        let (disk, pause) = paused_disk(1, 1);
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Disk);
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();
        let old = resolve(&cache, b"a");
        let mut read =
            block_on(cache.read(&old, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
        block_on(cache.take_fetched(&mut read, 0..FILE_SIZE, &contents(old.path))).unwrap();
        pause.wait_until_started();
        let tiers = &cache.tiers;
        tiers.admit_committed(b"a", "v2", FILE_SIZE).unwrap();
        pause.resume();
        cache.wait_for_disk_writes();
        assert_eq!(location(&cache, &old), None);
        assert_eq!(tiers.disk().files.free_chunk_count(), 1);
        assert!(
            !tiers
                .disk()
                .files
                .can_persist_version(&tiers.paths, old.version().id())
        );

        let key = BlockKey::new(old.version().id(), 0);
        tiers.publish_memory(&tiers.memory.allocate().unwrap().publish(key), None);
        assert_eq!(location(&cache, &old), None);
        assert_eq!(tiers.memory.free_count(), 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn retirement_races_the_first_memory_install() {
    // Pre-allocate the published chunk before racing so `publish_memory` and `forget_path` start
    // neck-and-neck across the 2-step `live()` -> `install` -> `still_live` window, rather than
    // spending Shuttle steps inside `MemoryPool::allocate` while retirement finishes first.
    for seed in 0..512_u64 {
        TestSchedule::fuzzed(0x57bf_0283_u64.wrapping_add(seed), move || {
            let cache = memory_only_cache();
            let old = resolve(&cache, b"a");
            let key = BlockKey::new(old.version().id(), 0);
            let publisher_cache = Arc::clone(&cache);
            let publisher = thread::spawn(move || {
                let reader = publisher_cache
                    .tiers
                    .memory
                    .allocate()
                    .unwrap()
                    .publish(key);
                cooperative_yield();
                publisher_cache.tiers.publish_memory(&reader, None);
            });
            // Let the publisher finish allocation and park right before `publish_memory` on a
            // fraction of schedules, while also exploring interleavings from thread start.
            if seed % 2 == 0 {
                cooperative_yield();
            }
            let retirer = spawn_retire(&cache);
            join_all([retirer, publisher]);
            assert_eq!(location(&cache, &old), None);
            cache.check_at_rest().unwrap();
        });
    }
}

#[test]
fn retire_racing_old_read_keeps_index_consistent() {
    explore(|| {
        // A refill of v1 must reuse the same memory chunk that retirement saw.
        let memory = NonZeroU32::MIN;
        let policy = Arc::new(ClockPolicy::new(memory, None));
        let cache = Arc::new(ObjectCache::new(memory, None, policy).unwrap());
        let old = resolve(&cache, b"a");
        read(&cache, &old, true);
        assert_retire_racing_old_read(&cache, old);
    });
}

#[test]
fn retire_racing_old_disk_read_keeps_index_consistent() {
    explore(|| {
        // A refill of v1 must reuse the same disk chunk that retirement saw.
        let (cache, policy) = cache(1, 1);
        policy.set_admit(Admit::Disk);
        let old = resolve(&cache, b"a");
        read(&cache, &old, true);
        assert!(disk_chunk(&cache, &old).is_some());
        assert_retire_racing_old_read(&cache, old);
    });
}

#[test]
fn retire_racing_a_move_to_disk_leaves_no_retired_block() {
    explore(|| {
        let (cache, _policy) = cache(1, 1);
        let a = resolve(&cache, b"a");
        read(&cache, &a, true);
        let chunk = memory_chunk(&cache, &a).unwrap();
        let mover = spawn(&cache, move |cache| {
            cache
                .tiers
                .disk()
                .enqueue(chunk, BlockKey::new(a.version().id(), 0));
            cache.wait_for_disk_writes();
        });
        join_all([mover, spawn_retire(&cache)]);
        cache.wait_for_disk_writes();
        cache.check_at_rest().unwrap();
        assert_eq!(location(&cache, &a), None, "a retired block survived");
    });
}

#[test]
fn retire_racing_a_promotion_leaves_no_retired_block() {
    explore(|| {
        let (cache, policy) = cache(1, 1);
        let a = resolve(&cache, b"a");
        policy.set_admit(Admit::Disk);
        read(&cache, &a, true);
        assert!(disk_chunk(&cache, &a).is_some());
        policy.set_disk_hit(DiskHit::Promote);
        policy.set_admit(Admit::Discard);
        let reader = spawn(&cache, move |cache| read(cache, &a, false));
        join_all([reader, spawn_retire(&cache)]);
        cache.wait_for_disk_writes();
        cache.check_at_rest().unwrap();
        assert_eq!(location(&cache, &a), None, "a retired block survived");
    });
}

#[test]
fn concurrent_reads_of_one_remote_block_fetch_it_once() {
    explore(|| {
        let (cache, _policy) = cache(2, 1);
        let a = resolve(&cache, b"a");
        let fetched =
            join_all((0..3).map(|_| spawn(&cache, move |cache| read_fetching(cache, &a, true))));
        assert_eq!(fetched.into_iter().filter(|&fetched| fetched).count(), 1);
        assert_eq!(cache.tiers.memory.free_count(), 1);
        assert!(!read_fetching(&cache, &a, false));
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn concurrent_reads_of_one_discarded_block_take_its_bytes_from_its_fetch() {
    explore(|| {
        let (cache, policy) = cache(2, 1);
        policy.set_admit(Admit::Discard);
        let a = resolve(&cache, b"a");
        let runs = FetchRuns::default();
        let mut owner = block_on(cache.read(&a, 0..FILE_SIZE, None, &runs)).unwrap();
        let fetches = owner.fetches();
        assert_eq!(fetches.len(), 1);
        assert_eq!(fetches[0], 0..FILE_SIZE);
        // Both waiters must join before the owner can finish and discard the block.
        let ready = Arc::new(Barrier::new(3));
        let waiters = [(); 2].map(|_| {
            let ready = Arc::clone(&ready);
            spawn(&cache, move |cache| {
                let runs = FetchRuns::default();
                let mut waiter = std::pin::pin!(cache.read(&a, 0..FILE_SIZE, None, &runs));
                assert!(waiter.as_mut().now_or_never().is_none());
                ready.wait();
                let read = block_on(waiter).unwrap();
                assert!(read.fetches().is_empty());
                assert_eq!(read.into_bytes().unwrap(), contents(a.path));
            })
        });
        ready.wait();
        let expected = contents(a.path);
        block_on(cache.take_fetched(&mut owner, 0..FILE_SIZE, &expected)).unwrap();
        assert_eq!(owner.into_bytes().unwrap(), expected);
        join_all(waiters);
        assert_eq!(location(&cache, &a), None, "nothing cached");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_read_given_up_on_hands_its_block_to_the_read_waiting() {
    explore(|| {
        let (cache, _policy) = cache(2, 1);
        let a = resolve(&cache, b"a");
        join_all([
            spawn(&cache, move |cache| read(cache, &a, false)),
            spawn(&cache, move |cache| read(cache, &a, true)),
        ]);
        assert!(
            memory_chunk(&cache, &a).is_some(),
            "the read that fills caches the block"
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn fills_bound_for_disk_leave_memory_alone() {
    explore(|| {
        let (cache, policy) = cache(1, 4);
        policy.set_admit(Admit::Disk);
        let files = [b"a", b"b", b"c"].map(|path| resolve(&cache, path));
        join_all(files.map(|file| spawn(&cache, move |cache| read(cache, &file, true))));
        cache.check_at_rest().unwrap();
        for file in files {
            read(&cache, &file, true);
            assert!(disk_chunk(&cache, &file).is_some());
        }
        assert_eq!(cache.tiers.memory.free_count(), 1);
    });
}

/// The race the chunk table's owner check is for.
#[test]
fn a_read_racing_eviction_and_reuse_reads_its_bytes_or_reads_remote() {
    explore(|| {
        let (cache, _policy) = cache(1, 1);
        let (a, b) = (resolve(&cache, b"a"), resolve(&cache, b"b"));
        read(&cache, &a, true);
        let chunk = memory_chunk(&cache, &a).unwrap();
        let reader = spawn(&cache, move |cache| {
            read(cache, &a, false);
            read(cache, &a, false);
        });
        let evictor = spawn(&cache, move |cache| {
            assert!(cache.tiers.evict_from_memory(chunk));
            read(cache, &b, true);
        });
        join_all([reader, evictor]);
        assert_eq!(location(&cache, &a), None);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn eviction_racing_a_refill_keeps_entries_and_chunks_in_step() {
    explore(|| {
        let (cache, _policy) = cache(2, 1);
        let a = resolve(&cache, b"a");
        read(&cache, &a, true);
        let chunk = memory_chunk(&cache, &a).unwrap();
        join_all([
            spawn(&cache, move |cache| {
                assert!(cache.tiers.evict_from_memory(chunk))
            }),
            spawn(&cache, move |cache| read(cache, &a, true)),
            spawn(&cache, move |cache| read(cache, &a, false)),
        ]);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn of_two_evictions_of_one_chunk_one_evicts() {
    explore(|| {
        let (cache, _policy) = cache(1, 1);
        let a = resolve(&cache, b"a");
        read(&cache, &a, true);
        let chunk = memory_chunk(&cache, &a).unwrap();
        let evictors: Vec<_> = (0..2)
            .map(|_| spawn(&cache, move |cache| cache.tiers.evict_from_memory(chunk)))
            .collect();
        let reader = spawn(&cache, move |cache| read(cache, &a, false));
        let evicted = join_all(evictors).into_iter().filter(|&e| e).count();
        reader.join().unwrap();
        assert_eq!(evicted, 1);
        assert_eq!(
            cache.tiers.memory.free_count(),
            1,
            "freed once, by the last to leave"
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_read_racing_a_move_to_disk_reads_its_bytes() {
    explore(|| {
        let (cache, _policy) = cache(1, 1);
        let a = resolve(&cache, b"a");
        read(&cache, &a, true);
        let chunk = memory_chunk(&cache, &a).unwrap();
        let reader = spawn(&cache, move |cache| {
            assert!(!read_fetching(cache, &a, false));
            assert!(!read_fetching(cache, &a, false));
        });
        let mover = spawn(&cache, move |cache| {
            assert!(
                cache
                    .tiers
                    .disk()
                    .enqueue(chunk, BlockKey::new(a.version().id(), 0))
            );
            cache.wait_for_disk_writes();
        });
        join_all([reader, mover]);
        assert!(disk_chunk(&cache, &a).is_some());
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_move_racing_an_eviction_from_memory_keeps_the_tiers_in_step() {
    explore(|| {
        let (cache, _policy) = cache(1, 1);
        let a = resolve(&cache, b"a");
        read(&cache, &a, true);
        let chunk = memory_chunk(&cache, &a).unwrap();
        let mover = spawn(&cache, move |cache| {
            assert!(
                cache
                    .tiers
                    .disk()
                    .enqueue(chunk, BlockKey::new(a.version().id(), 0))
            );
            cache.wait_for_disk_writes();
        });
        let evictor = spawn(&cache, move |cache| {
            cache.tiers.evict_from_memory(chunk);
        });
        let reader = spawn(&cache, move |cache| read(cache, &a, false));
        join_all([mover, evictor, reader]);
        assert!(matches!(
            location(&cache, &a),
            None | Some(Location::Disk(_))
        ));
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn concurrent_requests_to_move_one_block_leave_one_disk_copy() {
    explore(|| {
        let (cache, _policy) = cache(1, 2);
        let a = resolve(&cache, b"a");
        read(&cache, &a, true);
        let chunk = memory_chunk(&cache, &a).unwrap();
        join_all((0..2).map(|_| {
            spawn(&cache, move |cache| {
                assert!(
                    cache
                        .tiers
                        .disk()
                        .enqueue(chunk, BlockKey::new(a.version().id(), 0))
                );
                cache.wait_for_disk_writes();
            })
        }));
        assert!(disk_chunk(&cache, &a).is_some());
        cache.check_at_rest().unwrap();
        assert_eq!(
            cache.tiers.disk().files.free_chunk_count(),
            1,
            "one copy on disk"
        );
    });
}

#[test]
fn concurrent_requests_to_move_distinct_blocks_use_distinct_disk_chunks() {
    explore(|| {
        let (cache, _policy) = cache(2, 2);
        let (a, b) = (resolve(&cache, b"a"), resolve(&cache, b"b"));
        read(&cache, &a, true);
        read(&cache, &b, true);
        let chunk_a = memory_chunk(&cache, &a).unwrap();
        let chunk_b = memory_chunk(&cache, &b).unwrap();
        join_all(
            [(a, chunk_a), (b, chunk_b)]
                .into_iter()
                .map(|(file, chunk)| {
                    spawn(&cache, move |cache| {
                        assert!(
                            cache
                                .tiers
                                .disk()
                                .enqueue(chunk, BlockKey::new(file.version().id(), 0))
                        );
                        cache.wait_for_disk_writes();
                    })
                }),
        );
        assert_ne!(
            disk_chunk(&cache, &a).unwrap(),
            disk_chunk(&cache, &b).unwrap()
        );
        assert!(!read_fetching(&cache, &a, false));
        assert!(!read_fetching(&cache, &b, false));
        cache.check_at_rest().unwrap();
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 0);
    });
}

/// The race the owner check for disk chunks is for.
#[test]
fn a_read_racing_eviction_from_disk_and_reuse_reads_its_bytes_or_reads_remote() {
    explore(|| {
        let (cache, policy) = cache(1, 1);
        let (a, b) = (resolve(&cache, b"a"), resolve(&cache, b"b"));
        policy.set_admit(Admit::Disk);
        read(&cache, &a, true);
        let on_disk = disk_chunk(&cache, &a).unwrap();
        let reader = spawn(&cache, move |cache| {
            read(cache, &a, false);
            read(cache, &a, false);
        });
        let evictor = spawn(&cache, move |cache| {
            assert!(cache.tiers.evict_from_disk(on_disk));
            // Straight to disk: full while the reader still holds the chunk.
            read(cache, &b, true);
        });
        join_all([reader, evictor]);
        assert_eq!(location(&cache, &a), None);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_full_queue_returns_only_the_unqueued_victim_to_clock() {
    TestSchedule::check(|| {
        let (disk, pause) = paused_disk(1, 3);
        let chunks = NonZeroU32::new(3).unwrap();
        let policy = Arc::new(ClockPolicy::new(chunks, chunks));
        let cache = ObjectCache::new(chunks, disk, Arc::<ClockPolicy>::clone(&policy)).unwrap();
        for path in [b"a", b"b", b"c"] {
            read(&cache, &resolve(&cache, path), true);
        }
        // One write owns the worker and one fills the queue.
        assert!(cache.tiers.allocate_memory().is_none());
        pause.wait_until_started();
        assert!(cache.tiers.allocate_memory().is_none());
        assert_eq!(
            policy.occupied_chunks_at_rest(Tier::Memory).unwrap(),
            [ChunkId::new(2)]
        );
        assert!(cache.tiers.allocate_memory().is_none());
        assert_eq!(
            policy.occupied_chunks_at_rest(Tier::Memory).unwrap(),
            [ChunkId::new(2)]
        );

        pause.resume();
        cache.wait_for_disk_writes();
        assert_eq!(cache.tiers.memory.free_count(), 2);
        assert_eq!(
            policy.occupied_chunks_at_rest(Tier::Memory).unwrap(),
            [ChunkId::new(2)]
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn fills_and_moves_race_eviction_and_reuse_of_both_single_chunk_tiers() {
    TestSchedule::iterations(128, || {
        let (cache, policy) = cache(1, 1);
        let (a, b) = (resolve(&cache, b"a"), resolve(&cache, b"b"));
        read(&cache, &a, true);
        let chunk = policy.pick_memory_victims(1)[0].chunk();
        policy.set_disk_hit(DiskHit::Promote);
        policy.set_admit(Admit::Disk);
        assert!(
            cache
                .tiers
                .disk()
                .enqueue(chunk, BlockKey::new(a.version().id(), 0))
        );
        join_all([
            spawn(&cache, move |cache| read(cache, &a, true)),
            spawn(&cache, move |cache| read(cache, &b, true)),
            spawn(&cache, move |cache| {
                cache.tiers.evict_from_memory(chunk);
                cache.tiers.evict_from_disk(ChunkId::new(0));
                read(cache, &b, true);
            }),
        ]);
        cache.wait_for_disk_writes();
        for file in [&a, &b] {
            read(&cache, file, false);
        }
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_dropped_batch_keeps_its_chunks_until_its_io_completes() {
    explore(|| {
        let (disk, pause) = paused_disk(4, 1);
        let policy = Arc::new(TestPolicy::new());
        let cache = ObjectCache::new(
            NonZeroU32::new(2).unwrap(),
            disk,
            Arc::<TestPolicy>::clone(&policy),
        )
        .unwrap();
        let (a, b) = (resolve(&cache, b"a"), resolve(&cache, b"b"));
        read(&cache, &a, true);
        read(&cache, &b, true);
        let chunk_a = memory_chunk(&cache, &a).unwrap();
        let chunk_b = memory_chunk(&cache, &b).unwrap();
        let key_a = BlockKey::new(a.version().id(), 0);
        let key_b = BlockKey::new(b.version().id(), 0);
        assert_eq!(policy.pick_memory_victims(2).len(), 2);

        assert!(
            cache
                .tiers
                .write_disk_batch(vec![super::disk_writer::PendingWrite::Victim(
                    cache.tiers.memory_placement().victim(chunk_a, key_a)
                )])
                .now_or_never()
                .is_none()
        );
        pause.wait_until_started();
        assert_eq!(policy.pick_memory_victims(1)[0].chunk(), chunk_a);
        assert!(cache.tiers.evict_from_memory(chunk_a));
        assert_eq!(
            cache.tiers.memory.free_count(),
            0,
            "the I/O still holds a's source"
        );
        assert!(cache.tiers.memory.allocate().is_none());
        assert_eq!(
            cache.tiers.disk().files.free_chunk_count(),
            0,
            "the I/O still holds its destination"
        );
        assert!(cache.tiers.allocate_disk().is_none());

        assert!(cache.tiers.disk().enqueue(chunk_b, key_b));
        cache.wait_for_disk_writes();
        assert_eq!(location(&cache, &b), None);
        assert!(policy.queued(Tier::Memory).is_empty());
        assert_eq!(cache.tiers.memory.free_count(), 1);
        // The stalled write still owns both pins. Only B can accept a new fill.
        assert!(read_fetching(&cache, &b, true));
        assert_eq!(memory_chunk(&cache, &b), Some(chunk_b));
        assert_eq!(policy.queued(Tier::Memory), [chunk_b]);
        pause.resume();
        let mut waits = 0;
        while cache.tiers.disk().files.free_chunk_count() != 1
            || cache.tiers.memory.free_count() != 1
        {
            waits += 1;
            assert!(waits < 1000, "the completed I/O's chunks were not released");
            thread::yield_now();
        }
        assert_eq!(policy.pick_memory_victims(1).len(), 1);
        assert!(cache.tiers.disk().enqueue(chunk_b, key_b));
        cache.wait_for_disk_writes();
        assert!(!read_fetching(&cache, &b, false));
        assert!(disk_chunk(&cache, &b).is_some());
        assert_eq!(location(&cache, &a), None);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn giving_up_a_read_does_not_cancel_its_queued_write() {
    explore(|| {
        let (disk, pause) = paused_disk(4, 1);
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Disk);
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();
        let a = resolve(&cache, b"a");
        let mut read = block_on(cache.read(&a, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
        assert!(
            cache
                .take_fetched(&mut read, 0..FILE_SIZE, &contents(a.path))
                .now_or_never()
                .unwrap()
                .is_ok()
        );
        pause.wait_until_started();
        drop(read);
        assert_eq!(location(&cache, &a), None, "on disk once written");
        assert!(
            !read_fetching(&cache, &a, false),
            "read from its own pages meanwhile"
        );
        pause.resume();
        cache.wait_for_disk_writes();
        assert!(disk_chunk(&cache, &a).is_some());
        assert_eq!(cache.tiers.memory.free_count(), 1, "memory untouched");
        assert!(!read_fetching(&cache, &a, false));
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_dropped_eviction_gives_its_victim_back() {
    explore(|| {
        let (cache, _policy) = cache(1, 1);
        let (file_a, file_b, file_c) = (
            resolve(&cache, b"a"),
            resolve(&cache, b"b"),
            resolve(&cache, b"c"),
        );
        read(&cache, &file_a, true);
        // Giving up the fill must not give up the victim's queued write.
        let mut remote =
            block_on(cache.read(&file_b, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
        drop(
            cache
                .take_fetched(&mut remote, 0..FILE_SIZE, &contents(file_b.path))
                .now_or_never(),
        );
        if let Err(error) = cache.yield_until_at_rest(1000) {
            panic!("the dropped write's chunks never went free: {error}");
        }
        read(&cache, &file_c, true);
        if memory_chunk(&cache, &file_c).is_none() {
            read(&cache, &file_c, true);
        }
        assert!(
            memory_chunk(&cache, &file_c).is_some(),
            "memory made room for it"
        );
    });
}

#[test]
fn insertions_racing_for_a_full_memory_keep_the_tiers_in_step() {
    explore(|| {
        let (cache, _policy) = cache(1, 2);
        let (file_a, file_b, file_c) = (
            resolve(&cache, b"a"),
            resolve(&cache, b"b"),
            resolve(&cache, b"c"),
        );
        read(&cache, &file_c, true);
        join_all([
            spawn(&cache, move |cache| read(cache, &file_a, true)),
            spawn(&cache, move |cache| read(cache, &file_b, true)),
            spawn(&cache, move |cache| read(cache, &file_c, false)),
        ]);
        cache.check_at_rest().unwrap();
        for file in [file_a, file_b, file_c] {
            read(&cache, &file, false);
        }
    });
}

#[test]
fn a_promotion_racing_an_eviction_from_disk_keeps_the_tiers_in_step() {
    explore(|| {
        let (cache, policy) = cache(1, 1);
        let a = resolve(&cache, b"a");
        policy.set_admit(Admit::Disk);
        read(&cache, &a, true);
        let on_disk = disk_chunk(&cache, &a).unwrap();
        policy.set_disk_hit(DiskHit::Promote);
        join_all([
            spawn(&cache, move |cache| read(cache, &a, false)),
            spawn(&cache, move |cache| {
                cache.tiers.evict_from_disk(on_disk);
            }),
        ]);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn two_promotions_of_one_block_leave_one_copy() {
    explore(|| {
        let (cache, policy) = cache(2, 1);
        let a = resolve(&cache, b"a");
        policy.set_admit(Admit::Disk);
        read(&cache, &a, true);
        policy.set_disk_hit(DiskHit::Promote);
        join_all((0..2).map(|_| spawn(&cache, move |cache| read(cache, &a, false))));
        cache.check_at_rest().unwrap();
        assert!(memory_chunk(&cache, &a).is_some());
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 1);
    });
}

fn memory_only_cache() -> Arc<ObjectCache> {
    Arc::new(ObjectCache::new(NonZeroU32::MIN, None, Arc::new(TestPolicy::new())).unwrap())
}

#[test]
fn racing_resolutions_of_one_version_share_one_id() {
    explore(|| {
        let cache = memory_only_cache();
        let ids =
            join_all((0..3).map(|_| spawn(&cache, |cache| resolve(cache, b"a").version().id())));
        assert!(ids.iter().all(|&id| id == ids[0]), "{ids:?}");
        assert_eq!(resolve(&cache, b"a").version().id(), ids[0]);
    });
}

#[test]
fn racing_resolutions_of_two_versions_never_share_an_id() {
    explore(|| {
        let cache = memory_only_cache();
        let resolved = join_all(["v1", "v2", "v1"].into_iter().map(|e_tag| {
            spawn(&cache, move |cache| {
                let file = cache.resolve(b"a", Some(e_tag), FILE_SIZE).unwrap();
                (e_tag, file.version().id())
            })
        }));
        for (e_tag, id) in &resolved {
            for (other_e_tag, other_id) in &resolved {
                assert!(e_tag == other_e_tag || id != other_id, "{resolved:?}");
            }
        }
    });
}

#[test]
fn fills_bound_for_disk_land_beside_a_one_chunk_memory_until_the_queue_is_full() {
    TestSchedule::check(|| {
        let (disk, release_writes) = paused_disk(16, 32);
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Disk);
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();
        let paths: Vec<String> = (0..18u8).map(|index| format!("{index}")).collect();
        let files: Vec<_> = (0..18u8)
            .zip(&paths)
            .map(|(index, path)| {
                let file = cache.resolve(path.as_bytes(), Some("v1"), FILE_SIZE);
                (index, file.unwrap())
            })
            .collect();
        let fill = |index: u8, file: &CacheableFile<'_>| {
            let mut read =
                block_on(cache.read(file, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
            let bytes = vec![index; FILE_SIZE as usize];
            let landed = cache
                .take_fetched(&mut read, 0..FILE_SIZE, &bytes)
                .now_or_never();
            (landed.is_some(), read)
        };
        // The first is written, its write paused; sixteen more wait behind it.
        for (index, file) in &files[..17] {
            let (landed, read) = fill(*index, file);
            assert!(landed, "block {index} found room");
            assert_eq!(read.into_bytes().unwrap(), vec![*index; FILE_SIZE as usize]);
            if *index == 0 {
                release_writes.wait_until_started();
            }
        }
        let (index, last) = &files[17];
        let mut read =
            block_on(cache.read(last, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
        let bytes = vec![*index; FILE_SIZE as usize];
        let mut waiting = Box::pin(cache.take_fetched(&mut read, 0..FILE_SIZE, &bytes));
        assert!(
            waiting.as_mut().now_or_never().is_none(),
            "the queue is full"
        );
        for (index, file) in &files[..17] {
            assert_eq!(
                location(&cache, file),
                None,
                "block {index} not yet written"
            );
            let again =
                block_on(cache.read(file, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
            assert!(
                again.fetches().is_empty(),
                "block {index} is read as it waits"
            );
            assert_eq!(
                again.into_bytes().unwrap(),
                vec![*index; FILE_SIZE as usize]
            );
        }
        assert_eq!(cache.tiers.memory.free_count(), 1, "memory untouched");

        release_writes.resume();
        block_on(waiting).unwrap();
        drop(read);
        cache.wait_for_disk_writes();
        for (_, file) in &files {
            assert!(disk_chunk(&cache, file).is_some());
        }
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 32 - 18);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn holding_zero_copy_bytes_across_fills_and_evictions_on_small_pool_never_deadlocks_or_corrupts() {
    explore(|| {
        // Tiny 2-chunk RAM pool: caller-pin budget allows 1 chunk pinned and keeps 1 evictable.
        let (cache, _policy) = cache(2, 2);
        let (file_a, file_b, file_c, file_d) = (
            resolve(&cache, b"a"),
            resolve(&cache, b"b"),
            resolve(&cache, b"c"),
            resolve(&cache, b"d"),
        );
        read(&cache, &file_a, true);
        read(&cache, &file_b, true);
        let chunk_a = memory_chunk(&cache, &file_a).unwrap();

        // Hold Bytes for both resident blocks before concurrent fills and evictions run.
        let held_a = cache
            .try_read_resident_block(b"a", "v1", FILE_SIZE, 0..FILE_SIZE, None, None)
            .unwrap();
        assert_eq!(
            held_a.as_ptr() as usize,
            cache.tiers.memory.chunk_addr(chunk_a),
            "first held block is zero-copy"
        );
        let held_b = cache
            .try_read_resident_block(b"b", "v1", FILE_SIZE, 0..FILE_SIZE, None, None)
            .unwrap();
        assert_eq!(
            cache.tiers.memory.caller_pinned_chunks(),
            1,
            "second block falls back to copy so one chunk stays evictable"
        );

        let filler = spawn(&cache, move |cache| {
            read(cache, &file_c, true);
            read(cache, &file_d, true);
        });
        let evictor = spawn(&cache, move |cache| {
            cache.tiers.evict_from_memory(chunk_a);
            let read_c =
                block_on(cache.read(&file_c, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
            if read_c.fetches().is_empty() {
                assert_eq!(read_c.into_bytes().unwrap(), contents(b"c"));
            }
        });
        join_all([filler, evictor]);

        // Both caller-held slices stay intact across eviction and chunk reuse.
        assert_eq!(held_a, contents(b"a"));
        assert_eq!(held_b, contents(b"b"));
        drop(held_a);
        drop(held_b);
        assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn dropping_zero_copy_bytes_concurrently_with_fills_and_evictions_never_corrupts_or_leaks() {
    explore(|| {
        let (cache, _policy) = cache(2, 2);
        let (file_a, file_b, file_c) = (
            resolve(&cache, b"a"),
            resolve(&cache, b"b"),
            resolve(&cache, b"c"),
        );
        read(&cache, &file_a, true);
        read(&cache, &file_b, true);
        let chunk_a = memory_chunk(&cache, &file_a).unwrap();

        let held_a = cache
            .try_read_resident_block(b"a", "v1", FILE_SIZE, 0..FILE_SIZE, None, None)
            .unwrap();
        assert_eq!(
            held_a.as_ptr() as usize,
            cache.tiers.memory.chunk_addr(chunk_a),
            "held slice is zero-copy"
        );

        let dropper = spawn(&cache, move |cache| {
            // Concurrent readers and drops race with eviction and chunk reuse.
            let second_a =
                cache.try_read_resident_block(b"a", "v1", FILE_SIZE, 0..FILE_SIZE, None, None);
            assert_eq!(held_a, contents(b"a"));
            drop(held_a);
            if let Some(second_a) = second_a {
                assert_eq!(second_a, contents(b"a"));
                drop(second_a);
            }
            if let Some(hit_b) =
                cache.try_read_resident_block(b"b", "v1", FILE_SIZE, 0..FILE_SIZE, None, None)
            {
                assert_eq!(hit_b, contents(b"b"));
            }
        });
        let evictor = spawn(&cache, move |cache| {
            cache.tiers.evict_from_memory(chunk_a);
            read(cache, &file_c, true);
        });
        let reader = spawn(&cache, move |cache| {
            read(cache, &file_b, true);
            read(cache, &file_c, true);
        });
        join_all([dropper, evictor, reader]);

        assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn concurrent_memory_fills_fall_back_to_disk_without_dropping_blocks() {
    explore(|| {
        let (memory_chunks, disk_chunks) =
            (NonZeroU32::new(2).unwrap(), NonZeroU32::new(8).unwrap());
        let disk =
            CacheFiles::in_memory(NonZeroU32::new(4).unwrap(), NonZeroU32::new(2).unwrap(), 4)
                .unwrap();
        let policy = Arc::new(ClockPolicy::new(memory_chunks, disk_chunks));
        let cache = Arc::new(ObjectCache::new(memory_chunks, disk, policy).unwrap());

        let files = [b"a", b"b", b"c", b"d", b"e", b"f"].map(|path| resolve(&cache, path));
        join_all(files.map(|file| spawn(&cache, move |cache| read(cache, &file, true))));
        cache.check_at_rest().unwrap();

        let cached_chunks = (2 - cache.tiers.memory.free_count())
            + (8 - cache.tiers.disk().files.free_chunk_count());
        assert_eq!(cached_chunks, 6, "each block cached once, none dropped");
        for file in files {
            assert!(!read_fetching(&cache, &file, false), "hit on pass 2");
        }
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn concurrent_same_block_fills_racing_memory_eviction_cache_once() {
    explore(|| {
        let (disk, pause) = paused_disk(4, 4);
        let policy = Arc::new(ClockPolicy::new(
            NonZeroU32::MIN,
            NonZeroU32::new(4).unwrap(),
        ));
        let cache = Arc::new(ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap());

        let (a, b) = (resolve(&cache, b"a"), resolve(&cache, b"b"));
        read(&cache, &a, true);

        let mut first = block_on(cache.read(&b, 0..FILE_SIZE, None, &RacesInFlight)).unwrap();
        let mut racing = block_on(cache.read(&b, 0..FILE_SIZE, None, &RacesInFlight)).unwrap();
        assert_eq!(first.fetches().len(), 1);
        assert_eq!(racing.fetches().len(), 1);
        assert_eq!(
            cache
                .in_flight
                .get(BlockKey::new(b.version().id(), 0))
                .unwrap()
                .requests(),
            3,
            "two competing claims on b before either fills"
        );

        let bytes = contents(b.path);
        let fill_first = {
            let bytes = bytes.clone();
            spawn(&cache, move |cache| {
                block_on(cache.take_fetched(&mut first, 0..FILE_SIZE, &bytes)).unwrap();
                first.into_bytes().unwrap()
            })
        };
        let fill_racing = {
            let bytes = bytes.clone();
            spawn(&cache, move |cache| {
                block_on(cache.take_fetched(&mut racing, 0..FILE_SIZE, &bytes)).unwrap();
                racing.into_bytes().unwrap()
            })
        };
        // Both fills finish landing while disk writes are paused, forcing both through the
        // disk-fallback path before either write completes.
        assert_eq!(fill_first.join().unwrap(), bytes);
        assert_eq!(fill_racing.join().unwrap(), bytes);
        pause.wait_until_started();
        pause.resume();
        cache.wait_for_disk_writes();

        assert!(disk_chunk(&cache, &a).is_some());
        assert!(disk_chunk(&cache, &b).is_some());
        assert_eq!(cache.tiers.memory.free_count(), 1);
        assert_eq!(
            cache.tiers.disk().files.free_chunk_count(),
            2,
            "a and b each admitted once, no double-caching"
        );
        assert!(!read_fetching(&cache, &a, false));
        assert!(!read_fetching(&cache, &b, false));
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_cancelled_disk_fallback_fill_leaves_no_leak() {
    explore(|| {
        let (disk, pause) = paused_disk(16, 32);
        let policy = Arc::new(ClockPolicy::new(
            NonZeroU32::MIN,
            NonZeroU32::new(32).unwrap(),
        ));
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();

        let paths: Vec<String> = (0..19_u8).map(|index| format!("f-{index}")).collect();
        let files: Vec<_> = (0..19_u8)
            .zip(&paths)
            .map(|(index, path)| {
                let file = cache
                    .resolve(path.as_bytes(), Some("v1"), FILE_SIZE)
                    .unwrap();
                (index, file)
            })
            .collect();

        // Fill memory's one chunk.
        let (first_index, first_file) = &files[0];
        let mut first_read =
            block_on(cache.read(first_file, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
        block_on(cache.take_fetched(
            &mut first_read,
            0..FILE_SIZE,
            &vec![*first_index; FILE_SIZE as usize],
        ))
        .unwrap();
        drop(first_read);

        // Spill subsequent Admit::Memory fills to disk until one parks on the full queue.
        let mut parked_index = None;
        for (index, file) in &files[1..] {
            let mut read =
                block_on(cache.read(file, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
            let bytes = vec![*index; FILE_SIZE as usize];
            let mut fill = Box::pin(cache.take_fetched(&mut read, 0..FILE_SIZE, &bytes));
            if fill.as_mut().now_or_never().is_none() {
                // Parked on PendingDisk: drop the future before resuming writes.
                drop(fill);
                drop(read);
                parked_index = Some(*index);
                break;
            }
            drop(fill);
            assert_eq!(read.into_bytes().unwrap(), bytes);
            if *index == 1 {
                pause.wait_until_started();
            }
        }
        assert!(
            parked_index.is_some(),
            "a fallback fill parked on the queue"
        );

        pause.resume();
        cache.wait_for_disk_writes();
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn memory_fallback_to_disk_serves_reads_while_queued_and_caches_once() {
    explore(|| {
        let (disk, pause) = paused_disk(4, 4);
        let policy = Arc::new(ClockPolicy::new(
            NonZeroU32::MIN,
            NonZeroU32::new(4).unwrap(),
        ));
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();
        let (a, b) = (resolve(&cache, b"a"), resolve(&cache, b"b"));
        read(&cache, &a, true);

        let mut read_b =
            block_on(cache.read(&b, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
        assert_eq!(read_b.fetches().len(), 1);
        assert_eq!(read_b.fetches()[0], 0..FILE_SIZE);
        assert!(
            cache
                .take_fetched(&mut read_b, 0..FILE_SIZE, &contents(b.path))
                .now_or_never()
                .unwrap()
                .is_ok()
        );
        assert_eq!(read_b.into_bytes().unwrap(), contents(b.path));
        pause.wait_until_started();

        assert_eq!(location(&cache, &b), None, "not on disk until written");
        assert!(
            !read_fetching(&cache, &b, false),
            "served from its landed pages while waiting for disk"
        );
        assert!(
            !read_fetching(&cache, &a, false),
            "victim stays readable in memory while moving to disk"
        );

        pause.resume();
        cache.wait_for_disk_writes();
        assert!(disk_chunk(&cache, &a).is_some());
        assert!(disk_chunk(&cache, &b).is_some());
        assert_eq!(cache.tiers.memory.free_count(), 1);
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 2);
        assert!(!read_fetching(&cache, &a, false));
        assert!(!read_fetching(&cache, &b, false));
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn try_read_memory_racing_eviction_and_reuse_returns_exact_bytes_or_none() {
    explore(|| {
        let (cache, _policy) = cache(1, 1);
        let (a, b) = (resolve(&cache, b"a"), resolve(&cache, b"b"));
        read(&cache, &a, true);
        join_all([
            spawn(&cache, move |cache| read(cache, &b, true)),
            spawn(&cache, move |cache| {
                if let Some(bytes) = cache.try_read_memory(b"a", "v1", FILE_SIZE, 5..40, None) {
                    assert_eq!(bytes, &contents(b"a")[5..40]);
                    assert_eq!(bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64, 5);
                }
            }),
        ]);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn concurrent_bypass_and_caching_reads_agree_with_file_bytes() {
    explore(|| {
        let (cache, policy) = cache(2, 1);
        let a = resolve(&cache, b"a");
        let b = resolve(&cache, b"b");
        let policy_for_toggle = Arc::clone(&policy);
        join_all([
            spawn(&cache, move |cache| {
                policy_for_toggle.set_admit(Admit::Bypass);
                let mut read =
                    block_on(cache.read(&a, 8..40, None, &FetchRuns::default())).unwrap();
                for fetch in read.fetches() {
                    let expected = &contents(b"a")[fetch.start as usize..fetch.end as usize];
                    block_on(cache.take_fetched(&mut read, fetch, expected)).unwrap();
                }
                assert_eq!(read.into_bytes().unwrap(), &contents(b"a")[8..40]);
            }),
            spawn(&cache, move |cache| {
                policy.set_admit(Admit::Memory);
                let mut read =
                    block_on(cache.read(&a, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
                for fetch in read.fetches() {
                    let expected = &contents(b"a")[fetch.start as usize..fetch.end as usize];
                    block_on(cache.take_fetched(&mut read, fetch, expected)).unwrap();
                }
                assert_eq!(read.into_bytes().unwrap(), contents(b"a"));
            }),
            spawn(&cache, move |cache| read(cache, &b, true)),
        ]);
        cache.tiers.disk().wait_for_idle();
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn memory_only_cache_handles_to_disk_victims_bypass_and_full_memory_fallback() {
    use crate::cache::policy::BlockRead;
    use crate::cache::policy::MemoryVictim;
    use crate::cache::policy::Tier;
    use crate::cache::policy::VictimAction;
    use crate::io::sync::atomic::AtomicBool;
    use crate::io::sync::atomic::Ordering;

    struct DisklessPolicy {
        admit: Mutex<Admit>,
        allow_victims: AtomicBool,
        victims: Mutex<Vec<ChunkId>>,
    }

    impl PlacementPolicy for DisklessPolicy {
        fn on_memory_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) {}

        fn on_disk_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
            unreachable!("no disk tier")
        }

        fn on_remote_read(&self, _read: &BlockRead<'_>) -> Admit {
            *self.admit.lock().unwrap()
        }

        fn on_admit(&self, tier: Tier, chunk: ChunkId, _block: BlockKey) {
            assert_eq!(tier, Tier::Memory);
            self.victims.lock().unwrap().push(chunk);
        }

        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            if !self.allow_victims.load(Ordering::Acquire) {
                return Vec::new();
            }
            let mut victims = self.victims.lock().unwrap();
            let taken = count.min(victims.len());
            victims
                .drain(..taken)
                .map(|chunk| MemoryVictim::new(chunk, VictimAction::ToDisk))
                .collect()
        }

        fn pick_disk_victims(&self, _count: usize) -> Vec<ChunkId> {
            Vec::new()
        }

        fn spill_to_disk_when_memory_full(&self) -> bool {
            true
        }
    }

    explore(|| {
        let policy = Arc::new(DisklessPolicy {
            admit: Mutex::new(Admit::Memory),
            allow_victims: AtomicBool::new(true),
            victims: Mutex::new(Vec::new()),
        });
        let cache = Arc::new(
            ObjectCache::new(
                NonZeroU32::MIN,
                None,
                Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
            )
            .unwrap(),
        );
        let file_a = resolve(&cache, b"a");
        let file_b = resolve(&cache, b"b");
        let file_c = resolve(&cache, b"c");

        // 1. Fill memory with A, then evict A via VictimAction::ToDisk (drops cleanly with no disk).
        let read_once = |cache: &ObjectCache, file: &CacheableFile<'static>| {
            let mut read =
                block_on(cache.read(file, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
            let fetches = read.fetches();
            for fetch in &fetches {
                let expected = &contents(file.path)[fetch.start as usize..fetch.end as usize];
                block_on(cache.take_fetched(&mut read, fetch.clone(), expected)).unwrap();
            }
            assert_eq!(read.into_bytes().unwrap(), contents(file.path));
            fetches.len()
        };
        assert_eq!(read_once(&cache, &file_a), 1);
        assert_eq!(
            cache
                .try_read_memory(b"a", "v1", FILE_SIZE, 0..FILE_SIZE, None)
                .unwrap(),
            contents(b"a")
        );
        assert_eq!(read_once(&cache, &file_b), 1);
        assert!(
            cache
                .try_read_memory(b"a", "v1", FILE_SIZE, 0..FILE_SIZE, None)
                .is_none()
        );
        assert_eq!(
            cache
                .try_read_memory(b"b", "v1", FILE_SIZE, 0..FILE_SIZE, None)
                .unwrap(),
            contents(b"b")
        );

        // 2. Admit::Bypass serves exact range without evicting B.
        *policy.admit.lock().unwrap() = Admit::Bypass;
        let mut bypass = block_on(cache.read(&file_c, 8..40, None, &FetchRuns::default())).unwrap();
        let bypass_fetches = bypass.fetches();
        assert_eq!(bypass_fetches.len(), 1);
        assert_eq!(bypass_fetches[0], 8..40);
        block_on(cache.take_fetched(&mut bypass, 8..40, &contents(b"c")[8..40])).unwrap();
        assert_eq!(bypass.into_bytes().unwrap(), &contents(b"c")[8..40]);
        assert!(
            cache
                .try_read_memory(b"c", "v1", FILE_SIZE, 0..FILE_SIZE, None)
                .is_none()
        );
        assert_eq!(
            cache
                .try_read_memory(b"b", "v1", FILE_SIZE, 0..FILE_SIZE, None)
                .unwrap(),
            contents(b"b")
        );

        // 3. Memory is full (holds B) and policy returns no victims while claiming spillover:
        //    concurrent readers of C must share ONE GET via Landing::Passing.
        *policy.admit.lock().unwrap() = Admit::Memory;
        policy.allow_victims.store(false, Ordering::Release);
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();

        let first = spawn(&cache, move |cache| {
            let mut read =
                block_on(cache.read(&file_c, 0..FILE_SIZE, None, &FetchRuns::default())).unwrap();
            let planned = read.fetches();
            assert_eq!(planned.len(), 1);
            assert_eq!(planned[0], 0..FILE_SIZE);
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            block_on(cache.take_fetched(&mut read, 0..FILE_SIZE, &contents(b"c"))).unwrap();
            assert_eq!(read.into_bytes().unwrap(), contents(b"c"));
        });

        started_rx.recv().unwrap();
        let second = spawn(&cache, move |cache| {
            let reads = FetchRuns::default();
            let (mut read, work) = cache
                .start_planned_read(&file_c, 0..FILE_SIZE, None, &reads)
                .unwrap();
            assert!(
                read.fetches().is_empty(),
                "second reader waits on the in-flight fetch"
            );
            release_tx.send(()).unwrap();
            let retry = block_on(work.finish(&mut read, None)).unwrap();
            assert!(
                retry.is_empty(),
                "waiter received passed bytes without retrying"
            );
            assert_eq!(read.into_bytes().unwrap(), contents(b"c"));
        });

        join_all([first, second]);
        assert!(
            cache
                .try_read_memory(b"c", "v1", FILE_SIZE, 0..FILE_SIZE, None)
                .is_none()
        );
        assert_eq!(
            cache
                .try_read_memory(b"b", "v1", FILE_SIZE, 0..FILE_SIZE, None)
                .unwrap(),
            contents(b"b")
        );
        cache.check_at_rest().unwrap();
    });
}

fn read_discarded_in_pieces(
    cache: &ObjectCache,
    file: &CacheableFile<'static>,
    range: std::ops::Range<u64>,
    data: &bytes::Bytes,
    abort_after_first: bool,
) {
    let reads = FetchRuns::default();
    let (mut read, mut work) = cache
        .start_planned_read(file, range.clone(), None, &reads)
        .unwrap();
    loop {
        for fetch in read.fetches() {
            let mut blocks = cache.receive(&mut read, fetch.clone()).unwrap();
            let slice = data.slice(fetch.start as usize..fetch.end as usize);
            let split1 = slice.len() / 3;
            let split2 = (slice.len() * 2) / 3;
            block_on(blocks.land(slice.slice(..split1))).unwrap();
            thread::yield_now();
            if abort_after_first {
                drop(blocks);
                return;
            }
            block_on(blocks.land(slice.slice(split1..split2))).unwrap();
            thread::yield_now();
            block_on(blocks.land(slice.slice(split2..))).unwrap();
            block_on(blocks.finish()).unwrap();
        }
        let left = block_on(work.finish(&mut read, None)).unwrap();
        if left.is_empty() {
            let bytes = read.into_bytes().unwrap();
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
            assert_eq!(
                bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
            );
            return;
        }
        work = cache
            .retry_planned(&mut read, file, range.clone(), None, left, &reads)
            .unwrap();
    }
}

#[test]
fn concurrent_multi_piece_discarded_reads_handle_mid_stream_cancellation() {
    explore(|| {
        let (cache, policy) = cache(2, 1);
        policy.set_admit(Admit::Discard);
        let a = resolve(&cache, b"a");
        let data = bytes::Bytes::from((0..FILE_SIZE as u8).collect::<Vec<_>>());
        let d1 = data.clone();
        let d2 = data.clone();
        let d3 = data;
        join_all([
            spawn(&cache, move |cache| {
                read_discarded_in_pieces(cache, &a, 0..10, &d1, true);
            }),
            spawn(&cache, move |cache| {
                read_discarded_in_pieces(cache, &a, 5..FILE_SIZE, &d2, false);
            }),
            spawn(&cache, move |cache| {
                read_discarded_in_pieces(cache, &a, 20..50, &d3, false);
            }),
        ]);
        assert_eq!(location(&cache, &a), None, "nothing cached");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn promotion_versus_memory_eviction_leaves_no_stale_index_entry() {
    use crate::cache::policy::BlockRead;
    use crate::cache::policy::MemoryVictim;
    use crate::cache::policy::Tier;
    use crate::cache::policy::VictimAction;

    struct Zero;
    impl PlacementPolicy for Zero {
        fn on_memory_hit(&self, _: ChunkId, _: &BlockRead<'_>) {}
        fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
            DiskHit::Promote
        }
        fn on_remote_read(&self, _: &BlockRead<'_>) -> Admit {
            Admit::Disk
        }
        fn on_admit(&self, _: Tier, _: ChunkId, _: BlockKey) {}
        fn pick_memory_victims(&self, _: usize) -> Vec<MemoryVictim> {
            vec![MemoryVictim::new(ChunkId::new(0), VictimAction::Drop)]
        }
        fn pick_disk_victims(&self, _: usize) -> Vec<ChunkId> {
            vec![]
        }
    }

    TestSchedule::iterations(128, || {
        let disk = CacheFiles::in_memory(NonZeroU32::MIN, NonZeroU32::MIN, 1).unwrap();
        let cache = Arc::new(ObjectCache::new(NonZeroU32::MIN, disk, Arc::new(Zero)).unwrap());
        let a = resolve(&cache, b"a");
        read(&cache, &a, true);
        assert!(disk_chunk(&cache, &a).is_some());
        join_all([
            spawn(&cache, move |cache| read(cache, &a, false)),
            spawn(&cache, |cache| {
                for _ in 0..4 {
                    drop(cache.tiers.allocate_memory());
                }
            }),
        ]);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn disk_republish_vs_delayed_plan_io_error_leaves_no_stale_index_entry() {
    TestSchedule::iterations(128, || {
        let (cache, policy) = cache(1, 1);
        policy.set_admit(Admit::Disk);
        let a = resolve(&cache, b"a");
        read(&cache, &a, true);
        let old = location(&cache, &a);
        let key = BlockKey::new(a.version().id(), 0);
        assert!(cache.tiers.evict_from_disk(disk_chunk(&cache, &a).unwrap()));
        join_all([
            spawn(&cache, move |cache| read(cache, &a, true)),
            spawn(&cache, move |cache| {
                for _ in 0..8 {
                    if let super::locate::HeldBlock::Disk(reader) = cache.tiers.hold(key, old) {
                        cache.tiers.evict_disk_reader(reader);
                        break;
                    }
                }
            }),
        ]);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn multi_block_try_read_resident_block_serves_ram_hits_aligned_and_bails_on_eviction() {
    explore(|| {
        let mib = crate::cache::BLOCK_SIZE_U64;
        let size = 2 * mib + 321;
        let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        let (cache, _policy) = cache(3, 3);
        let file = cache.resolve(b"multi", Some("v1"), size).unwrap();

        let mut warm = block_on(cache.read(&file, 0..size, None, &FetchRuns::default())).unwrap();
        for fetch in warm.fetches() {
            block_on(cache.take_fetched(
                &mut warm,
                fetch.clone(),
                &data[fetch.start as usize..fetch.end as usize],
            ))
            .unwrap();
        }
        assert_eq!(warm.into_bytes().unwrap(), data);

        // Unaligned multi-block read across all 3 RAM blocks succeeds synchronously and preserves
        // 4 KiB page-offset alignment.
        let range = 137..2 * mib + 200;
        let hit = cache
            .try_read_resident_block(b"multi", "v1", size, range.clone(), None, None)
            .expect("all blocks resident in RAM");
        assert_eq!(hit, &data[range.start as usize..range.end as usize]);
        assert_eq!(
            hit.as_ptr() as u64 % crate::PAGE_SIZE_U64,
            range.start % crate::PAGE_SIZE_U64
        );
        drop(hit);

        let chunk0 = match cache
            .tiers
            .blocks
            .get(BlockKey::new(file.version().id(), 0))
        {
            Some(Location::Memory(chunk)) => chunk,
            other => panic!("expected block 0 in memory, got {other:?}"),
        };
        let expected = data[range.start as usize..range.end as usize].to_vec();
        let reader_range = range.clone();
        let reader = spawn(&cache, move |cache| {
            if let Some(bytes) = cache.try_read_resident_block(
                b"multi",
                "v1",
                size,
                reader_range.clone(),
                None,
                None,
            ) {
                assert_eq!(bytes, expected);
                assert_eq!(
                    bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                    reader_range.start % crate::PAGE_SIZE_U64
                );
            }
        });
        let mover = spawn(&cache, move |cache| {
            let _ = cache
                .tiers
                .disk()
                .enqueue(chunk0, BlockKey::new(file.version().id(), 0));
            cache.wait_for_disk_writes();
        });
        join_all([reader, mover]);
        assert!(
            cache
                .try_read_resident_block(b"multi", "v1", size, range, None, None)
                .is_none(),
            "first block spilled to disk must bail out of RAM fast path"
        );
        cache.check_at_rest().unwrap();
    });
}
