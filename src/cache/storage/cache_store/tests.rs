use crate::io::sync::{Arc, Mutex};

use std::path::Path;

use shuttle::future::block_on;

use super::locate::HeldBlock;
use super::test_policy::{Heard, RacesInFlight, TestPolicy};
use super::*;
use crate::cache::policy::{
    Admit, BlockRead, BlockSource, ClockPolicy, DiskHit, FetchRuns, FixedPlacementPolicy, Io,
    IoEvent, IoPhase, LocatedRead, MemoryVictim, PlannedGet, ReadPlan, Tier, TierSizes,
    VictimAction,
};
use crate::cache::storage::DiskFile;
use crate::cache::storage::index::Location;
use crate::cache::{BLOCK_SIZE_U64, BlockKey, ChunkId};
use crate::io::file_system::FileSystem;
use crate::io::io_worker::IoWorker;

const MIB: u64 = BLOCK_SIZE_U64;

fn cache(memory_chunks: u32, disk_chunks: u32) -> (ObjectCache, Arc<TestPolicy>) {
    let file = DiskFile::new("cache".into(), u64::from(disk_chunks) * MIB);
    let disk = CacheFiles::open(
        &FileSystem::default(),
        &[file],
        Some(std::path::Path::new("cache.log")),
        NonZeroU32::new(8).unwrap(),
        true,
    )
    .unwrap();
    let policy = Arc::new(TestPolicy::new());
    let memory = NonZeroU32::new(memory_chunks).unwrap();
    let cache = ObjectCache::new(
        memory,
        disk,
        Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
    )
    .unwrap();
    (cache, policy)
}

fn file_bytes(size: u64) -> Vec<u8> {
    (0..size).map(|offset| (offset % 251) as u8).collect()
}

fn read_through(
    cache: &ObjectCache,
    file: &CacheableFile<'_>,
    data: &[u8],
    range: Range<u64>,
) -> (Vec<u8>, Vec<Range<u64>>) {
    let mut read = block_on(cache.read(file, range, None, &FetchRuns::default())).unwrap();
    let fetches = read.fetches().to_vec();
    for fetch in &fetches {
        let fetched = &data[fetch.start as usize..fetch.end as usize];
        block_on(cache.take_fetched(&mut read, fetch.clone(), fetched)).unwrap();
    }
    cache.tiers.disk().pending.wait_for_idle();
    (read.into_bytes().unwrap().to_vec(), fetches)
}

fn location(cache: &ObjectCache, file: &CacheableFile<'_>, index: u32) -> Option<Location> {
    cache
        .tiers
        .blocks
        .get(BlockKey::new(file.version().id(), index))
}

fn memory_chunk(cache: &ObjectCache, file: &CacheableFile<'_>, index: u32) -> ChunkId {
    let Some(Location::Memory(chunk)) = location(cache, file, index) else {
        panic!("block {index} is in memory");
    };
    chunk
}

fn disk_chunk(cache: &ObjectCache, file: &CacheableFile<'_>, index: u32) -> ChunkId {
    let Some(Location::Disk(chunk)) = location(cache, file, index) else {
        panic!("block {index} is on disk");
    };
    chunk
}

fn key(file: &CacheableFile<'_>, index: u32) -> BlockKey {
    BlockKey::new(file.version().id(), index)
}

#[test]
fn the_default_policy_streams_blocks_through_both_tiers() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let files: Vec<_> = ["a", "b", "c"]
            .iter()
            .map(|name| DiskFile::new(name.into(), MIB))
            .collect();
        let queue_depth = NonZeroU32::new(8).unwrap();
        let log = Some(std::path::Path::new("a.log"));
        let disk =
            CacheFiles::open(&FileSystem::default(), &files, log, queue_depth, true).unwrap();
        let (memory, disk_chunks) = (NonZeroU32::new(2).unwrap(), NonZeroU32::new(3).unwrap());
        let policy = Arc::new(crate::cache::policy::ClockPolicy::new(memory, disk_chunks));
        let cache = ObjectCache::new(memory, disk, policy).unwrap();
        let size = 10 * MIB;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        for index in 0..10 {
            let start = index * MIB;
            let (out, _) = read_through(&cache, &file, &data, start..start + MIB);
            assert_eq!(out, data[start as usize..(start + MIB) as usize]);
            if index < 2 {
                memory_chunk(&cache, &file, index as u32);
            } else {
                assert!(
                    location(&cache, &file, index as u32).is_some(),
                    "block {index} cached on its first read"
                );
            }
        }
        assert_eq!(cache.tiers.disk().files.chunks().free_count(), 0);
        assert!(location(&cache, &file, 9).is_some());
        let (out, _) = read_through(&cache, &file, &data, 0..size);
        assert_eq!(out, data, "every read right, wherever its blocks were");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_remote_read_fetches_whole_blocks_and_then_hits() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(4, 1);
        let size = 2 * MIB + MIB / 2;
        let data = file_bytes(size);
        let file = cache.resolve(b"a.parquet", Some("v1"), size).unwrap();

        let range = 100..2 * MIB + 10;
        let (out, fetches) = read_through(&cache, &file, &data, range.clone());
        assert_eq!(fetches, [0..size], "all three blocks in one GET");
        assert_eq!(out, data[100..2 * MIB as usize + 10]);
        assert_eq!(cache.tiers.memory.free_count(), 1);

        let (out, fetches) = read_through(&cache, &file, &data, range);
        assert!(fetches.is_empty());
        assert_eq!(out, data[100..2 * MIB as usize + 10]);

        // Past the end, the read is clamped to the file.
        let (out, fetches) = read_through(&cache, &file, &data, 2 * MIB..u64::MAX);
        assert!(fetches.is_empty());
        assert_eq!(out, data[2 * MIB as usize..]);

        let remote_reads = policy
            .heard()
            .iter()
            .filter(|heard| matches!(heard, Heard::Remote(_)))
            .count();
        assert_eq!(remote_reads, 3, "one a block, on the first read");
    });
}

#[test]
fn a_read_fetches_only_the_blocks_memory_lacks() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(4, 1);
        let data = file_bytes(4 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 4 * MIB).unwrap();
        read_through(&cache, &file, &data, MIB..2 * MIB);
        read_through(&cache, &file, &data, 3 * MIB..4 * MIB);

        let mut read =
            block_on(cache.read(&file, 10..4 * MIB - 10, None, &FetchRuns::default())).unwrap();
        assert_eq!(read.bytes(), 10..4 * MIB - 10);
        assert_eq!(read.fetches(), [0..MIB, 2 * MIB..3 * MIB]);
        for fetch in read.fetches().to_vec() {
            let fetched = &data[fetch.start as usize..fetch.end as usize];
            block_on(cache.take_fetched(&mut read, fetch, fetched)).unwrap();
        }
        assert_eq!(read.into_bytes().unwrap(), data[10..4 * MIB as usize - 10]);
    });
}

#[test]
fn the_policy_hears_each_block_where_it_is() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(4, 4);
        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..2 * MIB);
        let in_memory = memory_chunk(&cache, &file, 0);
        assert!(
            cache
                .tiers
                .disk()
                .pending
                .enqueue(memory_chunk(&cache, &file, 1), key(&file, 1))
        );
        cache.wait_for_disk_writes();
        let on_disk = disk_chunk(&cache, &file, 1);

        let before = policy.heard().len();
        read_through(&cache, &file, &data, 0..3 * MIB);
        let heard = &policy.heard()[before..];
        assert_eq!(heard[0], Heard::MemoryHit(in_memory));
        assert_eq!(heard[1], Heard::DiskHit(on_disk));
        assert_eq!(heard[2], Heard::Remote(key(&file, 2)));
        assert!(matches!(heard[3], Heard::Admit(Tier::Memory, _, block) if block == key(&file, 2)));
    });
}

#[test]
fn concurrent_reads_of_one_block_fetch_it_once() {
    crate::io::test_schedule::TestSchedule::check(|| {
        const THREADS: usize = 8;
        let (cache, _policy) = cache(THREADS as u32, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let fetched: Vec<_> = crate::io::sync::thread::scope(|scope| {
            let readers: Vec<_> = (0..THREADS)
                .map(|_| scope.spawn(|| read_through(&cache, &file, &data, 0..MIB)))
                .collect();
            readers
                .into_iter()
                .map(|reader| reader.join().unwrap())
                .collect()
        });
        for (out, _) in &fetched {
            assert_eq!(out, &data);
        }
        let fetches: Vec<_> = fetched.iter().flat_map(|(_, fetches)| fetches).collect();
        assert_eq!(fetches, [&(0..MIB)], "one fetch");
        assert_eq!(cache.tiers.memory.free_count(), THREADS as u32 - 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_stale_entry_reads_as_remote() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(1, 1);
        let data = file_bytes(MIB);
        let old = cache.resolve(b"old", Some("v1"), MIB).unwrap();
        read_through(&cache, &old, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &old, 0);

        // Evicted: closed, but its entry not yet dropped.
        assert!(
            cache
                .tiers
                .memory
                .pin_for_eviction(chunk)
                .unwrap()
                .unpublish()
        );
        let (_, fetches) = read_through(&cache, &old, &data, 0..MIB);
        assert_eq!(fetches, [0..MIB]);

        // The chunk reused for another file's block, a read still holding the old entry.
        assert!(
            cache
                .tiers
                .blocks
                .remove_if(key(&old, 0), Location::Memory(chunk))
        );
        let other = cache.resolve(b"other", Some("v1"), MIB).unwrap();
        read_through(&cache, &other, &data, 0..MIB);
        assert_eq!(location(&cache, &other, 0), Some(Location::Memory(chunk)));
        assert!(matches!(
            cache.hold(key(&old, 0), Some(Location::Memory(chunk))),
            HeldBlock::Remote
        ));
    });
}

#[test]
fn an_evicted_block_reads_as_remote_and_its_chunk_goes_free() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(1, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);

        // A read in flight keeps the chunk, not the block.
        let reader = cache.tiers.memory.read(chunk, key(&file, 0));
        assert!(cache.tiers.evict_from_memory(chunk));
        assert!(
            !cache.tiers.evict_from_memory(chunk),
            "one eviction of a chunk"
        );
        assert_eq!(location(&cache, &file, 0), None);
        assert_eq!(
            cache.tiers.memory.free_count(),
            0,
            "the read is still in it"
        );
        drop(reader);
        assert_eq!(cache.tiers.memory.free_count(), 1);

        let (out, fetches) = read_through(&cache, &file, &data, 0..MIB);
        assert_eq!(fetches, [0..MIB]);
        assert_eq!(out, data);
    });
}

#[test]
fn blocks_moved_to_disk_read_back_from_disk() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(4, 4);
        let size = 2 * MIB + 5000;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        read_through(&cache, &file, &data, 0..size);
        for index in 0..3 {
            let chunk = memory_chunk(&cache, &file, index);
            assert!(cache.tiers.disk().pending.enqueue(chunk, key(&file, index)));
            cache.wait_for_disk_writes();
            disk_chunk(&cache, &file, index);
        }
        assert_eq!(cache.tiers.memory.free_count(), 4);
        assert_eq!(cache.tiers.disk().files.chunks().free_count(), 1);

        for range in [0..size, 5000..5001, 4095..MIB + 4097, 2 * MIB + 10..size] {
            let (out, fetches) = read_through(&cache, &file, &data, range.clone());
            assert!(fetches.is_empty(), "{range:?}");
            assert_eq!(out, data[range.start as usize..range.end as usize]);
        }
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_full_memory_moves_its_victims_to_disk() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        read_through(&cache, &file, &data, MIB..2 * MIB);
        let on_disk = disk_chunk(&cache, &file, 0);
        if location(&cache, &file, 1).is_none() {
            read_through(&cache, &file, &data, MIB..2 * MIB);
        }
        memory_chunk(&cache, &file, 1);
        assert!(
            policy
                .heard()
                .contains(&Heard::Admit(Tier::Disk, on_disk, key(&file, 0)))
        );
        let (out, fetches) = read_through(&cache, &file, &data, 0..2 * MIB);
        assert!(fetches.is_empty());
        assert_eq!(out, data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_dropped_victim_leaves_the_cache() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        policy.set_victim_action(VictimAction::Drop);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(location(&cache, &file, 0), None);
        memory_chunk(&cache, &file, 1);
        assert_eq!(
            cache.tiers.disk().files.chunks().free_count(),
            1,
            "nothing written"
        );
    });
}

#[test]
fn a_full_disk_drops_its_victims_to_take_memorys() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(1, 1);
        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        for index in 0..3_u32 {
            let start = u64::from(index) * MIB;
            read_through(&cache, &file, &data, start..start + MIB);
            if location(&cache, &file, index).is_none() {
                read_through(&cache, &file, &data, start..start + MIB);
            }
        }
        assert_eq!(location(&cache, &file, 0), None);
        disk_chunk(&cache, &file, 1);
        memory_chunk(&cache, &file, 2);
        let (out, fetches) = read_through(&cache, &file, &data, MIB..3 * MIB);
        assert!(fetches.is_empty());
        assert_eq!(out, data[MIB as usize..]);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_block_admitted_to_disk_goes_straight_there() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        policy.set_admit(Admit::Disk);
        let size = MIB / 2 + 7;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        read_through(&cache, &file, &data, 0..size);
        disk_chunk(&cache, &file, 0);
        assert_eq!(cache.tiers.memory.free_count(), 1, "memory untouched");
        let (out, fetches) = read_through(&cache, &file, &data, 3..size - 3);
        assert!(fetches.is_empty());
        assert_eq!(out, data[3..size as usize - 3]);
    });
}

#[test]
fn every_block_of_a_fetch_reaches_disk_beside_one_memory_chunk() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 4);
        policy.set_admit(Admit::Disk);
        let size = 3 * MIB;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        let (_, fetches) = read_through(&cache, &file, &data, 0..size);
        assert_eq!(fetches, [0..size]);
        for index in 0..3 {
            disk_chunk(&cache, &file, index);
        }
        assert_eq!(cache.tiers.memory.free_count(), 1);
        let (out, fetches) = read_through(&cache, &file, &data, 0..size);
        assert!(fetches.is_empty());
        assert_eq!(out, data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_block_for_disk_with_no_room_there_goes_uncached() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        policy.set_admit(Admit::Disk);
        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        // A read in flight keeps the disk's one chunk, which eviction can't free.
        let on_disk = disk_chunk(&cache, &file, 0);
        let held = cache
            .tiers
            .disk()
            .files
            .chunks()
            .read(on_disk, key(&file, 0))
            .unwrap();

        let (out, _) = read_through(&cache, &file, &data, MIB..3 * MIB);
        assert_eq!(out, data[MIB as usize..]);
        assert_eq!(location(&cache, &file, 1), None, "no room for it");
        assert_eq!(location(&cache, &file, 2), None);
        assert_eq!(cache.tiers.memory.free_count(), 1, "memory untouched");
        drop(held);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_discarded_block_is_fetched_every_time() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        policy.set_admit(Admit::Discard);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        for _ in 0..2 {
            let (out, fetches) = read_through(&cache, &file, &data, 0..MIB);
            assert_eq!(fetches, [0..MIB]);
            assert_eq!(out, data);
        }
        assert_eq!(location(&cache, &file, 0), None);
        assert_eq!(cache.tiers.memory.free_count(), 1);
        assert_eq!(cache.tiers.disk().files.chunks().free_count(), 1);
    });
}

#[test]
fn a_promoted_block_moves_to_memory() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        policy.set_admit(Admit::Disk);
        let size = MIB - 100;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        read_through(&cache, &file, &data, 0..size);
        let on_disk = disk_chunk(&cache, &file, 0);

        policy.set_disk_hit(DiskHit::Promote);
        let (out, fetches) = read_through(&cache, &file, &data, 5000..6000);
        assert!(fetches.is_empty());
        assert_eq!(out, data[5000..6000]);
        let in_memory = memory_chunk(&cache, &file, 0);
        assert_eq!(
            cache.tiers.disk().files.chunks().free_count(),
            1,
            "the disk chunk went free"
        );
        assert!(
            policy
                .heard()
                .contains(&Heard::Admit(Tier::Memory, in_memory, key(&file, 0)))
        );
        assert!(policy.heard().contains(&Heard::DiskHit(on_disk)));
        let (out, fetches) = read_through(&cache, &file, &data, 0..size);
        assert!(fetches.is_empty());
        assert_eq!(out, data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_promotion_with_no_room_reads_from_disk() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        policy.set_admit(Admit::Disk);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        policy.set_admit(Admit::Memory);
        read_through(&cache, &file, &data, MIB..2 * MIB);
        // A read in flight keeps memory's one chunk, which eviction can't free.
        let in_memory = memory_chunk(&cache, &file, 1);
        let held = cache.tiers.memory.read(in_memory, key(&file, 1)).unwrap();

        policy.set_victim_action(VictimAction::Drop);
        policy.set_disk_hit(DiskHit::Promote);
        let (out, fetches) = read_through(&cache, &file, &data, 10..MIB - 10);
        assert!(fetches.is_empty());
        assert_eq!(out, data[10..MIB as usize - 10]);
        disk_chunk(&cache, &file, 0);
        drop(held);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_victim_kept_for_want_of_disk_goes_back_to_the_policy() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        policy.set_admit(Admit::Disk);
        read_through(&cache, &file, &data, 0..MIB);
        // A read in flight keeps the disk's one chunk, which eviction can't free.
        let on_disk = disk_chunk(&cache, &file, 0);
        let held = cache
            .tiers
            .disk()
            .files
            .chunks()
            .read(on_disk, key(&file, 0))
            .unwrap();
        policy.set_admit(Admit::Memory);
        read_through(&cache, &file, &data, MIB..2 * MIB);
        let in_memory = memory_chunk(&cache, &file, 1);

        let (out, fetches) = read_through(&cache, &file, &data, 2 * MIB..3 * MIB);
        assert_eq!(fetches, [2 * MIB..3 * MIB]);
        assert_eq!(out, data[2 * MIB as usize..]);
        assert_eq!(location(&cache, &file, 2), None, "no room for it");
        assert_eq!(memory_chunk(&cache, &file, 1), in_memory);
        assert_eq!(policy.queued(Tier::Memory), [in_memory]);
        drop(held);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_free_chunk_has_no_block_to_move_or_evict() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(1, 1);
        let free = ChunkId::new(0);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        assert!(cache.tiers.disk().pending.enqueue(free, key(&file, 0)));
        cache.wait_for_disk_writes();
        assert!(!cache.tiers.evict_from_memory(free));
        assert!(!cache.tiers.evict_from_disk(free));
        assert_eq!(cache.tiers.disk().files.chunks().free_count(), 1);
    });
}

#[test]
fn a_block_evicted_from_disk_reads_as_remote_and_its_chunk_goes_free() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        policy.set_admit(Admit::Disk);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let on_disk = disk_chunk(&cache, &file, 0);

        assert!(cache.tiers.evict_from_disk(on_disk));
        assert!(
            !cache.tiers.evict_from_disk(on_disk),
            "one eviction of a chunk"
        );
        assert_eq!(location(&cache, &file, 0), None);
        assert_eq!(cache.tiers.disk().files.chunks().free_count(), 1);
        let (out, fetches) = read_through(&cache, &file, &data, 0..MIB);
        assert_eq!(fetches, [0..MIB]);
        assert_eq!(out, data);
    });
}

#[test]
fn a_new_version_reads_none_of_the_old_ones_blocks() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(4, 1);
        let data = file_bytes(MIB);
        let v1 = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        read_through(&cache, &v1, &data, 0..MIB);
        let v2 = cache.resolve(b"a", Some("v2"), MIB).unwrap();
        let (_, fetches) = read_through(&cache, &v2, &data, 0..MIB);
        assert_eq!(fetches, [0..MIB]);
    });
}

#[test]
fn the_check_at_rest_finds_held_free_and_unnamed_chunks() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(2, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);
        assert_eq!(cache.check_at_rest(), Ok(vec![(Tier::Memory, chunk)]));

        let reader = cache.tiers.memory.read(chunk, key(&file, 0)).unwrap();
        let held = cache.check_at_rest().unwrap_err();
        assert!(held.contains("is held"), "{held}");
        // Evicted, and its entry not yet dropped.
        assert!(reader.unpublish());
        drop(reader);
        let named = cache.check_at_rest().unwrap_err();
        assert!(named.contains("which holds None"), "{named}");
        assert!(
            cache
                .tiers
                .blocks
                .remove_if(key(&file, 0), Location::Memory(chunk))
        );
        assert_eq!(cache.check_at_rest(), Ok(vec![]));

        drop(
            cache
                .tiers
                .memory
                .allocate()
                .unwrap()
                .publish(key(&file, 0)),
        );
        let unnamed = cache.check_at_rest().unwrap_err();
        assert!(unnamed.contains("which no entry names"), "{unnamed}");
    });
}

#[test]
fn fetched_bytes_land_in_pieces_of_any_size() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(4, 1);
        let size = 2 * MIB + MIB / 2;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        let mut read =
            block_on(cache.read(&file, 100..size - 100, None, &FetchRuns::default())).unwrap();
        assert_eq!(read.fetches(), [0..size]);
        let mut blocks = cache.receive(&mut read, 0..size).unwrap();
        let mut at: usize = 0;
        for len in [1, 4095, 100_000, MIB as usize, usize::MAX] {
            let end = at.saturating_add(len).min(data.len());
            block_on(blocks.land(&data[at..end])).unwrap();
            at = end;
        }
        block_on(blocks.finish()).unwrap();
        assert_eq!(read.into_bytes().unwrap(), data[100..size as usize - 100]);
        let (out, fetches) = read_through(&cache, &file, &data, 0..size);
        assert!(fetches.is_empty(), "every block cached");
        assert_eq!(out, data);
    });
}

#[test]
fn a_fetch_bringing_more_than_it_holds_is_refused() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(1, 1);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let mut read = block_on(cache.read(&file, 0..MIB, None, &FetchRuns::default())).unwrap();
        let mut blocks = cache.receive(&mut read, 0..MIB).unwrap();
        assert!(block_on(blocks.land(&file_bytes(MIB + 1)[..])).is_err());
    });
}

#[test]
fn a_fetch_cut_short_caches_nothing() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(1, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();

        let mut read = block_on(cache.read(&file, 0..MIB, None, &FetchRuns::default())).unwrap();
        let mut blocks = cache.receive(&mut read, 0..MIB).unwrap();
        block_on(blocks.land(&data[..MIB as usize / 2])).unwrap();
        assert!(block_on(blocks.finish()).is_err());
        assert!(location(&cache, &file, 0).is_none());

        let mut read = block_on(cache.read(&file, 0..MIB, None, &FetchRuns::default())).unwrap();
        let mut blocks = cache.receive(&mut read, 0..MIB).unwrap();
        block_on(blocks.land(&data[..MIB as usize / 2])).unwrap();
        drop(blocks);
        assert!(location(&cache, &file, 0).is_none());
        assert_eq!(cache.tiers.memory.free_count(), 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_read_waits_for_a_block_another_is_fetching() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(2, 1);
        let reads = FetchRuns::default();
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let mut fetching = block_on(cache.read(&file, 0..MIB, None, &reads)).unwrap();
        assert_eq!(fetching.fetches(), [0..MIB]);
        let (mut waiting, work) = cache
            .start_planned_read(&file, 10..20, None, &reads)
            .unwrap();
        assert_eq!(waiting.fetches(), [], "no second fetch");

        block_on(cache.take_fetched(&mut fetching, 0..MIB, &data)).unwrap();
        let left = block_on(work.finish(&mut waiting, None)).unwrap();
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(waiting.into_bytes().unwrap(), data[10..20]);
        assert_eq!(fetching.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_read_waiting_for_a_fetch_given_up_on_fetches_the_block_itself() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(2, 1);
        let reads = FetchRuns::default();
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let given_up = block_on(cache.read(&file, 0..MIB, None, &reads)).unwrap();
        let (mut waiting, work) = cache
            .start_planned_read(&file, 0..MIB, None, &reads)
            .unwrap();
        drop(given_up);

        let retry = block_on(work.finish(&mut waiting, None)).unwrap();
        assert_eq!(retry.len(), 1, "the fetch ended without the block");
        let work = cache
            .retry_planned(&mut waiting, &file, 0..MIB, None, retry, &reads)
            .unwrap();
        assert_eq!(waiting.fetches(), [0..MIB]);
        block_on(cache.take_fetched(&mut waiting, 0..MIB, &data)).unwrap();
        let left = block_on(work.finish(&mut waiting, None)).unwrap();
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(waiting.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

/// A plan asked of the policy: the blocks it saw and each one's source.
type HeardPlan = (Range<u32>, Vec<Option<BlockSource>>);

#[derive(Default)]
struct HeardPlans(Mutex<Vec<HeardPlan>>);

impl ReadPolicy for HeardPlans {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let sources = read.blocks().map(|block| read.source(block)).collect();
        self.0.lock().unwrap().push((read.blocks(), sources));
        FetchRuns::default().plan(read)
    }

    fn on_io(&self, _event: &IoEvent<'_>) {}
}

#[test]
fn a_retry_of_blocks_apart_is_planned_once() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(4, 1);
        let reads = FetchRuns::default();
        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        read_through(&cache, &file, &data, MIB..2 * MIB);
        let given_up = block_on(cache.read(&file, 0..3 * MIB, None, &reads)).unwrap();
        let (mut waiting, work) = cache
            .start_planned_read(&file, 0..3 * MIB, None, &reads)
            .unwrap();
        drop(given_up);

        let retry = block_on(work.finish(&mut waiting, None)).unwrap();
        assert_eq!(retry.len(), 2, "blocks 0 and 2");
        let heard = HeardPlans::default();
        let work = cache
            .retry_planned(&mut waiting, &file, 0..3 * MIB, None, retry, &heard)
            .unwrap();
        let (memory, remote) = (Some(BlockSource::Memory), Some(BlockSource::Remote));
        assert_eq!(
            *heard.0.lock().unwrap(),
            [(0..3, vec![remote, memory, remote])]
        );
        assert_eq!(waiting.fetches(), [0..MIB, 2 * MIB..3 * MIB]);
        for fetch in [0..MIB, 2 * MIB..3 * MIB] {
            let fetched = &data[fetch.start as usize..fetch.end as usize];
            block_on(cache.take_fetched(&mut waiting, fetch, fetched)).unwrap();
        }
        let left = block_on(work.finish(&mut waiting, None)).unwrap();
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(waiting.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_racing_read_joins_a_fetch_in_flight() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(2, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let mut first = block_on(cache.read(&file, 0..MIB, None, &RacesInFlight)).unwrap();
        let mut racing = block_on(cache.read(&file, 0..MIB, None, &RacesInFlight)).unwrap();
        assert_eq!(racing.fetches(), [0..MIB], "raced, not waited for");
        let fetch = cache.in_flight.get(key(&file, 0)).unwrap();
        assert_eq!(fetch.requests(), 3, "one in flight, two racing it");

        block_on(cache.take_fetched(&mut racing, 0..MIB, &data)).unwrap();
        assert!(
            cache.in_flight.get(key(&file, 0)).is_none(),
            "the first to land ends the fetch"
        );
        block_on(cache.take_fetched(&mut first, 0..MIB, &data)).unwrap();
        assert_eq!(fetch.requests(), 0);
        assert_eq!(cache.tiers.memory.free_count(), 1, "one copy cached");
        assert_eq!(first.into_bytes().unwrap(), data);
        assert_eq!(racing.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_plan_taken_that_the_cache_cant_carry_out_fetches_as_the_default() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(4, 1);
        let reads = FetchRuns::default();
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        let (mut read, mut work) = cache.start_read(&file, 0..2 * MIB, None, &reads);

        let held = work.locate(&mut read).unwrap().unwrap();
        assert_eq!(held.run().planned_by(&reads, &file, None).gets().len(), 1);
        work.take_gets(&mut read, held, &ReadPlan::default());
        assert!(work.locate(&mut read).unwrap().is_none());
        assert_eq!(read.fetches(), [0..2 * MIB], "the default's GET");

        block_on(cache.take_fetched(&mut read, 0..2 * MIB, &data)).unwrap();
        assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
        assert_eq!(read.into_bytes().unwrap(), data);
        cache.check_at_rest().unwrap();
    });
}

fn disk_admitting_cache(
    file_system: &FileSystem,
    disk_chunks: u32,
    keep_free: u64,
) -> (ObjectCache, Arc<TestPolicy>) {
    let file = DiskFile::new("cache".into(), u64::from(disk_chunks) * MIB);
    let log = Some(std::path::Path::new("cache.log"));
    let disk = CacheFiles::open(file_system, &[file], log, NonZeroU32::new(8).unwrap(), true)
        .unwrap()
        .keeping_free(keep_free);
    let policy = Arc::new(TestPolicy::new());
    policy.set_admit(Admit::Disk);
    let placement = Arc::clone(&policy) as Arc<dyn PlacementPolicy>;
    let cache = ObjectCache::new(NonZeroU32::new(4).unwrap(), disk, placement).unwrap();
    (cache, policy)
}

#[test]
fn a_cache_file_takes_room_as_blocks_are_written() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let file_system = FileSystem::default();
        let (cache, _policy) = disk_admitting_cache(&file_system, 8, 0);
        let path = Path::new("cache");
        let allocated = || file_system.allocated(path).unwrap();
        let size = file_system.open_existing(path, false).unwrap().size();
        // Its owner's page, its chunks, and a trailing guard page.
        assert_eq!(size.unwrap(), 2 * crate::PAGE_SIZE_U64 + 8 * MIB, "sized");
        assert!(allocated() < MIB, "not allocated: {}", allocated());

        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        let (out, _) = read_through(&cache, &file, &data, 0..3 * MIB);
        assert_eq!(out, data);
        for index in 0..3 {
            disk_chunk(&cache, &file, index);
        }
        assert!(allocated() >= 3 * MIB, "{}", allocated());
    });
}

#[test]
fn a_drive_short_of_room_takes_no_block_and_evicts_none() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let file_system = FileSystem::default();
        let a = file_bytes(4 * MIB);
        {
            // A cache with room fills the tier, and keeps it as it drops.
            let (cache, _policy) = disk_admitting_cache(&file_system, 4, 0);
            let file = cache.resolve(b"a", Some("v1"), 4 * MIB).unwrap();
            read_through(&cache, &file, &a, 0..4 * MIB);
            assert_eq!(cache.tiers.disk().files.chunks().free_count(), 0);
        }
        let (cache, policy) = disk_admitting_cache(&file_system, 4, u64::MAX);
        let kept = policy.queued(Tier::Disk);
        assert_eq!(kept.len(), 4, "taken back");

        let b = file_bytes(MIB);
        let other = cache.resolve(b"b", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &other, &b, 0..MIB);
        assert_eq!(out, b);
        assert_eq!(location(&cache, &other, 0), None, "not cached");
        assert_eq!(policy.queued(Tier::Disk), kept, "no victim picked");

        let file = cache.resolve(b"a", Some("v1"), 4 * MIB).unwrap();
        let (out, fetches) = read_through(&cache, &file, &a, 0..4 * MIB);
        assert_eq!(out, a);
        assert_eq!(fetches, Vec::<Range<u64>>::new(), "served from disk");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn warm_single_chunk_ram_hit_is_zero_copy_aligned_and_releases_pin_on_drop() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(2, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"hot", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);

        // Both the direct single-block fast path and the PartialRead path return a zero-copy slice
        // inside the resident chunk with address matching file offset mod 4 KiB.
        for range in [100..4200, 4095..4097, MIB - 128..MIB] {
            let fast = cache
                .try_read_resident_block(b"hot", "v1", 2 * MIB, range.clone(), None)
                .expect("warm single-block hit");
            assert_eq!(fast, data[range.start as usize..range.end as usize]);
            assert_eq!(
                fast.as_ptr() as usize,
                cache.tiers.memory.chunk_addr(chunk) + range.start as usize
            );
            assert_eq!(
                fast.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
            );
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 1);
            drop(fast);
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);

            let read =
                block_on(cache.read(&file, range.clone(), None, &FetchRuns::default())).unwrap();
            assert!(read.fetches().is_empty());
            let slow_path = read.into_bytes().unwrap();
            assert_eq!(slow_path, data[range.start as usize..range.end as usize]);
            assert_eq!(
                slow_path.as_ptr() as usize,
                cache.tiers.memory.chunk_addr(chunk) + range.start as usize
            );
            assert_eq!(
                slow_path.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
            );
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 1);
            drop(slow_path);
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        }

        // Evicting while a caller holds the zero-copy Bytes keeps data intact; dropping frees it.
        let held = cache
            .try_read_resident_block(b"hot", "v1", 2 * MIB, 4097..8200, None)
            .unwrap();
        assert_eq!(cache.tiers.memory.free_count(), 1);
        assert!(cache.tiers.evict_from_memory(chunk));
        assert_eq!(
            cache.tiers.memory.free_count(),
            1,
            "pinned chunk stays allocated until held Bytes drops"
        );
        assert_eq!(held, data[4097..8200]);
        drop(held);
        assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        assert_eq!(cache.tiers.memory.free_count(), 2);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn warm_multi_chunk_and_mixed_tier_reads_preserve_alignment() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(4, 4);
        let size = 3 * MIB + 500;
        let data = file_bytes(size);
        let file = cache.resolve(b"multi", Some("v1"), size).unwrap();

        // Warm all three blocks in RAM and read across block boundaries with unaligned offsets.
        read_through(&cache, &file, &data, 0..size);
        for range in [4097..2 * MIB + 13, MIB - 17..3 * MIB + 500, 137..MIB + 1] {
            assert!(
                cache
                    .try_read_resident_block(b"multi", "v1", size, range.clone(), None)
                    .is_none(),
                "multi-block reads fall through to PartialRead"
            );
            let read =
                block_on(cache.read(&file, range.clone(), None, &FetchRuns::default())).unwrap();
            assert!(read.fetches().is_empty());
            let bytes = read.into_bytes().unwrap();
            assert_eq!(bytes, data[range.start as usize..range.end as usize]);
            assert_eq!(
                bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
            );
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        }

        // Move block 1 to disk and evict block 2 so a single read mixes RAM + disk + remote.
        let block1_chunk = memory_chunk(&cache, &file, 1);
        assert!(
            cache
                .tiers
                .disk()
                .pending
                .enqueue(block1_chunk, key(&file, 1))
        );
        cache.wait_for_disk_writes();
        disk_chunk(&cache, &file, 1);
        assert!(
            cache
                .tiers
                .evict_from_memory(memory_chunk(&cache, &file, 2))
        );
        assert!(location(&cache, &file, 2).is_none());

        let range = 100..2 * MIB + 50;
        let mut read =
            block_on(cache.read(&file, range.clone(), None, &FetchRuns::default())).unwrap();
        assert_eq!(read.fetches(), [2 * MIB..3 * MIB]);
        block_on(cache.take_fetched(
            &mut read,
            2 * MIB..3 * MIB,
            &data[2 * MIB as usize..3 * MIB as usize],
        ))
        .unwrap();
        let bytes = read.into_bytes().unwrap();
        assert_eq!(bytes, data[range.start as usize..range.end as usize]);
        assert_eq!(
            bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64,
            range.start % crate::PAGE_SIZE_U64
        );
        drop(bytes);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_scan_larger_than_memory_lands_overflow_on_disk_for_zero_refetches() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let file_system = FileSystem::default();
        let disk_file = DiskFile::new("cache".into(), 16 * MIB);
        let disk = CacheFiles::open(
            &file_system,
            &[disk_file],
            Some(Path::new("cache.log")),
            NonZeroU32::new(8).unwrap(),
            true,
        )
        .unwrap();
        let (memory, disk_chunks) = (NonZeroU32::new(4).unwrap(), NonZeroU32::new(16).unwrap());
        let policy = Arc::new(crate::cache::policy::ClockPolicy::new(memory, disk_chunks));
        let cache = ObjectCache::new(memory, disk, policy).unwrap();

        let size = 10 * MIB;
        let data = file_bytes(size);
        let file = cache.resolve(b"scan", Some("v1"), size).unwrap();
        let (out, fetches) = read_through(&cache, &file, &data, 0..size);
        assert_eq!(out, data);
        assert!(!fetches.is_empty());

        let on_disk = (0..10_u32)
            .filter(|&index| matches!(location(&cache, &file, index), Some(Location::Disk(_))))
            .count();
        assert!(
            on_disk >= 6,
            "at least 6 overflow blocks on disk, got {on_disk}"
        );
        for index in 0..10_u32 {
            assert!(
                location(&cache, &file, index).is_some(),
                "block {index} cached on pass 1"
            );
        }

        let (out, fetches) = read_through(&cache, &file, &data, 0..size);
        assert!(fetches.is_empty(), "pass 2 hits cache with zero GETs");
        assert_eq!(out, data);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_batched_memory_tier_scan_lands_overflow_on_disk_without_dropping() {
    crate::io::test_schedule::TestSchedule::check(|| {
        // 16 memory chunks uses the full 16-block batch threshold in PendingDisk.
        let disk =
            CacheFiles::in_memory(NonZeroU32::new(16).unwrap(), NonZeroU32::MIN, 32).unwrap();
        let (memory, disk_chunks) = (NonZeroU32::new(16).unwrap(), NonZeroU32::new(32).unwrap());
        let policy = Arc::new(crate::cache::policy::ClockPolicy::new(memory, disk_chunks));
        let cache = ObjectCache::new(memory, disk, policy).unwrap();

        const BLOCK_LEN: u64 = 64;
        let paths: Vec<String> = (0..20_u8).map(|index| format!("f-{index}")).collect();
        let files: Vec<_> = (0..20_u8)
            .zip(&paths)
            .map(|(index, path)| {
                let file = cache
                    .resolve(path.as_bytes(), Some("v1"), BLOCK_LEN)
                    .unwrap();
                (vec![index; BLOCK_LEN as usize], file)
            })
            .collect();

        for (data, file) in &files {
            let mut read =
                block_on(cache.read(file, 0..BLOCK_LEN, None, &FetchRuns::default())).unwrap();
            assert_eq!(read.fetches(), [0..BLOCK_LEN]);
            block_on(cache.take_fetched(&mut read, 0..BLOCK_LEN, data)).unwrap();
            assert_eq!(read.into_bytes().unwrap(), *data);
        }
        cache.wait_for_disk_writes();

        for (index, (data, file)) in files.iter().enumerate() {
            assert!(
                location(&cache, file, 0).is_some(),
                "file {index} cached on pass 1"
            );
            let (out, fetches) = read_through(&cache, file, data, 0..BLOCK_LEN);
            assert!(fetches.is_empty(), "file {index} hits cache on pass 2");
            assert_eq!(out, *data);
        }
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_memory_admitted_block_goes_uncached_when_memory_is_full_and_drive_lacks_headroom() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let file_system = FileSystem::default();
        let disk_file = DiskFile::new("cache".into(), 2 * MIB);
        let disk = CacheFiles::open(
            &file_system,
            &[disk_file],
            Some(Path::new("cache.log")),
            NonZeroU32::new(8).unwrap(),
            true,
        )
        .unwrap()
        .keeping_free(u64::MAX);
        let policy = Arc::new(ClockPolicy::new(
            NonZeroU32::MIN,
            NonZeroU32::new(2).unwrap(),
        ));
        assert!(policy.spill_to_disk_when_memory_full());
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();

        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        let (out, _) = read_through(&cache, &file, &data, 0..MIB);
        assert_eq!(out, data[..MIB as usize]);
        let in_memory = memory_chunk(&cache, &file, 0);

        let (out, fetches) = read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(fetches, [MIB..2 * MIB]);
        assert_eq!(out, data[MIB as usize..]);
        assert_eq!(location(&cache, &file, 1), None, "not cached");
        assert_eq!(memory_chunk(&cache, &file, 0), in_memory);
        assert_eq!(
            cache.tiers.disk().files.chunks().free_count(),
            2,
            "disk untouched"
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_memory_admitted_block_goes_uncached_when_memory_is_full_and_disk_is_closed() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let disk = CacheFiles::in_memory(NonZeroU32::new(8).unwrap(), NonZeroU32::MIN, 2).unwrap();
        let policy = Arc::new(ClockPolicy::new(
            NonZeroU32::MIN,
            NonZeroU32::new(2).unwrap(),
        ));
        assert!(policy.spill_to_disk_when_memory_full());
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();

        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        let (out, _) = read_through(&cache, &file, &data, 0..MIB);
        assert_eq!(out, data[..MIB as usize]);
        let in_memory = memory_chunk(&cache, &file, 0);

        cache.tiers.disk().files.chunks().close();
        let (out, fetches) = read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(fetches, [MIB..2 * MIB]);
        assert_eq!(out, data[MIB as usize..]);
        assert_eq!(location(&cache, &file, 1), None, "not cached");
        assert_eq!(memory_chunk(&cache, &file, 0), in_memory);
        assert_eq!(
            cache.tiers.disk().files.chunks().free_count(),
            2,
            "disk untouched"
        );
        cache.check_at_rest().unwrap();
    });
}

struct NoVictimsPolicy;

impl PlacementPolicy for NoVictimsPolicy {
    fn on_memory_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) {}

    fn on_disk_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
        DiskHit::Stay
    }

    fn on_remote_read(&self, _read: &BlockRead<'_>) -> Admit {
        Admit::Memory
    }

    fn on_admit(&self, _tier: Tier, _chunk: ChunkId, _block: BlockKey) {}

    fn pick_memory_victims(&self, _count: usize) -> Vec<MemoryVictim> {
        Vec::new()
    }

    fn pick_disk_victims(&self, _count: usize) -> Vec<ChunkId> {
        Vec::new()
    }
}

#[test]
fn a_policy_returning_no_victims_does_not_spill_to_disk() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let disk = CacheFiles::in_memory(NonZeroU32::new(8).unwrap(), NonZeroU32::MIN, 2).unwrap();
        let policy = Arc::new(NoVictimsPolicy);
        assert!(!policy.spill_to_disk_when_memory_full());
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();

        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let in_memory = memory_chunk(&cache, &file, 0);

        let (out, fetches) = read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(fetches, [MIB..2 * MIB]);
        assert_eq!(out, data[MIB as usize..]);
        assert_eq!(location(&cache, &file, 1), None, "never spilled to disk");
        assert_eq!(memory_chunk(&cache, &file, 0), in_memory);
        assert_eq!(
            cache.tiers.disk().files.chunks().free_count(),
            2,
            "disk untouched"
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_policy_dropping_a_pinned_memory_victim_does_not_spill_to_disk() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(1, 2);
        policy.set_victim_action(VictimAction::Drop);
        assert!(!policy.spill_to_disk_when_memory_full());

        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let in_memory = memory_chunk(&cache, &file, 0);
        let held = cache.tiers.memory.read(in_memory, key(&file, 0)).unwrap();

        let (out, fetches) = read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(fetches, [MIB..2 * MIB]);
        assert_eq!(out, data[MIB as usize..]);
        assert_eq!(location(&cache, &file, 0), None, "victim dropped");
        assert_eq!(location(&cache, &file, 1), None, "never spilled to disk");
        assert_eq!(
            cache.tiers.disk().files.chunks().free_count(),
            2,
            "disk untouched"
        );
        drop(held);
        assert_eq!(cache.tiers.memory.free_count(), 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn fixed_placement_memory_policy_does_not_spill_to_disk() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let disk_file = FileSystem::default()
            .open_cache_file(Path::new("cache"), false)
            .unwrap();
        let pause = disk_file.pausing_next_write();
        let io = IoWorker::new(NonZeroU32::new(4).unwrap(), vec![disk_file]).unwrap();
        let disk = CacheFiles::on(io, NonZeroU32::MIN, 2).unwrap();
        let sizes = TierSizes::new(NonZeroU32::MIN, NonZeroU32::new(2));
        let policy = Arc::new(FixedPlacementPolicy::new(sizes, Admit::Memory));
        assert!(!policy.spill_to_disk_when_memory_full());
        let cache = ObjectCache::new(NonZeroU32::MIN, disk, policy).unwrap();

        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        memory_chunk(&cache, &file, 0);

        let mut read =
            block_on(cache.read(&file, MIB..2 * MIB, None, &FetchRuns::default())).unwrap();
        assert_eq!(read.fetches(), [MIB..2 * MIB]);
        block_on(cache.take_fetched(&mut read, MIB..2 * MIB, &data[MIB as usize..])).unwrap();
        assert_eq!(read.into_bytes().unwrap(), data[MIB as usize..]);
        pause.wait_until_started();
        pause.resume();
        cache.wait_for_disk_writes();

        disk_chunk(&cache, &file, 0);
        assert_eq!(location(&cache, &file, 1), None, "never spilled to disk");
        assert_eq!(
            cache.tiers.disk().files.chunks().free_count(),
            1,
            "only the evicted victim moved to disk"
        );
        cache.check_at_rest().unwrap();
    });
}

struct SingleEligibleVictimPolicy {
    victim: Mutex<Option<ChunkId>>,
}

impl SingleEligibleVictimPolicy {
    fn new() -> Self {
        Self {
            victim: Mutex::new(None),
        }
    }
}

impl PlacementPolicy for SingleEligibleVictimPolicy {
    fn on_memory_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) {}

    fn on_disk_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
        DiskHit::Stay
    }

    fn on_remote_read(&self, _read: &BlockRead<'_>) -> Admit {
        Admit::Memory
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        if tier == Tier::Memory && block.index() == 0 {
            *self.victim.lock().unwrap() = Some(chunk);
        }
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        if count == 0 {
            return Vec::new();
        }
        self.victim
            .lock()
            .unwrap()
            .take()
            .into_iter()
            .map(|chunk| MemoryVictim::new(chunk, VictimAction::ToDisk))
            .collect()
    }

    fn pick_disk_victims(&self, _count: usize) -> Vec<ChunkId> {
        Vec::new()
    }
}

#[test]
fn a_small_memory_tier_flushes_one_victim_even_when_queue_depth_matches_memory() {
    crate::io::test_schedule::TestSchedule::check(|| {
        // 2 memory chunks with queue_depth == 2 must still flush a single victim immediately
        // instead of waiting for a second victim when the other chunk is protected.
        let disk = CacheFiles::in_memory(NonZeroU32::new(2).unwrap(), NonZeroU32::MIN, 2).unwrap();
        let policy = Arc::new(SingleEligibleVictimPolicy::new());
        assert!(!policy.spill_to_disk_when_memory_full());
        let cache = ObjectCache::new(NonZeroU32::new(2).unwrap(), disk, policy).unwrap();

        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        read_through(&cache, &file, &data, MIB..2 * MIB);
        memory_chunk(&cache, &file, 0);
        memory_chunk(&cache, &file, 1);

        read_through(&cache, &file, &data, 2 * MIB..3 * MIB);
        disk_chunk(&cache, &file, 0);
        memory_chunk(&cache, &file, 1);
        if location(&cache, &file, 2).is_none() {
            read_through(&cache, &file, &data, 2 * MIB..3 * MIB);
        }
        memory_chunk(&cache, &file, 2);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn try_read_memory_single_block_is_zero_copy_and_releases_pin_on_drop() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, _policy) = cache(2, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"hot", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);

        for range in [100..4200, 4095..4097, MIB - 128..MIB] {
            let bytes = cache
                .try_read_memory(b"hot", "v1", 2 * MIB, range.clone())
                .expect("warm single-block RAM hit");
            assert_eq!(bytes, data[range.start as usize..range.end as usize]);
            assert_eq!(
                bytes.as_ptr() as usize,
                cache.tiers.memory.chunk_addr(chunk) + range.start as usize
            );
            assert_eq!(
                bytes.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
            );
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 1);
            drop(bytes);
            assert_eq!(cache.tiers.memory.caller_pinned_chunks(), 0);
        }
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_fetches_exact_range_and_leaves_cache_empty() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(2, 2);
        policy.set_admit(Admit::Bypass);
        let size = 2 * MIB + 400;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();

        for range in [100..500, MIB - 200..MIB + 200, 2 * MIB + 10..2 * MIB + 350] {
            let (out, fetches) = read_through(&cache, &file, &data, range.clone());
            assert_eq!(out, data[range.start as usize..range.end as usize]);
            assert_eq!(fetches, [range]);
        }
        assert_eq!(cache.tiers.memory.free_count(), 2);
        assert_eq!(cache.tiers.disk().files.chunks().free_count(), 2);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_widened_blocks_are_dropped_without_claiming_in_flight() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(2, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();

        // Widen block 0's GET to cover block 1 too, while policy bypasses block 1.
        struct WidenAll;
        impl ReadPolicy for WidenAll {
            fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
                ReadPlan::new(vec![PlannedGet::once(0..read.file_blocks())])
            }
            fn on_io(&self, _event: &IoEvent<'_>) {}
        }

        let (mut read, mut work) = cache.start_read(&file, 0..MIB, None, &WidenAll);
        let held = work.locate(&mut read).unwrap().unwrap();
        policy.set_admit(Admit::Bypass);
        let gets = held.run().planned_by(&WidenAll, &file, None);
        work.take_gets(&mut read, held, &gets);
        assert!(
            cache.in_flight.get(key(&file, 1)).is_none(),
            "bypassed widened block claims no in-flight slot"
        );
        let fetches = read.fetches();
        assert_eq!(fetches, [0..2 * MIB]);
        block_on(cache.take_fetched(&mut read, 0..2 * MIB, &data)).unwrap();
        block_on(work.finish(&mut read, None)).unwrap();
        assert_eq!(read.into_bytes().unwrap(), data[..MIB as usize]);
        assert!(location(&cache, &file, 0).is_some());
        assert_eq!(
            location(&cache, &file, 1),
            None,
            "widened bypass not cached"
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_hits_block_cached_between_plan_and_locate() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(2, 2);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();

        // Plan a read while block 0 is cold (PlannedBlock.location() is None).
        let reads = FetchRuns::default();
        let (mut read, mut work) = cache.start_read(&file, 100..500, None, &reads);

        // Meanwhile, another read fills and caches block 0 into RAM and leaves in_flight.
        let (warm, _) = read_through(&cache, &file, &data, 0..MIB);
        assert_eq!(warm, data);
        memory_chunk(&cache, &file, 0);

        // Locate with Admit::Bypass rechecks the index and serves from RAM with zero GETs.
        policy.set_admit(Admit::Bypass);
        assert!(work.locate(&mut read).unwrap().is_none());
        assert_eq!(read.fetches(), Vec::<Range<u64>>::new());
        assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());
        assert_eq!(read.into_bytes().unwrap(), data[100..500]);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_survives_retry_and_rejects_widening_over_previously_bypassed_block() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(2, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();

        // Always tries to widen to 0..2, even on retry when only block 1 is remote.
        struct WidenToTwo;
        impl ReadPolicy for WidenToTwo {
            fn plan(&self, _read: &LocatedRead<'_>) -> ReadPlan {
                ReadPlan::new(vec![PlannedGet::once(0..2)])
            }
            fn on_io(&self, _event: &IoEvent<'_>) {}
        }

        // Another reader holds an in-flight claim on block 1 that will be abandoned.
        let default_reads = FetchRuns::default();
        let (other_read, _other_work) = cache
            .start_planned_read(&file, MIB..2 * MIB, None, &default_reads)
            .unwrap();
        assert_eq!(other_read.fetches(), [MIB..2 * MIB]);

        // Round 1: block 0 bypasses (500..MIB), block 1 waits on the in-flight claim.
        policy.set_admit(Admit::Bypass);
        let (mut read, work) = cache
            .start_planned_read(&file, 500..2 * MIB, None, &WidenToTwo)
            .unwrap();
        assert_eq!(read.fetches(), [500..MIB]);
        block_on(cache.take_fetched(&mut read, 500..MIB, &data[500..MIB as usize])).unwrap();

        // Abandon the other reader's in-flight claim on block 1 -> triggers Retry for block 1.
        drop(other_read);
        let retry = block_on(work.finish(&mut read, None)).unwrap();
        assert_eq!(retry.len(), 1);

        // Round 2: policy admits block 1 to Memory, WidenToTwo tries to plan 0..2 over the
        // previously bypassed block 0 -> must be rejected and fall back to fetching only 1..2.
        policy.set_admit(Admit::Memory);
        let work = cache
            .retry_planned(&mut read, &file, 500..2 * MIB, None, retry, &WidenToTwo)
            .unwrap();
        assert_eq!(read.fetches(), [MIB..2 * MIB]);
        block_on(cache.take_fetched(&mut read, MIB..2 * MIB, &data[MIB as usize..])).unwrap();
        assert!(block_on(work.finish(&mut read, None)).unwrap().is_empty());

        assert_eq!(read.into_bytes().unwrap(), data[500..]);
        assert_eq!(location(&cache, &file, 0), None, "block 0 never cached");
        memory_chunk(&cache, &file, 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn discarded_block_coalesces_highly_fragmented_pieces_for_waiter() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (cache, policy) = cache(2, 1);
        policy.set_admit(Admit::Discard);
        let reads = FetchRuns::default();
        let size = 4096u64;
        let data = bytes::Bytes::from(file_bytes(size));
        let file = cache.resolve(b"fragmented", Some("v1"), size).unwrap();

        let mut fetching = block_on(cache.read(&file, 0..10, None, &reads)).unwrap();
        assert_eq!(fetching.fetches(), [0..size]);
        let (mut waiting, work) = cache
            .start_planned_read(&file, 13..size, None, &reads)
            .unwrap();
        assert_eq!(waiting.fetches(), [], "waiter shares the in-flight fetch");

        // Land more than 256 tiny pieces to exercise Passing's coalescing fallback.
        let mut blocks = cache.receive(&mut fetching, 0..size).unwrap();
        let mut at = 0usize;
        while at < data.len() {
            let end = (at + 10).min(data.len());
            block_on(blocks.land(data.slice(at..end))).unwrap();
            at = end;
        }
        block_on(blocks.finish()).unwrap();

        let left = block_on(work.finish(&mut waiting, None)).unwrap();
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(fetching.into_bytes().unwrap(), data.slice(0..10));
        let waiter_bytes = waiting.into_bytes().unwrap();
        assert_eq!(waiter_bytes, data.slice(13..size as usize));
        assert_eq!(waiter_bytes.as_ptr() as usize % crate::PAGE_SIZE, 13);
        assert_eq!(location(&cache, &file, 0), None, "discarded, not cached");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_truncated_cache_file_starts_cold_instead_of_serving_zeros() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let file_system = FileSystem::default();
        let data = file_bytes(2 * MIB);
        {
            let (cache, _policy) = disk_admitting_cache(&file_system, 2, 0);
            let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
            let (out, _) = read_through(&cache, &file, &data, 0..2 * MIB);
            assert_eq!(out, data);
            disk_chunk(&cache, &file, 0);
            disk_chunk(&cache, &file, 1);
        }
        // Shorten the cache file while keeping its owner page and first chunk intact.
        file_system
            .open_existing(Path::new("cache"), true)
            .unwrap()
            .set_size(crate::PAGE_SIZE_U64 + MIB)
            .unwrap();

        let (cache, policy) = disk_admitting_cache(&file_system, 2, 0);
        assert!(
            policy.queued(Tier::Disk).is_empty(),
            "shortened cache file starts cold"
        );
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        let (out, fetches) = read_through(&cache, &file, &data, 0..2 * MIB);
        assert_eq!(fetches, [0..2 * MIB], "refetched from remote");
        assert_eq!(out, data, "never served zeros from a shortened file");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_busy_second_cache_file_does_not_resize_a_truncated_first_file() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let file_system = FileSystem::default();
        let open_two_files = || -> crate::io::error::Result<(ObjectCache, Arc<TestPolicy>)> {
            let files = [
                DiskFile::new("a".into(), MIB),
                DiskFile::new("b".into(), MIB),
            ];
            let disk = CacheFiles::open(
                &file_system,
                &files,
                Some(Path::new("cache.log")),
                NonZeroU32::new(8).unwrap(),
                true,
            )?;
            let policy = Arc::new(TestPolicy::new());
            policy.set_admit(Admit::Disk);
            let cache = ObjectCache::new(
                NonZeroU32::MIN,
                disk,
                Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
            )?;
            Ok((cache, policy))
        };

        let data = file_bytes(2 * MIB);
        {
            let (cache, _policy) = open_two_files().unwrap();
            let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
            let (out, _) = read_through(&cache, &file, &data, 0..2 * MIB);
            assert_eq!(out, data);
            disk_chunk(&cache, &file, 0);
            disk_chunk(&cache, &file, 1);
        }

        // Truncate `a` to its owner page, then hold an exclusive lock on `b`.
        let owner_page = crate::cache::storage::disk::CacheFileOwner::PAGE;
        file_system
            .open_existing(Path::new("a"), true)
            .unwrap()
            .set_size(owner_page)
            .unwrap();
        let lock_b = file_system.open_existing(Path::new("b"), true).unwrap();
        lock_b.try_lock().unwrap();

        assert!(
            matches!(open_two_files(), Err(crate::io::error::Error::Busy)),
            "reopen fails with Busy while `b` is locked"
        );
        assert_eq!(
            file_system
                .open_existing(Path::new("a"), false)
                .unwrap()
                .size()
                .unwrap(),
            owner_page,
            "failed open must not extend truncated `a` before locking and claiming all files"
        );

        drop(lock_b);
        let (cache, policy) = open_two_files().unwrap();
        assert!(
            policy.queued(Tier::Disk).is_empty(),
            "reopen after releasing `b` must still start cold"
        );
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        let (out, fetches) = read_through(&cache, &file, &data, 0..2 * MIB);
        assert_eq!(fetches, [0..2 * MIB], "refetched from remote");
        assert_eq!(out, data, "serves true remote bytes instead of zeros");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_live_truncation_invalidates_sibling_chunks_on_the_same_drive() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let file_system = FileSystem::default();
        let data = file_bytes(2 * MIB);
        let owner_page = crate::cache::storage::disk::CacheFileOwner::PAGE;

        {
            let (cache, _policy) = disk_admitting_cache(&file_system, 2, 0);
            let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
            let (out_a, _) = read_through(&cache, &file, &data, 0..MIB);
            let (out_b, _) = read_through(&cache, &file, &data, MIB..2 * MIB);
            assert_eq!(out_a, data[..MIB as usize]);
            assert_eq!(out_b, data[MIB as usize..]);
            assert_eq!(disk_chunk(&cache, &file, 0), ChunkId::new(0));
            assert_eq!(disk_chunk(&cache, &file, 1), ChunkId::new(1));

            // Truncate the live cache file to its owner page.
            file_system
                .open_existing(Path::new("cache"), true)
                .unwrap()
                .set_size(owner_page)
                .unwrap();

            // Reading block_b hits UnexpectedEof and must close disk and quarantine every chunk.
            let Err(err) = block_on(cache.read(&file, MIB..2 * MIB, None, &FetchRuns::default()))
            else {
                panic!("truncated read must fail");
            };
            assert!(
                matches!(
                    err,
                    crate::io::error::Error::Io(ref io_err)
                        if io_err.kind() == std::io::ErrorKind::UnexpectedEof
                ),
                "expected UnexpectedEof, got {err:?}"
            );
            assert_eq!(location(&cache, &file, 1), None, "block_b evicted");
            assert_eq!(location(&cache, &file, 0), None, "sibling block_a evicted");
            assert_eq!(cache.tiers.disk().files.chunks().free_count(), 2);
            assert!(cache.tiers.disk().files.is_quarantined());
            assert!(cache.tiers.disk().files.chunks().is_closed());

            // Refetching block_b and block_a serves remote bytes without re-extending the file.
            let (out_b, fetches_b) = read_through(&cache, &file, &data, MIB..2 * MIB);
            assert_eq!(fetches_b, [MIB..2 * MIB]);
            assert_eq!(out_b, data[MIB as usize..]);
            assert_eq!(location(&cache, &file, 1), None, "disk tier stays closed");

            let (out_a, fetches_a) = read_through(&cache, &file, &data, 0..MIB);
            assert_eq!(fetches_a, [0..MIB]);
            assert_eq!(out_a, data[..MIB as usize]);
            assert_eq!(location(&cache, &file, 0), None, "disk tier stays closed");
            assert_eq!(
                file_system
                    .open_existing(Path::new("cache"), false)
                    .unwrap()
                    .size()
                    .unwrap(),
                owner_page,
                "truncated cache file was never extended"
            );
            cache.check_at_rest().unwrap();
        }

        // Restarting on the shortened file and log starts cold and serves true remote bytes.
        let (cache, policy) = disk_admitting_cache(&file_system, 2, 0);
        assert!(
            policy.queued(Tier::Disk).is_empty(),
            "shortened file starts cold on restart"
        );
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        let (out_a, fetches_a) = read_through(&cache, &file, &data, 0..MIB);
        assert_eq!(fetches_a, [0..MIB], "refetched after cold restart");
        assert_eq!(
            out_a,
            data[..MIB as usize],
            "exact remote bytes after restart"
        );
        let (out_b, _) = read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(out_b, data[MIB as usize..]);
        cache.check_at_rest().unwrap();
        drop(cache);

        // Even if the file is externally re-extended back to full size before restart (and the
        // process is killed right after quarantine), the quarantine sweep synchronously flushed
        // `Free` records for every disk chunk before `drop` / `finish()`.
        {
            let (cache, _policy) = disk_admitting_cache(&file_system, 2, 0);
            let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
            assert_eq!(
                cache
                    .tiers
                    .disk()
                    .files
                    .log()
                    .unwrap()
                    .replay()
                    .unwrap()
                    .versions()
                    .len(),
                1,
                "persisted log initially records file a's disk blocks"
            );
            file_system
                .open_existing(Path::new("cache"), true)
                .unwrap()
                .set_size(owner_page)
                .unwrap();
            assert!(
                block_on(cache.read(&file, MIB..2 * MIB, None, &FetchRuns::default())).is_err()
            );
            assert!(
                cache
                    .tiers
                    .disk()
                    .files
                    .log()
                    .unwrap()
                    .replay()
                    .unwrap()
                    .versions()
                    .is_empty(),
                "quarantine sweep synchronously flushed Free records to cache.log before exit"
            );
            file_system
                .open_existing(Path::new("cache"), true)
                .unwrap()
                .set_size(CacheFiles::expected_file_len(2))
                .unwrap();
            #[cfg(all(unix, feature = "object-store"))]
            cache.abandon_persistence();
        }
        let (cache, policy) = disk_admitting_cache(&file_system, 2, 0);
        assert!(
            policy.queued(Tier::Disk).is_empty(),
            "all chunks freed atomically in log"
        );
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        assert_eq!(location(&cache, &file, 0), None, "block_a freed in log");
        let (out_a, fetches_a) = read_through(&cache, &file, &data, 0..MIB);
        assert_eq!(fetches_a, [0..MIB], "block_a refetched after restart");
        assert_eq!(out_a, data[..MIB as usize]);
        cache.check_at_rest().unwrap();
    });
}

#[derive(Clone, Copy, Debug)]
enum DiskReadMode {
    Stay,
    Promote,
    NoRoom,
}

impl DiskReadMode {
    const ALL: [Self; 3] = [Self::Stay, Self::Promote, Self::NoRoom];
}

struct TruncationFixture {
    file_system: FileSystem,
    disk_chunks: u32,
}

impl TruncationFixture {
    #[cfg(all(unix, feature = "object-store"))]
    const RESTART_MODES: &[bool] = &[false, true];
    #[cfg(not(all(unix, feature = "object-store")))]
    const RESTART_MODES: &[bool] = &[false];

    fn new(disk_chunks: u32) -> Self {
        Self {
            file_system: FileSystem::default(),
            disk_chunks,
        }
    }

    fn open(&self) -> (ObjectCache, Arc<TestPolicy>) {
        self.open_drives(&["cache"])
    }

    fn open_drives(&self, names: &[&str]) -> (ObjectCache, Arc<TestPolicy>) {
        let files: Vec<_> = names
            .iter()
            .map(|name| DiskFile::new((*name).into(), u64::from(self.disk_chunks) * MIB))
            .collect();
        let disk = CacheFiles::open(
            &self.file_system,
            &files,
            Some(Path::new("cache.log")),
            NonZeroU32::new(8).unwrap(),
            true,
        )
        .unwrap()
        .keeping_free(0);
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Disk);
        let cache = ObjectCache::new(
            NonZeroU32::MIN,
            disk,
            Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
        )
        .unwrap();
        (cache, policy)
    }

    fn prepare_read_mode<'c>(
        cache: &'c ObjectCache,
        policy: &TestPolicy,
        mode: DiskReadMode,
        blocker_bytes: &[u8],
    ) -> Option<crate::cache::storage::memory::MemoryChunkReader<'c>> {
        match mode {
            DiskReadMode::Stay => {
                policy.set_disk_hit(DiskHit::Stay);
                None
            }
            DiskReadMode::Promote => {
                policy.set_disk_hit(DiskHit::Promote);
                None
            }
            DiskReadMode::NoRoom => {
                policy.set_admit(Admit::Memory);
                policy.set_victim_action(VictimAction::Drop);
                let blocker = cache.resolve(b"blocker", Some("v1"), MIB).unwrap();
                read_through(cache, &blocker, blocker_bytes, 0..MIB);
                let mem = memory_chunk(cache, &blocker, 0);
                policy.set_disk_hit(DiskHit::Promote);
                policy.set_admit(Admit::Disk);
                Some(cache.tiers.memory.read(mem, key(&blocker, 0)).unwrap())
            }
        }
    }

    fn set_cache_size(&self, size: u64) {
        self.file_system
            .open_existing(Path::new("cache"), true)
            .unwrap()
            .set_size(size)
            .unwrap();
    }

    fn cache_size(&self) -> u64 {
        self.file_system
            .open_existing(Path::new("cache"), false)
            .unwrap()
            .size()
            .unwrap()
    }

    fn persisted_version_count(cache: &ObjectCache) -> usize {
        cache
            .tiers
            .disk()
            .files
            .log()
            .unwrap()
            .replay()
            .unwrap()
            .versions()
            .len()
    }

    fn close_for_restart(cache: ObjectCache, abandon_on_restart: bool) {
        #[cfg(all(unix, feature = "object-store"))]
        if abandon_on_restart {
            cache.abandon_persistence();
        }
        let _ = abandon_on_restart;
        drop(cache);
    }
}

#[test]
fn an_unrelated_disk_write_after_live_truncation_never_extends_the_file() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let owner_page = crate::cache::storage::disk::CacheFileOwner::PAGE;
        let data_a = file_bytes(MIB);
        let data_c = vec![0x3Cu8; MIB as usize];
        let data_d = vec![0x6Du8; MIB as usize];

        for via_background_writer in [false, true] {
            for &abandon_on_restart in TruncationFixture::RESTART_MODES {
                let fixture = TruncationFixture::new(2);
                {
                    let (cache, policy) = fixture.open();
                    let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
                    let (out_a, _) = read_through(&cache, &file_a, &data_a, 0..MIB);
                    assert_eq!(out_a, data_a);
                    assert_eq!(disk_chunk(&cache, &file_a, 0), ChunkId::new(0));
                    assert_eq!(cache.tiers.disk().files.chunks().free_count(), 1);
                    cache
                        .tiers
                        .disk()
                        .files
                        .log()
                        .unwrap()
                        .changes()
                        .flush()
                        .unwrap();
                    assert_eq!(TruncationFixture::persisted_version_count(&cache), 1);

                    let file_c = cache.resolve(b"c", Some("v1"), MIB).unwrap();
                    if via_background_writer {
                        // Stage block_c in the single memory chunk, then evict it to disk via
                        // DiskWriter after the live cache file is truncated.
                        policy.set_admit(Admit::Memory);
                        policy.set_victim_action(VictimAction::ToDisk);
                        let (out_c, _) = read_through(&cache, &file_c, &data_c, 0..MIB);
                        assert_eq!(out_c, data_c);
                        memory_chunk(&cache, &file_c, 0);
                    }

                    fixture.set_cache_size(owner_page);

                    if via_background_writer {
                        let file_d = cache.resolve(b"d", Some("v1"), MIB).unwrap();
                        let (out_d, _) = read_through(&cache, &file_d, &data_d, 0..MIB);
                        assert_eq!(out_d, data_d);
                    } else {
                        let (out_c, _) = read_through(&cache, &file_c, &data_c, 0..MIB);
                        assert_eq!(out_c, data_c);
                    }

                    assert_eq!(
                        location(&cache, &file_a, 0),
                        None,
                        "detecting truncation immediately sweeps disk chunks"
                    );
                    assert_eq!(
                        TruncationFixture::persisted_version_count(&cache),
                        0,
                        "quarantine sweep synchronously flushed Free records to cache.log"
                    );
                    assert_eq!(
                        fixture.cache_size(),
                        owner_page,
                        "unrelated write must not extend truncated cache file across chunk 0"
                    );
                    assert!(cache.tiers.disk().files.is_quarantined());
                    assert!(cache.tiers.disk().files.chunks().is_closed());

                    // Reading block_a live must never serve zeros; it refetches remote bytes.
                    let (out_a, fetches_a) = read_through(&cache, &file_a, &data_a, 0..MIB);
                    assert_eq!(fetches_a, [0..MIB], "block_a refetched from remote");
                    assert_eq!(out_a, data_a, "block_a returned true remote bytes");
                    assert_eq!(
                        fixture.cache_size(),
                        owner_page,
                        "cache file remains shortened"
                    );
                    cache.check_at_rest().unwrap();
                    TruncationFixture::close_for_restart(cache, abandon_on_restart);
                }

                let (cache, policy) = fixture.open();
                assert!(
                    policy.queued(Tier::Disk).is_empty(),
                    "restart on shortened cache file starts cold"
                );
                let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
                let (out_a, fetches_a) = read_through(&cache, &file_a, &data_a, 0..MIB);
                assert_eq!(fetches_a, [0..MIB], "block_a refetched after restart");
                assert_eq!(out_a, data_a, "never served zeros after restart");
                cache.check_at_rest().unwrap();
            }
        }
    });
}

#[test]
fn a_pinned_disk_reader_rejects_bytes_after_live_truncation_and_zero_extension() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let owner_page = crate::cache::storage::disk::CacheFileOwner::PAGE;
        let data = file_bytes(2 * MIB);

        for mode in DiskReadMode::ALL {
            let fixture = TruncationFixture::new(2);
            let (cache, policy) = fixture.open();

            let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
            let (out_a, _) = read_through(&cache, &file, &data, 0..MIB);
            let (out_b, _) = read_through(&cache, &file, &data, MIB..2 * MIB);
            assert_eq!(out_a, data[..MIB as usize]);
            assert_eq!(out_b, data[MIB as usize..]);
            assert_eq!(disk_chunk(&cache, &file, 0), ChunkId::new(0));
            assert_eq!(disk_chunk(&cache, &file, 1), ChunkId::new(1));

            let _memory_pin =
                TruncationFixture::prepare_read_mode(&cache, &policy, mode, &data[..MIB as usize]);

            // Pin chunk 0 before live truncation happens.
            let reads = FetchRuns::default();
            let (mut read_a, work_a) = cache
                .start_planned_read(&file, 0..MIB, None, &reads)
                .unwrap();
            assert!(
                read_a.fetches().is_empty(),
                "mode {mode:?}: chunk 0 pinned as disk hit"
            );

            // Truncate the cache file and trigger quarantine via block_b.
            fixture.set_cache_size(owner_page);
            assert!(
                block_on(cache.read(&file, MIB..2 * MIB, None, &FetchRuns::default())).is_err(),
                "mode {mode:?}: block_b read detects truncation"
            );

            // Externally zero-extend the cache file back to full size before `work_a.finish`.
            fixture.set_cache_size(CacheFiles::expected_file_len(2));

            let err = block_on(work_a.finish(&mut read_a, None))
                .expect_err("pinned disk reader must reject bytes after truncation");
            assert!(
                matches!(
                    err,
                    crate::io::error::Error::Io(ref io_err)
                        if io_err.kind() == std::io::ErrorKind::UnexpectedEof
                ),
                "mode {mode:?}: expected UnexpectedEof, got {err:?}"
            );
            assert_eq!(
                location(&cache, &file, 0),
                None,
                "mode {mode:?}: never promoted zeroed bytes into memory"
            );
            assert_eq!(
                cache.tiers.disk().files.chunks().free_count(),
                2,
                "mode {mode:?}: pinned chunk released once finish returned"
            );
            drop(_memory_pin);

            // Caller fallback refetches block_a's true remote bytes, never zeros.
            let (out_a, fetches_a) = read_through(&cache, &file, &data, 0..MIB);
            assert_eq!(fetches_a, [0..MIB], "mode {mode:?}: refetched from remote");
            assert_eq!(
                out_a,
                data[..MIB as usize],
                "mode {mode:?}: returned true remote bytes, never zeros"
            );
            cache.check_at_rest().unwrap();
        }
    });
}

#[test]
fn a_failed_disk_read_evicts_the_bad_chunk_on_stay_promote_and_no_room() {
    crate::io::test_schedule::TestSchedule::check(|| {
        for mode in DiskReadMode::ALL {
            let fixture = TruncationFixture::new(2);
            let (cache, policy) = fixture.open();

            let data = file_bytes(MIB);
            let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &file, &data, 0..MIB);
            assert_eq!(out, data);
            disk_chunk(&cache, &file, 0);

            let _memory_pin = TruncationFixture::prepare_read_mode(&cache, &policy, mode, &data);

            // Shorten the underlying cache file so the disk read fails with UnexpectedEof.
            fixture.set_cache_size(crate::PAGE_SIZE_U64);

            let err = block_on(cache.read(&file, 0..MIB, None, &FetchRuns::default()));
            assert!(err.is_err(), "mode {mode:?}: shortened disk read must fail");
            assert_eq!(
                location(&cache, &file, 0),
                None,
                "mode {mode:?}: bad disk chunk evicted from index"
            );
            assert_eq!(
                cache.tiers.disk().files.chunks().free_count(),
                2,
                "mode {mode:?}: bad disk chunk unpublished and freed"
            );
            drop(_memory_pin);

            // Restore the cache file size; the next read misses disk and fetches valid bytes.
            fixture.set_cache_size(CacheFiles::expected_file_len(2));
            let (out, fetches) = read_through(&cache, &file, &data, 0..MIB);
            assert_eq!(fetches, [0..MIB], "mode {mode:?}: refetched from remote");
            assert_eq!(out, data, "mode {mode:?}: valid bytes returned");
            cache.check_at_rest().unwrap();
        }
    });
}

#[test]
fn an_in_flight_disk_write_racing_live_truncation_never_hides_truncation_or_serves_zeros() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let owner_page = crate::cache::storage::disk::CacheFileOwner::PAGE;
        let expected_len = CacheFiles::expected_file_len(2);
        let data_0 = vec![0x77u8; MIB as usize];
        let data_1 = vec![0x55u8; MIB as usize];
        let mut data = Vec::with_capacity((2 * MIB) as usize);
        data.extend_from_slice(&data_0);
        data.extend_from_slice(&data_1);

        for mode in DiskReadMode::ALL {
            for &abandon_on_restart in TruncationFixture::RESTART_MODES {
                let fixture = TruncationFixture::new(2);

                // Persist chunk 0 (`0x77`) into the rebased log base before racing chunk 1's write.
                {
                    let (cache, _policy) = fixture.open();
                    let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
                    let (out_0, _) = read_through(&cache, &file, &data, 0..MIB);
                    assert_eq!(out_0, data_0);
                    assert_eq!(disk_chunk(&cache, &file, 0), ChunkId::new(0));
                }

                {
                    let (cache, policy) = fixture.open();
                    let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
                    assert_eq!(disk_chunk(&cache, &file, 0), ChunkId::new(0));
                    assert_eq!(cache.tiers.disk().files.chunks().free_count(), 1);
                    assert_eq!(TruncationFixture::persisted_version_count(&cache), 1);

                    let _memory_pin =
                        TruncationFixture::prepare_read_mode(&cache, &policy, mode, &data_1);

                    // Pause the next `write_at` on the cache file, then submit a write to chunk 1.
                    let pause = cache.tiers.disk().files.pause_next_write(0);
                    let mut write_1 =
                        block_on(cache.read(&file, MIB..2 * MIB, None, &FetchRuns::default()))
                            .unwrap();
                    assert_eq!(write_1.fetches(), [MIB..2 * MIB]);
                    block_on(cache.take_fetched(&mut write_1, MIB..2 * MIB, &data_1)).unwrap();
                    assert_eq!(write_1.into_bytes().unwrap(), data_1);

                    // Wait until `write_batch` passed pre-write checks and chunk 1's write is in flight.
                    pause.wait_until_started();

                    // Pin chunk 0 (`Stay`, `Promote`, or `NoRoom`) before live truncation happens.
                    let reads = FetchRuns::default();
                    let (mut read_0, work_0) = cache
                        .start_planned_read(&file, 0..MIB, None, &reads)
                        .unwrap();
                    assert!(read_0.fetches().is_empty(), "mode {mode:?}: chunk 0 pinned");

                    // Inject external truncation right before chunk 1's `write_at` runs.
                    fixture.set_cache_size(owner_page);

                    // Let chunk 1's write land: it extends the file across zeroed chunk 0 to
                    // `owner_page + 2 * MIB`, still 1 trailing guard page short of `expected_len`.
                    pause.resume();
                    cache.wait_for_disk_writes();

                    assert_eq!(
                        fixture.cache_size(),
                        owner_page + 2 * MIB,
                        "mode {mode:?}: write to highest chunk cannot reach the trailing guard page"
                    );
                    assert!(owner_page + 2 * MIB < expected_len);
                    assert!(cache.tiers.disk().files.is_quarantined());
                    assert_eq!(
                        location(&cache, &file, 0),
                        None,
                        "mode {mode:?}: chunk 0 quarantined"
                    );
                    assert_eq!(
                        location(&cache, &file, 1),
                        None,
                        "mode {mode:?}: raced chunk 1 never published"
                    );
                    assert_eq!(
                        TruncationFixture::persisted_version_count(&cache),
                        0,
                        "mode {mode:?}: quarantine sweep synchronously flushed Free records"
                    );

                    // Pinned reader (`Stay`, `Promote`, or `NoRoom`) must reject the zeroed chunk 0.
                    let err = block_on(work_0.finish(&mut read_0, None)).expect_err(
                        "pinned reader must reject zeroed chunk after raced truncation",
                    );
                    assert!(
                        matches!(
                            err,
                            crate::io::error::Error::Io(ref io_err)
                                if io_err.kind() == std::io::ErrorKind::UnexpectedEof
                        ),
                        "mode {mode:?}: expected UnexpectedEof, got {err:?}"
                    );
                    assert_eq!(
                        location(&cache, &file, 0),
                        None,
                        "mode {mode:?}: never promoted zeroed chunk 0"
                    );
                    drop(_memory_pin);

                    let (out_0, fetches_0) = read_through(&cache, &file, &data, 0..MIB);
                    assert_eq!(fetches_0, [0..MIB], "mode {mode:?}: refetched from remote");
                    assert_eq!(out_0, data_0, "mode {mode:?}: returned true remote bytes");
                    cache.check_at_rest().unwrap();
                    TruncationFixture::close_for_restart(cache, abandon_on_restart);
                }

                // Restart (`drop` or `abandon_persistence`) never serves zeroed chunk 0.
                let (cache, policy) = fixture.open();
                assert!(
                    policy.queued(Tier::Disk).is_empty(),
                    "mode {mode:?}: restart never restores zeroed chunk 0"
                );
                let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
                let (out_0, fetches_0) = read_through(&cache, &file, &data, 0..MIB);
                assert_eq!(
                    fetches_0,
                    [0..MIB],
                    "mode {mode:?}: refetched after restart"
                );
                assert_eq!(
                    out_0, data_0,
                    "mode {mode:?}: exact remote bytes after restart"
                );
                cache.check_at_rest().unwrap();
            }
        }
    });
}

#[test]
fn a_direct_disk_admission_after_live_truncation_flushes_frees_before_external_restore_and_restart()
{
    crate::io::test_schedule::TestSchedule::check(|| {
        let owner_page = crate::cache::storage::disk::CacheFileOwner::PAGE;
        let expected_len = CacheFiles::expected_file_len(2);
        let data_a = vec![0x77u8; MIB as usize];
        let data_c = vec![0x33u8; MIB as usize];

        for &abandon_on_restart in TruncationFixture::RESTART_MODES {
            let fixture = TruncationFixture::new(2);

            // 1. Persist chunk 0 (`0x77`) and flush its log entry into the rebased log base.
            {
                let (cache, _policy) = fixture.open();
                let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
                let (out_a, _) = read_through(&cache, &file_a, &data_a, 0..MIB);
                assert_eq!(out_a, data_a);
                assert_eq!(disk_chunk(&cache, &file_a, 0), ChunkId::new(0));
            }

            {
                let (cache, _policy) = fixture.open();
                let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
                assert_eq!(disk_chunk(&cache, &file_a, 0), ChunkId::new(0));
                assert_eq!(TruncationFixture::persisted_version_count(&cache), 1);

                // 2. Truncate the live cache file to its owner page.
                fixture.set_cache_size(owner_page);

                // 3. Attempt an unrelated direct disk admission (`Admit::Disk`).
                let file_c = cache.resolve(b"c", Some("v1"), MIB).unwrap();
                let (out_c, _) = read_through(&cache, &file_c, &data_c, 0..MIB);
                assert_eq!(out_c, data_c);
                assert_eq!(location(&cache, &file_c, 0), None, "admission rejected");
                assert_eq!(
                    location(&cache, &file_a, 0),
                    None,
                    "chunk 0 immediately quarantined on direct admission"
                );
                assert!(cache.tiers.disk().files.is_quarantined());
                assert!(cache.tiers.disk().files.chunks().is_closed());
                assert_eq!(
                    TruncationFixture::persisted_version_count(&cache),
                    0,
                    "quarantine sweep synchronously flushed Free to cache.log before exit"
                );
                assert_eq!(
                    fixture.cache_size(),
                    owner_page,
                    "truncated file was never extended"
                );

                // 4. Externally restore the original file length.
                fixture.set_cache_size(expected_len);

                // 5. Restart immediately without another live disk read.
                TruncationFixture::close_for_restart(cache, abandon_on_restart);
            }

            let (cache, policy) = fixture.open();
            assert!(
                policy.queued(Tier::Disk).is_empty(),
                "flushed Free and missing guard prevented restoring zeroed chunk 0"
            );
            let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            assert_eq!(location(&cache, &file_a, 0), None);
            let (out_a, fetches_a) = read_through(&cache, &file_a, &data_a, 0..MIB);
            assert_eq!(fetches_a, [0..MIB], "refetched from remote after restart");
            assert_eq!(out_a, data_a, "never returned zeros after restart");
            cache.check_at_rest().unwrap();
        }
    });
}

#[test]
fn a_failed_quarantine_log_append_still_starts_cold_after_external_size_restore() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let owner_page = crate::cache::storage::disk::CacheFileOwner::PAGE;
        let expected_len = CacheFiles::expected_file_len(2);
        let data_a = vec![0x77u8; MIB as usize];
        let data_c = vec![0x33u8; MIB as usize];

        for truncated_len in [owner_page, expected_len - 1] {
            for &abandon_on_restart in TruncationFixture::RESTART_MODES {
                let fixture = TruncationFixture::new(2);

                // 1. Persist chunk 0 (`0x77`) into the rebased log base.
                {
                    let (cache, _policy) = fixture.open();
                    let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
                    let (out_a, _) = read_through(&cache, &file_a, &data_a, 0..MIB);
                    assert_eq!(out_a, data_a);
                    assert_eq!(disk_chunk(&cache, &file_a, 0), ChunkId::new(0));
                }

                {
                    let (cache, _policy) = fixture.open();
                    let log_before = fixture.file_system.read(Path::new("cache.log")).unwrap();
                    let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
                    assert_eq!(disk_chunk(&cache, &file_a, 0), ChunkId::new(0));

                    // 2. Break log appends with a read-only FD so quarantine's `log.flush()` fails.
                    cache
                        .tiers
                        .disk()
                        .files
                        .log()
                        .unwrap()
                        .fail_appends_with_read_only_fd();

                    // 3. Truncate the live cache file (either to `owner_page` or by 1 byte).
                    fixture.set_cache_size(truncated_len);

                    // 4. Trigger quarantine and verify the log file remained byte-for-byte
                    // unchanged because the append failed.
                    let file_c = cache.resolve(b"c", Some("v1"), MIB).unwrap();
                    let (out_c, _) = read_through(&cache, &file_c, &data_c, 0..MIB);
                    assert_eq!(out_c, data_c);
                    assert!(cache.tiers.disk().files.is_quarantined());
                    assert_eq!(location(&cache, &file_a, 0), None);
                    assert_eq!(
                        fixture.file_system.read(Path::new("cache.log")).unwrap(),
                        log_before,
                        "failed append left the persistence log unchanged"
                    );

                    // 5. Externally zero-extend the cache file back to `expected_len` and verify
                    // monotonic truncation latching + cold restart in both restart modes.
                    fixture.set_cache_size(expected_len);
                    assert!(
                        !cache.tiers.disk().files.verify_all_intact(),
                        "truncation observation stays latched after external size restore"
                    );
                    TruncationFixture::close_for_restart(cache, abandon_on_restart);
                }

                let (cache, policy) = fixture.open();
                assert!(
                    policy.queued(Tier::Disk).is_empty(),
                    "missing trailing guard stamp forced a cold restart (truncated_len={truncated_len}, abandon={abandon_on_restart})"
                );
                let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
                assert_eq!(location(&cache, &file_a, 0), None);
                let (out_a, fetches_a) = read_through(&cache, &file_a, &data_a, 0..MIB);
                assert_eq!(fetches_a, [0..MIB], "refetched from remote after restart");
                assert_eq!(
                    out_a, data_a,
                    "returned exact 0x77 remote bytes, never 0x00"
                );
                cache.check_at_rest().unwrap();
            }
        }
    });
}

#[test]
fn an_unobserved_truncation_and_restore_before_live_read_never_serves_or_promotes_zeros() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let owner_page = crate::cache::storage::disk::CacheFileOwner::PAGE;
        let expected_len = CacheFiles::expected_file_len(2);
        let data_a = vec![0x77u8; MIB as usize];
        let data_b = vec![0x55u8; MIB as usize];

        for mode in DiskReadMode::ALL {
            for truncated_len in [owner_page, expected_len - 1] {
                let fixture = TruncationFixture::new(2);
                let (cache, policy) = fixture.open();

                // 1. Cache a 1 MiB block filled with `0x77` on disk.
                let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
                let (out_a, _) = read_through(&cache, &file_a, &data_a, 0..MIB);
                assert_eq!(out_a, data_a);
                assert_eq!(disk_chunk(&cache, &file_a, 0), ChunkId::new(0));
                cache
                    .tiers
                    .disk()
                    .files
                    .log()
                    .unwrap()
                    .changes()
                    .flush()
                    .unwrap();
                assert_eq!(TruncationFixture::persisted_version_count(&cache), 1);

                let _memory_pin =
                    TruncationFixture::prepare_read_mode(&cache, &policy, mode, &data_b);

                // 2. Truncate the file and immediately restore its original length before any
                // other cache operation observes the shortened length.
                fixture.set_cache_size(truncated_len);
                fixture.set_cache_size(expected_len);

                // 3. A live read of block 0 must detect the destroyed guard stamp, quarantine
                // the disk tier, flush Free to the log, and fail so the caller refetches remote.
                let err = block_on(cache.read(&file_a, 0..MIB, None, &FetchRuns::default()))
                    .expect_err("live read must reject zero-extended file after truncation");
                assert!(
                    matches!(
                        err,
                        crate::io::error::Error::Io(ref io_err)
                            if io_err.kind() == std::io::ErrorKind::UnexpectedEof
                    ),
                    "mode {mode:?}: expected UnexpectedEof, got {err:?}"
                );
                assert!(cache.tiers.disk().files.is_quarantined());
                assert_eq!(
                    location(&cache, &file_a, 0),
                    None,
                    "mode {mode:?}: never promoted zeroed bytes into memory"
                );
                assert_eq!(
                    TruncationFixture::persisted_version_count(&cache),
                    0,
                    "mode {mode:?}: quarantine sweep synchronously flushed Free to cache.log"
                );
                drop(_memory_pin);

                let (out_a, fetches_a) = read_through(&cache, &file_a, &data_a, 0..MIB);
                assert_eq!(fetches_a, [0..MIB], "mode {mode:?}: refetched from remote");
                assert_eq!(
                    out_a, data_a,
                    "mode {mode:?}: returned exact 0x77 bytes, never zeros"
                );
                cache.check_at_rest().unwrap();
            }
        }
    });
}

#[test]
fn no_room_promotion_fallback_quarantines_truncation_injected_on_disk_read_start() {
    struct OnDiskReadStart<F>(Mutex<Option<F>>);

    impl<F: FnOnce() + Send> ReadPolicy for OnDiskReadStart<F> {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            FetchRuns::default().plan(read)
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            if matches!(
                (event.io(), event.phase()),
                (Io::DiskRead { .. }, IoPhase::Started)
            ) && let Some(inject) = self.0.lock().unwrap().take()
            {
                inject();
            }
        }
    }

    crate::io::test_schedule::TestSchedule::check(|| {
        let owner_page = crate::cache::storage::disk::CacheFileOwner::PAGE;
        let expected_len = CacheFiles::expected_file_len(2);
        let data_a = vec![0x77u8; MIB as usize];
        let data_b = vec![0x55u8; MIB as usize];

        for restore_size in [false, true] {
            let fixture = TruncationFixture::new(2);
            let (cache, policy) = fixture.open();

            let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            let (out_a, _) = read_through(&cache, &file_a, &data_a, 0..MIB);
            assert_eq!(out_a, data_a);
            assert_eq!(disk_chunk(&cache, &file_a, 0), ChunkId::new(0));
            cache
                .tiers
                .disk()
                .files
                .log()
                .unwrap()
                .changes()
                .flush()
                .unwrap();
            assert_eq!(TruncationFixture::persisted_version_count(&cache), 1);

            let memory_pin = TruncationFixture::prepare_read_mode(
                &cache,
                &policy,
                DiskReadMode::NoRoom,
                &data_b,
            );
            assert!(memory_pin.is_some());

            // `promote` fails to allocate memory and returns `Promotion::NoRoom(on_disk)`. Its
            // fallback then fires `Io::DiskRead` `Started`, where we inject either a short
            // truncation (`Err` branch) or a truncate+zero-extend (`Ok(())` post-read guard check
            // branch).
            let fs = fixture.file_system.clone();
            let triggered = Arc::new(crate::io::sync::atomic::AtomicBool::new(false));
            let triggered_in_hook = Arc::clone(&triggered);
            let reads = OnDiskReadStart(Mutex::new(Some(move || {
                triggered_in_hook.store(true, crate::io::sync::atomic::Ordering::SeqCst);
                let file = fs.open_existing(Path::new("cache"), true).unwrap();
                file.set_size(owner_page).unwrap();
                if restore_size {
                    file.set_size(expected_len).unwrap();
                }
            })));

            let err = block_on(cache.read(&file_a, 0..MIB, None, &reads))
                .expect_err("NoRoom fallback must reject truncated or zero-extended read");
            assert!(
                triggered.load(crate::io::sync::atomic::Ordering::SeqCst),
                "NoRoom fallback disk read hook must fire (restore_size={restore_size})"
            );
            assert!(
                matches!(
                    err,
                    crate::io::error::Error::Io(ref io_err)
                        if io_err.kind() == std::io::ErrorKind::UnexpectedEof
                ),
                "restore_size={restore_size}: expected UnexpectedEof, got {err:?}"
            );
            assert!(cache.tiers.disk().files.is_quarantined());
            assert_eq!(location(&cache, &file_a, 0), None);
            assert_eq!(
                TruncationFixture::persisted_version_count(&cache),
                0,
                "restore_size={restore_size}: NoRoom fallback flushed Free to cache.log"
            );
            drop(memory_pin);

            let (out_a, fetches_a) = read_through(&cache, &file_a, &data_a, 0..MIB);
            assert_eq!(fetches_a, [0..MIB]);
            assert_eq!(out_a, data_a);
            cache.check_at_rest().unwrap();
        }
    });
}

#[test]
fn online_log_compaction_bounds_log_and_recovers_warm_across_restarts() {
    use std::num::NonZeroU64;

    const OBJECTS: usize = 72;
    const MAX_LOG_BYTES: u64 = 4096;
    let payloads: Vec<Vec<u8>> = (0..OBJECTS)
        .map(|i| {
            let mut bytes = vec![((i * 17 + 3) % 251) as u8; MIB as usize];
            bytes[0..8].copy_from_slice(&(i as u64).to_le_bytes());
            bytes
        })
        .collect();
    let names: Vec<String> = (0..OBJECTS)
        .map(|i| {
            format!(
                "compaction/churn/partition-0000/segment-{i:04}-padding-to-exercise-log-growth.parquet"
            )
        })
        .collect();

    crate::io::test_schedule::TestSchedule::check(move || {
        for &abandon_on_restart in TruncationFixture::RESTART_MODES {
            let file_system = FileSystem::default();
            let open = || {
                let file = DiskFile::new("cache".into(), 4 * MIB);
                let disk = CacheFiles::open(
                    &file_system,
                    &[file],
                    Some(Path::new("cache.log")),
                    NonZeroU32::new(8).unwrap(),
                    true,
                )
                .unwrap()
                .with_max_log_bytes(NonZeroU64::new(MAX_LOG_BYTES).unwrap())
                .keeping_free(0);
                let policy = Arc::new(TestPolicy::new());
                policy.set_admit(Admit::Disk);
                let cache = ObjectCache::new(
                    NonZeroU32::new(2).unwrap(),
                    disk,
                    Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
                )
                .unwrap();
                (cache, policy)
            };

            let (cache, _policy) = open();
            let initial_base = file_system.read(Path::new("cache.log")).unwrap().len() as u64;
            let mut prev_len = initial_base;
            let mut max_len = initial_base;
            let mut compactions = 0usize;

            for i in 0..OBJECTS {
                let file = cache.resolve(names[i].as_bytes(), Some("v1"), MIB).unwrap();
                let (out, fetches) = read_through(&cache, &file, &payloads[i], 0..MIB);
                assert_eq!(fetches, [0..MIB]);
                assert_eq!(out, payloads[i]);

                let len = file_system.read(Path::new("cache.log")).unwrap().len() as u64;
                if len < prev_len {
                    compactions += 1;
                }
                max_len = max_len.max(len);
                prev_len = len;
            }

            assert!(
                compactions >= 2,
                "expected multiple online compactions, saw {compactions}"
            );
            let final_base = cache
                .tiers
                .disk()
                .files
                .log()
                .unwrap()
                .replay()
                .expect("live log replays after online compaction");
            // With 4 disk chunks, base_bytes is ~800 bytes and max_log_bytes is 4096.
            assert!(
                max_len <= MAX_LOG_BYTES + 2048,
                "log size {max_len} exceeded bound near base_bytes + {MAX_LOG_BYTES}"
            );
            let persisted_before_close: Vec<usize> = final_base
                .versions()
                .iter()
                .map(|v| {
                    names
                        .iter()
                        .position(|name| name.as_bytes() == v.path())
                        .expect("replayed path is one we wrote")
                })
                .collect();
            if abandon_on_restart {
                assert!(
                    persisted_before_close.len() >= 3,
                    "at least 3 of 4 resident disk blocks persisted before kill, got {}",
                    persisted_before_close.len()
                );
            } else {
                assert!(
                    persisted_before_close.len() >= 3,
                    "resident disk blocks persisted before clean drop"
                );
            }
            cache.check_at_rest().unwrap();
            TruncationFixture::close_for_restart(cache, abandon_on_restart);

            let (restarted, _policy) = open();
            let expected_warm: Vec<usize> = if abandon_on_restart {
                persisted_before_close
            } else {
                (OBJECTS - 4..OBJECTS).collect()
            };
            for idx in expected_warm {
                let file = restarted
                    .resolve(names[idx].as_bytes(), Some("v1"), MIB)
                    .unwrap();
                let (out, fetches) = read_through(&restarted, &file, &payloads[idx], 0..MIB);
                assert!(
                    fetches.is_empty(),
                    "abandon={abandon_on_restart}: object {idx} must recover warm with 0 fetches"
                );
                assert_eq!(out, payloads[idx]);
            }
            restarted.check_at_rest().unwrap();
        }
    });
}

#[test]
fn pre_compaction_memory_only_version_never_poisons_compacted_log() {
    use std::num::NonZeroU64;

    let mem_data = vec![0xA5u8; MIB as usize];
    let stale_data = vec![0x5Au8; MIB as usize];
    let evictor_data = vec![0x33u8; MIB as usize];
    let churn_data = vec![0xC3u8; MIB as usize];
    let sentinel_data = vec![0x99u8; MIB as usize];

    crate::io::test_schedule::TestSchedule::check(move || {
        for &abandon_on_restart in TruncationFixture::RESTART_MODES {
            let file_system = FileSystem::default();
            let open = || {
                let file = DiskFile::new("cache".into(), 4 * MIB);
                let disk = CacheFiles::open(
                    &file_system,
                    &[file],
                    Some(Path::new("cache.log")),
                    NonZeroU32::new(8).unwrap(),
                    true,
                )
                .unwrap()
                .with_max_log_bytes(NonZeroU64::new(1024).unwrap())
                .keeping_free(0);
                let policy = Arc::new(TestPolicy::new());
                let cache = ObjectCache::new(
                    NonZeroU32::new(2).unwrap(),
                    disk,
                    Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
                )
                .unwrap();
                (cache, policy)
            };

            let (cache, policy) = open();

            // 1. Cache `mem-only` in MemoryPool (0 disk blocks) and resolve a second handle
            // (`stale-landed`) before compaction runs.
            policy.set_admit(Admit::Memory);
            policy.set_victim_action(VictimAction::ToDisk);
            let mem_only_old = cache.resolve(b"mem-only", Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &mem_only_old, &mem_data, 0..MIB);
            assert_eq!(out, mem_data);
            assert!(matches!(
                location(&cache, &mem_only_old, 0),
                Some(Location::Memory(_))
            ));
            let stale_landed = cache.resolve(b"stale-landed", Some("v1"), MIB).unwrap();

            // 2. Churn disk-admitted objects until online compaction runs while `mem-only` stays
            // in MemoryPool with 0 disk blocks.
            policy.set_admit(Admit::Disk);
            let log = cache.tiers.disk().files.log().unwrap();
            let mut step = 0usize;
            while log.knows_version(mem_only_old.version().id()) {
                let name = format!(
                    "churn/disk-only-{step:04}-padding-to-trigger-compaction-quickly.parquet"
                );
                let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
                let (out, _) = read_through(&cache, &f, &churn_data, 0..MIB);
                assert_eq!(out, churn_data);
                step += 1;
                assert!(step < 64, "compaction must fire within 64 disk writes");
            }
            assert!(!log.knows_version(mem_only_old.version().id()));
            assert!(!log.knows_version(stale_landed.version().id()));
            let compacted_next_id = log.replay().unwrap().next_id();

            // 3a. Evict `mem-only`'s pre-compaction memory chunk via `VictimAction::ToDisk`:
            // DiskWriter must drop it cleanly instead of logging an unlogged pre-compaction id.
            policy.set_admit(Admit::Memory);
            policy.set_victim_action(VictimAction::ToDisk);
            for i in 0..2 {
                let name = format!("mem-evictor-{i}");
                let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
                let (out, _) = read_through(&cache, &f, &evictor_data, 0..MIB);
                assert_eq!(out, evictor_data);
            }
            assert_eq!(
                location(&cache, &mem_only_old, 0),
                None,
                "pre-compaction memory victim must be dropped, never written to disk"
            );

            // 3b. A pre-compaction DiskMove::Landed must serve bytes via `leave_uncached` without
            // writing to disk or poisoning the log.
            policy.set_admit(Admit::Disk);
            let (out, _) = read_through(&cache, &stale_landed, &stale_data, 0..MIB);
            assert_eq!(out, stale_data);
            assert_eq!(location(&cache, &stale_landed, 0), None);
            assert!(log.replay().is_some(), "log still replays cleanly");

            // 3c. Re-resolve `mem-only`: must get a fresh id >= compacted.next_id() and spill to disk.
            let mem_only_fresh = cache.resolve(b"mem-only", Some("v1"), MIB).unwrap();
            assert!(
                mem_only_fresh.version().id().get() >= compacted_next_id,
                "retired path must get a fresh id >= {compacted_next_id}"
            );
            let (out, fetches) = read_through(&cache, &mem_only_fresh, &mem_data, 0..MIB);
            assert_eq!(fetches, [0..MIB]);
            assert_eq!(out, mem_data);
            assert!(matches!(
                location(&cache, &mem_only_fresh, 0),
                Some(Location::Disk(_))
            ));

            // Write one more object to another disk chunk so `mem-only`'s Add is flushed even on kill.
            let sentinel = cache.resolve(b"sentinel", Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &sentinel, &sentinel_data, 0..MIB);
            assert_eq!(out, sentinel_data);

            assert!(log.replay().is_some());
            cache.check_at_rest().unwrap();
            TruncationFixture::close_for_restart(cache, abandon_on_restart);

            // 4. Restart and verify `mem-only` recovers warm with 0 fetches!
            let (restarted, _policy) = open();
            let mem_only_after = restarted.resolve(b"mem-only", Some("v1"), MIB).unwrap();
            let (out, fetches) = read_through(&restarted, &mem_only_after, &mem_data, 0..MIB);
            assert!(
                fetches.is_empty(),
                "abandon={abandon_on_restart}: mem-only must recover warm with 0 fetches"
            );
            assert_eq!(out, mem_data);
            restarted.check_at_rest().unwrap();
        }
    });
}

#[test]
fn replaced_version_disk_chunk_evicted_after_compaction_keeps_log_replayable() {
    use std::num::NonZeroU64;

    let v1_data = vec![0x11u8; MIB as usize];
    let v2_data = vec![0x22u8; MIB as usize];
    let churn_data = vec![0x44u8; MIB as usize];
    let final_data = vec![0x88u8; MIB as usize];

    crate::io::test_schedule::TestSchedule::check(move || {
        let file_system = FileSystem::default();
        let open = || {
            // 16 disk chunks so compaction fires before `v1_chunk` is evicted.
            let file = DiskFile::new("cache".into(), 16 * MIB);
            let disk = CacheFiles::open(
                &file_system,
                &[file],
                Some(Path::new("cache.log")),
                NonZeroU32::new(8).unwrap(),
                true,
            )
            .unwrap()
            .with_max_log_bytes(NonZeroU64::new(512).unwrap())
            .keeping_free(0);
            let policy = Arc::new(TestPolicy::new());
            policy.set_admit(Admit::Disk);
            let cache = ObjectCache::new(
                NonZeroU32::new(2).unwrap(),
                disk,
                Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
            )
            .unwrap();
            (cache, policy)
        };

        let (cache, policy) = open();
        // 1. Put `target@v1` on disk chunk 0.
        let v1 = cache.resolve(b"target", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &v1, &v1_data, 0..MIB);
        assert_eq!(out, v1_data);
        let v1_chunk = disk_chunk(&cache, &v1, 0);

        // 2. Replace `target` with `v2` (cached only in memory so `v1` stays on disk chunk 0).
        policy.set_admit(Admit::Memory);
        let v2 = cache.resolve(b"target", Some("v2"), MIB).unwrap();
        let (out, _) = read_through(&cache, &v2, &v2_data, 0..MIB);
        assert_eq!(out, v2_data);

        // 3. Write enough distinct objects to trigger online compaction while `v1_chunk` is still
        // published on disk.
        policy.set_admit(Admit::Disk);
        let log = cache.tiers.disk().files.log().unwrap();
        let mut step = 0usize;
        while log.knows_version(v1.version().id()) {
            let name = format!(
                "replace-churn-{step:04}-padding-to-trigger-online-compaction-before-eviction.parquet"
            );
            let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &f, &churn_data, 0..MIB);
            assert_eq!(out, churn_data);
            step += 1;
            assert!(step < 14, "compaction must fire before disk fills");
        }
        // `v1` was omitted from the compacted base even though `v1_chunk` is still published!
        assert_eq!(location(&cache, &v1, 0), Some(Location::Disk(v1_chunk)));
        assert!(cache.tiers.evict_from_disk(v1_chunk));

        // Now write a fresh object into disk, forcing `flush()` of any pending entries.
        let fresh = cache.resolve(b"after-evict", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &fresh, &final_data, 0..MIB);
        assert_eq!(out, final_data);
        assert!(log.replay().is_some(), "log must remain replayable");
        cache.check_at_rest().unwrap();
        drop(cache);

        let (restarted, _policy) = open();
        let fresh = restarted.resolve(b"after-evict", Some("v1"), MIB).unwrap();
        let (out, fetches) = read_through(&restarted, &fresh, &final_data, 0..MIB);
        assert!(fetches.is_empty(), "restarted cache serves warm");
        assert_eq!(out, final_data);
    });
}

#[test]
fn online_compaction_failure_closes_disk_writes_gracefully() {
    use std::num::NonZeroU64;

    let initial_data = vec![0x61u8; MIB as usize];
    let churn_data = vec![0x62u8; MIB as usize];
    let post_fail_data = vec![0x63u8; MIB as usize];

    crate::io::test_schedule::TestSchedule::check(move || {
        let file_system = FileSystem::default();
        let open = || {
            let file = DiskFile::new("cache".into(), 4 * MIB);
            let disk = CacheFiles::open(
                &file_system,
                &[file],
                Some(Path::new("cache.log")),
                NonZeroU32::new(8).unwrap(),
                true,
            )
            .unwrap()
            .with_max_log_bytes(NonZeroU64::new(512).unwrap())
            .keeping_free(0);
            let policy = Arc::new(TestPolicy::new());
            policy.set_admit(Admit::Disk);
            let cache = ObjectCache::new(
                NonZeroU32::new(2).unwrap(),
                disk,
                Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
            )
            .unwrap();
            (cache, policy)
        };

        let (cache, policy) = open();
        let kept_file = cache.resolve(b"kept-on-disk", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &kept_file, &initial_data, 0..MIB);
        assert_eq!(out, initial_data);

        // Inject ENOSPC on `cache.log.tmp` so the first online compaction fails.
        file_system.fail_writes_to(Path::new("cache.log.tmp"));
        let mut step = 0usize;
        while !cache.tiers.disk().files.chunks().is_closed() {
            let name = format!("fail-churn-{step:04}-padding-to-hit-cap.parquet");
            let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &f, &churn_data, 0..MIB);
            assert_eq!(out, churn_data);
            step += 1;
            assert!(step < 64, "compaction failure must close disk writes");
        }

        // Disk writes are closed per Decision 12, but reads of disk, memory, and remote still work!
        assert!(cache.tiers.disk().files.chunks().is_closed());
        policy.set_admit(Admit::Memory);
        let after = cache
            .resolve(b"memory-still-works", Some("v1"), MIB)
            .unwrap();
        let (out, _) = read_through(&cache, &after, &post_fail_data, 0..MIB);
        assert_eq!(out, post_fail_data);
        let (out, fetches) = read_through(&cache, &after, &post_fail_data, 0..MIB);
        assert!(fetches.is_empty(), "memory tier keeps serving hits");
        assert_eq!(out, post_fail_data);

        // The untouched pre-failure log still replays cleanly.
        assert!(cache.tiers.disk().files.log().unwrap().replay().is_some());
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn consecutive_failed_data_writes_still_trigger_online_compaction() {
    use std::num::NonZeroU64;

    let block_data = vec![0x64u8; MIB as usize];
    crate::io::test_schedule::TestSchedule::check(move || {
        let file_system = FileSystem::default();
        let file = DiskFile::new("cache".into(), 4 * MIB);
        let disk = CacheFiles::open(
            &file_system,
            &[file],
            Some(Path::new("cache.log")),
            NonZeroU32::new(8).unwrap(),
            true,
        )
        .unwrap()
        .with_max_log_bytes(NonZeroU64::new(512).unwrap())
        .keeping_free(0);
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Disk);
        let cache = ObjectCache::new(
            NonZeroU32::new(2).unwrap(),
            disk,
            Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
        )
        .unwrap();

        file_system.fail_data_writes_to(Path::new("cache"));
        for step in 0..64usize {
            let name = format!("data-write-fail-{step:04}-padding-for-log-growth.parquet");
            let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &f, &block_data, 0..MIB);
            assert_eq!(out, block_data);
            cache.wait_for_disk_writes();
        }

        let log_len = file_system.read(Path::new("cache.log")).unwrap().len();
        assert!(
            log_len < 1024,
            "expected online compaction across failed data writes, got {log_len} bytes"
        );
        assert!(cache.tiers.disk().files.log().unwrap().replay().is_some());
    });
}

#[test]
fn disk_reads_check_only_serving_drive_until_corrupt_drive_triggers_global_quarantine() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let fixture = TruncationFixture::new(1);
        let expected_len = CacheFiles::expected_file_len(1);
        let (cache, policy) = fixture.open_drives(&["drive_a", "drive_b"]);
        policy.set_disk_hit(DiskHit::Stay);

        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"striped", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(disk_chunk(&cache, &file, 0), ChunkId::new(0));
        assert_eq!(disk_chunk(&cache, &file, 1), ChunkId::new(1));
        cache
            .tiers
            .disk()
            .files
            .log()
            .unwrap()
            .changes()
            .flush()
            .unwrap();

        // Corrupt only drive_b's trailing guard stamp via 1-byte truncation + zero-extension.
        let drive_b = fixture
            .file_system
            .open_existing(Path::new("drive_b"), true)
            .unwrap();
        drive_b.set_size(expected_len - 1).unwrap();
        drive_b.set_size(expected_len).unwrap();

        // Reading chunk 0 on drive_a inspects only drive_a's guard stamp and succeeds from disk.
        let (out_0, fetches_0) = read_through(&cache, &file, &data, 0..MIB);
        assert!(fetches_0.is_empty());
        assert_eq!(out_0, data[..MIB as usize]);
        assert!(!cache.tiers.disk().files.is_quarantined());

        // Reading chunk 1 on drive_b detects drive_b's missing guard stamp and quarantines globally.
        assert!(block_on(cache.read(&file, MIB..2 * MIB, None, &FetchRuns::default())).is_err());
        assert!(cache.tiers.disk().files.is_quarantined());
        assert_eq!(location(&cache, &file, 0), None);
        assert_eq!(location(&cache, &file, 1), None);
        assert_eq!(TruncationFixture::persisted_version_count(&cache), 0);
        cache.check_at_rest().unwrap();
    });
}
