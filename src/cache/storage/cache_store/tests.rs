use crate::io::sync::{Arc, Mutex};

use std::path::Path;

use shuttle::future::block_on;

use super::locate::HeldBlock;
use super::test_policy::{Heard, RacesInFlight, TestPolicy};
use super::*;
use crate::cache::policy::{
    Admit, BlockRead, BlockSource, ClockPolicy, DiskHit, FetchRuns, FixedPlacementPolicy, IoEvent,
    LocatedRead, MemoryVictim, PlannedGet, ReadPlan, Tier, TierSizes, VictimAction,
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
    cache.wait_for_disk_writes();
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
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 0);
        assert!(location(&cache, &file, 9).is_some());
        let (out, _) = read_through(&cache, &file, &data, 0..size);
        assert_eq!(out, data, "every read right, wherever its blocks were");
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_remote_read_fetches_whole_blocks_and_then_hits() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, policy) = cache(4, 4);
        let data = file_bytes(3 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 3 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..2 * MIB);
        let in_memory = memory_chunk(&cache, &file, 0);
        assert!(
            cache
                .tiers
                .disk()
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, _policy) = cache(4, 4);
        let size = 2 * MIB + 5000;
        let data = file_bytes(size);
        let file = cache.resolve(b"a", Some("v1"), size).unwrap();
        read_through(&cache, &file, &data, 0..size);
        for index in 0..3 {
            let chunk = memory_chunk(&cache, &file, index);
            assert!(cache.tiers.disk().enqueue(chunk, key(&file, index)));
            cache.wait_for_disk_writes();
            disk_chunk(&cache, &file, index);
        }
        assert_eq!(cache.tiers.memory.free_count(), 4);
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 1);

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
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, policy) = cache(1, 1);
        policy.set_victim_action(VictimAction::Drop);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(location(&cache, &file, 0), None);
        memory_chunk(&cache, &file, 1);
        assert_eq!(
            cache.tiers.disk().files.free_chunk_count(),
            1,
            "nothing written"
        );
    });
}

#[test]
fn a_full_disk_drops_its_victims_to_take_memorys() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
            .read_chunk_handle(on_disk, key(&file, 0))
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 1);
    });
}

#[test]
fn a_promoted_block_moves_to_memory() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
            cache.tiers.disk().files.free_chunk_count(),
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
fn a_destination_closed_before_index_insertion_leaves_no_entry() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, policy) = cache(1, 1);
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        let reader = cache
            .tiers
            .memory
            .allocate()
            .unwrap()
            .publish(key(&file, 0));
        assert!(cache.tiers.evict_from_memory(reader.chunk()));
        cache.tiers.publish_memory(&reader, None);
        assert_eq!(location(&cache, &file, 0), None);
        assert!(policy.queued(Tier::Memory).is_empty());
        drop(reader);
        cache.check_at_rest().unwrap();
    });
}

#[cfg(all(unix, feature = "object-store"))]
#[test]
fn retirement_during_a_disk_write_prevents_publication_and_log_add() {
    use futures_util::FutureExt;

    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, policy) = cache(1, 1);
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        let files = &cache.tiers.disk().files;
        let chunk = ChunkId::new(0);

        // Pause the I/O worker on a read so the data write waits behind it.
        let pause = files.pausing_next_read();
        let mut read = std::pin::pin!(files.read_whole_chunk(chunk));
        assert!(read.as_mut().now_or_never().is_none());
        pause.wait_until_started();
        let mut pages = ReadOutput::new_zeroed_padding(0..64).unwrap();
        pages.copy_in(0, &[42; 64]);
        let landed = disk_writer::LandedBlock::new(key(&file, 0), pages, None).unwrap();
        let mut write = std::pin::pin!(
            cache
                .tiers
                .write_disk_batch(vec![disk_writer::PendingWrite::Landed(landed)])
        );
        assert!(write.as_mut().now_or_never().is_none());
        assert!(files.log_knows_version(file.version().id()));
        cache.forget_path(b"a", PathRetirement::All);
        assert!(!files.log_knows_version(file.version().id()));
        pause.resume();
        block_on(read).unwrap();
        block_on(write);

        assert_eq!(location(&cache, &file, 0), None);
        assert!(!files.is_chunk_published(chunk));
        assert!(policy.queued(Tier::Disk).is_empty());
        files.flush_log();
        assert!(files.replay_log().unwrap().versions().is_empty());
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_lost_promotion_serves_its_private_copy_until_the_reader_drops() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, policy) = cache(1, 1);
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        policy.set_admit(Admit::Disk);
        read_through(&cache, &file, &[42; 64], 0..64);
        let plan = super::super::index::ReadPlan::new(&cache.tiers.blocks, file.version(), 0..64);
        let chunk = disk_chunk(&cache, &file, 0);
        let source = cache
            .tiers
            .disk()
            .files
            .read_chunk_handle(chunk, key(&file, 0))
            .unwrap();
        assert!(cache.tiers.evict_from_disk(chunk));

        let promoted =
            block_on(cache.promote(source, &plan.into_blocks()[0], &FetchRuns::default())).unwrap();
        let eviction::Promotion::InMemory(reader) = promoted else {
            panic!("the free memory chunk must hold the private copy");
        };
        assert_eq!(&reader.bytes()[..64], &[42; 64]);
        assert_eq!(location(&cache, &file, 0), None);
        assert!(policy.queued(Tier::Memory).is_empty());
        assert!(cache.tiers.memory.allocate().is_none());
        drop(reader);
        assert_eq!(cache.tiers.memory.free_count(), 1);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_promotion_with_no_room_reads_from_disk() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
            .read_chunk_handle(on_disk, key(&file, 0))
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
fn a_failed_batch_evicts_even_the_victim_that_found_no_disk_chunk() {
    for fail_log in [false, true] {
        crate::io::test_schedule::TestSchedule::once(move || {
            let fixture = TruncationFixture::new(1);
            let (cache, policy) = fixture
                .try_open(&["cache"], 2, None, Admit::Memory)
                .unwrap();
            let a = cache.resolve(b"a", Some("v1"), 64).unwrap();
            let b = cache.resolve(b"b", Some("v1"), 64).unwrap();
            for file in [&a, &b] {
                read_through(&cache, file, &[42; 64], 0..64);
            }
            // The first write holds the only disk chunk. The second must wait for its outcome.
            let victims = policy.pick_memory_victims(2);
            assert_eq!(victims.len(), 2);
            let batch = victims
                .into_iter()
                .zip([&a, &b])
                .map(|(victim, file)| {
                    disk_writer::PendingWrite::Victim(publication::Victim::new(
                        &cache.tiers,
                        victim.chunk(),
                        key(file, 0),
                    ))
                })
                .collect();
            let files = &cache.tiers.disk().files;
            if fail_log {
                // Latch a log failure without closing the disk. The batch must see it at flush.
                files.inject_log_failure();
            } else {
                fixture.file_system.fail_data_writes_to(Path::new("cache"));
            }
            block_on(cache.tiers.write_disk_batch(batch));

            assert_eq!(files.is_closed(), fail_log);
            assert!(policy.queued(Tier::Memory).is_empty());
            assert_eq!(cache.tiers.memory.free_count(), 2);
            assert_eq!(location(&cache, &a, 0), None);
            assert_eq!(location(&cache, &b, 0), None);
            cache.check_at_rest().unwrap();
        });
    }
}

#[test]
fn a_free_chunk_has_no_block_to_move_or_evict() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, _policy) = cache(1, 1);
        let free = ChunkId::new(0);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        assert!(cache.tiers.disk().enqueue(free, key(&file, 0)));
        cache.wait_for_disk_writes();
        assert!(!cache.tiers.evict_from_memory(free));
        assert!(!cache.tiers.evict_from_disk(free));
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 1);
    });
}

#[test]
fn a_block_evicted_from_disk_reads_as_remote_and_its_chunk_goes_free() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 1);
        let (out, fetches) = read_through(&cache, &file, &data, 0..MIB);
        assert_eq!(fetches, [0..MIB]);
        assert_eq!(out, data);
    });
}

#[test]
fn a_new_version_reads_none_of_the_old_ones_blocks() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
fn wait_until_at_rest_allows_a_fetch_to_finish() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let cache = ObjectCache::new(NonZeroU32::MIN, None, Arc::new(TestPolicy::new())).unwrap();
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let claim = cache.in_flight.claim(key(&file, 0), Admit::Memory).unwrap();
        let error = cache.wait_until_at_rest(Duration::ZERO).unwrap_err();
        assert_eq!(error, AtRestError::BlockInFlight);
        assert!(error.is_transient());

        let worker = crate::io::sync::thread::spawn(move || drop(claim));
        assert_eq!(cache.wait_until_at_rest(Duration::from_secs(5)), Ok(vec![]));
        worker.join().unwrap();
    });
}

#[test]
fn the_check_at_rest_finds_held_free_and_unnamed_chunks() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, _policy) = cache(2, 1);
        let data = file_bytes(MIB);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);
        assert_eq!(cache.check_at_rest(), Ok(vec![(Tier::Memory, chunk)]));

        let reader = cache.tiers.memory.read(chunk, key(&file, 0)).unwrap();
        let held = cache.check_at_rest().unwrap_err();
        assert_eq!(
            held,
            AtRestError::ChunkHeld {
                tier: Tier::Memory,
                chunk
            }
        );
        assert!(held.is_transient());
        assert_eq!(cache.wait_until_at_rest(Duration::ZERO), Err(held));
        // Evicted, and its entry not yet dropped.
        assert!(reader.unpublish());
        drop(reader);
        let named = cache.check_at_rest().unwrap_err();
        assert!(named.to_string().contains("which holds None"), "{named}");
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
        assert!(!unnamed.is_transient());
        assert!(
            unnamed.to_string().contains("which no entry names"),
            "{unnamed}"
        );
    });
}

#[test]
fn chunk_invariant_mapping_is_non_transient_and_cancelled_read_buffer_release_quiesces() {
    use crate::cache::storage::chunks::ChunkAtRestError;
    use std::num::NonZeroU32;

    crate::io::test_schedule::TestSchedule::once(|| {
        let held = AtRestError::from_chunk(Tier::Memory, ChunkAtRestError::Held(ChunkId::new(0)));
        assert!(held.is_transient());
        let releasing =
            AtRestError::from_chunk(Tier::Disk, ChunkAtRestError::Releasing(ChunkId::new(1)));
        assert!(releasing.is_transient());
        let corrupt = AtRestError::from_chunk(
            Tier::Memory,
            ChunkAtRestError::Invariant("corrupt slot".to_owned()),
        );
        assert!(
            !corrupt.is_transient(),
            "ChunkAtRestError::Invariant must never map to a transient AtRestError"
        );
    });

    // Cancelled promotion's lent `AlignedBuf` dropping on a background worker thread concurrently
    // with `yield_until_at_rest` must never trigger a false `AtRestError::Invariant`.
    crate::io::test_schedule::TestSchedule::iterations(256, || {
        let (cache, _policy) = cache(1, 1);
        let writer = cache.tiers.memory.allocate().unwrap();
        let (buf, lent) = writer.lend_for_read(
            &cache.tiers.memory,
            NonZeroU32::new(crate::PAGE_SIZE as u32).unwrap(),
        );
        drop(lent);
        let releaser = crate::io::sync::thread::spawn(move || drop(buf));
        assert_eq!(cache.yield_until_at_rest(1_000), Ok(vec![]));
        releaser.join().unwrap();
    });
}

#[test]
fn fetched_bytes_land_in_pieces_of_any_size() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, _policy) = cache(1, 1);
        let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let mut read = block_on(cache.read(&file, 0..MIB, None, &FetchRuns::default())).unwrap();
        let mut blocks = cache.receive(&mut read, 0..MIB).unwrap();
        assert!(block_on(blocks.land(&file_bytes(MIB + 1)[..])).is_err());
    });
}

#[test]
fn a_fetch_cut_short_caches_nothing() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
        // Its owner's page and its chunks.
        assert_eq!(size.unwrap(), crate::PAGE_SIZE_U64 + 8 * MIB, "sized");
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
            assert_eq!(cache.tiers.disk().files.free_chunk_count(), 0);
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
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, _policy) = cache(2, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"hot", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);

        // Both the direct single-block fast path and the PartialRead path return a zero-copy slice
        // inside the resident chunk with address matching file offset mod 4 KiB.
        for range in [100..4200, 4095..4097, MIB - 128..MIB] {
            let fast = cache
                .try_read_resident_block(b"hot", "v1", 2 * MIB, range.clone(), None, None)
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
            .try_read_resident_block(b"hot", "v1", 2 * MIB, 4097..8200, None, None)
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
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, _policy) = cache(4, 4);
        let size = 3 * MIB + 500;
        let data = file_bytes(size);
        let file = cache.resolve(b"multi", Some("v1"), size).unwrap();

        // Warm all three blocks in RAM and read across block boundaries with unaligned offsets.
        read_through(&cache, &file, &data, 0..size);
        for range in [4097..2 * MIB + 13, MIB - 17..3 * MIB + 500, 137..MIB + 1] {
            let fast = cache
                .try_read_resident_block(b"multi", "v1", size, range.clone(), None, None)
                .expect("multi-block warm RAM hits assemble directly via ReadOutput");
            assert_eq!(fast, data[range.start as usize..range.end as usize]);
            assert_eq!(
                fast.as_ptr() as u64 % crate::PAGE_SIZE_U64,
                range.start % crate::PAGE_SIZE_U64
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
        assert!(cache.tiers.disk().enqueue(block1_chunk, key(&file, 1)));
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
fn a_memory_admitted_block_evicts_and_drops_victim_when_memory_is_full_and_drive_lacks_headroom() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
        assert_eq!(location(&cache, &file, 0), None, "victim dropped cleanly");
        assert_eq!(memory_chunk(&cache, &file, 1), in_memory);
        assert_eq!(
            cache.tiers.disk().files.free_chunk_count(),
            2,
            "disk untouched"
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_memory_admitted_block_evicts_and_drops_victim_when_memory_is_full_and_disk_is_closed() {
    crate::io::test_schedule::TestSchedule::once(|| {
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

        cache.tiers.disk().files.close_writes();
        let (out, fetches) = read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(fetches, [MIB..2 * MIB]);
        assert_eq!(out, data[MIB as usize..]);
        assert_eq!(location(&cache, &file, 0), None, "victim dropped cleanly");
        assert_eq!(memory_chunk(&cache, &file, 1), in_memory);
        assert_eq!(
            cache.tiers.disk().files.free_chunk_count(),
            2,
            "disk untouched"
        );
        cache.check_at_rest().unwrap();
    });
}

#[derive(Default)]
struct NoVictimsPolicy {
    occupied_once: Mutex<Option<Vec<ChunkId>>>,
}

impl PlacementPolicy for NoVictimsPolicy {
    fn occupied_chunks_at_rest(&self, _tier: Tier) -> Option<Vec<ChunkId>> {
        self.occupied_once.lock().unwrap().take()
    }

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
fn wait_until_at_rest_returns_the_first_invariant_error() {
    crate::io::test_schedule::TestSchedule::once(|| {
        // Only the first check sees the invalid bit. A retry hides the error.
        let policy = Arc::new(NoVictimsPolicy {
            occupied_once: Mutex::new(Some(vec![ChunkId::new(1)])),
        });
        let cache = ObjectCache::new(NonZeroU32::MIN, None, policy).unwrap();
        let error = cache
            .wait_until_at_rest(Duration::from_secs(5))
            .unwrap_err();
        assert!(
            matches!(error, AtRestError::Invariant(message) if message.contains("chunk_count"))
        );
        assert_eq!(cache.check_at_rest(), Ok(vec![]));
    });
}

#[test]
fn a_policy_returning_no_victims_does_not_spill_to_disk() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let disk = CacheFiles::in_memory(NonZeroU32::new(8).unwrap(), NonZeroU32::MIN, 2).unwrap();
        let policy = Arc::new(NoVictimsPolicy::default());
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
            cache.tiers.disk().files.free_chunk_count(),
            2,
            "disk untouched"
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_policy_dropping_a_pinned_memory_victim_does_not_spill_to_disk() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
            cache.tiers.disk().files.free_chunk_count(),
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
            cache.tiers.disk().files.free_chunk_count(),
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, _policy) = cache(2, 2);
        let data = file_bytes(2 * MIB);
        let file = cache.resolve(b"hot", Some("v1"), 2 * MIB).unwrap();
        read_through(&cache, &file, &data, 0..MIB);
        let chunk = memory_chunk(&cache, &file, 0);

        for range in [100..4200, 4095..4097, MIB - 128..MIB] {
            let bytes = cache
                .try_read_memory(b"hot", "v1", 2 * MIB, range.clone(), None)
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
        assert_eq!(cache.tiers.disk().files.free_chunk_count(), 2);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn bypass_widened_blocks_are_dropped_without_claiming_in_flight() {
    crate::io::test_schedule::TestSchedule::once(|| {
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
    crate::io::test_schedule::TestSchedule::once(|| {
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
fn bypass_survives_retry_and_carves_widening_around_previously_bypassed_block() {
    crate::io::test_schedule::TestSchedule::once(|| {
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

        // Round 2: policy admits block 1 to Memory, WidenToTwo plans 0..2 over the previously
        // bypassed block 0 -> carved around block 0 so only 1..2 is fetched.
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
    crate::io::test_schedule::TestSchedule::once(|| {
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

struct TruncationFixture {
    file_system: FileSystem,
    disk_chunks: u32,
    max_paths: Option<NonZeroUsize>,
}

impl TruncationFixture {
    const OWNER_PAGE: u64 = crate::cache::storage::cache_file_owner::CacheFileOwner::PAGE;
    #[cfg(all(unix, feature = "object-store"))]
    const RESTART_MODES: &[bool] = &[false, true];
    #[cfg(not(all(unix, feature = "object-store")))]
    const RESTART_MODES: &[bool] = &[false];

    fn new(disk_chunks: u32) -> Self {
        Self {
            file_system: FileSystem::default(),
            disk_chunks,
            max_paths: None,
        }
    }

    fn try_open(
        &self,
        names: &[&str],
        memory_chunks: u32,
        max_log_bytes: Option<u64>,
        admit: Admit,
    ) -> crate::io::error::Result<(ObjectCache, Arc<TestPolicy>)> {
        let files: Vec<_> = names
            .iter()
            .map(|name| DiskFile::new((*name).into(), u64::from(self.disk_chunks) * MIB))
            .collect();
        let mut disk = CacheFiles::open(
            &self.file_system,
            &files,
            Some(Path::new("cache.log")),
            NonZeroU32::new(8).unwrap(),
            true,
        )?
        .keeping_free(0);
        if let Some(limit) = max_log_bytes {
            disk = disk.with_max_log_bytes(std::num::NonZeroU64::new(limit).unwrap());
        }
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(admit);
        let cache = ObjectCache::open(
            NonZeroU32::new(memory_chunks).unwrap(),
            Some(disk),
            Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
            self.max_paths,
            crate::io::time::Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )?;
        Ok((cache, policy))
    }

    fn open_drives(&self, names: &[&str]) -> (ObjectCache, Arc<TestPolicy>) {
        self.try_open(names, 1, None, Admit::Disk).unwrap()
    }

    fn open_with_max_log_bytes(
        &self,
        memory_chunks: u32,
        max_log_bytes: u64,
        admit: Admit,
    ) -> (ObjectCache, Arc<TestPolicy>) {
        self.try_open(&["cache"], memory_chunks, Some(max_log_bytes), admit)
            .unwrap()
    }

    /// Seeds `blocks` of `path` onto disk chunks `0..blocks` and flushes the log.
    fn seed_blocks(&self, path: &[u8], data: &[u8], blocks: u32) -> (ObjectCache, Arc<TestPolicy>) {
        let (cache, policy) = self.open_drives(&["cache"]);
        let file = cache.resolve(path, Some("v1"), data.len() as u64).unwrap();
        for index in 0..blocks {
            let start = u64::from(index) * MIB;
            let (out, _) = read_through(&cache, &file, data, start..start + MIB);
            assert_eq!(out, data[start as usize..(start + MIB) as usize]);
            assert_eq!(disk_chunk(&cache, &file, index), ChunkId::new(index));
        }
        cache.tiers.disk().files.flush_log();
        (cache, policy)
    }

    fn set_size(&self, name: &str, size: u64) {
        self.file_system
            .open_existing(Path::new(name), true)
            .unwrap()
            .set_size(size)
            .unwrap();
    }

    fn size(&self, name: &str) -> u64 {
        self.file_system
            .open_existing(Path::new(name), false)
            .unwrap()
            .size()
            .unwrap()
    }

    fn close_for_restart(cache: ObjectCache, abandon_on_restart: bool) {
        #[cfg(all(unix, feature = "object-store"))]
        if abandon_on_restart {
            cache.abandon_persistence();
        }
        let _ = abandon_on_restart;
        drop(cache);
    }

    fn assert_cold_restart_refetch(
        &self,
        drives: &[&str],
        path: &[u8],
        data: &[u8],
        range: Range<u64>,
        context: &str,
    ) {
        let (cache, policy) = self.open_drives(drives);
        assert!(
            policy.queued(Tier::Disk).is_empty(),
            "{context}: restart must start cold"
        );
        let file = cache.resolve(path, Some("v1"), data.len() as u64).unwrap();
        for index in 0..(data.len() as u64).div_ceil(MIB) as u32 {
            assert_eq!(location(&cache, &file, index), None);
        }
        let (out, fetches) = read_through(&cache, &file, data, range.clone());
        assert_eq!(
            fetches.as_slice(),
            std::slice::from_ref(&range),
            "{context}"
        );
        assert_eq!(out, data[range.start as usize..range.end as usize]);
        cache.check_at_rest().unwrap();
    }
}

#[test]
fn cold_restart_and_multi_drive_truncation_guards() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let data = file_bytes(2 * MIB);

        // (a) Shortened single cache file starts cold instead of serving zeros.
        {
            let fixture = TruncationFixture::new(2);
            let (cache, _) = fixture.seed_blocks(b"a", &data, 2);
            drop(cache);
            fixture.set_size("cache", crate::PAGE_SIZE_U64 + MIB);
            fixture.assert_cold_restart_refetch(&["cache"], b"a", &data, 0..2 * MIB, "shortened");
        }

        // (b) A busy second drive prevents resizing a truncated first drive before locking all.
        {
            let fixture = TruncationFixture::new(1);
            {
                let (cache, _) = fixture.open_drives(&["a", "b"]);
                let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
                assert_eq!(read_through(&cache, &file, &data, 0..2 * MIB).0, data);
                disk_chunk(&cache, &file, 0);
                disk_chunk(&cache, &file, 1);
            }
            fixture.set_size("a", TruncationFixture::OWNER_PAGE);
            let lock_b = fixture
                .file_system
                .open_existing(Path::new("b"), true)
                .unwrap();
            lock_b.try_lock().unwrap();
            assert!(matches!(
                fixture.try_open(&["a", "b"], 1, None, Admit::Disk),
                Err(crate::io::error::Error::Busy)
            ));
            assert_eq!(fixture.size("a"), TruncationFixture::OWNER_PAGE);
            drop(lock_b);
            fixture.assert_cold_restart_refetch(&["a", "b"], b"a", &data, 0..2 * MIB, "post-busy");
        }
    });
}

#[test]
fn live_disk_read_eof_evicts_only_the_failed_chunk() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let data = file_bytes(2 * MIB);
        let fixture = TruncationFixture::new(2);
        let (cache, policy) = fixture.seed_blocks(b"a", &data, 2);
        policy.set_disk_hit(DiskHit::Stay);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();

        // Shorten the file so chunk 1 hits 0-byte EOF while chunk 0 remains intact.
        fixture.set_size("cache", TruncationFixture::OWNER_PAGE + MIB);
        let err = block_on(cache.read(&file, MIB..2 * MIB, None, &FetchRuns::default()))
            .expect_err("truncated chunk 1 read must fail with UnexpectedEof");
        assert!(matches!(
            err,
            crate::io::error::Error::Io(ref io_err)
                if io_err.kind() == std::io::ErrorKind::UnexpectedEof
        ));
        assert_eq!(location(&cache, &file, 1), None);
        assert!(matches!(
            location(&cache, &file, 0),
            Some(Location::Disk(_))
        ));
        assert!(!cache.tiers.disk().files.is_closed());

        let (out0, fetches0) = read_through(&cache, &file, &data, 0..MIB);
        assert!(fetches0.is_empty() && out0 == data[..MIB as usize]);
        let (out1, fetches1) = read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(
            (fetches1, out1),
            (vec![MIB..2 * MIB], data[MIB as usize..].to_vec())
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn online_log_compaction_bounds_log_and_recovers_warm_across_restarts() {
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

    crate::io::test_schedule::TestSchedule::once(move || {
        for &abandon_on_restart in TruncationFixture::RESTART_MODES {
            let fixture = TruncationFixture::new(4);
            let (cache, _policy) = fixture.open_with_max_log_bytes(2, MAX_LOG_BYTES, Admit::Disk);
            let initial_base = fixture
                .file_system
                .read(Path::new("cache.log"))
                .unwrap()
                .len() as u64;
            let mut prev_len = initial_base;
            let mut max_len = initial_base;
            let mut compactions = 0usize;

            for i in 0..OBJECTS {
                let file = cache.resolve(names[i].as_bytes(), Some("v1"), MIB).unwrap();
                let (out, fetches) = read_through(&cache, &file, &payloads[i], 0..MIB);
                assert_eq!(fetches, [0..MIB]);
                assert_eq!(out, payloads[i]);

                let len = fixture
                    .file_system
                    .read(Path::new("cache.log"))
                    .unwrap()
                    .len() as u64;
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
                .replay_log()
                .expect("live log replays after online compaction");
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
            assert!(
                persisted_before_close.len() >= 3,
                "at least 3 of 4 resident disk blocks persisted, got {}",
                persisted_before_close.len()
            );
            cache.check_at_rest().unwrap();
            TruncationFixture::close_for_restart(cache, abandon_on_restart);

            let (restarted, _policy) =
                fixture.open_with_max_log_bytes(2, MAX_LOG_BYTES, Admit::Disk);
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
fn ram_versions_demote_and_spill_after_compaction_and_recover_warm() {
    let mem_data = vec![0xA5u8; MIB as usize];
    let stale_data = vec![0x5Au8; MIB as usize];
    let evictor_data = vec![0x33u8; MIB as usize];
    let churn_data = vec![0xC3u8; MIB as usize];
    let sentinel_data = vec![0x99u8; MIB as usize];

    crate::io::test_schedule::TestSchedule::once(move || {
        for &abandon_on_restart in TruncationFixture::RESTART_MODES {
            let fixture = TruncationFixture::new(4);
            let (cache, policy) = fixture.open_with_max_log_bytes(2, 1024, Admit::Memory);

            // 1. Cache `mem-only` in MemoryPool (0 disk blocks) and resolve `stale-landed`.
            policy.set_victim_action(VictimAction::ToDisk);
            let mem_only_old = cache.resolve(b"mem-only", Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &mem_only_old, &mem_data, 0..MIB);
            assert_eq!(out, mem_data);
            assert!(matches!(
                location(&cache, &mem_only_old, 0),
                Some(Location::Memory(_))
            ));
            let stale_landed = cache.resolve(b"stale-landed", Some("v1"), MIB).unwrap();

            // 2. Churn disk-admitted objects until online compaction runs.
            policy.set_admit(Admit::Disk);
            let files = &cache.tiers.disk().files;
            let mut step = 0usize;
            let log_size = || {
                fixture
                    .file_system
                    .read(Path::new("cache.log"))
                    .unwrap()
                    .len()
            };
            let mut previous = log_size();
            loop {
                let name = format!(
                    "churn/disk-only-{step:04}-padding-to-trigger-compaction-quickly.parquet"
                );
                let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
                let (out, _) = read_through(&cache, &f, &churn_data, 0..MIB);
                assert_eq!(out, churn_data);
                step += 1;
                let current = log_size();
                if current < previous {
                    break;
                }
                previous = current;
                assert!(step < 64, "compaction must fire within 64 disk writes");
            }
            assert!(!files.log_knows_version(mem_only_old.version().id()));
            assert!(!files.log_knows_version(stale_landed.version().id()));
            let compacted_next_id = files.replay_log().unwrap().next_id();

            // 3a. Evict `mem-only`'s pre-compaction memory chunk via `VictimAction::ToDisk`.
            policy.set_admit(Admit::Memory);
            policy.set_victim_action(VictimAction::ToDisk);
            for i in 0..2 {
                let name = format!("mem-evictor-{i}");
                let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
                let (out, _) = read_through(&cache, &f, &evictor_data, 0..MIB);
                assert_eq!(out, evictor_data);
            }
            disk_chunk(&cache, &mem_only_old, 0);
            assert!(mem_only_old.version().id().get() < compacted_next_id);
            policy.set_admit(Admit::Disk);
            let (out, _) = read_through(&cache, &stale_landed, &stale_data, 0..MIB);
            assert_eq!(out, stale_data);
            disk_chunk(&cache, &stale_landed, 0);
            assert!(files.log_knows_version(mem_only_old.version().id()));
            assert!(files.log_knows_version(stale_landed.version().id()));

            let sentinel = cache.resolve(b"sentinel", Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &sentinel, &sentinel_data, 0..MIB);
            assert_eq!(out, sentinel_data);

            assert!(files.replay_log().is_some());
            cache.check_at_rest().unwrap();
            TruncationFixture::close_for_restart(cache, abandon_on_restart);

            // 4. Restart and verify `mem-only` recovers warm with 0 fetches.
            let (restarted, _policy) = fixture.open_with_max_log_bytes(2, 1024, Admit::Memory);
            let spilled = restarted.resolve(b"stale-landed", Some("v1"), MIB).unwrap();
            assert_eq!(spilled.version(), stale_landed.version());
            assert_eq!(
                read_through(&restarted, &spilled, &stale_data, 0..MIB),
                (stale_data.clone(), vec![])
            );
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
fn fifo_miss_recovers_disk_id_and_ram_commit_retires_it_before_restart() {
    crate::io::test_schedule::TestSchedule::once(|| {
        for &abandon in TruncationFixture::RESTART_MODES {
            let mut fixture = TruncationFixture::new(4);
            fixture.max_paths = Some(NonZeroUsize::MIN);
            let bytes = vec![7; MIB as usize];
            let (cache, policy) = fixture.seed_blocks(b"a", &bytes, 1);
            policy.set_disk_hit(DiskHit::Stay);
            let old = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            let id = old.version().id();
            for other in [b"b", b"c", b"d"] {
                cache.resolve(other, Some("v1"), MIB).unwrap();
                assert!(!cache.tiers.paths.contains_id(id));
                match other {
                    b"b" => {
                        let (hit, lease) =
                            cache.resolve_provisional(b"a", Some("v1"), MIB).unwrap();
                        assert!(lease.is_none());
                        assert_eq!(hit.version(), old.version());
                        assert_eq!(
                            read_through(&cache, &hit, &bytes, 0..MIB),
                            (bytes.clone(), vec![])
                        );
                    }
                    b"c" => assert_eq!(
                        cache.tiers.resolve_for_write(b"a", "v1", MIB),
                        Ok((old.version(), false))
                    ),
                    _ => {}
                }
            }
            let (new, lease) = cache.resolve_provisional(b"a", Some("v2"), MIB).unwrap();
            let files = &cache.tiers.disk().files;
            assert!(files.log_knows_version(id));
            lease.unwrap().commit();
            policy.set_admit(Admit::Memory);
            read_through(&cache, &new, &bytes, 0..MIB);
            memory_chunk(&cache, &new, 0);
            assert!(!files.log_knows_version(id));
            assert!(!files.log_knows_version(new.version().id()));
            assert!(files.replay_log().unwrap().versions().is_empty());
            TruncationFixture::close_for_restart(cache, abandon);
            let (reopened, _) = fixture.open_drives(&["cache"]);
            let stale = reopened.resolve(b"a", Some("v1"), MIB).unwrap();
            assert_eq!(read_through(&reopened, &stale, &bytes, 0..MIB).1, [0..MIB]);
        }
    });
}

#[test]
fn ram_replacement_retires_disk_chunk_before_reuse() {
    let v1_data = vec![0x11u8; MIB as usize];
    let v2_data = vec![0x22u8; MIB as usize];
    let churn_data = vec![0x44u8; MIB as usize];
    let final_data = vec![0x88u8; MIB as usize];

    crate::io::test_schedule::TestSchedule::once(move || {
        let fixture = TruncationFixture::new(16);
        let (cache, policy) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);

        let v1 = cache.resolve(b"target", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &v1, &v1_data, 0..MIB);
        assert_eq!(out, v1_data);
        disk_chunk(&cache, &v1, 0);

        policy.set_admit(Admit::Memory);
        let v2 = cache.resolve(b"target", Some("v2"), MIB).unwrap();
        let (out, _) = read_through(&cache, &v2, &v2_data, 0..MIB);
        assert_eq!(out, v2_data);

        policy.set_admit(Admit::Disk);
        let files = &cache.tiers.disk().files;
        assert!(!files.log_knows_version(v1.version().id()));
        assert_eq!(location(&cache, &v1, 0), None);
        for step in 0..16 {
            let name = format!("replace-churn-{step:04}");
            let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            assert_eq!(read_through(&cache, &f, &churn_data, 0..MIB).0, churn_data);
        }
        let fresh = cache.resolve(b"after-evict", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &fresh, &final_data, 0..MIB);
        assert_eq!(out, final_data);
        assert!(files.replay_log().is_some(), "log must remain replayable");
        cache.check_at_rest().unwrap();
        drop(cache);

        let (restarted, _policy) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);
        let fresh = restarted.resolve(b"after-evict", Some("v1"), MIB).unwrap();
        let (out, fetches) = read_through(&restarted, &fresh, &final_data, 0..MIB);
        assert!(fetches.is_empty(), "restarted cache serves warm");
        assert_eq!(out, final_data);
    });
}

#[test]
fn online_compaction_failure_closes_disk_writes_gracefully() {
    let initial_data = vec![0x61u8; MIB as usize];
    let churn_data = vec![0x62u8; MIB as usize];
    let post_fail_data = vec![0x63u8; MIB as usize];

    crate::io::test_schedule::TestSchedule::once(move || {
        let fixture = TruncationFixture::new(4);
        let (cache, policy) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);
        let kept_file = cache.resolve(b"kept-on-disk", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &kept_file, &initial_data, 0..MIB);
        assert_eq!(out, initial_data);

        // Inject ENOSPC on `cache.log.tmp` so the first online compaction fails.
        fixture
            .file_system
            .fail_writes_to(Path::new("cache.log.tmp"));
        let mut step = 0usize;
        while !cache.tiers.disk().files.is_closed() {
            let name = format!("fail-churn-{step:04}-padding-to-hit-cap.parquet");
            let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &f, &churn_data, 0..MIB);
            assert_eq!(out, churn_data);
            step += 1;
            assert!(step < 64, "compaction failure must close disk writes");
        }

        // Disk writes are closed per Decision 12, but reads of disk, memory, and remote still work.
        assert!(cache.tiers.disk().files.is_closed());
        policy.set_admit(Admit::Memory);
        let after = cache
            .resolve(b"memory-still-works", Some("v1"), MIB)
            .unwrap();
        let (out, _) = read_through(&cache, &after, &post_fail_data, 0..MIB);
        assert_eq!(out, post_fail_data);
        let (out, fetches) = read_through(&cache, &after, &post_fail_data, 0..MIB);
        assert!(fetches.is_empty(), "memory tier keeps serving hits");
        assert_eq!(out, post_fail_data);

        assert!(cache.tiers.disk().files.replay_log().is_none());
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn consecutive_failed_data_writes_still_trigger_online_compaction() {
    let block_data = vec![0x64u8; MIB as usize];
    crate::io::test_schedule::TestSchedule::once(move || {
        let fixture = TruncationFixture::new(4);
        let (cache, _policy) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);

        fixture.file_system.fail_data_writes_to(Path::new("cache"));
        for step in 0..64usize {
            let name = format!("data-write-fail-{step:04}-padding-for-log-growth.parquet");
            let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &f, &block_data, 0..MIB);
            assert_eq!(out, block_data);
            cache.wait_for_disk_writes();
        }

        let log_len = fixture
            .file_system
            .read(Path::new("cache.log"))
            .unwrap()
            .len();
        assert!(
            log_len < 1024,
            "expected online compaction across failed data writes, got {log_len} bytes"
        );
        assert!(cache.tiers.disk().files.replay_log().is_some());
    });
}

#[cfg(feature = "object-store")]
#[test]
fn retired_reader_pinned_chunk_does_not_abort_memory_eviction_rounds() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let two = NonZeroU32::new(2).unwrap();
        let policy = Arc::new(ClockPolicy::new(two, None));
        let cache = ObjectCache::new(two, None, policy).unwrap();

        let data_a = vec![0x41u8; MIB as usize];
        let data_b = vec![0x42u8; MIB as usize];
        let data_c = vec![0x43u8; MIB as usize];
        let file_a = cache.resolve(b"a", Some("v1"), MIB).unwrap();
        let file_b = cache.resolve(b"b", Some("v1"), MIB).unwrap();
        let file_c = cache.resolve(b"c", Some("v1"), MIB).unwrap();

        assert_eq!(read_through(&cache, &file_a, &data_a, 0..MIB).0, data_a);
        assert_eq!(read_through(&cache, &file_b, &data_b, 0..MIB).0, data_b);

        // Pin `a`'s memory chunk via zero-copy `try_read_memory` (`CallerPins` reserves 1 of 2
        // chunks) and retire `a` via `forget_path`: `chunk 0` becomes `!PUBLISHED` while still
        // reader-held (`READERS >= 1`) and still `occupied = 1` in `Clock`.
        let held_a = cache
            .try_read_memory(b"a", "v1", MIB, 0..4096, None)
            .expect("zero-copy memory hit on a");
        cache.forget_path(b"a", super::super::index::PathRetirement::All);

        // Admitting `c` sweeps `chunk 0` on round 0 (`pin_for_eviction == None`) and must
        // continue to round 1 to evict unpinned `b` (`chunk 1`) so `c` is cached in memory.
        assert_eq!(read_through(&cache, &file_c, &data_c, 0..MIB).0, data_c);
        assert_eq!(location(&cache, &file_b, 0), None, "b evicted on round 1");
        assert!(
            location(&cache, &file_c, 0).is_some(),
            "c admitted in memory"
        );
        assert_eq!(&held_a[..], &data_a[..4096]);
        drop(held_a);
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn retirement_modes_reach_fifo_evicted_persisted_versions_and_reject_size_mismatch_adoption() {
    #[derive(Clone, Copy, Debug)]
    enum Mode {
        Forget,
        ForgetAll,
        WriteNewTag,
        #[cfg(feature = "object-store")]
        FreshSameTag,
        ProvisionalCommit,
    }

    const MODES: &[Mode] = &[
        Mode::Forget,
        Mode::ForgetAll,
        Mode::WriteNewTag,
        #[cfg(feature = "object-store")]
        Mode::FreshSameTag,
        Mode::ProvisionalCommit,
    ];

    crate::io::test_schedule::TestSchedule::once(|| {
        // 1. Size-mismatch guard on `adopt_matching` (M11): an evicted persisted `"a", "v1"` of
        //    size `MIB` must NOT be re-adopted when queried with `2 * MIB`.
        {
            let mut fixture = TruncationFixture::new(4);
            fixture.max_paths = Some(NonZeroUsize::MIN);
            let bytes = vec![7u8; MIB as usize];
            let (cache, policy) = fixture.seed_blocks(b"a", &bytes, 1);
            policy.set_disk_hit(DiskHit::Stay);
            let old = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            let old_id = old.version().id();
            cache.resolve(b"b", Some("v1"), MIB).unwrap();
            assert!(!cache.tiers.paths.contains_id(old_id));

            let (mismatch, lease) = cache
                .resolve_provisional(b"a", Some("v1"), 2 * MIB)
                .unwrap();
            assert_ne!(mismatch.version().id(), old_id);
            assert!(lease.is_some());
            drop(lease);

            // Overlapping cold reads across an overwrite (`r1` < `r2`): `r1` settling first must
            // keep `r2` staged so `r2` subsequently commits, replaces `r1`, and retires `r1`'s blocks.
            policy.set_admit(Admit::Memory);
            let (r1, lease1) = cache
                .resolve_provisional(b"over", Some("v1"), 4096)
                .unwrap();
            let (r2, lease2) = cache.resolve_provisional(b"over", Some("v2"), MIB).unwrap();
            assert!(r1.version().id() < r2.version().id());
            lease1.unwrap().commit();
            read_through(&cache, &r1, &bytes[..4096], 0..4096);
            assert!(location(&cache, &r1, 0).is_some());
            lease2.unwrap().commit();
            read_through(&cache, &r2, &bytes, 0..MIB);
            assert_eq!(location(&cache, &r1, 0), None);
            assert_eq!(
                cache.tiers.paths.find(b"over", "v2", MIB),
                Some(r2.version())
            );
            cache.check_at_rest().unwrap();
        }

        // 2. Every retirement path must retire a FIFO-evicted persisted ID from both `BlockTable`
        //    and `<log>` without resurrection across restart (M04c, M04d, M19).
        for &mode in MODES {
            let mut fixture = TruncationFixture::new(4);
            fixture.max_paths = Some(NonZeroUsize::MIN);
            let bytes = vec![7u8; MIB as usize];
            let (cache, policy) = fixture.seed_blocks(b"a", &bytes, 1);
            policy.set_disk_hit(DiskHit::Stay);
            let old = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            let old_id = old.version().id();
            cache.resolve(b"b", Some("v1"), MIB).unwrap();
            assert!(!cache.tiers.paths.contains_id(old_id));
            assert!(cache.tiers.disk().files.log_knows_version(old_id));

            match mode {
                Mode::Forget => cache.forget_path(b"a", super::super::index::PathRetirement::All),
                Mode::ForgetAll => cache.forget_all_paths(),
                Mode::WriteNewTag => {
                    cache.tiers.resolve_for_write(b"a", "v2", MIB).unwrap();
                }
                #[cfg(feature = "object-store")]
                Mode::FreshSameTag => {
                    let ticket = cache.begin_write_admission(b"a");
                    cache
                        .tiers
                        .resolve_fresh_write(b"a", "v1", MIB, ticket)
                        .unwrap();
                }
                Mode::ProvisionalCommit => {
                    let (_, lease) = cache.resolve_provisional(b"a", Some("v2"), MIB).unwrap();
                    lease.unwrap().commit();
                }
            }
            cache.wait_for_disk_writes();
            let files = &cache.tiers.disk().files;
            assert_eq!(
                location(&cache, &old, 0),
                None,
                "{mode:?}: retired block survived"
            );
            assert!(
                !files.log_knows_version(old_id),
                "{mode:?}: log still knows retired id"
            );
            files.flush_log();
            let base = files.replay_log().unwrap();
            assert!(
                base.versions().iter().all(|v| v.version().id() != old_id),
                "{mode:?}: replay resurrected retired id"
            );
            cache.check_at_rest().unwrap();
        }
    });
}

#[test]
fn chunk_close_stays_in_lockstep_with_seal_compact_failure_and_retire_failure() {
    crate::io::test_schedule::TestSchedule::once(|| {
        // 1. Clean `shutdown()` seals `<log>` and closes disk chunk allocation.
        {
            let (cache, _policy) = cache(1, 1);
            assert!(!cache.tiers.disk().files.is_closed());
            block_on(cache.shutdown()).unwrap();
            assert!(cache.tiers.disk().files.is_closed());
        }

        // 2. Compaction against a failed `<log>` closes disk chunk allocation immediately.
        {
            let (cache, _policy) = cache(1, 1);
            let files = &cache.tiers.disk().files;
            files.inject_log_failure();
            assert!(!files.is_closed());
            files.compact_log_if_needed(&cache.tiers.paths);
            assert!(files.is_closed());
        }

        // 3. Version retirement against a failed `<log>` closes disk chunk allocation immediately.
        {
            let (cache, policy) = cache(1, 1);
            policy.set_admit(Admit::Disk);
            let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            read_through(&cache, &file, &vec![7u8; MIB as usize], 0..MIB);
            let files = &cache.tiers.disk().files;
            files.inject_log_failure();
            assert!(!files.is_closed());
            cache.forget_path(b"a", super::super::index::PathRetirement::All);
            assert!(files.is_closed());
        }
    });
}

#[test]
fn fifo_evicted_persisted_version_still_demotes_remaining_memory_block_to_disk() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let mut fixture = TruncationFixture::new(2);
        fixture.max_paths = Some(NonZeroUsize::MIN);
        let data = file_bytes(2 * MIB);
        let (cache, policy) = fixture.seed_blocks(b"a", &data, 1);
        let file_a = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
        let id_a = file_a.version().id();

        // Admit block 1 of `"a"` into the sole memory chunk, then FIFO-evict `"a"` from
        // `PathTable` by resolving `"b"`. `<log>` still knows `id_a` from persisted block 0.
        policy.set_admit(Admit::Memory);
        assert_eq!(
            read_through(&cache, &file_a, &data, MIB..2 * MIB).0,
            &data[MIB as usize..]
        );
        assert!(matches!(
            location(&cache, &file_a, 1),
            Some(Location::Memory(_))
        ));

        let file_b = cache.resolve(b"b", Some("v1"), MIB).unwrap();
        assert!(!cache.tiers.paths.contains_id(id_a));
        assert!(cache.tiers.disk().files.log_knows_version(id_a));

        // Admitting `"b"` into memory evicts `"a"` block 1 with `VictimAction::ToDisk`; because
        // `<log>` already knows `id_a`, `can_persist_version` permits demotion to disk.
        read_through(&cache, &file_b, &vec![9u8; MIB as usize], 0..MIB);
        assert!(
            matches!(location(&cache, &file_a, 1), Some(Location::Disk(_))),
            "FIFO-evicted version known to <log> must still demote its memory block to disk"
        );
        cache.check_at_rest().unwrap();
    });
}
