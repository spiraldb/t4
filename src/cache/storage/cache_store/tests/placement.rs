use super::*;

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

#[test]
fn a_lost_promotion_serves_its_private_copy_until_the_reader_drops() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let (cache, policy) = cache(1, 1);
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        policy.set_admit(Admit::Disk);
        read_through(&cache, &file, &[42; 64], 0..64);
        let plan = index::ReadPlan::new(&cache.tiers.blocks, file.version(), 0..64);
        let chunk = disk_chunk(&cache, &file, 0);
        let source = cache
            .tiers
            .disk()
            .files
            .read_chunk_handle(chunk, key(&file, 0))
            .unwrap();
        assert!(cache.tiers.evict_from_disk(chunk));

        let promoted = block_on(cache.tiers.promote(
            source,
            &plan.into_blocks()[0],
            &FetchRuns::default(),
            &cache.clock,
        ))
        .unwrap();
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
