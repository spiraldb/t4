use super::*;
use crate::io::test_schedule::TestSchedule;

#[test]
fn arbtest_tail_reads_clamp_before_block_placement() {
    if TestSchedule::concurrent_only() {
        return;
    }

    struct TailPlacement {
        clock: ClockPolicy,
        expected: Range<u64>,
    }

    impl PlacementPolicy for TailPlacement {
        fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
            assert_eq!(read.read(), self.expected);
            self.clock.on_remote_read(read)
        }

        fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
            assert_eq!(read.read(), self.expected);
            self.clock.on_memory_hit(chunk, read);
        }

        fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
            unreachable!("memory-only cache")
        }

        fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
            self.clock.on_admit(tier, chunk, block);
        }

        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            self.clock.pick_memory_victims(count)
        }

        fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
            self.clock.pick_disk_victims(count)
        }
    }

    arbtest::arbtest(|u| {
        let size = MIB + u.int_in_range(1..=MIB)?;
        let start = u.int_in_range(0..=size - 1)?;
        let end = *u.choose(&[size + 1, size + MIB, u64::MAX])?;
        let len = size - start;
        let threshold = *u.choose(&[len, len + 1])?;
        TestSchedule::once(move || {
            let chunks = NonZeroU32::new(2).unwrap();
            let placement = TailPlacement {
                clock: ClockPolicy::new(chunks.get(), None).with_bypass_below(threshold),
                expected: start..size,
            };
            let cache = ObjectCache::new(chunks, None, Arc::new(placement)).unwrap();
            let file = cache.resolve(b"tail", Some("v1"), size).unwrap();
            let reads = FetchRuns::default();
            for invalid in [size..end, size + 1..u64::MAX, start + 1..start] {
                let read = block_on(cache.read(&file, invalid.clone(), None, &reads)).unwrap();
                assert!(read.fetches().is_empty());
                assert!(read.into_bytes().unwrap().is_empty());
                assert!(
                    cache
                        .try_read_memory(b"tail", "v1", size, invalid, None)
                        .unwrap()
                        .is_empty()
                );
            }

            let data = vec![42; size as usize];
            let (bytes, fetches) = read_through(&cache, &file, &data, start..end);
            assert_eq!(bytes, data[start as usize..]);
            let first_block = start / MIB * MIB;
            if len < threshold {
                assert_eq!(fetches, [start..size]);
                assert!(
                    cache
                        .try_read_memory(b"tail", "v1", size, start..end, None)
                        .is_none()
                );
                let mut warm =
                    block_on(cache.read(&file, start..end, Some(ReadIntent::Warm), &reads))
                        .unwrap();
                assert_eq!(warm.fetches(), [first_block..size]);
                block_on(cache.take_fetched(
                    &mut warm,
                    first_block..size,
                    &data[first_block as usize..],
                ))
                .unwrap();
            } else {
                assert_eq!(fetches, [first_block..size]);
            }
            let hit = cache
                .try_read_memory(b"tail", "v1", size, start..end, None)
                .unwrap();
            assert_eq!(hit, bytes);

            #[cfg(unix)]
            {
                let (mut read, mut work) = cache
                    .start_read_ranges_into(
                        &file,
                        ReadSpans::Single(start..end),
                        None,
                        &reads,
                        ReadOutput::new,
                    )
                    .unwrap();
                assert!(work.locate(&mut read).unwrap().is_none());
                assert_eq!(read.into_bytes().unwrap(), bytes);
            }
        });
        Ok(())
    });
}

#[test]
fn a_block_admitted_to_disk_goes_straight_there() {
    TestSchedule::once(|| {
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
    TestSchedule::check(|| {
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
    TestSchedule::check(|| {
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
    TestSchedule::once(|| {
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

#[cfg(all(unix, feature = "object-store"))]
#[test]
fn promotions_limit_ram_pins_and_submit_fallback_reads_before_the_first_completion() {
    use futures_util::FutureExt;

    use crate::cache::policy::IoPhase;

    #[derive(Default)]
    struct DiskReads(Mutex<usize>);

    impl ReadPolicy for DiskReads {
        fn plan(&self, _: &LocatedRead<'_>) -> ReadPlan {
            panic!("the disk tier holds all blocks")
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            if matches!(event.phase(), IoPhase::Started) {
                *self.0.lock().unwrap() += 1;
            }
        }
    }

    for memory in [17, 1] {
        TestSchedule::once(move || {
            let (cache, policy) = cache(memory, 18);
            policy.set_admit(Admit::Disk);
            policy.set_disk_hit(DiskHit::Promote);
            policy.set_victim_action(VictimAction::Drop);
            let size = 17 * MIB + 37;
            let file = cache.resolve(b"promote", Some("v1"), size).unwrap();
            let data = file_bytes(size);
            read_through(&cache, &file, &data, 0..size);

            let reads = DiskReads::default();
            let pause = cache.pausing_next_read();
            let mut read = std::pin::pin!(cache.read(&file, 17..size, None, &reads));
            assert!(read.as_mut().now_or_never().is_none());
            pause.wait_until_started();
            let started = *reads.0.lock().unwrap();
            let free = cache.tiers.memory.free_count();
            pause.resume();
            if memory == 17 {
                assert_eq!(started, 16);
                assert_eq!(free, 1);
            } else {
                assert_eq!(free, 0);
                assert!(started > 1, "page reads must overlap the promotion");
            }
            let read = block_on(read).unwrap();
            assert!(read.fetches().is_empty());
            assert_eq!(read.into_bytes().unwrap(), data[17..]);
            assert_eq!(*reads.0.lock().unwrap(), 18);
            let promoted = cache.tiers.disk().files.free_chunk_count();
            if memory == 17 {
                // The last promotion must reuse a RAM slot from an earlier completion.
                assert_eq!(promoted, 18);
            } else {
                assert!((1..18).contains(&promoted));
            }
            cache.check_at_rest().unwrap();
        });
    }
}

#[test]
fn a_promoted_block_moves_to_memory() {
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
    let log = Some(Path::new("cache.log"));
    let disk = CacheFiles::open(file_system, &[file], log, NonZeroU32::new(8), true)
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
    TestSchedule::check(|| {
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
fn low_space_rejects_sparse_chunks_but_reuses_warm_extents() {
    TestSchedule::check(|| {
        let file_system = FileSystem::default();
        let b = file_bytes(MIB);
        {
            let (cold, _) = disk_admitting_cache(&file_system, 4, u64::MAX);
            let file = cold.resolve(b"cold", Some("v1"), MIB).unwrap();
            read_through(&cold, &file, &b, 0..MIB);
            assert_eq!(location(&cold, &file, 0), None);
        }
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

        let allocated = file_system.allocated(Path::new("cache")).unwrap();
        let file = cache.resolve(b"a", Some("v1"), 4 * MIB).unwrap();
        let (out, fetches) = read_through(&cache, &file, &a, 0..4 * MIB);
        assert_eq!(out, a);
        assert!(fetches.is_empty());
        let other = cache.resolve(b"b", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &other, &b, 0..MIB);
        assert_eq!(out, b);
        disk_chunk(&cache, &other, 0);
        assert!(read_through(&cache, &other, &b, 0..MIB).1.is_empty());
        assert_eq!(
            file_system.allocated(Path::new("cache")).unwrap(),
            allocated
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn a_scan_larger_than_memory_lands_overflow_on_disk_for_zero_refetches() {
    TestSchedule::check(|| {
        let file_system = FileSystem::default();
        let disk_file = DiskFile::new("cache".into(), 16 * MIB);
        let disk = CacheFiles::open(
            &file_system,
            &[disk_file],
            Some(Path::new("cache.log")),
            NonZeroU32::new(8),
            true,
        )
        .unwrap();
        let (memory, disk_chunks) = (NonZeroU32::new(4).unwrap(), NonZeroU32::new(16).unwrap());
        let policy = Arc::new(ClockPolicy::new(memory.get(), disk_chunks));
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
    TestSchedule::check(|| {
        // 16 memory chunks uses the full 16-block batch threshold in PendingDisk.
        let disk =
            CacheFiles::in_memory(NonZeroU32::new(16).unwrap(), NonZeroU32::MIN, 32).unwrap();
        let (memory, disk_chunks) = (NonZeroU32::new(16).unwrap(), NonZeroU32::new(32).unwrap());
        let policy = Arc::new(ClockPolicy::new(memory.get(), disk_chunks));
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

fn seed_short_and_full_chunks(fs: &FileSystem) -> (ChunkId, ChunkId) {
    let (cold, _) = disk_admitting_cache(fs, 2, 0);
    let page = crate::PAGE_SIZE_U64;
    let tail = cold.resolve(b"a", Some("v1"), page).unwrap();
    let block = cold.resolve(b"b", Some("v1"), MIB).unwrap();
    read_through(&cold, &tail, &vec![5; page as usize], 0..page);
    read_through(&cold, &block, &vec![7; MIB as usize], 0..MIB);
    let chunks = (disk_chunk(&cold, &tail, 0), disk_chunk(&cold, &block, 0));
    block_on(cold.shutdown()).unwrap();
    chunks
}

#[test]
fn low_space_skips_short_free_chunks_and_preserves_short_victims() {
    TestSchedule::once(|| {
        let fs = FileSystem::default();
        let page = crate::PAGE_SIZE_U64;
        let small = vec![5; page as usize];
        let full = vec![7; MIB as usize];
        let (short, long) = seed_short_and_full_chunks(&fs);
        assert_eq!(short, ChunkId::new(0));
        let (warm, policy) = disk_admitting_cache(&fs, 2, u64::MAX);
        let allocated = fs.allocated(Path::new("cache")).unwrap();
        assert_eq!(policy.queued(Tier::Disk), [short, long]);
        let tail = warm.resolve(b"a", Some("v1"), page).unwrap();
        let incoming = warm.resolve(b"c", Some("v1"), MIB).unwrap();
        read_through(&warm, &incoming, &full, 0..MIB);
        assert_eq!(disk_chunk(&warm, &incoming, 0), long);
        assert_eq!(disk_chunk(&warm, &tail, 0), short);
        assert!(read_through(&warm, &tail, &small, 0..page).1.is_empty());
        warm.check_at_rest().unwrap();

        // Hold the only large extent. A full write must leave the tail intact.
        assert!(warm.tiers.evict_from_disk(long));
        let held = warm.tiers.disk().files.allocate_chunk().unwrap();
        assert_eq!(held.chunk(), long);
        let refused = warm.resolve(b"large", Some("v1"), MIB).unwrap();
        read_through(&warm, &refused, &full, 0..MIB);
        assert_eq!(location(&warm, &refused, 0), None);
        assert_eq!(disk_chunk(&warm, &tail, 0), short);
        drop(held);
        assert!(warm.tiers.evict_from_disk(short));
        // The bitmap offers chunk zero first. Only chunk one fits the full block.
        let next = warm.resolve(b"d", Some("v1"), MIB).unwrap();
        read_through(&warm, &next, &full, 0..MIB);
        assert_eq!(disk_chunk(&warm, &next, 0), long);
        assert_eq!(warm.tiers.disk().files.free_chunk_count(), 1);
        let last = warm.resolve(b"e", Some("v1"), page).unwrap();
        read_through(&warm, &last, &small, 0..page);
        assert_eq!(disk_chunk(&warm, &last, 0), short);
        assert_eq!(fs.allocated(Path::new("cache")).unwrap(), allocated);
        warm.check_at_rest().unwrap();
    });
}

#[test]
fn a_short_move_reuses_the_chunk_that_a_full_move_skipped_in_the_same_batch() {
    TestSchedule::once(|| {
        let fs = FileSystem::default();
        let page = crate::PAGE_SIZE_U64;
        let (short, long) = seed_short_and_full_chunks(&fs);
        let disk = CacheFiles::open(
            &fs,
            &[DiskFile::new("cache".into(), 2 * MIB)],
            Some(Path::new("cache.log")),
            NonZeroU32::new(8),
            true,
        )
        .unwrap()
        .keeping_free(u64::MAX);
        let clock = Arc::new(ClockPolicy::new(1, NonZeroU32::new(2)));
        let warm = ObjectCache::new(NonZeroU32::MIN, disk, clock).unwrap();
        assert!(warm.tiers.evict_from_disk(short));
        let allocated = fs.allocated(Path::new("cache")).unwrap();
        let incoming = warm.resolve(b"c", Some("v1"), MIB + page).unwrap();
        let data = file_bytes(MIB + page);
        let landed = |index, bytes: &[u8]| {
            let mut pages = ReadOutput::new_zeroed_padding(0..bytes.len() as u64).unwrap();
            pages.copy_in(0, bytes);
            disk_writer::PendingWrite::Landed(
                disk_writer::LandedBlock::new(key(&incoming, index), pages, None).unwrap(),
            )
        };
        block_on(warm.tiers.write_disk_batch(vec![
            landed(0, &data[..MIB as usize]),
            landed(1, &data[MIB as usize..]),
        ]));
        assert_eq!(disk_chunk(&warm, &incoming, 0), long);
        assert_eq!(disk_chunk(&warm, &incoming, 1), short);
        let (out, fetches) = read_through(&warm, &incoming, &data, 0..MIB + page);
        assert!(fetches.is_empty());
        assert_eq!(out, data);
        assert_eq!(fs.allocated(Path::new("cache")).unwrap(), allocated);
        warm.check_at_rest().unwrap();
    });
}

#[test]
fn short_disk_extent_below_reserve_keeps_full_ram_admission_rate() {
    TestSchedule::once(|| {
        let fs = FileSystem::default();
        let page = crate::PAGE_SIZE_U64;
        {
            let (cold, _) = disk_admitting_cache(&fs, 2, 0);
            let tail = cold.resolve(b"tail", Some("v1"), page).unwrap();
            read_through(&cold, &tail, &vec![3; page as usize], 0..page);
            disk_chunk(&cold, &tail, 0);
            block_on(cold.shutdown()).unwrap();
        }
        let disk = CacheFiles::open(
            &fs,
            &[DiskFile::new("cache".into(), 2 * MIB)],
            Some(Path::new("cache.log")),
            NonZeroU32::new(8),
            true,
        )
        .unwrap()
        .keeping_free(u64::MAX);
        let clock = Arc::new(ClockPolicy::new(1, NonZeroU32::new(2)));
        let warm = ObjectCache::new(NonZeroU32::MIN, disk, clock).unwrap();
        let allocated = fs.allocated(Path::new("cache")).unwrap();

        // With 1 RAM chunk and only a 4 KiB disk extent below the reserve, every 1 MiB miss must
        // evict synchronously in RAM and remain cached on its immediate re-read.
        for index in 0..8u8 {
            let name = format!("ram-{index}");
            let file = warm.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            let data = vec![index; MIB as usize];
            let (out, fetches) = read_through(&warm, &file, &data, 0..MIB);
            assert_eq!(out, data);
            assert_eq!(fetches, [0..MIB]);
            assert!(
                matches!(location(&warm, &file, 0), Some(Location::Memory(_))),
                "miss {index} must stay cached in RAM"
            );
            assert!(read_through(&warm, &file, &data, 0..MIB).1.is_empty());
        }
        assert_eq!(fs.allocated(Path::new("cache")).unwrap(), allocated);
        warm.check_at_rest().unwrap();
    });
}

#[test]
fn pinned_full_extent_below_reserve_discards_ram_victims_without_scanning_sparse_tier() {
    TestSchedule::once(|| {
        let fs = FileSystem::default();
        let sparse_chunks = 512u32;
        {
            let (cold, _) = disk_admitting_cache(&fs, sparse_chunks, 0);
            let seed = cold.resolve(b"seed", Some("v1"), MIB).unwrap();
            read_through(&cold, &seed, &vec![9; MIB as usize], 0..MIB);
            disk_chunk(&cold, &seed, 0);
            block_on(cold.shutdown()).unwrap();
        }
        let disk = CacheFiles::open(
            &fs,
            &[DiskFile::new(
                "cache".into(),
                u64::from(sparse_chunks) * MIB,
            )],
            Some(Path::new("cache.log")),
            NonZeroU32::new(8),
            true,
        )
        .unwrap()
        .keeping_free(u64::MAX);
        let clock = Arc::new(ClockPolicy::new(1, NonZeroU32::new(sparse_chunks)));
        let warm = ObjectCache::new(NonZeroU32::MIN, disk, clock).unwrap();
        let seed = warm.resolve(b"seed", Some("v1"), MIB).unwrap();
        let seed_chunk = disk_chunk(&warm, &seed, 0);
        // Pin the lone 1 MiB warm chunk so `max_overwrite == 1 MiB` enters `allocate_disk_chunk_for_write`,
        // finds zero evictable fitting chunks, and reaches the `!can_allocate` discard path.
        let held = warm
            .tiers
            .disk()
            .files
            .pin_chunk_for_eviction(seed_chunk)
            .unwrap();
        let allocated = fs.allocated(Path::new("cache")).unwrap();

        for index in 0..6u8 {
            let name = format!("stream-{index}");
            let file = warm.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            let data = vec![index.wrapping_add(10); MIB as usize];
            let (out, _) = read_through(&warm, &file, &data, 0..MIB);
            assert_eq!(out, data);
            warm.wait_for_disk_writes();
        }
        // After the writer drains, the lone RAM chunk must be available for a fresh 1 MiB block.
        let fresh = warm.resolve(b"fresh", Some("v1"), MIB).unwrap();
        let fresh_data = vec![0x77; MIB as usize];
        read_through(&warm, &fresh, &fresh_data, 0..MIB);
        assert!(matches!(
            location(&warm, &fresh, 0),
            Some(Location::Memory(_))
        ));
        drop(held);
        assert_eq!(fs.allocated(Path::new("cache")).unwrap(), allocated);
        warm.check_at_rest().unwrap();
    });
}

#[cfg(all(unix, feature = "object-store"))]
#[test]
fn cancelled_reads_pin_the_disk_until_worker_completion() {
    use futures_util::FutureExt;

    TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        policy.set_admit(Admit::Disk);
        let file = cache.resolve(b"cancel", Some("v1"), 4096).unwrap();
        let data = file_bytes(4096);
        read_through(&cache, &file, &data, 0..4096);
        let chunk = disk_chunk(&cache, &file, 0);
        let files = &cache.tiers.disk().files;
        let reads = FetchRuns::default();
        for hit in [DiskHit::Stay, DiskHit::Promote] {
            policy.set_disk_hit(hit);
            let pause = cache.pausing_next_read();
            let mut read = Box::pin(cache.read(&file, 3..53, None, &reads));
            assert!(read.as_mut().now_or_never().is_none());
            pause.wait_until_started();
            drop(read);

            assert!(cache.check_at_rest().unwrap_err().is_transient());
            assert!(files.check_chunks_at_rest().is_err());
            assert!(cache.tiers.allocate_disk().is_none());
            assert_eq!(disk_chunk(&cache, &file, 0), chunk);
            pause.resume();
            cache.yield_until_at_rest(1_000).unwrap();
            assert_eq!(cache.tiers.memory.free_count(), 1);
        }
        assert_eq!(cache.tiers.allocate_disk().unwrap().chunk(), chunk);
        cache.check_at_rest().unwrap();
    });
}
