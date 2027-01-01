use super::*;
use crate::io::test_schedule::TestSchedule;

#[test]
fn an_evicted_block_reads_as_remote_and_its_chunk_goes_free() {
    TestSchedule::once(|| {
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
fn a_full_memory_moves_its_victims_to_disk() {
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
fn a_full_disk_drops_its_victims_to_take_victims_from_memory() {
    TestSchedule::once(|| {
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
fn pinned_disk_victims_survive_capacity_pressure_without_blocking_ram() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(1, 4);
        let files = &cache.tiers.disk().files;
        let data = file_bytes(4 * MIB);
        let disk = cache.resolve(b"disk", Some("v1"), 4 * MIB).unwrap();
        policy.set_admit(Admit::Disk);
        read_through(&cache, &disk, &data, 0..4 * MIB);
        files.flush_log();
        let held: Vec<_> = (0..4)
            .map(|i| {
                files
                    .read_chunk_handle(disk_chunk(&cache, &disk, i), key(&disk, i))
                    .unwrap()
            })
            .collect();
        let before = files.replay_log().unwrap();
        assert_eq!(before.versions()[0].blocks().len(), 4);

        policy.set_admit(Admit::Memory);
        for i in 0..2 {
            let name = format!("ram-{i}");
            let ram = cache.resolve(name.as_bytes(), Some("v1"), 8).unwrap();
            read_through(&cache, &ram, b"abcdefgh", 0..8);
            memory_chunk(&cache, &ram, 0);
            drop(cache.tiers.allocate_memory());
            cache.wait_for_disk_writes();
            for pin in &held {
                assert_eq!(
                    cache.tiers.blocks.get(pin.block()),
                    Some(Location::Disk(pin.chunk()))
                );
                assert!(pin.is_published());
            }
            files.flush_log();
            let replay = files.replay_log().unwrap();
            assert_eq!(replay, before);
            assert_eq!(location(&cache, &ram, 0), None);
            assert_eq!(cache.tiers.memory.free_count(), 1);
            assert!(policy.queued(Tier::Memory).is_empty());
        }

        // The policy must find the only slot that a reader releases.
        let mut held = held;
        let released = held.pop().unwrap().chunk();
        let writer = cache.tiers.allocate_disk().unwrap();
        assert_eq!(writer.chunk(), released);
        drop(writer);
        files.flush_log();
        assert_eq!(files.replay_log().unwrap().versions()[0].blocks().len(), 3);
        drop(held);
        cache.check_at_rest().unwrap();
    });
}

impl TruncationFixture {
    fn with_one_path(mut self) -> Self {
        self.max_paths = Some(NonZeroUsize::MIN);
        self
    }
}

#[test]
fn a_log_retained_version_counts_memory_evictions_after_fifo_path_removal() {
    for action in [VictimAction::Drop, VictimAction::ToDisk] {
        TestSchedule::check(move || {
            let fixture = TruncationFixture::new(2).with_one_path();
            let data = file_bytes(2 * MIB);
            let (cache, policy) = fixture.seed_blocks(b"a", &data, 1);
            let file_a = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
            let id_a = file_a.version().id();

            // Block 0 keeps the version in the log after path b displaces path a.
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
            assert_eq!(cache.known_size(b"a", Some("v1")), None);

            policy.set_victim_action(action);
            read_through(&cache, &file_b, &vec![9u8; MIB as usize], 0..MIB);
            assert_eq!(cache.stats().evicted_blocks(), 1);
            match action {
                VictimAction::Drop => assert_eq!(location(&cache, &file_a, 1), None),
                VictimAction::ToDisk => {
                    disk_chunk(&cache, &file_a, 1);
                }
            }
            let readopted = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
            assert_eq!(readopted.version().id(), id_a);
            assert!(read_through(&cache, &readopted, &data, 0..MIB).1.is_empty());
            cache.check_at_rest().unwrap();
        });
    }
}

impl LocalStats {
    fn evicted_blocks(&self) -> u64 {
        self.evicted_blocks
    }
}

impl ObjectCache {
    fn with_unlogged_disk(admit: Admit) -> (Self, Arc<TestPolicy>) {
        let disk = CacheFiles::in_memory(NonZeroU32::new(8).unwrap(), NonZeroU32::MIN, 1).unwrap();
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(admit);
        let cache = Self::open(
            NonZeroU32::new(2).unwrap(),
            Some(disk),
            Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
            Some(NonZeroUsize::MIN),
            Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
        .unwrap();
        (cache, policy)
    }

    fn tiers(&self) -> &Arc<Tiers> {
        &self.tiers
    }
}

impl Tiers {
    // The writer can observe the path removal before the retirement scan closes the chunk.
    fn forget_before_scan(&self, block: BlockKey) {
        self.paths.forget_version(block.file_version(), None);
    }

    fn demote_victim(&self, chunk: ChunkId, block: BlockKey) -> bool {
        use publication::PinnedBlock;

        let source = self.memory.read(chunk, block).unwrap();
        let destination = self.allocate_disk().unwrap().publish(block);
        let mut changes = self.changes_guard();
        self.publish_block(
            PinnedBlock::Disk(&destination, &mut changes),
            Some(PinnedBlock::Memory(&source)),
        )
    }
}

#[test]
fn only_a_live_disk_replacement_counts_as_an_eviction() {
    TestSchedule::check(|| {
        for retire in [false, true] {
            let (cache, _policy) = ObjectCache::with_unlogged_disk(Admit::Disk);
            let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
            read_through(&cache, &file, &[7; 64], 0..64);
            let chunk = disk_chunk(&cache, &file, 0);
            let tiers = cache.tiers();
            if retire {
                tiers.forget_before_scan(key(&file, 0));
            }
            assert_eq!(tiers.allocate_disk().unwrap().chunk(), chunk);
            assert_eq!(cache.stats().evicted_blocks(), u64::from(!retire));
            assert!(cache.check_at_rest().unwrap().is_empty());
        }
    });
}

#[test]
fn a_rejected_demotion_discards_the_retired_source_under_the_log_lock() {
    TestSchedule::once(|| {
        let (cache, policy) = cache(2, 1);
        policy.set_admit(Admit::Memory);
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        read_through(&cache, &file, &[7; 64], 0..64);
        let chunk = policy.pick_memory_victims(1)[0].chunk();
        let tiers = cache.tiers();
        let block = key(&file, 0);
        tiers.forget_before_scan(block);
        assert!(!tiers.demote_victim(chunk, block));
        assert_eq!(cache.stats().evicted_blocks(), 0);
        assert!(cache.check_at_rest().unwrap().is_empty());
    });
}

struct EvictionTrace;

impl EvictionTrace {
    fn race_demotion() {
        use crate::io::sync::thread;

        let (cache, policy) = ObjectCache::with_unlogged_disk(Admit::Memory);
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        read_through(&cache, &file, &[7; 64], 0..64);
        let chunk = policy.pick_memory_victims(1)[0].chunk();
        let tiers = cache.tiers();
        let block = key(&file, 0);
        let retiring = Arc::clone(tiers);
        // Delay the scan so only the second liveness check can cancel an installed move.
        let retirement = thread::spawn(move || retiring.forget_before_scan(block));
        let published = tiers.demote_victim(chunk, block);
        retirement.join().unwrap();
        tiers.retire_versions_locked(&[block.file_version()], tiers.changes_lock());
        assert_eq!(cache.stats().evicted_blocks(), u64::from(published));
        assert!(cache.check_at_rest().unwrap().is_empty());
    }

    // Each new path displaces its predecessor. Only the log can keep the
    // previous disk block live. Each memory admission leaves before the next step.
    fn run(logged: bool, steps: &[u8]) {
        let (cache, policy) = if logged {
            TruncationFixture::new(1)
                .with_one_path()
                .open_drives(&["cache"])
        } else {
            ObjectCache::with_unlogged_disk(Admit::Memory)
        };
        let tiers = cache.tiers();
        let mut disk_full = false;
        let mut evictions = 0;
        for (index, &step) in steps.iter().enumerate() {
            let path = format!("file-{index}");
            let file = cache.resolve(path.as_bytes(), Some("v1"), 64).unwrap();
            disk_full &= logged;
            let direct = step % 3 == 0;
            let spill = step % 3 == 1;
            let retire = step & 4 != 0;
            let replace = step & 8 != 0;
            policy.set_admit(if direct { Admit::Disk } else { Admit::Memory });
            read_through(&cache, &file, &[step; 64], 0..64);
            let block = key(&file, 0);
            if !direct {
                let chunk = policy.pick_memory_victims(1)[0].chunk();
                let victim = tiers.memory_placement().victim(chunk, block);
                if retire {
                    tiers.forget_before_scan(block);
                } else {
                    evictions += 1;
                }
                if spill {
                    block_on(
                        tiers.write_disk_batch(vec![disk_writer::PendingWrite::Victim(victim)]),
                    );
                } else {
                    victim.evict();
                }
                // An abandoned queue entry must not count the same source again.
                tiers.memory_placement().victim(chunk, block).evict();
            }
            if direct || (spill && !retire) {
                disk_chunk(&cache, &file, 0);
                evictions += u64::from(disk_full);
                disk_full = true;
                if direct && retire {
                    if logged || !replace {
                        cache.forget_path(path.as_bytes(), PathRetirement::All);
                    } else {
                        // Replacement wins the race with the scan on a logless tier.
                        tiers.forget_before_scan(block);
                        drop(tiers.allocate_disk().unwrap());
                    }
                    disk_full = false;
                } else if replace {
                    drop(tiers.allocate_disk().unwrap());
                    evictions += 1;
                    disk_full = false;
                }
            }
            assert_eq!(
                cache.stats().evicted_blocks(),
                evictions,
                "logged={logged} step={index} {steps:?}"
            );
            assert_eq!(cache.check_at_rest().unwrap().len(), usize::from(disk_full));
        }
    }
}

#[test]
fn only_a_live_demotion_counts_as_an_eviction() {
    TestSchedule::check(EvictionTrace::race_demotion);
}

#[test]
fn live_eviction_conservation() {
    use arbtest::arbitrary::Unstructured;

    let check = |u: &mut Unstructured<'_>| {
        let seed = u.arbitrary()?;
        let steps: [u8; 12] = u.arbitrary()?;
        TestSchedule::fuzzed(seed, EvictionTrace::race_demotion);
        TestSchedule::fuzzed(seed, move || {
            for logged in [false, true] {
                EvictionTrace::run(logged, &steps);
            }
        });
        Ok(())
    };
    // Replay the retirement windows for demotion, memory cleanup, and disk replacement.
    arbtest::arbtest(check).seed(0x8d22_d20c_0001_0000);
    arbtest::arbtest(check);
}

#[test]
fn queued_and_batched_victims_count_only_the_first_live_eviction() {
    TestSchedule::once(|| {
        for batch in [false, true] {
            let (cache, policy) = ObjectCache::with_unlogged_disk(Admit::Memory);
            let tiers = cache.tiers();
            let memory = tiers.memory_placement();
            for (path, retire) in [(b"a", true), (b"b", false)] {
                let file = cache.resolve(path, Some("v1"), 64).unwrap();
                read_through(&cache, &file, &[7; 64], 0..64);
                let chunk = policy.pick_memory_victims(1)[0].chunk();
                let block = key(&file, 0);
                let victim = memory.victim(chunk, block);
                if retire {
                    tiers.forget_before_scan(block);
                }
                if batch {
                    block_on(
                        tiers.write_disk_batch(vec![disk_writer::PendingWrite::Victim(victim)]),
                    );
                } else {
                    victim.evict();
                }
                assert_eq!(
                    cache.check_at_rest().unwrap().len(),
                    usize::from(batch && !retire)
                );
                memory.victim(chunk, block).evict();
                assert_eq!(cache.stats().evicted_blocks(), u64::from(!retire));
            }
        }
    });
}

#[test]
fn a_failed_batch_evicts_even_the_victim_that_found_no_disk_chunk() {
    for fail_log in [false, true] {
        TestSchedule::once(move || {
            let fixture = TruncationFixture::new(1);
            let (cache, policy) = fixture
                .try_open(&["cache"], 2, None, Admit::Memory)
                .unwrap();
            let a = cache.resolve(b"a", Some("v1"), 64).unwrap();
            let b = cache.resolve(b"b", Some("v1"), 64).unwrap();
            for file in [&a, &b] {
                read_through(&cache, file, &[42; 64], 0..64);
            }
            // The first write holds the only disk chunk. The second victim has no slot.
            let victims = policy.pick_memory_victims(2);
            assert_eq!(victims.len(), 2);
            let batch = victims
                .into_iter()
                .zip([&a, &b])
                .map(|(victim, file)| {
                    disk_writer::PendingWrite::Victim(
                        cache
                            .tiers
                            .memory_placement()
                            .victim(victim.chunk(), key(file, 0)),
                    )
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
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
fn a_memory_admitted_block_evicts_and_drops_victim_when_memory_is_full_and_drive_lacks_headroom() {
    TestSchedule::once(|| {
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
        assert_eq!(cache.stats().evicted_blocks(), 1);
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
    TestSchedule::once(|| {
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
        assert_eq!(cache.stats().evicted_blocks(), 1);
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
    panic_on_admit: bool,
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

    fn on_admit(&self, _tier: Tier, _chunk: ChunkId, _block: BlockKey) {
        assert!(!self.panic_on_admit, "admission failed");
    }

    fn pick_memory_victims(&self, _count: usize) -> Vec<MemoryVictim> {
        Vec::new()
    }

    fn pick_disk_victims(&self, _count: usize) -> Vec<ChunkId> {
        Vec::new()
    }
}

#[test]
fn a_failed_fresh_admission_does_not_count_as_an_eviction() {
    use std::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;

    TestSchedule::once(|| {
        let policy = Arc::new(NoVictimsPolicy {
            panic_on_admit: true,
            ..Default::default()
        });
        let cache = ObjectCache::new(NonZeroU32::MIN, None, policy).unwrap();
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                read_through(&cache, &file, &[7; 64], 0..64);
            }))
            .is_err()
        );
        assert_eq!(cache.stats().evicted_blocks(), 0);
        assert!(cache.check_at_rest().unwrap().is_empty());
    });
}

#[test]
fn wait_until_at_rest_returns_the_first_invariant_error() {
    TestSchedule::once(|| {
        // Only the first check sees the invalid bit. A retry hides the error.
        let policy = Arc::new(NoVictimsPolicy {
            occupied_once: Mutex::new(Some(vec![ChunkId::new(1)])),
            ..Default::default()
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
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
    TestSchedule::check(|| {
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
    TestSchedule::once(|| {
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

#[cfg(feature = "object-store")]
#[test]
fn retired_reader_pinned_chunk_does_not_abort_memory_eviction_rounds() {
    TestSchedule::once(|| {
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
        cache.forget_path(b"a", PathRetirement::All);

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
