use super::*;

#[test]
fn an_opened_file_reads_through_the_cache() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(file.meta().size, 2 * MIB);
        assert_eq!(inner.take_asked(), [Asked::Head]);
        let bytes = block_on(file.read(10..MIB + 10, None)).unwrap();
        assert_eq!(bytes, data.slice(10..MIB as usize + 10));
        assert_eq!(inner.take_asked(), [bounded(0..2 * MIB)]);
        let bytes = block_on(file.read(5..2 * MIB, None)).unwrap();
        assert_eq!(bytes, data.slice(5..));
        assert_eq!(get_range(&store, &path, 5..15), data.slice(5..15));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        let bytes = block_on(file.read(MIB..10 * MIB, None)).unwrap();
        assert_eq!(bytes, data.slice(MIB as usize..));
        assert!(block_on(file.read(3 * MIB..3 * MIB + 1, None)).is_err());
    });
}

#[test]
fn a_listed_file_opens_without_a_head() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);
        let listed = block_on(inner.head(&path)).unwrap();
        inner.take_asked();

        let file = store.open_listed(listed);
        assert_eq!(
            block_on(file.read(10..20, None)).unwrap(),
            data.slice(10..20)
        );
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
        assert_eq!(
            get_range(&store, &path, MIB..MIB + 1),
            data.slice(MIB as usize..MIB as usize + 1)
        );
        assert_eq!(inner.take_asked(), [bounded(MIB..2 * MIB)]);
    });
}

#[test]
fn a_file_with_no_e_tag_is_read_from_the_store_aligned() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let data = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &data);
        let listed = ObjectMeta {
            e_tag: None,
            ..block_on(inner.head(&path)).unwrap()
        };
        inner.take_asked();

        let file = store.open_listed(listed);
        for _ in 0..2 {
            let bytes = block_on(file.read(4097..MIB + 3, None)).unwrap();
            assert_eq!(bytes, data.slice(4097..MIB as usize + 3));
            assert!(agrees_with_its_offset(&bytes, 4097));
            assert_eq!(inner.take_asked(), [bounded(4097..MIB + 3)]);
        }
    });
}

#[test]
fn an_opened_file_changed_since_fails_to_read() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("a");
        let old = file_bytes(2 * MIB, 0);
        put(inner.as_ref(), &path, &old);
        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(block_on(file.read(0..10, None)).unwrap(), old.slice(0..10));

        put(inner.as_ref(), &path, &file_bytes(2 * MIB, 1));
        // Block 1 is remote: its fetch, on the old e_tag, finds the new file.
        let error = block_on(file.read(MIB..MIB + 10, None)).unwrap_err();
        assert!(
            matches!(error, object_store::Error::Precondition { .. }),
            "{error}"
        );
    });
}

#[test]
fn an_opened_files_intent_reaches_both_policies() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let (_dir, store, _inner, remote_reads, data) = planned_by(&reads, Admit::Memory);
        let file = block_on(store.open(&Path::from("a"))).unwrap();
        let bytes = block_on(file.read(0..MIB, Some(ReadIntent::Latency))).unwrap();
        assert_eq!(bytes, data.slice(0..MIB as usize));
        assert_eq!(*reads.intents.lock().unwrap(), [Some(ReadIntent::Latency)]);
        assert_eq!(
            *remote_reads.lock().unwrap(),
            [(0, Some(ReadIntent::Latency), true)]
        );
    });
}

#[test]
fn the_default_read_policy_sends_one_get_for_cold_parquet_and_vortex_tails() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        // Yield once on each GET so any duplicate racer gets polled and counted.
        inner.answer_gets_late(true);
        let size = 3 * MIB + MIB / 2;
        let data = file_bytes(size, 11);

        for name in ["data/tail.parquet", "data/tail.vortex"] {
            let path = Path::from(name);
            put(inner.as_ref(), &path, &data);
            inner.take_asked();
            let tail = size - 100..size;
            assert_eq!(
                get_range(&store, &path, tail.clone()),
                data.slice(tail.start as usize..tail.end as usize)
            );
            assert_eq!(
                inner.take_asked(),
                [Asked::Head, bounded(3 * MIB..size)],
                "cold tail on {name} sends one GET, not a duplicate race"
            );
        }

        for name in ["data/whole.parquet", "data/whole.vortex"] {
            let path = Path::from(name);
            put(inner.as_ref(), &path, &data);
            inner.take_asked();
            assert_eq!(get_range(&store, &path, 0..size), data);
            assert_eq!(
                inner.take_asked(),
                [Asked::Head, bounded(0..size)],
                "cold run crossing file_size - 2 MiB on {name} stays one GET without splitting"
            );
        }
    });
}

#[test]
fn racing_footers_races_cold_tails_when_opted_in() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        inner.answer_gets_late(true);
        let two = std::num::NonZeroU8::new(2).unwrap();
        let store = dir
            .builder(&inner)
            .with_read_policy(FetchRuns::racing_footers(two))
            .build()
            .unwrap();
        let size = 3 * MIB + MIB / 2;
        let data = file_bytes(size, 13);
        let tail = size - 100..size;

        for (name, intent, expected_gets) in [
            ("data/normal.parquet", None, 2),
            ("data/normal.vortex", None, 2),
            ("data/latency.vortex", Some(ReadIntent::Latency), 2),
            ("data/throughput.parquet", Some(ReadIntent::Throughput), 1),
            ("data/warm.vortex", Some(ReadIntent::Warm), 1),
        ] {
            let path = Path::from(name);
            put(inner.as_ref(), &path, &data);
            inner.take_asked();
            let file = block_on(store.open(&path)).unwrap();
            let bytes = block_on(file.read(tail.clone(), intent)).unwrap();
            assert_eq!(bytes, data.slice(tail.start as usize..tail.end as usize));
            let mut expected = vec![Asked::Head];
            expected.resize(1 + expected_gets, bounded(3 * MIB..size));
            assert_eq!(
                inner.take_asked(),
                expected,
                "{name} with {intent:?} sends {expected_gets} GET(s)"
            );
        }
    });
}

#[test]
fn warm_single_chunk_file_handle_read_is_zero_copy_and_aligned() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("hot");
        let size = 2 * MIB + 100;
        let data = file_bytes(size, 0);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        // Warm blocks 0 and 1 into RAM.
        let cold = block_on(file.read(0..2 * MIB, None)).unwrap();
        assert_eq!(cold, data.slice(..2 * MIB as usize));
        drop(cold);
        inner.take_asked();

        let cache_store = store.cache_store();
        let owned = cache_store.owned().unwrap();
        for range in [0..4096, 100..4200, 4095..4097, MIB + 3..MIB + 4099] {
            let bytes = block_on(file.read(range.clone(), None)).unwrap();
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
            assert!(agrees_with_its_offset(&bytes, range.start), "{range:?}");
            assert_eq!(inner.take_asked(), Vec::<Asked>::new());
            // The returned slice pins a resident chunk in memory rather than copying.
            let held = owned
                .check_at_rest()
                .expect_err("zero-copy Bytes holds chunk pin until dropped");
            assert!(
                matches!(
                    held,
                    crate::cache::storage::AtRestError::ChunkHeld {
                        tier: Tier::Memory,
                        ..
                    }
                ),
                "{held}"
            );
            drop(bytes);
            owned.check_at_rest().unwrap();
        }

        // Warm multi-chunk and mixed RAM + remote reads also preserve 4 KiB offset alignment.
        for range in [100..MIB + 50, MIB + 13..size] {
            let bytes = block_on(file.read(range.clone(), None)).unwrap();
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
            assert!(agrees_with_its_offset(&bytes, range.start), "{range:?}");
            drop(bytes);
            owned.check_at_rest().unwrap();
        }
    });
}

#[test]
fn a_scan_larger_than_memory_hits_disk_on_the_second_pass() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(8 * MIB)
            .with_disk_file(dir.path().join("cache"), 24 * MIB)
            .with_log_file(dir.path().join("cache.log"))
            .build()
            .unwrap();
        let path = Path::from("scan.parquet");
        let size = 12 * MIB;
        let data = file_bytes(size, 5);
        put(inner.as_ref(), &path, &data);

        assert_eq!(get_range(&store, &path, 0..size), data);
        assert!(
            !inner.take_asked().is_empty(),
            "first pass fetched from remote"
        );

        assert_eq!(get_range(&store, &path, 0..size), data);
        assert_eq!(
            inner.take_asked(),
            Vec::<Asked>::new(),
            "second pass hits memory and disk with zero remote GETs"
        );
        store
            .cache_store()
            .owned()
            .unwrap()
            .check_at_rest()
            .unwrap();
    });
}

#[test]
fn try_read_memory_returns_none_on_cold_miss_without_io() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let store = dir
            .builder(&inner)
            .with_read_policy(reads.clone())
            .build()
            .unwrap();
        let path = Path::from("cold");
        let data = file_bytes(2 * MIB, 11);
        put(inner.as_ref(), &path, &data);
        let listed = block_on(inner.head(&path)).unwrap();
        inner.take_asked();

        let file = store.open_listed(listed);
        assert_eq!(file.try_read_memory(10..200), None);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new(), "no network I/O");
        assert_eq!(reads.heard(), Vec::<Heard>::new(), "no disk or GET I/O");
        assert_eq!(
            block_on(store.known_size(&path)),
            None,
            "path table untouched on cold probe"
        );
    });
}

#[test]
fn try_read_memory_serves_single_and_multi_block_ram_hits_aligned() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let store = dir
            .builder(&inner)
            .with_read_policy(reads.clone())
            .build()
            .unwrap();
        let path = Path::from("warm");
        let size = 3 * MIB + 700;
        let data = file_bytes(size, 12);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(block_on(file.read(0..size, None)).unwrap(), data);
        inner.take_asked();
        reads.heard.lock().unwrap().clear();

        let cache_store = store.cache_store();
        let owned = cache_store.owned().unwrap();
        for range in [
            0..1,
            100..500,
            4095..4097,
            MIB + 17..MIB + 4200,
            100..2 * MIB + 50,
            3 * MIB + 3..size,
        ] {
            let bytes = file
                .try_read_memory(range.clone())
                .unwrap_or_else(|| panic!("expected RAM hit for {range:?}"));
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
            assert!(agrees_with_its_offset(&bytes, range.start), "{range:?}");
            let single_block = range.start / MIB == (range.end - 1) / MIB;
            if single_block {
                let held = owned
                    .check_at_rest()
                    .expect_err("single-block try_read_memory pins chunk zero-copy until dropped");
                assert!(
                    matches!(
                        held,
                        crate::cache::storage::AtRestError::ChunkHeld {
                            tier: Tier::Memory,
                            ..
                        }
                    ),
                    "{held}"
                );
            } else {
                owned.check_at_rest().unwrap();
            }
            drop(bytes);
            owned.check_at_rest().unwrap();
        }
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        assert_eq!(reads.heard(), Vec::<Heard>::new());
    });
}

#[test]
fn try_read_memory_returns_none_for_partial_ram_and_disk_resident_blocks() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let reads = ScriptedReads::new(|read| FetchRuns::default().plan(read));
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| match read.block().index() {
                    0 => Admit::Memory,
                    1 => Admit::Disk,
                    _ => Admit::Memory,
                })
            })
            .with_read_policy(reads.clone())
            .build()
            .unwrap();
        let path = Path::from("tiers");
        let data = file_bytes(3 * MIB, 13);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(
            block_on(file.read(0..2 * MIB, None)).unwrap(),
            data.slice(0..2 * MIB as usize)
        );
        store.cache_store().owned().unwrap().wait_for_disk_writes();
        inner.take_asked();
        reads.heard.lock().unwrap().clear();

        // Block 0 is in RAM: hits synchronously.
        let hit = file.try_read_memory(10..200).unwrap();
        assert_eq!(hit, data.slice(10..200));
        assert!(agrees_with_its_offset(&hit, 10));

        // Block 1 is on disk: must return None with 0 disk reads and 0 GETs.
        assert_eq!(file.try_read_memory(MIB + 10..MIB + 200), None);
        // Spanning RAM block 0 + disk block 1: must return None with 0 I/O.
        assert_eq!(file.try_read_memory(MIB - 10..MIB + 10), None);
        // Cold block 2: must return None with 0 I/O.
        assert_eq!(file.try_read_memory(2 * MIB..2 * MIB + 10), None);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
        assert_eq!(reads.heard(), Vec::<Heard>::new());
    });
}

#[test]
fn try_read_memory_handles_missing_etag_clamping_and_invalid_ranges() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let (_dir, store, inner) = t4_caching();
        let path = Path::from("edges");
        let data = file_bytes(2 * MIB, 14);
        put(inner.as_ref(), &path, &data);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(block_on(file.read(0..2 * MIB, None)).unwrap(), data);
        inner.take_asked();

        // Clamped past EOF matches FileHandle::read.
        let clamped = file.try_read_memory(MIB + 5..10 * MIB).unwrap();
        assert_eq!(clamped, data.slice(MIB as usize + 5..));
        assert!(agrees_with_its_offset(&clamped, MIB + 5));

        // Invalid / out-of-bounds / empty ranges return Err on FileHandle::read and None here.
        #[allow(clippy::reversed_empty_ranges)]
        for range in [20..10, 10..10, 0..0, 2 * MIB..2 * MIB + 1, 3 * MIB..4 * MIB] {
            assert!(
                block_on(file.read(range.clone(), None)).is_err(),
                "{range:?}"
            );
            assert_eq!(file.try_read_memory(range.clone()), None, "{range:?}");
        }
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Missing e_tag always returns None without touching the store.
        let no_etag_path = Path::from("no_etag");
        put(inner.as_ref(), &no_etag_path, &data);
        let no_etag = ObjectMeta {
            e_tag: None,
            ..block_on(inner.head(&no_etag_path)).unwrap()
        };
        inner.take_asked();
        let uncacheable = store.open_listed(no_etag);
        assert_eq!(uncacheable.try_read_memory(0..10), None);
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());
    });
}

#[test]
fn bypass_fetches_exact_range_without_widening_or_caching() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass))
            .build()
            .unwrap();
        let path = Path::from("vectors.vortex");
        let size = 2 * MIB + 300;
        let data = file_bytes(size, 15);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        for range in [
            100..5000,
            MIB - 500..MIB + 500,
            2 * MIB + 50..2 * MIB + 200,
            4095..4097,
        ] {
            let bytes = block_on(file.read(range.clone(), None)).unwrap();
            assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
            assert!(agrees_with_its_offset(&bytes, range.start), "{range:?}");
            assert_eq!(inner.take_asked(), [bounded(range.clone())], "{range:?}");
            assert_eq!(
                file.try_read_memory(range.clone()),
                None,
                "bypassed bytes are not cached"
            );
        }
        let cache_store = store.cache_store();
        assert_eq!(cache_store.owned().unwrap().check_at_rest().unwrap(), []);
    });
}

#[test]
fn bypass_serves_warm_ram_and_disk_hits_without_remote_gets() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| {
                    let len = read.read().end - read.read().start;
                    if len <= 4096 {
                        Admit::Bypass
                    } else if read.block().index() == 0 {
                        Admit::Memory
                    } else {
                        Admit::Disk
                    }
                })
            })
            .build()
            .unwrap();
        let path = Path::from("hybrid");
        let data = file_bytes(3 * MIB, 16);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();

        // Warm block 0 (RAM) and block 1 (Disk); leave block 2 cold.
        assert_eq!(
            block_on(file.read(0..2 * MIB, None)).unwrap(),
            data.slice(0..2 * MIB as usize)
        );
        store.cache_store().owned().unwrap().wait_for_disk_writes();
        inner.take_asked();

        // Small point reads on block 0 (RAM) and block 1 (Disk) hit cache: 0 GETs.
        let ram_hit = block_on(file.read(123..500, None)).unwrap();
        assert_eq!(ram_hit, data.slice(123..500));
        assert!(agrees_with_its_offset(&ram_hit, 123));

        let disk_hit = block_on(file.read(MIB + 77..MIB + 400, None)).unwrap();
        assert_eq!(disk_hit, data.slice(MIB as usize + 77..MIB as usize + 400));
        assert!(agrees_with_its_offset(&disk_hit, MIB + 77));
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Small point read on cold block 2 bypasses with exact range.
        let cold = block_on(file.read(2 * MIB + 100..2 * MIB + 500, None)).unwrap();
        assert_eq!(
            cold,
            data.slice(2 * MIB as usize + 100..2 * MIB as usize + 500)
        );
        assert!(agrees_with_its_offset(&cold, 2 * MIB + 100));
        assert_eq!(inner.take_asked(), [bounded(2 * MIB + 100..2 * MIB + 500)]);
    });
}

#[test]
fn bypass_coalesces_with_in_flight_block_fetch() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| {
                    if read.read().end - read.read().start <= 4096 {
                        Admit::Bypass
                    } else {
                        Admit::Memory
                    }
                })
            })
            .build()
            .unwrap();
        let path = Path::from("coalesce");
        let data = file_bytes(MIB, 17);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        inner.answer_gets_late(true);
        // First read starts a caching 1 MiB fetch; second read would bypass on cold miss,
        // but must coalesce with the in-flight 1 MiB fetch instead of issuing a second GET.
        let (caching, point) = block_on(join(file.read(0..MIB, None), file.read(500..1500, None)));
        assert_eq!(caching.unwrap(), data);
        let point = point.unwrap();
        assert_eq!(point, data.slice(500..1500));
        assert!(agrees_with_its_offset(&point, 500));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);
    });
}

#[test]
fn bypass_does_not_claim_in_flight_block_slot() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| {
                    if read.read().end - read.read().start <= 4096 {
                        Admit::Bypass
                    } else {
                        Admit::Memory
                    }
                })
            })
            .build()
            .unwrap();
        let path = Path::from("no_claim");
        let data = file_bytes(MIB, 18);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        // Gate the bypass GET so it stays in flight while a caching read runs for the same block.
        let (entered, open) = inner.gate_next_get_signaled();
        let bypass_file = file.clone();
        let (bypass_done, bypass_rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = bypass_done.send(block_on(bypass_file.read(100..500, None)).unwrap());
        });
        entered.recv().unwrap();

        // Caching read must NOT block on the bypassed read: no in-flight slot was claimed.
        let cached = block_on(file.read(0..MIB, None)).unwrap();
        assert_eq!(cached, data);
        assert_eq!(store.cache_store().owned().unwrap().waiting_reads(), 0);

        drop(open);
        let bypassed = bypass_rx.recv().unwrap();
        assert_eq!(bypassed, data.slice(100..500));
        assert!(agrees_with_its_offset(&bypassed, 100));
        assert_eq!(inner.take_asked(), [bounded(100..500), bounded(0..MIB)]);
    });
}

#[test]
fn bypass_handles_mixed_cached_remote_and_exact_ranges_aligned() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| match read.block().index() {
                    0 | 3 => Admit::Bypass,
                    _ => Admit::Memory,
                })
            })
            .build()
            .unwrap();
        let path = Path::from("mixed");
        let data = file_bytes(4 * MIB, 19);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();

        // Warm block 1 in RAM; leave blocks 0 (Bypass), 2 (Memory), 3 (Bypass) cold.
        assert_eq!(
            block_on(file.read(MIB..2 * MIB, None)).unwrap(),
            data.slice(MIB as usize..2 * MIB as usize)
        );
        inner.take_asked();

        let range = 500..3 * MIB + 700;
        let bytes = block_on(file.read(range.clone(), None)).unwrap();
        assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
        assert!(agrees_with_its_offset(&bytes, range.start));

        let mut asked = inner.take_asked();
        asked.sort_by_key(|item| format!("{item:?}"));
        let mut expected = vec![
            bounded(500..MIB),
            bounded(2 * MIB..3 * MIB),
            bounded(3 * MIB..3 * MIB + 700),
        ];
        expected.sort_by_key(|item| format!("{item:?}"));
        assert_eq!(asked, expected);

        // Block 2 was cached in RAM; blocks 0 and 3 were bypassed and not cached.
        assert!(file.try_read_memory(2 * MIB..2 * MIB + 64).is_some());
        assert_eq!(file.try_read_memory(500..600), None);
        assert_eq!(file.try_read_memory(3 * MIB..3 * MIB + 64), None);
    });
}

#[test]
fn bypass_invalidates_known_files_on_precondition_and_not_found() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass))
            .build()
            .unwrap();
        let path = Path::from("changing.vortex");
        let v1 = file_bytes(2 * MIB, 20);
        put(inner.as_ref(), &path, &v1);

        let file = block_on(store.open(&path)).unwrap();
        assert_eq!(
            block_on(file.read(100..500, None)).unwrap(),
            v1.slice(100..500)
        );
        inner.take_asked();

        // Overwrite behind the cache -> Precondition invalidates KnownFiles.
        let v2 = file_bytes(2 * MIB, 21);
        put(inner.as_ref(), &path, &v2);
        let err = block_on(file.read(100..500, None)).unwrap_err();
        assert!(
            matches!(err, object_store::Error::Precondition { .. }),
            "{err}"
        );
        inner.take_asked();

        // Next open HEADs and sees v2.
        let file_v2 = block_on(store.open(&path)).unwrap();
        assert_eq!(
            block_on(file_v2.read(100..500, None)).unwrap(),
            v2.slice(100..500)
        );
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(100..500)]);

        // Delete behind the cache -> NotFound invalidates KnownFiles.
        block_on(inner.delete(&path)).unwrap();
        let err = block_on(file_v2.read(100..500, None)).unwrap_err();
        assert!(matches!(err, object_store::Error::NotFound { .. }), "{err}");
        assert_eq!(inner.take_asked(), [bounded(100..500)]);

        // Re-create behind the cache -> next open HEADs v3 instead of using stale KnownFiles.
        let v3 = file_bytes(2 * MIB, 22);
        put(inner.as_ref(), &path, &v3);
        let file_v3 = block_on(store.open(&path)).unwrap();
        assert_eq!(
            block_on(file_v3.read(100..500, None)).unwrap(),
            v3.slice(100..500)
        );
        assert_eq!(inner.take_asked(), [Asked::Head, bounded(100..500)]);
    });
}

#[test]
fn clock_policy_with_bypass_below_routes_small_cold_reads_exact_and_caches_warm_or_large() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks())
                    .with_bypass_below(64 * 1024)
            })
            .build()
            .unwrap();
        let path = Path::from("vectors");
        let data = file_bytes(2 * MIB, 23);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        // Small cold read bypasses with exact byte range.
        let point = block_on(file.read(128..1024, None)).unwrap();
        assert_eq!(point, data.slice(128..1024));
        assert!(agrees_with_its_offset(&point, 128));
        assert_eq!(inner.take_asked(), [bounded(128..1024)]);
        assert_eq!(file.try_read_memory(128..1024), None);

        // Small read marked Warm caches block 0 in RAM.
        let warmed = block_on(file.read(128..1024, Some(ReadIntent::Warm))).unwrap();
        assert_eq!(warmed, data.slice(128..1024));
        assert_eq!(inner.take_asked(), [bounded(0..MIB)]);

        // Subsequent small read on block 0 hits RAM synchronously and asynchronously.
        let ram_probe = file.try_read_memory(256..512).unwrap();
        assert_eq!(ram_probe, data.slice(256..512));
        assert!(agrees_with_its_offset(&ram_probe, 256));
        assert_eq!(
            block_on(file.read(256..512, None)).unwrap(),
            data.slice(256..512)
        );
        assert_eq!(inner.take_asked(), Vec::<Asked>::new());

        // Read at or above threshold caches block 1 in RAM.
        let large = block_on(file.read(MIB..MIB + 64 * 1024, None)).unwrap();
        assert_eq!(large, data.slice(MIB as usize..MIB as usize + 64 * 1024));
        assert_eq!(inner.take_asked(), [bounded(MIB..2 * MIB)]);
        assert!(file.try_read_memory(MIB + 10..MIB + 50).is_some());
    });
}

#[test]
fn bypass_carves_read_policy_plan_around_bypassed_block() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        // Widens/merges across the whole read, including bypassed block 0.
        let widening =
            ScriptedReads::new(|read| ReadPlan::new(vec![PlannedGet::once(read.blocks())]));
        let store = dir
            .builder(&inner)
            .with_placement_policy(|tiers: TierSizes| {
                ScriptedPlacement::new(tiers, |read| match read.block().index() {
                    0 => Admit::Bypass,
                    _ => Admit::Memory,
                })
            })
            .with_read_policy(widening)
            .build()
            .unwrap();
        let path = Path::from("overlap_plan");
        let data = file_bytes(2 * MIB, 24);
        put(inner.as_ref(), &path, &data);
        let file = block_on(store.open(&path)).unwrap();
        inner.take_asked();

        let range = 500..2 * MIB;
        let bytes = block_on(file.read(range.clone(), None)).unwrap();
        assert_eq!(bytes, data.slice(range.start as usize..range.end as usize));
        assert!(agrees_with_its_offset(&bytes, range.start));

        // The overlapping 0..2 plan is carved around bypassed block 0, fetching block 1 whole
        // alongside block 0's exact bypass GET.
        let mut asked = inner.take_asked();
        asked.sort_by_key(|item| format!("{item:?}"));
        let mut expected = vec![bounded(500..MIB), bounded(MIB..2 * MIB)];
        expected.sort_by_key(|item| format!("{item:?}"));
        assert_eq!(asked, expected);

        assert_eq!(file.try_read_memory(500..600), None);
        assert!(file.try_read_memory(MIB..MIB + 64).is_some());
    });
}
