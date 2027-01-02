use super::*;
use crate::io::test_schedule::TestSchedule;

#[cfg(feature = "shuttle")]
#[test]
fn a_builder_needs_at_least_one_tier_and_valid_settings() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let store = || {
            dir.holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
        };
        let path = dir.path().join("cache");
        let incomplete = [
            store(),
            store().with_memory_capacity(0),
            store()
                .with_memory_capacity(MIB)
                .with_multiprocess_sharing(),
            store().with_memory_capacity(MIB).with_log_file(&path),
            dir.builder(&inner).with_queue_depth(0),
            dir.builder(&inner)
                .with_network_rate(0, Duration::from_secs(1)),
        ];
        for builder in incomplete {
            let error = builder.build().unwrap_err();
            assert!(matches!(error, crate::Error::InvalidArgument(_)), "{error}");
        }
        for bytes in [1, 512, MIB - 1] {
            let error = dir
                .builder(&inner)
                .with_memory_capacity(bytes)
                .build()
                .unwrap_err();
            assert!(matches!(error, crate::Error::InvalidArgument(_)), "{error}");
        }
        dir.builder(&inner)
            .with_memory_capacity(MIB)
            .build()
            .unwrap();
    });
}

#[test]
fn disk_only_cache_replays_cold_reads_and_write_through() {
    let data = file_bytes(MIB + 37, 17);
    TestSchedule::check(move || {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let builder = || {
            dir.holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_disk_file(dir.path().join("cache"), 5 * MIB)
            .with_log_file(dir.log())
            .with_direct_io(false)
            .with_write_through()
        };
        let cold = Path::from("cold");
        let single = Path::from("single");
        let multi = Path::from("multi");
        put(inner.as_ref(), &cold, &data);
        let store = builder().build().unwrap();
        assert_eq!(get_range(&store, &cold, 0..MIB + 37), data);
        inner.take_asked();
        put(&store, &single, &data.slice(..37));
        put(&store, &multi, &data);
        let check = |store: &T4Caching| {
            for (path, size) in [(&cold, MIB + 37), (&single, 37), (&multi, MIB + 37)] {
                let handle = block_on(store.open(path)).unwrap();
                assert!(handle.try_read_memory(0..37).is_none());
                assert_eq!(get_range(store, path, 0..size), data.slice(..size as usize));
            }
            assert!(
                inner
                    .take_asked()
                    .iter()
                    .all(|request| *request == Asked::Head)
            );
            let stats = store.stats();
            assert_eq!(stats.disk_used_bytes(), 5 * MIB);
            assert_eq!(stats.memory_capacity_bytes(), 0);
            assert_eq!(stats.memory_used_bytes(), 0);
            assert_eq!(stats.memory_pinned_bytes(), 0);
        };
        check(&store);
        block_on(store.shutdown()).unwrap();
        drop(store);
        check(&builder().with_memory_capacity(0).build().unwrap());
    });
}

#[test]
fn disk_only_memory_admission_requires_spill_permission() {
    struct Spill;

    impl PlacementPolicy for Spill {
        fn on_memory_hit(&self, _: ChunkId, _: &BlockRead<'_>) {
            unreachable!()
        }

        fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
            DiskHit::Stay
        }

        fn on_remote_read(&self, _: &BlockRead<'_>) -> Admit {
            Admit::Memory
        }

        fn on_admit(&self, tier: Tier, _: ChunkId, _: BlockKey) {
            assert_eq!(tier, Tier::Disk);
        }

        fn pick_memory_victims(&self, _: usize) -> Vec<MemoryVictim> {
            Vec::new()
        }

        fn pick_disk_victims(&self, _: usize) -> Vec<ChunkId> {
            Vec::new()
        }

        fn spill_to_disk_when_memory_full(&self) -> bool {
            true
        }
    }

    TestSchedule::check(|| {
        for spill in [false, true] {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let builder = dir
                .builder(&inner)
                .with_memory_capacity(0)
                .with_direct_io(false)
                .with_write_through();
            let store = if spill {
                builder.with_placement_policy(|_| Spill)
            } else {
                builder
                    .with_placement_policy(|tiers| ScriptedPlacement::new(tiers, |_| Admit::Memory))
            }
            .build()
            .unwrap();

            let cold = Path::from("cold");
            let written = Path::from("written");
            let data = Bytes::from_static(b"test");
            put(inner.as_ref(), &cold, &data);
            assert_eq!(get_range(&store, &cold, 0..4), data);
            assert_eq!(store.stats().disk_used_bytes(), u64::from(spill) * MIB);
            put(&store, &written, &data);
            store
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
            assert_eq!(store.stats().disk_used_bytes(), u64::from(spill) * 2 * MIB);
            let before = store.stats().remote_gets();
            for path in [&cold, &written] {
                assert_eq!(get_range(&store, path, 0..4), data);
            }
            assert_eq!(
                store.stats().remote_gets() - before,
                if spill { 0 } else { 2 }
            );
        }
    });
}

#[test]
fn extreme_network_rates_build_without_overflow() {
    TestSchedule::once(|| {
        let inner = Arc::new(CountingStore::default());
        let nanos_2_pow_65 = Duration::new(36_893_488_147, 419_103_232);
        assert_eq!(nanos_2_pow_65.as_nanos(), 1u128 << 65);
        for (rate, unloaded) in [(u64::MAX, Duration::MAX), (1u64 << 63, nanos_2_pow_65)] {
            let dir = CacheDirectory::new();
            dir.builder(&inner)
                .with_direct_io(false)
                .with_network_rate(rate, unloaded)
                .build()
                .unwrap();
        }
    });
}

#[test]
fn disk_eviction_and_landing_succeed_for_small_queue_depths() {
    let evict_data = file_bytes(32 * MIB, 11);
    let land_data = file_bytes(17 * MIB, 13);
    TestSchedule::check(move || {
        let open = |name: &str, mem: u64, queue_depth: u32, admit: Option<Admit>| {
            let dir = CacheDirectory::new();
            let inner = Arc::new(CountingStore::default());
            let mut builder = dir
                .holding(T4Caching::builder(
                    Arc::clone(&inner) as Arc<dyn ObjectStore>
                ))
                .with_memory_capacity(mem)
                .with_disk_file(dir.path().join(name), 32 * MIB)
                .with_queue_depth(queue_depth)
                .with_direct_io(false);
            if let Some(admit) = admit {
                builder = builder.with_placement_policy(move |tiers| {
                    ScriptedPlacement::new(tiers, move |_| admit)
                });
            }
            (dir, inner, builder.build().unwrap())
        };
        for queue_depth in [1, 15] {
            let (_dir, inner, store) = open("evict", 16 * MIB, queue_depth, None);
            let path = Path::from("evict");
            put(inner.as_ref(), &path, &evict_data);
            let read_block = |block: u64| {
                let range = block * MIB..block * MIB + 16;
                assert_eq!(
                    get_range(&store, &path, range.clone()),
                    evict_data.slice(range.start as usize..range.end as usize)
                );
            };
            (0..32).for_each(read_block);
            inner.take_asked();
            let hits = (0..32)
                .filter(|&block| {
                    read_block(block);
                    let hit = inner.take_asked().is_empty();
                    assert!(
                        block >= 16 || hit,
                        "original block {block} missed at queue_depth={queue_depth}"
                    );
                    hit
                })
                .count();
            assert!(
                hits > 16,
                "expected > 16 hits at queue_depth={queue_depth}, got {hits}"
            );

            let (_dir, inner, store) = open("land", MIB, queue_depth, Some(Admit::Disk));
            let path = Path::from("land");
            put(inner.as_ref(), &path, &land_data);
            assert_eq!(get_range(&store, &path, 0..17 * MIB), land_data);
            inner.take_asked();
            assert_eq!(get_range(&store, &path, 0..17 * MIB), land_data);
            assert!(
                inner.take_asked().is_empty(),
                "landed blocks missed at queue_depth={queue_depth}"
            );
        }
    });
}

/// By any path that names the file, another link too.
#[cfg(feature = "shuttle")]
#[test]
fn a_cache_file_has_one_owner() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let first = dir.builder(&inner).build().unwrap();

        let again = dir.builder(&inner).build().unwrap_err();
        assert!(matches!(again, crate::Error::Busy), "{again}");
        let link = dir.path().join("link");
        dir.file_system
            .link(&dir.path().join("cache"), &link)
            .unwrap();
        let through_link = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("other"), MIB)
            .with_disk_file(&link, MIB)
            .build()
            .unwrap_err();
        assert!(matches!(through_link, crate::Error::Busy), "{through_link}");

        drop(first);
        dir.builder(&inner).build().unwrap();
    });
}

/// Multi-file disk tiers reject unequal whole-block counts and stripe across matching files.
#[cfg(feature = "shuttle")]
#[test]
fn the_disk_tier_stripes_over_its_files() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let sizes = Arc::new(Mutex::new(None));
        let seen = Arc::clone(&sizes);
        let (first, second) = (dir.path().join("first"), dir.path().join("second"));
        let unequal = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(MIB)
            .with_disk_file(&first, 3 * MIB)
            .with_disk_file(&second, 5 * MIB)
            .build()
            .unwrap_err();
        assert!(
            matches!(unequal, crate::Error::InvalidArgument(_)),
            "{unequal}"
        );

        let store = dir
            .holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(MIB)
            .with_disk_file(&first, 3 * MIB)
            .with_disk_file(&second, 3 * MIB + 512 * 1024)
            .with_placement_policy(move |tiers: TierSizes| {
                *seen.lock().unwrap() = Some(tiers);
                ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks())
            })
            .build()
            .unwrap();
        let tiers = sizes.lock().unwrap().expect("build made the policy");
        assert_eq!(tiers.disk_chunks().unwrap().get(), 6);
        for file in [&first, &second] {
            let opened = dir.file_system.open_existing(file, false).unwrap();
            // Its owner's page and its chunks.
            assert_eq!(opened.size().unwrap(), crate::PAGE_SIZE_U64 + 3 * MIB);
        }

        // More blocks than memory holds, so most go to disk.
        let path = Path::from("data");
        let bytes = file_bytes(6 * MIB, 3);
        put(inner.as_ref(), &path, &bytes);
        for _ in 0..2 {
            for block in 0..6 {
                let range = block * MIB..(block + 1) * MIB;
                let read = get_range(&store, &path, range.clone());
                assert_eq!(read, bytes.slice(range.start as usize..range.end as usize));
            }
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_custom_policy_is_built_for_the_tiers() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let sizes = Arc::new(Mutex::new(None));
        let seen = Arc::clone(&sizes);
        let store = dir
            .builder(&inner)
            .with_placement_policy(move |tiers: TierSizes| {
                *seen.lock().unwrap() = Some(tiers);
                ClockPolicy::new(tiers.memory_chunks(), tiers.disk_chunks())
            })
            .build()
            .unwrap();
        let tiers = sizes.lock().unwrap().expect("build made the policy");
        assert_eq!(
            (tiers.memory_chunks(), tiers.disk_chunks().unwrap().get()),
            (4, 8)
        );

        let path = Path::from("a");
        let data = file_bytes(MIB, 0);
        put(inner.as_ref(), &path, &data);
        assert_eq!(get_range(&store, &path, 0..MIB), data);
    });
}

#[test]
fn builder_rejects_zero_max_log_bytes_and_formats_debug() {
    TestSchedule::once(|| {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let builder = dir.builder(&inner).with_max_log_bytes(0);
        let debug = format!("{builder:?}");
        assert!(
            debug.contains("max_log_bytes: 0"),
            "Debug output should include max_log_bytes: {debug}"
        );
        let error = builder.build().unwrap_err();
        assert!(
            matches!(
                error,
                crate::Error::InvalidArgument("max log bytes must be > 0")
            ),
            "unexpected error: {error}"
        );
    });
}

/// End-to-end adapter smoke test for `T4Caching::builder().with_max_log_bytes(...)`
/// (detailed compaction edge cases are covered in `cache::storage::cache_store::tests`).
#[test]
fn t4_caching_online_log_compaction_recovers_warm_after_abrupt_drop() {
    const OBJECTS: usize = 20;
    const MAX_LOG_BYTES: u64 = 1024;
    let payloads: Vec<Bytes> = (0..OBJECTS)
        .map(|i| file_bytes(MIB, ((i * 29 + 7) % 251) as u8))
        .collect();
    let paths: Vec<Path> = (0..OBJECTS)
        .map(|i| Path::from(format!("compact-smoke/object-{i:03}-padding-path.parquet")))
        .collect();

    TestSchedule::once(move || {
        let dir = CacheDirectory::new();
        let inner = Arc::new(CountingStore::default());
        let mut metas = Vec::with_capacity(OBJECTS);
        for i in 0..OBJECTS {
            put(inner.as_ref(), &paths[i], &payloads[i]);
            metas.push(block_on(inner.head(&paths[i])).unwrap());
        }
        let open = || {
            dir.holding(T4Caching::builder(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ))
            .with_memory_capacity(2 * MIB)
            .with_disk_file(dir.path().join("cache"), 4 * MIB)
            .with_log_file(dir.log())
            .with_max_log_bytes(MAX_LOG_BYTES)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
        };

        let cache = open();
        let mut prev_len = dir.file_len(&dir.log());
        let mut compactions = 0usize;
        for i in 0..OBJECTS {
            let bytes = block_on(cache.open_listed(metas[i].clone()).read(0..MIB, None)).unwrap();
            cache
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
            assert_eq!(bytes, payloads[i]);
            let len = dir.file_len(&dir.log());
            if len < prev_len {
                compactions += 1;
            }
            prev_len = len;
        }
        assert!(
            compactions >= 1,
            "expected online compaction, saw {compactions}"
        );
        cache
            .cache_store()
            .local_cache()
            .unwrap()
            .abandon_persistence();
        assert!(!cache.stats().persistence_healthy());
        drop(cache);
        inner.take_asked();

        let restarted = open();
        let recovered: Vec<usize> = (0..OBJECTS)
            .filter(|&i| block_on(restarted.known_size(&paths[i])).is_some())
            .collect();
        assert!(
            recovered.len() >= 3,
            "expected at least 3 warm resident disk blocks after abrupt drop, got {}",
            recovered.len()
        );
        for i in recovered {
            let bytes =
                block_on(restarted.open_listed(metas[i].clone()).read(0..MIB, None)).unwrap();
            assert_eq!(bytes, payloads[i]);
        }
        assert_eq!(inner.take_asked(), [], "warm blocks must serve with 0 GETs");
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn shortened_log_in_read_only_dir_starts_cold_and_never_serves_reused_chunk_bytes() {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePerms<'a>(&'a std::path::Path);
    impl Drop for RestorePerms<'_> {
        fn drop(&mut self) {
            drop(std::fs::set_permissions(
                self.0,
                std::fs::Permissions::from_mode(0o755),
            ));
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("cache");
    let log_dir = dir.path().join("logs");
    std::fs::create_dir(&log_dir).unwrap();
    let log_path = log_dir.join("cache.log");
    let inner = Arc::new(CountingStore::default());

    let path_a = Path::from("reuse-a");
    let path_c = Path::from("reuse-c");
    let data_a = Bytes::from(vec![0x61u8; MIB as usize]);
    let data_c = Bytes::from(vec![0x63u8; MIB as usize]);
    put(inner.as_ref(), &path_a, &data_a);
    put(inner.as_ref(), &path_c, &data_c);

    let open = || {
        T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(MIB)
            .with_disk_file(&cache_path, MIB)
            .with_log_file(&log_path)
            .with_max_log_bytes(256)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };

    let store = open();
    assert_eq!(get_range(&store, &path_a, 0..MIB), data_a);
    store
        .cache_store()
        .local_cache()
        .unwrap()
        .wait_for_disk_writes();
    // Flush A's `Add` into a committed record on disk before reusing chunk 0 for C.
    store
        .cache_store()
        .local_cache()
        .unwrap()
        .flush_persistence_log();
    let len_after_a = std::fs::metadata(&log_path).unwrap().len();
    let base_after_a = ObjectCache::replay_log(&log_path, &cache_path, 1).unwrap();
    assert_eq!(base_after_a.versions().len(), 1);
    assert_eq!(base_after_a.versions()[0].path(), b"reuse-a");

    // Reuse the sole disk chunk for C (flushing `[Path(C), Free(0)]` as the next record), then
    // cut that record to a 4-byte torn tail so startup replay would still accept A at chunk 0!
    assert_eq!(get_range(&store, &path_c, 0..MIB), data_c);
    store
        .cache_store()
        .local_cache()
        .unwrap()
        .wait_for_disk_writes();

    let shortened = std::fs::OpenOptions::new()
        .write(true)
        .open(&log_path)
        .unwrap();
    shortened.set_len(len_after_a + 4).unwrap();
    drop(shortened);

    // Precondition: before compaction cleanup, startup replay still accepts the torn-tail prefix
    // naming `reuse-a` at chunk 0 (which physically holds `data_c`).
    let damaged_base = ObjectCache::replay_log(&log_path, &cache_path, 1).unwrap();
    assert_eq!(damaged_base.versions().len(), 1);
    assert_eq!(damaged_base.versions()[0].path(), b"reuse-a");

    let _guard = RestorePerms(&log_dir);
    std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

    for step in 0..8usize {
        let p = Path::from(format!("trigger-compact-{step:02}-padding-path"));
        put(inner.as_ref(), &p, &data_c);
        assert_eq!(get_range(&store, &p, 0..MIB), data_c);
        store
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();
    }
    assert!(
        log_path.exists(),
        "0555 directory prevented unlink during compaction"
    );
    drop(store);
    std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        ObjectCache::replay_log(&log_path, &cache_path, 1).is_none(),
        "compaction cleanup must invalidate the damaged log even when unlink fails"
    );

    inner.take_asked();
    let reopened = open();
    assert_eq!(get_range(&reopened, &path_a, 0..MIB), data_a);
    assert_eq!(inner.take_asked(), [Asked::Head, bounded(0..MIB)]);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn replaced_log_snapshot_detected_during_compaction_forces_cold_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("cache");
    let log_dir = dir.path().join("logs");
    std::fs::create_dir(&log_dir).unwrap();
    let log_path = log_dir.join("cache.log");
    let inner = Arc::new(CountingStore::default());

    let path_a = Path::from("reuse-a");
    let path_c = Path::from("reuse-c");
    let data_a = Bytes::from(vec![0x61u8; MIB as usize]);
    let data_c = Bytes::from(vec![0x63u8; MIB as usize]);
    put(inner.as_ref(), &path_a, &data_a);
    put(inner.as_ref(), &path_c, &data_c);

    let open = || {
        T4Caching::builder(Arc::clone(&inner) as Arc<dyn ObjectStore>)
            .with_memory_capacity(MIB)
            .with_disk_file(&cache_path, MIB)
            .with_log_file(&log_path)
            .with_max_log_bytes(256)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };

    let store = open();
    assert_eq!(get_range(&store, &path_a, 0..MIB), data_a);
    store
        .cache_store()
        .local_cache()
        .unwrap()
        .wait_for_disk_writes();
    store
        .cache_store()
        .local_cache()
        .unwrap()
        .flush_persistence_log();

    let snapshot = dir.path().join("saved.log");
    std::fs::copy(&log_path, &snapshot).unwrap();

    // Overwrite chunk 0 with C, then replace the log pathname with the pre-reuse snapshot.
    assert_eq!(get_range(&store, &path_c, 0..MIB), data_c);
    store
        .cache_store()
        .local_cache()
        .unwrap()
        .wait_for_disk_writes();
    std::fs::rename(&snapshot, &log_path).unwrap();

    for step in 0..8usize {
        let p = Path::from(format!("trigger-compact-{step:02}-padding-path"));
        put(inner.as_ref(), &p, &data_c);
        assert_eq!(get_range(&store, &p, 0..MIB), data_c);
        store
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();
    }
    assert!(!store.stats().persistence_healthy());
    assert!(!store.stats().disk_healthy());
    drop(store);

    inner.take_asked();
    let reopened = open();
    assert_eq!(get_range(&reopened, &path_a, 0..MIB), data_a);
    assert_eq!(
        inner.take_asked(),
        [Asked::Head, bounded(0..MIB)],
        "detected log replacement must clear owner stamps so restart fetches A cold"
    );
}

#[test]
fn stats_follow_disk_admission_invalidation_and_clean_shutdown() {
    TestSchedule::check(|| {
        let inner = Arc::new(CountingStore::default());
        let dir = CacheDirectory::new();
        let store = dir
            .builder(&inner)
            .with_max_tracked_paths(3)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap();
        let path = Path::from("data");
        let data = file_bytes(64, 1);
        put(inner.as_ref(), &path, &data);
        assert_eq!(get_range(&store, &path, 0..64), data);
        let warm = store.stats();
        assert_eq!(warm.disk_capacity_bytes(), 8 * MIB);
        assert_eq!(warm.disk_used_bytes(), MIB);
        assert_eq!(warm.memory_used_bytes(), 0);
        assert_eq!(warm.tracked_paths(), 1);
        assert_eq!(store.known_files_len(), 1);
        assert_eq!(store.known_files_capacity(), 3);
        assert_eq!(warm.remote_gets(), 1);
        assert_eq!(warm.remote_bytes_read(), 64);
        block_on(store.invalidate(&path));
        let empty = store.stats();
        assert_eq!(store.known_files_len(), 0);
        assert_eq!(empty.tracked_paths(), 0);
        assert_eq!(empty.disk_used_bytes(), 0);
        assert_eq!(empty.evicted_blocks(), 0);
        block_on(store.shutdown()).unwrap();
        let closed = store.stats();
        assert!(closed.disk_healthy());
        assert!(closed.persistence_healthy());
        let cache = store.cache_store();
        assert!(!cache.local_cache().unwrap().persistence_throttled());
    });
}
