#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use super::*;

#[test]
fn sparse_batch_reservations_preserve_drive_headroom_reserve() {
    for striped_files in [1usize, 2usize] {
        let sim = Simulation::manual(17 + striped_files as u64);
        let bytes = PatternBuilder::bytes(90 + striped_files as u8, BLOCK as usize);
        let store = ReferenceStore::new(
            ["a", "b", "c"].map(|k| (k.into(), Some("v1".into()), bytes.clone())),
        );
        let mut builder = RemoteCache::builder(store)
            .with_memory_capacity(BLOCK)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim);
        for idx in 0..striped_files {
            builder = builder.with_disk_file(format!("reserve-{idx}.cache"), 4 * BLOCK);
        }
        let cache = builder.build().unwrap();
        let exec = LocalExecutor::new(sim.clone());

        sim.set_free_space(Some(66 * BLOCK));
        exec.drive(async {
            let [file_a, file_b, file_c] =
                ["a", "b", "c"].map(|k| cache.open(k, Some("v1".into()), BLOCK));
            let (ra, rb, rc) = futures_util::future::join3(
                file_a.read(0..BLOCK, None),
                file_b.read(0..BLOCK, None),
                file_c.read(0..BLOCK, None),
            )
            .await;
            assert_eq!(
                (ra.unwrap(), rb.unwrap(), rc.unwrap()),
                (bytes.clone(), bytes.clone(), bytes)
            );
            cache.shutdown().await.unwrap();
        });
        assert_eq!(sim.free_space(), Some(65 * BLOCK));
    }
}

#[test]
fn simulated_free_space_recovers_on_file_truncation_and_log_removal() {
    let sim = Simulation::new(604);
    let budget: u64 = 100 << 20;
    let data0 = PatternBuilder::bytes(140, BLOCK as usize);
    let data1 = PatternBuilder::bytes(141, BLOCK as usize);
    let store = ReferenceStore::new([
        ("b0".into(), Some("v1".into()), data0.clone()),
        ("b1".into(), Some("v1".into()), data1.clone()),
    ]);

    let cache = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
        .with_memory_capacity(BLOCK)
        .with_disk_file("space.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    // Owner header page is already allocated; set free space budget to 100 MiB.
    sim.set_free_space(Some(budget));
    assert_eq!(sim.free_space(), Some(budget));

    // Write 1 MiB block to disk -> free space drops by exactly 1 MiB.
    pollster::block_on(async {
        let f0 = cache.open("b0", Some("v1".into()), BLOCK);
        assert_eq!(f0.read(0..4096, None).await.unwrap(), data0.slice(0..4096));
        assert_eq!(sim.free_space(), Some(budget - BLOCK));
        cache.shutdown().await.unwrap();
    });
    drop(cache);

    // Truncate back to the 1-page leading owner header -> the 1 MiB chunk is credited back.
    sim.truncate_file("space.cache", PAGE_SIZE as u64).unwrap();
    assert_eq!(sim.free_space(), Some(budget));

    // Verify ENOSPC when free space is smaller than 1 MiB, then recovery after truncating `b0`.
    let sim_enospc = Simulation::manual(606);
    let cache_enospc = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
        .with_memory_capacity(BLOCK)
        .with_disk_file("enospc_recover.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim_enospc)
        .build()
        .unwrap();
    let exec = LocalExecutor::new(sim_enospc.clone());
    sim_enospc.set_free_space(Some(budget));
    let f0 = cache_enospc.open("b0", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(f0.read(0..4096, None)).unwrap(),
        data0.slice(0..4096)
    );
    sim_enospc.run_until_idle();
    assert_eq!(sim_enospc.free_space(), Some(budget - BLOCK));
    // Submit `b1`'s 1 MiB write, then shrink remaining free space below 1 MiB -> ENOSPC leaves free space intact.
    let f1 = cache_enospc.open("b1", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(f1.read(0..4096, None)).unwrap(),
        data1.slice(0..4096)
    );
    assert!(sim_enospc.step());
    assert!(sim_enospc.pending_io_count() > 0);
    sim_enospc.set_free_space(Some(BLOCK / 2));
    sim_enospc.run_until_idle();
    assert_eq!(sim_enospc.free_space(), Some(BLOCK / 2));
    exec.drive(cache_enospc.shutdown()).unwrap();
    drop(cache_enospc);
    // Truncating past the leading owner page recovers the 1 MiB chunk.
    sim_enospc
        .truncate_file("enospc_recover.cache", PAGE_SIZE as u64)
        .unwrap();
    assert_eq!(sim_enospc.free_space(), Some(BLOCK / 2 + BLOCK));

    // Also verify log removal on reboot recovers the log's allocated pages.
    let sim_log = Simulation::new(605);
    sim_log.set_free_space(Some(budget));
    let cache_with_log = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
        .with_memory_capacity(BLOCK)
        .with_disk_file("space_log.cache", 4 * BLOCK)
        .with_log_file("space_log.log")
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim_log)
        .build()
        .unwrap();
    pollster::block_on(async {
        let f0 = cache_with_log.open("b0", Some("v1".into()), BLOCK);
        let f1 = cache_with_log.open("b1", Some("v1".into()), BLOCK);
        assert_eq!(f0.read(0..4096, None).await.unwrap(), data0.slice(0..4096));
        assert_eq!(f1.read(0..4096, None).await.unwrap(), data1.slice(0..4096));
        cache_with_log.shutdown().await.unwrap();
    });
    drop(cache_with_log);
    assert!(sim_log.free_space().unwrap() < budget - 2 * BLOCK);

    // Truncate cache file to 0 and reboot so cold restart removes the old log file,
    // then truncate both files to 0 after shutdown to confirm zero leaked bytes.
    sim_log.truncate_file("space_log.cache", 0).unwrap();
    sim_log.reboot_host();
    let cold = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("space_log.cache", 4 * BLOCK)
        .with_log_file("space_log.log")
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim_log)
        .build()
        .unwrap();
    pollster::block_on(cold.shutdown()).unwrap();
    drop(cold);
    sim_log.truncate_file("space_log.cache", 0).unwrap();
    sim_log.truncate_file("space_log.log", 0).unwrap();
    assert_eq!(sim_log.free_space(), Some(budget));
}

#[test]
fn reboot_retires_dead_open_handles_immediately_without_double_credit_on_drop() {
    let sim = Simulation::new(2026);
    let budget = 100 * BLOCK;
    sim.set_free_space(Some(budget));

    let data = PatternBuilder::bytes(77, BLOCK as usize);
    let store = ReferenceStore::new([("obj".into(), Some("v1".into()), data.clone())]);

    let build = || {
        RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("reboot_open.cache", 4 * BLOCK)
            .with_log_file("reboot_open.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let dead_cache = build();
    let f = dead_cache.open("obj", Some("v1".into()), BLOCK);
    assert_eq!(
        pollster::block_on(f.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    pollster::block_on(dead_cache.shutdown()).unwrap();
    let free_before_reboot = sim.free_space().unwrap();

    // Keep `dead_cache` alive across reboot and reopen the same files.
    sim.reboot_host();
    let reopened = build();
    let f2 = reopened.open("obj", Some("v1".into()), BLOCK);
    assert_eq!(
        pollster::block_on(f2.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    pollster::block_on(reopened.shutdown()).unwrap();

    let free_while_dead_held = sim.free_space().unwrap();
    assert_eq!(
        free_while_dead_held, free_before_reboot,
        "replaced log allocation from crashed epoch must be reclaimed immediately"
    );

    drop((f, dead_cache));
    assert_eq!(
        sim.free_space().unwrap(),
        free_while_dead_held,
        "dropping a post-crash handle must not credit free space a second time"
    );
}

#[test]
fn multi_device_asymmetric_headroom_isolates_drives_and_recovers_when_freed() {
    const KEEP_FREE: u64 = (64 << 20) + 2 * BLOCK;

    let sim = Simulation::manual(4040);
    sim.set_prefix_device("drive0/*", 0);
    sim.set_prefix_device("drive1/*", 1);

    // Both drives start with room above KEEP_FREE: drive 0 has room for its owner page + 1 block,
    // while drive 1 has 512 MiB free.
    let drive0_initial = KEEP_FREE + BLOCK + PAGE_SIZE as u64;
    let drive1_initial = 512 * BLOCK;
    sim.set_device_free_space(0, Some(drive0_initial));
    sim.set_device_free_space(1, Some(drive1_initial));

    let exec = LocalExecutor::new(sim.clone());
    let entries: Vec<(String, Option<String>, Bytes)> = (0..7u64)
        .map(|i| {
            (
                format!("stripe-{i}"),
                Some("v1".into()),
                PatternBuilder::bytes(10 + i as u8, BLOCK as usize),
            )
        })
        .collect();
    let store = ReferenceStore::new(entries.clone());

    let cache = RemoteCache::builder(store)
        .with_memory_capacity(2 * BLOCK)
        .with_disk_file("drive0/cache.dat", 4 * BLOCK)
        .with_disk_file("drive1/cache.dat", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    assert_eq!(sim.file_device("drive0/cache.dat").unwrap(), 0);
    assert_eq!(sim.file_device("drive1/cache.dat").unwrap(), 1);

    // Owner header page (4 KiB) was written independently to each drive.
    assert_eq!(
        sim.device_free_space(0),
        Some(drive0_initial - PAGE_SIZE as u64)
    );
    assert_eq!(
        sim.device_free_space(1),
        Some(drive1_initial - PAGE_SIZE as u64)
    );

    // First two blocks stripe across drive 0 (chunk 0) and drive 1 (chunk 1).
    for (name, _, expected) in &entries[0..2] {
        let f = cache.open(name.as_str(), Some("v1".into()), BLOCK);
        let got = exec.drive(f.read(0..BLOCK, None)).unwrap();
        assert_eq!(&got, expected);
        sim.run_until_idle();
    }
    assert_eq!(sim.io_stats().chunk_writes(), 2);
    assert_eq!(sim.device_free_space(0), Some(KEEP_FREE));
    assert_eq!(
        sim.device_free_space(1),
        Some(drive1_initial - PAGE_SIZE as u64 - BLOCK)
    );

    let read = |index: usize| {
        let (name, _, expected) = &entries[index];
        let file = cache.open(name.as_str(), Some("v1".into()), BLOCK);
        assert_eq!(&exec.drive(file.read(0..BLOCK, None)).unwrap(), expected);
        sim.run_until_idle();
        assert_eq!(sim.io_stats().chunk_writes(), index as u64 + 1);
    };

    // Drive 1 can fill all three remaining slots while drive 0 keeps its reserve.
    let low = KEEP_FREE - PAGE_SIZE as u64;
    sim.set_device_free_space(0, Some(low));
    for index in 2..5 {
        read(index);
        assert_eq!(sim.device_free_space(0), Some(low));
        assert_eq!(
            sim.device_free_space(1),
            Some(drive1_initial - PAGE_SIZE as u64 - index as u64 * BLOCK)
        );
    }

    // With both drives low, only an in-place overwrite fits.
    sim.set_device_free_space(1, Some(low));
    read(5);
    assert_eq!(sim.device_free_space(0), Some(low));
    assert_eq!(sim.device_free_space(1), Some(low));

    // Drive 0 can resume sparse writes independently.
    sim.set_device_free_space(0, Some(KEEP_FREE));
    read(6);
    assert_eq!(sim.device_free_space(0), Some(KEEP_FREE - BLOCK));
    assert_eq!(sim.device_free_space(1), Some(low));
    exec.drive(cache.shutdown()).unwrap();
}

#[test]
fn cow_overwrites_allocate_blocks_enforces_live_headroom_and_enospc_on_populated_slots() {
    const KEEP_FREE: u64 = (64 << 20) + 2 * BLOCK;

    let sim = Simulation::manual(7070);
    assert!(!sim.overwrites_allocate_blocks());
    assert!(!sim.device_overwrites_allocate_blocks(0));
    assert!(!sim.device_overwrites_allocate_blocks(1));
    sim.set_overwrites_allocate_blocks(true);
    assert!(sim.overwrites_allocate_blocks());
    assert!(sim.device_overwrites_allocate_blocks(0));
    assert!(!sim.device_overwrites_allocate_blocks(1));
    sim.set_device_overwrites_allocate_blocks(1, true);
    assert!(sim.device_overwrites_allocate_blocks(1));
    sim.set_device_overwrites_allocate_blocks(1, false);
    assert!(!sim.device_overwrites_allocate_blocks(1));

    let entries: Vec<(String, Option<String>, Bytes)> = (0..5u64)
        .map(|i| {
            (
                format!("cow-{i}"),
                Some("v1".into()),
                PatternBuilder::bytes(40 + i as u8, BLOCK as usize),
            )
        })
        .collect();
    let store = ReferenceStore::new(entries.clone());
    let cache = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("cow.cache", 2 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();
    let exec = LocalExecutor::new(sim.clone());

    // 1. Populate both 1 MiB slots while free space is comfortably above `KEEP_FREE`.
    sim.set_free_space(Some(KEEP_FREE + 4 * BLOCK));
    for (name, _, expected) in &entries[0..2] {
        let f = cache.open(name.as_str(), Some("v1".into()), BLOCK);
        assert_eq!(&exec.drive(f.read(0..BLOCK, None)).unwrap(), expected);
        sim.run_until_idle();
    }
    assert_eq!(sim.io_stats().chunk_writes(), 2);

    // 2. Drop below `KEEP_FREE`: unlike an in-place filesystem, CoW (`APFS`/`Btrfs`/`ZFS`) cannot
    //    bypass live headroom even though both slots are already allocated on disk.
    let low = KEEP_FREE - PAGE_SIZE as u64;
    sim.set_free_space(Some(low));
    let f2 = cache.open(entries[2].0.as_str(), Some("v1".into()), BLOCK);
    assert_eq!(&exec.drive(f2.read(0..BLOCK, None)).unwrap(), &entries[2].2);
    sim.run_until_idle();
    assert_eq!(
        sim.io_stats().chunk_writes(),
        2,
        "CoW filesystem must refuse overwriting populated slots below KEEP_FREE"
    );
    assert_eq!(sim.free_space(), Some(low));

    // 3. Restore headroom above `KEEP_FREE`: overwriting a populated slot now succeeds, and if
    //    free space drops below 1 MiB mid-flight before the queued CoW write executes, the
    //    simulated disk rejects the transient CoW block allocation with `StorageFull` (`ENOSPC`).
    sim.set_free_space(Some(KEEP_FREE + BLOCK));
    let f3 = cache.open(entries[3].0.as_str(), Some("v1".into()), BLOCK);
    assert_eq!(&exec.drive(f3.read(0..BLOCK, None)).unwrap(), &entries[3].2);
    sim.run_until_idle();
    assert_eq!(sim.io_stats().chunk_writes(), 3);

    let f4 = cache.open(entries[4].0.as_str(), Some("v1".into()), BLOCK);
    assert_eq!(&exec.drive(f4.read(0..BLOCK, None)).unwrap(), &entries[4].2);
    assert!(sim.step());
    assert!(sim.pending_io_count() > 0);
    sim.set_free_space(Some(BLOCK / 2));
    sim.run_until_idle();
    assert_eq!(
        sim.io_stats().failed_chunk_writes(),
        1,
        "CoW overwrite with < 1 MiB free space at write execution must hit StorageFull"
    );
    assert_eq!(sim.free_space(), Some(BLOCK / 2));
    exec.drive(cache.shutdown()).unwrap();
}

#[test]
fn cow_mode_changes_require_all_files_on_the_device_to_close() {
    for device in [0, 1] {
        let sim = Simulation::manual(7071);
        sim.set_path_device("cow.cache", device);
        let open = || {
            RemoteCache::builder(ReferenceStore::new([]))
                .with_memory_capacity(BLOCK)
                .with_disk_file("cow.cache", 2 * BLOCK)
                .with_simulation(&sim)
                .build()
                .unwrap()
        };
        let set_mode = |enabled| match device {
            0 => sim.set_overwrites_allocate_blocks(enabled),
            _ => sim.set_device_overwrites_allocate_blocks(device, enabled),
        };
        let exec = LocalExecutor::new(sim.clone());
        let mut cache = open();
        for enabled in [true, false] {
            sim.set_device_overwrites_allocate_blocks(1 - device, enabled);
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| set_mode(enabled)));
            assert!(result.is_err());
            assert_eq!(sim.device_overwrites_allocate_blocks(device), !enabled);
            exec.drive(cache.shutdown()).unwrap();
            drop(cache);

            set_mode(enabled);
            cache = open();
            assert_eq!(sim.device_overwrites_allocate_blocks(device), enabled);
        }
        exec.drive(cache.shutdown()).unwrap();
    }
}
