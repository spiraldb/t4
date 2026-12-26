use super::*;

#[test]
fn fault_injection_chunk_read_eio_and_short_read_fall_back_to_remote() {
    let sim = Simulation::new(11);
    let data = PatternBuilder::bytes(11, BLOCK as usize);
    let store = ReferenceStore::new([("obj".into(), Some("v1".into()), data.clone())]);

    let cache = RemoteCache::builder(store.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("disk.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    pollster::block_on(async {
        let file = cache.open("obj", Some("v1".into()), data.len() as u64);
        let range = 4096..12288;
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 1);

        // Clean disk hit first.
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 1);

        // Inject EIO on next disk chunk read -> evicts the failed chunk, falls back to remote,
        // and returns exact bytes without quarantining the disk tier.
        sim.fail_next_chunk_read(io::ErrorKind::Other);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 2);

        // Next read refills the evicted block to disk, and the following read hits disk cleanly.
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 3);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 3);

        // Inject a page-aligned partial positive read (`PAGE_SIZE` of `2 * PAGE_SIZE` bytes):
        // BackendLoop resumes the remaining tail bytes from disk transparently with 0 extra GETs.
        sim.short_read_next_chunk(PAGE_SIZE);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 3);

        // Inject partial read followed by 0-byte EOF (`UnexpectedEof`): must evict only the failed
        // disk chunk and fall back to remote without quarantining the disk tier.
        sim.short_read_next_chunk(PAGE_SIZE);
        sim.short_read_next_chunk(0);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 4);

        // Subsequent read refills the evicted block to disk, and the following read hits disk.
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 5);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range)
        );
        assert_eq!(store.gets(), 5);

        cache.shutdown().await.unwrap();
    });
}

#[test]
fn fault_injection_chunk_write_eio_and_enospc_preserve_correctness() {
    let sim = Simulation::new(13);
    let data_a = PatternBuilder::bytes(21, BLOCK as usize);
    let data_b = PatternBuilder::bytes(22, BLOCK as usize);
    let data_c = PatternBuilder::bytes(23, BLOCK as usize);
    let store = ReferenceStore::new([
        ("a".into(), Some("v1".into()), data_a.clone()),
        ("b".into(), Some("v1".into()), data_b.clone()),
        ("c".into(), Some("v1".into()), data_c.clone()),
    ]);

    let cache = RemoteCache::builder(store.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("disk.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    pollster::block_on(async {
        // Inject EIO on chunk write for `a`: read still returns true bytes, block stays uncached.
        sim.fail_next_chunk_write(io::ErrorKind::Other);
        let fa = cache.open("a", Some("v1".into()), BLOCK);
        assert_eq!(fa.read(0..8192, None).await.unwrap(), data_a.slice(0..8192));
        assert_eq!(store.gets(), 1);
        // Because write failed, next read fetches again (never serves stale/zero chunk).
        assert_eq!(fa.read(0..8192, None).await.unwrap(), data_a.slice(0..8192));
        assert_eq!(store.gets(), 2);
        // Second attempt succeeded (no more fault), so third read is a disk hit!
        assert_eq!(fa.read(0..8192, None).await.unwrap(), data_a.slice(0..8192));
        assert_eq!(store.gets(), 2);

        // Simulate low disk free space (< 66 MiB headroom) -> `b` is served cleanly without disk caching.
        sim.set_free_space(Some(1 << 20));
        let fb = cache.open("b", Some("v1".into()), BLOCK);
        assert_eq!(fb.read(0..4096, None).await.unwrap(), data_b.slice(0..4096));
        assert_eq!(fb.read(0..4096, None).await.unwrap(), data_b.slice(0..4096));
        assert_eq!(
            store.gets(),
            4,
            "b should not be admitted while headroom is low"
        );

        // Restore free space -> `c` caches cleanly on disk.
        sim.set_free_space(None);
        let fc = cache.open("c", Some("v1".into()), BLOCK);
        assert_eq!(fc.read(0..4096, None).await.unwrap(), data_c.slice(0..4096));
        assert_eq!(fc.read(0..4096, None).await.unwrap(), data_c.slice(0..4096));
        assert_eq!(
            store.gets(),
            5,
            "c should cache on disk once free space returns"
        );

        // Existing cached block `a` remains intact.
        assert_eq!(fa.read(0..8192, None).await.unwrap(), data_a.slice(0..8192));
        assert_eq!(store.gets(), 5);

        cache.shutdown().await.unwrap();
    });

    // Also verify retiring a newly-logged version while its first chunk PageWrite is in flight
    // (`pending_io_count() > 0`) discards the completed write on post-IO recheck and never
    // resurrects it across `<log>` replay.
    {
        let sim_race = Simulation::manual(15);
        let data_v2 = PatternBuilder::bytes(99, BLOCK as usize);
        let store_race = ReferenceStore::new([
            ("r".into(), Some("v1".into()), data_a.clone()),
            ("r".into(), Some("v2".into()), data_v2.clone()),
        ]);
        let build_race = || {
            RemoteCache::builder(store_race.clone())
                .with_memory_capacity(BLOCK)
                .with_disk_file("race.cache", 4 * BLOCK)
                .with_log_file("race.log")
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim_race)
                .build()
                .unwrap()
        };
        let cache = build_race();
        let exec = LocalExecutor::new(sim_race.clone());
        let fr_v1 = cache.open("r", Some("v1".into()), BLOCK);
        assert_eq!(
            exec.drive(fr_v1.read(0..4096, None)).unwrap(),
            data_a.slice(0..4096)
        );
        assert!(sim_race.step());
        assert_eq!(
            sim_race.pending_io_count(),
            1,
            "v1's first chunk PageWrite must be in flight after pre-IO ensure_path + flush"
        );
        // Settle v2 from synchronous ReferenceStore (0 sim steps), committing v2 and retiring v1
        // while v1's PageWrite is still in flight in SimDriver.
        let fr_v2 = cache.open("r", Some("v2".into()), BLOCK);
        assert_eq!(
            exec.drive(fr_v2.read(0..4096, None)).unwrap(),
            data_v2.slice(0..4096)
        );
        assert_eq!(
            sim_race.pending_io_count(),
            1,
            "v1's PageWrite must still be in flight after v2 retires v1"
        );
        sim_race.run_until_idle();
        #[cfg(feature = "__fuzz")]
        cache.check_at_rest().unwrap();
        exec.drive(cache.shutdown()).unwrap();
        drop((fr_v1, fr_v2, cache));
        sim_race.run_until_idle();

        let reopened = build_race();
        let exec_reopened = LocalExecutor::new(sim_race.clone());
        let reopened_v2 = reopened.open("r", Some("v2".into()), BLOCK);
        assert_eq!(
            exec_reopened
                .drive(reopened_v2.read(0..4096, None))
                .unwrap(),
            data_v2.slice(0..4096)
        );
        assert_eq!(store_race.gets(), 2, "v2 must recover warm from <log>");
        let reopened_v1 = reopened.open("r", Some("v1".into()), BLOCK);
        assert_eq!(
            exec_reopened
                .drive(reopened_v1.read(0..4096, None))
                .unwrap(),
            data_a.slice(0..4096)
        );
        assert_eq!(
            store_race.gets(),
            3,
            "retired in-flight first disk write of v1 must not survive <log> replay"
        );
        sim_race.run_until_idle();
        #[cfg(feature = "__fuzz")]
        reopened.check_at_rest().unwrap();
        exec_reopened.drive(reopened.shutdown()).unwrap();
    }

    // Also verify true mid-flight ENOSPC (free_space drops to 0 after write submission).
    let sim_enospc = Simulation::manual(14);
    let store_enospc = ReferenceStore::new([("d".into(), Some("v1".into()), data_a.clone())]);
    let cache = RemoteCache::builder(store_enospc.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("disk.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim_enospc)
        .build()
        .unwrap();
    let exec = LocalExecutor::new(sim_enospc.clone());
    let fd = cache.open("d", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(fd.read(0..4096, None)).unwrap(),
        data_a.slice(0..4096)
    );
    // Step DiskWriter so PageWrite is submitted into SimDriver, then drop free_space to 0.
    assert!(sim_enospc.step());
    assert!(sim_enospc.pending_io_count() > 0);
    sim_enospc.set_free_space(Some(0));
    sim_enospc.run_until_idle();
    // Write failed with ENOSPC, so block stayed uncached and next read refetches cleanly.
    sim_enospc.set_free_space(None);
    assert_eq!(
        exec.drive(fd.read(0..4096, None)).unwrap(),
        data_a.slice(0..4096)
    );
    assert_eq!(store_enospc.gets(), 2);
    exec.drive(cache.shutdown()).unwrap();
}

#[test]
fn truncate_file_and_read_file_inspect_simulated_disk() {
    let sim = Simulation::new(55);
    let data = PatternBuilder::bytes(55, BLOCK as usize);
    let store = ReferenceStore::new([("k".into(), Some("v1".into()), data.clone())]);

    let build = || {
        RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("disk.cache", 2 * BLOCK)
            .with_log_file("t4.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let cache = build();
    pollster::block_on(async {
        let file = cache.open("k", Some("v1".into()), BLOCK);
        assert_eq!(file.read(0..4096, None).await.unwrap(), data.slice(0..4096));
        cache.shutdown().await.unwrap();
    });
    drop(cache);

    let log_len = sim.file_size("t4.log").unwrap();
    assert!(log_len > 16);
    let raw = sim.read_file("t4.log").unwrap();
    assert_eq!(raw.len() as u64, log_len);

    // Truncate log to 4 bytes (invalid header) -> next open starts cold without panicking.
    sim.truncate_file("t4.log", 4).unwrap();
    assert_eq!(sim.file_size("t4.log").unwrap(), 4);
    store.reset_gets();
    let cache = build();
    let file = cache.open("k", Some("v1".into()), BLOCK);
    assert_eq!(pollster::block_on(file.read(0..BLOCK, None)).unwrap(), data);
    assert_eq!(store.gets(), 1);
}

#[test]
fn positive_short_chunk_writes_resume_tail_pages_and_write_zero_recovers() {
    for order in [IoCompletionOrder::Fifo, IoCompletionOrder::Lifo] {
        let sim = Simulation::manual(5150);
        sim.set_completion_order(order);
        let exec = LocalExecutor::new(sim.clone());

        let data_ok = PatternBuilder::bytes(45, BLOCK as usize);
        let data_zero = PatternBuilder::bytes(46, BLOCK as usize);
        let store = ReferenceStore::new([
            ("short-ok".into(), Some("v1".into()), data_ok.clone()),
            ("short-zero".into(), Some("v1".into()), data_zero.clone()),
        ]);

        let cache = RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("short_write.cache", 4 * BLOCK)
            .with_log_file("short_write.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();

        // 1. Chain two positive partial writes (4 KiB, then 64 KiB) before the final 956 KiB tail.
        sim.short_write_next_chunk(PAGE_SIZE);
        sim.short_write_next_chunk(16 * PAGE_SIZE);
        let f_ok = cache.open("short-ok", Some("v1".into()), BLOCK);
        assert_eq!(exec.drive(f_ok.read(0..BLOCK, None)).unwrap(), data_ok);
        sim.run_until_idle();
        assert_eq!(
            sim.io_stats().chunk_writes(),
            3,
            "1 MiB write split across 4 KiB + 64 KiB + 956 KiB must execute 3 write SQEs"
        );
        assert_eq!(sim.io_stats().bytes_written(), BLOCK);

        // 2. Inject `short_write_next_chunk(0)` (`WriteZero`) on a second object: disk landing fails
        // cleanly without corrupting the cache or the already-persisted `short-ok` block!
        sim.short_write_next_chunk(0);
        let f_zero = cache.open("short-zero", Some("v1".into()), BLOCK);
        assert_eq!(exec.drive(f_zero.read(0..BLOCK, None)).unwrap(), data_zero);
        sim.run_until_idle();

        // Reading `short-ok` must hit simulated disk with 0 extra remote GETs and return all 1 MiB intact.
        let gets_before = store.gets();
        let reads_before = sim.io_stats().chunk_reads();
        assert_eq!(exec.drive(f_ok.read(0..BLOCK, None)).unwrap(), data_ok);
        assert_eq!(
            store.gets(),
            gets_before,
            "resumed short-written chunk must serve from disk without remote refetch"
        );
        assert_eq!(sim.io_stats().chunk_reads(), reads_before + 1);

        exec.drive(cache.shutdown()).unwrap();
    }
}
