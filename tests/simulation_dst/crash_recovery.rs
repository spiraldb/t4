#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use super::*;

#[test]
fn uncacheable_commit_flushes_both_namespaces_in_one_log_append() {
    for version in [t4::ObjectVersion::Uncached, "v".repeat(1025).into()] {
        let sim = Simulation::new(19);
        let store = ReferenceStore::new(
            [None, Some(String::new())].map(|tag| ("p".into(), tag, Bytes::from_static(b"old"))),
        );
        let build = || {
            RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
                .with_memory_capacity(BLOCK)
                .with_disk_file("disk.cache", 4 * BLOCK)
                .with_log_file("t4.log")
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };
        {
            let cache = build();
            for key in [t4::ObjectVersion::Immutable, "".into()] {
                let file = cache.open("p", key, 3);
                assert_eq!(pollster::block_on(file.read(0..3, None)).unwrap(), "old");
            }
            pollster::block_on(cache.shutdown()).unwrap();
        }
        let cache = build();
        assert_eq!(
            CacheVerifier::check_remote_at_rest(&cache).unwrap().len(),
            2
        );
        let before = sim.io_stats().log_appends();
        pollster::block_on(cache.admit_committed("p", version, [Bytes::from_static(b"new")]));
        assert_eq!(sim.io_stats().log_appends() - before, 1);
        sim.crash_process();
        drop(cache);
        let reopened = build();
        assert!(
            CacheVerifier::check_remote_at_rest(&reopened)
                .unwrap()
                .is_empty()
        );
        pollster::block_on(reopened.shutdown()).unwrap();
    }
}

#[test]
fn log_append_eio_and_torn_tail_invalidate_the_entire_log() {
    for tear_mode in [false, true] {
        let sim = Simulation::new(17 + u64::from(tear_mode));
        let data0 = PatternBuilder::bytes(30, BLOCK as usize);
        let data1 = PatternBuilder::bytes(31, BLOCK as usize);
        let data2 = PatternBuilder::bytes(32, BLOCK as usize);
        let store = ReferenceStore::new([
            ("f0".into(), Some("v1".into()), data0.clone()),
            ("f1".into(), Some("v1".into()), data1.clone()),
            ("f2".into(), Some("v1".into()), data2.clone()),
        ]);

        let build = || {
            RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
                .with_memory_capacity(BLOCK)
                .with_disk_file("disk.cache", 4 * BLOCK)
                .with_log_file("t4.log")
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };

        let cache = build();
        pollster::block_on(async {
            // Batch 1 (`f0`): written to disk; its Add sits in LogAppend.pending until next batch flush.
            let f0 = cache.open("f0", "v1", BLOCK);
            assert_eq!(f0.read(0..4096, None).await.unwrap(), data0.slice(0..4096));

            // Batch 2 (`f1`): flushes `f0`'s Path+Add cleanly to `t4.log`, then writes `f1`.
            let f1 = cache.open("f1", "v1", BLOCK);
            assert_eq!(f1.read(0..4096, None).await.unwrap(), data1.slice(0..4096));
            assert!(sim.file_size("t4.log").unwrap() > 0);

            // Inject log append fault for the next flush (when `f2` flushes `f1`'s pending Add).
            if tear_mode {
                sim.tear_next_log_append(9);
            } else {
                sim.fail_next_log_append(io::ErrorKind::Other);
            }

            let f2 = cache.open("f2", "v1", BLOCK);
            assert_eq!(f2.read(0..4096, None).await.unwrap(), data2.slice(0..4096));

            assert_eq!(sim.file_size("t4.log").unwrap(), 0);

            // Failed persistence log must keep returning Err on repeated shutdown calls.
            assert!(
                cache.shutdown().await.is_err(),
                "first shutdown after log append failure must return Err"
            );
            assert!(
                cache.shutdown().await.is_err(),
                "repeated shutdown after log append failure must continue returning Err"
            );
        });
        drop(cache);

        // A failed log cannot record later mutations. Even f0 must start cold.
        store.reset_gets();
        let reopened = build();
        pollster::block_on(async {
            let f0 = reopened.open("f0", "v1", BLOCK);
            assert_eq!(f0.read(0..4096, None).await.unwrap(), data0.slice(0..4096));
            assert_eq!(store.gets(), 1);
            let f1 = reopened.open("f1", "v1", BLOCK);
            assert_eq!(f1.read(0..4096, None).await.unwrap(), data1.slice(0..4096));
            let f2 = reopened.open("f2", "v1", BLOCK);
            assert_eq!(f2.read(0..4096, None).await.unwrap(), data2.slice(0..4096));
            reopened.shutdown().await.unwrap();
        });
    }
}

#[test]
fn kill_during_append_keeps_only_complete_records() {
    let sim = Simulation::manual(18);
    let exec = LocalExecutor::new(sim.clone());
    let store = ReferenceStore::new(["a", "b", "c"].map(|name| {
        (
            name.into(),
            Some("v1".into()),
            PatternBuilder::bytes(name.as_bytes()[0], BLOCK as usize),
        )
    }));
    let build = || {
        RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("disk.cache", 4 * BLOCK)
            .with_log_file("t4.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };
    let read = |cache: &RemoteCache, name: &str| {
        let file = cache.open(name, "v1", BLOCK);
        assert_eq!(
            exec.drive(file.read(0..BLOCK, None)).unwrap(),
            store.expected(name, Some("v1"), 0..BLOCK)
        );
    };
    let cache = build();
    for name in ["a", "b"] {
        read(&cache, name);
        sim.run_until_idle();
    }
    // The next batch flushes B's Add. Stop before C's chunk write completes.
    let prefix = sim.file_size("t4.log").unwrap();
    read(&cache, "c");
    assert!(sim.step());
    assert!(sim.pending_io_count() > 0);
    assert!(sim.file_size("t4.log").unwrap() > prefix + 9);
    sim.truncate_file("t4.log", prefix + 9).unwrap();
    sim.crash_process();
    assert_eq!(sim.file_size("t4.log").unwrap(), prefix + 9);
    drop(cache);
    store.reset_gets();
    let cache = build();
    read(&cache, "a");
    assert_eq!(store.gets(), 0);
    read(&cache, "b");
    assert_eq!(store.gets(), 1);
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "Older Clippy versions count the assertions in this scenario."
)]
fn lifecycles_clean_shutdown_vs_process_crash_vs_host_reboot() {
    let sim = Simulation::manual(2025);
    let data0 = PatternBuilder::bytes(40, BLOCK as usize);
    let data1 = PatternBuilder::bytes(41, BLOCK as usize);
    let data2 = PatternBuilder::bytes(42, BLOCK as usize);
    let store = ReferenceStore::new([
        ("b0".into(), Some("v1".into()), data0.clone()),
        ("b1".into(), Some("v1".into()), data1.clone()),
        ("b2".into(), Some("v1".into()), data2.clone()),
    ]);

    let build = || {
        RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("disk.cache", 4 * BLOCK)
            .with_log_file("t4.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let exec = LocalExecutor::new(sim.clone());

    // 1) Clean shutdown lifecycle: persists b0 and b1; reopen serves both with 0 remote GETs.
    {
        let cache = build();
        let f0 = cache.open("b0", "v1", BLOCK);
        let f1 = cache.open("b1", "v1", BLOCK);
        assert_eq!(
            exec.drive(f0.read(0..4096, None)).unwrap(),
            data0.slice(0..4096)
        );
        assert_eq!(
            exec.drive(f1.read(0..4096, None)).unwrap(),
            data1.slice(0..4096)
        );
        exec.drive(cache.shutdown()).unwrap();
    }
    assert!(!sim.has_pending_work());

    store.reset_gets();
    let cache_before_crash = build();
    {
        let f0 = cache_before_crash.open("b0", "v1", BLOCK);
        let f1 = cache_before_crash.open("b1", "v1", BLOCK);
        assert_eq!(
            exec.drive(f0.read(0..4096, None)).unwrap(),
            data0.slice(0..4096)
        );
        assert_eq!(
            exec.drive(f1.read(0..4096, None)).unwrap(),
            data1.slice(0..4096)
        );
        assert_eq!(store.gets(), 0, "clean shutdown must persist b0 and b1");

        // 2) Process crash (SIGKILL) mid-flight while b2's disk write is still pending in SimDriver.
        let f2 = cache_before_crash.open("b2", "v1", BLOCK);
        assert_eq!(
            exec.drive(f2.read(0..4096, None)).unwrap(),
            data2.slice(0..4096)
        );
        // Step once so DiskWriter submits b2's PageWrite into SimDriver without completing it.
        assert!(sim.step(), "DiskWriter should submit b2's write batch");
        assert!(
            sim.pending_io_count() > 0,
            "b2's disk write should be pending in flight before crash"
        );

        let boot_before_crash = sim.boot_id();
        sim.crash_process();
        assert_eq!(sim.boot_id(), boot_before_crash, "crash keeps boot_id");
        assert_eq!(sim.pending_io_count(), 0);
        assert!(!sim.has_pending_work());
    }

    // Reopen IMMEDIATELY while `cache_before_crash` is still alive -> locks were released on crash!
    store.reset_gets();
    let cache_after_crash = build();
    // Dropping the dead process later must NOT steal locks or mutate disk/log.
    drop(cache_before_crash);

    {
        let f0 = cache_after_crash.open("b0", "v1", BLOCK);
        let f1 = cache_after_crash.open("b1", "v1", BLOCK);
        let f2 = cache_after_crash.open("b2", "v1", BLOCK);
        assert_eq!(
            exec.drive(f0.read(0..4096, None)).unwrap(),
            data0.slice(0..4096)
        );
        assert_eq!(
            exec.drive(f1.read(0..4096, None)).unwrap(),
            data1.slice(0..4096)
        );
        assert_eq!(
            store.gets(),
            0,
            "committed prefix (b0, b1) survives SIGKILL in same boot"
        );
        // b2's unlanded write was discarded by SIGKILL, so it must fetch cleanly from remote.
        assert_eq!(
            exec.drive(f2.read(0..4096, None)).unwrap(),
            data2.slice(0..4096)
        );
        assert_eq!(store.gets(), 1, "unlanded b2 must refetch from remote");
        exec.drive(cache_after_crash.shutdown()).unwrap();
    }
    drop(cache_after_crash);

    // 3) Host reboot rotates boot_id and forces cold restart.
    let boot_before_reboot = sim.boot_id();
    sim.reboot_host();
    assert_ne!(sim.boot_id(), boot_before_reboot);

    store.reset_gets();
    {
        let cache_after_reboot = build();
        let f0 = cache_after_reboot.open("b0", "v1", BLOCK);
        assert_eq!(
            exec.drive(f0.read(0..4096, None)).unwrap(),
            data0.slice(0..4096)
        );
        assert_eq!(
            store.gets(),
            1,
            "host reboot must discard prior boot's log and start cold"
        );
        exec.drive(cache_after_reboot.shutdown()).unwrap();
    }

    // 4) Process crash while `shutdown().await` is pending in manual mode wakes shutdown cleanly
    // with BrokenPipe without corrupting or flushing the log.
    let cache_mid_shutdown = build();
    let f1 = cache_mid_shutdown.open("b1", "v1", BLOCK);
    assert_eq!(
        exec.drive(f1.read(0..4096, None)).unwrap(),
        data1.slice(0..4096)
    );
    let mut shutdown_fut = Box::pin(cache_mid_shutdown.shutdown());
    let (woken, waker) = TestWaker::flag();
    let mut cx = Context::from_waker(&waker);
    assert!(shutdown_fut.as_mut().poll(&mut cx).is_pending());
    assert!(sim.step(), "writer submits shutdown flush write");
    assert!(sim.pending_io_count() > 0);
    sim.crash_process();
    assert!(woken.is_woken());
    let Poll::Ready(Err(Error::Io(io_err))) = shutdown_fut.as_mut().poll(&mut cx) else {
        panic!("crashed shutdown must return BrokenPipe");
    };
    assert_eq!(io_err.kind(), io::ErrorKind::BrokenPipe);
    drop(shutdown_fut);
    let recovered = build();
    drop(f1);
    drop(cache_mid_shutdown);
    exec.drive(recovered.shutdown()).unwrap();
}

#[test]
fn cache_open_rejects_reboot_during_placement_policy_construction() {
    let sim = Simulation::new(12);
    let crasher = sim.clone();
    let store = ReferenceStore::new([]);
    let res = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
        .with_memory_capacity(BLOCK)
        .with_disk_file("epoch.cache", 2 * BLOCK)
        .with_placement_policy(move |sizes| {
            crasher.reboot_host();
            FixedPlacementPolicy::new(sizes, Admit::Disk)
        })
        .with_simulation(&sim)
        .build();
    assert!(
        res.is_err(),
        "cache open crossing a host reboot must fail instead of spanning two epochs"
    );
    let fresh = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("epoch.cache", 2 * BLOCK)
        .with_simulation(&sim)
        .build()
        .unwrap();
    pollster::block_on(fresh.shutdown()).unwrap();
}

#[test]
fn stale_writer_resumed_across_reboot_in_queue_waker_does_not_consume_next_boot_fault() {
    let sim = Simulation::manual(777);
    let data = PatternBuilder::bytes(88, BLOCK as usize);
    let store = ReferenceStore::new([
        ("p0".into(), Some("v1".into()), data.clone()),
        ("p1".into(), Some("v1".into()), data),
    ]);
    let build = || {
        RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(4 * BLOCK)
            .with_disk_file("probe.cache", 2 * BLOCK)
            .with_log_file("probe.log")
            .with_disk_queue_depth(1)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };
    let cache = build();
    let f0 = cache.open("p0", "v1", BLOCK);
    assert!(
        std::pin::pin!(f0.read(0..4096, None))
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    let f1 = cache.open("p1", "v1", BLOCK);
    let mut fut1 = std::pin::pin!(f1.read(0..4096, None));
    let sim_cb = sim.clone();
    let (_state, waker) = TestWaker::with_callback(move || {
        sim_cb.reboot_host();
        sim_cb.fail_next_log_append(io::ErrorKind::Other);
    });
    assert!(
        fut1.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let boot = sim.boot_id();
    assert!(sim.step());
    assert_ne!(boot, sim.boot_id());

    let fresh = build();
    sim.set_manual_stepping(false);
    let fresh_file = fresh.open("p0", "v1", BLOCK);
    pollster::block_on(fresh_file.read(0..4096, None)).unwrap();
    assert!(
        pollster::block_on(fresh.shutdown()).is_err(),
        "fresh writer must observe the post-reboot injected log fault"
    );
}

#[test]
fn bounded_paths_online_compaction_crash_and_warm_recovery() {
    const OBJECTS: usize = 36;
    const MAX_LOG_BYTES: u64 = 1024;

    let sim = Simulation::manual(6060);
    let exec = LocalExecutor::new(sim.clone());
    let entries: Vec<(String, Option<String>, Bytes)> = (0..OBJECTS)
        .map(|i| {
            (
                format!("bounded/part-{i:03}-padding-for-compaction-dst.parquet"),
                Some("v1".into()),
                PatternBuilder::bytes(150 + i as u8, BLOCK as usize),
            )
        })
        .collect();
    let store = ReferenceStore::new(entries.clone());

    let build = || {
        RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("bounded_compact.cache", 4 * BLOCK)
            .with_log_file("bounded_compact.log")
            .with_max_log_bytes(MAX_LOG_BYTES)
            .with_max_tracked_paths(3)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let cache = build();
    let mut prev_log_size = sim.file_size("bounded_compact.log").unwrap();
    let mut max_log_size = prev_log_size;
    let mut compactions = 0usize;

    for (name, _, expected) in &entries {
        let f = cache.open(name.as_str(), "v1", BLOCK);
        let got = exec.drive(f.read(0..BLOCK, None)).unwrap();
        assert_eq!(&got, expected);
        sim.run_until_idle();

        let log_size = sim.file_size("bounded_compact.log").unwrap();
        if log_size < prev_log_size {
            compactions += 1;
        }
        max_log_size = max_log_size.max(log_size);
        prev_log_size = log_size;
    }

    assert!(
        compactions >= 2,
        "expected online compactions during bounded-path churn, saw {compactions}"
    );
    assert!(
        max_log_size <= MAX_LOG_BYTES + 2048,
        "compacted log size {max_log_size} exceeded expected bound"
    );

    // Abrupt process crash without shutdown(), followed by warm reopen in the same boot.
    sim.crash_process();
    drop(cache);

    let reopened = build();
    let gets_before = store.gets();
    // `entries[OBJECTS - 1]` crashed before its `LogEntry::Add` flushed; the three preceding disk
    // blocks (`OBJECTS - 4..OBJECTS - 1`) were flushed and retained under `max_tracked_paths = 3`,
    // so reading them first must hit warm disk with 0 remote GETs.
    let mut warm_hits = 0usize;
    for (name, _, expected) in &entries[OBJECTS - 4..OBJECTS - 1] {
        let before = store.gets();
        let f = reopened.open(name.as_str(), "v1", BLOCK);
        let got = exec.drive(f.read(0..BLOCK, None)).unwrap();
        assert_eq!(&got, expected);
        if store.gets() == before {
            warm_hits += 1;
        }
    }
    assert_eq!(
        warm_hits,
        3,
        "expected 3 warm disk hits after compaction + crash, saw {warm_hits} (extra GETs={})",
        store.gets() - gets_before
    );
    let (last_name, _, last_expected) = &entries[OBJECTS - 1];
    let f_last = reopened.open(last_name.as_str(), "v1", BLOCK);
    assert_eq!(
        exec.drive(f_last.read(0..BLOCK, None)).unwrap(),
        *last_expected
    );
    exec.drive(reopened.shutdown()).unwrap();
}
