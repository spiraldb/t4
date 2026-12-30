#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use super::*;

#[derive(Debug, Default, PartialEq, Eq)]
struct TinyClockDstSummary {
    completed_reads: usize,
    degraded_ram_hits: usize,
    cancellations: usize,
    compactions: usize,
    warm_restarts: usize,
    crash_restarts: usize,
    remote_gets: usize,
    chunk_reads: u64,
    chunk_writes: u64,
}

struct TinyClockDstWorkload {
    seed: u64,
    with_log: bool,
}

impl TinyClockDstWorkload {
    const KEEP_FREE: u64 = (64 << 20) + 2 * BLOCK;
    const SIZES: [u64; 4] = [0, 4097, BLOCK + 137, 2 * BLOCK + 4095];
    const PATH_COUNT: usize = 7;
    const VERSIONS: [Option<&'static str>; 3] = [Some("v1"), Some("v2"), None];

    fn new(seed: u64) -> Self {
        Self {
            seed,
            with_log: SimRng::new(seed).next_usize(3) != 0,
        }
    }

    fn object_size(path_idx: usize) -> u64 {
        // Ensure index 0 is 0-byte and the remaining 6 paths cover 4097, BLOCK + 137, 2 * BLOCK + 4095.
        if path_idx == 0 {
            0
        } else {
            Self::SIZES[1 + (path_idx - 1) % 3]
        }
    }

    fn path_name(path_idx: usize) -> String {
        format!("clock-dst/part-{path_idx:03}-unaligned-default-clock-compaction.parquet")
    }

    fn spill_path(index: u8) -> String {
        format!("clock-dst/spill-{index:02}-padding-for-online-compaction.parquet")
    }

    fn restart_path(step: usize) -> String {
        format!("clock-dst/restart-probe-{step:03}.parquet")
    }

    fn build_entries() -> Vec<(String, Option<String>, Bytes)> {
        let mut entries = Vec::new();
        for path_idx in 0..Self::PATH_COUNT {
            let size = Self::object_size(path_idx) as usize;
            let path = Self::path_name(path_idx);
            for (ver_idx, version) in Self::VERSIONS.into_iter().enumerate() {
                let tag = (31 + path_idx * 7 + ver_idx * 53) as u8;
                entries.push((
                    path.clone(),
                    version.map(str::to_owned),
                    PatternBuilder::bytes(tag, size),
                ));
            }
            // Distinct paths fill RAM even when each overwrite frees the old version.
            if path_idx == 1 {
                for extra_v in 3..=39u8 {
                    entries.push((
                        Self::spill_path(extra_v),
                        Some(format!("v{extra_v}")),
                        PatternBuilder::bytes(100 + extra_v, size),
                    ));
                }
                for step in 0..70usize {
                    entries.push((
                        Self::restart_path(step),
                        Some("v1".into()),
                        PatternBuilder::bytes(
                            200_u8.wrapping_add(step as u8),
                            Self::object_size(3) as usize,
                        ),
                    ));
                }
            }
        }
        entries
    }

    fn pick_range(rng: &mut SimRng, size: u64) -> Range<u64> {
        debug_assert!(size > 0);
        let sample = rng.next_u64();
        let mode = sample % 5;
        match mode {
            // Whole object (unaligned tail included).
            0 => 0..size,
            // Cross-block or cross-page unaligned slice.
            1 if size > BLOCK => {
                let start = (BLOCK - 513).min(size - 1);
                let end = (BLOCK + 4111).min(size + 128);
                start..end
            }
            // Tail slice probing exact unaligned EOF and clamped over-read.
            2 => {
                let len = 1 + (sample >> 8) % 8192;
                let start = size.saturating_sub(len.min(size));
                start..(size + ((sample >> 24) % 64))
            }
            // Small read near page edge.
            3 => {
                let start = ((sample >> 8) % size).min(size - 1);
                let len = 1 + ((sample >> 20) % (2 * PAGE_SIZE as u64));
                start..(start + len)
            }
            // Arbitrary valid span.
            _ => {
                let start = (sample >> 8) % size;
                let end = (rng.next_u64() % size).max(start) + 1;
                start..end
            }
        }
    }

    fn assert_cache_at_rest(cache: &RemoteCache) {
        cache
            .check_at_rest()
            .unwrap_or_else(|err| panic!("ClockPolicy DST check_at_rest failed: {err}"));
    }

    fn apply_headroom_phase(sim: &Simulation, phase: u64) -> bool {
        let high = Some(Self::KEEP_FREE + 32 * BLOCK);
        let low = Some(Self::KEEP_FREE - PAGE_SIZE as u64);
        match phase % 4 {
            0 => {
                sim.set_device_free_space(0, high);
                sim.set_device_free_space(1, high);
                false
            }
            1 => {
                sim.set_device_free_space(0, low);
                sim.set_device_free_space(1, high);
                true
            }
            2 => {
                sim.set_device_free_space(0, high);
                sim.set_device_free_space(1, low);
                true
            }
            _ => {
                sim.set_device_free_space(0, low);
                sim.set_device_free_space(1, low);
                true
            }
        }
    }

    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    fn run(&self, entries: &[(String, Option<String>, Bytes)]) -> TinyClockDstSummary {
        const STEP_COUNT: usize = 64;

        let mut rng = SimRng::new(self.seed ^ 0xA5A5_5A5A_F0F0_0F0F);
        let sim = Simulation::manual(self.seed);
        sim.set_completion_order(DstSeedRange::order(&mut rng));
        sim.set_prefix_device("drive0/*", 0);
        sim.set_prefix_device("drive1/*", 1);
        let mut degraded = Self::apply_headroom_phase(&sim, 0);

        let mut store = ReferenceStore::new(entries.iter().cloned());
        Arc::get_mut(&mut store).unwrap().yield_on_get = true;
        let build = || {
            // Intentionally uses production-default `ClockPolicy` (no `.with_placement_policy`).
            let builder = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
                .with_memory_capacity(2 * BLOCK)
                .with_disk_file("drive0/a.cache", 2 * BLOCK)
                .with_disk_file("drive1/b.cache", 2 * BLOCK)
                .with_max_tracked_paths(4)
                .with_simulation(&sim);
            let builder = if self.with_log {
                builder
                    .with_log_file("drive0/t4.log")
                    .with_max_log_bytes(2048)
            } else {
                builder
            };
            builder.build().unwrap()
        };

        let exec = LocalExecutor::new(sim.clone());
        let mut cache = build();
        assert_eq!(sim.file_device("drive0/a.cache").unwrap(), 0);
        assert_eq!(sim.file_device("drive1/b.cache").unwrap(), 1);

        // The hot block and three cold files fit in the path FIFO. Only CLOCK can evict it.
        let hot_file = cache.open(Self::path_name(1), Some("v1".into()), 4097);
        drop(exec.drive(hot_file.read(0..4097, None)).unwrap());
        for index in [2, 3, 5] {
            let path = Self::path_name(index);
            let size = Self::object_size(index);
            let cold = cache.open(&path, Some("v1".into()), size);
            for start in (0..size).step_by(BLOCK as usize) {
                let gets = store.gets();
                assert!(hot_file.try_read_memory(0..4097).is_some());
                assert_eq!(
                    exec.drive(hot_file.read(0..4097, None)).unwrap(),
                    store.expected(hot_file.path(), Some("v1"), 0..4097)
                );
                assert_eq!(store.gets(), gets);
                let range = start..(start + 1).min(size);
                assert_eq!(
                    exec.drive(cold.read(range.clone(), None)).unwrap(),
                    store.expected(&path, Some("v1"), range)
                );
                sim.run_until_idle();
                assert!(hot_file.try_read_memory(0..4097).is_some());
            }
        }
        drop(hot_file);
        drop(cache);
        cache = build();

        let mut active_ver = [0usize; Self::PATH_COUNT];
        // Path 6 exercises immutable `None` version alongside versioned `"v1"`/`"v2"` paths.
        active_ver[Self::PATH_COUNT - 1] = 2;

        let mut prev_log_size = sim.file_size("drive0/t4.log").unwrap_or(0);
        let mut summary = TinyClockDstSummary::default();

        // A queued append fault survives a restart until the first append consumes it.
        let mut fault_at = None;
        let log_fault_fired =
            |at: Option<u64>| at.is_some_and(|n| sim.io_stats().log_appends() > n);
        let shutdown = |cache: &RemoteCache, at: Option<u64>| {
            let result = exec.drive(cache.shutdown());
            assert_eq!(result.is_err(), log_fault_fired(at));
        };
        // Exercise both restart contracts before the first injected I/O error.
        for step in 0..STEP_COUNT + 2 {
            let op = match step {
                0 => 20,
                1 => 18,
                _ => rng.next_u64() % 21,
            };
            match op {
                // Single read across 0-byte and unaligned multi-block objects.
                0..=6 => {
                    let path_idx = (rng.next_u64() as usize) % Self::PATH_COUNT;
                    let size = Self::object_size(path_idx);
                    let path = Self::path_name(path_idx);
                    let version = Self::VERSIONS[active_ver[path_idx]];
                    let file = cache.open(path.as_str(), version.map(str::to_owned), size);
                    if size == 0 {
                        assert!(file.try_read_memory(0..1).is_none());
                        let err = exec.drive(file.read(0..1, None)).unwrap_err();
                        assert!(matches!(
                            err.downcast_ref::<Error>(),
                            Some(Error::RangeOutOfBounds)
                        ));
                    } else {
                        let range = Self::pick_range(&mut rng, size);
                        let clamped = range.start..range.end.min(size);
                        let expected = store.expected(&path, version, clamped.clone());
                        let got = exec.drive(file.read(range, None)).unwrap();
                        assert_eq!(got, expected, "seed={} step={step}", self.seed);
                        assert_eq!(
                            got.as_ptr() as usize % PAGE_SIZE,
                            (clamped.start as usize) % PAGE_SIZE
                        );
                        summary.completed_reads += 1;

                        // While degraded (< 66 MiB free on a drive), verify RAM stays unfrozen and
                        // serves immediate follow-up memory hits (`A1`).
                        if degraded
                            && clamped.end - clamped.start <= BLOCK
                            && let Some(warm) = file.try_read_memory(clamped)
                        {
                            assert_eq!(warm, expected);
                            summary.degraded_ram_hits += 1;
                        }
                    }
                }
                // Concurrent reads + pinned RAM + degraded headroom -> `Landing::Passing`.
                7 | 8 => {
                    // Hold zero-copy pins on up to 2 resident single-block reads while degraded,
                    // then coalesce two concurrent readers on another unaligned object.
                    let mut pins = Vec::new();
                    for pin_idx in [1usize, 2] {
                        let pin_path = Self::path_name(pin_idx);
                        let pin_version = Self::VERSIONS[active_ver[pin_idx]];
                        let sz = Self::object_size(pin_idx);
                        let pin_file =
                            cache.open(pin_path.as_str(), pin_version.map(str::to_owned), sz);
                        if let Some(mem) = pin_file.try_read_memory(0..sz.min(4096)) {
                            pins.push((
                                mem,
                                store.expected(&pin_path, pin_version, 0..sz.min(4096)),
                            ));
                        }
                    }
                    let target_idx = 1 + ((rng.next_u64() as usize) % (Self::PATH_COUNT - 1));
                    let path = Self::path_name(target_idx);
                    let version = Self::VERSIONS[active_ver[target_idx]];
                    let size = Self::object_size(target_idx);
                    let r1 = Self::pick_range(&mut rng, size);
                    let r2 = Self::pick_range(&mut rng, size);
                    let c1 = r1.start..r1.end.min(size);
                    let c2 = r2.start..r2.end.min(size);
                    let f1 = cache.open(path.as_str(), version.map(str::to_owned), size);
                    let f2 = f1.clone();
                    let outs = exec.drive_all(vec![
                        Box::pin(async move { f1.read(r1, None).await.unwrap() }),
                        Box::pin(async move { f2.read(r2, None).await.unwrap() }),
                    ]);
                    assert_eq!(outs[0], store.expected(&path, version, c1));
                    assert_eq!(outs[1], store.expected(&path, version, c2));
                    for (pinned, expected) in pins {
                        assert_eq!(pinned, expected);
                    }
                    summary.completed_reads += 2;
                }
                // Oscillate device 0 / device 1 free space above and below 66 MiB (`KEEP_FREE`).
                9 | 10 => {
                    let phase = rng.next_u64();
                    degraded = Self::apply_headroom_phase(&sim, phase);
                }
                // Version rotation on a versioned path (`"v1"` <-> `"v2"`), keeping immutable intact.
                11 => {
                    let path_idx = (rng.next_u64() as usize) % (Self::PATH_COUNT - 1);
                    active_ver[path_idx] ^= 1;
                }
                // Mid-poll `CancelAfterPolls(1..=3)` read drop.
                12..=14 => {
                    let path_idx = 1 + ((rng.next_u64() as usize) % (Self::PATH_COUNT - 1));
                    let size = Self::object_size(path_idx);
                    let path = Self::path_name(path_idx);
                    let version = Self::VERSIONS[active_ver[path_idx]];
                    let range = Self::pick_range(&mut rng, size);
                    let clamped = range.start..range.end.min(size);
                    let polls = 1 + (rng.next_u64() % 3) as usize;
                    {
                        let file = cache.open(path.as_str(), version.map(str::to_owned), size);
                        let mut fut = std::pin::pin!(file.read(range, None));
                        let (_flag, waker) = TestWaker::flag();
                        let mut cx = Context::from_waker(&waker);
                        for poll_idx in 0..polls {
                            if let Poll::Ready(result) = fut.as_mut().poll(&mut cx) {
                                let bytes = result.unwrap();
                                assert_eq!(bytes, store.expected(&path, version, clamped));
                                break;
                            }
                            if poll_idx + 1 < polls {
                                let _ = sim.step();
                            } else {
                                summary.cancellations += 1;
                            }
                        }
                    }
                }
                // Fault injection: chunk read/write EIO & positive short reads/writes.
                15 | 16 => {
                    let fault = rng.next_u64() % 8;
                    match fault {
                        0 => sim.fail_next_chunk_read(io::ErrorKind::Other),
                        1 => sim.fail_next_chunk_write(io::ErrorKind::Other),
                        2 => sim.short_write_next_chunk(PAGE_SIZE),
                        3 => sim.short_read_next_chunk(PAGE_SIZE),
                        4 => sim.short_read_next_chunk(0),
                        5 => sim.short_write_next_chunk(0),
                        fault if self.with_log && fault_at.is_none() => {
                            fault_at = Some(sim.io_stats().log_appends());
                            if fault == 6 {
                                sim.fail_next_log_append(io::ErrorKind::Other);
                            } else {
                                sim.tear_next_log_append(9);
                            }
                        }
                        _ => sim.fail_next_chunk_read(io::ErrorKind::Other),
                    }
                }
                // `admit_committed` with unaligned multi-piece streaming (including 0-byte).
                17 => {
                    let path_idx = (rng.next_u64() as usize) % Self::PATH_COUNT;
                    let size = Self::object_size(path_idx);
                    let path = Self::path_name(path_idx);
                    let version = Self::VERSIONS[active_ver[path_idx]];
                    let full = store.expected(&path, version, 0..size);
                    let cut = (size as usize) / 2;
                    let pieces = [full.slice(..cut), Bytes::new(), full.slice(cut..)];
                    let admitted =
                        exec.drive(cache.admit_committed(path, version.map(str::to_owned), pieces));
                    assert_eq!(admitted.size(), size);
                }
                // Graceful `shutdown().await` warm restart.
                18 | 20 => {
                    sim.run_until_idle();
                    Self::assert_cache_at_rest(&cache);
                    degraded = Self::apply_headroom_phase(&sim, 0);
                    // Write a fresh 1-block path to disk in Batch 1, then trigger one more
                    // `<= 2`-block Batch 2 (`<= 4` disk chunks total, `<= 4` tracked paths) so
                    // Batch 2's `flush_batch_paths` commits `path`'s `Add` record to `<log>`.
                    let path = Self::restart_path(step);
                    let size = if op == 18 {
                        Self::object_size(3)
                    } else {
                        Self::object_size(1)
                    };
                    let bytes = store.expected(&path, Some("v1"), 0..size);
                    let before = sim.io_stats();
                    exec.drive(cache.admit_committed(&path, Some("v1".into()), [bytes]));
                    sim.run_until_idle();
                    if op == 20 {
                        for idx in 0..3_u8 {
                            if sim.io_stats().chunk_writes() > before.chunk_writes() {
                                break;
                            }
                            let flush_p = format!("clock-dst/restart-flush-{step:03}-{idx}");
                            let flush_b = PatternBuilder::bytes(150 + idx, size as usize);
                            exec.drive(cache.admit_committed(
                                &flush_p,
                                Some("v1".into()),
                                [flush_b],
                            ));
                            sim.run_until_idle();
                        }
                    }
                    if op == 20 && step == 0 {
                        // Touch `path` once on disk (`DiskHit::Stay`) so its disk CLOCK reference
                        // bit protects it while Batch 2's `flush_batch_paths` commits `path`'s
                        // `Add` record to `<log>` before `drop(cache)` without `shutdown()`.
                        let probe_gets = store.gets();
                        let warm_probe = cache.open(&path, Some("v1".into()), size);
                        assert_eq!(
                            exec.drive(warm_probe.read(0..size, None)).unwrap(),
                            store.expected(&path, Some("v1"), 0..size)
                        );
                        drop(warm_probe);
                        assert_eq!(store.gets(), probe_gets);
                        let after_batch1 = sim.io_stats().chunk_writes();
                        for idx in 0..3_u8 {
                            if sim.io_stats().chunk_writes() > after_batch1 {
                                break;
                            }
                            let flush_p = format!("clock-dst/restart-flush-{step:03}-{idx}");
                            let flush_b = PatternBuilder::bytes(160 + idx, size as usize);
                            exec.drive(cache.admit_committed(
                                &flush_p,
                                Some("v2".into()),
                                [flush_b],
                            ));
                            sim.run_until_idle();
                        }
                    }
                    let after = sim.io_stats();
                    let wrote = after.chunk_writes() > before.chunk_writes()
                        && after.failed_chunk_writes() == before.failed_chunk_writes()
                        && !log_fault_fired(fault_at);
                    if step < 2 {
                        assert!(wrote, "the fault-free setup must spill");
                    }
                    if op == 18 {
                        shutdown(&cache, fault_at);
                        if self.with_log && wrote {
                            assert!(sim.file_size("drive0/t4.log").unwrap() > 0);
                        }
                        exec.drive(cache.admit_committed(&path, Some("empty".into()), []));
                        if self.with_log {
                            assert_eq!(sim.file_size("drive0/t4.log").unwrap(), 0);
                        }
                        Self::assert_cache_at_rest(&cache);
                    }
                    if log_fault_fired(fault_at) {
                        fault_at = None;
                    }
                    drop(cache);
                    if !self.with_log {
                        assert!(sim.file_size("drive0/t4.log").is_err());
                    }
                    cache = build();
                    let persisted = 0..4097;
                    let file = cache.open(&path, Some("v1".into()), size);
                    let gets = store.gets();
                    let reads = sim.io_stats().chunk_reads();
                    assert_eq!(
                        exec.drive(file.read(persisted.clone(), None)).unwrap(),
                        store.expected(&path, Some("v1"), persisted)
                    );
                    if op == 18 || !self.with_log {
                        assert_eq!(store.gets(), gets + 1);
                        assert_eq!(sim.io_stats().chunk_reads(), reads);
                    } else if step == 0 {
                        assert_eq!(sim.io_stats().chunk_reads(), reads + 1);
                        assert_eq!(store.gets(), gets);
                        summary.warm_restarts += 1;
                    }
                    prev_log_size = sim.file_size("drive0/t4.log").unwrap_or(0);
                }
                // Abrupt `sim.crash_process()` restart.
                _ => {
                    // Force a spill from the two RAM slots before the kill.
                    degraded = Self::apply_headroom_phase(&sim, 0);
                    for n in 3..=18 {
                        let path = Self::spill_path(n);
                        let version = format!("v{n}");
                        let file = cache.open(&path, Some(version.clone()), Self::object_size(1));
                        let bytes = exec.drive(file.read(0..4097, None)).unwrap();
                        assert_eq!(bytes, store.expected(&path, Some(&version), 0..4097));
                        if sim.pending_io_count() > 0 || (sim.step() && sim.pending_io_count() > 0)
                        {
                            break;
                        }
                    }
                    assert!(sim.pending_io_count() > 0 || log_fault_fired(fault_at));
                    if log_fault_fired(fault_at) {
                        fault_at = None;
                    }
                    sim.crash_process();
                    let next = build();
                    drop(cache);
                    cache = next;
                    prev_log_size = sim.file_size("drive0/t4.log").unwrap_or(0);
                    for (idx, &active) in active_ver.iter().enumerate().skip(1) {
                        let path = Self::path_name(idx);
                        let version = Self::VERSIONS[active];
                        let size = Self::object_size(idx);
                        let file = cache.open(&path, version.map(str::to_owned), size);
                        assert_eq!(
                            exec.drive(file.read(0..size, None)).unwrap(),
                            store.expected(&path, version, 0..size)
                        );
                    }
                    summary.crash_restarts += 1;
                }
            }

            sim.run_until_idle();
            Self::assert_cache_at_rest(&cache);
            if let Ok(log_size) = sim.file_size("drive0/t4.log") {
                if log_size != 0 && log_size < prev_log_size {
                    summary.compactions += 1;
                }
                prev_log_size = log_size;
            }
        }

        // Deterministic degraded-pinned `Landing::Passing` probe + post-restore compaction sweep
        // so every seed exercises both `A1` and `A4` even under sparse random draws.
        // Start with both RAM slots free, independent of the last random operation.
        shutdown(&cache, fault_at);
        if log_fault_fired(fault_at) {
            fault_at = None;
        }
        drop(cache);
        cache = build();
        prev_log_size = sim.file_size("drive0/t4.log").unwrap_or(0);
        degraded = Self::apply_headroom_phase(&sim, 3);
        assert!(degraded);
        {
            // Reserve three one-block versions for this probe so all three reads miss.
            let p3 = Self::spill_path(39);
            let sz3 = Self::object_size(1);
            let pin = |index| {
                let file = cache.open(Self::spill_path(index), Some(format!("v{index}")), sz3);
                drop(exec.drive(file.read(0..sz3, None)).unwrap());
                file.try_read_memory(0..sz3).expect("resident probe block")
            };
            let pin1 = pin(37);
            let pin2 = pin(38);
            let f3a = cache.open(&p3, Some("v39".into()), sz3);
            let f3b = f3a.clone();
            let before = store.gets();
            let outs = exec.drive_all(vec![
                Box::pin(async move { f3a.read(0..sz3, None).await.unwrap() }),
                Box::pin(async move { f3b.read(137..sz3, None).await.unwrap() }),
            ]);
            assert_eq!(outs[0], store.expected(&p3, Some("v39"), 0..sz3));
            assert_eq!(outs[1], store.expected(&p3, Some("v39"), 137..sz3));
            assert_eq!(store.gets() - before, 1);
            drop((pin1, pin2));
        }

        Self::apply_headroom_phase(&sim, 0);
        let churn_size = Self::object_size(1);
        for extra_v in 3..=36u8 {
            let churn_path = Self::spill_path(extra_v);
            let ver = format!("v{extra_v}");
            let f = cache.open(churn_path.as_str(), Some(ver.clone()), churn_size);
            let got = exec.drive(f.read(0..churn_size, None)).unwrap();
            assert_eq!(got, store.expected(&churn_path, Some(&ver), 0..churn_size));
            drop(got);
            sim.run_until_idle();
            Self::assert_cache_at_rest(&cache);
            if let Ok(log_size) = sim.file_size("drive0/t4.log") {
                if log_size != 0 && log_size < prev_log_size {
                    summary.compactions += 1;
                }
                prev_log_size = log_size;
            }
        }
        sim.run_until_idle();
        Self::assert_cache_at_rest(&cache);
        shutdown(&cache, fault_at);
        drop(cache);
        sim.run_until_idle();

        let stats = sim.io_stats();
        summary.remote_gets = store.gets();
        summary.chunk_reads = stats.chunk_reads();
        summary.chunk_writes = stats.chunk_writes();
        summary
    }
}

#[test]
fn tiny_capacity_clock_policy_multi_device_headroom_compaction_and_cancellations() {
    const SEEDS: [u64; 6] = [1, 18, 73, 404, 2025, 0x0400_c10c];

    let entries = TinyClockDstWorkload::build_entries();
    let mut total_compactions = 0usize;
    let mut total_degraded_ram_hits = 0usize;
    let mut total_cancellations = 0usize;
    let mut total_warm_restarts = 0usize;
    let mut total_crash_restarts = 0usize;

    let seeds = DstSeedRange::resolve(&SEEDS);
    for (idx, &seed) in seeds.iter().enumerate() {
        DstSeedRange::announce(seed);
        let workload = TinyClockDstWorkload::new(seed);
        let first = workload.run(&entries);
        if idx == 0 {
            let replay = workload.run(&entries);
            assert_eq!(first, replay, "seed {seed} must replay deterministically");
        }
        if workload.with_log {
            total_compactions += first.compactions;
        } else {
            assert_eq!(first.compactions, 0);
        }
        total_degraded_ram_hits += first.degraded_ram_hits;
        total_cancellations += first.cancellations;
        total_warm_restarts += first.warm_restarts;
        total_crash_restarts += first.crash_restarts;
    }

    if seeds.len() >= SEEDS.len() {
        let any_logged = seeds
            .iter()
            .any(|&seed| TinyClockDstWorkload::new(seed).with_log);
        assert!(
            !any_logged || total_compactions > 0,
            "expected online log compactions under max_log_bytes=2048 and max_tracked_paths=4"
        );
        assert!(
            total_degraded_ram_hits > 0,
            "expected degraded low-headroom RAM admissions/hits without freezing RAM"
        );
        assert!(
            total_cancellations > 0,
            "expected mid-poll read cancellations"
        );
        assert!(
            (!any_logged || total_warm_restarts > 0) && total_crash_restarts > 0,
            "expected both verified disk hits after reopen and abrupt crash restarts"
        );
    }
}

#[test]
fn manual_simulation_check_at_rest_flushes_parked_partial_batch_without_blocking() {
    let sim = Simulation::manual(91);
    let exec = LocalExecutor::new(sim.clone());
    let store = ReferenceStore::new((0..17u8).map(|i| {
        (
            format!("b{i}"),
            Some("v1".into()),
            PatternBuilder::bytes(i, BLOCK as usize),
        )
    }));
    let cache = RemoteCache::builder(store)
        .with_memory_capacity(16 * BLOCK)
        .with_disk_file("manual_partial.cache", 32 * BLOCK)
        .with_simulation(&sim)
        .build()
        .unwrap();
    for i in 0..17u8 {
        let f = cache.open(format!("b{i}"), Some("v1".into()), BLOCK);
        drop(exec.drive(f.read(0..BLOCK, None)).unwrap());
    }
    // With 16 RAM chunks (`batch_size = 16`), evicting 1 victim parks a 1-block partial batch;
    // `check_at_rest()` must advance the manual simulation instead of waiting on a condvar.
    cache.check_at_rest().unwrap();
}

/// Places chosen objects on disk alone, then reopens them under the production CLOCK policy, so
/// each scenario starts with a known tier for every block.
struct ClockTierFixture {
    sim: Simulation,
    exec: LocalExecutor,
    store: Arc<ReferenceStore>,
    memory_blocks: u64,
    disk_blocks: u64,
    tracked_paths: usize,
}

impl ClockTierFixture {
    const LOG: &'static str = "tiers.log";
    const VERSION: &'static str = "v1";
    const QUEUE_DEPTH: usize = 4;
    const MAX_LOG_BYTES: u64 = 512;

    fn new(
        seed: u64,
        memory_blocks: u64,
        disk_blocks: u64,
        objects: impl IntoIterator<Item = (String, u64)>,
    ) -> Self {
        let sim = Simulation::manual(seed);
        let store = ReferenceStore::new(objects.into_iter().enumerate().map(
            |(index, (path, size))| {
                let bytes = PatternBuilder::bytes(index as u8, size as usize);
                (path, Some(Self::VERSION.to_owned()), bytes)
            },
        ));
        Self {
            exec: LocalExecutor::new(sim.clone()),
            sim,
            store,
            memory_blocks,
            disk_blocks,
            tracked_paths: 4,
        }
    }

    fn open_cache(&self, on_disk_only: bool) -> RemoteCache {
        let builder = RemoteCache::builder(Arc::<ReferenceStore>::clone(&self.store))
            .with_memory_capacity(self.memory_blocks * BLOCK)
            .with_disk_file("tiers.cache", self.disk_blocks * BLOCK)
            .with_log_file(Self::LOG)
            .with_queue_depth(Self::QUEUE_DEPTH as u32)
            .with_max_log_bytes(Self::MAX_LOG_BYTES)
            .with_max_tracked_paths(self.tracked_paths)
            .with_simulation(&self.sim);
        let builder = if on_disk_only {
            builder.with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        } else {
            builder
        };
        builder.build().unwrap()
    }

    /// Reopening clears the CLOCK bits, so the next hit on each path is its first.
    fn reopen_with_on_disk(&self, paths: &[String]) -> RemoteCache {
        let cache = self.open_cache(true);
        for path in paths {
            self.read(&cache, path);
            // Write each block while its path is still tracked.
            self.sim.run_until_idle();
        }
        self.exec.drive(cache.shutdown()).unwrap();
        drop(cache);
        self.open_cache(false)
    }

    fn contents(&self, path: &str) -> Bytes {
        self.store.expected(path, Some(Self::VERSION), 0..u64::MAX)
    }

    fn file(&self, cache: &RemoteCache, path: &str) -> t4::RemoteFile {
        let size = self.contents(path).len() as u64;
        cache.open(path, Some(Self::VERSION.into()), size)
    }

    fn read(&self, cache: &RemoteCache, path: &str) {
        let file = self.file(cache, path);
        let bytes = self.exec.drive(file.read(0..file.size(), None)).unwrap();
        assert_eq!(bytes, self.contents(path), "{path}");
    }

    fn read_twice(&self, cache: &RemoteCache, path: &str) {
        self.read(cache, path);
        self.read(cache, path);
    }

    /// Counts tracked paths only: a memory probe does not adopt a version from the log.
    fn count_in_memory(&self, cache: &RemoteCache, paths: &[String]) -> usize {
        paths
            .iter()
            .filter(|path| {
                let file = self.file(cache, path);
                file.try_read_memory(0..file.size()).is_some()
            })
            .count()
    }

    fn assert_all_in_memory(&self, cache: &RemoteCache, paths: &[String]) {
        let before = (self.sim.io_stats(), self.store.gets());
        for path in paths {
            self.read(cache, path);
        }
        assert_eq!((self.sim.io_stats(), self.store.gets()), before);
    }

    fn drain(&self, cache: &RemoteCache) {
        self.sim.run_until_idle();
        TinyClockDstWorkload::assert_cache_at_rest(cache);
    }
}

#[test]
fn clock_promotions_without_room_evict_each_failed_disk_block() {
    let fillers = ["ram-0".to_owned(), "ram-1".to_owned()];
    let defaults = [2, 3, 8];
    let seeds = DstSeedRange::resolve(&defaults);
    let mut read_first = 0;
    for &seed in &seeds {
        DstSeedRange::announce(seed);
        let objects = [("three".to_owned(), 2 * BLOCK + 4095)]
            .into_iter()
            .chain(fillers.iter().map(|path| (path.clone(), 4096)));
        let tiers = ClockTierFixture::new(seed, 2, 6, objects);
        let (sim, exec, store) = (&tiers.sim, &tiers.exec, &tiers.store);
        let cache = tiers.reopen_with_on_disk(&["three".to_owned()]);

        // The first hit marks all three blocks, so the next one asks to promote each.
        let three = tiers.file(&cache, "three");
        let range = 17..three.size() - 12;
        let expected = store.expected("three", three.version(), range.clone());
        let first = exec.drive(three.read(range.clone(), None)).unwrap();
        assert_eq!(first, expected);
        for path in &fillers {
            tiers.read(&cache, path);
        }
        assert!(!sim.has_pending_work());

        let (reads, gets) = (sim.io_stats().chunk_reads(), store.gets());
        let mut second = Box::pin(three.read(range, None));
        let mut noop = Context::from_waker(Waker::noop());
        assert!(second.as_mut().poll(&mut noop).is_pending());
        assert_eq!(sim.pending_io_count(), 3);
        assert_eq!(
            tiers.count_in_memory(&cache, &fillers),
            2,
            "no promotion can have found a chunk"
        );

        // Fail the outer two blocks. The middle one reads in full, so their later GETs cannot merge.
        let error_first = SimRng::new(seed).next_usize(2) == 0;
        if error_first {
            sim.fail_next_chunk_read(io::ErrorKind::Other);
        } else {
            sim.short_read_next_chunk(0);
        }
        sim.short_read_next_chunk(BLOCK as usize);
        if error_first {
            sim.short_read_next_chunk(0);
        } else {
            sim.fail_next_chunk_read(io::ErrorKind::Other);
        }
        // Only a refused promotion can queue a victim. Reads can finish before the writer runs.
        assert!(sim.step());
        read_first += usize::from(sim.io_stats().chunk_reads() > reads);
        while sim.pending_io_count() + (sim.io_stats().chunk_reads() - reads) as usize == 3 {
            assert!(sim.step());
        }

        // A disk error sends the whole read to the remote store once and caches nothing.
        assert_eq!(exec.drive(second).unwrap(), expected);
        assert_eq!(sim.io_stats().chunk_reads() - reads, 3);
        assert_eq!(store.gets() - gets, 1);
        // Each failed read evicted its own chunk, and the middle block is still on disk.
        tiers.read(&cache, "three");
        assert_eq!(store.gets() - gets, 3);
        assert_eq!(sim.io_stats().chunk_reads() - reads, 4);
        tiers.drain(&cache);
        exec.drive(cache.shutdown()).unwrap();
    }
    if seeds == defaults {
        assert!(
            (1..seeds.len()).contains(&read_first),
            "expected both writer and I/O first"
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BatchFault {
    None,
    LogError,
    TornLog,
    WriteError,
    ZeroWrite,
}

impl BatchFault {
    const ALL: [Self; 5] = [
        Self::None,
        Self::LogError,
        Self::TornLog,
        Self::WriteError,
        Self::ZeroWrite,
    ];

    fn hits_log(self) -> bool {
        matches!(self, Self::LogError | Self::TornLog)
    }

    /// Fails the next log append, or the chunk write after `whole_writes` complete ones.
    fn inject(self, sim: &Simulation, whole_writes: usize) {
        if matches!(self, Self::WriteError | Self::ZeroWrite) {
            for _ in 0..whole_writes {
                sim.short_write_next_chunk(BLOCK as usize);
            }
        }
        match self {
            Self::None => {}
            Self::LogError => sim.fail_next_log_append(io::ErrorKind::Other),
            Self::TornLog => sim.tear_next_log_append(9),
            Self::WriteError => sim.fail_next_chunk_write(io::ErrorKind::Other),
            Self::ZeroWrite => sim.short_write_next_chunk(0),
        }
    }
}

/// Readers pin three or four of the four disk chunks while the writer takes two RAM victims.
/// The writer evicts both RAM victims but can replace only a disk chunk without readers.
#[test]
fn clock_skips_pinned_disk_chunks_and_releases_excess_ram_victims() {
    let on_disk: Vec<_> = (0..4).map(|index| format!("disk-{index}")).collect();
    let victims: Vec<_> = (0..2).map(|index| format!("victim-{index}")).collect();
    let misses: Vec<_> = (0..2).map(|index| format!("miss-{index}")).collect();
    for pinned in [3, 4] {
        for fault in BatchFault::ALL {
            // With every chunk pinned, neither a log append nor a data write can fail.
            if pinned == 4 && fault != BatchFault::None {
                continue;
            }
            let context = format!("pinned={pinned}, fault={fault:?}");
            let objects = on_disk.iter().chain(&victims).chain(&misses);
            let tiers = ClockTierFixture::new(7, 2, 4, objects.map(|path| (path.clone(), 4096)));
            let sim = &tiers.sim;
            let cache = tiers.reopen_with_on_disk(&on_disk);

            let mut readers: Vec<BoxFuture<'_, ()>> = Vec::new();
            for path in &on_disk[..pinned] {
                let file = tiers.file(&cache, path);
                let expected = tiers.contents(path);
                readers.push(Box::pin(async move {
                    assert_eq!(file.read(0..4096, None).await.unwrap(), expected);
                }));
            }
            let mut noop = Context::from_waker(Waker::noop());
            for reader in &mut readers {
                assert!(reader.as_mut().poll(&mut noop).is_pending());
            }
            assert_eq!(sim.pending_io_count(), pinned);

            // The victims fill RAM. Each miss then queues one victim and its own bytes.
            for path in victims.iter().chain(&misses) {
                tiers.read(&cache, path);
            }
            assert_eq!(tiers.count_in_memory(&cache, &victims), 2, "{context}");
            let before = sim.io_stats();
            fault.inject(sim, 0);
            assert!(sim.step());
            assert_eq!(
                sim.io_stats().log_appends() > before.log_appends(),
                pinned < 4,
                "{context}"
            );
            tiers.exec.drive_all(readers);
            tiers.drain(&cache);

            let placed = 4 - pinned;
            let writes = if fault.hits_log() { 0 } else { placed };
            assert_eq!(
                sim.io_stats().chunk_writes() - before.chunk_writes(),
                writes as u64,
                "{context}"
            );
            assert_eq!(tiers.count_in_memory(&cache, &victims), 0, "{context}");
            let shutdown = tiers.exec.drive(cache.shutdown());
            assert_eq!(shutdown.is_err(), fault.hits_log(), "{context}");
            drop(cache);

            // Replay must still name every pinned block, even after a data write error.
            if !fault.hits_log() {
                let warm = tiers.open_cache(false);
                let gets = tiers.store.gets();
                for path in &on_disk[..pinned] {
                    tiers.read(&warm, path);
                }
                assert_eq!(tiers.store.gets(), gets, "{context}");
                tiers.drain(&warm);
                tiers.exec.drive(warm.shutdown()).unwrap();
            }
        }
    }
}

/// Sixteen memory chunks let CLOCK victims wait for a batch of `QUEUE_DEPTH` blocks.
///
/// The path table holds fewer entries than RAM. The log keeps the initial versions reachable.
#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "Older Clippy versions count the assertions in this scenario."
)]
fn batched_clock_policy_partial_victim_compaction_and_faults() {
    const BATCH: usize = ClockTierFixture::QUEUE_DEPTH;
    let logged: Vec<_> = (0..20).map(|index| format!("logged-{index:02}")).collect();
    let fresh: Vec<_> = (0..BATCH + 3)
        .map(|index| format!("fresh-{index}"))
        .collect();
    let (in_ram, on_disk) = logged.split_at(16);
    for seed in DstSeedRange::resolve(&[0, 1, 2, 3, 6, 15]) {
        DstSeedRange::announce(seed);
        let mut rng = SimRng::new(seed);
        let fault = [
            BatchFault::None,
            BatchFault::WriteError,
            BatchFault::ZeroWrite,
            BatchFault::TornLog,
        ][rng.next_usize(4)];
        let fault_position = rng.next_usize(BATCH);
        let offset = rng.next_usize(8192) as u64;
        let sizes = (0..).map(|index| 1 + (offset + index * 1021) % 8192);
        let paths = logged.iter().chain(&fresh).cloned();
        let mut tiers = ClockTierFixture::new(seed, 16, 20, paths.zip(sizes));
        // Keep the fresh paths and the padded write until CLOCK selects the victims.
        // Path eviction otherwise frees their RAM before the next spill.
        tiers.tracked_paths = fresh.len() + 1 + BATCH;
        let sim = &tiers.sim;
        sim.set_completion_order(DstSeedRange::order(&mut rng));
        let cache = tiers.reopen_with_on_disk(&logged);
        let log_size = || sim.file_size(ClockTierFixture::LOG).unwrap();
        let writes = || sim.io_stats().chunk_writes();
        let log_base = log_size();

        // The second hit on a disk block promotes it. Once RAM is full it queues a victim
        // instead. Unlike a miss it lands no bytes, so nothing flushes a partial batch.
        for path in in_ram {
            tiers.read_twice(&cache, path);
        }
        tiers.assert_all_in_memory(&cache, in_ram);
        let before = writes();
        let (filling, parking) = on_disk.split_last().unwrap();
        for path in parking {
            tiers.read_twice(&cache, path);
            assert!(!sim.has_pending_work(), "a partial batch woke the writer");
        }
        tiers.read(&cache, filling);
        assert_eq!(writes(), before);
        // The fourth victim completes the batch. The read can finish before the writer runs.
        fault.inject(sim, fault_position);
        tiers.read(&cache, filling);
        if sim.pending_io_count() == 0 && writes() == before && sim.has_pending_work() {
            assert!(sim.step());
        }
        let submitted = if fault.hits_log() { 0 } else { BATCH };
        assert_eq!(
            sim.pending_io_count() + (writes() - before) as usize,
            submitted
        );
        tiers.drain(&cache);
        assert_eq!(writes() - before, submitted as u64);

        if fault.hits_log() {
            tiers.exec.drive(cache.shutdown()).unwrap_err();
            for path in &logged {
                tiers.read(&cache, path);
            }
            continue;
        }

        // Refill the four chunks. The next miss flushes whatever the batch left pending, so the
        // log then has the same shape after each fault. It frees one chunk, which the last read
        // refills.
        let (refill, spill) = fresh.split_at(BATCH);
        for path in refill {
            tiers.read(&cache, path);
        }
        assert!(!sim.has_pending_work());
        tiers.read(&cache, &spill[0]);
        tiers.drain(&cache);
        tiers.read(&cache, &spill[1]);

        // Spill one object whose long path brings the log just below its limit.
        let limit = log_base + log_base.max(ClockTierFixture::MAX_LOG_BYTES);
        let unused = limit - log_size();
        let padding = "p".repeat(unused as usize - 100);
        let admit = |version: &str, pieces: &[Bytes]| {
            let admitted = cache.admit_committed(&padding, Some(version.into()), pieces.to_vec());
            tiers.exec.drive(admitted)
        };
        let padded = admit("v1", &[Bytes::from_static(b"padding")]);
        tiers.drain(&cache);
        tiers.read(&cache, &spill[2]);

        let before = writes();
        let parked = 1 + rng.next_usize(BATCH - 1);
        for path in &on_disk[..parked] {
            tiers.read(&cache, path);
        }
        assert!(!sim.has_pending_work());
        // An empty version retires its predecessor and places no block, so only the log's
        // compaction request can wake the writer here.
        let full_log = log_size();
        assert!(full_log < limit);
        assert_eq!(admit("v2", &[]).size(), 0);
        assert!(padded.try_read_memory(0..1).is_none());
        assert!(sim.has_pending_work(), "retirement must request compaction");
        tiers.drain(&cache);
        assert_eq!(writes() - before, parked as u64);
        assert!(log_size() < full_log);
        tiers.exec.drive(cache.shutdown()).unwrap();
        drop((padded, cache));

        // The refused promotions stayed on disk. The victims of each batch that landed joined
        // them, and so did the two that left with the spilled objects.
        let landed = if fault == BatchFault::None { BATCH } else { 0 };
        let warm = on_disk.len() + landed + 2 + parked;
        let cache = tiers.open_cache(false);
        let gets = tiers.store.gets();
        for path in &logged {
            tiers.read(&cache, path);
        }
        assert_eq!(tiers.store.gets() - gets, logged.len() - warm);
        tiers.drain(&cache);
        tiers.exec.drive(cache.shutdown()).unwrap();
    }
}
