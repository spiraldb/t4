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
}

impl TinyClockDstWorkload {
    const KEEP_FREE: u64 = (64 << 20) + 2 * BLOCK;
    const SIZES: [u64; 4] = [0, 4097, BLOCK + 137, 2 * BLOCK + 4095];
    const PATH_COUNT: usize = 7;
    const VERSIONS: [Option<&'static str>; 3] = [Some("v1"), Some("v2"), None];

    fn new(seed: u64) -> Self {
        Self { seed }
    }

    fn next_u64(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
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
            }
        }
        entries
    }

    fn pick_range(rng: &mut u64, size: u64) -> Range<u64> {
        debug_assert!(size > 0);
        let r = Self::next_u64(rng);
        let mode = r % 5;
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
                let len = 1 + (r >> 8) % 8192;
                let start = size.saturating_sub(len.min(size));
                start..(size + ((r >> 24) % 64))
            }
            // Small read near page edge.
            3 => {
                let start = ((r >> 8) % size).min(size - 1);
                let len = 1 + ((r >> 20) % (2 * PAGE_SIZE as u64));
                start..(start + len)
            }
            // Arbitrary valid span.
            _ => {
                let a = (r >> 8) % size;
                let b = (Self::next_u64(rng) % size).max(a) + 1;
                a..b
            }
        }
    }

    #[cfg(feature = "__fuzz")]
    fn assert_cache_at_rest(cache: &RemoteCache) {
        cache
            .check_at_rest()
            .unwrap_or_else(|err| panic!("ClockPolicy DST check_at_rest failed: {err}"));
    }

    #[cfg(not(feature = "__fuzz"))]
    fn assert_cache_at_rest(_cache: &RemoteCache) {}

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

    fn run(&self, entries: &[(String, Option<String>, Bytes)]) -> TinyClockDstSummary {
        const STEP_COUNT: usize = 64;

        let mut rng = self.seed ^ 0xA5A5_5A5A_F0F0_0F0F;
        let sim = Simulation::manual(self.seed);
        sim.set_completion_order(IoCompletionOrder::SeededRandom);
        sim.set_prefix_device("drive0/*", 0);
        sim.set_prefix_device("drive1/*", 1);
        let mut degraded = Self::apply_headroom_phase(&sim, 0);

        let mut store = ReferenceStore::new(entries.iter().cloned());
        Arc::get_mut(&mut store).unwrap().yield_on_get = true;
        let build = || {
            // Intentionally uses production-default `ClockPolicy` (no `.with_placement_policy`).
            RemoteCache::builder(store.clone())
                .with_memory_capacity(2 * BLOCK)
                .with_disk_file("drive0/a.cache", 2 * BLOCK)
                .with_disk_file("drive1/b.cache", 2 * BLOCK)
                .with_log_file("drive0/t4.log")
                .with_max_log_bytes(2048)
                .with_max_tracked_paths(4)
                .with_simulation(&sim)
                .build()
                .unwrap()
        };

        let exec = LocalExecutor::new(sim.clone());
        let mut cache = build();
        assert_eq!(sim.file_device("drive0/a.cache").unwrap(), 0);
        assert_eq!(sim.file_device("drive1/b.cache").unwrap(), 1);

        let mut active_ver = [0usize; Self::PATH_COUNT];
        // Path 6 exercises immutable `None` version alongside versioned `"v1"`/`"v2"` paths.
        active_ver[Self::PATH_COUNT - 1] = 2;

        let mut prev_log_size = sim.file_size("drive0/t4.log").unwrap_or(0);
        let mut summary = TinyClockDstSummary::default();

        for step in 0..STEP_COUNT {
            let op = Self::next_u64(&mut rng) % 20;
            match op {
                // Single read across 0-byte and unaligned multi-block objects.
                0..=6 => {
                    let path_idx = (Self::next_u64(&mut rng) as usize) % Self::PATH_COUNT;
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
                        if degraded && clamped.end - clamped.start <= BLOCK {
                            let gets_before = store.gets();
                            let warm = exec.drive(file.read(clamped.clone(), None)).unwrap();
                            assert_eq!(warm, expected);
                            if store.gets() == gets_before {
                                summary.degraded_ram_hits += 1;
                            }
                        }
                    }
                }
                // Concurrent reads + pinned RAM + degraded headroom -> `Landing::Passing`.
                7 | 8 => {
                    // Hold zero-copy pins on up to 2 resident single-block reads while degraded,
                    // then coalesce two concurrent readers on another unaligned object.
                    let mut pins = Vec::new();
                    for pin_idx in [1usize, 2] {
                        let p = Self::path_name(pin_idx);
                        let v = Self::VERSIONS[active_ver[pin_idx]];
                        let sz = Self::object_size(pin_idx);
                        let f = cache.open(p.as_str(), v.map(str::to_owned), sz);
                        if let Some(mem) = f.try_read_memory(0..sz.min(4096)) {
                            pins.push((mem, store.expected(&p, v, 0..sz.min(4096))));
                        }
                    }
                    let target_idx =
                        1 + ((Self::next_u64(&mut rng) as usize) % (Self::PATH_COUNT - 1));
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
                    let phase = Self::next_u64(&mut rng);
                    degraded = Self::apply_headroom_phase(&sim, phase);
                }
                // Version rotation on a versioned path (`"v1"` <-> `"v2"`), keeping immutable intact.
                11 => {
                    let path_idx = (Self::next_u64(&mut rng) as usize) % (Self::PATH_COUNT - 1);
                    active_ver[path_idx] ^= 1;
                }
                // Mid-poll `CancelAfterPolls(1..=3)` read drop.
                12..=14 => {
                    let path_idx =
                        1 + ((Self::next_u64(&mut rng) as usize) % (Self::PATH_COUNT - 1));
                    let size = Self::object_size(path_idx);
                    let path = Self::path_name(path_idx);
                    let version = Self::VERSIONS[active_ver[path_idx]];
                    let range = Self::pick_range(&mut rng, size);
                    let clamped = range.start..range.end.min(size);
                    let polls = 1 + (Self::next_u64(&mut rng) % 3) as usize;
                    {
                        let file = cache.open(path.as_str(), version.map(str::to_owned), size);
                        let mut fut = std::pin::pin!(file.read(range, None));
                        let (_flag, waker) = TestWaker::flag();
                        let mut cx = Context::from_waker(&waker);
                        for poll_idx in 0..polls {
                            if let Poll::Ready(result) = fut.as_mut().poll(&mut cx) {
                                let bytes = result.unwrap();
                                assert_eq!(bytes, store.expected(&path, version, clamped.clone()));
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
                15 | 16 => match Self::next_u64(&mut rng) % 4 {
                    0 => sim.fail_next_chunk_read(io::ErrorKind::Other),
                    1 => sim.fail_next_chunk_write(io::ErrorKind::Other),
                    2 => sim.short_write_next_chunk(PAGE_SIZE),
                    _ => sim.short_read_next_chunk(PAGE_SIZE),
                },
                // `admit_committed` with unaligned multi-piece streaming (including 0-byte).
                17 => {
                    let path_idx = (Self::next_u64(&mut rng) as usize) % Self::PATH_COUNT;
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
                18 => {
                    sim.run_until_idle();
                    Self::assert_cache_at_rest(&cache);
                    exec.drive(cache.shutdown()).unwrap();
                    drop(cache);
                    cache = build();
                    prev_log_size = sim.file_size("drive0/t4.log").unwrap_or(0);
                    summary.warm_restarts += 1;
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
                    assert!(sim.pending_io_count() > 0);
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
                if log_size < prev_log_size {
                    summary.compactions += 1;
                }
                prev_log_size = log_size;
            }
        }

        // Deterministic degraded-pinned `Landing::Passing` probe + post-restore compaction sweep
        // so every seed exercises both `A1` and `A4` even under sparse random draws.
        // Start with both RAM slots free, independent of the last random operation.
        exec.drive(cache.shutdown()).unwrap();
        drop(cache);
        cache = build();
        prev_log_size = sim.file_size("drive0/t4.log").unwrap();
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

        // Restore both devices and keep one hot RAM block across disk compaction.
        let _ = Self::apply_headroom_phase(&sim, 0);
        let hot_path = Self::path_name(2);
        let hot_size = Self::object_size(2);
        let hot_file = cache.open(hot_path.as_str(), Some("v1".into()), hot_size);
        let _ = exec.drive(hot_file.read(0..4097, None)).unwrap();
        let churn_size = Self::object_size(1);
        for extra_v in 3..=36u8 {
            let churn_path = Self::spill_path(extra_v);
            // Touch hot RAM block before every 1-block cold miss so Clock keeps it in RAM.
            let hot_bytes = exec.drive(hot_file.read(0..4097, None)).unwrap();
            assert_eq!(hot_bytes, store.expected(&hot_path, Some("v1"), 0..4097));
            drop(hot_bytes);

            let ver = format!("v{extra_v}");
            let f = cache.open(churn_path.as_str(), Some(ver.clone()), churn_size);
            let got = exec.drive(f.read(0..churn_size, None)).unwrap();
            assert_eq!(got, store.expected(&churn_path, Some(&ver), 0..churn_size));
            drop(got);
            sim.run_until_idle();
            Self::assert_cache_at_rest(&cache);
            if let Ok(log_size) = sim.file_size("drive0/t4.log") {
                if log_size < prev_log_size {
                    summary.compactions += 1;
                }
                prev_log_size = log_size;
            }
        }
        let post_compact = exec.drive(hot_file.read(0..4097, None)).unwrap();
        assert_eq!(post_compact, store.expected(&hot_path, Some("v1"), 0..4097));
        drop(post_compact);
        assert!(hot_file.try_read_memory(0..4097).is_some());

        sim.run_until_idle();
        Self::assert_cache_at_rest(&cache);
        exec.drive(cache.shutdown()).unwrap();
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
    const SEEDS: [u64; 6] = [1, 19, 73, 404, 2026, 0x0400_c10c];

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
        total_compactions += first.compactions;
        total_degraded_ram_hits += first.degraded_ram_hits;
        total_cancellations += first.cancellations;
        total_warm_restarts += first.warm_restarts;
        total_crash_restarts += first.crash_restarts;
    }

    if seeds.len() >= SEEDS.len() {
        assert!(
            total_compactions > 0,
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
            total_warm_restarts > 0 && total_crash_restarts > 0,
            "expected both graceful warm restarts and abrupt crash restarts"
        );
    }
}
