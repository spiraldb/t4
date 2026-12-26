use super::*;

#[derive(Debug, PartialEq, Eq)]
struct ReplayTranscript {
    reads: Vec<Bytes>,
    wake_orders: Vec<Vec<usize>>,
    v2_reads: usize,
    sweep_bytes_written: u64,
    remote_gets: usize,
    chunk_reads: u64,
    chunk_writes: u64,
    log_appends: u64,
    bytes_read: u64,
    bytes_written: u64,
    boot_id: String,
    now: Duration,
    log_bytes: Vec<u8>,
}

impl ReplayTranscript {
    const OPS_PER_SEED: usize = 48;

    fn run(seed: u64, ops: &[u8], entries: &[(String, Option<String>, Bytes)]) -> Self {
        const VERSIONS: [&str; 2] = ["v1", "v2"];
        const PATH_COUNT: usize = 4;
        const BLOCKS_PER_FILE: u64 = 3;

        let sim = Simulation::manual(seed);
        sim.set_completion_order(IoCompletionOrder::SeededRandom);

        let file_len = (BLOCKS_PER_FILE * BLOCK) as usize;
        let paths: Vec<String> = (0..PATH_COUNT).map(|i| format!("obj_{i}")).collect();
        let store = ReferenceStore::new(entries.iter().cloned());

        // 1 memory block + 4 disk chunks (2 drives x 2 chunks) < 12 blocks per version,
        // so reads force disk eviction, chunk reuse, and persistence log churn/compaction.
        let build = || {
            RemoteCache::builder(store.clone())
                .with_memory_capacity(BLOCK)
                .with_disk_file("nvme0.cache", 2 * BLOCK)
                .with_disk_file("nvme1.cache", 2 * BLOCK)
                .with_log_file("t4.log")
                .with_simulation(&sim)
                .build()
                .unwrap()
        };

        let exec = LocalExecutor::new(sim.clone());
        let mut cache = build();
        let mut active_version = [0usize; PATH_COUNT];
        let mut reads = Vec::new();
        let mut wake_orders = Vec::new();
        let mut v2_reads = 0usize;

        let mut verify_read = |cache: &RemoteCache,
                               path_idx: usize,
                               ver_idx: usize,
                               block_idx: u64,
                               op: u8,
                               reads: &mut Vec<Bytes>,
                               wake_orders: &mut Vec<Vec<usize>>| {
            if ver_idx == 1 {
                v2_reads += 1;
            }
            let path = &paths[path_idx];
            let version = VERSIONS[ver_idx];
            let offset = block_idx * BLOCK + u64::from(op % 37) * 64;
            let len = 512 + u64::from(op % 13) * 512;
            let range = offset..(offset + len).min(file_len as u64);
            let handle = cache.open(path, Some(version.to_owned()), file_len as u64);
            let expected = store.expected(path, Some(version), range.clone());
            let (mut batch_reads, wakes) = exec
                .drive_all_recording(vec![Box::pin(async move {
                    handle.read(range, None).await.unwrap()
                }) as BoxFuture<'_, Bytes>]);
            let got = batch_reads.pop().unwrap();
            assert_eq!(got, expected);
            reads.push(got);
            wake_orders.push(wakes);
        };

        // Deterministic 6-block warm-up on the 1-RAM + 4-disk cache: flushing 5 evicted blocks
        // onto 4 disk chunks within one uninterrupted cache lifetime requires live disk eviction.
        for idx in 0..6usize {
            let path_idx = idx / BLOCKS_PER_FILE as usize;
            let block_idx = (idx % BLOCKS_PER_FILE as usize) as u64;
            verify_read(
                &cache,
                path_idx,
                0,
                block_idx,
                idx as u8,
                &mut reads,
                &mut wake_orders,
            );
            let _ = sim.run_until_idle();
        }
        let warmup_eviction_bytes = sim.io_stats().bytes_written();

        // Block five left RAM for disk when block six arrived. Check it before any
        // injected fault can invalidate the log or force a remote retry.
        exec.drive(cache.shutdown()).expect("warm-up shutdown");
        drop(cache);
        let gets = store.gets();
        let disk_reads = sim.io_stats().chunk_reads();
        cache = build();
        verify_read(&cache, 1, 0, 1, 4, &mut reads, &mut wake_orders);
        assert_eq!(
            store.gets(),
            gets,
            "warm restart refetched a persisted block"
        );
        assert!(sim.io_stats().chunk_reads() > disk_reads);

        // Each queued fault affects one append. Unused faults survive a crash
        // or reboot, so use the absolute append index across cache lifetimes.
        let mut faults = Vec::<u64>::new();
        let shutdown = |cache: &RemoteCache, fault_at: Option<u64>| {
            let result = exec.drive(cache.shutdown());
            if fault_at.is_some_and(|at| sim.io_stats().log_appends() > at) {
                assert!(result.is_err(), "shutdown lost an injected log failure");
                assert_eq!(sim.file_size("t4.log").unwrap(), 0);
            } else {
                result.expect("clean shutdown");
            }
        };
        for &op in ops {
            match op % 14 {
                0..=3 => {
                    let path_idx = (op as usize) % PATH_COUNT;
                    let block_idx = u64::from((op >> 2) % BLOCKS_PER_FILE as u8);
                    verify_read(
                        &cache,
                        path_idx,
                        active_version[path_idx],
                        block_idx,
                        op,
                        &mut reads,
                        &mut wake_orders,
                    );
                }
                4..=5 => {
                    // Issue 3 concurrent reads across files/blocks to exercise SeededRandom reordering.
                    let mut futs: Vec<BoxFuture<'_, Bytes>> = Vec::with_capacity(3);
                    let mut expected_slices = Vec::with_capacity(3);
                    for k in 0..3usize {
                        let path_idx = (op as usize + k) % PATH_COUNT;
                        let version = VERSIONS[active_version[path_idx]];
                        let block_idx =
                            (((op >> 2) as usize + k) % BLOCKS_PER_FILE as usize) as u64;
                        let offset =
                            block_idx * BLOCK + u64::from((op.wrapping_add(k as u8)) % 37) * 64;
                        let len = 512 + u64::from(op % 13) * 512;
                        let path = &paths[path_idx];
                        let range = offset..(offset + len).min(file_len as u64);
                        expected_slices.push(store.expected(path, Some(version), range.clone()));
                        let handle = cache.open(path, Some(version.to_owned()), file_len as u64);
                        futs.push(Box::pin(
                            async move { handle.read(range, None).await.unwrap() },
                        ));
                    }
                    let (got_batch, wakes) = exec.drive_all_recording(futs);
                    assert_eq!(got_batch, expected_slices);
                    reads.extend(got_batch);
                    wake_orders.push(wakes);
                }
                6 => {
                    // Flip a path to its other ETag version and read it to exercise stale-version
                    // retirement and compaction/replay interactions.
                    let path_idx = (op as usize / 14) % PATH_COUNT;
                    active_version[path_idx] ^= 1;
                    let block_idx = u64::from((op >> 3) % BLOCKS_PER_FILE as u8);
                    verify_read(
                        &cache,
                        path_idx,
                        active_version[path_idx],
                        block_idx,
                        op,
                        &mut reads,
                        &mut wake_orders,
                    );
                }
                7 => {
                    // Inject a one-shot chunk read fault (EIO or short read).
                    if (op / 14).is_multiple_of(2) {
                        sim.fail_next_chunk_read(io::ErrorKind::Other);
                    } else {
                        sim.short_read_next_chunk(256);
                    }
                }
                8 => {
                    // Inject a one-shot chunk write EIO.
                    sim.fail_next_chunk_write(io::ErrorKind::Other);
                }
                9 => {
                    let next = sim.io_stats().log_appends();
                    faults.push(faults.last().map_or(next, |last| next.max(last + 1)));
                    if (op / 14).is_multiple_of(2) {
                        sim.fail_next_log_append(io::ErrorKind::Other);
                    } else {
                        sim.tear_next_log_append(9);
                    }
                }
                10 => {
                    // Advance virtual clock and step background work.
                    sim.advance_time(Duration::from_millis(u64::from(op) + 1));
                    let _ = sim.run_until_idle();
                }
                restart => {
                    // Clean shutdown, process crash and host reboot each exercise
                    // a different block after the cache returns.
                    match restart {
                        11 => shutdown(&cache, faults.first().copied()),
                        12 => {
                            let _ = sim.step();
                            sim.crash_process();
                        }
                        _ => sim.reboot_host(),
                    }
                    faults.retain(|&at| at >= sim.io_stats().log_appends());
                    if restart == 11 {
                        drop(cache);
                        cache = build();
                    } else {
                        // Reopen before the dead process drops its handles.
                        cache = build();
                    }
                    let path_idx = (op as usize / 14) % PATH_COUNT;
                    verify_read(
                        &cache,
                        path_idx,
                        active_version[path_idx],
                        u64::from(restart - 11),
                        op,
                        &mut reads,
                        &mut wake_orders,
                    );
                }
            }
        }

        // Final shutdown + restart pass verifying every active path/version remains readable.
        shutdown(&cache, faults.first().copied());
        drop(cache);
        faults.retain(|&at| at >= sim.io_stats().log_appends());
        let verified = build();
        for (path_idx, &ver_idx) in active_version.iter().enumerate() {
            for block_idx in 0..BLOCKS_PER_FILE {
                verify_read(
                    &verified,
                    path_idx,
                    ver_idx,
                    block_idx,
                    path_idx as u8,
                    &mut reads,
                    &mut wake_orders,
                );
            }
        }
        shutdown(&verified, faults.first().copied());
        drop(verified);
        let _ = sim.run_until_idle();

        let stats = sim.io_stats();
        Self {
            reads,
            wake_orders,
            v2_reads,
            sweep_bytes_written: warmup_eviction_bytes,
            remote_gets: store.gets(),
            chunk_reads: stats.chunk_reads(),
            chunk_writes: stats.chunk_writes(),
            log_appends: stats.log_appends(),
            bytes_read: stats.bytes_read(),
            bytes_written: stats.bytes_written(),
            boot_id: sim.boot_id(),
            now: sim.now(),
            log_bytes: sim.read_file("t4.log").unwrap_or_default(),
        }
    }
}

#[test]
fn seeded_replay_is_bit_for_bit_deterministic_across_seeded_workloads() {
    const SEEDS: [u64; 6] = [1, 7, 42, 99, 2025, 0x5eed_cafe];

    let file_len = (3 * BLOCK) as usize;
    let entries: Vec<(String, Option<String>, Bytes)> = (0..4usize)
        .flat_map(|i| {
            let path = format!("obj_{i}");
            ["v1", "v2"]
                .into_iter()
                .enumerate()
                .map(move |(ver_idx, ver)| {
                    let tag = (100 + ver_idx * 50 + i) as u8;
                    (
                        path.clone(),
                        Some(ver.to_owned()),
                        PatternBuilder::bytes(tag, file_len),
                    )
                })
        })
        .collect();

    let mut total_chunk_writes = 0u64;
    let mut total_failed_chunk_writes = 0u64;
    let mut total_chunk_reads = 0u64;
    let mut total_log_appends = 0u64;
    let mut total_v2_reads = 0usize;

    let seeds = DstSeedRange::resolve(&SEEDS);
    for (idx, &seed) in seeds.iter().enumerate() {
        DstSeedRange::announce(seed);
        let ops = PatternBuilder::ops(seed, ReplayTranscript::OPS_PER_SEED);
        let first = ReplayTranscript::run(seed, &ops, &entries);
        if idx < SEEDS.len() {
            let second = ReplayTranscript::run(seed, &ops, &entries);
            assert_eq!(first, second, "seed {seed} produced divergent replay");
        }
        // More than four blocks of writes prove that the warm-up reused disk space.
        assert!(
            first.sweep_bytes_written > 4 * BLOCK,
            "seed {seed} uninterrupted 6-block sweep must evict and reuse 4-chunk disk (wrote {} bytes)",
            first.sweep_bytes_written
        );
        total_chunk_writes += first.chunk_writes;
        total_failed_chunk_writes += first.chunk_writes - (first.bytes_written / BLOCK);
        total_chunk_reads += first.chunk_reads;
        total_log_appends += first.log_appends;
        total_v2_reads += first.v2_reads;
    }

    if seeds.len() >= SEEDS.len() {
        assert!(total_chunk_writes > 24);
        assert!(
            total_failed_chunk_writes > 0,
            "seeded replay must trigger injected chunk-write faults"
        );
        assert!(
            total_v2_reads > 0,
            "seeded replay must exercise v1 -> v2 version transitions"
        );
        assert!(total_chunk_reads > 0);
        assert!(total_log_appends > 0);
    }
}

#[test]
fn nightly_seeds_select_distinct_operation_schedules() {
    let schedules: std::collections::HashSet<_> = (0..4096)
        .map(|seed| PatternBuilder::ops(seed, ReplayTranscript::OPS_PER_SEED))
        .collect();
    assert_eq!(schedules.len(), 4096);
}
