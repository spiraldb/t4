#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::collections::BTreeSet;
use std::sync::Mutex;

use t4::ObjectVersion;

use super::*;

/// Only the last version and size for each path can survive a process crash.
struct FetchedVersion {
    version: String,
    size: u64,
    blocks: BTreeSet<u64>,
}

impl FetchedVersion {
    fn new(handle: &t4::RemoteFile) -> Self {
        Self {
            version: handle.object_version().as_tag().unwrap().to_owned(),
            size: handle.size(),
            blocks: BTreeSet::new(),
        }
    }

    fn matches(&self, handle: &t4::RemoteFile) -> bool {
        Some(self.version.as_str()) == handle.object_version().as_tag()
            && self.size == handle.size()
    }

    fn covers(&self, range: &Range<u64>) -> bool {
        (range.start / BLOCK..=(range.end - 1) / BLOCK).all(|block| self.blocks.contains(&block))
    }

    fn record_get(&mut self, version: Option<&str>, range: Range<u64>) {
        assert_eq!(version, Some(self.version.as_str()));
        self.blocks
            .extend(range.start / BLOCK..=(range.end - 1) / BLOCK);
    }
}

/// Track each GET range because a sibling request in the same batch can also increment `gets`.
struct ReplayStore {
    source: Arc<ReferenceStore>,
    fetched: Mutex<BTreeMap<String, FetchedVersion>>,
}

impl ReplayStore {
    fn new(source: Arc<ReferenceStore>) -> Arc<Self> {
        Arc::new(Self {
            source,
            fetched: Mutex::default(),
        })
    }

    fn reboot_host(&self, sim: &Simulation) {
        sim.reboot_host();
        self.fetched.lock().unwrap().clear();
    }

    fn fetched_range(&self, handle: &t4::RemoteFile, range: &Range<u64>) -> bool {
        self.fetched
            .lock()
            .unwrap()
            .get(handle.path())
            .is_some_and(|file| file.matches(handle) && file.covers(range))
    }

    async fn read(&self, handle: &t4::RemoteFile, range: Range<u64>) -> Bytes {
        let resolved = range.start..range.end.min(handle.size());
        let hit = handle.try_read_memory(range.clone());
        if resolved.is_empty() {
            assert!(hit.is_none());
            let error = handle.read(range, None).await.unwrap_err();
            assert!(
                matches!(error.downcast_ref::<Error>(), Some(Error::RangeOutOfBounds)),
                "{error}"
            );
            // A valid read never returns empty bytes in the transcript.
            return Bytes::new();
        }
        let expected = self.source.expected(
            handle.path(),
            handle.object_version().as_tag(),
            resolved.clone(),
        );
        if let Some(bytes) = hit {
            assert_ne!(handle.object_version(), &ObjectVersion::Uncached);
            if handle.object_version().as_tag().is_some() {
                assert!(self.fetched_range(handle, &resolved));
            }
            assert_eq!(bytes, expected);
        }

        // Untagged reads run alone. They must not change the evidence for tagged blocks.
        if handle.object_version().as_tag().is_none() {
            let before = self.source.gets();
            let bytes = handle.read(range, None).await.unwrap();
            assert_eq!(bytes, expected);
            if handle.object_version() == &ObjectVersion::Uncached {
                assert!(self.source.gets() > before);
            }
            return bytes;
        }

        // GET lacks the file size. Each batch reads distinct paths, so the handle
        // identifies the version for every GET until this read completes.
        let needs_get = {
            let mut fetched = self.fetched.lock().unwrap();
            let file = fetched
                .entry(handle.path().to_owned())
                .or_insert_with(|| FetchedVersion::new(handle));
            if !file.matches(handle) {
                *file = FetchedVersion::new(handle);
            }
            !file.covers(&resolved)
        };
        let before = self.source.gets();
        let bytes = handle.read(range.clone(), None).await.unwrap();
        assert_eq!(bytes, expected);
        if needs_get {
            assert!(
                self.source.gets() > before && self.fetched_range(handle, &resolved),
                "missing GET for {} {:?} size {} {range:?} after retirement",
                handle.path(),
                handle.object_version().as_tag(),
                handle.size(),
            );
        }
        bytes
    }
}

#[async_trait]
impl RemoteStorage for ReplayStore {
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        let body = self.source.get(path, version, range.clone()).await?;
        if version.is_some() {
            self.fetched
                .lock()
                .unwrap()
                .get_mut(path)
                .unwrap()
                .record_get(version, range);
        }
        Ok(body)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ReplayTranscript {
    reads: Vec<Bytes>,
    wake_orders: Vec<Vec<usize>>,
    v2_reads: usize,
    sweep_bytes_written: u64,
    remote_gets: usize,
    chunk_reads: u64,
    chunk_writes: u64,
    failed_chunk_writes: u64,
    log_appends: u64,
    bytes_read: u64,
    bytes_written: u64,
    bytes_before_faults: u64,
    boot_id: String,
    now: Duration,
    log_bytes: Vec<u8>,
}

impl ReplayTranscript {
    const OPS_PER_SEED: usize = 48;

    fn read_range(offset: u64, len: u64, size: u64, choice: usize) -> Range<u64> {
        match choice {
            0 => size - len..size + len,
            1 => size + offset..size + offset + len,
            2 => offset..offset,
            3 => offset + len..offset,
            _ => offset..offset + len,
        }
    }

    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    fn run(
        seed: u64,
        observe_sim: bool,
        ops: &[u8],
        entries: &[(String, Option<String>, Bytes)],
    ) -> Self {
        const VERSIONS: [&str; 2] = ["v1", "v2"];
        const PATH_COUNT: usize = 4;
        const BLOCKS_PER_FILE: u64 = 3;

        let sim = Simulation::manual(seed);
        let mut rng = SimRng::new(seed);
        sim.set_completion_order(DstSeedRange::order(&mut rng));
        sim.set_overwrites_allocate_blocks(seed & 1 == 1);

        let file_len = (BLOCKS_PER_FILE * BLOCK) as usize;
        let paths: Vec<String> = (0..PATH_COUNT).map(|i| format!("obj_{i}")).collect();
        let store = ReferenceStore::new(entries.iter().cloned());
        let replay = ReplayStore::new(Arc::clone(&store));

        let memory_blocks = 1 + rng.next_usize(2) as u64;
        let bounded = rng.next_usize(2) == 1;
        let handles_for = |cache: &RemoteCache| {
            paths
                .iter()
                .map(|path| VERSIONS.map(|tag| cache.open(path, tag, file_len as u64)))
                .collect::<Vec<_>>()
        };
        let build = || {
            let builder = RemoteCache::builder(Arc::<ReplayStore>::clone(&replay))
                .with_memory_capacity(memory_blocks * BLOCK)
                .with_direct_io(seed & 2 != 0)
                .with_disk_file("nvme0.cache", 2 * BLOCK)
                .with_disk_file("nvme1.cache", 2 * BLOCK)
                .with_log_file("t4.log")
                .with_simulation(&sim);
            let builder = if bounded {
                builder.with_max_tracked_paths(2)
            } else {
                builder
            };
            let cache = builder.build().unwrap();
            assert!(matches!(
                RemoteCache::builder(Arc::<ReplayStore>::clone(&replay))
                    .with_memory_capacity(BLOCK)
                    .with_disk_file("nvme1.cache", 2 * BLOCK)
                    .with_simulation(&sim)
                    .build(),
                Err(Error::Busy)
            ));
            cache
        };

        let exec = LocalExecutor::new(sim.clone());
        let mut cache = build();
        let mut handles = handles_for(&cache);
        let mut active_version = [0usize; PATH_COUNT];
        let mut reads = Vec::new();
        let mut wake_orders = Vec::new();
        let mut v2_reads = 0usize;

        let verify_read = |handles: &[[t4::RemoteFile; 2]],
                           path_idx: usize,
                           ver_idx: usize,
                           block_idx: u64,
                           op: u8,
                           reads: &mut Vec<Bytes>,
                           wake_orders: &mut Vec<Vec<usize>>| {
            let handle = &handles[path_idx][ver_idx];
            let offset = block_idx * BLOCK + u64::from(op % 37) * 64;
            let len = 512 + u64::from(op % 13) * 512;
            let (mut batch_reads, wakes) = exec
                .drive_all_recording(vec![
                    Box::pin(replay.read(handle, offset..offset + len)) as BoxFuture<'_, Bytes>
                ]);
            let got = batch_reads.pop().unwrap();
            reads.push(got);
            wake_orders.push(wakes);
        };

        // Force reuse of a disk chunk even with two memory slots.
        for idx in 0..5 + memory_blocks as usize {
            let path_idx = idx / BLOCKS_PER_FILE as usize;
            let block_idx = (idx % BLOCKS_PER_FILE as usize) as u64;
            verify_read(
                &handles,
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

        // Block five resides on disk in both configurations. Check it before any
        // injected fault can invalidate the log or force a remote retry.
        drop(handles);
        exec.drive(cache.shutdown()).expect("warm-up shutdown");
        drop(cache);
        let gets = store.gets();
        let disk_reads = sim.io_stats().chunk_reads();
        cache = build();
        handles = handles_for(&cache);
        verify_read(&handles, 1, 0, 1, 4, &mut reads, &mut wake_orders);
        assert_eq!(
            store.gets(),
            gets,
            "warm restart refetched a persisted block"
        );
        assert!(sim.io_stats().chunk_reads() > disk_reads);

        // Verify torn-tail replay preserves the committed prefix across both 12-byte record
        // header cuts and record body cuts rather than falling back to a cold start.
        for idx in 0..1 + memory_blocks as usize {
            verify_read(
                &handles,
                2 + (idx / 2),
                1,
                (idx % 2) as u64,
                7,
                &mut reads,
                &mut wake_orders,
            );
        }
        // The reads can append a Free for obj_2/v1. Preserve that record.
        // Tear only the next writer append before its chunk writes reach disk.
        let committed_base_len = sim.file_size("t4.log").unwrap();
        assert!(sim.step());
        assert!(sim.pending_io_count() > 0);
        let grown_len = sim.file_size("t4.log").unwrap();
        assert!(grown_len > committed_base_len);
        let tail_bytes = grown_len - committed_base_len;
        let cut = if rng.next_usize(2) == 0 {
            // Cut inside the 12-byte record header (`len + body crc + header crc`).
            tail_bytes.saturating_sub(5).max(1)
        } else {
            // Cut inside the record payload body.
            1.min(tail_bytes)
        };
        drop(handles);
        sim.truncate_file("t4.log", grown_len - cut).unwrap();
        sim.crash_process();
        drop(cache);
        cache = build();
        handles = handles_for(&cache);
        let gets_before_prefix = store.gets();
        let reads_before_prefix = sim.io_stats().chunk_reads();
        verify_read(&handles, 1, 0, 1, 4, &mut reads, &mut wake_orders);
        assert_eq!(
            store.gets(),
            gets_before_prefix,
            "torn tail discarded committed prefix on disk"
        );
        assert_eq!(sim.io_stats().chunk_reads(), reads_before_prefix + 1);

        if bounded {
            let evict_live_paths = |cache: &RemoteCache| {
                for probe in ["probe_a", "probe_b"] {
                    exec.drive(cache.admit_committed(probe, "v1", [Bytes::from_static(b"x")]));
                }
                // Free one slot so the next miss cannot displace the disk block under test.
                exec.drive(cache.admit_committed("probe_a", "empty", []));
            };
            evict_live_paths(&cache);
            // The ETag matches, but the size mismatch must prevent disk adoption.
            let shorter = cache.open(&paths[0], "v1", file_len as u64 - 1);
            assert!(shorter.try_read_memory(BLOCK..BLOCK + 512).is_none());
            let before_shorter = store.gets();
            let disk_reads_before_shorter = sim.io_stats().chunk_reads();
            assert_eq!(
                exec.drive(replay.read(&shorter, BLOCK..BLOCK + 512)),
                store.expected(&paths[0], Some("v1"), BLOCK..BLOCK + 512)
            );
            assert_eq!(store.gets(), before_shorter + 1);
            assert_eq!(sim.io_stats().chunk_reads(), disk_reads_before_shorter);
            sim.run_until_idle();
            drop(shorter);
            exec.drive(cache.shutdown()).unwrap();
            drop(handles);
            drop(cache);

            // The shorter version must retire the original block across a restart.
            cache = build();
            handles = handles_for(&cache);
            // Replay also restores live entries. Force both lookups through base_paths again.
            evict_live_paths(&cache);
            let before_retired = store.gets();
            let disk_reads_retired = sim.io_stats().chunk_reads();
            verify_read(&handles, 0, 0, 1, 4, &mut reads, &mut wake_orders);
            assert_eq!(store.gets(), before_retired + 1);
            assert_eq!(sim.io_stats().chunk_reads(), disk_reads_retired);

            // The other path must still adopt its block from disk.
            let before = store.gets();
            let disk_reads = sim.io_stats().chunk_reads();
            verify_read(&handles, 1, 0, 1, 4, &mut reads, &mut wake_orders);
            assert_eq!(store.gets(), before);
            assert_eq!(sim.io_stats().chunk_reads(), disk_reads + 1);
        }

        // Retire a persisted version, then reopen while the old cache still owns handles.
        verify_read(&handles, 1, 1, 1, 4, &mut reads, &mut wake_orders);
        assert!(handles[1][0].try_read_memory(BLOCK..BLOCK + 512).is_none());
        sim.run_until_idle();
        sim.crash_process();
        let mut dead_caches = vec![(1, cache)];
        cache = build();
        handles = handles_for(&cache);
        let gets = store.gets();
        verify_read(&handles, 1, 0, 1, 4, &mut reads, &mut wake_orders);
        assert_eq!(store.gets(), gets + 1);
        let mut base_size = sim.file_size("t4.log").unwrap();
        // Each queued fault affects one append. Unused faults survive a crash
        // or reboot, so use the absolute append index across cache lifetimes.
        let mut faults = Vec::<u64>::new();
        let bytes_before_faults = sim.io_stats().bytes_written();
        let shutdown = |cache: &RemoteCache, fault_at: Option<u64>| {
            let result = exec.drive(cache.shutdown());
            if fault_at.is_some_and(|at| sim.io_stats().log_appends() > at) {
                assert!(result.is_err(), "shutdown lost an injected log failure");
                assert_eq!(sim.file_size("t4.log").unwrap(), 0);
            } else {
                result.expect("clean shutdown");
            }
        };
        for (step, &op) in ops.iter().enumerate() {
            dead_caches.retain(|(until, _)| *until > step);
            if observe_sim {
                drop((
                    sim.pending_io_count(),
                    sim.has_pending_work(),
                    format!("{sim:?}"),
                ));
            }
            match op % 14 {
                0..=3 => {
                    let path_idx = (op as usize) % PATH_COUNT;
                    let block_idx = u64::from((op >> 2) % BLOCKS_PER_FILE as u8);
                    let version = match rng.next_usize(4) {
                        0 => ObjectVersion::Immutable,
                        1 => ObjectVersion::Uncached,
                        _ => VERSIONS[active_version[path_idx]].into(),
                    };
                    let handle = cache.open(&paths[path_idx], version, file_len as u64);
                    let offset = block_idx * BLOCK + u64::from(op % 37) * 64;
                    let len = 512 + u64::from(op % 13) * 512;
                    let range = Self::read_range(offset, len, handle.size(), rng.next_usize(12));
                    let (got, wakes) =
                        exec.drive_all_recording(vec![Box::pin(replay.read(&handle, range))]);
                    reads.extend(got);
                    wake_orders.push(wakes);
                }
                4..=5 => {
                    // Issue 3 concurrent reads across files/blocks to exercise SeededRandom reordering.
                    let mut futs: Vec<BoxFuture<'_, Bytes>> = Vec::with_capacity(3);
                    for k in 0..3usize {
                        let path_idx = (op as usize + k) % PATH_COUNT;
                        let block_idx =
                            (((op >> 2) as usize + k) % BLOCKS_PER_FILE as usize) as u64;
                        // The first request always straddles a block boundary.
                        let offset = if k == 0 {
                            (1 + block_idx % 2) * BLOCK - 257
                        } else {
                            block_idx * BLOCK + u64::from(op.wrapping_add(k as u8) % 37) * 64
                        };
                        let len = 512 + u64::from(op % 13) * 512;
                        let handle = &handles[path_idx][active_version[path_idx]];
                        let choice = if k == 0 { 4 } else { rng.next_usize(12) };
                        let range = Self::read_range(offset, len, handle.size(), choice);
                        futs.push(Box::pin(replay.read(handle, range)));
                    }
                    let (got_batch, wakes) = exec.drive_all_recording(futs);
                    reads.extend(got_batch);
                    wake_orders.push(wakes);
                }
                6 => {
                    // Flip a path to its other ETag version and read it to exercise stale-version
                    // retirement and compaction/replay interactions.
                    let path_idx = (op as usize / 14) % PATH_COUNT;
                    let old = &handles[path_idx][active_version[path_idx]];
                    drop(old.try_read_memory(0..512));
                    let clone = old.clone();
                    active_version[path_idx] ^= 1;
                    let block_idx = u64::from((op >> 3) % BLOCKS_PER_FILE as u8);
                    verify_read(
                        &handles,
                        path_idx,
                        active_version[path_idx],
                        block_idx,
                        op,
                        &mut reads,
                        &mut wake_orders,
                    );
                    v2_reads += usize::from(active_version[path_idx] == 1);
                    for old in [old, &clone] {
                        for block in 0..BLOCKS_PER_FILE {
                            assert!(
                                old.try_read_memory(block * BLOCK..block * BLOCK + 512)
                                    .is_none()
                            );
                        }
                    }
                }
                7 => {
                    // Inject a one-shot chunk read fault (EIO or short read).
                    if (op / 14).is_multiple_of(2) {
                        sim.fail_next_chunk_read(io::ErrorKind::Other);
                    } else {
                        sim.short_read_next_chunk(256);
                    }
                }
                8 => match (op / 14) % 4 {
                    0 => sim.fail_next_chunk_write(io::ErrorKind::Other),
                    1 => sim.short_write_next_chunk(0),
                    2 => sim.short_write_next_chunk(137),
                    _ => sim.short_write_next_chunk(4096),
                },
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
                    // Cross the reserve and carry the override through crashes and reboots.
                    // Keep room for log appends so only the explicit log faults can fail them.
                    sim.set_free_space(match (op / 14) % 3 {
                        0 => Some(2 * BLOCK),
                        1 => Some(80 * BLOCK),
                        _ => None,
                    });
                    sim.advance_time(Duration::from_millis(u64::from(op) + 1));
                    let _ = sim.run_until_idle();
                }
                restart => {
                    // Clean shutdown, process crash and host reboot each exercise
                    // a different block after the cache returns.
                    drop(handles);
                    if restart == 11 {
                        dead_caches.clear();
                        shutdown(&cache, faults.first().copied());
                        drop(cache);
                    } else {
                        let before_step = sim.file_size("t4.log").unwrap();
                        let _ = sim.step();
                        let size = sim.file_size("t4.log").unwrap();
                        if (op / 14).is_multiple_of(3) && size > before_step.max(base_size) {
                            // Tear only the record appended by `sim.step()`, before its pending
                            // chunk writes complete on disk.
                            let cut = (1 + u64::from(op % 16)).min(size - before_step);
                            sim.truncate_file("t4.log", size - cut).unwrap();
                            sim.crash_process();
                        } else if restart == 12 {
                            sim.crash_process();
                        } else {
                            replay.reboot_host(&sim);
                        }
                        dead_caches.push((step + 2 + usize::from(op % 3), cache));
                    }
                    faults.retain(|&at| at >= sim.io_stats().log_appends());
                    cache = build();
                    base_size = sim.file_size("t4.log").unwrap();
                    CacheVerifier::check_remote_at_rest(&cache).unwrap();
                    handles = handles_for(&cache);
                    let path_idx = (op as usize / 14) % PATH_COUNT;
                    verify_read(
                        &handles,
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

        sim.set_free_space(None);
        drop((handles, dead_caches));
        // Final shutdown + restart pass verifying every active path/version remains readable.
        shutdown(&cache, faults.first().copied());
        drop(cache);
        faults.retain(|&at| at >= sim.io_stats().log_appends());
        let verified = build();
        let handles = handles_for(&verified);
        for (path_idx, &ver_idx) in active_version.iter().enumerate() {
            for block_idx in 0..BLOCKS_PER_FILE {
                verify_read(
                    &handles,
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
        drop((handles, verified));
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
            failed_chunk_writes: stats.failed_chunk_writes(),
            log_appends: stats.log_appends(),
            bytes_read: stats.bytes_read(),
            bytes_written: stats.bytes_written(),
            bytes_before_faults,
            boot_id: sim.boot_id(),
            now: sim.now(),
            log_bytes: sim.read_file("t4.log").unwrap_or_default(),
        }
    }
}

#[test]
fn seeded_replay_is_bit_for_bit_deterministic_across_seeded_workloads() {
    // Seed 11 revisits obj_2/v1 after the torn tail. Seed 535 reads retired
    // obj_0/v1 in a cross-block batch after a crash.
    const SEEDS: [u64; 10] = [1, 2, 3, 7, 11, 42, 99, 535, 2025, 0x5eed_cafe];

    let file_len = (3 * BLOCK) as usize;
    let entries: Vec<(String, Option<String>, Bytes)> = (0..4usize)
        .flat_map(|i| {
            let path = format!("obj_{i}");
            [Some("v1"), Some("v2"), None]
                .into_iter()
                .enumerate()
                .map(move |(ver_idx, ver)| {
                    let tag = (100 + ver_idx * 50 + i) as u8;
                    (
                        path.clone(),
                        ver.map(str::to_owned),
                        PatternBuilder::bytes(tag, file_len),
                    )
                })
        })
        .collect();

    let mut total_chunk_writes = 0u64;
    let mut total_failed_chunk_writes = 0u64;
    let mut partial_write = false;
    let mut total_chunk_reads = 0u64;
    let mut total_log_appends = 0u64;
    let mut total_v2_reads = 0usize;

    let seeds = DstSeedRange::resolve(&SEEDS);
    for (idx, &seed) in seeds.iter().enumerate() {
        DstSeedRange::announce(seed);
        let ops = PatternBuilder::ops(seed, ReplayTranscript::OPS_PER_SEED);
        let first = ReplayTranscript::run(seed, false, &ops, &entries);
        if idx < SEEDS.len() {
            let second = ReplayTranscript::run(seed, true, &ops, &entries);
            assert_eq!(first, second, "seed {seed} produced divergent replay");
        }
        // More than four blocks of writes prove that the warm-up reused disk space.
        assert!(
            first.sweep_bytes_written > 4 * BLOCK,
            "seed {seed} uninterrupted sweep must evict and reuse 4-chunk disk (wrote {} bytes)",
            first.sweep_bytes_written
        );
        total_chunk_writes += first.chunk_writes;
        total_failed_chunk_writes += first.failed_chunk_writes;
        // Only full blocks follow the small warm-up probes. EIO and zero-byte writes add no bytes.
        partial_write |= !(first.bytes_written - first.bytes_before_faults).is_multiple_of(BLOCK);
        total_chunk_reads += first.chunk_reads;
        total_log_appends += first.log_appends;
        total_v2_reads += first.v2_reads;
    }

    if seeds.len() >= SEEDS.len() {
        assert!(total_chunk_writes > 24);
        assert!(
            partial_write,
            "the seeds must trigger a nonzero short write"
        );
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

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "Older Clippy versions count the assertions in this scenario."
)]
fn seeded_replay_compaction_and_headroom_faults_preserve_exact_bytes_and_reserve() {
    const LOG: &str = "churn.log";
    const LOG_DEVICE: u64 = 1;
    const TEMP: &str = "churn.log.tmp";
    const TEMP_DEVICE: u64 = 2;
    const SIZE: u64 = BLOCK + PAGE_SIZE as u64 - 7;
    const CAP: u64 = 128;
    let paths = ["a", "b", "c", "d"];
    let tags = ["v1".to_owned(), "v2".to_owned(), "x".repeat(768)];
    let store = ReferenceStore::new(paths.iter().enumerate().flat_map(|(i, &path)| {
        tags.iter().enumerate().map(move |(v, tag)| {
            (
                path.to_owned(),
                Some(tag.clone()),
                PatternBuilder::bytes((3 * i + v) as u8, SIZE as usize),
            )
        })
    }));

    for cow in [false, true] {
        for seed in DstSeedRange::resolve(&[1, 7, 42, 60, 99, 2025, 0x5eed_cafe]) {
            DstSeedRange::announce(seed);
            let sim = Simulation::manual(seed);
            let mut rng = SimRng::new(seed);
            sim.set_completion_order(DstSeedRange::order(&mut rng));
            sim.set_overwrites_allocate_blocks(cow);
            // The data reserve and the log use separate devices.
            sim.set_path_device(LOG, LOG_DEVICE);
            let exec = LocalExecutor::new(sim.clone());
            let build = || {
                RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
                    .with_memory_capacity(BLOCK)
                    .with_disk_file("churn.cache", 2 * BLOCK)
                    .with_log_file(LOG)
                    .with_max_log_bytes(CAP)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .with_simulation(&sim)
                    .build()
                    .unwrap()
            };
            let read = |cache: &RemoteCache, index: usize, version: usize, range: Range<u64>| {
                let path = paths[index];
                let tag = &tags[version];
                let handle = cache.open(path, tag.clone(), SIZE);
                let expected = store.expected(path, Some(tag), range.clone());
                let got = exec.drive(handle.read(range, None)).unwrap();
                assert_eq!(got, expected, "seed {seed}, path {path}, version {version}");
                sim.run_until_idle();
            };
            let mut cache = build();
            let mut versions = [0; 4];
            let mut compacted = 0;
            let mut overwrites = 0;
            let ops = PatternBuilder::ops(seed, 48);
            for (epoch, stream) in ops.as_chunks::<16>().0.iter().enumerate() {
                let fault_at = 2 + rng.next_usize(4);
                let fail_write = epoch == 0 || (epoch == 2 && rng.next_usize(2) == 0);
                let mut base = sim.file_size(LOG).unwrap();
                for (step, &op) in stream.iter().enumerate() {
                    let fault = step == fault_at;
                    let retry = step == fault_at + 1;
                    // After a restart, force a miss beside the two warm blocks of path zero.
                    let index = match step {
                        0 => 1 + usize::from(op % 3),
                        _ if retry => usize::from(stream[fault_at] % 4),
                        _ => usize::from(op % 4),
                    };
                    let cold_write_fault = epoch == 0 && step == 0;
                    let post_fault_low = epoch == 0 && step == 1;
                    let tail = !cold_write_fault && !post_fault_low && (op & 4 != 0);
                    let low = !cold_write_fault
                        && !fault
                        && !retry
                        && (op & 8 != 0 || post_fault_low || (epoch > 0 && step == 0));
                    let budget = u64::from(op % 66) * BLOCK;
                    sim.set_free_space(low.then_some(budget));
                    if cold_write_fault {
                        sim.fail_next_chunk_write(io::ErrorKind::Other);
                    }
                    if fault {
                        // A long Path crosses the trigger within the live log's first page.
                        // ENOSPC stops preparation. With space, EXDEV stops publication.
                        if fail_write {
                            sim.set_device_free_space(LOG_DEVICE, Some(0));
                        } else {
                            sim.set_path_device(TEMP, TEMP_DEVICE);
                        }
                    }
                    if retry || op & 16 != 0 {
                        versions[index] ^= 1;
                    }
                    let version = if fault { 2 } else { versions[index] };
                    let before = sim.read_file(LOG).unwrap();
                    let stats = sim.io_stats();
                    read(
                        &cache,
                        index,
                        version,
                        if tail { BLOCK..SIZE } else { 0..BLOCK },
                    );
                    let after = sim.read_file(LOG).unwrap();
                    assert!(!after.is_empty());
                    if cold_write_fault {
                        assert_eq!(
                            sim.io_stats().failed_chunk_writes(),
                            stats.failed_chunk_writes() + 1
                        );
                    }
                    if low {
                        assert_eq!(
                            sim.io_stats().failed_chunk_writes(),
                            stats.failed_chunk_writes()
                        );
                        assert_eq!(sim.free_space(), Some(budget), "seed {seed}, step {step}");
                        overwrites += sim.io_stats().chunk_writes() - stats.chunk_writes();
                    }
                    if retry {
                        assert!(
                            !after.starts_with(&before),
                            "retirement must retry compaction"
                        );
                    }
                    if fault {
                        assert!(after.starts_with(&before));
                        assert!(after.len() as u64 >= base + base.max(CAP));
                        assert!(after.len() < PAGE_SIZE);
                        assert_eq!(
                            sim.file_size(TEMP).unwrap_err().kind(),
                            io::ErrorKind::NotFound
                        );
                        sim.set_device_free_space(LOG_DEVICE, None);
                        sim.set_path_device(TEMP, LOG_DEVICE);
                    } else if !after.starts_with(&before) {
                        compacted += 1;
                        base = after.len() as u64;
                    }
                }
                sim.set_free_space(None);
                // Persist both lengths. The next epoch starts under pressure.
                versions[0] ^= 1;
                let bytes = store.expected(paths[0], Some(&tags[versions[0]]), 0..SIZE);
                let split = BLOCK as usize - 13;
                exec.drive(cache.admit_committed(
                    paths[0],
                    tags[versions[0]].clone(),
                    [bytes.slice(..split), bytes.slice(split..)],
                ));
                sim.run_until_idle();
                let gets = store.gets();
                read(&cache, 0, versions[0], BLOCK - 13..SIZE);
                assert_eq!(store.gets(), gets, "cross-block admission missed");
                CacheVerifier::check_remote_at_rest(&cache).unwrap();
                match epoch {
                    0 => exec.drive(cache.shutdown()).unwrap(),
                    1 => sim.crash_process(),
                    _ => sim.reboot_host(),
                }
                drop(cache);
                cache = build();
                let gets = store.gets();
                read(&cache, 0, versions[0], 0..SIZE);
                if epoch == 0 {
                    assert_eq!(store.gets(), gets, "warm reopen lost a persisted extent");
                }
            }
            assert!(
                compacted >= 2,
                "seed {seed} (cow={cow}) skipped online compaction"
            );
            if cow {
                assert_eq!(
                    overwrites, 0,
                    "seed {seed} overwrote under low headroom on CoW filesystem"
                );
            } else {
                assert!(overwrites > 0, "seed {seed} skipped low-space reuse");
            }
            exec.drive(cache.shutdown()).unwrap();
        }
    }
}

#[test]
fn clock_rotates_two_warm_chunks_beside_sparse_slots_below_reserve() {
    let sim = Simulation::new(91);
    let data = PatternBuilder::bytes(17, (11 * BLOCK) as usize);
    let store = ReferenceStore::new([("stream".into(), Some("v1".into()), data.clone())]);
    let cache = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
        .with_memory_capacity(BLOCK)
        .with_disk_file("partial.cache", 4 * BLOCK)
        .with_simulation(&sim)
        .build()
        .unwrap();
    let file = cache.open("stream", "v1", 11 * BLOCK);
    let read = |index: u64| {
        let start = index * BLOCK;
        let bytes = pollster::block_on(file.read(start..start + BLOCK, None)).unwrap();
        assert_eq!(bytes, data.slice(start as usize..(start + BLOCK) as usize));
    };
    for index in 0..3 {
        read(index);
    }
    assert_eq!(sim.io_stats().chunk_writes(), 2);
    sim.set_free_space(Some(65 * BLOCK));
    for index in 3..11 {
        read(index);
        assert_eq!(sim.free_space(), Some(65 * BLOCK));
    }
    assert_eq!(sim.io_stats().chunk_writes(), 10);
    let gets = store.gets();
    let reads = sim.io_stats().chunk_reads();
    read(10);
    assert_eq!(sim.io_stats().chunk_reads(), reads);
    read(9);
    read(8);
    assert_eq!(sim.io_stats().chunk_reads(), reads + 2);
    assert_eq!(store.gets(), gets);
    pollster::block_on(cache.shutdown()).unwrap();
}

#[test]
fn clock_replaces_ram_blocks_when_only_a_disk_tail_fits_below_reserve() {
    let sim = Simulation::new(92);
    let data = PatternBuilder::bytes(23, (9 * BLOCK) as usize + PAGE_SIZE);
    let store = ReferenceStore::new([("tails".into(), Some("v1".into()), data.clone())]);
    let cache = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
        .with_memory_capacity(BLOCK)
        .with_disk_file("tail.cache", 4 * BLOCK)
        .with_simulation(&sim)
        .build()
        .unwrap();
    let file = cache.open("tails", "v1", data.len() as u64);
    let read = |index: u64| {
        let start = index * BLOCK;
        let end = (start + BLOCK).min(data.len() as u64);
        let bytes = pollster::block_on(file.read(start..end, None)).unwrap();
        assert_eq!(bytes, data.slice(start as usize..end as usize));
    };
    read(9);
    read(0);
    assert_eq!(sim.io_stats().chunk_writes(), 1);
    sim.set_free_space(Some(65 * BLOCK));
    for index in 1..9 {
        read(index);
        let gets = store.gets();
        read(index);
        assert_eq!(store.gets(), gets, "RAM miss for block {index}");
    }
    assert_eq!(sim.io_stats().chunk_reads(), 0);
    let gets = store.gets();
    read(9);
    assert_eq!(store.gets(), gets);
    assert_eq!(sim.io_stats().chunk_reads(), 1);
    assert_eq!(sim.io_stats().chunk_writes(), 1);
    assert_eq!(sim.free_space(), Some(65 * BLOCK));
    pollster::block_on(cache.shutdown()).unwrap();
}

struct CompactionOutage {
    exec: LocalExecutor,
    store: Arc<ReferenceStore>,
}

impl CompactionOutage {
    const LOG: &str = "outage.log";
    const TEMP: &str = "outage.log.tmp";
    const CAP: u64 = 1024;
    const RETRY: usize = 128;

    fn build(&self) -> RemoteCache {
        RemoteCache::builder(Arc::<ReferenceStore>::clone(&self.store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("outage.cache", 2 * BLOCK)
            .with_log_file(Self::LOG)
            .with_max_log_bytes(Self::CAP)
            .with_max_tracked_paths(1024)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(self.exec.simulation())
            .build()
            .unwrap()
    }

    fn size(&self) -> u64 {
        self.exec.simulation().file_size(Self::LOG).unwrap()
    }

    fn read(&self, cache: &RemoteCache, index: usize, version: usize) -> bool {
        let path = format!("file-{index}");
        let tag = format!("v{version}");
        let expected = self.store.expected(&path, Some(&tag), 0..8);
        let gets = self.store.gets();
        let file = cache.open(path, tag, 8);
        assert_eq!(self.exec.drive(file.read(0..8, None)).unwrap(), expected);
        self.exec.simulation().run_until_idle();
        self.store.gets() == gets
    }

    fn admit(&self, cache: &RemoteCache, index: usize, path_len: usize, tag_len: usize) {
        let path = format!("{index:0path_len$}");
        let tag = "x".repeat(tag_len);
        let bytes = Bytes::copy_from_slice(&index.to_le_bytes());
        self.exec.drive(cache.admit_committed(path, tag, [bytes]));
        self.exec.simulation().run_until_idle();
    }

    fn fill(&self, cache: &RemoteCache, rng: &mut SimRng, epoch: usize, limit: u64) {
        let sim = self.exec.simulation();
        let mut versions = [0; 6];
        let mut index = epoch * 1000;
        // Long paths exhaust the byte budget before the registration limit.
        for _ in 0..48 {
            for _ in 0..1 + rng.next_usize(8) {
                self.admit(cache, index, 1024, 1024);
                index += 1;
                assert!(self.size() <= limit);
            }
            let file = rng.next_usize(versions.len());
            self.read(cache, file, versions[file]);
            assert!(self.size() <= limit);
            if rng.next_usize(3) == 0 {
                versions[file] ^= 1;
                assert!(!self.read(cache, file, versions[file]));
                assert!(self.size() <= limit);
            }
        }
        // Register the two probes and a spare. Subsequent churn evicts all three.
        for file in 6..9 {
            self.read(cache, file, epoch);
        }
        let pending = loop {
            let before = sim.io_stats().log_appends();
            self.admit(cache, index, 1024, 1024);
            index += 1;
            assert!(self.size() <= limit && index < (epoch + 1) * 1000);
            if limit - self.size() <= 6300 {
                // A retry flushes the last Add in its own record.
                break sim.io_stats().log_appends() == before + 1;
            }
        };

        // Each replacement flushes a header, the previous Add and a Free.
        // Reserve the last Add record and one extra header for a possible retry.
        let replacement = 12 + 17 + 5;
        let mut bytes =
            limit - self.size() + if pending { 0 } else { 17 } - 2 * replacement - (12 + 17) - 12;
        for left in (1..=3).rev() {
            let cost = bytes / left;
            self.admit(
                cache,
                index,
                1024,
                (cost - replacement - 25 - 1024) as usize,
            );
            index += 1;
            bytes -= cost;
            assert!(self.size() <= limit);
        }
        for file in 6..8 {
            assert!(!self.read(cache, file, epoch));
        }
        let writes = sim.io_stats().chunk_writes();
        for _ in 0..Self::RETRY {
            let file = 8 + rng.next_usize(2);
            assert!(!self.read(cache, file, epoch));
            assert!(self.size() <= limit);
        }
        assert!((limit - 12..=limit).contains(&self.size()));
        assert_eq!(sim.io_stats().chunk_writes(), writes);
        for file in 6..8 {
            assert!(self.read(cache, file, epoch));
        }
    }

    fn run(&self, rng: &mut SimRng) {
        let sim = self.exec.simulation();
        let mut cache = self.build();
        for epoch in 0..2 {
            let base = self.size();
            let limit = base + base.max(Self::CAP) + BLOCK;
            // Only the temporary file uses the full device. Startup also needs this file.
            sim.set_path_device(Self::TEMP, 1);
            sim.set_device_free_space(1, Some(0));
            if epoch == 1 {
                assert!(self.read(&cache, 6, 0), "replay lost the warm block");
                assert!(!self.read(&cache, 7, 0), "replay restored a retired block");
            }
            self.fill(&cache, rng, epoch, limit);
            let full = self.size();
            assert!(!self.read(&cache, 7, epoch ^ 1));
            assert_eq!(self.size(), full + 17);
            let log = sim.read_file(Self::LOG).unwrap();
            assert_eq!(&log[full as usize..][..4], &5u32.to_le_bytes());
            assert_eq!(log[full as usize + 12], 2, "only Free can exceed the cap");
            assert!(self.read(&cache, 6, epoch));
            CacheVerifier::check_remote_at_rest(&cache).unwrap();
            if epoch == 0 {
                sim.crash_process();
                drop(cache);
                sim.set_path_device(Self::TEMP, 0);
                cache = self.build();
            }
        }

        sim.set_path_device(Self::TEMP, 0);
        sim.set_device_free_space(1, None);
        for _ in 0..Self::RETRY {
            self.read(&cache, 8, 1);
            if self.size() < BLOCK {
                break;
            }
        }
        assert!(
            self.size() < BLOCK,
            "foreground misses must retry compaction"
        );
        let writes = sim.io_stats().chunk_writes();
        assert!(!self.read(&cache, 9, 1));
        assert_eq!(sim.io_stats().chunk_writes(), writes + 1);
        self.exec.drive(cache.shutdown()).unwrap();
        drop(cache);
        let warm = self.build();
        assert!(self.read(&warm, 9, 1), "persistence did not resume");
        CacheVerifier::check_remote_at_rest(&warm).unwrap();
        self.exec.drive(warm.shutdown()).unwrap();
    }
}

#[test]
fn seeded_replay_sustained_compaction_outage_bounds_growth_and_recovers() {
    let store = ReferenceStore::new((0..10).flat_map(|file| {
        (0..2).map(move |version| {
            (
                format!("file-{file}"),
                Some(format!("v{version}")),
                PatternBuilder::bytes(2 * file + version, 8),
            )
        })
    }));
    for seed in DstSeedRange::resolve(&[1, 7, 42, 2025]) {
        DstSeedRange::announce(seed);
        let mut rng = SimRng::new(seed);
        let sim = Simulation::manual(seed);
        sim.set_completion_order(DstSeedRange::order(&mut rng));
        CompactionOutage {
            exec: LocalExecutor::new(sim),
            store: Arc::clone(&store),
        }
        .run(&mut rng);
    }
}

/// Holds one object for each path. A committed write replaces the object.
struct RewrittenStore {
    objects: Mutex<BTreeMap<&'static str, (ObjectVersion, Bytes)>>,
}

impl RewrittenStore {
    fn object(&self, path: &str) -> (ObjectVersion, Bytes) {
        self.objects.lock().unwrap()[path].clone()
    }

    /// Stores `object` at `path` and returns the object that it replaces.
    fn replace(
        &self,
        path: &'static str,
        object: (ObjectVersion, Bytes),
    ) -> Option<(ObjectVersion, Bytes)> {
        self.objects.lock().unwrap().insert(path, object)
    }
}

#[async_trait]
impl RemoteStorage for RewrittenStore {
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        let (current, bytes) = self.object(path);
        if current.as_tag() != version {
            return Err(io::Error::new(io::ErrorKind::NotFound, "replaced version").into());
        }
        let slice = bytes.slice(range.start as usize..range.end as usize);
        Ok(Box::pin(stream::iter([Ok(slice)])))
    }
}

/// Counts the cases that the seeds must reach.
#[derive(Debug, Default)]
struct RewriteCoverage {
    /// Indexed by whether the old and the new version are immutable.
    commits: [[usize; 2]; 2],
    bypassed_cold_reads: usize,
    disk_only_evictions: usize,
    invalid_reads: usize,
    restarts: [usize; 3],
}

/// Rewrites paths under tagged and immutable versions while small cold reads bypass the cache.
struct RewriteReplay<'a> {
    exec: LocalExecutor,
    rng: SimRng,
    store: Arc<RewrittenStore>,
    contents: &'a Bytes,
    coverage: &'a mut RewriteCoverage,
    memory_blocks: u64,
    bypass_below: u64,
}

impl<'a> RewriteReplay<'a> {
    const STEPS: usize = 48;
    const PATHS: [&'static str; 3] = ["obj_0", "obj_1", "obj_2"];
    const SIZES: [u64; 6] = [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 2 * BLOCK + 4097];
    const READ_LENS: [u64; 5] = [1, 4095, 4096, 64 * 1024, BLOCK + 1];

    fn versions() -> [ObjectVersion; 3] {
        ["v1".into(), "v2".into(), ObjectVersion::Immutable]
    }

    fn build(&self) -> RemoteCache {
        let cache = RemoteCache::builder(Arc::<RewrittenStore>::clone(&self.store))
            .with_memory_capacity(self.memory_blocks * BLOCK)
            .with_disk_file("rewrite.cache", 3 * BLOCK)
            .with_log_file("rewrite.log")
            .with_bypass_below(self.bypass_below)
            .with_simulation(self.exec.simulation())
            .build()
            .unwrap();
        CacheVerifier::check_remote_at_rest(&cache).unwrap();
        cache
    }

    /// Returns the size that the cache knows for each version of `path`.
    fn known_sizes(&self, cache: &RemoteCache, path: &str) -> [Option<u64>; 3] {
        Self::versions().map(|version| self.exec.drive(cache.known_size(path, &version)))
    }

    /// Returns the known sizes after the cache has cached a block of the object at `path`.
    fn cached_sizes(&self, path: &str) -> [Option<u64>; 3] {
        let (current, bytes) = self.store.object(path);
        Self::versions().map(|version| (version == current).then_some(bytes.len() as u64))
    }

    /// A tag must name the same bytes for a path and size. An immutable commit can change them.
    fn content(&self, path: usize, version: usize, step: usize, size: u64) -> Bytes {
        let revision = if version < 2 {
            2 * path + version
        } else {
            2 * Self::PATHS.len() + step
        };
        self.contents
            .slice(revision * 4099..revision * 4099 + size as usize)
    }

    fn commit(&mut self, cache: &RemoteCache, path: usize, step: usize) {
        let version = self.rng.next_usize(3);
        let size = Self::SIZES[self.rng.next_usize(Self::SIZES.len())];
        let bytes = self.content(path, version, step, size);
        let (path, version) = (Self::PATHS[path], Self::versions()[version].clone());
        let split = self.rng.next_usize(bytes.len() + 1);
        let pieces = [bytes.slice(..split), bytes.slice(split..)];
        let object = (version.clone(), bytes);
        let old = self.store.replace(path, object);
        let immutable = [old.unwrap().0, version.clone()].map(|v| v == ObjectVersion::Immutable);
        self.coverage.commits[usize::from(immutable[0])][usize::from(immutable[1])] += 1;
        // The executor completes each read, but its disk writes can still hold block claims.
        let idle = !self.exec.simulation().has_pending_work();
        let before = cache.stats();
        let file = self
            .exec
            .drive(cache.admit_committed(path, version.clone(), pieces));
        assert_eq!(file.size(), size);
        // A single block can evict a victim even on a full disk. A larger batch can
        // displace its own blocks. Only require a full hit if the batch fits.
        if self.memory_blocks == 0
            && size > 0
            && idle
            && (size <= BLOCK || before.disk_capacity_bytes() - before.disk_used_bytes() >= size)
        {
            self.exec.simulation().run_until_idle();
            assert!(file.try_read_memory(0..size).is_none());
            let gets = cache.stats().remote_gets();
            let read = self.exec.drive(file.read(0..size, None)).unwrap();
            assert_eq!(read, self.store.object(path).1);
            assert_eq!(cache.stats().remote_gets(), gets);
            if before.disk_used_bytes() == before.disk_capacity_bytes()
                && cache.stats().evicted_blocks() > before.evicted_blocks()
            {
                self.coverage.disk_only_evictions += 1;
            }
        }
        assert_eq!(
            self.known_sizes(cache, path),
            self.cached_sizes(path),
            "committed {path} {version:?}"
        );
    }

    fn read(&mut self, cache: &RemoteCache, path: &str) {
        let (version, bytes) = self.store.object(path);
        let size = bytes.len() as u64;
        let handle = cache.open(path, version, size);
        let offset = self.rng.next_u64() % size.max(1);
        let len = Self::READ_LENS[self.rng.next_usize(Self::READ_LENS.len())].min(size);
        let range = ReplayTranscript::read_range(offset, len, size, self.rng.next_usize(10));
        let intent = match self.rng.next_usize(4) {
            0 => Some(ReadIntent::Warm),
            1 => Some(ReadIntent::Bypass),
            _ => None,
        };
        let resolved = range.start..range.end.min(size);

        let before = self.known_sizes(cache, path);
        let hit = handle.try_read_memory(range.clone());
        let read = self.exec.drive(handle.read(range.clone(), intent));
        let after = self.known_sizes(cache, path);
        if resolved.is_empty() {
            assert!(hit.is_none());
            let error = read.unwrap_err();
            assert!(
                matches!(error.downcast_ref::<Error>(), Some(Error::RangeOutOfBounds)),
                "{error}"
            );
            assert_eq!(after, before, "an invalid read changed the known sizes");
            self.coverage.invalid_reads += 1;
            return;
        }
        let expected = bytes.slice(resolved.start as usize..resolved.end as usize);
        assert!(
            read.unwrap() == expected,
            "read wrong bytes: {path} {range:?}"
        );
        if let Some(hit) = hit {
            assert!(hit == expected, "memory held wrong bytes: {path} {range:?}");
        }
        let bypasses = intent == Some(ReadIntent::Bypass)
            || (intent.is_none() && resolved.end - resolved.start < self.bypass_below);
        if bypasses {
            assert_eq!(after, before, "a bypassed read changed the known sizes");
            self.coverage.bypassed_cold_reads += usize::from(before == [None; 3]);
        } else {
            assert_eq!(after, self.cached_sizes(path), "{path} {range:?}");
        }
    }

    const LEGACY_SEEDS: [u64; 10] = [1, 2, 3, 7, 11, 42, 99, 535, 2025, 0x5eed_cafe];

    /// Returns each known size and the log. Two runs of a seed must agree.
    fn run(
        seed: u64,
        contents: &'a Bytes,
        coverage: &'a mut RewriteCoverage,
    ) -> (Vec<[Option<u64>; 3]>, Vec<u8>) {
        let mut rng = SimRng::new(seed);
        let sim = Simulation::manual(seed);
        sim.set_completion_order(DstSeedRange::order(&mut rng));
        // Keep the original draw for legacy seeds and mix sweep ranges across both modes.
        let memory_blocks = 1 + rng.next_usize(2) as u64;
        let is_disk_only =
            seed >> 63 != 0 || (!Self::LEGACY_SEEDS.contains(&seed) && seed.is_multiple_of(4));
        let memory_blocks = if is_disk_only { 0 } else { memory_blocks };
        let bypass_below = [4096, 64 * 1024, BLOCK][rng.next_usize(3)];
        let mut replay = Self {
            exec: LocalExecutor::new(sim.clone()),
            rng,
            store: Arc::new(RewrittenStore {
                objects: Mutex::default(),
            }),
            contents,
            coverage,
            memory_blocks,
            bypass_below,
        };
        for (index, path) in Self::PATHS.into_iter().enumerate() {
            let object = ("v1".into(), replay.content(index, 0, 0, Self::SIZES[5]));
            replay.store.replace(path, object);
        }

        let mut cache = replay.build();
        let mut known_sizes = Vec::new();
        for step in 0..Self::STEPS {
            let path_index = replay.rng.next_usize(Self::PATHS.len());
            let path = Self::PATHS[path_index];
            match replay.rng.next_usize(8) {
                0..=1 => replay.commit(&cache, path_index, step),
                2..=6 => replay.read(&cache, path),
                _ => {
                    if replay.rng.next_usize(2) == 0 {
                        sim.run_until_idle();
                        CacheVerifier::check_remote_at_rest(&cache).unwrap();
                    }
                    let restart = replay.rng.next_usize(3);
                    replay.coverage.restarts[restart] += 1;
                    let before = Self::PATHS.map(|path| replay.known_sizes(&cache, path));
                    match restart {
                        0 => replay.exec.drive(cache.shutdown()).unwrap(),
                        1 => sim.crash_process(),
                        _ => sim.reboot_host(),
                    }
                    drop(cache);
                    cache = replay.build();
                    let after = Self::PATHS.map(|path| replay.known_sizes(&cache, path));
                    // Only a block on disk keeps the size of its object after a restart.
                    let kept = if restart == 2 { [[None; 3]; 3] } else { before };
                    for (after, kept) in after.into_iter().zip(kept) {
                        assert!(
                            after == kept || after == [None; 3],
                            "seed {seed} step {step}: restart {restart} left {after:?}"
                        );
                    }
                }
            }
            for path in Self::PATHS {
                // The cache knows only the size of the object that the store holds.
                let known = replay.known_sizes(&cache, path);
                let cached = replay.cached_sizes(path);
                assert!(
                    known == cached || known == [None; 3],
                    "seed {seed} step {step}: {path} {known:?}"
                );
                known_sizes.push(known);
            }
        }
        replay.exec.drive(cache.shutdown()).unwrap();
        drop(cache);
        sim.run_until_idle();
        (
            known_sizes,
            sim.read_file("rewrite.log").unwrap_or_default(),
        )
    }
}

#[test]
fn seeded_replay_rewrites_versions_with_bypass_across_restarts() {
    const SEEDS: [u64; 12] = [
        1,
        2,
        3,
        7,
        11,
        42,
        99,
        535,
        2025,
        0x5eed_cafe,
        (1 << 63) | 5,
        (1 << 63) | 8,
    ];

    let contents = PatternBuilder::bytes(77, (3 * BLOCK) as usize);
    let mut coverage = RewriteCoverage::default();
    let seeds = DstSeedRange::resolve(&SEEDS);
    for &seed in &seeds {
        DstSeedRange::announce(seed);
        let first = RewriteReplay::run(seed, &contents, &mut coverage);
        let second = RewriteReplay::run(seed, &contents, &mut coverage);
        assert!(first == second, "seed {seed} produced divergent replay");
    }
    // A custom seed range can select a memory tier for every run.
    if seeds == SEEDS {
        assert!(coverage.disk_only_evictions > 0, "{coverage:?}");
    }
    if seeds.len() >= SEEDS.len() {
        let commits = coverage.commits.as_flattened().iter();
        assert!(
            commits
                .chain(&coverage.restarts)
                .chain([&coverage.bypassed_cold_reads, &coverage.invalid_reads])
                .all(|&count| count > 0),
            "the seeds missed a case: {coverage:?}"
        );
    }
}
