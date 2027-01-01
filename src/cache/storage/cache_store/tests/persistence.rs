use shuttle::rand::Rng;

use super::*;
use crate::cache::CacheMode;
use crate::cache::CacheStats;
use crate::cache::stats::NetworkStats;
use crate::io::error as io_error;
use crate::io::sync::Barrier;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;
use crate::io::time::Clock;

#[cfg(all(unix, feature = "object-store"))]
#[test]
fn retirement_during_a_disk_write_prevents_publication_and_log_add() {
    use futures_util::FutureExt;

    TestSchedule::check(|| {
        let (cache, policy) = cache(1, 1);
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        let files = &cache.tiers.disk().files;
        let chunk = ChunkId::new(0);

        // Pause the I/O worker on a read so the data write waits behind it.
        let pause = files.pausing_next_read();
        let mut read = std::pin::pin!(files.read_whole_chunk(chunk));
        assert!(read.as_mut().now_or_never().is_none());
        pause.wait_until_started();
        let mut pages = ReadOutput::new_zeroed_padding(0..64).unwrap();
        pages.copy_in(0, &[42; 64]);
        let landed = disk_writer::LandedBlock::new(key(&file, 0), pages, None).unwrap();
        let mut write = std::pin::pin!(
            cache
                .tiers
                .write_disk_batch(vec![disk_writer::PendingWrite::Landed(landed)])
        );
        assert!(write.as_mut().now_or_never().is_none());
        assert!(files.log_retains_version(file.version().id()));
        cache.forget_path(b"a", PathRetirement::All);
        assert!(!files.log_retains_version(file.version().id()));
        pause.resume();
        block_on(read).unwrap();
        block_on(write);

        assert_eq!(location(&cache, &file, 0), None);
        assert!(!files.is_chunk_published(chunk));
        assert!(policy.queued(Tier::Disk).is_empty());
        files.flush_log();
        assert!(files.replay_log().unwrap().versions().is_empty());
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn cold_restart_and_multi_drive_truncation_guards() {
    TestSchedule::check(|| {
        let data = file_bytes(2 * MIB);

        // (a) Shortened single cache file starts cold instead of serving zeros.
        {
            let fixture = TruncationFixture::new(2);
            let (cache, _) = fixture.seed_blocks(b"a", &data, 2);
            drop(cache);
            fixture.set_size("cache", crate::PAGE_SIZE_U64 + MIB);
            fixture.assert_cold_restart_refetch(&["cache"], b"a", &data, 0..2 * MIB, "shortened");
        }

        // (b) A busy second drive prevents resizing a truncated first drive before locking all.
        {
            let fixture = TruncationFixture::new(1);
            {
                let (cache, _) = fixture.open_drives(&["a", "b"]);
                let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();
                assert_eq!(read_through(&cache, &file, &data, 0..2 * MIB).0, data);
                disk_chunk(&cache, &file, 0);
                disk_chunk(&cache, &file, 1);
            }
            fixture.set_size("a", TruncationFixture::OWNER_PAGE);
            let lock_b = fixture
                .file_system
                .open_existing(Path::new("b"), true)
                .unwrap();
            lock_b.try_lock().unwrap();
            assert!(matches!(
                fixture.try_open(&["a", "b"], 1, None, Admit::Disk),
                Err(io_error::Error::Busy)
            ));
            assert_eq!(fixture.size("a"), TruncationFixture::OWNER_PAGE);
            drop(lock_b);
            fixture.assert_cold_restart_refetch(&["a", "b"], b"a", &data, 0..2 * MIB, "post-busy");
        }
    });
}

#[test]
fn live_disk_read_eof_evicts_only_the_failed_chunk() {
    TestSchedule::check(|| {
        let data = file_bytes(2 * MIB);
        let fixture = TruncationFixture::new(2);
        let (cache, policy) = fixture.seed_blocks(b"a", &data, 2);
        policy.set_disk_hit(DiskHit::Stay);
        let file = cache.resolve(b"a", Some("v1"), 2 * MIB).unwrap();

        // Shorten the file so chunk 1 hits 0-byte EOF while chunk 0 remains intact.
        fixture.set_size("cache", TruncationFixture::OWNER_PAGE + MIB);
        let err = block_on(cache.read(&file, MIB..2 * MIB, None, &FetchRuns::default()))
            .expect_err("truncated chunk 1 read must fail with UnexpectedEof");
        assert!(matches!(
            &err,
            io_error::Error::Io(io_err)
                if io_err.kind() == std::io::ErrorKind::UnexpectedEof
        ));
        assert_eq!(location(&cache, &file, 1), None);
        assert!(matches!(
            location(&cache, &file, 0),
            Some(Location::Disk(_))
        ));
        assert!(!cache.tiers.disk().files.is_closed());

        let (out0, fetches0) = read_through(&cache, &file, &data, 0..MIB);
        assert!(fetches0.is_empty() && out0 == data[..MIB as usize]);
        let (out1, fetches1) = read_through(&cache, &file, &data, MIB..2 * MIB);
        assert_eq!(
            (fetches1, out1),
            (vec![MIB..2 * MIB], data[MIB as usize..].to_vec())
        );
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn online_log_compaction_bounds_log_and_recovers_warm_across_restarts() {
    const OBJECTS: usize = 72;
    const MAX_LOG_BYTES: u64 = 4096;
    let payloads: Vec<Vec<u8>> = (0..OBJECTS)
        .map(|i| {
            let mut bytes = vec![((i * 17 + 3) % 251) as u8; MIB as usize];
            bytes[0..8].copy_from_slice(&(i as u64).to_le_bytes());
            bytes
        })
        .collect();
    let names: Vec<String> = (0..OBJECTS)
        .map(|i| {
            format!(
                "compaction/churn/partition-0000/segment-{i:04}-padding-to-exercise-log-growth.parquet"
            )
        })
        .collect();

    TestSchedule::once(move || {
        for &abandon_on_restart in TruncationFixture::RESTART_MODES {
            let fixture = TruncationFixture::new(4);
            let (cache, _policy) = fixture.open_with_max_log_bytes(2, MAX_LOG_BYTES, Admit::Disk);
            let initial_base = fixture
                .file_system
                .read(Path::new("cache.log"))
                .unwrap()
                .len() as u64;
            let mut prev_len = initial_base;
            let mut max_len = initial_base;
            let mut compactions = 0usize;

            for i in 0..OBJECTS {
                let file = cache.resolve(names[i].as_bytes(), Some("v1"), MIB).unwrap();
                let (out, fetches) = read_through(&cache, &file, &payloads[i], 0..MIB);
                assert_eq!(fetches, [0..MIB]);
                assert_eq!(out, payloads[i]);

                let len = fixture
                    .file_system
                    .read(Path::new("cache.log"))
                    .unwrap()
                    .len() as u64;
                if len < prev_len {
                    compactions += 1;
                }
                max_len = max_len.max(len);
                prev_len = len;
            }

            assert!(
                compactions >= 2,
                "expected multiple online compactions, saw {compactions}"
            );
            let final_base = cache
                .tiers
                .disk()
                .files
                .replay_log()
                .expect("live log replays after online compaction");
            assert!(
                max_len <= MAX_LOG_BYTES + 2048,
                "log size {max_len} exceeded bound near base_bytes + {MAX_LOG_BYTES}"
            );
            let persisted_before_close: Vec<usize> = final_base
                .versions()
                .iter()
                .map(|v| {
                    names
                        .iter()
                        .position(|name| name.as_bytes() == v.path())
                        .expect("replayed path is one we wrote")
                })
                .collect();
            assert!(
                persisted_before_close.len() >= 3,
                "at least 3 of 4 resident disk blocks persisted, got {}",
                persisted_before_close.len()
            );
            cache.check_at_rest().unwrap();
            TruncationFixture::close_for_restart(cache, abandon_on_restart);

            let (restarted, _policy) =
                fixture.open_with_max_log_bytes(2, MAX_LOG_BYTES, Admit::Disk);
            let expected_warm: Vec<usize> = if abandon_on_restart {
                persisted_before_close
            } else {
                (OBJECTS - 4..OBJECTS).collect()
            };
            for idx in expected_warm {
                let file = restarted
                    .resolve(names[idx].as_bytes(), Some("v1"), MIB)
                    .unwrap();
                let (out, fetches) = read_through(&restarted, &file, &payloads[idx], 0..MIB);
                assert!(
                    fetches.is_empty(),
                    "abandon={abandon_on_restart}: object {idx} must recover warm with 0 fetches"
                );
                assert_eq!(out, payloads[idx]);
            }
            restarted.check_at_rest().unwrap();
        }
    });
}

#[test]
fn ram_versions_demote_and_spill_after_compaction_and_recover_warm() {
    let mem_data = vec![0xA5u8; MIB as usize];
    let stale_data = vec![0x5Au8; MIB as usize];
    let evictor_data = vec![0x33u8; MIB as usize];
    let churn_data = vec![0xC3u8; MIB as usize];
    let sentinel_data = vec![0x99u8; MIB as usize];

    TestSchedule::once(move || {
        for &abandon_on_restart in TruncationFixture::RESTART_MODES {
            let fixture = TruncationFixture::new(4);
            let (cache, policy) = fixture.open_with_max_log_bytes(2, 1024, Admit::Memory);

            // 1. Cache `mem-only` in MemoryPool (0 disk blocks) and resolve `stale-landed`.
            policy.set_victim_action(VictimAction::ToDisk);
            let mem_only_old = cache.resolve(b"mem-only", Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &mem_only_old, &mem_data, 0..MIB);
            assert_eq!(out, mem_data);
            assert!(matches!(
                location(&cache, &mem_only_old, 0),
                Some(Location::Memory(_))
            ));
            let stale_landed = cache.resolve(b"stale-landed", Some("v1"), MIB).unwrap();

            // 2. Churn disk-admitted objects until online compaction runs.
            policy.set_admit(Admit::Disk);
            let files = &cache.tiers.disk().files;
            let mut step = 0usize;
            let log_size = || {
                fixture
                    .file_system
                    .read(Path::new("cache.log"))
                    .unwrap()
                    .len()
            };
            let mut previous = log_size();
            loop {
                let name = format!(
                    "churn/disk-only-{step:04}-padding-to-trigger-compaction-quickly.parquet"
                );
                let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
                let (out, _) = read_through(&cache, &f, &churn_data, 0..MIB);
                assert_eq!(out, churn_data);
                step += 1;
                let current = log_size();
                if current < previous {
                    break;
                }
                previous = current;
                assert!(step < 64, "compaction must fire within 64 disk writes");
            }
            assert!(!files.log_retains_version(mem_only_old.version().id()));
            assert!(!files.log_retains_version(stale_landed.version().id()));
            let compacted_next_id = files.replay_log().unwrap().next_id();

            // 3a. Evict `mem-only`'s pre-compaction memory chunk via `VictimAction::ToDisk`.
            policy.set_admit(Admit::Memory);
            policy.set_victim_action(VictimAction::ToDisk);
            for i in 0..2 {
                let name = format!("mem-evictor-{i}");
                let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
                let (out, _) = read_through(&cache, &f, &evictor_data, 0..MIB);
                assert_eq!(out, evictor_data);
            }
            disk_chunk(&cache, &mem_only_old, 0);
            assert!(mem_only_old.version().id().get() < compacted_next_id);
            policy.set_admit(Admit::Disk);
            let (out, _) = read_through(&cache, &stale_landed, &stale_data, 0..MIB);
            assert_eq!(out, stale_data);
            disk_chunk(&cache, &stale_landed, 0);
            assert!(files.log_retains_version(mem_only_old.version().id()));
            assert!(files.log_retains_version(stale_landed.version().id()));

            let sentinel = cache.resolve(b"sentinel", Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &sentinel, &sentinel_data, 0..MIB);
            assert_eq!(out, sentinel_data);

            assert!(files.replay_log().is_some());
            cache.check_at_rest().unwrap();
            TruncationFixture::close_for_restart(cache, abandon_on_restart);

            // 4. Restart and verify `mem-only` recovers warm with 0 fetches.
            let (restarted, _policy) = fixture.open_with_max_log_bytes(2, 1024, Admit::Memory);
            let spilled = restarted.resolve(b"stale-landed", Some("v1"), MIB).unwrap();
            assert_eq!(spilled.version(), stale_landed.version());
            assert_eq!(
                read_through(&restarted, &spilled, &stale_data, 0..MIB),
                (stale_data.clone(), vec![])
            );
            let mem_only_after = restarted.resolve(b"mem-only", Some("v1"), MIB).unwrap();
            let (out, fetches) = read_through(&restarted, &mem_only_after, &mem_data, 0..MIB);
            assert!(
                fetches.is_empty(),
                "abandon={abandon_on_restart}: mem-only must recover warm with 0 fetches"
            );
            assert_eq!(out, mem_data);
            restarted.check_at_rest().unwrap();
        }
    });
}

#[test]
fn fifo_miss_recovers_disk_id_and_ram_commit_retires_it_before_restart() {
    TestSchedule::check(|| {
        for &abandon in TruncationFixture::RESTART_MODES {
            let mut fixture = TruncationFixture::new(4);
            fixture.max_paths = Some(NonZeroUsize::MIN);
            let bytes = vec![7; MIB as usize];
            let (cache, policy) = fixture.seed_blocks(b"a", &bytes, 1);
            policy.set_disk_hit(DiskHit::Stay);
            let old = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            let id = old.version().id();
            cache.resolve(b"b", Some("v1"), MIB).unwrap();
            assert!(!cache.tiers.paths.contains_id(id));
            let (hit, lease) = cache.resolve_provisional(b"a", Some("v1"), MIB).unwrap();
            assert!(lease.is_none());
            assert_eq!(hit.version(), old.version());
            assert_eq!(
                read_through(&cache, &hit, &bytes, 0..MIB),
                (bytes.clone(), vec![])
            );
            cache.resolve(b"c", Some("v1"), MIB).unwrap();
            assert!(!cache.tiers.paths.contains_id(id));
            let chunk = disk_chunk(&cache, &old, 0);
            let hint = cache.admit_written_metadata(b"a", "v1", MIB).unwrap();
            assert_eq!(hint.get(), Some(id));
            assert_eq!(disk_chunk(&cache, &old, 0), chunk);
            cache.resolve(b"d", Some("v1"), MIB).unwrap();
            assert!(!cache.tiers.paths.contains_id(id));
            let (new, lease) = cache.resolve_provisional(b"a", Some("v2"), MIB).unwrap();
            let files = &cache.tiers.disk().files;
            assert!(files.log_retains_version(id));
            lease.unwrap().commit();
            policy.set_admit(Admit::Memory);
            read_through(&cache, &new, &bytes, 0..MIB);
            memory_chunk(&cache, &new, 0);
            assert!(!files.log_retains_version(id));
            assert!(!files.log_retains_version(new.version().id()));
            assert!(files.replay_log().unwrap().versions().is_empty());
            TruncationFixture::close_for_restart(cache, abandon);
            let (reopened, _) = fixture.open_drives(&["cache"]);
            let stale = reopened.resolve(b"a", Some("v1"), MIB).unwrap();
            assert_eq!(read_through(&reopened, &stale, &bytes, 0..MIB).1, [0..MIB]);
        }
    });
}

#[test]
fn ram_replacement_retires_disk_chunk_before_reuse() {
    let v1_data = vec![0x11u8; MIB as usize];
    let v2_data = vec![0x22u8; MIB as usize];
    let churn_data = vec![0x44u8; MIB as usize];
    let final_data = vec![0x88u8; MIB as usize];

    TestSchedule::once(move || {
        let fixture = TruncationFixture::new(16);
        let (cache, policy) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);

        let v1 = cache.resolve(b"target", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &v1, &v1_data, 0..MIB);
        assert_eq!(out, v1_data);
        disk_chunk(&cache, &v1, 0);

        policy.set_admit(Admit::Memory);
        let v2 = cache.resolve(b"target", Some("v2"), MIB).unwrap();
        let (out, _) = read_through(&cache, &v2, &v2_data, 0..MIB);
        assert_eq!(out, v2_data);

        policy.set_admit(Admit::Disk);
        let files = &cache.tiers.disk().files;
        assert!(!files.log_retains_version(v1.version().id()));
        assert_eq!(location(&cache, &v1, 0), None);
        for step in 0..16 {
            let name = format!("replace-churn-{step:04}");
            let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            assert_eq!(read_through(&cache, &f, &churn_data, 0..MIB).0, churn_data);
        }
        let fresh = cache.resolve(b"after-evict", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &fresh, &final_data, 0..MIB);
        assert_eq!(out, final_data);
        assert!(files.replay_log().is_some(), "log must remain replayable");
        cache.check_at_rest().unwrap();
        drop(cache);

        let (restarted, _policy) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);
        let fresh = restarted.resolve(b"after-evict", Some("v1"), MIB).unwrap();
        let (out, fetches) = read_through(&restarted, &fresh, &final_data, 0..MIB);
        assert!(fetches.is_empty(), "restarted cache serves warm");
        assert_eq!(out, final_data);
    });
}

#[test]
fn temporary_log_enospc_preserves_disk_writes_and_retries_after_retirement() {
    let initial_data = vec![0x61u8; MIB as usize];
    let churn_data = vec![0x62u8; MIB as usize];
    let post_fail_data = vec![0x63u8; MIB as usize];

    TestSchedule::once(move || {
        let fixture = TruncationFixture::new(4);
        let (cache, policy) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);
        let kept_file = cache.resolve(b"kept-on-disk", Some("v1"), MIB).unwrap();
        let (out, _) = read_through(&cache, &kept_file, &initial_data, 0..MIB);
        assert_eq!(out, initial_data);

        // Inject ENOSPC on `cache.log.tmp` so the first online compaction fails.
        fixture
            .file_system
            .fail_writes_to(Path::new("cache.log.tmp"));
        let files = &cache.tiers.disk().files;
        let live = Path::new("cache.log");
        let original = fixture.file_system.file_identity(live).unwrap();
        for step in 0..12 {
            let name = format!("fail-churn-{step:04}-padding-to-hit-cap.parquet");
            let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &f, &churn_data, 0..MIB);
            assert_eq!(out, churn_data);
            disk_chunk(&cache, &f, 0);
            assert!(!files.is_closed());
            assert!(files.replay_log().is_some());
        }
        assert!(fixture.size("cache.log") > 512);
        assert!(files.persistence_throttled());
        assert!(!files.persistence_failed());
        fixture
            .file_system
            .allow_writes_to(Path::new("cache.log.tmp"));
        files.compact_log_if_needed(&cache.tiers.paths);
        assert_eq!(fixture.file_system.file_identity(live).unwrap(), original);
        let last = b"fail-churn-0011-padding-to-hit-cap.parquet";
        let file = cache.resolve(last, Some("v1"), MIB).unwrap();
        assert!(
            read_through(&cache, &file, &churn_data, 0..MIB)
                .1
                .is_empty()
        );
        cache.forget_path(last, PathRetirement::All);
        cache.wait_for_disk_writes();
        assert_ne!(fixture.file_system.file_identity(live).unwrap(), original);
        assert!(!files.persistence_throttled());
        assert!(!files.failed());
        let base = files.replay_log().unwrap();
        assert!(base.versions().iter().all(|version| version.path() != last));
        assert!(!files.is_closed());
        policy.set_admit(Admit::Memory);
        let after = cache
            .resolve(b"memory-still-works", Some("v1"), MIB)
            .unwrap();
        let (out, _) = read_through(&cache, &after, &post_fail_data, 0..MIB);
        assert_eq!(out, post_fail_data);
        let (out, fetches) = read_through(&cache, &after, &post_fail_data, 0..MIB);
        assert!(fetches.is_empty(), "memory tier keeps serving hits");
        assert_eq!(out, post_fail_data);

        assert!(files.replay_log().is_some());
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn shutdown_waits_for_a_late_rotation_and_preserves_the_sealed_log() {
    use futures_util::FutureExt;

    TestSchedule::check(|| {
        let fixture = TruncationFixture::new(1);
        let (cache, _) = fixture.open_with_max_log_bytes(1, 256, Admit::Disk);
        let fs = &fixture.file_system;
        let live = Path::new("cache.log");
        let original = fs.file_identity(live).unwrap();
        let tmp = Path::new("cache.log.tmp");
        fs.fail_writes_to(tmp);
        let pause = fs.pausing_next_write_to(tmp);

        let file = cache.resolve(b"late", Some(&"x".repeat(512)), 64).unwrap();
        let mut read = block_on(cache.read(&file, 0..64, None, &FetchRuns::default())).unwrap();
        block_on(cache.take_fetched(&mut read, 0..64, &[7; 64])).unwrap();
        assert_eq!(&read.into_bytes().unwrap()[..], &[7; 64]);

        let mut shutdown = std::pin::pin!(cache.shutdown());
        assert!(shutdown.as_mut().now_or_never().is_none());
        pause.wait_until_started();
        pause.resume();
        block_on(shutdown).unwrap();
        fs.allow_writes_to(tmp);
        block_on(cache.shutdown()).unwrap();
        assert_eq!(fs.file_identity(live).unwrap(), original);
        let base = cache.tiers.disk().files.replay_log().unwrap();
        assert_eq!(base.versions()[0].version(), file.version());
    });
}

#[test]
fn persistent_temporary_log_failure_bounds_churn_and_preserves_warm_blocks() {
    TestSchedule::once(|| {
        let mut fixture = TruncationFixture::new(4);
        fixture.max_paths = Some(NonZeroUsize::MIN);
        let (cache, _) = fixture.open_drives(&["cache"]);
        let files = &cache.tiers.disk().files;
        let tmp = Path::new("cache.log.tmp");
        fixture.file_system.fail_writes_to(tmp);
        let churn = |range: Range<u64>| {
            for step in range {
                let name = format!("churn-{step}");
                let file = cache.resolve(name.as_bytes(), Some("v1"), 8).unwrap();
                let data = step.to_le_bytes();
                assert_eq!(read_through(&cache, &file, &data, 0..8).0, data);
                assert_eq!(cache.tiers.paths.len(), 1);
            }
        };
        let counts = || files.log_changes().unwrap().registration_counts();
        churn(0..256);
        files.flush_log();
        assert_eq!(counts(), (128, 128));
        let size = fixture.size("cache.log");
        let retained = files.replay_log().unwrap();
        assert_eq!(retained.versions().len(), 4);
        churn(256..2048);
        files.flush_log();
        assert_eq!(counts(), (128, 128));
        assert!(!files.is_closed());
        assert_eq!(fixture.size("cache.log"), size);
        assert_eq!(files.replay_log().unwrap(), retained);
        cache.check_at_rest().unwrap();
        block_on(cache.shutdown()).unwrap();
        drop(cache);

        fixture.file_system.allow_writes_to(tmp);
        let (warm, policy) = fixture.open_drives(&["cache"]);
        policy.set_disk_hit(DiskHit::Stay);
        for version in retained.versions() {
            let name = std::str::from_utf8(version.path()).unwrap();
            let step: u64 = name.strip_prefix("churn-").unwrap().parse().unwrap();
            let file = warm.resolve(version.path(), Some("v1"), 8).unwrap();
            let data = step.to_le_bytes();
            assert_eq!(
                read_through(&warm, &file, &data, 0..8),
                (data.to_vec(), vec![])
            );
        }
        let fresh = warm.resolve(b"fresh", Some("v1"), 8).unwrap();
        read_through(&warm, &fresh, b"abcdefgh", 0..8);
        disk_chunk(&warm, &fresh, 0);
        warm.check_at_rest().unwrap();
    });
}

#[test]
fn failed_compaction_reserves_the_batch_before_disk_eviction() {
    TestSchedule::check(|| {
        for remaining in [45, 46, 67] {
            let fixture = TruncationFixture::new(3);
            let (cache, policy) = fixture.open_with_max_log_bytes(1, 512, Admit::Disk);
            policy.set_disk_hit(DiskHit::Stay);
            fixture.fail_compaction();
            cache.check_replacement_budget(&fixture, remaining);
        }
    });
}

impl TruncationFixture {
    fn fail_compaction(&self) {
        self.file_system.fail_writes_to(Path::new("cache.log.tmp"));
    }
}

impl ObjectCache {
    fn check_replacement_budget(&self, fixture: &TruncationFixture, remaining: u64) {
        let limit = fixture.size("cache.log") + 512 + MIB;
        let tag = "w".repeat(512);
        let warm = [b"a", b"b", b"c"].map(|path| {
            let file = self.resolve(path, Some(&tag), 8).unwrap();
            read_through(self, &file, &[path[0]; 8], 0..8);
            disk_chunk(self, &file, 0);
            file
        });
        let next = [b"d", b"e", b"f"].map(|path| {
            let file = self.resolve(path, Some("v1"), 8).unwrap();
            self.tiers
                .log_changes()
                .unwrap()
                .path(path, "v1", file.version());
            file
        });
        self.tiers.log_changes().unwrap().flush().unwrap();

        // Two headers and one Free + Add cost 46 bytes. Each extra move costs 22.
        self.tiers
            .pad_log(limit - fixture.size("cache.log") - remaining);
        assert_eq!(fixture.size("cache.log"), limit - remaining);

        let large = self.resolve(b"new", Some(&tag), 8).unwrap();
        let batch = std::iter::once(&large)
            .chain(&next)
            .map(|file| {
                let mut pages = ReadOutput::new_zeroed_padding(0..8).unwrap();
                pages.copy_in(0, &[42; 8]);
                let block = disk_writer::LandedBlock::new(key(file, 0), pages, None).unwrap();
                disk_writer::PendingWrite::Landed(block)
            })
            .collect();
        block_on(self.tiers.write_disk_batch(batch));
        self.tiers.log_changes().unwrap().flush().unwrap();
        assert_eq!(location(self, &large, 0), None);
        let replaced = usize::from(remaining >= 46);
        for (i, file) in warm.iter().enumerate().skip(replaced) {
            let data = [b'a' + i as u8; 8];
            assert_eq!(
                read_through(self, file, &data, 0..8),
                (data.to_vec(), vec![])
            );
        }
        for (i, file) in next.iter().enumerate() {
            assert_eq!(location(self, file, 0).is_some(), i < replaced);
        }
        assert_eq!(
            fixture.size("cache.log"),
            limit - remaining + 46 * replaced as u64
        );
        self.check_at_rest().unwrap();
    }
}

impl Tiers {
    fn pad_log(&self, bytes: u64) {
        let mut changes = self.log_changes().unwrap();
        let mut body = bytes - 12;
        for i in 0..506 {
            let len = body / (506 - i);
            let path = format!("{i:01024}");
            let tag = "x".repeat(len as usize - 1024 - 25);
            let (version, _) = self.paths.name(path.as_bytes(), &tag, 8);
            changes.path(path.as_bytes(), &tag, version);
            body -= len;
        }
        changes.flush().unwrap();
    }
}

#[test]
fn registered_block_churn_stops_at_the_byte_limit_and_recovers_without_a_new_path() {
    TestSchedule::check(|| {
        let mut fixture = TruncationFixture::new(3);
        fixture.max_paths = NonZeroUsize::new(512);
        let (cache, policy) = fixture.open_with_max_log_bytes(1, 512, Admit::Disk);
        let files = &cache.tiers.disk().files;
        let tmp = Path::new("cache.log.tmp");
        fixture.file_system.fail_writes_to(tmp);
        let limit = fixture.size("cache.log") + 512 + MIB;

        // Seed just under one MiB in one flush. Only registered blocks churn after that.
        let tag = "x".repeat(1024);
        {
            let mut changes = files.log_changes().unwrap();
            for i in 0..505 {
                let path = format!("{i:01024}");
                let (version, _) = cache.tiers.paths.name(path.as_bytes(), &tag, 8);
                changes.path(path.as_bytes(), &tag, version);
            }
            changes.flush().unwrap();
        }
        let hot = cache.resolve(b"hot", Some(&tag), MIB + 8).unwrap();
        let data = vec![7; MIB as usize + 8];
        read_through(&cache, &hot, &data, 0..MIB);
        let first = disk_chunk(&cache, &hot, 0);
        let other = cache.resolve(b"other", Some("v1"), 8).unwrap();
        read_through(&cache, &other, &[9; 8], 0..8);
        disk_chunk(&cache, &other, 0);

        let read_tail = || {
            assert_eq!(read_through(&cache, &hot, &data, MIB..MIB + 8).0, [7; 8]);
            location(&cache, &hot, 1)
        };
        let mut evictions = 0;
        while let Some(Location::Disk(chunk)) = read_tail() {
            assert!(cache.tiers.evict_from_disk(chunk));
            evictions += 1;
            assert!(evictions < 64, "the writer kept reusing the same chunk");
        }
        assert!(evictions > 1);
        files.flush_log();
        let stopped = fixture.size("cache.log");
        assert!((limit - 64..=limit + 17).contains(&stopped));
        for _ in 0..128 {
            assert_eq!(read_tail(), None);
        }
        files.flush_log();
        assert_eq!(fixture.size("cache.log"), stopped);
        assert_eq!(disk_chunk(&cache, &hot, 0), first);
        assert!(files.log_retains_version(hot.version().id()));

        // Retirement flushes both frees even after the writer refused another Add.
        assert!(cache.tiers.evict_from_disk(first));
        cache.forget_path(b"other", PathRetirement::All);
        cache.wait_for_disk_writes();
        assert!(fixture.size("cache.log") > stopped);
        assert!(files.replay_log().unwrap().versions().is_empty());
        cache.check_at_rest().unwrap();

        // Only RAM victims drive the retry. The writer must wake even without new paths.
        let alternate = cache.resolve(b"alternate", Some("v1"), 8).unwrap();
        policy.set_admit(Admit::Memory);
        fixture.file_system.allow_writes_to(tmp);
        for _ in 0..34 {
            read_tail();
            read_through(&cache, &alternate, &[1; 8], 0..8);
            if fixture.size("cache.log") < MIB {
                break;
            }
        }
        assert!(fixture.size("cache.log") < MIB);
        policy.set_admit(Admit::Disk);
        assert!(matches!(read_tail(), Some(Location::Disk(_))));
        files.flush_log();
        let replay = files.replay_log().unwrap();
        assert!(replay.versions().iter().any(|entry| {
            entry.version() == hot.version() && entry.blocks() == [(1, disk_chunk(&cache, &hot, 1))]
        }));
        cache.check_at_rest().unwrap();
    });
}

#[test]
fn consecutive_failed_data_writes_still_trigger_online_compaction() {
    let block_data = vec![0x64u8; MIB as usize];
    TestSchedule::once(move || {
        let fixture = TruncationFixture::new(4);
        let (cache, _policy) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);

        fixture.file_system.fail_data_writes_to(Path::new("cache"));
        for step in 0..64usize {
            let name = format!("data-write-fail-{step:04}-padding-for-log-growth.parquet");
            let f = cache.resolve(name.as_bytes(), Some("v1"), MIB).unwrap();
            let (out, _) = read_through(&cache, &f, &block_data, 0..MIB);
            assert_eq!(out, block_data);
            cache.wait_for_disk_writes();
        }

        let log_len = fixture
            .file_system
            .read(Path::new("cache.log"))
            .unwrap()
            .len();
        assert!(
            log_len < 1024,
            "expected online compaction across failed data writes, got {log_len} bytes"
        );
        assert!(cache.tiers.disk().files.replay_log().is_some());
    });
}

#[test]
fn retirement_modes_reach_fifo_evicted_persisted_versions_and_reject_size_mismatch_adoption() {
    #[derive(Clone, Copy, Debug)]
    enum Mode {
        Forget,
        ForgetAll,
        WriteNewTag,
        WriteNewSize,
        #[cfg(feature = "object-store")]
        FreshSameTag,
        ProvisionalCommit,
    }

    const MODES: &[Mode] = &[
        Mode::Forget,
        Mode::ForgetAll,
        Mode::WriteNewTag,
        Mode::WriteNewSize,
        #[cfg(feature = "object-store")]
        Mode::FreshSameTag,
        Mode::ProvisionalCommit,
    ];

    TestSchedule::check(|| {
        // 1. Size-mismatch guard on `adopt_matching` (M11): an evicted persisted `"a", "v1"` of
        //    size `MIB` must NOT be re-adopted when queried with `2 * MIB`.
        {
            let mut fixture = TruncationFixture::new(4);
            fixture.max_paths = Some(NonZeroUsize::MIN);
            let bytes = vec![7u8; MIB as usize];
            let (cache, policy) = fixture.seed_blocks(b"a", &bytes, 1);
            policy.set_disk_hit(DiskHit::Stay);
            let old = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            let old_id = old.version().id();
            cache.resolve(b"b", Some("v1"), MIB).unwrap();
            assert!(!cache.tiers.paths.contains_id(old_id));

            let (mismatch, lease) = cache
                .resolve_provisional(b"a", Some("v1"), 2 * MIB)
                .unwrap();
            assert_ne!(mismatch.version().id(), old_id);
            assert!(lease.is_some());
            drop(lease);

            // Overlapping cold reads across an overwrite (`r1` < `r2`): `r1` settling first must
            // keep `r2` staged so `r2` subsequently commits, replaces `r1`, and retires `r1`'s blocks.
            policy.set_admit(Admit::Memory);
            let (r1, lease1) = cache
                .resolve_provisional(b"over", Some("v1"), 4096)
                .unwrap();
            let (r2, lease2) = cache.resolve_provisional(b"over", Some("v2"), MIB).unwrap();
            assert!(r1.version().id() < r2.version().id());
            lease1.unwrap().commit();
            read_through(&cache, &r1, &bytes[..4096], 0..4096);
            assert!(location(&cache, &r1, 0).is_some());
            lease2.unwrap().commit();
            read_through(&cache, &r2, &bytes, 0..MIB);
            assert_eq!(location(&cache, &r1, 0), None);
            assert_eq!(
                cache.tiers.paths.find(b"over", "v2", MIB),
                Some(r2.version())
            );
            cache.check_at_rest().unwrap();
        }

        // 2. Every retirement path must retire a FIFO-evicted persisted ID from both `BlockTable`
        //    and `<log>` without resurrection across restart (M04c, M04d, M19).
        for &mode in MODES {
            let mut fixture = TruncationFixture::new(4);
            fixture.max_paths = Some(NonZeroUsize::MIN);
            let bytes = vec![7u8; MIB as usize];
            let (cache, policy) = fixture.seed_blocks(b"a", &bytes, 1);
            policy.set_disk_hit(DiskHit::Stay);
            let old = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            let old_id = old.version().id();
            cache.resolve(b"b", Some("v1"), MIB).unwrap();
            assert!(!cache.tiers.paths.contains_id(old_id));
            assert!(cache.tiers.disk().files.log_retains_version(old_id));

            match mode {
                Mode::Forget => cache.forget_path(b"a", PathRetirement::All),
                Mode::ForgetAll => cache.forget_all_paths(),
                Mode::WriteNewTag => {
                    cache.tiers.admit_committed(b"a", "v2", MIB).unwrap();
                }
                Mode::WriteNewSize => {
                    let (new, _) = cache.tiers.admit_committed(b"a", "v1", 2 * MIB).unwrap();
                    assert_ne!(new.id(), old_id);
                }
                #[cfg(feature = "object-store")]
                Mode::FreshSameTag => {
                    let ticket = cache.begin_write_admission(b"a");
                    cache
                        .tiers
                        .resolve_fresh_write(b"a", "v1", MIB, ticket)
                        .unwrap();
                }
                Mode::ProvisionalCommit => {
                    let (_, lease) = cache.resolve_provisional(b"a", Some("v2"), MIB).unwrap();
                    lease.unwrap().commit();
                }
            }
            cache.wait_for_disk_writes();
            let files = &cache.tiers.disk().files;
            assert_eq!(
                location(&cache, &old, 0),
                None,
                "{mode:?}: retired block survived"
            );
            assert!(
                !files.log_retains_version(old_id),
                "{mode:?}: log still knows retired id"
            );
            files.flush_log();
            let base = files.replay_log().unwrap();
            assert!(
                base.versions().iter().all(|v| v.version().id() != old_id),
                "{mode:?}: replay resurrected retired id"
            );
            cache.check_at_rest().unwrap();
        }
    });
}

impl ObjectCache {
    pub(super) fn cache_stats(&self) -> CacheStats {
        CacheStats::new(
            CacheMode::InProcess,
            self.stats(),
            NetworkStats {
                bytes_in_flight: 0,
                gets_waiting: 0,
                remote_gets: 0,
                remote_bytes_read: 0,
            },
        )
    }
}

#[test]
fn sealed_log_retirement_preserves_disk_health_and_starts_cold() {
    TestSchedule::check(|| {
        let fixture = TruncationFixture::new(1);
        let (cache, _) = fixture.open_drives(&["cache"]);
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        read_through(&cache, &file, &[7; 64], 0..64);
        disk_chunk(&cache, &file, 0);
        block_on(cache.shutdown()).unwrap();
        assert!(cache.cache_stats().disk_healthy());
        assert!(cache.cache_stats().persistence_healthy());

        cache.forget_path(b"a", PathRetirement::All);
        assert!(cache.cache_stats().disk_healthy());
        assert!(!cache.cache_stats().persistence_healthy());
        assert!(cache.check_at_rest().unwrap().is_empty());
        assert!(block_on(cache.shutdown()).is_err());
        assert!(cache.cache_stats().disk_healthy());
        assert!(!cache.cache_stats().persistence_healthy());
        drop(cache);

        fixture.assert_cold_restart_refetch(&["cache"], b"a", &[9; 64], 0..64, "retired");
    });
}

#[cfg(all(unix, feature = "object-store"))]
#[test]
fn failed_sealed_log_truncation_marks_the_disk_unhealthy() {
    TestSchedule::once(|| {
        let fixture = TruncationFixture::new(1);
        let (cache, _) = fixture.open_drives(&["cache"]);
        let file = cache.resolve(b"a", Some("v1"), 64).unwrap();
        read_through(&cache, &file, &[7; 64], 0..64);
        block_on(cache.shutdown()).unwrap();
        fixture.invalidate_open_files();
        cache.forget_path(b"a", PathRetirement::All);
        assert!(!cache.cache_stats().disk_healthy());
        assert!(!cache.cache_stats().persistence_healthy());
    });
}

#[test]
fn chunk_close_stays_in_lockstep_with_seal_compact_failure_and_retire_failure() {
    TestSchedule::check(|| {
        // Clean `shutdown()` seals `<log>` and closes disk chunk allocation.
        {
            let (cache, _policy) = cache(1, 1);
            assert!(!cache.tiers.disk().files.is_closed());
            block_on(cache.shutdown()).unwrap();
            assert!(cache.tiers.disk().files.is_closed());
        }

        // Compaction against a failed `<log>` closes disk chunk allocation immediately.
        {
            let (cache, _policy) = cache(1, 1);
            let files = &cache.tiers.disk().files;
            files.inject_log_failure();
            assert!(!files.is_closed());
            files.compact_log_if_needed(&cache.tiers.paths);
            assert!(files.is_closed());
            assert!(files.failed());
            assert!(files.persistence_failed());
        }

        // The temporary write races with removal of the live log.
        {
            let fixture = TruncationFixture::new(1);
            let (cache, _) = fixture.open_with_max_log_bytes(1, 256, Admit::Disk);
            let fs = fixture.file_system;
            let pause = fs.pausing_next_write_to(Path::new("cache.log.tmp"));
            let remove = thread::spawn(move || {
                pause.wait_until_started();
                fs.remove(Path::new("cache.log")).unwrap();
                pause.resume();
            });
            let file = cache.resolve(b"live", Some(&"x".repeat(512)), 64).unwrap();
            read_through(&cache, &file, &[1; 64], 0..64);
            remove.join().unwrap();
            let files = &cache.tiers.disk().files;
            assert!(files.is_closed());
            assert!(files.log_changes().unwrap().flush().is_err());
        }

        // Version retirement against a failed `<log>` closes disk chunk allocation immediately.
        {
            let (cache, policy) = cache(1, 1);
            policy.set_admit(Admit::Disk);
            let file = cache.resolve(b"a", Some("v1"), MIB).unwrap();
            read_through(&cache, &file, &vec![7u8; MIB as usize], 0..MIB);
            let files = &cache.tiers.disk().files;
            files.inject_log_failure();
            assert!(!files.is_closed());
            cache.forget_path(b"a", PathRetirement::All);
            assert!(files.is_closed());
        }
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
            assert_eq!(cache.cache_stats().evicted_blocks(), 1);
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

#[test]
fn foreground_promotion_and_retirement_survive_online_compaction() {
    TestSchedule::check(|| {
        let fixture = TruncationFixture::new(3);
        let (cache, policy) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);
        let cache = Arc::new(cache);
        let promoted = cache.resolve(b"promote", Some("v1"), 64).unwrap();
        let retired = cache.resolve(b"retire", Some("v1"), 64).unwrap();
        read_through(&cache, &promoted, &[1; 64], 0..64);
        read_through(&cache, &retired, &[2; 64], 0..64);
        let pause = fixture
            .file_system
            .pausing_next_write_to(Path::new("cache.log.tmp"));
        let foreground = Arc::clone(&cache);
        let worker = thread::spawn(move || {
            // The writer must release the log lock before the temporary write.
            pause.wait_until_started();
            policy.set_disk_hit(DiskHit::Promote);
            let read =
                block_on(foreground.read(&promoted, 0..64, None, &FetchRuns::default())).unwrap();
            assert!(read.fetches().is_empty());
            assert_eq!(&read.into_bytes().unwrap()[..], &[1; 64]);
            memory_chunk(&foreground, &promoted, 0);
            foreground.forget_path(b"retire", PathRetirement::All);
            pause.resume();
        });

        let tag = "x".repeat(512);
        let live = cache.resolve(b"live", Some(&tag), 64).unwrap();
        read_through(&cache, &live, &[3; 64], 0..64);
        worker.join().unwrap();
        let files = &cache.tiers.disk().files;
        assert!(!files.log_retains_version(retired.version().id()));
        let base = files.replay_log().unwrap();
        assert_eq!(base.versions().len(), 1);
        assert_eq!(base.versions()[0].version(), live.version());
        cache.check_at_rest().unwrap();
        block_on(cache.shutdown()).unwrap();
        drop(cache);

        let (warm, _) = fixture.open_with_max_log_bytes(2, 512, Admit::Disk);
        for path in [b"promote".as_slice(), b"retire"] {
            let file = warm.resolve(path, Some("v1"), 64).unwrap();
            assert_eq!(location(&warm, &file, 0), None);
        }
        let live = warm.resolve(b"live", Some(&tag), 64).unwrap();
        disk_chunk(&warm, &live, 0);
        let (bytes, fetches) = read_through(&warm, &live, &[3; 64], 0..64);
        assert!(fetches.is_empty());
        assert_eq!(bytes, [3; 64]);
        warm.check_at_rest().unwrap();
    });
}

impl TruncationFixture {
    #[cfg(all(unix, feature = "object-store"))]
    fn invalidate_open_files(&self) {
        self.file_system.rotate_boot_id();
    }

    pub(super) fn open_with_optional_log(
        &self,
        logged: bool,
    ) -> (Arc<ObjectCache>, Arc<TestPolicy>) {
        if logged {
            let (cache, policy) = self.open_with_max_log_bytes(2, 512, Admit::Disk);
            return (Arc::new(cache), policy);
        }
        let queue_depth = NonZeroU32::new(8).unwrap();
        let disk = CacheFiles::in_memory(queue_depth, NonZeroU32::MIN, self.disk_chunks).unwrap();
        let policy = Arc::new(TestPolicy::new());
        policy.set_admit(Admit::Disk);
        let cache = ObjectCache::open(
            NonZeroU32::new(2).unwrap(),
            Some(disk),
            Arc::clone(&policy) as Arc<dyn PlacementPolicy>,
            self.max_paths,
            Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
        .unwrap();
        (Arc::new(cache), policy)
    }
}

type Racer = Box<dyn FnOnce(&ObjectCache) + Send>;

struct CacheRace;

impl CacheRace {
    fn run<const N: usize>(cache: &Arc<ObjectCache>, racers: [Racer; N]) {
        let start = Arc::new(Barrier::new(N));
        let threads = racers.map(|racer| {
            let (cache, start) = (Arc::clone(cache), Arc::clone(&start));
            thread::spawn(move || {
                start.wait();
                racer(&cache);
            })
        });
        for thread in threads {
            thread.join().unwrap();
        }
    }

    fn hinted(logged: bool, forget: bool) {
        const SIZE: u64 = MIB + 64;
        let data = Arc::new(file_bytes(SIZE));
        TestSchedule::iterations(200, move || {
            let mut fixture = TruncationFixture::new(4);
            fixture.max_paths = Some(NonZeroUsize::MIN);
            let (cache, policy) = fixture.open_with_optional_log(logged);
            // The disk block keeps the version in the log. The memory block serves hinted reads.
            let hot = cache.resolve(b"hot", Some("v1"), SIZE).unwrap();
            read_through(&cache, &hot, &data, MIB..SIZE);
            policy.set_admit(Admit::Memory);
            read_through(&cache, &hot, &data, 0..MIB);
            policy.set_admit(Admit::Disk);
            let original = hot.version();
            let hint = Arc::new(VersionHint::new());
            let read_hot = |cache: &ObjectCache, hint: &VersionHint, data: &[u8]| {
                let bytes = cache.try_read_memory(b"hot", "v1", SIZE, 5..40, Some(hint));
                if let Some(bytes) = &bytes {
                    assert_eq!(bytes, &data[5..40]);
                }
                bytes.is_some()
            };
            assert!(read_hot(&cache, &hint, &data));

            let (racer_hint, racer_data) = (Arc::clone(&hint), Arc::clone(&data));
            let log = Path::new("cache.log");
            let before = logged.then(|| fixture.file_system.file_identity(log).unwrap());
            let racers: [Racer; 2] = [
                Box::new(move |cache| {
                    let mut lost = false;
                    for _ in 0..2 {
                        read_hot(cache, &racer_hint, &racer_data);
                        let found = cache.resolve(b"hot", Some("v1"), SIZE).unwrap();
                        let is_original = found.version() == original;
                        assert!(!(lost && is_original), "a lost version came back");
                        lost |= !is_original;
                    }
                    assert!(!lost || forget || !logged, "the log lost a version");
                    read_hot(cache, &racer_hint, &racer_data);
                }),
                Box::new(|cache| {
                    // One record with this tag takes the log past its limit.
                    let tag = "x".repeat(512);
                    // Each of the two concurrent resolutions can evict this path once.
                    for _ in 0..3 {
                        let large = cache.resolve(b"large", Some(&tag), 64).unwrap();
                        read_through(cache, &large, &[3; 64], 0..64);
                        if location(cache, &large, 0).is_some() {
                            break;
                        }
                    }
                    cache.resolve(b"other", Some("v1"), 64).unwrap();
                }),
            ];
            if forget {
                let [reader, churn] = racers;
                Self::run(
                    &cache,
                    [
                        reader,
                        churn,
                        Box::new(|cache| cache.forget_path(b"hot", PathRetirement::All)),
                    ],
                );
                assert!(!read_hot(&cache, &hint, &data));
                policy.set_admit(Admit::Memory);
                for path in [b"x", b"y"] {
                    let file = cache.resolve(path, Some("v1"), 64).unwrap();
                    read_through(&cache, &file, &[0xff; 64], 0..64);
                    memory_chunk(&cache, &file, 0);
                }
                assert!(!read_hot(&cache, &hint, &data));
            } else {
                Self::run(&cache, racers);
            }
            if let Some(before) = before {
                cache.wait_for_disk_writes();
                assert_ne!(before, fixture.file_system.file_identity(log).unwrap());
            }
            let current = cache.resolve(b"hot", Some("v1"), SIZE).unwrap();
            if forget {
                assert_ne!(current.version(), original);
                assert!(!read_hot(&cache, &hint, &data));
            }
            if logged {
                let kept = [0, 1].map(|index| location(&cache, &hot, index).is_some());
                assert_eq!(kept, [!forget; 2]);
                if !forget {
                    assert_eq!(current.version(), original);
                    assert!(read_hot(&cache, &hint, &data));
                    let (bytes, fetches) = read_through(&cache, &current, &data, MIB..SIZE);
                    assert!(fetches.is_empty() && bytes == data[MIB as usize..]);
                }
            }
            cache.check_at_rest().unwrap();
        });
    }

    fn batch(logged: bool) {
        const SIZE: u64 = 2 * MIB;
        let data = Arc::new(file_bytes(SIZE));
        TestSchedule::iterations(200, move || {
            let (cache, policy) = TruncationFixture::new(4).open_with_optional_log(logged);
            let gone = cache.resolve(b"gone", Some("v1"), SIZE).unwrap();
            let kept = cache.resolve(b"kept", Some("v1"), SIZE).unwrap();
            policy.set_admit(Admit::Memory);
            for file in [&gone, &kept] {
                read_through(&cache, file, &data, 0..MIB);
            }
            let victims = policy.pick_memory_victims(2);
            assert_eq!(victims.len(), 2);
            let landed = [gone, kept].map(|file| {
                let index = 1;
                let mut pages = ReadOutput::new_zeroed_padding(0..MIB).unwrap();
                let start = index as usize * MIB as usize;
                pages.copy_in(0, &data[start..start + MIB as usize]);
                let landed = disk_writer::LandedBlock::new(key(&file, index), pages, None).unwrap();
                disk_writer::PendingWrite::Landed(landed)
            });

            Self::run(
                &cache,
                [
                    Box::new(move |cache| {
                        let batch = victims
                            .into_iter()
                            .zip([gone, kept])
                            .map(|(victim, file)| {
                                disk_writer::PendingWrite::Victim(
                                    cache
                                        .tiers
                                        .memory_placement()
                                        .victim(victim.chunk(), key(&file, 0)),
                                )
                            })
                            .chain(landed)
                            .collect();
                        block_on(cache.tiers.write_disk_batch(batch));
                    }),
                    Box::new(|cache| cache.forget_path(b"gone", PathRetirement::All)),
                ],
            );

            let files = &cache.tiers.disk().files;
            assert_eq!(files.free_chunk_count(), 2);
            for index in 0..2 {
                assert_eq!(location(&cache, &gone, index), None);
                disk_chunk(&cache, &kept, index);
            }
            if logged {
                files.flush_log();
                let base = files.replay_log().unwrap();
                let versions: Vec<_> = base.versions().iter().map(|v| v.version()).collect();
                assert_eq!(versions, [kept.version()]);
            }
            policy.set_disk_hit(DiskHit::Stay);
            let (bytes, fetches) = read_through(&cache, &kept, &data, 0..SIZE);
            assert!(fetches.is_empty() && bytes == **data);
            cache.check_at_rest().unwrap();
        });
    }
}

#[test]
fn hinted_reads_race_fifo_eviction_and_compaction() {
    CacheRace::hinted(true, false);
}

#[test]
fn hinted_reads_race_retirement_and_compaction() {
    CacheRace::hinted(true, true);
}

#[test]
fn hinted_reads_race_unlogged_retirement() {
    CacheRace::hinted(false, true);
}

#[test]
fn mixed_batch_races_logged_retirement() {
    CacheRace::batch(true);
}

#[test]
fn mixed_batch_races_unlogged_retirement() {
    CacheRace::batch(false);
}

#[test]
fn promotion_races_fifo_eviction_without_leaving_a_logged_copy() {
    TestSchedule::iterations(200, || {
        let mut fixture = TruncationFixture::new(3);
        fixture.max_paths = Some(NonZeroUsize::MIN);
        let (cache, policy) = fixture.open_with_optional_log(true);
        let promoted = cache.resolve(b"promoted", Some("v1"), 64).unwrap();
        read_through(&cache, &promoted, &[1; 64], 0..64);
        disk_chunk(&cache, &promoted, 0);
        policy.set_disk_hit(DiskHit::Promote);
        policy.set_admit(Admit::Memory);

        CacheRace::run(
            &cache,
            [
                Box::new(move |cache| {
                    let hit = read_through(cache, &promoted, &[1; 64], 0..64);
                    assert_eq!(hit, (vec![1; 64], vec![]));
                }),
                Box::new(|cache| {
                    // One block leaves room for the promoted block in memory. Two evict it.
                    let blocks = shuttle::rand::thread_rng().gen_range(1..=2);
                    for path in [b"b", b"c"].into_iter().take(blocks) {
                        let file = cache.resolve(path, Some("v1"), 64).unwrap();
                        let data = [path[0]; 64];
                        assert_eq!(read_through(cache, &file, &data, 0..64).0, data);
                    }
                }),
            ],
        );
        cache.check_at_rest().unwrap();

        let id = promoted.version().id();
        let on_disk = matches!(location(&cache, &promoted, 0), Some(Location::Disk(_)));
        let files = &cache.tiers.disk().files;
        files.flush_log();
        let base = files.replay_log().unwrap();
        let logged = base.versions().iter().any(|v| v.version().id() == id);
        assert_eq!(logged, on_disk, "the log names exactly the blocks on disk");
        drop(cache);

        let (warm, _) = fixture.open_with_optional_log(true);
        let promoted = warm.resolve(b"promoted", Some("v1"), 64).unwrap();
        let (bytes, fetches) = read_through(&warm, &promoted, &[1; 64], 0..64);
        assert_eq!((bytes, fetches.is_empty()), (vec![1; 64], on_disk));
        warm.check_at_rest().unwrap();
    });
}
