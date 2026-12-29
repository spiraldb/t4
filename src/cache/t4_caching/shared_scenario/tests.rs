//! Fixed scripts for the PR suite, each a shape a past bug took; the fuzz target writes others.

use super::*;
use SharedOperation::*;

const MIB: u64 = crate::cache::BLOCK_SIZE_U64;

fn whole(file: usize) -> ScenarioRead {
    ScenarioRead::new(file, None)
}

#[test]
fn only_a_store_observation_can_retire_a_sealed_version_on_read() {
    for process in [0, 1] {
        crate::io::test_schedule::TestSchedule::once(move || {
            let settings = SharedSettings::new(2).on_disk();
            let mut run = ScenarioRun::start(&settings);
            let write = |size| WriteBehind {
                file: 0,
                size: Some(size),
            };
            let read = |process| Read {
                process,
                read: whole(0),
            };
            run.apply(1, &write(64));
            run.apply(2, &read(0));
            run.apply(3, &Shutdown { process: 0 });
            run.apply(4, &write(128));
            // The owner can still serve its warm copy. The client must consult the store.
            run.apply(5, &read(process));
            assert_eq!(run.retirement_after_shutdown(0), process == 1);
            assert_eq!(run.witnessed(process, 0), if process == 1 { 4 } else { 1 });
            run.finish(6);
        });
    }
}

#[test]
fn spawned_read_can_retire_a_version_across_owner_shutdown() {
    for shutdown in [
        Shutdown { process: 0 },
        CancelShutdown {
            process: 0,
            polls: 1,
        },
        Spawn {
            process: 0,
            action: SpawnAction::Shutdown,
        },
    ] {
        crate::io::test_schedule::TestSchedule::once(move || {
            let settings = SharedSettings::new(2).on_disk();
            let mut run = ScenarioRun::start(&settings);
            let write = |size| WriteBehind {
                file: 0,
                size: Some(size),
            };
            run.apply(1, &write(64));
            run.apply(
                2,
                &Read {
                    process: 0,
                    read: whole(0),
                },
            );
            run.apply(3, &write(128));
            run.apply(
                4,
                &Spawn {
                    process: 1,
                    action: SpawnAction::Read(whole(0)),
                },
            );
            run.apply(5, &shutdown);
            run.apply(6, &Join);
            assert!(run.retirement_after_shutdown(0));
            assert_eq!(run.witnessed(1, 0), 3);
            run.finish(7);
        });
    }
}

#[test]
fn reconnect_flush_and_dropped_spawn_retire_sealed_versions_after_owner_shutdown() {
    crate::io::test_schedule::TestSchedule::once(|| {
        // Reconnecting `Spawn` whose client drops before `Join`.
        let settings = SharedSettings::new(2).on_disk();
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &Drop { process: 0 });
        run.apply(2, &Restart { process: 0 });
        run.apply(
            3,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(
            4,
            &Read {
                process: 0,
                read: whole(0),
            },
        );
        run.apply(5, &Shutdown { process: 0 });
        run.apply(
            6,
            &Spawn {
                process: 1,
                action: SpawnAction::Write {
                    file: 0,
                    size: Some(128),
                },
            },
        );
        run.apply(7, &Drop { process: 1 });
        run.apply(8, &Join);
        assert!(run.retirement_after_shutdown(0));
        run.finish(9);

        // Warm `GiveUp` replaying a pre-existing client outbox retirement on reconnect.
        let settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(
            2,
            &WriteBehind {
                file: 1,
                size: Some(64),
            },
        );
        run.apply(
            3,
            &Read {
                process: 1,
                read: whole(0),
            },
        );
        run.apply(4, &Drop { process: 0 });
        run.apply(5, &Restart { process: 0 });
        run.apply(
            6,
            &Read {
                process: 0,
                read: whole(1),
            },
        );
        run.apply(
            7,
            &ForgetUnsynced {
                process: 1,
                file: 1,
                all: false,
            },
        );
        run.apply(8, &Shutdown { process: 0 });
        run.apply(
            9,
            &GiveUp {
                process: 1,
                read: whole(0),
                polls: 1,
            },
        );
        assert!(run.retirement_after_shutdown(0));
        run.finish(10);
    });
}

#[test]
fn client_refetches_a_failed_owner_disk_read() {
    crate::io::test_schedule::TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
        let mut run = ScenarioRun::start(&settings);
        let read = Read {
            process: 1,
            read: whole(0),
        };
        let write = WriteBehind {
            file: 0,
            size: Some(4096),
        };
        run.apply(1, &write);
        run.apply(2, &read);
        // Only a GET can reveal the new bytes. The disk still holds the first version.
        run.apply(3, &write);
        run.apply(4, &read);
        assert_eq!(run.witnessed(1, 0), 1);
        run.apply(5, &DiskFault(SharedDiskFault::Read));
        run.apply(6, &read);
        assert_eq!(run.witnessed(1, 0), 3);
        run.finish(7);
    });
}

#[test]
fn disk_admission_recovers_after_low_space_and_a_failed_write() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
        let mut run = ScenarioRun::start(&settings);
        let read = Read {
            process: 1,
            read: whole(0),
        };
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(4096),
            },
        );
        run.apply(2, &DiskFault(SharedDiskFault::LowSpace));
        run.apply(3, &read);
        run.apply(4, &read);
        assert_eq!(run.fetched_blocks(), 2);
        run.apply(5, &DiskFault(SharedDiskFault::RestoreSpace));
        run.apply(6, &DiskFault(SharedDiskFault::Write));
        run.apply(7, &read);
        run.apply(8, &read);
        run.apply(9, &read);
        assert_eq!(run.fetched_blocks(), 4);
        run.apply(10, &Shutdown { process: 0 });
        run.apply(11, &RebootHost);
        run.apply(12, &read);
        assert_eq!(run.fetched_blocks(), 5);
        // A second file can reuse the first extent below the reserve.
        run.apply(13, &DiskFault(SharedDiskFault::LowSpace));
        run.apply(
            14,
            &WriteBehind {
                file: 1,
                size: Some(4096),
            },
        );
        let other = Read {
            process: 1,
            read: whole(1),
        };
        run.apply(15, &other);
        run.apply(16, &other);
        assert_eq!(run.fetched_blocks(), 6);
        run.finish(17);
    });
}

#[test]
fn reboot_discards_a_block_that_survives_a_same_boot_restart() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
        let mut run = ScenarioRun::start(&settings);
        let read = Read {
            process: 1,
            read: whole(0),
        };
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(4096),
            },
        );
        run.apply(2, &read);
        run.apply(3, &Shutdown { process: 0 });
        run.apply(4, &MoveFiles { files: vec![0] });
        run.apply(5, &read);
        assert_eq!(run.fetched_blocks(), 1);
        run.apply(6, &RebootHost);
        run.apply(7, &read);
        assert_eq!(run.fetched_blocks(), 2);
        run.finish(8);
    });
}

#[test]
fn failed_log_rebase_preserves_warm_log_on_the_same_boot() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
        let mut run = ScenarioRun::start(&settings);
        let write = WriteBehind {
            file: 0,
            size: Some(4096),
        };
        let read = Read {
            process: 1,
            read: whole(0),
        };
        let restart = MoveFiles { files: vec![0] };
        run.apply(1, &write);
        run.apply(2, &read);
        run.apply(3, &restart);
        run.apply(4, &read);
        assert_eq!(run.fetched_blocks(), 1);
        // The temporary log write fails before the rename or owner stamp changes.
        run.apply(5, &Drop { process: 1 });
        run.apply(6, &Drop { process: 0 });
        run.fail_rebase();
        run.apply(7, &restart);
        run.apply(8, &read);
        assert_eq!(run.fetched_blocks(), 1);
        run.finish(9);
    });
}

#[test]
fn failed_append_then_handoff_and_reboot() {
    use crate::io::test_schedule::TestSchedule;

    for count in 1..=101_u32 {
        arbtest::arbtest(|u| {
            let schedule = u.arbitrary()?;
            let file = u.choose_index(Model::FILES)?;
            let size = u.int_in_range(1..=8192)?;
            let settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
            let client_read = || Read {
                process: 1,
                read: whole(file),
            };
            let operations = [
                WriteBehind {
                    file,
                    size: Some(size),
                },
                client_read(),
                DiskFault(SharedDiskFault::Log),
                Shutdown { process: 0 },
                Drop { process: 0 },
                Tick,
                client_read(),
                Write {
                    process: 1,
                    file,
                    size: Some(size + 1),
                },
                client_read(),
                RebootHost,
                ReadListed {
                    process: 1,
                    file,
                    stale: true,
                    range: 0..size,
                },
                client_read(),
            ];
            let exercise = move || {
                let mut run = ScenarioRun::start(&settings);
                for (i, op) in operations.iter().enumerate() {
                    run.apply(i + 1, op);
                    if matches!(op, Shutdown { .. }) {
                        assert!(run.append_failed());
                        run.assert_log_closed(0);
                    }
                    if matches!(op, Write { .. }) {
                        // The remaining client took ownership and installed a fresh log.
                        assert!(!run.append_failed());
                    }
                }
                run.finish(operations.len() + 1);
            };
            TestSchedule::check_with_default_seeds(&[schedule], 1, exercise.clone());
            TestSchedule::iterations(1, exercise);
            Ok(())
        })
        .seed(u64::from(count.wrapping_mul(0x517c_c1b7)) << 32 | 128)
        .run();
    }
}

#[test]
fn on_disk_working_set_above_disk_tier_evicts_below_combined_capacity() {
    // Disk-only admission stores zero blocks in RAM, so 3 blocks on a (4 RAM, 2 disk) cache must
    // evict and refetch even though 3 <= 4 + 2.
    SharedScenario::new(
        SharedSettings::new(2).with_tiers(4, 2).on_disk(),
        vec![
            WriteBehind {
                file: 0,
                size: Some(3 * MIB),
            },
            Read {
                process: 0,
                read: whole(0),
            },
            Read {
                process: 1,
                read: whole(0),
            },
        ],
    )
    .check();
}

fn bounded(file: usize, range: std::ops::Range<u64>) -> ScenarioRead {
    ScenarioRead::new(file, Some(GetRange::Bounded(range)))
}

/// Room for every block: each count of fetches the script can't explain fails.
fn roomy(processes: usize, network_blocks: u64) -> SharedSettings {
    SharedSettings::new(processes)
        .with_tiers(16, 4)
        .with_network_blocks(network_blocks)
}

/// The owner going hands one client's claim to another's waiting read, which must not fetch
/// for an owner that can't take it, then fetch again from its store (57bf283).
#[test]
fn a_claim_waited_on_as_the_owner_goes_is_fetched_once_more_at_most() {
    SharedScenario::new(
        roomy(3, 4),
        vec![
            WriteBehind {
                file: 0,
                size: Some(MIB),
            },
            HoldGets { process: 1 },
            Spawn {
                process: 1,
                action: SpawnAction::Read(whole(0)),
            },
            Settle,
            Spawn {
                process: 2,
                action: SpawnAction::Read(whole(0)),
            },
            Settle,
            Drop { process: 0 },
            Join,
            Tick,
            Read {
                process: 1,
                read: whole(0),
            },
            Read {
                process: 2,
                read: whole(0),
            },
        ],
    )
    .check();
}

/// A client's GETs under its killed owner still wait as it comes to own the cache, which gives
/// another file the id the owner gave theirs (a1c1f69).
#[test]
fn a_get_waiting_as_its_owner_goes_takes_no_bytes_of_the_next_caches_files() {
    SharedScenario::new(
        roomy(2, 2),
        vec![
            WriteBehind {
                file: 1,
                size: Some(3 * MIB),
            },
            WriteBehind {
                file: 2,
                size: Some(3 * MIB),
            },
            HoldGets { process: 1 },
            Spawn {
                process: 1,
                action: SpawnAction::Read(bounded(1, 0..2 * MIB)),
            },
            Settle,
            Spawn {
                process: 1,
                action: SpawnAction::Read(bounded(1, 2 * MIB..3 * MIB)),
            },
            Settle,
            Kill { process: 0 },
            Settle,
            Spawn {
                process: 1,
                action: SpawnAction::Read(bounded(2, MIB..2 * MIB)),
            },
            Settle,
            Join,
        ],
    )
    .check();
}

#[test]
fn a_client_dropped_mid_read_leaves_its_claims_to_others() {
    SharedScenario::new(
        roomy(3, 4),
        vec![
            WriteBehind {
                file: 0,
                size: Some(2 * MIB + 5),
            },
            HoldGets { process: 1 },
            DropMidRead {
                process: 1,
                read: whole(0),
                polls: 3,
            },
            Spawn {
                process: 2,
                action: SpawnAction::Read(bounded(0, 4096..MIB + 1)),
            },
            Read {
                process: 0,
                read: whole(0),
            },
            HoldGets { process: 2 },
            Spawn {
                process: 2,
                action: SpawnAction::Read(bounded(0, 2 * MIB..2 * MIB + 5)),
            },
            Settle,
            ReleaseGets,
            Join,
            Restart { process: 1 },
            ReadAtOnce {
                process: 1,
                reads: vec![whole(0), bounded(0, MIB..2 * MIB)],
            },
        ],
    )
    .check();
}

/// Small tiers, every block to disk: the owner serves its clients from disk, and its disk tier
/// goes to the next owner.
#[test]
fn owners_come_and_go_over_a_disk_tier_while_files_change() {
    SharedScenario::new(
        SharedSettings::new(3)
            .with_tiers(2, 3)
            .with_network_blocks(2)
            .on_disk(),
        vec![
            WriteBehind {
                file: 0,
                size: Some(2 * MIB),
            },
            WriteBehind {
                file: 1,
                size: Some(MIB + 7),
            },
            Read {
                process: 0,
                read: whole(0),
            },
            Spawn {
                process: 1,
                action: SpawnAction::Read(whole(0)),
            },
            Spawn {
                process: 2,
                action: SpawnAction::Read(whole(1)),
            },
            WriteBehind {
                file: 0,
                size: Some(MIB),
            },
            Restart { process: 0 },
            Join,
            Tick,
            ReadAtOnce {
                process: 2,
                reads: vec![whole(0), whole(1), bounded(0, 10..MIB)],
            },
            GiveUp {
                process: 1,
                read: ScenarioRead::new(1, Some(GetRange::Suffix(5))),
                polls: 2,
            },
            WriteBehind {
                file: 1,
                size: None,
            },
            Read {
                process: 1,
                read: whole(1),
            },
        ],
    )
    .check();
}

/// A shutdown wakes no thread reading its own end, as on macOS: a client's drop waits on its
/// reader, which the end of its session wakes, and an owner's on its sessions, which look again
/// a second later (059f38c).
#[test]
fn a_shutdown_whose_wakeup_is_lost_hangs_no_process() {
    SharedScenario::new(
        roomy(3, 4).losing_wakeups(),
        vec![
            WriteBehind {
                file: 0,
                size: Some(MIB),
            },
            Read {
                process: 1,
                read: whole(0),
            },
            Settle,
            Drop { process: 1 },
            Spawn {
                process: 2,
                action: SpawnAction::Read(whole(0)),
            },
            Drop { process: 0 },
            Join,
            Restart { process: 1 },
            Read {
                process: 1,
                read: whole(0),
            },
            Drop { process: 2 },
        ],
    )
    .check();
}

/// A block bound for disk waits in memory till written. With one memory chunk, a GET's first
/// block takes it and its second finds no room, so goes uncached and is fetched again; with two,
/// both go to disk and the second read fetches nothing (fuzz run 44102816849, 17 Nov 2026).
#[test]
fn a_gets_blocks_bound_for_disk_wait_in_memory() {
    for memory_blocks in [1, 2] {
        SharedScenario::new(
            SharedSettings::new(2)
                .with_tiers(memory_blocks, 2)
                .on_disk(),
            vec![
                WriteBehind {
                    file: 0,
                    size: Some(2 * MIB),
                },
                Read {
                    process: 0,
                    read: whole(0),
                },
                Read {
                    process: 0,
                    read: whole(0),
                },
            ],
        )
        .check();
    }
}

/// A read given up leaves its write to disk in flight, holding its chunk till done. With one
/// chunk, the reads at once find no room, so each runs to its end without waiting and fetches
/// the block; with two, they share one GET (fuzz run 43946954212, 16 Nov 2026).
#[test]
fn a_read_given_up_holds_a_disk_chunk_while_its_write_goes_on() {
    for disk_blocks in [1, 2] {
        SharedScenario::new(
            SharedSettings::new(2).with_tiers(1, disk_blocks).on_disk(),
            vec![
                WriteBehind {
                    file: 1,
                    size: Some(256),
                },
                // A read in flight till the end, so that no step waits for the processes to
                // settle, and the given-up write may outlast the reads.
                Spawn {
                    process: 1,
                    action: SpawnAction::Read(whole(0)),
                },
                GiveUp {
                    process: 0,
                    read: whole(1),
                    polls: 1,
                },
                ReadAtOnce {
                    process: 0,
                    reads: vec![whole(1), whole(1), whole(1)],
                },
            ],
        )
        .check();
    }
}

/// Moved off a cache file and back in one boot, the group finds its first file's log naming
/// chunks another build wrote since: the check after each step reads them (the stale log of #56).
#[test]
fn a_group_moved_off_a_cache_file_and_back_keeps_none_of_its_chunks() {
    SharedScenario::new(
        SharedSettings::new(2).with_tiers(4, 2).on_disk(),
        vec![
            WriteBehind {
                file: 0,
                size: Some(4 * MIB),
            },
            WriteBehind {
                file: 1,
                size: Some(4 * MIB),
            },
            MoveFiles { files: vec![0, 1] },
            Read {
                process: 0,
                read: whole(0),
            },
            MoveFiles { files: vec![1] },
            Read {
                process: 0,
                read: whole(1),
            },
            MoveFiles { files: vec![0, 1] },
            Read {
                process: 1,
                read: whole(0),
            },
        ],
    )
    .check();
}

/// Two whole files fill a disk batch of 16 blocks; its owner killed, the client that takes over
/// replays a log that names each chunk only once its block is written.
#[test]
fn a_full_disk_batch_under_a_killed_owner_names_only_its_written_chunks() {
    SharedScenario::new(
        SharedSettings::new(2).with_tiers(16, 64).on_disk(),
        vec![
            WriteBehind {
                file: 0,
                size: Some(8 * MIB),
            },
            WriteBehind {
                file: 1,
                size: Some(8 * MIB),
            },
            Spawn {
                process: 1,
                action: SpawnAction::Read(whole(0)),
            },
            Read {
                process: 1,
                read: whole(1),
            },
            Kill { process: 0 },
            Join,
            Read {
                process: 1,
                read: whole(0),
            },
        ],
    )
    .check();
}

/// A read on a thread of its own, its GETs held, keeps its owner and the owner's files: the group
/// moved to files that share one waits for it rather than finding that file owned.
#[test]
fn a_group_moves_files_once_its_reads_on_threads_are_answered() {
    SharedScenario::new(
        roomy(2, 2),
        vec![
            WriteBehind {
                file: 0,
                size: Some(MIB),
            },
            HoldGets { process: 0 },
            Spawn {
                process: 0,
                action: SpawnAction::Read(whole(0)),
            },
            Settle,
            MoveFiles { files: vec![1, 0] },
            Read {
                process: 1,
                read: whole(0),
            },
        ],
    )
    .check();
}

#[test]
fn witnessed_version_watermark_forbids_stale_regression_on_subsequent_reads() {
    let mut model = Model::default();
    let v1 = model.write(0, 1, Some(64)).unwrap();
    let v2 = model.write(0, 3, Some(128)).unwrap();
    let ans_v1 = Answer::Bytes {
        size: v1.content().size(),
        range: 0..64,
        bytes: v1.bytes().clone(),
        e_tag: Some("e1".into()),
    };
    let ans_v2 = Answer::Bytes {
        size: v2.content().size(),
        range: 0..128,
        bytes: v2.bytes().clone(),
        e_tag: Some("e2".into()),
    };

    // Before witnessing v2 (`witnessed = 1`), both v1 and v2 are allowed.
    assert!(model.allows(0, 0, 1, 4, None, &ans_v1, Some(v1.step())));
    assert!(model.allows(0, 0, 1, 4, None, &ans_v2, Some(v2.step())));

    // Once the process completes a read observing v2 (`witnessed = 3`), a subsequent read
    // started strictly later (`started = 4`) must NOT regress to v1 (`step 1 < 3`).
    assert_eq!(
        model.witnessed_step(0, 0, 1, 4, None, &ans_v2, Some(v2.step())),
        Some(3)
    );
    assert!(!model.allows(0, 0, 3, 4, None, &ans_v1, Some(v1.step())));
    assert!(model.allows(0, 0, 3, 4, None, &ans_v2, Some(v2.step())));

    // External delete at step 5 witnessed via NotFound at step 6 advances watermark to 5,
    // forbidding v2 (`step 3 < 5`) even after v3 is written at step 7.
    let _ = model.write(0, 5, None);
    assert_eq!(
        model.witnessed_step(0, 0, 3, 6, None, &Answer::NotFound, None),
        Some(5)
    );
    let v3 = model.write(0, 7, Some(96)).unwrap();
    let ans_v3 = Answer::Bytes {
        size: v3.content().size(),
        range: 0..96,
        bytes: v3.bytes().clone(),
        e_tag: Some("e3".into()),
    };
    assert!(!model.allows(0, 0, 5, 8, None, &ans_v2, Some(v2.step())));
    assert!(model.allows(0, 0, 5, 8, None, &ans_v3, Some(v3.step())));
}

/// A 2 MiB shared region cannot stage 3–6 MiB multi-block outputs or fetches, forcing clients onto
/// backpressured 1 MiB inline `ClientFrame::Land` chunks (`CR-D-44`), owner heap-output / remote
/// fallback under `GiveUp` cancellations, and clean span accounting across owner takeover.
#[test]
fn a_small_shared_region_overflows_to_backpressured_inline_lands_and_owner_takeover() {
    // 1. Roomy tiers verify that multi-block reads overflowing the 2 MiB region still land and
    //    commit through chunked 1 MiB inline `ClientFrame::Land` frames with zero redundant GETs.
    let settings = roomy(3, 2).with_region_bytes(2 * MIB).congested_ipc();
    SharedScenario::new(
        settings,
        vec![
            WriteBehind {
                file: 0,
                size: Some(4 * MIB + 37),
            },
            WriteBehind {
                file: 1,
                size: Some(5 * MIB + 4096),
            },
            ReadAtOnce {
                process: 1,
                reads: vec![bounded(0, 0..4 * MIB + 37), bounded(1, MIB..5 * MIB + 4096)],
            },
            ReadAtOnce {
                process: 2,
                reads: vec![whole(0), bounded(1, MIB..5 * MIB + 4096)],
            },
        ],
    )
    .check();

    // 2. Concurrent 3–6 MiB reads + region-fitting reads + `GiveUp` cancellations + owner takeover
    //    repeatedly overflow the 2 MiB region and exceed the 32 MiB owner heap-output cap so
    //    backpressured `Land` streams, cancelled spans, and remote fallback reads interleave.
    SharedScenario::new(
        SharedSettings::new(3)
            .with_tiers(4, 8)
            .with_network_blocks(2)
            .on_disk()
            .with_region_bytes(2 * MIB),
        vec![
            WriteBehind {
                file: 0,
                size: Some(6 * MIB),
            },
            WriteBehind {
                file: 1,
                size: Some(5 * MIB + 19),
            },
            WriteBehind {
                file: 2,
                size: Some(3 * MIB + 4096),
            },
            Spawn {
                process: 1,
                action: SpawnAction::Read(bounded(2, 0..MIB + 4096)),
            },
            GiveUp {
                process: 1,
                read: whole(0),
                polls: 2,
            },
            ReadAtOnce {
                process: 1,
                reads: vec![
                    whole(0),
                    whole(0),
                    whole(1),
                    whole(1),
                    bounded(0, 0..6 * MIB),
                    bounded(1, 0..5 * MIB + 19),
                    whole(2),
                ],
            },
            GiveUp {
                process: 2,
                read: bounded(1, MIB..4 * MIB),
                polls: 3,
            },
            Spawn {
                process: 2,
                action: SpawnAction::Read(whole(0)),
            },
            Kill { process: 0 },
            Join,
            Tick,
            ReadAtOnce {
                process: 2,
                reads: vec![whole(0), whole(1), whole(2)],
            },
        ],
    )
    .check();
}

/// Sub-header / mid-frame byte fragmentation paired with yield-then-drain bursts coalesces
/// `GiveUp`'s `EndRead` directly ahead of pipelined `ReadAtOnce` `StartRead` frames (`CR-D-45`).
#[test]
fn coalesced_and_fragmented_frames_pipeline_end_read_into_start_read() {
    SharedScenario::new(
        roomy(3, 3).with_region_bytes(2 * MIB).coalescing_frames(),
        vec![
            WriteBehind {
                file: 0,
                size: Some(3 * MIB + 13),
            },
            WriteBehind {
                file: 1,
                size: Some(MIB + 512),
            },
            WriteBehind {
                file: 2,
                size: Some(4 * MIB),
            },
            // Keep a spawned read held on process 2 so intermediate steps on process 1 execute
            // back-to-back without settling between `GiveUp` (`EndRead`) and `ReadAtOnce` (`StartRead`).
            HoldGets { process: 2 },
            Spawn {
                process: 2,
                action: SpawnAction::Read(whole(1)),
            },
            GiveUp {
                process: 1,
                read: whole(0),
                polls: 1,
            },
            GiveUp {
                process: 1,
                read: bounded(1, 0..MIB),
                polls: 2,
            },
            ReadAtOnce {
                process: 1,
                reads: vec![whole(0), whole(1), bounded(2, MIB..4 * MIB)],
            },
            GiveUp {
                process: 1,
                read: whole(2),
                polls: 2,
            },
            ReadAtOnce {
                process: 1,
                reads: vec![whole(2), bounded(0, 4096..2 * MIB)],
            },
            Join,
            ReadAtOnce {
                process: 2,
                reads: vec![whole(0), whole(1), whole(2)],
            },
        ],
    )
    .check();
}

#[test]
fn tiny_path_tables_survive_pipelined_reads_and_takeover() {
    for limit in 1..=2 {
        let mut operations: Vec<_> = (0..Model::FILES)
            .map(|file| Write {
                process: file % 2,
                file,
                size: Some(64),
            })
            .collect();
        operations.extend([
            ReadAtOnce {
                process: 1,
                reads: (0..Model::FILES).map(whole).collect(),
            },
            Forget {
                process: 1,
                file: 3,
            },
            Read {
                process: 0,
                read: whole(0),
            },
            Drop { process: 0 },
            Settle,
            Tick,
            Read {
                process: 1,
                read: whole(3),
            },
            Restart { process: 0 },
            Write {
                process: 0,
                file: 3,
                size: Some(97),
            },
            ReadAtOnce {
                process: 0,
                reads: vec![whole(3), whole(2), whole(0)],
            },
            Read {
                process: 1,
                read: whole(1),
            },
        ]);
        let scenario = SharedScenario::new(
            roomy(2, 4)
                .with_max_tracked_paths(limit)
                .coalescing_frames(),
            operations,
        );
        crate::io::test_schedule::TestSchedule::check_with_default_seeds(
            &[0x0404_0000 + limit as u64],
            1,
            move || scenario.play(),
        );
    }
}

#[test]
fn arbtest_shared_schedules() {
    let check = |seed| {
        arbtest::arbtest(|u| {
            let schedule = u.arbitrary()?;
            let scenario = SharedScenario::compact(u)?;
            crate::io::test_schedule::TestSchedule::check_with_default_seeds(
                &[schedule],
                1,
                move || scenario.play(),
            );
            Ok(())
        })
        .seed(seed)
        .run();
    };
    // A GET observed a put before the writer recorded its ETag.
    check(0x0459_bd54_0000_0080);
    // Keep the seed sequence independent of machine speed. The low word sets the input size.
    for count in 1..=110_u32 {
        check(u64::from(count.wrapping_mul(0x9e37_79b9)) << 32 | 128);
    }
}

#[test]
fn client_forget_path_retires_the_size_before_another_client_queries_it() {
    use crate::io::test_schedule::TestSchedule;

    // The original decode of 0x298f_d519_0000_0080 before the disk fault operations.
    let settings = SharedSettings::new(4)
        .with_tiers(16, 64)
        .with_network_blocks(4)
        .with_region_bytes(2 * MIB)
        .coalescing_frames()
        .congested_ipc()
        .with_custom_reads();
    let suffix = |len| ScenarioRead::new(0, Some(GetRange::Suffix(len)));
    let scenario = SharedScenario::new(
        settings,
        vec![
            WriteBehind {
                file: 0,
                size: Some(3_831_000),
            },
            WriteBehind {
                file: 1,
                size: Some(1_914_952),
            },
            WriteBehind {
                file: 2,
                size: Some(866_507),
            },
            WriteBehind {
                file: 3,
                size: Some(2_093_174),
            },
            Write {
                process: 3,
                file: 0,
                size: Some(4_964_809),
            },
            Write {
                process: 3,
                file: 2,
                size: Some(8_380_981),
            },
            GiveUp {
                process: 0,
                read: suffix(8 * MIB),
                polls: 2,
            },
            List {
                process: 3,
                delimiter: true,
            },
            Join,
            Read {
                process: 0,
                read: suffix(218_686),
            },
            Read {
                process: 1,
                read: whole(1),
            },
            GiveUp {
                process: 2,
                read: bounded(1, 8_389_222..10_480_480),
                polls: 3,
            },
            // This overwrite sends ForgetPath for the size that process 1 cached.
            Write {
                process: 3,
                file: 1,
                size: Some(3_140_019),
            },
            Restart { process: 2 },
            Forget {
                process: 3,
                file: 2,
            },
            Join,
            WriteBehind {
                file: 0,
                size: Some(7_341_911),
            },
            ForgetUnsynced {
                process: 3,
                file: 0,
                all: false,
            },
            Spawn {
                process: 2,
                action: SpawnAction::KnownSize { file: 1 },
            },
            Read {
                process: 2,
                read: whole(0),
            },
        ],
    );
    let random = scenario.clone();
    TestSchedule::fuzzed(0xb54a_1a26_b6bf_0d6f, move || random.play());
    TestSchedule::once(move || scenario.play());
}

#[test]
fn list_eviction_can_exclude_the_last_path_from_retirement() {
    // Minimized from 0x6734_71c4_0000_0080. File 2 evicts a new LIST entry.
    // The observation fence then rejects file 3 even without concurrent reads.
    crate::io::test_schedule::TestSchedule::fuzzed(0xfec6_ff1a, || {
        let settings = SharedSettings::new(2).with_max_tracked_paths(2);
        let mut run = ScenarioRun::start(&settings);
        let mut step = 1;
        for file in 0..Model::FILES {
            run.apply(
                step,
                &WriteBehind {
                    file,
                    size: Some(64),
                },
            );
            step += 1;
        }
        run.apply(
            step,
            &Read {
                process: 1,
                read: whole(3),
            },
        );
        step += 1;
        run.apply(
            step,
            &WriteBehind {
                file: 3,
                size: Some(96),
            },
        );
        step += 1;
        run.apply(
            step,
            &List {
                process: 1,
                delimiter: false,
            },
        );
        step += 1;
        assert_eq!(run.known_size(0, 3), Some(64));
        run.apply(
            step,
            &KnownSize {
                process: 0,
                file: 3,
            },
        );
        step += 1;
        run.apply(
            step,
            &Forget {
                process: 1,
                file: 3,
            },
        );
        step += 1;
        assert_eq!(run.known_size(0, 3), None);
        run.apply(
            step,
            &KnownSize {
                process: 0,
                file: 3,
            },
        );
        run.finish(step + 1);
    });
}

#[test]
fn list_retires_kept_entries_under_bounded_tracked_paths() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_max_tracked_paths(3);
        let mut run = ScenarioRun::start(&settings);
        let mut step = 1;
        for file in 0..Model::FILES {
            run.apply(
                step,
                &WriteBehind {
                    file,
                    size: Some(64),
                },
            );
            step += 1;
        }
        run.apply(
            step,
            &Read {
                process: 1,
                read: whole(3),
            },
        );
        step += 1;
        assert_eq!(run.known_size(0, 3), Some(64));
        run.apply(
            step,
            &WriteBehind {
                file: 3,
                size: Some(96),
            },
        );
        step += 1;
        run.apply(
            step,
            &List {
                process: 1,
                delimiter: false,
            },
        );
        step += 1;
        assert_eq!(run.known_size(0, 3), None);
        run.finish(step);
    });
}

#[test]
fn arbtest_pinned_shared_scenarios() {
    for seed in [
        // A client takes ownership inside shutdown before a peer retires a disk version.
        0x856d_f655_0000_0080,
        // A spawned shutdown closes the client before a second shutdown and Join.
        0xbf36_17b6_0000_0080,
        // A spawned forget races a host reboot.
        0xc610_0c70_0000_0080,
        // A read publishes a retirement after the shutdown barrier on the same client.
        0x9e79_5942_0000_0080,
    ] {
        arbtest::arbtest(|u| {
            let schedule = u.arbitrary()?;
            let scenario = SharedScenario::decode(u, 42)?;
            crate::io::test_schedule::TestSchedule::check_with_default_seeds(
                &[schedule],
                1,
                move || scenario.play(),
            );
            Ok(())
        })
        .seed(seed)
        .run();
    }
}

#[test]
fn arbtest_general_shared_scenarios() {
    let run_seed = |seed: u64, pct: bool| {
        arbtest::arbtest(|u| {
            let schedule = u.arbitrary()?;
            let scenario: SharedScenario = u.arbitrary()?;
            if pct {
                crate::io::test_schedule::TestSchedule::iterations(1, move || scenario.play());
            } else {
                crate::io::test_schedule::TestSchedule::check_with_default_seeds(
                    &[schedule],
                    1,
                    move || scenario.play(),
                );
            }
            Ok(())
        })
        .seed(seed)
        .run();
    };
    // Mix `T4_SHUTTLE_SEED` into the high 32 bits only: `arbtest` reads the low 32 bits as the
    // entropy buffer size.
    let env_mix = std::env::var("T4_SHUTTLE_SEED").ok().map_or(0_u32, |raw| {
        let parsed = u64::from_str_radix(raw.trim().trim_start_matches("0x"), 16)
            .expect("T4_SHUTTLE_SEED must be hexadecimal");
        (parsed as u32) ^ ((parsed >> 32) as u32)
    });
    let count = std::env::var("T4_SHARED_SCENARIOS").map_or(32, |s| s.parse::<u32>().unwrap());
    for count in 1..=count {
        let seed = u64::from(count.wrapping_mul(0x85eb_ca6b) ^ env_mix) << 32 | 128;
        run_seed(seed, count <= 16);
    }
}

#[test]
fn three_processes_start_before_the_virtual_deadline() {
    // Regression for nightly shared_mode fuzzing: under `RandomScheduler` (`TestSchedule::fuzzed`),
    // seed 174 previously jumped virtual time by 10 s while `OwnerListener` was still runnable.
    for seed in (0..16).chain([174, 0x57bf_0283, 0x0dc8_2a31]) {
        let scenario = SharedScenario::new(
            roomy(3, 2),
            vec![
                WriteBehind {
                    file: 0,
                    size: Some(64),
                },
                Read {
                    process: 1,
                    read: whole(0),
                },
                Read {
                    process: 2,
                    read: whole(0),
                },
            ],
        );
        crate::io::test_schedule::TestSchedule::fuzzed(seed, move || scenario.play());
    }
}

#[test]
fn growth_requires_a_refresh_across_the_old_eof() {
    let mut model = Model::default();
    let old = model.write(0, 1, Some(4096)).unwrap();
    let new = model.write(0, 3, Some(8192)).unwrap();
    let answer = |version: &model::Version| Answer::Bytes {
        size: version.content().size(),
        range: 0..version.content().size(),
        bytes: version.bytes().clone(),
        e_tag: Some(format!("e{}", version.step())),
    };
    let mixed = Answer::Bytes {
        size: old.content().size(),
        range: 0..4096,
        bytes: new.bytes().slice(..4096),
        e_tag: Some(format!("e{}", new.step())),
    };
    let prefix = GetRange::Bounded(0..4096);
    assert!(!model.allows(0, 0, 1, 4, Some(&prefix), &mixed, Some(new.step())));
    let read = GetRange::Bounded(0..8192);
    assert!(!model.allows(0, 0, 1, 4, Some(&read), &answer(&old), None));
    assert!(model.allows(0, 0, 1, 4, Some(&read), &answer(&new), None));
    assert!(model.allows(0, 0, 1, 2, Some(&read), &answer(&old), None));
    assert!(model.allows(0, 0, 1, 4, Some(&prefix), &answer(&old), None));
    assert!(!model.allows(
        0,
        0,
        1,
        4,
        Some(&GetRange::Offset(4096)),
        &Answer::InvalidRange,
        None
    ));
}

#[test]
fn retirement_barriers_exclude_old_listed_bytes_on_other_processes() {
    use crate::io::test_schedule::TestSchedule;
    for (seed, barrier) in [
        List {
            process: 1,
            delimiter: false,
        },
        List {
            process: 1,
            delimiter: true,
        },
        Forget {
            process: 1,
            file: 0,
        },
        Shutdown { process: 1 },
        CancelMetadata {
            process: 1,
            file: 0,
        },
        Spawn {
            process: 1,
            action: SpawnAction::Shutdown,
        },
        CancelShutdown {
            process: 1,
            polls: 255,
        },
        KnownSize {
            process: 1,
            file: 0,
        },
        Write {
            process: 1,
            file: 0,
            size: Some(103),
        },
    ]
    .into_iter()
    .enumerate()
    {
        let settings = roomy(3, 2)
            .with_region_bytes(MIB)
            .congested_ipc()
            .write_through()
            .with_poll_lock_executor();
        let mut operations = vec![
            WriteBehind {
                file: 0,
                size: Some(67),
            },
            Read {
                process: 2,
                read: whole(0),
            },
            WriteBehind {
                file: 0,
                size: Some(95),
            },
        ];
        if matches!(
            barrier,
            Shutdown { .. } | KnownSize { .. } | Spawn { .. } | CancelShutdown { .. }
        ) {
            operations.push(ForgetUnsynced {
                process: 1,
                file: 0,
                all: true,
            });
        }
        operations.extend([
            barrier,
            Join,
            KnownSize {
                process: 2,
                file: 0,
            },
            ReadListed {
                process: 2,
                file: 0,
                stale: true,
                range: 0..64,
            },
            Read {
                process: 1,
                read: whole(0),
            },
            KnownSize {
                process: 1,
                file: 0,
            },
        ]);
        let scenario = SharedScenario::new(settings, operations);
        TestSchedule::fuzzed(seed as u64, move || scenario.play());
    }
}

#[test]
fn handoff_retries_listener_and_cancels_shutdown_during_handshake() {
    let settings = roomy(3, 2)
        .on_disk()
        .with_poll_lock_executor()
        .with_custom_reads()
        .with_in_flight_wait_timeout(Duration::from_millis(500));
    let scenario = SharedScenario::new(
        settings,
        vec![
            WriteBehind {
                file: 0,
                size: Some(256),
            },
            Drop { process: 0 },
            FailNextListen,
            Tick,
            KnownSize {
                process: 2,
                file: 0,
            },
            // A listener error delays the next probe for Hello::WAIT.
            Tick,
            Tick,
            Tick,
            Tick,
            Tick,
            Read {
                process: 2,
                read: whole(0),
            },
            HoldHandshakes,
            Spawn {
                process: 1,
                action: SpawnAction::KnownSize { file: 0 },
            },
            Settle,
            CancelShutdown {
                process: 1,
                polls: 2,
            },
            Join,
            Restart { process: 1 },
            HoldGets { process: 1 },
            DropMidRead {
                process: 1,
                read: whole(0),
                polls: 1,
            },
            Join,
        ],
    );
    crate::io::test_schedule::TestSchedule::once(move || scenario.play());
}

impl<'s> ScenarioRun<'s> {
    fn with_old_version(settings: &'s SharedSettings) -> Self {
        let mut run = Self::start(settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run
    }

    fn with_held_span(settings: &'s SharedSettings) -> Self {
        let mut run = Self::with_old_version(settings);
        run.apply(
            2,
            &Read {
                process: 0,
                read: whole(0),
            },
        );
        run.apply(
            3,
            &Hold {
                process: 1,
                read: whole(0),
            },
        );
        run
    }
}

const CLIENT_FORGET: SharedOperation = ForgetUnsynced {
    process: 1,
    file: 0,
    all: false,
};
const NEW_VERSION: SharedOperation = WriteBehind {
    file: 0,
    size: Some(128),
};

#[test]
#[should_panic(expected = "known size 64 of file 0 predates floor 2")]
fn known_size_rejects_an_answer_before_the_clients_queued_forget() {
    let mut model = Model::default();
    model.write(0, 1, Some(64));
    model.write(0, 2, Some(128));
    let floor = model.floor(0);
    let pending = model.current_steps()[0];
    model.check_size(0, floor, 0, 64);
    model.check_size(0, floor, pending, 128);
    model.check_size(0, floor, pending, 64);
}

#[test]
fn shutdown_confirms_the_original_clients_forget_even_after_slot_reuse() {
    for reuse in [false, true] {
        crate::io::test_schedule::TestSchedule::once(move || {
            let settings = SharedSettings::new(2);
            let mut run = ScenarioRun::with_old_version(&settings);
            run.apply(2, &CLIENT_FORGET);
            let action = SpawnAction::Shutdown;
            run.apply(3, &Spawn { process: 1, action });
            run.apply(4, &Drop { process: 1 });
            if reuse {
                run.apply(5, &Restart { process: 1 });
                run.apply(6, &NEW_VERSION);
                run.apply(7, &CLIENT_FORGET);
            }
            run.apply(8, &Join);
            assert_eq!(run.floor(0), 1);
            if reuse {
                run.apply(
                    9,
                    &KnownSize {
                        process: 1,
                        file: 0,
                    },
                );
                assert_eq!(run.floor(0), 6);
            }
            run.finish(10);
        });
    }
}

#[test]
fn a_reopen_of_the_same_files_preserves_confirmed_retirements() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2).on_disk();
        let mut run = ScenarioRun::with_old_version(&settings);
        run.apply(
            2,
            &Read {
                process: 1,
                read: whole(0),
            },
        );
        run.apply(
            3,
            &Write {
                process: 0,
                file: 0,
                size: Some(128),
            },
        );
        assert_eq!(run.floor(0), 3);
        for (step, files, floor) in [
            (4, vec![0], 3),
            (5, vec![1], 0),
            (6, vec![0], 3),
            (7, vec![0, 1], 0),
            (8, vec![0], 0),
        ] {
            run.apply(step, &MoveFiles { files });
            assert_eq!(run.floor(0), floor);
            assert_eq!(run.known_size(1, 0), None);
        }
        run.finish(9);
    });
}

#[test]
fn finish_checks_retained_bytes_after_the_last_action() {
    crate::io::test_schedule::TestSchedule::once_panics("retained bytes changed", || {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::with_held_span(&settings);
        run.last_slice().truncate(1);
        run.finish(4);
    });
}

#[test]
fn a_detached_slice_cannot_excuse_an_unrelated_region_span() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_region_bytes(16 * crate::PAGE_SIZE_U64);
        let mut run = ScenarioRun::with_held_span(&settings);
        assert_eq!(run.unsettled(), None);
        let detached = bytes::Bytes::copy_from_slice(run.last_slice());
        let leaked = std::mem::replace(run.last_slice(), detached);
        assert_eq!(
            run.unsettled().as_deref(),
            Some("process 1 has spans lent or held")
        );
        drop(leaked);
        run.finish(4);
    });
}

#[test]
fn shutdown_can_take_ownership_before_a_later_retirement_closes_the_log() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2).on_disk();
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(
            2,
            &Read {
                process: 0,
                read: whole(0),
            },
        );
        run.apply(3, &Drop { process: 0 });
        run.apply(
            4,
            &ForgetUnsynced {
                process: 1,
                file: 1,
                all: false,
            },
        );
        // The client acquires the file lock inside the shutdown barrier.
        run.apply(5, &Shutdown { process: 1 });
        assert_eq!(run.known_size(1, 0), Some(64));
        assert!(!run.retirement_after_shutdown(1));
        run.apply(6, &Restart { process: 0 });
        run.apply(
            7,
            &Write {
                process: 0,
                file: 0,
                size: Some(128),
            },
        );
        assert!(run.retirement_after_shutdown(1));
        assert_eq!(run.known_size(1, 0), None);
        run.assert_log_closed(1);
        run.finish(8);
    });
}

#[test]
fn closed_client_mutations_retire_old_bytes_on_the_live_owner() {
    for size in [Some(128), None] {
        crate::io::test_schedule::TestSchedule::once(move || {
            let settings = SharedSettings::new(2).on_disk();
            let mut run = ScenarioRun::start(&settings);
            run.apply(
                1,
                &WriteBehind {
                    file: 0,
                    size: Some(64),
                },
            );
            run.apply(
                2,
                &Read {
                    process: 0,
                    read: whole(0),
                },
            );
            run.apply(3, &Shutdown { process: 1 });
            run.apply(
                4,
                &Write {
                    process: 1,
                    file: 0,
                    size,
                },
            );
            assert_eq!(run.floor(0), 4);
            assert_eq!(run.known_size(0, 0), None);
            run.apply(
                5,
                &ReadListed {
                    process: 0,
                    file: 0,
                    stale: true,
                    range: 0..1,
                },
            );
            run.finish(6);
        });
    }
}

#[test]
fn a_closed_client_can_retry_after_an_owner_restart_during_backoff() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &Shutdown { process: 1 });
        run.apply(2, &Drop { process: 0 });
        run.apply(
            3,
            &Write {
                process: 1,
                file: 0,
                size: Some(64),
            },
        );
        run.apply(4, &Restart { process: 0 });
        run.apply(5, &Shutdown { process: 1 });
        run.finish(6);
    });
}

#[test]
fn a_peer_can_seal_the_log_between_the_outbox_snapshot_and_delivery() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(3).on_disk();
        let mut run = ScenarioRun::start(&settings);
        let forget = |process, file| ForgetUnsynced {
            process,
            file,
            all: false,
        };
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(
            2,
            &Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            },
        );
        run.apply(3, &Shutdown { process: 2 });
        run.apply(4, &Drop { process: 0 });
        run.apply(5, &forget(1, 1));
        run.apply(6, &forget(2, 0));

        run.flush_across(2, |run| {
            run.apply(7, &Shutdown { process: 1 });
            assert_eq!(run.known_size(1, 0), Some(64));
            assert!(!run.retirement_after_shutdown(1));
        });
        assert!(run.retirement_after_shutdown(1));
        run.assert_log_closed(1);
        run.finish(8);
    });
}

#[test]
fn disk_only_shutdown_keeps_old_hits_but_refetches_new_blocks() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(16, 16).on_disk();
        let mut run = ScenarioRun::start(&settings);
        let read = |read| Read { process: 1, read };
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(7 * MIB),
            },
        );
        run.apply(2, &read(bounded(0, 3 * MIB..7 * MIB)));
        run.apply(3, &Shutdown { process: 0 });
        run.apply(4, &read(bounded(0, 0..3 * MIB)));
        run.apply(5, &read(bounded(0, 0..3 * MIB)));
        run.apply(6, &read(whole(0)));
        assert_eq!(run.fetch_counts(), [3, 3, 3, 1, 1, 1, 1]);
        run.finish(7);
    });
}
