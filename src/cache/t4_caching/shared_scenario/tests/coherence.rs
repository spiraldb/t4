use super::*;
use crate::io::sync::mpsc;
use crate::io::test_schedule::TestSchedule;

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
    drop(model.write(0, 5, None));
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
    TestSchedule::fuzzed(0xfec6_ff1a, || {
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
    TestSchedule::once(|| {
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
        TestSchedule::once(move || {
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
    TestSchedule::once(|| {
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
    TestSchedule::once_panics("retained bytes changed", || {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::with_held_span(&settings);
        run.last_slice().truncate(1);
        run.finish(4);
    });
}

#[test]
fn a_detached_slice_cannot_excuse_an_unrelated_region_span() {
    TestSchedule::once(|| {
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
    TestSchedule::once(|| {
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
        TestSchedule::once(move || {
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
fn a_peer_can_seal_the_log_between_the_outbox_snapshot_and_delivery() {
    TestSchedule::once(|| {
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
fn client_ranges_can_join_a_head_from_before_an_owner_write() {
    let scenario = SharedScenario::new(
        SharedSettings::new(2),
        vec![
            WriteBehind {
                file: 0,
                size: Some(64),
            },
            Spawn {
                process: 1,
                action: SpawnAction::Head { file: 0 },
            },
            Write {
                process: 0,
                file: 0,
                size: Some(128),
            },
            Spawn {
                process: 1,
                action: SpawnAction::GetRanges {
                    file: 0,
                    gap: 64,
                    handle: false,
                },
            },
            Join,
        ],
    );
    // The write retires the old blocks while the client's HEAD still reports 64 bytes.
    TestSchedule::fuzzed(247, move || scenario.play());
}

#[test]
fn short_coalesced_results_release_chunks_and_client_spans() {
    for process in 0..2 {
        let mut settings = roomy(2, 2);
        settings.zero_copy_min_bytes = 16 << 10;
        SharedScenario::new(
            settings,
            vec![
                WriteBehind {
                    file: 0,
                    size: Some(MIB),
                },
                Read {
                    process,
                    read: bounded(0, 0..1),
                },
                Spawn {
                    process,
                    action: SpawnAction::GetRanges {
                        handle: false,
                        file: 0,
                        gap: 64 << 10,
                    },
                },
                Join,
            ],
        )
        .check();
    }
}

#[test]
fn unvalidated_handles_use_the_current_bytes_with_the_original_extent() {
    for first in [
        WriteBehindWeak { file: 0, size: 64 },
        WriteBehindUntagged { file: 0, size: 64 },
    ] {
        let mut read = bounded(0, 5..32);
        read.intent = Some(ReadIntent::Latency);
        let mut settings = roomy(2, 2);
        settings.bypass_below = 8192;
        settings.merged_up_to = 0;
        settings.zero_copy_min_bytes = 16384;
        SharedScenario::new(
            settings,
            vec![
                first,
                Read { process: 1, read },
                ConditionalRead {
                    process: 1,
                    file: 0,
                    kind: Condition::Match,
                    head: false,
                },
                Retain {
                    process: 1,
                    file: 0,
                    listed: true,
                },
                WriteBehind {
                    file: 0,
                    size: Some(128),
                },
                ReadRetained {
                    process: 1,
                    file: 0,
                    range: 1..128,
                },
                ReadRetained {
                    process: 1,
                    file: 0,
                    range: 100..128,
                },
                ReadRetained {
                    process: 1,
                    file: 0,
                    range: Range { start: 4, end: 3 },
                },
                WriteBehind {
                    file: 0,
                    size: Some(32),
                },
                ReadRetained {
                    process: 1,
                    file: 0,
                    range: 1..64,
                },
                Spawn {
                    process: 1,
                    action: SpawnAction::Head { file: 0 },
                },
                Spawn {
                    process: 1,
                    action: SpawnAction::InvalidateAll,
                },
                Join,
            ],
        )
        .check();
    }
}

#[test]
fn sparse_batches_cross_region_exhaustion_and_takeover() {
    for bytes in [0, 4096, 8192, 16 * 4096] {
        let mut settings = roomy(2, 2);
        settings.region_bytes = Some(bytes);
        let batch = |handle, gap| Spawn {
            process: 1,
            action: SpawnAction::GetRanges {
                file: 0,
                gap,
                handle,
            },
        };
        SharedScenario::new(
            settings,
            vec![
                WriteBehind {
                    file: 0,
                    size: Some(3 * MIB),
                },
                batch(true, 2 * MIB),
                Join,
                batch(false, 64 << 10),
                Join,
                Drop { process: 0 },
                KnownSize {
                    process: 1,
                    file: 0,
                },
                batch(true, 64 << 10),
                Join,
                batch(false, 2 * MIB),
                Join,
            ],
        )
        .check();
    }
}

#[test]
fn spawned_ranges_can_bypass_a_write_after_spawn() {
    for threshold in [8192, 65536] {
        TestSchedule::check(move || {
            let mut settings = roomy(2, 2);
            settings.bypass_below = threshold;
            settings.merged_up_to = 0;
            let mut run = ScenarioRun::start(&settings);
            let (release, wait) = mpsc::channel();
            run.before_next_spawn(move |_| wait.recv().unwrap());
            run.apply(
                1,
                &Spawn {
                    process: 1,
                    action: SpawnAction::GetRanges {
                        file: 0,
                        gap: 65536,
                        handle: false,
                    },
                },
            );
            run.apply(
                2,
                &WriteBehind {
                    file: 0,
                    size: Some(MIB),
                },
            );
            release.send(()).unwrap();
            run.apply(3, &Join);
            assert_eq!(run.fetch_counts(), [2]);
            assert_eq!(run.extra_gets(), 2);
            run.finish(4);
        });
    }
}

#[test]
fn listed_batches_retain_slices_across_takeover_and_cancellation() {
    let listed = |mode| ListedRanges {
        process: 1,
        file: 0,
        mode,
    };
    SharedScenario::new(
        roomy(2, 2),
        vec![
            WriteBehind {
                file: 0,
                size: Some(3 * MIB),
            },
            listed(BatchMode::GiveUp(2)),
            listed(BatchMode::Hold),
            Drop { process: 0 },
            KnownSize {
                process: 1,
                file: 0,
            },
            listed(BatchMode::Hold),
            CheckHeld,
            listed(BatchMode::DropMidRead(1)),
        ],
    )
    .check();
}

#[test]
fn widened_sparse_batches_admit_cold_interior_gap_blocks() {
    for on_disk in [false, true] {
        for (sparse_proc, full_proc) in [(1, 0), (0, 1)] {
            for via_listed in [true, false] {
                let mut settings = roomy(2, 3).with_custom_reads();
                if on_disk {
                    settings = settings.on_disk();
                }
                let mut operations = vec![WriteBehind {
                    file: 0,
                    size: Some(3 * MIB - 1414),
                }];
                if via_listed {
                    operations.push(ListedRanges {
                        process: sparse_proc,
                        file: 0,
                        mode: BatchMode::Hold,
                    });
                } else {
                    operations.push(Spawn {
                        process: sparse_proc,
                        action: SpawnAction::GetRanges {
                            handle: true,
                            file: 0,
                            gap: 2 * MIB,
                        },
                    });
                    operations.push(Join);
                }
                operations.push(Read {
                    process: full_proc,
                    read: whole(0),
                });
                SharedScenario::new(settings, operations).check();
            }
        }
    }
}
