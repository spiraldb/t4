use SharedOperation::*;

use super::*;

fn whole(process: usize, file: usize) -> SharedOperation {
    Read {
        process,
        read: ScenarioRead::new(file, None),
    }
}

fn write_behind(file: usize, size: u64) -> SharedOperation {
    WriteBehind {
        file,
        size: Some(size),
    }
}

#[test]
fn client_recovers_disk_blocks_with_its_own_memory_tier_after_owner_kill() {
    for (disk_only_slots, owner_blocks, client_blocks) in [(3, 0, 0), (1, 0, 4), (2, 4, 0)] {
        TestSchedule::check(move || {
            let mut settings = SharedSettings::new(2).with_tiers(0, 3);
            if owner_blocks != client_blocks {
                settings = settings.with_tiers(4, 3).on_disk();
                settings.disk_only_slots = disk_only_slots;
            }
            let mut run = ScenarioRun::start(&settings);
            assert_eq!(
                run.process_cache(0).stats().memory_capacity_bytes(),
                owner_blocks * BLOCK_SIZE_U64
            );
            assert_eq!(
                run.process_cache(1).stats().mode(),
                crate::CacheMode::SharedClient
            );
            run.apply(1, &write_behind(0, BLOCK_SIZE_U64 + 37));
            run.apply(2, &whole(1, 0));
            run.apply(3, &whole(0, 0));
            run.apply(4, &whole(1, 0));
            assert_eq!(run.fetched_blocks(), 2);
            // The next disk batch flushes the two Add records before the crash.
            run.apply(5, &write_behind(1, 64));
            run.apply(6, &whole(0, 1));
            run.apply(7, &Kill { process: 0 });
            assert_eq!(run.known_size(1, 0), Some(BLOCK_SIZE_U64 + 37));
            run.apply(8, &whole(1, 0));
            let stats = run.process_cache(1).stats();
            assert_eq!(stats.mode(), crate::CacheMode::SharedOwner);
            assert_eq!(
                stats.memory_capacity_bytes(),
                client_blocks * BLOCK_SIZE_U64
            );
            assert_eq!(stats.disk_used_bytes(), 2 * BLOCK_SIZE_U64);
            assert_eq!(run.fetched_blocks(), 3);
            run.finish(9);
        });
    }
}

#[test]
fn confirmed_retirement_survives_owner_kill_and_client_takeover() {
    TestSchedule::once(|| {
        for fail_append in [false, true] {
            let settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
            let mut run = ScenarioRun::start(&settings);
            run.apply(1, &write_behind(0, 64));
            run.apply(2, &whole(0, 0));
            run.apply(3, &write_behind(0, 128));
            if fail_append {
                run.apply(4, &DiskFault(SharedDiskFault::Log));
            }
            run.apply(
                5,
                &Forget {
                    process: 0,
                    file: 0,
                },
            );
            assert_eq!(run.append_failed(), fail_append);
            assert_eq!(run.floor(0), 3);
            run.apply(6, &Kill { process: 0 });
            assert_eq!(run.known_size(1, 0), None);
            assert!(run.process_cache(1).cache_store().local_cache().is_some());
            assert_eq!(run.floor(0), 3);
            run.apply(7, &whole(1, 0));
            run.finish(8);
        }
    });
}

#[test]
fn a_read_can_publish_between_the_list_fence_and_the_remote_snapshot() {
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        let (entered, release) = run.process_store(0).pause_next_observation();
        run.apply(
            2,
            &Spawn {
                process: 0,
                action: SpawnAction::List { delimiter: true },
            },
        );
        entered.recv().unwrap();
        run.apply(3, &whole(0, 0));
        run.apply(4, &write_behind(0, 128));
        release.send(()).unwrap();
        run.apply(5, &Join);
        assert_eq!(run.witnessed(0, 0), 1);
        assert_eq!(run.floor(0), 0);
        assert_eq!(run.known_size(0, 0), Some(64));
        run.apply(
            6,
            &KnownSize {
                process: 0,
                file: 0,
            },
        );
        run.apply(7, &whole(0, 0));
        run.finish(8);
    });
}

// Steps 1 through 3 can prime the slot with an untagged version.
fn check_fenced_open(mut run: ScenarioRun<'_>, latest: SharedOperation, request: SharedOperation) {
    let witnessed = run.witnessed(0, 0);
    run.apply(4, &write_behind(0, 128));
    let path = Remote::path(0);
    let earlier = block_on(
        run.process_store(0)
            .get_opts(&path, GetOptions::new().with_head(true)),
    )
    .unwrap();
    let expected = earlier.meta.clone();
    run.apply(5, &latest);

    // Publish the earlier HEAD after the request captures its fence.
    let cache = run.process_cache(0);
    let (entered, release) = run.process_store(0).pause_next_observation();
    run.before_next_spawn(move |_| {
        entered.recv().unwrap();
        cache.remember_without_sync(&path, &earlier);
        release.send(()).unwrap();
    });
    run.apply(
        6,
        &Spawn {
            process: 0,
            action: SpawnAction::KnownSize { file: 0 },
        },
    );
    run.apply(7, &request);
    run.apply(8, &Join);
    let observations = run.process_store(0).observations();
    run.apply(
        9,
        &Retain {
            process: 0,
            file: 0,
            listed: false,
        },
    );
    assert_eq!(run.process_store(0).observations(), observations);
    let verified = run
        .process_cache(0)
        .verified_file(&expected.location)
        .unwrap();
    assert_eq!(verified.meta(), &expected);
    assert_eq!(run.witnessed(0, 0), witnessed);
    run.finish(10);
}

#[test]
fn a_fenced_conditional_answer_does_not_advance_the_next_open() {
    TestSchedule::check(|| {
        check_fenced_open(
            ScenarioRun::start(&SharedSettings::new(1)),
            write_behind(0, 192),
            ConditionalRead {
                process: 0,
                file: 0,
                kind: Condition::Match,
                head: true,
            },
        );
    });
}

#[test]
fn a_fenced_read_does_not_advance_the_next_open() {
    TestSchedule::check(|| {
        for (latest, request) in [
            (write_behind(0, 192), whole(0, 0)),
            (WriteBehindUntagged { file: 0, size: 192 }, whole(0, 0)),
            // Only the earlier 128-byte HEAD covers this range.
            (
                write_behind(0, 64),
                Read {
                    process: 0,
                    read: ScenarioRead::new(0, Some(GetRange::Bounded(100..120))),
                },
            ),
        ] {
            let settings = SharedSettings::new(1);
            let mut run = ScenarioRun::start(&settings);
            // An untagged entry forces the next read to go to the store.
            run.apply(1, &WriteBehindUntagged { file: 0, size: 64 });
            run.apply(
                2,
                &Spawn {
                    process: 0,
                    action: SpawnAction::Read(ScenarioRead::new(0, None)),
                },
            );
            run.apply(3, &Join);
            assert_eq!(run.witnessed(0, 0), 1);
            check_fenced_open(run, latest, request);
        }
    });
}

#[test]
fn a_listed_match_allows_an_earlier_read_to_publish_before_a_warm_open() {
    use crate::io::sync::mpsc;

    TestSchedule::check(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));

        // Split the first HEAD from its publication so the owner can serve the new hint first.
        let path = Remote::path(0);
        let first = block_on(
            run.process_store(1)
                .get_opts(&path, GetOptions::new().with_head(true)),
        )
        .unwrap();
        let client = run.process_cache(1);
        let (release, wait) = mpsc::channel();
        run.before_next_spawn(move |_| {
            wait.recv().unwrap();
            client.remember_without_sync(&path, &first);
        });
        run.apply(
            2,
            &Spawn {
                process: 1,
                action: SpawnAction::Read(ScenarioRead::new(0, Some(GetRange::Bounded(0..0)))),
            },
        );
        run.apply(3, &write_behind(0, 128));
        run.apply(4, &whole(0, 0));
        let retain = |listed| Retain {
            process: 1,
            file: 0,
            listed,
        };
        run.apply(5, &retain(true));
        run.apply(
            6,
            &ConditionalRead {
                process: 1,
                file: 0,
                kind: Condition::Match,
                head: false,
            },
        );
        release.send(()).unwrap();
        run.apply(7, &Join);
        let observations = run.process_store(1).observations();
        run.apply(8, &retain(false));
        assert_eq!(run.process_store(1).observations(), observations);
        assert_eq!(run.witnessed(1, 0), 1);
        run.finish(9);
    });
}

#[test]
fn shutdown_uncached_windows_share_only_the_unaligned_boundary_block() {
    TestSchedule::check(|| {
        let settings = SharedSettings::new(1)
            .on_disk()
            .with_tiers(40, 40)
            .with_network_blocks(40);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 34 * BLOCK_SIZE_U64));
        run.apply(2, &Shutdown { process: 0 });
        let read = Read {
            process: 0,
            read: ScenarioRead::new(0, Some(GetRange::Offset(4096))),
        };
        for step in 3..=5 {
            run.apply(step, &read);
        }
        let mut expected = [3; 34];
        expected[32] = 6;
        assert_eq!(run.fetch_counts(), expected);
        assert_eq!(run.extra_gets(), 105);
        run.finish(6);
    });
}

fn listed_batch(run: &mut ScenarioRun<'_>, steps: Range<usize>) {
    for step in steps {
        run.apply(
            step,
            &Spawn {
                process: 1,
                action: SpawnAction::ReadListed {
                    file: 0,
                    stale: false,
                    range: 0..8 * BLOCK_SIZE_U64,
                },
            },
        );
    }
}

fn client_files(settings: &SharedSettings, size: u64) -> ScenarioRun<'_> {
    let mut run = ScenarioRun::start(settings);
    run.apply(1, &write_behind(0, 8 * BLOCK_SIZE_U64));
    run.apply(2, &write_behind(1, size));
    run
}

#[test]
fn a_matching_body_can_compete_with_listed_reads_only_on_region_overflow() {
    TestSchedule::check(|| {
        for (region, size) in [(4096, 8192), (4096, 0), (1 << 30, 8192)] {
            let settings = SharedSettings::new(2)
                .with_tiers(16, 16)
                .with_network_blocks(16)
                .with_region_bytes(region);
            let mut run = client_files(&settings, size);
            // A verified empty file still needs one page for StartRead.
            if size == 0 {
                run.apply(3, &whole(1, 1));
            } else {
                run.apply(
                    3,
                    &List {
                        process: 1,
                        delimiter: true,
                    },
                );
            }
            run.apply(4, &HoldGets { process: 1 });
            listed_batch(&mut run, 5..9);
            assert_eq!(run.uncached_reads(0, 0), 0);
            let matched = |head| ConditionalRead {
                process: 1,
                file: 1,
                kind: Condition::Match,
                head,
            };
            run.apply(9, &matched(true));
            assert_eq!(run.uncached_reads(0, 0), 0);
            run.apply(10, &matched(false));
            assert_eq!(run.uncached_reads(0, 0), if region == 4096 { 4 } else { 0 });
            run.finish(11);
        }
    });
}

#[test]
fn released_slice_keeps_the_region_unsettled_until_quiet() {
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(16, 16);
        let mut run = client_files(&settings, 64);
        run.apply(3, &whole(0, 1));
        run.apply(
            4,
            &Hold {
                process: 1,
                read: ScenarioRead::new(1, None),
            },
        );
        run.apply(
            5,
            &Spawn {
                process: 0,
                action: SpawnAction::KnownSize { file: 1 },
            },
        );
        run.apply(6, &CheckHeld);
        listed_batch(&mut run, 7..12);
        assert_eq!(run.uncached_reads(0, 0), 5);
        run.apply(12, &Join);
        listed_batch(&mut run, 13..18);
        assert_eq!(run.uncached_reads(0, 0), 0);
        run.finish(18);
    });
}

#[test]
fn canceled_owner_metadata_retires_older_versions() {
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        for step in 1..=2 {
            run.apply(step, &write_behind(0, 64));
        }
        run.apply(3, &whole(1, 0));
        run.apply(
            4,
            &ForgetUnsynced {
                process: 1,
                file: 1,
                all: false,
            },
        );
        // A duplicate client HEAD does not prove that the owner received the forget.
        run.apply(
            5,
            &CancelMetadata {
                process: 1,
                file: 0,
            },
        );
        assert_eq!(run.floor(0), 0);
        run.apply(
            6,
            &CancelMetadata {
                process: 0,
                file: 0,
            },
        );
        assert_eq!(run.floor(0), 2);
        run.finish(7);
    });
}

#[test]
fn client_retirement_can_flush_after_file_creation() {
    TestSchedule::check(|| {
        let spawn = |action| Spawn { process: 1, action };
        for operation in [
            spawn(SpawnAction::Read(ScenarioRead::new(0, None))),
            spawn(SpawnAction::ForgetUnsynced {
                file: 0,
                all: false,
            }),
            GiveUp {
                process: 1,
                read: ScenarioRead::new(0, None),
                polls: 1,
            },
            PutMultipart {
                process: 1,
                file: 0,
                size: 64,
                abort: false,
            },
        ] {
            let settings = SharedSettings::new(2).with_tiers(4, 4);
            let mut run = ScenarioRun::start(&settings);
            run.apply(1, &Shutdown { process: 1 });
            run.apply(2, &Drop { process: 0 });
            run.apply(3, &operation);
            run.apply(4, &Join);
            let client = run.process_cache(1).cache_store();
            if matches!(operation, GiveUp { .. }) {
                // The canceled read can leave a barrier probe in flight.
                // Wait for it while no owner can accept the forget.
                block_on(client.sync_forgets());
            }
            assert_eq!(client.unconfirmed_retirements(), 1);
            if !matches!(operation, PutMultipart { .. }) {
                run.apply(5, &write_behind(0, 64));
            }
            run.apply(6, &Restart { process: 0 });
            run.apply(7, &whole(0, 0));
            assert_eq!(run.fetch_counts(), [1]);
            assert_eq!(run.extra_gets(), 1, "{operation:?}");
            block_on(client.sync_forgets());
            run.apply(8, &Tick);
            assert_eq!(client.unconfirmed_retirements(), 0);
            run.apply(9, &whole(0, 0));
            assert_eq!(run.fetch_counts(), [2]);
            assert_eq!(run.extra_gets(), 1);
            run.finish(10);
        }
    });
}

#[test]
fn client_not_found_cannot_explain_another_files_refetch() {
    TestSchedule::once_panics("fetched 2 times, 0 extra GETs and 0 disruptions", || {
        let settings = SharedSettings::new(2).with_tiers(4, 4);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        run.apply(2, &whole(0, 0));
        run.apply(3, &whole(1, 1));
        // Evict file 0 outside the script to force an unexplained GET.
        run.process_cache(0).cache_store().forget_all_paths();
        run.apply(4, &whole(0, 0));
    });
}

#[test]
fn a_missing_file_open_keeps_the_retirement_pending_without_an_owner() {
    SharedScenario::new(
        SharedSettings::new(2),
        vec![
            WriteBehind {
                file: 0,
                size: None,
            },
            Drop { process: 0 },
            FailNextListen,
            Retain {
                process: 1,
                file: 0,
                listed: false,
            },
            Restart { process: 0 },
            CancelShutdown {
                process: 1,
                polls: 1,
            },
        ],
    )
    .check();
}

#[test]
fn retained_listed_handle_observes_a_compatible_head() {
    TestSchedule::check(|| {
        for cached_list in [false, true] {
            let settings = SharedSettings::new(2).with_tiers(4, 4).congested_ipc();
            let mut run = ScenarioRun::start(&settings);
            run.apply(1, &write_behind(0, 128));
            run.apply(2, &whole(0, 0));
            run.apply(3, &write_behind(0, 128));
            if cached_list {
                run.apply(
                    4,
                    &List {
                        process: 1,
                        delimiter: false,
                    },
                );
            }
            run.apply(
                5,
                &Retain {
                    process: 1,
                    file: 0,
                    listed: true,
                },
            );
            let client = run.process_cache(1);
            if cached_list {
                run.apply(
                    6,
                    &ConditionalRead {
                        process: 1,
                        file: 0,
                        kind: Condition::Match,
                        head: true,
                    },
                );
                assert_eq!(run.floor(0), 3);
            } else {
                // A store hint remains unverified. Stop the HEAD before its barrier.
                let path = Remote::path(0);
                let head = block_on(
                    run.process_store(1)
                        .get_opts(&path, GetOptions::new().with_head(true)),
                )
                .unwrap();
                client.remember_without_sync(&path, &head);
                assert_eq!(client.unconfirmed_client_retirements(), 1);
            }
            run.apply(
                7,
                &ReadRetained {
                    process: 1,
                    file: 0,
                    range: 7..119,
                },
            );
            assert_eq!(client.unconfirmed_client_retirements(), 0);
            assert_eq!(run.fetch_counts(), [1, 1]);
            run.apply(
                8,
                &Spawn {
                    process: 1,
                    action: SpawnAction::ReadRetained {
                        file: 0,
                        range: 1..64,
                    },
                },
            );
            run.apply(9, &Join);
            assert_eq!(run.fetch_counts(), [1, 1]);
            drop(client);
            run.finish(10);
        }
    });
}

#[test]
fn retained_pin_survives_owner_restart_and_a_late_rejection() {
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4).congested_ipc();
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 128));
        run.apply(
            2,
            &Retain {
                process: 1,
                file: 0,
                listed: false,
            },
        );
        run.apply(3, &Restart { process: 0 });
        run.apply(4, &Tick);
        let read = ReadRetained {
            process: 1,
            file: 0,
            range: 2..100,
        };
        run.apply(5, &read);
        assert_eq!(run.fetch_counts(), [1]);
        run.apply(6, &write_behind(0, 128));
        run.apply(
            7,
            &ConditionalRead {
                process: 1,
                file: 0,
                kind: Condition::Match,
                head: true,
            },
        );
        assert_eq!(run.floor(0), 6);
        run.apply(8, &HoldGets { process: 1 });
        run.apply(
            9,
            &Spawn {
                process: 1,
                action: SpawnAction::ReadRetained {
                    file: 0,
                    range: 0..32,
                },
            },
        );
        run.wait_for_held_gets(1, 1);
        run.apply(
            10,
            &Retain {
                process: 1,
                file: 0,
                listed: false,
            },
        );
        run.apply(11, &Join);
        assert_eq!(run.fetch_counts(), [1]);
        run.apply(12, &read);
        assert_eq!(run.fetch_counts(), [1, 1]);
        run.apply(13, &Restart { process: 1 });
        run.apply(14, &read);
        assert_eq!(run.fetch_counts(), [1, 1]);
        run.finish(15);
    });
}

#[test]
fn retained_reads_decode_and_charge_each_direct_get_after_shutdown() {
    use arbtest::arbitrary::Arbitrary;
    use arbtest::arbitrary::Unstructured;

    let mut input = vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0];
    input.extend([1, 0].repeat(Model::FILES));
    input.extend([1, 47, 0, 0]); // The old selector wraps to a path read.
    let legacy = SharedScenario::decode(&mut Unstructured::new(&input), 47).unwrap();
    assert!(matches!(legacy.operations()[4], Read { process: 1, .. }));

    input.extend([1, 30]); // Close the client after the open.
    input.extend([1, 49, 0, 0, 0, 0]); // Read one byte on the script thread.
    input.extend([1, 50, 0, 0, 0, 0]); // Read the same byte on a worker.
    input.extend([1, 9]); // Join.
    let scenario = SharedScenario::arbitrary(&mut Unstructured::new(&input)).unwrap();
    TestSchedule::check(move || {
        let run = scenario.run_operations();
        assert_eq!(run.fetch_counts(), [2]);
        assert_eq!(run.extra_gets(), 2);
        run.finish(scenario.operations().len() + 1);
    });
}

#[test]
fn a_quiet_fill_expires_earlier_disruptions_for_that_block() {
    TestSchedule::once_panics("fetched 2 times, 0 extra GETs and 0 disruptions", || {
        let settings = SharedSettings::new(2).with_tiers(4, 4);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        run.apply(
            2,
            &Forget {
                process: 0,
                file: 0,
            },
        );
        run.apply(3, &whole(1, 0));
        assert_eq!(run.fetch_counts(), [1]);
        // Force an extra GET without a disruption in the script.
        run.process_cache(0).cache_store().forget_all_paths();
        run.apply(4, &whole(1, 0));
    });
}

#[test]
fn a_regionless_client_retires_owner_bytes_and_takes_over() {
    TestSchedule::check(|| {
        let mut settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
        settings.region_bytes = Some(0);
        settings.merged_up_to = 0;
        let mut run = ScenarioRun::start(&settings);
        let connection = run
            .process_cache(1)
            .cache_store()
            .owner_connection()
            .unwrap();
        assert_eq!(connection.region_free_pages(), None);
        drop(connection);
        run.apply(1, &write_behind(0, 64));
        run.apply(2, &whole(0, 0));
        assert_eq!(run.known_size(1, 0), Some(64));
        let listed = ReadListed {
            process: 1,
            file: 0,
            stale: false,
            range: 0..64,
        };
        run.apply(3, &listed);
        run.apply(4, &listed);
        assert_eq!(run.fetch_counts(), [3]);
        assert_eq!(run.extra_gets(), 2);
        run.apply(5, &write_behind(0, 128));
        run.apply(
            6,
            &Invalidate {
                process: 1,
                file: 0,
            },
        );
        assert_eq!(run.floor(0), 5);
        assert_eq!(run.known_size(0, 0), None);
        run.apply(7, &whole(1, 0));
        run.apply(8, &Kill { process: 0 });
        run.apply(9, &whole(1, 0));
        assert!(run.process_cache(1).cache_store().local_cache().is_some());
        run.apply(10, &whole(1, 0));
        assert_eq!(run.fetch_counts(), [3, 1]);
        run.finish(11);
    });
}

#[test]
fn a_tagged_subsecond_list_and_whole_second_head_pin_the_same_bytes() {
    TestSchedule::once(|| {
        let mut settings = SharedSettings::new(2).with_tiers(4, 4);
        settings.list.subsecond = true;
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        run.apply(
            2,
            &List {
                process: 1,
                delimiter: false,
            },
        );
        let path = Remote::path(0);
        let known = run.process_cache(1).verified_file(&path).unwrap();
        let head = block_on(run.process_store(1).head(&path)).unwrap();
        assert!(known.has_bytes_of(&head));
        assert_eq!(known.meta().last_modified.timestamp_subsec_millis(), 250);
        assert_eq!(head.last_modified.timestamp_subsec_millis(), 0);
        run.apply(
            3,
            &Retain {
                process: 1,
                file: 0,
                listed: false,
            },
        );
        run.apply(
            4,
            &ReadRetained {
                process: 1,
                file: 0,
                range: 0..64,
            },
        );
        run.apply(5, &whole(1, 0));
        assert_eq!(run.fetch_counts(), [1]);
        run.finish(6);
    });
}

#[test]
fn tagless_list_preserves_a_warm_snapshot_with_whole_second_dates() {
    TestSchedule::once(|| {
        let mut settings = SharedSettings::new(2).with_tiers(4, 4);
        settings.list = ListFormat {
            omit_tag: true,
            subsecond: true,
        };
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        run.apply(2, &whole(1, 0));
        let path = Remote::path(0);
        let store = run.process_store(1);
        let meta = block_on(store.head(&path)).unwrap();
        let list = block_on(store.list_with_delimiter(None)).unwrap();
        let listed = &list.objects[0];
        assert!(listed.e_tag.is_none());
        assert!(meta.e_tag.is_some());
        assert_eq!(meta.last_modified.timestamp_subsec_millis(), 0);
        assert_ne!(listed.last_modified.timestamp_subsec_millis(), 0);
        assert_eq!(
            listed.last_modified.timestamp(),
            meta.last_modified.timestamp()
        );
        let before = store.observations();
        for (step, delimiter) in [(3, false), (5, true)] {
            run.apply(
                step,
                &List {
                    process: 1,
                    delimiter,
                },
            );
            run.apply(step + 1, &whole(1, 0));
            assert_eq!(run.process_store(1).observations(), before);
            assert_eq!(run.fetch_counts(), [1]);
        }
        run.finish(7);
    });
}

#[test]
fn an_earlier_list_entry_can_evict_a_warm_snapshot() {
    TestSchedule::once(|| {
        let mut settings = SharedSettings::new(2).with_max_tracked_paths(1);
        settings.list = ListFormat {
            omit_tag: true,
            subsecond: true,
        };
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        run.apply(2, &write_behind(1, 64));
        run.apply(3, &whole(0, 1));
        run.apply(
            4,
            &List {
                process: 0,
                delimiter: true,
            },
        );
        run.finish(5);
    });
}

#[test]
fn a_spawned_tagless_list_preserves_a_warm_block_for_a_peer() {
    TestSchedule::check(|| {
        let mut settings = SharedSettings::new(3).with_tiers(4, 4);
        settings.list = ListFormat {
            omit_tag: true,
            subsecond: true,
        };
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        run.apply(2, &whole(1, 0));
        run.apply(
            3,
            &Spawn {
                process: 1,
                action: SpawnAction::List { delimiter: false },
            },
        );
        run.apply(4, &Join);
        run.apply(5, &whole(2, 0));
        assert_eq!(run.fetch_counts(), [1]);
        run.finish(6);
    });
}

#[test]
fn conditional_and_historical_reads_across_takeover() {
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        run.apply(2, &write_behind(0, 128));
        let mut step = 3;
        for head in [false, true] {
            for kind in [
                Condition::MatchAny,
                Condition::NoneMatchAny,
                Condition::MatchList,
                Condition::NoneMatchList,
                Condition::UnmodifiedSince,
                Condition::ModifiedAfter,
                Condition::Historical,
            ] {
                run.apply(
                    step,
                    &ConditionalRead {
                        process: 1,
                        file: 0,
                        kind,
                        head,
                    },
                );
                step += 1;
            }
            run.apply(step, &whole(1, 0));
            assert_eq!(run.witnessed(1, 0), 2);
            step += 1;
            if !head {
                run.apply(step, &Kill { process: 0 });
                step += 1;
                run.apply(
                    step,
                    &KnownSize {
                        process: 1,
                        file: 0,
                    },
                );
                assert!(run.process_cache(1).cache_store().local_cache().is_some());
                step += 1;
            }
        }
        run.finish(step);
    });
}

#[test]
fn a_cold_tagless_list_can_retire_another_clients_fill() {
    TestSchedule::once(|| {
        let mut settings = SharedSettings::new(3).with_tiers(4, 4);
        settings.list = ListFormat {
            omit_tag: true,
            subsecond: true,
        };
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        run.apply(2, &whole(1, 0));
        run.apply(
            3,
            &List {
                process: 2,
                delimiter: false,
            },
        );
        assert_eq!(run.known_size(0, 0), None);
        run.apply(4, &whole(2, 0));
        run.apply(5, &whole(1, 0));
        assert_eq!(run.fetch_counts(), [2]);
        run.finish(6);
    });
}

#[test]
fn a_spawned_tagless_list_invalidation_allows_cold_retirement() {
    for seed in 0..16 {
        TestSchedule::fuzzed(seed, || {
            let mut settings = SharedSettings::new(3).with_tiers(4, 4);
            settings.list = ListFormat {
                omit_tag: true,
                subsecond: true,
            };
            let mut run = ScenarioRun::start(&settings);
            run.apply(1, &write_behind(0, 64));
            run.apply(2, &whole(0, 0));
            run.apply(3, &whole(1, 0));
            run.apply(
                4,
                &Spawn {
                    process: 0,
                    action: SpawnAction::List { delimiter: false },
                },
            );
            run.apply(
                5,
                &Invalidate {
                    process: 0,
                    file: 0,
                },
            );
            run.apply(6, &whole(1, 0));
            run.apply(7, &Join);
            run.apply(8, &whole(1, 0));
            run.finish(9);
        });
    }
}
