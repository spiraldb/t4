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
fn a_read_can_publish_between_the_list_fence_and_the_remote_snapshot() {
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &write_behind(0, 64));
        let (entered, release) = run.process_store(0).pause_next_list();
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
