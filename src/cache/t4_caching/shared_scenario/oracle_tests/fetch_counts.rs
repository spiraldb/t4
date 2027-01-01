use super::*;
use crate::io::sync::mpsc;

#[test]
fn a_read_can_lose_the_rest_of_its_disk_hits_during_retirement() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(3).with_tiers(64, 64).on_disk();
        let mut run = ScenarioRun::start(&settings);
        let read = ScenarioRead::new(0, None);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(3 * BLOCK_SIZE_U64 + 1),
            },
        );
        let warm = Read {
            process: 0,
            read: read.clone(),
        };
        run.apply(2, &warm);
        let reader = Spawn {
            process: 0,
            action: SpawnAction::Read(read),
        };
        for step in 3..10 {
            run.apply(step, &reader);
        }
        // The last reader must start after retirement, even if every old read won the race.
        run.apply(
            10,
            &ForgetUnsynced {
                process: 0,
                file: 0,
                all: false,
            },
        );
        run.apply(11, &reader);
        run.apply(12, &Join);
        let after_join = run.fetch_counts();
        assert_eq!(after_join.len(), 4);
        // The warm read, each of the 7 old readers that lost its disk hits, and the last reader.
        assert!(
            after_join.iter().all(|count| (2..=9).contains(count)),
            "{after_join:?}"
        );
        run.apply(13, &warm);
        assert_eq!(run.fetch_counts(), after_join);
        run.finish(14);
    });
}

#[test]
fn a_read_can_lose_the_rest_of_its_disk_hits_during_retirement_after_block_zero() {
    use crate::cache::cache_stores::TestTransport;
    use crate::cache::policy::Admit;
    use crate::cache::policy::FixedPlacementPolicy;
    use crate::cache::policy::Io;
    use crate::cache::policy::IoPhase;
    use crate::io::sync::Arc;
    use crate::io::sync::Mutex;

    struct PauseFirstHit(Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>);

    impl ReadPolicy for PauseFirstHit {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            FetchRuns::default().plan(read)
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            // The tier holds this disk block but did not look up the next one yet.
            if matches!(
                (event.io(), event.phase()),
                (Io::DiskRead { .. }, IoPhase::Started)
            ) && let Some((hit, resume)) = self.0.lock().unwrap().take()
            {
                hit.send(()).unwrap();
                resume.recv().unwrap();
            }
        }
    }

    TestSchedule::once(|| {
        let remote = Remote::default();
        let size = 3 * BLOCK_SIZE_U64 + 1;
        let version = Model::default().write(0, 1, Some(size)).unwrap();
        block_on(remote.write(0, Some(version.clone())));
        let counts = || {
            remote
                .fetched([false; Model::FILES])
                .1
                .into_values()
                .collect::<Vec<_>>()
        };
        let (hit, wait) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let cache = T4Caching::builder(Arc::new(remote.process_store()))
            .with_memory_capacity(8 * BLOCK_SIZE_U64)
            .with_disk_file("cache", 8 * BLOCK_SIZE_U64)
            .with_log_file("cache.log")
            .with_multiprocess_sharing()
            .with_test_transport(TestTransport::default())
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_read_policy(PauseFirstHit(Mutex::new(Some((hit, resume)))))
            .build()
            .unwrap();
        let warm =
            move |cache: &T4Caching| block_on(cache.get_range(&Remote::path(0), 0..size)).unwrap();
        assert_eq!(&warm(&cache), version.bytes());
        let store = cache.cache_store();
        let settle = || {
            store
                .local_cache()
                .unwrap()
                .yield_until_at_rest(10_000)
                .unwrap()
        };
        assert_eq!(settle().len(), 4);
        let reader = cache.clone();
        let old = thread::spawn(move || warm(&reader));
        wait.recv().unwrap();
        store.forget_all_paths();
        release.send(()).unwrap();
        assert_eq!(&old.join().unwrap(), version.bytes());
        assert_eq!(counts(), [1, 2, 2, 2]);
        assert_eq!(&warm(&cache), version.bytes());
        assert_eq!(counts(), [2, 3, 3, 3]);
        assert_eq!(settle().len(), 4);
        assert_eq!(&warm(&cache), version.bytes());
        assert_eq!(counts(), [2, 3, 3, 3]);
    });
}

#[test]
fn listed_reads_on_a_closed_client_fetch_directly() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(2, &Shutdown { process: 1 });
        for step in 3..=5 {
            run.apply(
                step,
                &ReadListed {
                    process: 1,
                    file: 0,
                    stale: false,
                    range: 1..32,
                },
            );
        }
        assert_eq!(run.fetch_counts(), [3]);
        let read = Read {
            process: 0,
            read: ScenarioRead::new(0, None),
        };
        run.apply(6, &read);
        run.apply(7, &read);
        assert_eq!(run.fetch_counts(), [4]);
        run.finish(8);
    });
}

#[test]
fn write_through_can_evict_a_path_or_block_without_a_get() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).write_through();
        for settings in [
            settings.clone().with_tiers(4, 4).with_max_tracked_paths(1),
            settings.on_disk(),
        ] {
            let mut run = ScenarioRun::start(&settings);
            let read = Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            };
            run.apply(
                1,
                &WriteBehind {
                    file: 0,
                    size: Some(64),
                },
            );
            run.apply(2, &read);
            run.apply(
                3,
                &Write {
                    process: 0,
                    file: 1,
                    size: Some(64),
                },
            );
            run.apply(4, &read);
            run.apply(5, &read);
            assert_eq!(run.fetch_counts(), [2]);
            run.finish(6);
        }
    });
}

#[test]
fn a_dropped_read_can_queue_a_retirement_after_the_shutdown_barrier() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2);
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
            &Spawn {
                process: 1,
                action: SpawnAction::Shutdown,
            },
        );
        run.apply(3, &Settle);
        run.apply(
            4,
            &DropMidRead {
                process: 1,
                read: ScenarioRead::new(0, None),
                polls: 1,
            },
        );
        run.apply(5, &Join);
        run.finish(6);
    });
}

#[test]
fn listed_disk_read_failure_counts_once_at_consumption() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(64, 64).on_disk();
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        let read = Read {
            process: 0,
            read: ScenarioRead::new(0, None),
        };
        run.apply(2, &read);
        run.apply(3, &DiskFault(SharedDiskFault::Read));
        run.apply(
            4,
            &ReadListed {
                process: 0,
                file: 0,
                stale: false,
                range: 0..64,
            },
        );
        assert_eq!(run.fetch_counts(), [2]);
        run.apply(5, &read);
        assert_eq!(run.fetch_counts(), [3]);
        run.apply(6, &read);
        assert_eq!(run.fetch_counts(), [3]);
        run.finish(7);
    });
}

#[test]
fn log_failure_can_close_admission_inside_a_batch() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(64, 64).on_disk();
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(2, &DiskFault(SharedDiskFault::Log));
        run.apply(
            3,
            &ReadAtOnce {
                process: 0,
                reads: vec![ScenarioRead::new(0, None); 3],
            },
        );
        assert!(run.append_failed());
        assert_eq!(run.fetch_counts(), [3]);
        run.finish(4);
    });
}

#[test]
fn move_files_preserves_the_log_failure_during_join() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(64, 64).on_disk();
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(2, &DiskFault(SharedDiskFault::Log));
        run.apply(3, &HoldGets { process: 0 });
        for step in 4..=6 {
            run.apply(
                step,
                &Spawn {
                    process: 0,
                    action: SpawnAction::Read(ScenarioRead::new(0, None)),
                },
            );
        }
        run.apply(7, &MoveFiles { files: vec![0] });
        assert!(!run.append_failed());
        // Concurrent reads can share a GET before the writer fails.
        assert!(run.fetched_blocks() > 0);
        assert_eq!(run.extra_gets(), run.fetched_blocks() as usize);
        run.finish(8);
    });
}

#[test]
fn missing_client_read_overflows_a_disconnected_forget() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2)
            .with_tiers(64, 64)
            .with_max_tracked_paths(1);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &Drop { process: 0 });
        run.apply(
            2,
            &ForgetUnsynced {
                process: 1,
                file: 1,
                all: false,
            },
        );
        run.apply(3, &Restart { process: 0 });
        run.apply(
            4,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        let warm = Read {
            process: 0,
            read: ScenarioRead::new(0, None),
        };
        run.apply(5, &warm);
        assert_eq!(run.fetch_counts(), [1]);
        run.apply(
            6,
            &Read {
                process: 1,
                read: ScenarioRead::new(2, None),
            },
        );
        run.apply(7, &warm);
        assert_eq!(run.fetch_counts(), [2]);
        run.finish(8);
    });
}

#[test]
fn closed_client_outbox_overflow_retires_an_unrelated_warm_path() {
    use SharedOperation::*;
    for operation in [
        List {
            process: 1,
            delimiter: true,
        },
        ReadAtOnce {
            process: 1,
            reads: vec![ScenarioRead::new(1, None), ScenarioRead::new(2, None)],
        },
    ] {
        TestSchedule::once(move || {
            let settings = SharedSettings::new(2)
                .with_tiers(64, 64)
                .with_max_tracked_paths(1);
            let mut run = ScenarioRun::start(&settings);
            run.apply(1, &Shutdown { process: 1 });
            for file in 0..3 {
                run.apply(
                    file + 2,
                    &WriteBehind {
                        file,
                        size: Some(64),
                    },
                );
            }
            let warm = Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            };
            run.apply(5, &warm);
            assert_eq!(run.fetch_counts(), [1]);
            run.apply(6, &operation);
            run.apply(7, &warm);
            assert_eq!(run.fetch_counts(), [2]);
            run.finish(8);
        });
    }
}

#[test]
fn client_heap_output_limit_can_force_a_listed_get() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2)
            .with_tiers(64, 64)
            .with_region_bytes(BLOCK_SIZE_U64);
        let mut run = ScenarioRun::start(&settings);
        let size = 8 * BLOCK_SIZE_U64;
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(size),
            },
        );
        run.apply(2, &HoldGets { process: 1 });
        for step in 3..8 {
            run.apply(
                step,
                &Spawn {
                    process: 1,
                    action: SpawnAction::ReadListed {
                        file: 0,
                        stale: false,
                        range: 0..size,
                    },
                },
            );
            assert_eq!(run.uncached_reads(0, 0), if step == 7 { 5 } else { 0 });
        }
        run.apply(8, &Settle);
        run.apply(9, &Join);
        assert_eq!(run.fetch_counts(), [2; 8]);
        run.finish(10);
    });
}

#[test]
fn held_region_forces_a_small_listed_read_over_the_heap_limit() {
    TestSchedule::once(|| check_held_region(Some(8 * BLOCK_SIZE_U64)));
}

#[test]
fn heap_output_includes_a_read_before_file_creation_or_growth() {
    for initial in [None, Some(64)] {
        TestSchedule::once(move || check_held_region(initial));
    }
}

fn check_held_region(initial: Option<u64>) {
    use SharedOperation::*;
    let region = 2 * BLOCK_SIZE_U64;
    let settings = SharedSettings::new(2)
        .with_tiers(64, 64)
        .with_region_bytes(region);
    let mut run = ScenarioRun::start(&settings);
    run.apply(
        1,
        &WriteBehind {
            file: 0,
            size: Some(region),
        },
    );
    // Warm both blocks before the client holds half of its region.
    run.apply(
        2,
        &Read {
            process: 0,
            read: ScenarioRead::new(0, None),
        },
    );
    run.apply(
        3,
        &Hold {
            process: 1,
            read: ScenarioRead::new(0, Some(GetRange::Bounded(0..BLOCK_SIZE_U64))),
        },
    );
    assert_eq!(run.fetch_counts(), [1, 1]);
    assert!(
        run.process_cache(1)
            .cache_store()
            .owner_connection()
            .unwrap()
            .region_holds(run.last_slice())
    );
    if initial.is_some() {
        run.apply(
            4,
            &WriteBehind {
                file: 1,
                size: initial,
            },
        );
    }
    run.apply(5, &HoldGets { process: 1 });
    let reader = Spawn {
        process: 1,
        action: SpawnAction::Read(ScenarioRead::new(1, None)),
    };
    let size = 8 * BLOCK_SIZE_U64;
    if initial == Some(size) {
        run.apply(6, &reader);
    } else {
        // The first StartRead sees the new size even if the file was absent at spawn.
        let (release, wait) = mpsc::channel();
        run.before_next_spawn(move |_| wait.recv().unwrap());
        run.apply(6, &reader);
        run.apply(
            7,
            &WriteBehind {
                file: 1,
                size: Some(size),
            },
        );
        release.send(()).unwrap();
    }
    for step in 8..=10 {
        run.apply(step, &reader);
    }
    run.apply(11, &Settle);
    run.apply(
        12,
        &Spawn {
            process: 1,
            action: SpawnAction::ReadListed {
                file: 0,
                stale: false,
                range: 0..region,
            },
        },
    );
    assert_eq!(run.uncached_reads(0, 0), 1);
    assert_eq!(run.uncached_reads(1, 0), 0);
    run.apply(13, &Settle);
    run.apply(14, &Join);
    let counts = run.fetch_counts();
    assert_eq!(&counts[..2], &[2, 2]);
    assert_eq!(&counts[2..], &[1; 8]);
    run.finish(15);
}

#[test]
fn dropped_client_forgets_expire_when_the_session_closes() {
    use SharedOperation::*;
    for (drop_client, all) in [
        (Drop { process: 1 }, false),
        (Kill { process: 1 }, true),
        (
            DropMidRead {
                process: 1,
                read: ScenarioRead::new(1, None),
                polls: 1,
            },
            false,
        ),
    ] {
        TestSchedule::check(move || {
            let settings = SharedSettings::new(2).with_tiers(64, 64).congested_ipc();
            let mut run = ScenarioRun::start(&settings);
            for file in 0..2 {
                run.apply(
                    file + 1,
                    &WriteBehind {
                        file,
                        size: Some(64),
                    },
                );
            }
            let reader = |file| Spawn {
                process: 0,
                action: SpawnAction::Read(ScenarioRead::new(file, None)),
            };
            run.apply(
                3,
                &Spawn {
                    process: 0,
                    action: SpawnAction::KnownSize { file: 1 },
                },
            );
            run.apply(
                4,
                &ForgetUnsynced {
                    process: 1,
                    file: 0,
                    all,
                },
            );
            run.apply(5, &drop_client);
            run.apply(6, &reader(0));
            assert_eq!(run.uncached_reads(0, 0), 1);
            run.apply(7, &reader(1));
            assert_eq!(run.uncached_reads(1, 0), usize::from(all));
            run.apply(8, &Join);
            run.apply(9, &reader(0));
            assert_eq!(run.uncached_reads(0, 0), 0);
            run.apply(10, &Join);
            run.finish(11);
        });
    }
}

#[test]
fn delayed_client_forget_overlaps_later_owner_reads() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2)
            .with_tiers(64, 64)
            .on_disk()
            .congested_ipc();
        let mut run = ScenarioRun::start(&settings);
        for file in 0..2 {
            run.apply(
                file + 1,
                &WriteBehind {
                    file,
                    size: Some(64),
                },
            );
        }
        run.apply(
            3,
            &Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            },
        );
        run.apply(
            4,
            &ForgetUnsynced {
                process: 1,
                file: 0,
                all: false,
            },
        );
        let client = run.process_cache(1).cache_store();
        assert_eq!(client.unconfirmed_retirements(), 1);
        let reader = |file| Spawn {
            process: 0,
            action: SpawnAction::Read(ScenarioRead::new(file, None)),
        };
        run.apply(5, &reader(0));
        run.apply(6, &reader(1));
        assert_eq!(run.uncached_reads(0, 0), 1);
        assert_eq!(run.uncached_reads(1, 0), 0);
        block_on(client.sync_forgets());
        run.apply(7, &Tick);
        assert_eq!(client.unconfirmed_retirements(), 0);
        // Only the first read can overlap the forget, even before Join.
        run.apply(8, &reader(0));
        assert_eq!(run.uncached_reads(0, 0), 1);
        run.apply(9, &Join);
        run.finish(10);
    });
}

#[test]
fn client_shutdown_between_windows_keeps_the_tail_pinned() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2)
            .with_tiers(64, 64)
            .with_network_blocks(64);
        let mut run = ScenarioRun::start(&settings);
        let window = 32 * BLOCK_SIZE_U64;
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(window + 64),
            },
        );
        let read = ScenarioRead::new(0, None);
        run.apply(
            2,
            &Read {
                process: 0,
                read: read.clone(),
            },
        );

        // Pause two streams after the first window. Join checks both tails together.
        let client = run.process_cache(1);
        let mut streams = Vec::new();
        for step in 3..=4 {
            run.note_read(1, &read, step, usize::MAX);
            let mut stream = block_on(client.get(&Remote::path(0)))
                .unwrap()
                .into_stream();
            assert_eq!(
                block_on(stream.next()).unwrap().unwrap().len() as u64,
                window
            );
            streams.push(stream);
        }
        run.apply(
            5,
            &Spawn {
                process: 0,
                action: SpawnAction::KnownSize { file: 0 },
            },
        );
        run.apply(6, &Shutdown { process: 1 });
        for mut stream in streams {
            assert_eq!(block_on(stream.next()).unwrap().unwrap().len(), 64);
        }
        assert_eq!(run.uncached_reads(0, 31), 0);
        assert_eq!(run.uncached_reads(0, 32), 2);
        run.apply(7, &Join);
        let counts = run.fetch_counts();
        assert_eq!(&counts[..32], &[1; 32]);
        assert_eq!(counts[32], 3);
        run.finish(8);
    });
}

#[test]
fn connected_cache_rejects_unexplained_gets() {
    use SharedOperation::*;
    let settings = SharedSettings::new(2)
        .with_tiers(64, 64)
        .with_region_bytes(BLOCK_SIZE_U64);
    let timed = settings
        .clone()
        .with_in_flight_wait_timeout(Duration::from_secs(2));
    for settings in [
        settings.clone(),
        timed.clone(),
        settings.with_custom_reads(),
        timed.with_custom_reads(),
    ] {
        TestSchedule::once_panics(
            "fetched 2 times, 0 extra GETs and 0 disruptions",
            move || {
                let mut run = ScenarioRun::start(&settings);
                run.apply(
                    1,
                    &WriteBehind {
                        file: 0,
                        size: Some(64),
                    },
                );
                let read = ReadListed {
                    process: 1,
                    file: 0,
                    stale: false,
                    range: 0..64,
                };
                run.apply(2, &read);
                run.apply(3, &read);
                assert_eq!(run.fetch_counts(), [1]);
                // The owner's first plan never races, even with a custom policy.
                run.process_cache(0).cache_store().forget_all_paths();
                run.apply(
                    4,
                    &ReadListed {
                        process: 0,
                        file: 0,
                        stale: false,
                        range: 0..64,
                    },
                );
            },
        );
    }
}

#[test]
fn overlap_without_an_expired_wait_does_not_permit_a_retry() {
    use SharedOperation::*;
    TestSchedule::once_panics("fetched 2 times, 0 extra GETs and 0 disruptions", || {
        let settings = SharedSettings::new(2)
            .with_tiers(4, 4)
            .with_network_blocks(2)
            .with_in_flight_wait_timeout(Duration::from_secs(3600));
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(2 * BLOCK_SIZE_U64),
            },
        );
        let read = ScenarioRead::new(0, Some(GetRange::Bounded(0..64)));
        let next = ScenarioRead::new(0, Some(GetRange::Offset(BLOCK_SIZE_U64)));
        run.apply(
            2,
            &Read {
                process: 0,
                read: read.clone(),
            },
        );
        run.process_cache(0).cache_store().forget_all_paths();
        // Neither a claim nor a merged GET can expire before the deadline.
        run.apply(
            3,
            &ReadAtOnce {
                process: 0,
                reads: vec![read.clone(), read, next],
            },
        );
    });
}

#[test]
fn a_timeout_cannot_explain_a_duplicate_outside_a_merge() {
    use SharedOperation::*;
    let message = "fetched 2 times, 0 extra GETs and 0 disruptions";
    // One block of capacity, separate queues, or a duplicate on the sender.
    for (capacity, peer, duplicate) in [(1, 0, 0), (2, 1, 0), (2, 0, 1)] {
        TestSchedule::once_panics(message, move || {
            let settings = SharedSettings::new(2)
                .with_tiers(4, 4)
                .with_network_blocks(capacity)
                .with_in_flight_wait_timeout(Duration::from_secs(2));
            let mut run = ScenarioRun::start(&settings);
            let read = |block: u64| {
                let start = block * BLOCK_SIZE_U64;
                ScenarioRead::new(0, Some(GetRange::Bounded(start..start + 64)))
            };
            run.apply(
                1,
                &WriteBehind {
                    file: 0,
                    size: Some(2 * BLOCK_SIZE_U64),
                },
            );
            run.apply(
                2,
                &Read {
                    process: 0,
                    read: read(duplicate),
                },
            );
            run.process_cache(0).cache_store().forget_all_paths();
            for (block, process) in [0, peer].into_iter().enumerate() {
                run.apply(
                    3 + block,
                    &Spawn {
                        process,
                        action: SpawnAction::Read(read(block as u64)),
                    },
                );
            }
            run.apply(5, &Tick);
            run.apply(6, &Tick);
            run.apply(7, &Join);
        });
    }
}

#[test]
fn a_wide_plan_cannot_bank_a_cold_outer_block() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4).with_custom_reads();
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(BLOCK_SIZE_U64 + 64),
            },
        );
        run.apply(
            2,
            &ReadListed {
                process: 0,
                file: 0,
                stale: false,
                range: 0..64,
            },
        );
        assert_eq!(run.fetch_counts(), [1, 1]);
        assert_eq!(run.extra_gets(), 0);
        run.finish(3);
    });
}

#[test]
fn a_wide_plan_can_fetch_a_cached_neighbor() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4).with_custom_reads();
        let mut run = ScenarioRun::start(&settings);
        let listed = |process, file, range| ReadListed {
            process,
            file,
            stale: false,
            range,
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
            &WriteBehind {
                file: 1,
                size: Some(BLOCK_SIZE_U64 + 64),
            },
        );
        // The owner's second plan races only the first block.
        run.apply(3, &listed(0, 0, 0..64));
        run.apply(4, &listed(0, 1, 0..64));
        assert_eq!(run.fetch_counts(), [1, 1]);
        // The client's first plan widens the tail to include the cached block.
        run.apply(5, &listed(1, 1, BLOCK_SIZE_U64..BLOCK_SIZE_U64 + 64));
        assert_eq!(run.fetch_counts(), [1, 2, 1]);
        assert_eq!(run.extra_gets(), 1);
        run.finish(6);
    });
}

#[test]
fn timeout_allows_one_replacement_for_a_stalled_get() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2)
            .with_tiers(4, 4)
            .with_in_flight_wait_timeout(Duration::from_secs(2));
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        for process in 0..2 {
            run.apply(2 + process * 2, &HoldGets { process });
            run.apply(
                3 + process * 2,
                &Spawn {
                    process,
                    action: SpawnAction::ReadListed {
                        file: 0,
                        stale: false,
                        range: 0..64,
                    },
                },
            );
            // The client can reach its GET gate only after the owner's claim expires.
            run.wait_for_held_gets(process, 1);
        }
        run.apply(6, &Join);
        assert_eq!(run.fetch_counts(), [2]);
        assert_eq!(run.extra_gets(), 1);
        run.finish(7);
    });
}

#[test]
fn a_joined_get_can_time_out_and_retry_its_lower_block() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let size = 2 * BLOCK_SIZE_U64;
        let settings = SharedSettings::new(2)
            .with_tiers(64, 64)
            .with_network_blocks(2)
            .with_in_flight_wait_timeout(Duration::from_secs(2));
        let mut run = ScenarioRun::start(&settings);
        let spawn = |file, range| Spawn {
            process: 0,
            action: SpawnAction::ReadListed {
                file,
                stale: false,
                range,
            },
        };
        for file in 0..2 {
            run.apply(
                file + 1,
                &WriteBehind {
                    file,
                    size: Some(size),
                },
            );
        }
        // File 1 fills the network byte limit while the adjacent GETs queue.
        run.apply(3, &HoldGets { process: 0 });
        run.apply(4, &spawn(1, 0..size));
        run.wait_for_held_gets(0, 1);
        run.apply(5, &spawn(0, 0..64));
        run.apply(6, &spawn(0, BLOCK_SIZE_U64..BLOCK_SIZE_U64 + 64));
        // The ticker admits the merged GET, then the lower reader's separate retry.
        run.wait_for_held_gets(0, 3);
        run.apply(7, &Join);
        assert_eq!(run.fetch_counts(), [2, 1, 1, 1]);
        assert_eq!(run.extra_gets(), 1);
        run.finish(8);
    });
}

#[test]
fn rearmed_log_fault_survives_a_restart() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(64, 64).on_disk();
        let mut run = ScenarioRun::start(&settings);
        let batch = ReadAtOnce {
            process: 0,
            reads: vec![ScenarioRead::new(0, None); 4],
        };
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(2, &DiskFault(SharedDiskFault::Log));
        run.apply(3, &batch);
        assert!(run.append_failed());
        run.apply(4, &DiskFault(SharedDiskFault::Log));
        run.apply(5, &Restart { process: 0 });
        assert!(!run.append_failed());
        run.apply(6, &batch);
        assert!(run.append_failed());
        assert_eq!(run.fetch_counts(), [8]);
        run.finish(7);
    });
}

#[test]
fn log_fault_covers_parked_reads_before_client_takeover() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(64, 64).on_disk();
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(2, &DiskFault(SharedDiskFault::Log));
        run.apply(3, &HoldGets { process: 0 });
        for step in 4..=7 {
            run.apply(
                step,
                &Spawn {
                    process: 0,
                    action: SpawnAction::Read(ScenarioRead::new(0, None)),
                },
            );
        }
        run.apply(8, &Drop { process: 0 });
        assert!(!run.append_failed());
        assert_eq!(run.uncached_reads(0, 0), 4);
        // Join releases the GETs. Delay the client until the old writer exits.
        let owner = run
            .process_cache(1)
            .cache_store()
            .owner_connection()
            .unwrap();
        run.before_next_spawn(move |fs| {
            for _ in 0..10_000 {
                if !fs.has_open_files() && owner.owner_gone() {
                    assert!(fs.append_failed());
                    return;
                }
                thread::yield_now();
            }
            panic!("the old owner did not release the cache files");
        });
        run.apply(
            9,
            &Spawn {
                process: 1,
                action: SpawnAction::Read(ScenarioRead::new(0, None)),
            },
        );
        run.apply(10, &Join);
        assert!(run.process_cache(1).cache_store().local_cache().is_some());
        assert!(!run.append_failed());
        assert!(run.extra_gets() > 0);
        run.finish(11);
    });
}

#[test]
fn dropped_client_list_can_overflow_after_spawn() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2)
            .with_tiers(64, 64)
            .with_max_tracked_paths(1);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &Shutdown { process: 1 });
        let (release, wait) = mpsc::channel();
        run.before_next_spawn(move |_| wait.recv().unwrap());
        run.apply(
            2,
            &Spawn {
                process: 1,
                action: SpawnAction::List { delimiter: true },
            },
        );
        run.apply(3, &Drop { process: 1 });
        for file in 0..2 {
            run.apply(
                4 + file,
                &WriteBehind {
                    file,
                    size: Some(64),
                },
            );
        }
        let warm = Read {
            process: 0,
            read: ScenarioRead::new(0, None),
        };
        run.apply(6, &warm);
        release.send(()).unwrap();
        run.apply(7, &Join);
        assert_eq!(run.extra_gets(), 1);
        run.apply(8, &warm);
        assert_eq!(run.fetch_counts(), [2]);
        run.finish(9);
    });
}

#[test]
fn heap_output_includes_a_canceled_disk_read() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let size = 8 * BLOCK_SIZE_U64;
        let settings = SharedSettings::new(2)
            .with_tiers(64, 64)
            .with_region_bytes(BLOCK_SIZE_U64)
            .on_disk();
        let mut run = start_heap_output_scenario(&settings);
        // The canceled read can leave disk work in flight while the listed GETs wait.
        let disk_read = ScenarioRead::new(1, None);
        run.apply(
            3,
            &Read {
                process: 0,
                read: disk_read.clone(),
            },
        );
        assert_eq!(run.fetch_counts(), [1; 8]);
        run.apply(4, &HoldGets { process: 1 });
        for step in 5..=8 {
            run.apply(
                step,
                &Spawn {
                    process: 1,
                    action: SpawnAction::ReadListed {
                        file: 0,
                        stale: false,
                        range: 0..size,
                    },
                },
            );
        }
        assert_eq!(run.uncached_reads(0, 0), 0);
        run.apply(
            9,
            &GiveUp {
                process: 1,
                read: disk_read,
                polls: 3,
            },
        );
        assert_eq!(run.uncached_reads(0, 0), 4);
        assert_eq!(run.uncached_reads(1, 0), 0);
        run.apply(10, &Join);
        run.finish(11);
    });
}

#[test]
fn rearmed_log_fault_expires_on_first_failure_after_takeover() {
    use SharedOperation::*;
    for between_steps in [false, true] {
        TestSchedule::once(move || {
            let settings = SharedSettings::new(2).with_tiers(64, 64).on_disk();
            let mut run = ScenarioRun::start(&settings);
            let batch = |process| ReadAtOnce {
                process,
                reads: vec![ScenarioRead::new(0, None); 4],
            };
            run.apply(
                1,
                &WriteBehind {
                    file: 0,
                    size: Some(64),
                },
            );
            run.apply(2, &DiskFault(SharedDiskFault::Log));
            run.apply(3, &batch(0));
            assert!(run.append_failed());
            run.apply(4, &Drop { process: 0 });
            run.apply(5, &DiskFault(SharedDiskFault::Log));
            assert!(run.append_failed());
            if between_steps {
                // A size probe rebases the log between two reads. Only the first
                // read overlaps the takeover. Both overlap the later failure.
                run.apply(6, &HoldGets { process: 1 });
                run.note_read(1, &ScenarioRead::new(0, None), 6, usize::MAX);
                assert_eq!(run.uncached_reads(0, 0), 0);
                assert_eq!(run.known_size(1, 0), None);
                assert!(!run.append_failed());
                run.apply(
                    7,
                    &Spawn {
                        process: 1,
                        action: SpawnAction::Read(ScenarioRead::new(0, None)),
                    },
                );
                assert_eq!(run.uncached_reads(0, 0), 1);
                assert!(run.log_fault_armed());
            }
            run.apply(8, &batch(1));
            assert!(run.process_cache(1).cache_store().local_cache().is_some());
            assert!(run.append_failed());
            assert!(!run.log_fault_armed());
            if between_steps {
                assert_eq!(run.uncached_reads(0, 0), 6);
            }
            run.finish(9);
        });
    }
}

fn start_heap_output_scenario(settings: &SharedSettings) -> ScenarioRun<'_> {
    let mut run = ScenarioRun::start(settings);
    for file in 0..2 {
        run.apply(
            file + 1,
            &SharedOperation::WriteBehind {
                file,
                size: Some(8 * BLOCK_SIZE_U64),
            },
        );
    }
    run
}

#[test]
fn heap_output_includes_cached_size_before_shrink_or_delete() {
    use SharedOperation::*;
    for size in [None, Some(64)] {
        TestSchedule::once(move || {
            let settings = SharedSettings::new(2)
                .with_tiers(64, 64)
                .with_region_bytes(BLOCK_SIZE_U64);
            let mut run = start_heap_output_scenario(&settings);
            // Cache the old size without a hit on the entire file.
            run.apply(
                3,
                &Read {
                    process: 1,
                    read: ScenarioRead::new(1, Some(GetRange::Bounded(0..64))),
                },
            );
            assert_eq!(run.known_size(1, 1), Some(8 * BLOCK_SIZE_U64));
            run.apply(4, &WriteBehind { file: 1, size });
            run.apply(5, &HoldGets { process: 1 });
            run.apply(
                6,
                &Spawn {
                    process: 1,
                    action: SpawnAction::Read(ScenarioRead::new(1, None)),
                },
            );
            for step in 7..=10 {
                run.apply(
                    step,
                    &Spawn {
                        process: 1,
                        action: SpawnAction::ReadListed {
                            file: 0,
                            stale: false,
                            range: 0..7 * BLOCK_SIZE_U64,
                        },
                    },
                );
                assert_eq!(run.uncached_reads(0, 0), if step == 10 { 4 } else { 0 });
            }
            assert_eq!(run.uncached_reads(1, 0), 0);
            run.finish(11);
        });
    }
}

#[test]
fn a_canceled_client_read_counts_until_quiet() {
    use SharedOperation::*;
    for polls in [0, 3] {
        TestSchedule::once(move || {
            let settings = SharedSettings::new(2)
                .with_tiers(64, 64)
                .with_region_bytes(BLOCK_SIZE_U64);
            let mut run = start_heap_output_scenario(&settings);
            let listed = Spawn {
                process: 1,
                action: SpawnAction::ReadListed {
                    file: 0,
                    stale: false,
                    range: 0..8 * BLOCK_SIZE_U64,
                },
            };
            run.apply(3, &HoldGets { process: 1 });
            run.apply(4, &listed);
            run.apply(
                5,
                &GiveUp {
                    process: 1,
                    read: ScenarioRead::new(1, None),
                    polls,
                },
            );
            for step in 6..=8 {
                run.apply(step, &listed);
            }
            assert_eq!(run.uncached_reads(0, 0), if polls == 0 { 0 } else { 4 });
            assert_eq!(run.uncached_reads(1, 0), 0);
            run.apply(9, &Join);
            for step in 10..=13 {
                run.apply(step, &listed);
            }
            assert_eq!(run.uncached_reads(0, 0), 0);
            run.apply(
                14,
                &DropMidRead {
                    process: 1,
                    read: ScenarioRead::new(1, None),
                    polls,
                },
            );
            assert_eq!(run.uncached_reads(0, 0), if polls == 0 { 0 } else { 4 });
            assert_eq!(run.uncached_reads(1, 0), 0);
            run.finish(15);
        });
    }
}

#[test]
fn warm_reads_below_the_bypass_threshold_still_fill_the_cache() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let mut settings = SharedSettings::new(2);
        settings.bypass_below = 8192;
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        let mut read = ScenarioRead::new(0, None);
        read.intent = Some(ReadIntent::Warm);
        run.apply(
            2,
            &Spawn {
                process: 1,
                action: SpawnAction::Read(read.clone()),
            },
        );
        assert_eq!(run.uncached_reads(0, 0), 0);
        run.apply(3, &Join);
        run.apply(4, &Read { process: 1, read });
        assert_eq!(run.fetch_counts(), vec![1]);
        run.finish(5);
    });
}
