use super::*;
use crate::io::sync::mpsc;
use crate::io::test_schedule::TestSchedule;

#[test]
fn completed_read_advances_the_floor_before_join() {
    TestSchedule::once(|| {
        let settings = SharedSettings::new(1);
        let mut run = ScenarioRun::start(&settings);
        let read = ScenarioRead::new(0, None);
        let write = |size| SharedOperation::WriteBehind {
            file: 0,
            size: Some(size),
        };
        run.carry_out(1, &write(64));
        let source = run.remote.process_store();
        let old = block_on(read.answer(&source));
        let (release, wait) = mpsc::channel();
        run.before_next_spawn(move |_| wait.recv().unwrap());
        run.carry_out(
            2,
            &SharedOperation::Spawn {
                process: 0,
                action: SpawnAction::Read(read.clone()),
            },
        );
        run.carry_out(3, &write(128));
        let flush = run.begin_read(0).unwrap();
        let new = block_on(read.answer(&run.process_cache(0)));
        run.check_and_record_answer(&flush, &read, run.read_bounds(0, 0, 4), &new, true);

        let regression = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run.check_and_record_answer(&flush, &read, run.read_bounds(0, 0, 5), &old, true);
        }));
        assert!(regression.is_err());
        let earlier = &run.spawned[0].start;
        let bounds = ReadBounds {
            since: earlier.witnessed,
            retired: earlier.floor,
            started: earlier.started,
            completed: 5,
        };
        let earlier = earlier.flush;
        run.check_and_record_answer(&earlier, &read, bounds, &old, true);
        assert_eq!(run.process(0).unwrap().witnessed[0], 3);
        release.send(()).unwrap();
        run.join_spawned();
        assert_eq!(run.process(0).unwrap().witnessed[0], 3);
    });
}

#[test]
fn only_a_client_barrier_after_shutdown_can_excuse_log_loss() {
    use SharedOperation::*;
    for barrier in [
        Shutdown { process: 1 },
        Spawn {
            process: 1,
            action: SpawnAction::Shutdown,
        },
        CancelShutdown {
            process: 1,
            polls: 255,
        },
    ] {
        TestSchedule::once(move || {
            let settings = SharedSettings::new(3).on_disk();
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
                &WriteBehind {
                    file: 1,
                    size: Some(100),
                },
            );
            run.apply(
                4,
                &ForgetUnsynced {
                    process: 1,
                    file: 1,
                    all: false,
                },
            );
            run.apply(5, &Shutdown { process: 0 });
            run.apply(6, &read);
            run.apply(
                7,
                &KnownSize {
                    process: 2,
                    file: 0,
                },
            );
            run.apply(8, &Drop { process: 2 });
            run.apply(
                9,
                &Forget {
                    process: 2,
                    file: 0,
                },
            );
            assert!(!run.process(0).unwrap().can_lose_log(&run.file_system));
            assert_ne!(run.process(1).unwrap().unconfirmed(), 0);
            assert_eq!(run.model.floor(1), 0);
            run.apply(10, &barrier);
            run.apply(11, &Join);
            assert!(run.process(0).unwrap().retirement_after_shutdown);
            let client = run.process(1).unwrap();
            assert!(!client.retirement_after_shutdown);
            assert!(client.shutdown);
            assert_eq!(run.model.floor(1), 3);
            assert_eq!(client.unconfirmed(), 0);
            run.finish(12);
        });
    }
}

#[test]
fn held_client_slices_leave_a_transport_reserve_across_owner_rounds() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let page = crate::PAGE_SIZE_U64;
        let settings = SharedSettings::new(2).with_region_bytes(16 * page);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(BLOCK_SIZE_U64),
            },
        );
        run.apply(
            2,
            &Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            },
        );
        for i in 0..18 {
            let range = i * page + 19..(i + 1) * page;
            run.apply(
                i as usize + 3,
                &Hold {
                    process: 1,
                    read: ScenarioRead::new(0, Some(object_store::GetRange::Bounded(range))),
                },
            );
            let owner = run
                .process(1)
                .unwrap()
                .cache
                .cache_store()
                .owner_connection()
                .unwrap();
            assert_eq!(
                owner.region_holds(&run.slices.last().unwrap().bytes),
                i < 14
            );
        }
        assert_eq!(run.slices.len(), 18);
        run.apply(21, &Drop { process: 0 });
        run.apply(22, &Drop { process: 1 });
        run.apply(23, &CheckHeld);
        run.finish(24);
    });
}

#[test]
fn overlapping_shutdown_requires_the_earlier_retirement_receipt() {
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
        let forget = ForgetUnsynced {
            process: 1,
            file: 0,
            all: false,
        };
        run.apply(2, &forget);
        let mut missing = run.barrier(1);
        missing.overlapped = true;
        // Coalesce a second forget on the same path. The count alone cannot distinguish them.
        run.apply(3, &forget);
        let rejected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run.finish_shutdown(1, missing, Ok(()), None);
        }));
        assert!(
            rejected.is_err(),
            "accepted a shutdown without the first receipt"
        );

        // A real shutdown confirms both. Another forget after disconnect stays in the outbox.
        let mut barrier = run.barrier(1);
        barrier.overlapped = true;
        let result = block_on(run.process(1).unwrap().cache.shutdown());
        run.apply(4, &forget);
        assert_ne!(run.process(1).unwrap().unconfirmed(), 0);
        run.finish_shutdown(1, barrier, result, None);
        assert_eq!(run.model.floor(0), 1);
        run.finish(5);
    });
}

#[test]
fn closed_client_retries_compatible_conditional_retirements_on_warm_metadata() {
    use SharedOperation::*;
    for not_modified in [false, true] {
        TestSchedule::once(move || {
            let settings = SharedSettings::new(2);
            let mut run = ScenarioRun::start(&settings);
            run.apply(
                1,
                &WriteBehind {
                    file: 0,
                    size: Some(64),
                },
            );
            let path = Remote::path(0);
            let client = run.process(1).unwrap().cache.clone();
            let meta = block_on(client.head(&path)).unwrap();
            run.apply(2, &Shutdown { process: 1 });
            run.apply(3, &Drop { process: 0 });
            let options = GetOptions::new().with_head(true);
            let options = if not_modified {
                options.with_if_none_match(meta.e_tag.clone())
            } else {
                options.with_if_match(Some("wrong"))
            };
            let error = block_on(client.get_opts(&path, options)).unwrap_err();
            assert!(matches!(
                (not_modified, error),
                (true, object_store::Error::NotModified { .. })
                    | (false, object_store::Error::Precondition { .. })
            ));
            let store = client.cache_store();
            assert!(store.shared_role().unwrap().client_closed());
            let target = store
                .shared_role()
                .unwrap()
                .unconfirmed_generation()
                .unwrap();
            run.apply(4, &Restart { process: 0 });
            let before = run.slots[1].store.observations();
            if not_modified {
                assert_eq!(block_on(client.head(&path)).unwrap(), meta);
            } else {
                assert_eq!(block_on(client.open(&path)).unwrap().meta(), &meta);
            }
            assert_eq!(before, run.slots[1].store.observations());
            assert_eq!(store.confirmed_generation(), target);
            assert!(store.owner_connection().is_none());
            run.finish(5);
        });
    }
}

#[test]
fn adapter_reads_confirm_the_snapshot_before_return() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(5),
            },
        );
        run.apply(2, &Shutdown { process: 1 });
        let client = &run.process(1).unwrap().cache;
        let store = client.cache_store();
        let path = Remote::path(0);
        let remote = &run.slots[1].store;
        let meta = block_on(remote.head(&path)).unwrap();
        // The first successful pinned GET promotes a hint and queues its own retirement.
        let listed = client.open_listed(meta.clone());
        assert_eq!(block_on(listed.read(0..5, None)).unwrap().len(), 5);
        assert_ne!(store.confirmed_generation(), 0);
        assert_eq!(store.unconfirmed_retirements(), 0);

        let mut answer = block_on(remote.get(&path)).unwrap();
        // No body poll or StartRead can confirm these metadata-only paths.
        let before = remote.observations();
        answer.meta.e_tag = None;
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        assert_eq!(block_on(client.head(&path)).unwrap(), answer.meta);
        assert_eq!(store.unconfirmed_retirements(), 0);

        answer.meta = meta.clone();
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        let options = GetOptions::new()
            .with_if_match(meta.e_tag.clone())
            .with_range(Some(meta.size..meta.size + 1));
        assert!(matches!(
            block_on(client.get_opts(&path, options)),
            Err(object_store::Error::Generic { .. })
        ));
        assert_eq!(store.unconfirmed_retirements(), 0);

        answer.meta.e_tag = None;
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        assert_eq!(block_on(client.open(&path)).unwrap().meta(), &answer.meta);
        assert_eq!(store.unconfirmed_retirements(), 0);

        answer.meta = meta;
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        assert!(block_on(client.get_ranges(&path, &[0..0, 1..2])).is_err());
        assert_eq!(store.unconfirmed_retirements(), 0);
        assert_eq!(remote.observations(), before);

        // An empty range reaches the origin. Its range error cannot flush a retirement.
        answer.meta.e_tag = None;
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        assert!(block_on(client.get_range(&path, 0..0)).is_err());
        assert_eq!(store.unconfirmed_retirements(), 0);
        assert_eq!(remote.observations(), before + 1);
        assert!(store.shared_role().unwrap().client_closed());
        run.finish(3);
    });
}

#[test]
fn a_cold_range_confirms_a_replacement_after_the_head_barrier() {
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &SharedOperation::WriteBehind {
                file: 0,
                size: Some(5),
            },
        );
        let client = &run.process(1).unwrap().cache;
        let store = client.cache_store();
        let path = Remote::path(0);
        let mut answer = block_on(run.slots[1].store.get(&path)).unwrap();
        let mut read = Box::pin(client.get_range(&path, 0..0));
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(client.verified_file(&path).is_some());
        block_on(store.sync_forgets());
        answer.meta.e_tag = None;
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        assert!(block_on(read).is_err());
        assert_eq!(store.unconfirmed_retirements(), 0);
        run.finish(2);
    });
}

#[test]
fn a_cold_open_uses_newer_metadata_for_the_same_bytes() {
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &SharedOperation::WriteBehind {
                file: 0,
                size: Some(5),
            },
        );
        let client = &run.process(1).unwrap().cache;
        let path = Remote::path(0);
        let mut answer = block_on(run.slots[1].store.get(&path)).unwrap();
        let mut open = Box::pin(client.open(&path));
        assert!(
            open.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let first = client.verified_file(&path).unwrap();
        answer.meta.version = Some("newer".into());
        client.remember_without_sync(&path, &answer);
        assert!(first.is_live_verified());
        assert_eq!(client.verified_file(&path).unwrap().meta(), &answer.meta);
        assert_eq!(block_on(open).unwrap().meta(), &answer.meta);
        run.finish(2);
    });
}

#[test]
fn a_stream_error_confirms_the_same_generation_as_a_warm_read() {
    use std::num::NonZeroUsize;

    use futures_util::StreamExt;

    use crate::cache::storage::PathRetirement;
    use crate::cache::t4_caching::known_files::KnownFiles;

    TestSchedule::once(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &SharedOperation::WriteBehind {
                file: 0,
                size: Some(5),
            },
        );
        let store = run.process(1).unwrap().cache.cache_store();
        let known = Arc::new(KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store)));
        let path = Remote::path(0);
        let remote = &run.slots[1].store;
        let mut answer = block_on(remote.get(&path)).unwrap();
        let file = known.remember_answer(&path, &answer, &known.before(&path));
        block_on(file.sync_retirement(&store));
        let before = store.confirmed_generation();
        let conditions = GetOptions::new().with_if_match(Some("wrong"));
        let error = block_on(remote.get_opts(&path, conditions.clone())).unwrap_err();
        answer.payload = object_store::GetResultPayload::Stream(
            futures_util::stream::once(async move { Err(error) }).boxed(),
        );
        let observed = known.observe_answer_stream(&path, conditions, answer);
        assert!(matches!(
            block_on(observed.bytes()),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(store.confirmed_generation(), before + 1);

        // A second barrier also drains this unrelated path.
        let later = store.forget_path(b"other", PathRetirement::All);
        block_on(file.sync_retirement(&store));
        assert_eq!(store.confirmed_generation(), later - 1);
        assert_eq!(store.unconfirmed_retirements(), 1);
        run.finish(2);
    });
}

#[test]
fn self_rename_leaves_no_live_version_at_the_retirement_floor() {
    use SharedOperation::*;
    TestSchedule::once_panics("known size 64 of file 0 predates floor 2", || {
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
            &Rename {
                process: 1,
                from: 0,
                to: 0,
                if_not_exists: false,
            },
        );
        assert_eq!(run.floor(0), 2);
        run.model.check_size(0, run.floor(0), 0, 64);
    });
}

#[test]
fn a_concurrent_list_only_witnesses_verified_entries() {
    use SharedOperation::*;

    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_max_tracked_paths(1);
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
            &Spawn {
                process: 1,
                action: SpawnAction::List { delimiter: true },
            },
        );
        run.apply(4, &Join);
        assert_eq!(run.witnessed(1, 0), 0);
        assert_eq!(run.witnessed(1, 1), 2);
        run.finish(5);
    });
}

#[test]
fn concurrent_forwarded_match_only_witnesses_the_returned_version() {
    use SharedOperation::*;

    use super::super::Condition;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        let write = |size| WriteBehind {
            file: 0,
            size: Some(size),
        };
        run.apply(1, &write(64));
        run.apply(2, &write(128));
        run.apply(
            3,
            &Spawn {
                process: 1,
                action: SpawnAction::KnownSize { file: 0 },
            },
        );
        run.apply(
            4,
            &ConditionalRead {
                process: 1,
                file: 0,
                kind: Condition::Match,
                head: false,
            },
        );
        assert_eq!(run.witnessed(1, 0), 2);
        assert_eq!(run.process(1).unwrap().pending[0], 0);
        run.apply(5, &Join);
        run.sync(1);
        assert_eq!(run.floor(0), 0);
        run.finish(6);
    });
}

#[test]
fn aborted_uploads_and_create_conflicts_do_not_flush_a_disconnected_client() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).on_disk();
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
        run.apply(3, &Drop { process: 0 });
        run.apply(4, &Restart { process: 0 });
        run.apply(
            5,
            &Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            },
        );
        run.apply(6, &Shutdown { process: 0 });
        run.apply(
            7,
            &ForgetUnsynced {
                process: 1,
                file: 0,
                all: false,
            },
        );
        assert!(!run.process(1).unwrap().connected());
        assert_ne!(run.process(1).unwrap().unconfirmed(), 0);
        for (i, operation) in [
            PutMultipart {
                process: 1,
                file: 0,
                size: 64,
                abort: true,
            },
            Copy {
                process: 1,
                from: 1,
                to: 0,
                if_not_exists: true,
            },
            Rename {
                process: 1,
                from: 1,
                to: 0,
                if_not_exists: true,
            },
        ]
        .iter()
        .enumerate()
        {
            run.apply(8 + i, operation);
            assert!(!run.retirement_after_shutdown(0), "{operation:?}");
            assert_ne!(run.process(1).unwrap().unconfirmed(), 0);
        }
        run.apply(11, &Drop { process: 1 });
        run.finish(12);
    });
}

#[test]
fn spawned_forget_can_reach_the_owner_after_reconnection() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).on_disk();
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &Drop { process: 0 });
        run.apply(2, &Restart { process: 0 });
        assert!(!run.process(1).unwrap().connected());
        run.apply(
            3,
            &Spawn {
                process: 1,
                action: SpawnAction::ForgetUnsynced {
                    file: 0,
                    all: false,
                },
            },
        );
        let owner = run.local_owner().unwrap();
        assert!(!run.spawned_can_flush(owner));
        run.apply(
            4,
            &KnownSize {
                process: 1,
                file: 0,
            },
        );
        assert!(run.process(1).unwrap().connected());
        run.apply(5, &Shutdown { process: 0 });
        assert!(run.retirement_after_shutdown(0));
        run.apply(6, &Join);
        run.finish(7);
    });
}

#[test]
fn takeover_retires_the_client_outbox_after_join() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_max_tracked_paths(1);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(2, &Drop { process: 0 });
        run.apply(
            3,
            &Spawn {
                process: 1,
                action: SpawnAction::Read(ScenarioRead::new(0, None)),
            },
        );
        assert!(run.outboxes.contains_key(&(1, 0)));
        run.apply(4, &Join);
        assert_eq!(run.local_owner(), Some((1, 0)));
        assert!(run.outboxes.is_empty());
        let before = run.disruptions.len();
        for file in 1..3 {
            run.apply(
                4 + file,
                &Read {
                    process: 1,
                    read: ScenarioRead::new(file, None),
                },
            );
        }
        assert_eq!(run.disruptions.len(), before);
        run.finish(7);
    });
}

#[test]
fn an_unpolled_read_cannot_overflow_a_client_outbox() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_max_tracked_paths(1);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &Shutdown { process: 1 });
        run.apply(2, &Drop { process: 0 });
        run.apply(
            3,
            &ForgetUnsynced {
                process: 1,
                file: 1,
                all: false,
            },
        );
        let before = run.disruptions.len();
        run.apply(
            4,
            &GiveUp {
                process: 1,
                read: ScenarioRead::new(0, None),
                polls: 0,
            },
        );
        assert_eq!(run.disruptions.len(), before);
        run.finish(5);
    });
}

#[test]
fn invalid_listed_read_confirms_canceled_open_before_owner_kill() {
    use SharedOperation::*;

    for batch in [None, Some(vec![]), Some(vec![0..1, 128..129])] {
        TestSchedule::once(move || {
            let settings = SharedSettings::new(2)
                .with_tiers(4, 4)
                .on_disk()
                .congested_ipc();
            let mut run = ScenarioRun::start(&settings);
            let path = Remote::path(0);
            let write = |size| WriteBehind {
                file: 0,
                size: Some(size),
            };
            run.apply(1, &write(64));
            run.apply(
                2,
                &Read {
                    process: 0,
                    read: ScenarioRead::new(0, None),
                },
            );
            let old = block_on(run.process_store(1).head(&path)).unwrap();
            assert_eq!(run.known_size(0, 0), Some(64));
            run.apply(3, &write(128));
            let new = block_on(run.process_store(1).head(&path)).unwrap();

            let client = run.process_cache(1);
            assert!(run.cancel(1, client.open(&path), 1).is_none());
            assert_eq!(client.verified_file(&path).unwrap().meta(), &new);
            assert_eq!(client.unconfirmed_client_retirements(), 1);
            let handle = client.open_listed(new);
            match &batch {
                Some(spans) if spans.is_empty() => assert!(
                    block_on(handle.read_ranges(spans, None))
                        .unwrap()
                        .is_empty()
                ),
                _ => {
                    let error = match &batch {
                        Some(spans) => block_on(handle.read_ranges(spans, None)).unwrap_err(),
                        None => block_on(handle.read(128..129, None)).unwrap_err(),
                    };
                    assert_eq!(Answer::classify_error(&error), Answer::InvalidRange);
                }
            }
            drop(handle);
            assert_eq!(client.unconfirmed_client_retirements(), 0);

            run.apply(4, &Kill { process: 0 });
            assert_eq!(run.known_size(1, 0), None);
            assert!(client.cache_store().local_cache().is_some());
            assert!(matches!(
                block_on(client.open_listed(old).read(0..64, None)),
                Err(object_store::Error::Precondition { .. })
            ));
            drop(client);
            run.finish(5);
        });
    }
}

#[test]
fn pinned_ranges_use_the_original_bounds_and_confirm_the_snapshot() {
    use SharedOperation::*;

    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4);
        let mut run = ScenarioRun::start(&settings);
        let client = run.process_cache(1);
        let path = Remote::path(0);
        let mut step = 0;
        for size in [0, 64] {
            for range in [
                0..0,
                size..size + 1,
                u64::MAX..u64::MAX,
                Range { start: 3, end: 2 },
                0..65,
            ] {
                for retained in [true, false] {
                    step += 1;
                    run.apply(
                        step,
                        &WriteBehind {
                            file: 0,
                            size: Some(size),
                        },
                    );
                    block_on(client.invalidate(&path));
                    if retained {
                        step += 1;
                        run.apply(
                            step,
                            &Retain {
                                process: 1,
                                file: 0,
                                listed: true,
                            },
                        );
                    }
                    let head = block_on(
                        run.process_store(1)
                            .get_opts(&path, GetOptions::new().with_head(true)),
                    )
                    .unwrap();
                    client.remember_without_sync(&path, &head);
                    assert_eq!(client.unconfirmed_client_retirements(), 1);
                    let read = if retained {
                        ReadRetained {
                            process: 1,
                            file: 0,
                            range: range.clone(),
                        }
                    } else {
                        ReadListed {
                            process: 1,
                            file: 0,
                            stale: false,
                            range: range.clone(),
                        }
                    };
                    step += 1;
                    run.apply(step, &read);
                    assert_eq!(client.unconfirmed_client_retirements(), 0);
                }
            }
        }
        drop(client);
        run.finish(step + 1);
    });
}

#[test]
fn concurrent_invalidations_retire_only_versions_before_each_call() {
    use SharedOperation::*;

    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).on_disk().write_through();
        let mut run = ScenarioRun::start(&settings);
        let steps = [
            WriteBehind {
                file: 0,
                size: Some(64),
            },
            WriteBehind {
                file: 1,
                size: Some(80),
            },
            Read {
                process: 1,
                read: ScenarioRead::new(0, None),
            },
            Retain {
                process: 0,
                file: 1,
                listed: true,
            },
            WriteBehind {
                file: 0,
                size: Some(128),
            },
            WriteBehind {
                file: 1,
                size: Some(160),
            },
            Spawn {
                process: 1,
                action: SpawnAction::Invalidate { file: 0 },
            },
            Spawn {
                process: 0,
                action: SpawnAction::InvalidateAll,
            },
            Spawn {
                process: 0,
                action: SpawnAction::ReadRetained {
                    file: 1,
                    range: 0..8,
                },
            },
            // Join must not advance either call to this later version.
            WriteBehind {
                file: 0,
                size: Some(192),
            },
            Join,
        ];
        for (index, step) in steps.iter().enumerate() {
            run.apply(index + 1, step);
        }
        assert_eq!(run.model.floor(0), 5);
        assert_eq!(run.model.floor(1), 6);
        assert_eq!(run.witnessed(1, 0), 5);
        assert_eq!(run.process(1).unwrap().unconfirmed(), 0);
        run.apply(12, &Kill { process: 0 });
        assert_eq!(run.floor(0), 5);
        run.apply(13, &InvalidateAll { process: 1 });
        run.apply(
            14,
            &Read {
                process: 1,
                read: ScenarioRead::new(0, None),
            },
        );
        assert_eq!(run.local_owner(), Some((1, 0)));
        assert_eq!(run.floor(0), 10);
        run.finish(15);
    });
}

#[test]
fn disconnected_invalidation_needs_an_owner_receipt() {
    use SharedOperation::*;

    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).on_disk();
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        run.apply(2, &Shutdown { process: 1 });
        run.apply(3, &Kill { process: 0 });
        run.apply(
            4,
            &Invalidate {
                process: 1,
                file: 0,
            },
        );
        assert_eq!(run.witnessed(1, 0), 1);
        assert_eq!(run.process(1).unwrap().pending[0], 1);
        assert_eq!(run.floor(0), 0);
        run.apply(5, &Restart { process: 0 });
        run.apply(
            6,
            &Invalidate {
                process: 1,
                file: 1,
            },
        );
        assert_eq!(run.process(1).unwrap().pending[0], 0);
        assert_eq!(run.floor(0), 1);
        run.finish(7);
    });
}

#[test]
fn sibling_retirement_cannot_confirm_an_invalidation_across_kill() {
    use SharedOperation::*;

    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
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
                read: ScenarioRead::new(0, None),
            },
        );
        // A clean restart persists the first version before the next owner dies.
        run.apply(3, &Restart { process: 0 });
        assert_eq!(run.known_size(1, 0), Some(64));
        run.apply(4, &write(128));

        // Keep the listener alive after Kill abandons the log.
        let owner = run.process_cache(0);
        let (invalidate, wait) = mpsc::channel();
        run.before_next_spawn(move |_| wait.recv().unwrap());
        run.apply(
            5,
            &Spawn {
                process: 1,
                action: SpawnAction::Invalidate { file: 0 },
            },
        );
        let (forget, wait) = mpsc::channel();
        run.before_next_spawn(move |_| wait.recv().unwrap());
        run.apply(
            6,
            &Spawn {
                process: 1,
                action: SpawnAction::ForgetUnsynced {
                    file: 1,
                    all: false,
                },
            },
        );
        run.apply(7, &Kill { process: 0 });
        invalidate.send(()).unwrap();
        let task = run.spawned.remove(0);
        let (outcome, _) = task.thread.join().unwrap();
        let Outcome::Invalidate {
            affected,
            confirmed: true,
        } = outcome
        else {
            panic!("the old owner did not acknowledge the invalidation");
        };
        assert_eq!(block_on(owner.known_size(&Remote::path(0))), None);
        drop(owner);

        // Model a preemption between the receipt and the outbox sample. Only
        // the sibling's path is in the outbox when the invalidation resumes.
        forget.send(()).unwrap();
        run.apply(8, &Join);
        assert_eq!(run.process(1).unwrap().unconfirmed(), 1);
        let client = run.process_cache(1);
        run.spawned.push(Spawned {
            start: task.start,
            thread: thread::spawn(move || (Outcome::invalidated(&client, affected), 8)),
        });
        run.join_spawned();
        assert_eq!(run.witnessed(1, 0), 4);
        run.apply(9, &Restart { process: 0 });
        run.sync(1);
        assert_eq!(run.process(1).unwrap().unconfirmed(), 0);
        run.apply(
            10,
            &KnownSize {
                process: 0,
                file: 0,
            },
        );
        assert_eq!(run.floor(0), 0);
        run.finish(11);
    });
}
