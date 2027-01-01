use super::model::ReadBounds;
use super::*;

#[test]
fn retirement_excludes_payload_and_replay_only_on_the_active_log() {
    TestSchedule::once(|| {
        let mut model = Model::default();
        let remote = Remote::default();
        let old = model.write(0, 1, Some(64)).unwrap();
        block_on(remote.write(0, Some(old.clone())));
        let (_, meta) = remote.listed(0, 1, 0, false).unwrap();
        let tag = meta.e_tag.unwrap();
        let replay = |model: &Model| remote.bytes_of(model, b"file-0", &tag, 64, 0..64);
        let body = Answer::Bytes {
            size: 64,
            range: 0..64,
            bytes: old.bytes().clone(),
            e_tag: Some(tag.clone()),
        };
        let before = ReadBounds {
            started: 2,
            completed: 4,
            since: 0,
            retired: model.floor(0),
        };
        model.write(0, 3, Some(128));
        model.retire([3, 0, 0, 0]);
        assert_eq!(model.check_read(0, before, None, &body, Some(1)), Some(1));
        assert!(!model.allows(0, 0, 0, 4, None, &body, Some(1)));
        assert_eq!(replay(&model), None);
        let empty = Answer::Bytes {
            size: 64,
            range: 64..64,
            bytes: Bytes::new(),
            e_tag: Some(tag.clone()),
        };
        assert!(model.allows(0, 0, 0, 4, Some(&GetRange::Suffix(0)), &empty, Some(1)));
        model.move_files(&[0], &[1]);
        assert_eq!(replay(&model).as_ref(), Some(old.bytes()));
        model.move_files(&[1], &[0]);
        assert_eq!(replay(&model), None);
    });
}

#[test]
fn precondition_requires_correct_prefix_and_mutation_before_completion() {
    let mut model = Model::default();
    let window = 32 * BLOCK_SIZE_U64;
    let size = window + 1;
    let version = model.write(0, 1, Some(size)).unwrap();
    let mut bounds = ReadBounds {
        started: 2,
        completed: 3,
        since: 0,
        retired: 0,
    };
    let failure = |prefix| Answer::StreamPrecondition {
        size,
        range: 0..size,
        e_tag: Some("pin".into()),
        prefix,
    };
    let correct = failure(version.bytes().slice(..window as usize));
    // The script replaces the object after the worker exits but before Join.
    model.write(0, 4, Some(32));
    assert_eq!(model.check_read(0, bounds, None, &correct, Some(1)), None);
    bounds.completed = 4;
    assert_eq!(
        model.check_read(0, bounds, None, &correct, Some(1)),
        Some(1)
    );
    let wrong = failure(version.bytes().slice(1..));
    assert_eq!(model.check_read(0, bounds, None, &wrong, Some(1)), None);
    bounds.retired = 4;
    assert_eq!(model.check_read(0, bounds, None, &correct, Some(1)), None);
}

#[test]
fn list_rejects_duplicates_omissions_and_post_completion_versions() {
    for error in [
        "duplicate LIST",
        "incomplete LIST",
        "impossible LIST version",
    ] {
        TestSchedule::once_panics(error, move || {
            let mut model = Model::default();
            let remote = Remote::default();
            block_on(remote.write(0, model.write(0, 1, Some(64))));
            let start = model.current_steps();
            let (_, old) = remote.listed(0, 1, 0, false).unwrap();
            block_on(remote.write(0, model.write(0, 4, Some(96))));
            let (_, new) = remote.listed(0, 4, 0, false).unwrap();
            let objects = match error {
                "duplicate LIST" => vec![old.clone(), old],
                "incomplete LIST" => vec![],
                _ => vec![new],
            };
            remote.check_list(&model, &objects, &start, 3);
        });
    }
}

#[test]
fn tagged_match_cannot_explain_another_files_refetch() {
    use SharedOperation::*;
    TestSchedule::once_panics("fetched 2 times, 0 extra GETs and 0 disruptions", || {
        let settings = SharedSettings::new(2)
            .with_tiers(4, 4)
            .with_max_tracked_paths(2);
        let mut run = ScenarioRun::start(&settings);
        let read = Read {
            process: 0,
            read: ScenarioRead::new(0, None),
        };
        for file in 0..2 {
            run.apply(
                file + 1,
                &WriteBehind {
                    file,
                    size: Some(64),
                },
            );
        }
        run.apply(3, &read);
        run.apply(
            4,
            &ConditionalRead {
                process: 1,
                file: 1,
                kind: Condition::Match,
                head: false,
            },
        );
        run.process_cache(0).cache_store().forget_all_paths();
        run.apply(5, &read);
    });
}

#[test]
fn range_precondition_requires_two_versions_in_the_observation_window() {
    let mut model = Model::default();
    model.write(0, 1, Some(64));
    model.write(0, 3, Some(64));
    let check = |since| {
        let bounds = ReadBounds {
            started: 4,
            completed: 5,
            since,
            retired: 0,
        };
        let result = Err(object_store::Error::Precondition {
            path: "file-0".into(),
            source: "version changed".into(),
        });
        model.check_ranges(0, bounds, 8, &result, false);
    };
    assert!(std::panic::catch_unwind(|| check(3)).is_err());
    check(1);
}

#[test]
fn range_error_can_use_an_earlier_head_only_during_a_race() {
    let mut model = Model::default();
    model.write(0, 1, Some(64));
    model.write(0, 3, Some(128));
    let check = |concurrent, since, retired, gap| {
        let bounds = ReadBounds {
            started: 4,
            completed: 5,
            since,
            retired,
        };
        let result = Err(object_store::Error::Generic {
            store: "t4",
            source: Box::new(GetRange::Bounded(64..65).as_range(64).unwrap_err()),
        });
        model.check_ranges(0, bounds, gap, &result, concurrent);
    };
    check(false, 1, 0, 128);
    assert!(std::panic::catch_unwind(|| check(false, 1, 0, 64)).is_err());
    check(true, 1, 0, 64);
    assert!(std::panic::catch_unwind(|| check(true, 1, 0, 63)).is_err());
    assert!(std::panic::catch_unwind(|| check(true, 3, 0, 64)).is_err());
    check(true, 1, 3, 64);
    assert!(std::panic::catch_unwind(|| check(false, 1, 3, 64)).is_err());
}

#[test]
fn invalid_ranges_do_not_advance_the_cached_version() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        for (file, write) in [
            WriteBehindWeak { file: 0, size: 64 },
            WriteBehindUntagged { file: 1, size: 64 },
        ]
        .into_iter()
        .enumerate()
        {
            let step = 1 + file * 6;
            run.apply(step, &write);
            run.apply(
                step + 1,
                &Read {
                    process: 1,
                    read: ScenarioRead::new(file, None),
                },
            );
            run.apply(
                step + 2,
                &WriteBehind {
                    file,
                    size: Some(128),
                },
            );
            for (index, range) in [0..0, Range { start: 5, end: 4 }].into_iter().enumerate() {
                let read = ScenarioRead::new(file, Some(GetRange::Bounded(range)));
                run.apply(step + 3 + index, &Read { process: 1, read });
                assert_eq!(run.witnessed(1, file), step);
            }
            run.apply(
                step + 5,
                &Retain {
                    process: 1,
                    file,
                    listed: false,
                },
            );
        }
        run.finish(13);
    });
}

#[test]
fn canceled_weak_head_waits_only_for_its_own_retirement() {
    use SharedOperation::*;
    SharedScenario::new(
        SharedSettings::new(2),
        vec![
            WriteBehindWeak { file: 0, size: 64 },
            CancelMetadata {
                process: 1,
                file: 0,
            },
            ForgetUnsynced {
                process: 1,
                file: 1,
                all: false,
            },
            CancelMetadata {
                process: 1,
                file: 0,
            },
            InvalidateAll { process: 1 },
        ],
    )
    .check();
}
