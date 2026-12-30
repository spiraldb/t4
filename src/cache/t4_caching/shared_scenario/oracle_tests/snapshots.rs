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
