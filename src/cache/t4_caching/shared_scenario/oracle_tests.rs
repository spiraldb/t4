use bytes::Bytes;
use futures_util::StreamExt;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt};
use shuttle::future::block_on;

use super::*;
use crate::cache::BLOCK_SIZE_U64;
use crate::io::test_schedule::TestSchedule;

#[test]
fn post_shutdown_client_write_without_live_owner_retains_floor_until_next_barrier() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4).on_disk();
        let mut run = ScenarioRun::start(&settings);

        // 1. Seed `file 0` at step 1 and warm it on disk in the owner (slot 0).
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(4096),
            },
        );
        run.apply(
            2,
            &Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            },
        );

        // 2. Shut down the client (slot 1), then cleanly shut down and drop the owner (slot 0)
        //    so `cache0.log` seals step 1's block on disk while NO owner is live.
        run.apply(3, &Shutdown { process: 1 });
        run.apply(4, &Shutdown { process: 0 });
        run.apply(5, &Drop { process: 0 });

        // 3. Closed client (slot 1) writes `file 0` at step 6 while no owner exists:
        //    `deliver_once` returns `Ok(false)` (`NoOwner`), leaving the retirement queued.
        run.apply(
            6,
            &Write {
                process: 1,
                file: 0,
                size: Some(8192),
            },
        );
        assert_eq!(run.floor(0), 0, "no owner has received the retirement yet");

        // Only the queued retirement can advance file 0 when a barrier targets file 1.
        run.apply(7, &Restart { process: 0 });
        run.apply(
            8,
            &ConditionalRead {
                process: 1,
                file: 1,
                kind: Condition::NoneMatch,
                head: true,
            },
        );
        assert_eq!(run.floor(0), 6);
        assert_eq!(run.known_size(0, 0), None);
        run.finish(9);
    });
}

#[test]
fn unsent_forget_on_disconnected_or_closed_client_does_not_excuse_sealed_owner_log_loss() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(3).with_tiers(4, 4).on_disk();
        let mut run = ScenarioRun::start(&settings);

        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(4096),
            },
        );
        run.apply(
            2,
            &Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            },
        );

        // Leave client 2 on its old connection. A probe on that client can take ownership.
        run.apply(3, &Shutdown { process: 1 });
        run.apply(4, &Drop { process: 0 });
        run.apply(5, &Restart { process: 0 });
        run.apply(
            6,
            &Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            },
        );
        run.apply(
            7,
            &ForgetUnsynced {
                process: 2,
                file: 0,
                all: false,
            },
        );
        // The owner's size probe cannot deliver client 2's queued retirement.
        run.apply(
            8,
            &Spawn {
                process: 0,
                action: SpawnAction::KnownSize { file: 0 },
            },
        );
        assert!(run.process_cache(0).cache_store().local_cache().is_some());
        let store = run.process_cache(2).cache_store();
        assert!(store.owner_connection().unwrap().owner_gone());
        assert_ne!(store.shared_role().unwrap().unconfirmed_retirements(), 0);
        drop(store);
        run.apply(9, &Shutdown { process: 0 });
        run.apply(10, &Join);
        assert!(!run.retirement_after_shutdown(0));

        // Repeated forgets and a closed client's probe cannot reach the sealed owner.
        for (index, process) in [1, 1, 2, 2].into_iter().enumerate() {
            run.apply(
                11 + index,
                &ForgetUnsynced {
                    process,
                    file: 0,
                    all: process == 2,
                },
            );
        }
        run.apply(
            15,
            &KnownSize {
                process: 1,
                file: 0,
            },
        );
        assert!(!run.retirement_after_shutdown(0));

        // Drop both clients before `finish` can flush them.
        run.apply(16, &Drop { process: 1 });
        run.apply(17, &Drop { process: 2 });
        assert!(!run.retirement_after_shutdown(0));
        run.finish(18);
    });
}

#[test]
fn conditional_matches_untagged_reads_and_suffix_crossings_advance_witness_floors() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(8, 8);
        let mut run = ScenarioRun::start(&settings);

        // 1. Matched conditional HEAD & GET advance `proc.witnessed[0]`.
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(128),
            },
        );
        run.apply(
            2,
            &Read {
                process: 1,
                read: ScenarioRead::new(0, None),
            },
        );
        assert_eq!(run.witnessed(1, 0), 1);

        run.apply(
            3,
            &WriteBehind {
                file: 0,
                size: Some(256),
            },
        );
        run.apply(
            4,
            &ConditionalRead {
                process: 1,
                file: 0,
                kind: Condition::Match,
                head: true,
            },
        );
        assert_eq!(
            run.witnessed(1, 0),
            3,
            "matched conditional HEAD must advance proc.witnessed"
        );

        run.apply(
            5,
            &WriteBehind {
                file: 0,
                size: Some(512),
            },
        );
        run.apply(
            6,
            &ConditionalRead {
                process: 1,
                file: 0,
                kind: Condition::NoneMatch,
                head: false,
            },
        );
        assert_eq!(
            run.witnessed(1, 0),
            5,
            "304 NotModified on current tag must advance proc.witnessed"
        );

        // 2. Missing-ETag (`WriteBehindUntagged`) witness transitions advance `proc.witnessed`
        //    and forbid stale untagged body regressions.
        run.apply(7, &WriteBehindUntagged { file: 1, size: 128 });
        run.apply(
            8,
            &Read {
                process: 1,
                read: ScenarioRead::new(1, None),
            },
        );
        assert_eq!(
            run.witnessed(1, 1),
            7,
            "untagged read must advance proc.witnessed via content/range parity"
        );
        run.apply(9, &WriteBehindUntagged { file: 1, size: 256 });
        run.apply(
            10,
            &Read {
                process: 1,
                read: ScenarioRead::new(1, None),
            },
        );
        assert_eq!(run.witnessed(1, 1), 9);

        // 3. `GetRange::Suffix(n)` where `n > size` OR `size == 0` forces a refresh and advances
        //    `proc.witnessed` rather than serving stale clamped or 0-byte cached metadata.
        run.apply(
            11,
            &WriteBehind {
                file: 2,
                size: Some(64),
            },
        );
        run.apply(
            12,
            &Read {
                process: 1,
                read: ScenarioRead::new(2, None),
            },
        );
        assert_eq!(run.witnessed(1, 2), 11);
        run.apply(
            13,
            &WriteBehind {
                file: 2,
                size: Some(200),
            },
        );
        run.apply(
            14,
            &Read {
                process: 1,
                read: ScenarioRead::new(2, Some(GetRange::Suffix(100))),
            },
        );
        assert_eq!(
            run.witnessed(1, 2),
            13,
            "Suffix(100) crossing 64-byte cached EOF must refresh to step 13"
        );

        // Zero-byte cached version refreshed by `Suffix(0)` / `Suffix(16)`.
        run.apply(
            15,
            &WriteBehind {
                file: 3,
                size: Some(0),
            },
        );
        run.apply(
            16,
            &Read {
                process: 1,
                read: ScenarioRead::new(3, None),
            },
        );
        assert_eq!(run.witnessed(1, 3), 15);
        run.apply(
            17,
            &WriteBehind {
                file: 3,
                size: Some(96),
            },
        );
        run.apply(
            18,
            &Read {
                process: 1,
                read: ScenarioRead::new(3, Some(GetRange::Suffix(16))),
            },
        );
        assert_eq!(
            run.witnessed(1, 3),
            17,
            "Suffix read on cached 0-byte version must refresh to step 17"
        );

        run.finish(19);
    });
}

#[test]
fn shared_multi_path_mutations_and_multipart_uploads_preserve_coherence() {
    use SharedOperation::*;
    let settings = SharedSettings::new(3)
        .with_tiers(8, 8)
        .on_disk()
        .write_through();
    SharedScenario::new(
        settings,
        vec![
            // Multipart abort leaves file 0 absent, then completed multipart populates file 0.
            PutMultipart {
                process: 0,
                file: 0,
                size: BLOCK_SIZE_U64 + 4096,
                abort: true,
            },
            Read {
                process: 1,
                read: ScenarioRead::new(0, None),
            },
            PutMultipart {
                process: 0,
                file: 0,
                size: BLOCK_SIZE_U64 + 4096,
                abort: false,
            },
            Read {
                process: 1,
                read: ScenarioRead::new(0, None),
            },
            // Client multipart overwrite retires owner's staged blocks of file 0.
            PutMultipart {
                process: 1,
                file: 0,
                size: 8192,
                abort: false,
            },
            Read {
                process: 2,
                read: ScenarioRead::new(0, None),
            },
            // Copy file 0 -> file 1 (`copy` and `copy_if_not_exists` `AlreadyExists`), plus
            // missing-source copy (`file 3 -> file 1` retires both).
            Copy {
                process: 1,
                from: 0,
                to: 1,
                if_not_exists: true,
            },
            Copy {
                process: 2,
                from: 0,
                to: 1,
                if_not_exists: true,
            },
            Read {
                process: 0,
                read: ScenarioRead::new(1, None),
            },
            Copy {
                process: 1,
                from: 3,
                to: 1,
                if_not_exists: false,
            },
            // Rename file 1 -> file 2 (retiring file 1 and populating file 2), then self-rename
            // file 0 -> file 0 (leaving file 0 deleted), then batch `DeleteStream` across [2, 1].
            Rename {
                process: 2,
                from: 1,
                to: 2,
                if_not_exists: false,
            },
            Read {
                process: 0,
                read: ScenarioRead::new(1, None),
            },
            Read {
                process: 1,
                read: ScenarioRead::new(2, None),
            },
            Rename {
                process: 0,
                from: 0,
                to: 0,
                if_not_exists: false,
            },
            Read {
                process: 2,
                read: ScenarioRead::new(0, None),
            },
            DeleteStream {
                process: 1,
                files: vec![2, 1],
            },
            Read {
                process: 0,
                read: ScenarioRead::new(2, None),
            },
        ],
    )
    .check();
}

#[test]
fn repeated_copy_reusing_content_resolves_witnessed_step_by_exact_etag() {
    use model::{Answer, Model};

    // Unit-check `Model::allows` and `Model::witnessed_step` when `copy_from` reuses identical
    // `Content` at step 2 and step 4 with an intervening overwrite at step 3:
    // - A stale response carrying step 2's ETag (`observed_step = Some(2)`) must report
    //   `witnessed_step == Some(2)` (never `.rfind()`'s `Some(4)`), and must be rejected once
    //   `witnessed >= 3` even though step 4 carries the same `Content`.
    // - An untagged range read (`observed_step = None`) matching multiple candidate versions must
    //   return the minimum matching step via `.find()`.
    let mut model = Model::default();
    let _src = model.write(0, 1, Some(128)).unwrap();
    let copy_step2 = model.copy_from(0, 1, 2).unwrap();
    let _mid_step3 = model.write(1, 3, Some(256)).unwrap();
    let copy_step4 = model.copy_from(0, 1, 4).unwrap();
    assert_eq!(copy_step2.content(), copy_step4.content());

    let ans_step2 = Answer::Bytes {
        size: copy_step2.content().size(),
        range: 0..128,
        bytes: copy_step2.bytes().clone(),
        e_tag: Some("copy-2".into()),
    };
    let ans_step4 = Answer::Bytes {
        size: copy_step4.content().size(),
        range: 0..128,
        bytes: copy_step4.bytes().clone(),
        e_tag: Some("copy-4".into()),
    };
    assert_eq!(
        model.witnessed_step(1, 0, 0, 5, None, &ans_step2, Some(2)),
        Some(2)
    );
    assert!(!model.allows(1, 0, 3, 5, None, &ans_step2, Some(2)));
    assert!(model.allows(1, 0, 3, 5, None, &ans_step4, Some(4)));

    // Minimum-step `.find()` semantics when `observed_step` is `None` (e.g. `get_range` without
    // metadata where two tagged versions at steps 2 and 4 both satisfy `0..64` within their EOF).
    let subrange = GetRange::Bounded(0..64);
    let mut same_size = Model::default();
    let _s0 = same_size.write(0, 1, Some(128)).unwrap();
    let c2 = same_size.copy_from(0, 1, 2).unwrap();
    let _c4 = same_size.copy_from(0, 1, 4).unwrap();
    let range_ans = Answer::Bytes {
        size: 128,
        range: 0..64,
        bytes: c2.bytes().slice(..64),
        e_tag: Some("any".into()),
    };
    assert_eq!(
        same_size.witnessed_step(1, 0, 0, 5, Some(&subrange), &range_ans, None),
        Some(2),
        "untagged/range fallback must return minimum matching step rather than latest copy"
    );
}

#[test]
fn initial_precondition_is_an_unexpected_read_error() {
    let error = object_store::Error::Precondition {
        path: Remote::path(0).to_string(),
        source: "initial GET failed".into(),
    };
    assert_eq!(ScenarioRead::classify_error(&error), Answer::Other);
}

#[test]
fn stream_precondition_requires_a_superseded_tag_and_a_second_window() {
    let window = 32 * BLOCK_SIZE_U64;
    let size = window + 2;
    let pinned = |range| Answer::StreamPrecondition {
        size,
        range,
        e_tag: Some("pin".into()),
    };
    let full = pinned(0..size);
    let mut model = Model::default();
    model.write(0, 1, Some(size));
    assert_eq!(model.witnessed_step(0, 0, 0, 1, None, &full, Some(1)), None);

    // Both versions fit the headers. Only the first ETag lost its match.
    model.copy_from(0, 0, 2).unwrap();
    assert_eq!(
        model.witnessed_step(0, 0, 0, 1, None, &full, Some(1)),
        Some(1)
    );
    assert_eq!(model.witnessed_step(0, 0, 0, 1, None, &full, Some(2)), None);
    assert!(!model.allows(0, 0, 2, 2, None, &full, Some(1)));
    let crossing = GetRange::Suffix(size + 1);
    assert!(!model.allows(0, 0, 0, 2, Some(&crossing), &full, Some(1)));
    for start in 1..=3 {
        let asked = GetRange::Offset(start);
        let answer = pinned(start..size);
        assert_eq!(
            model.witnessed_step(0, 0, 0, 1, Some(&asked), &answer, Some(1)),
            (start == 1).then_some(1)
        );
        assert!(!model.allows(0, 0, 0, 1, Some(&asked), &full, Some(1)));
    }
    let wrong_size = Answer::StreamPrecondition {
        size: size + 1,
        range: 0..size,
        e_tag: Some("pin".into()),
    };
    assert!(!model.allows(0, 0, 0, 1, None, &wrong_size, Some(1)));
    let no_tag = Answer::StreamPrecondition {
        size,
        range: 0..size,
        e_tag: None,
    };
    assert!(!model.allows(0, 0, 0, 1, None, &no_tag, None));
    model.write(0, 3, None);
    assert_eq!(
        model.witnessed_step(0, 0, 0, 2, None, &full, Some(2)),
        Some(2)
    );
    model.write_untagged(0, 4, size);
    model.write(0, 5, None);
    assert!(!model.allows(0, 4, 0, 4, None, &no_tag, None));
    assert!(!model.allows(0, 4, 0, 4, None, &full, Some(4)));
}

#[test]
fn spawned_read_witnesses_the_first_window_before_a_stream_precondition() {
    use SharedOperation::*;
    TestSchedule::iterations(4, || {
        let settings = SharedSettings::new(2)
            .with_tiers(40, 40)
            .with_network_blocks(64);
        let mut run = ScenarioRun::start(&settings);
        let write = |size| WriteBehind {
            file: 0,
            size: Some(size),
        };
        run.apply(1, &write(34 * BLOCK_SIZE_U64));

        // Warm only the first window. The spawned read must supply the first witness.
        let window = 32 * BLOCK_SIZE_U64;
        block_on(run.process_cache(1).get_range(&Remote::path(0), 0..window)).unwrap();
        assert_eq!(run.fetch_counts(), [1; 32]);
        assert_eq!(run.witnessed(1, 0), 0);
        run.apply(2, &HoldGets { process: 1 });
        run.apply(
            3,
            &Spawn {
                process: 1,
                action: SpawnAction::Read(ScenarioRead::new(0, None)),
            },
        );
        run.wait_for_held_get(1);
        run.apply(4, &write(4096));
        run.apply(5, &Join);
        assert_eq!(run.witnessed(1, 0), 1);
        assert_eq!(run.known_size(0, 0), None);
        run.finish(6);
    });
}

#[test]
fn shared_multi_window_streaming_above_32_mib_never_mixes_mid_stream_overwrites() {
    use SharedOperation::*;
    TestSchedule::iterations(4, || {
        // 34 MiB (> T4Caching::WINDOW = 32 MiB) spans two streaming windows (`0..32 MiB` and
        // `32..34 MiB`), exercising shared-client multi-window streaming across mid-stream mutations.
        let total_size = 34 * BLOCK_SIZE_U64;
        let window = 32 * BLOCK_SIZE_U64;
        let settings = SharedSettings::new(2)
            .with_tiers(40, 40)
            .with_network_blocks(64);
        let mut run = ScenarioRun::start(&settings);

        // Case 1: Cold tail window (`32..34 MiB` not yet cached) when `WriteBehind` overwrites
        // `file 0` mid-stream after Window 1 (`0..32 MiB`) has been yielded -> Window 2 MUST fail
        // with `Precondition` (and retire V1) rather than returning V2's tail bytes!
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(total_size),
            },
        );
        let path0 = Remote::path(0);
        let expected_v1 = run.remote_bytes(1, 0);
        assert_eq!(expected_v1.len() as u64, total_size);

        let client = run.process_cache(1);
        let mut stream = block_on(client.get_opts(&path0, GetOptions::default()))
            .unwrap()
            .into_stream();
        let first_window = block_on(stream.next()).unwrap().unwrap();
        assert_eq!(first_window.len() as u64, window);
        assert_eq!(first_window, expected_v1.slice(..window as usize));
        drop(first_window);

        // External overwrite behind the cache's back before Window 2 is polled!
        run.apply(
            2,
            &WriteBehind {
                file: 0,
                size: Some(total_size),
            },
        );
        let second_poll = block_on(stream.next()).unwrap();
        assert!(
            matches!(second_poll, Err(object_store::Error::Precondition { .. })),
            "cold second window after external overwrite must fail Precondition, got {second_poll:?}"
        );
        drop(stream);
        run.apply(3, &Tick);

        // Subsequent full read on client 1 must serve coherent V2 across both windows.
        let expected_v2 = run.remote_bytes(1, 0);
        let full_v2: Bytes = block_on(async { client.get(&path0).await?.bytes().await }).unwrap();
        assert_eq!(full_v2, expected_v2);
        drop(full_v2);

        // Case 2: All 34 blocks of V2 are now warm in the shared owner! Start a new 34 MiB stream
        // on client 1, consume Window 1 (`0..32 MiB`), and then have the OWNER (`process 0`) write
        // V3 through `T4Caching` mid-stream -> V2's blocks are retired on the shared owner, so
        // polling Window 2 on client 1's in-flight stream MUST fail `Precondition` instead of
        // serving retired V2 blocks or mixed V3 bytes, while keeping Window 1's zero-copy shared
        // region slice intact until dropped!
        let mut warm_stream = block_on(client.get_opts(&path0, GetOptions::default()))
            .unwrap()
            .into_stream();
        let warm_first = block_on(warm_stream.next()).unwrap().unwrap();
        assert_eq!(warm_first.len() as u64, window);
        assert_eq!(warm_first, expected_v2.slice(..window as usize));

        let owner = run.process_cache(0);
        block_on(owner.put(
            &path0,
            Bytes::from(vec![0x5Au8; total_size as usize]).into(),
        ))
        .unwrap();
        let warm_second = block_on(warm_stream.next()).unwrap();
        assert!(
            matches!(warm_second, Err(object_store::Error::Precondition { .. })),
            "peer write retiring V2 mid-stream must fail Window 2 with Precondition, got {warm_second:?}"
        );
        assert_eq!(warm_first, expected_v2.slice(..window as usize));
        drop(warm_stream);
        drop(warm_first);

        run.apply(
            4,
            &Write {
                process: 0,
                file: 0,
                size: Some(4096),
            },
        );
        run.finish(5);
    });
}

#[test]
fn late_empty_read_uses_the_witness_at_spawn() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4);
        let mut run = ScenarioRun::start(&settings);
        let empty = WriteBehindUntagged { file: 0, size: 0 };
        let read = ScenarioRead::new(0, None);
        run.apply(1, &empty);
        run.apply(
            2,
            &Spawn {
                process: 0,
                action: SpawnAction::Read(read.clone()),
            },
        );
        run.apply(3, &Settle);
        run.apply(
            4,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        let tagged = Read { process: 0, read };
        run.apply(5, &tagged);
        assert_eq!(run.witnessed(0, 0), 4);
        run.apply(6, &empty);
        run.apply(7, &Join);
        assert_eq!(run.witnessed(0, 0), 4);
        run.apply(8, &tagged);
        run.finish(9);
    });
}

#[test]
fn missing_source_retires_the_warm_destination() {
    use SharedOperation::*;
    use arbtest::arbitrary::{Arbitrary, Unstructured};

    for tag in [43, 44] {
        // Use the fuzz decoder. The general generator starts with every path present.
        let mut input = vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0];
        input.extend([1, 0].repeat(Model::FILES)); // One block per file.
        input.extend([0, 11, 1, 0]); // Delete file 1 behind the cache.
        input.extend([0, 0, 0, 0]); // Warm file 0.
        input.extend([0, tag, 1, 0, 0]); // Copy or rename file 1 onto file 0.
        input.extend([0, 0, 0, 0].repeat(2)); // Refetch once, then hit.
        let scenario = SharedScenario::arbitrary(&mut Unstructured::new(&input)).unwrap();
        assert!(matches!(
            (tag, &scenario.operations[6]),
            (43, Copy { from: 1, to: 0, .. }) | (44, Rename { from: 1, to: 0, .. })
        ));
        TestSchedule::once(move || {
            let mut run = ScenarioRun::start(&scenario.settings);
            for (index, operation) in scenario.operations.iter().enumerate() {
                run.apply(index + 1, operation);
                if index == 5 {
                    assert_eq!(run.fetched_blocks(), 1);
                }
            }
            assert_eq!(run.fetch_counts(), [2]);
            run.finish(scenario.operations.len() + 1);
        });
    }
}

#[test]
fn copied_version_occupies_a_separate_disk_block() {
    use SharedOperation::*;
    TestSchedule::once(|| {
        let settings = SharedSettings::new(2).with_tiers(2, 2).on_disk();
        let mut run = ScenarioRun::start(&settings);
        let read = |file| Read {
            process: 0,
            read: ScenarioRead::new(file, None),
        };
        for file in 0..2 {
            run.apply(
                2 * file + 1,
                &WriteBehind {
                    file,
                    size: Some(64),
                },
            );
            run.apply(2 * file + 2, &read(file));
        }
        run.apply(
            5,
            &Copy {
                process: 0,
                from: 1,
                to: 2,
                if_not_exists: false,
            },
        );
        run.apply(6, &read(2));
        run.apply(7, &read(0));
        assert_eq!(run.fetch_counts(), [2, 1, 1]);
        run.finish(8);
    });
}

#[test]
fn matching_get_retires_only_when_the_cache_forwards_it() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(2).with_tiers(4, 4);
        let mut run = ScenarioRun::start(&settings);
        let matched = ConditionalRead {
            process: 1,
            file: 0,
            kind: Condition::Match,
            head: false,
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
                process: 1,
                read: ScenarioRead::new(0, None),
            },
        );
        run.apply(3, &matched);
        assert_eq!(run.known_size(0, 0), Some(64));
        assert_eq!(run.witnessed(1, 0), 1);
        assert_eq!(run.floor(0), 0);
        run.apply(
            4,
            &WriteBehind {
                file: 0,
                size: Some(128),
            },
        );
        run.apply(5, &matched);
        assert_eq!(run.witnessed(1, 0), 4);
        assert_eq!(run.floor(0), 4);
        assert_eq!(run.known_size(0, 0), None);
        run.finish(6);
    });
}

#[test]
fn concurrent_reads_and_lists_never_see_a_hidden_etag() {
    use SharedOperation::*;
    TestSchedule::check(|| {
        let settings = SharedSettings::new(3);
        let mut run = ScenarioRun::start(&settings);
        run.apply(1, &WriteBehindUntagged { file: 0, size: 64 });
        run.apply(
            2,
            &Spawn {
                process: 1,
                action: SpawnAction::Read(ScenarioRead::new(0, None)),
            },
        );
        run.apply(
            3,
            &Spawn {
                process: 2,
                action: SpawnAction::List { delimiter: false },
            },
        );
        run.apply(4, &WriteBehindUntagged { file: 0, size: 128 });
        run.apply(5, &Join);
        run.finish(6);
    });
}

#[test]
fn a_read_can_lose_the_rest_of_its_disk_hits_during_retirement() {
    use SharedOperation::*;
    TestSchedule::fuzzed(11_168_927_075_878_846_527, || {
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
        run.apply(
            10,
            &Spawn {
                process: 0,
                action: SpawnAction::ForgetUnsynced {
                    file: 0,
                    all: false,
                },
            },
        );
        run.apply(11, &reader);
        run.apply(12, &Join);
        // One old reader saw block zero on disk. It lost the other three
        // blocks to retirement. A fresh version ID needs all four blocks.
        assert_eq!(run.fetch_counts(), [2, 3, 3, 3]);
        run.apply(13, &warm);
        assert_eq!(run.fetch_counts(), [2, 3, 3, 3]);
        run.finish(14);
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
        let (release, wait) = crate::io::sync::mpsc::channel();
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
fn connected_cache_rejects_an_unexplained_second_get() {
    use SharedOperation::*;
    TestSchedule::once_panics("fetched 2 times, 0 extra GETs and 0 disruptions", || {
        let settings = SharedSettings::new(2)
            .with_tiers(64, 64)
            .with_region_bytes(BLOCK_SIZE_U64);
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
        // Evict the block outside the script to simulate an unexplained cache miss.
        run.process_cache(0).cache_store().forget_all_paths();
        run.apply(3, &read);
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
        let (release, wait) = crate::io::sync::mpsc::channel();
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
