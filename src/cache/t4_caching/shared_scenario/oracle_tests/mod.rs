mod fetch_counts;
mod schedules;
mod snapshots;

use bytes::Bytes;
use futures_util::StreamExt;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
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
    use model::Answer;
    use model::Model;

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
    let mut model = Model::default();
    let version = model.write(0, 1, Some(size)).unwrap();
    let pinned = |range: Range<u64>| Answer::StreamPrecondition {
        prefix: version
            .bytes()
            .slice(range.start as usize..(range.start + window).min(size) as usize),
        size,
        range,
        e_tag: Some("pin".into()),
    };
    let full = pinned(0..size);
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
        prefix: version.bytes().slice(..window as usize),
        size: size + 1,
        range: 0..size,
        e_tag: Some("pin".into()),
    };
    assert!(!model.allows(0, 0, 0, 1, None, &wrong_size, Some(1)));
    let no_tag = Answer::StreamPrecondition {
        prefix: version.bytes().slice(..window as usize),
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
        run.wait_for_held_gets(1, 1);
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
    use arbtest::arbitrary::Arbitrary;
    use arbtest::arbitrary::Unstructured;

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
