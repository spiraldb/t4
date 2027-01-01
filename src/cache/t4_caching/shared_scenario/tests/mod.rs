//! Fixed scripts for the PR suite, each a shape a past bug took; the fuzz target writes others.

use crate::io::test_schedule::TestSchedule;
mod coherence;
mod lifecycle;

use SharedOperation::*;

use super::*;

const MIB: u64 = crate::cache::BLOCK_SIZE_U64;

fn whole(file: usize) -> ScenarioRead {
    ScenarioRead::new(file, None)
}

fn bounded(file: usize, range: Range<u64>) -> ScenarioRead {
    ScenarioRead::new(file, Some(GetRange::Bounded(range)))
}

/// Room for every block: each count of fetches the script can't explain fails.
fn roomy(processes: usize, network_blocks: u64) -> SharedSettings {
    SharedSettings::new(processes)
        .with_tiers(16, 4)
        .with_network_blocks(network_blocks)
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
        TestSchedule::check_with_default_seeds(&[0x0404_0000 + limit as u64], 1, move || {
            scenario.play()
        });
    }
}

#[test]
fn arbtest_shared_schedules() {
    let check = |seed| {
        arbtest::arbtest(|u| {
            let schedule = u.arbitrary()?;
            let scenario = SharedScenario::compact(u)?;
            TestSchedule::check_with_default_seeds(&[schedule], 1, move || scenario.play());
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
            TestSchedule::check_with_default_seeds(&[schedule], 1, move || scenario.play());
            Ok(())
        })
        .seed(seed)
        .run();
    }
}

#[test]
fn sparse_tiers_stay_within_the_shuttle_step_limit() {
    // Scenario 125 used an explicit scheduler seed. Scenario 1294 used the decoded seed.
    for (seed, schedule_override) in [
        (0x6421_d62f_0000_0080, Some(0x10)),
        (0xedd9_28da_0000_0080, None),
    ] {
        arbtest::arbtest(|u| {
            let schedule = u.arbitrary()?;
            let scenario = SharedScenario::decode_pinned(u)?;
            assert_eq!(scenario.settings.disk_blocks, 16_388);
            assert_eq!(scenario.settings.merged_up_to, 4 * MIB);
            assert!(!scenario.settings.list.omit_tag);
            assert_ne!(scenario.settings.region_bytes(), Some(0));
            assert!(scenario.settings.max_tracked_paths.is_none());
            for operation in scenario.operations() {
                if let MoveFiles { files } = operation {
                    assert_eq!(files.len(), 1);
                }
            }
            TestSchedule::fuzzed(schedule_override.unwrap_or(schedule), move || {
                scenario.play()
            });
            Ok(())
        })
        .seed(seed)
        .run();
    }
}

#[test]
fn retries_and_owner_loss_across_concurrent_reads() {
    for (seed, schedule) in [
        // A timeout retry precedes a reboot and a fresh fill.
        (0x6460_0c54_0000_0080, 0xdaa6_6d2c_7ddf_743f),
        // Two pinned reads fall back after a spawned LIST releases the old owner.
        (0xef66_0fa6_0000_0080, 0x7c3c_1188_e50e_6b1e),
        // A lost wake hides EOF from the old session at reboot.
        (0x4e32_fe0a_0000_0080, 0x1fe6_8f0a_f33c_b97a),
    ] {
        arbtest::arbtest(|u| {
            let _: u64 = u.arbitrary()?;
            // The original decoder took no extra choices after these three scripts.
            let scenario = SharedScenario::decode_pinned(u)?;
            assert!(u.is_empty());
            TestSchedule::fuzzed(schedule, move || scenario.play());
            Ok(())
        })
        .seed(seed)
        .run();
    }
}

#[test]
fn arbtest_general_shared_scenarios() {
    for seed in [
        // A canceled client read can leave a block in flight after the last call.
        0xe822_05c7_0000_0080,
        // A cold 76-byte read must leave the path table empty.
        0x86ca_2f96_0000_0080,
    ] {
        arbtest::arbtest(|u| {
            let schedule = u.arbitrary()?;
            let scenario = SharedScenario::decode_pinned(u)?;
            if seed == 0x86ca_2f96_0000_0080 {
                assert_eq!(scenario.settings.region_bytes(), Some(4096));
            }
            TestSchedule::check_with_default_seeds(&[schedule], 1, move || scenario.play());
            Ok(())
        })
        .seed(seed)
        .run();
    }
    let run_seed = |seed: u64, pct: bool| {
        arbtest::arbtest(|u| {
            let schedule = u.arbitrary()?;
            let scenario: SharedScenario = u.arbitrary()?;
            if pct {
                TestSchedule::iterations(1, move || scenario.play());
            } else {
                TestSchedule::check_with_default_seeds(&[schedule], 1, move || scenario.play());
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
        let seed = u64::from(count.wrapping_mul(0x85eb_ca6b) ^ env_mix) << 32;
        run_seed(seed | 128, count <= 16);
        // Also exercise scripts that reach the operation limit.
        if count.is_multiple_of(4) {
            run_seed(seed | 256, count <= 16);
        }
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
        TestSchedule::fuzzed(seed, move || scenario.play());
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
    TestSchedule::once(move || scenario.play());
}

#[test]
fn empty_streaming_list_does_not_flush_queued_forgets() {
    arbtest::arbtest(|u| {
        let schedule: u64 = u.arbitrary()?;
        let scenario: SharedScenario = u.arbitrary()?;
        // This script uses the general decoder and the original scheduler mask.
        TestSchedule::fuzzed(schedule ^ 0xa1, move || scenario.play());
        Ok(())
    })
    .seed(0xd54b_e803_0000_0080)
    .run();
}
