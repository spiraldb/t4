#[cfg(feature = "__fuzz")]
use std::time::Duration;

use arbtest::arbtest;
use pollster::block_on;
#[cfg(feature = "__fuzz")]
use t4::policy::{ChunkId, Tier};
use t4_models::{Op, Scenario};

use super::PropertyBudget;
use super::equivalence::{self, EquivalenceHarness};

#[cfg(feature = "__fuzz")]
struct ActiveInspector;

#[cfg(feature = "__fuzz")]
impl equivalence::CacheInspector for ActiveInspector {
    fn abandon_persistence(cache: &t4::T4Caching) {
        cache.abandon_persistence();
    }

    fn wait_until_at_rest(
        cache: &t4::T4Caching,
        timeout: Duration,
    ) -> Option<Result<Vec<(Tier, ChunkId)>, String>> {
        Some(cache.wait_until_at_rest(timeout))
    }

    async fn check_what_a_kill_keeps(
        cache: &t4::T4Caching,
        expected: &equivalence::ExpectedVersionBytes<'_>,
    ) -> Result<(), String> {
        cache.check_what_a_kill_keeps(expected).await
    }
}

#[cfg(not(feature = "__fuzz"))]
type ActiveInspector = equivalence::NoopCacheInspector;

struct T4CachingRunner;

impl T4CachingRunner {
    fn run(scenario: &Scenario) {
        let mut harness = EquivalenceHarness::<ActiveInspector>::new(scenario);
        block_on(harness.run(scenario.operations()));
    }
}

#[test]
fn t4_caching_matches_reference_model() {
    let mut completed = 0usize;
    arbtest(|u| {
        let scenario = Scenario::arbitrary_bounded(u, 2, 16, true)?;
        T4CachingRunner::run(&scenario);
        completed += 1;
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(250))
    .size_min(64)
    .size_max(1024)
    .run();
    assert!(completed > 0, "expected at least one completed scenario");
}

#[test]
fn t4_caching_deterministic_seeds() {
    let mut completed = 0usize;
    let mut saw_memory_only = false;
    let mut saw_disk_requested = false;
    let mut saw_small_log = false;
    let mut saw_bounded_paths = false;
    let mut saw_write_through = false;
    let mut saw_no_write_through = false;
    let mut saw_kill = false;

    let seeds = (0u64..12)
        .map(|idx| ((0xCAFE_BAB1u64 + idx) << 32) | 0x0000_0400)
        // Seed verified to trigger online log compaction, bounded-path eviction, and disk kill.
        .chain(std::iter::once(0xCAFE_BB0F_0000_0400));

    for seed in seeds {
        // Low 32 bits of an arbtest seed encode the entropy buffer length (1024 bytes).
        arbtest(|u| {
            let scenario = Scenario::arbitrary_bounded(u, 2, 24, true)?;
            let config = scenario.config();
            saw_memory_only |= config.is_memory_only();
            saw_disk_requested |= !config.is_memory_only();
            saw_small_log |= config.max_log_bytes().is_some();
            saw_bounded_paths |= config.max_tracked_paths().is_some();
            saw_write_through |= config.write_through_limit().is_some();
            saw_no_write_through |= config.write_through_limit().is_none();
            saw_kill |= scenario
                .operations()
                .iter()
                .any(|op| matches!(op, Op::Kill { .. }));
            T4CachingRunner::run(&scenario);
            completed += 1;
            Ok(())
        })
        .seed(seed)
        .run();
    }
    assert_eq!(completed, 13);
    assert!(
        saw_memory_only && saw_disk_requested,
        "deterministic T4Caching seeds must include both memory-only and disk-backed scenarios"
    );
    assert!(
        saw_small_log && saw_bounded_paths && saw_write_through && saw_no_write_through,
        "deterministic T4Caching seeds must exercise small max_log_bytes, max_tracked_paths, and write-through on/off"
    );
    assert!(
        saw_kill,
        "deterministic T4Caching seeds must exercise Op::Kill"
    );
}

#[test]
fn switching_disk_file_sets_scopes_local_retirements_to_each_log() {
    use arbtest::arbitrary::Unstructured;
    use t4_models::{
        BLOCK_SIZE, ByteRange, CacheFileNames, FileName, FileSize, PAGE_SIZE, ReadRequest,
    };

    let mut u = Unstructured::new(&[0u8; 256]);
    let scenario = Scenario::arbitrary_bounded(&mut u, 1, 1, false).unwrap();
    assert!(!scenario.config().is_memory_only());
    let f0 = FileName::new(0);
    let f1 = FileName::new(1);
    let ops = [
        Op::Restart {
            on: Some(CacheFileNames::new(vec![0])),
        },
        Op::Put {
            file: f0,
            size: FileSize::new(2 * BLOCK_SIZE),
        },
        Op::Get(ReadRequest::new(f0, ByteRange::Full)),
        // Spill f0's blocks from memory to cache0.log.
        Op::Put {
            file: f1,
            size: FileSize::new(4 * BLOCK_SIZE),
        },
        Op::Get(ReadRequest::new(f1, ByteRange::Full)),
        // Switch to independent file-set [1] and overwrite f0 there.
        Op::Restart {
            on: Some(CacheFileNames::new(vec![1])),
        },
        Op::Put {
            file: f0,
            size: FileSize::new(PAGE_SIZE),
        },
        // Switch back to untouched file-set [0]; cache0.log legitimately retains f0's first version
        // until slot 0 itself retires or refreshes f0.
        Op::Restart {
            on: Some(CacheFileNames::new(vec![0])),
        },
        Op::Put {
            file: f0,
            size: FileSize::new(2 * PAGE_SIZE),
        },
        Op::Restart {
            on: Some(CacheFileNames::new(vec![0])),
        },
        Op::Get(ReadRequest::new(f0, ByteRange::Full)),
    ];
    let mut harness = EquivalenceHarness::<ActiveInspector>::new(&scenario);
    block_on(harness.run(&ops));
}

#[test]
fn write_through_releases_each_canceled_write_before_the_next_operation() {
    use arbtest::arbitrary::Unstructured;
    use t4_models::{FileName, FileSize, PAGE_SIZE, TierConfig};

    let scenario =
        Scenario::arbitrary_bounded(&mut Unstructured::new(&[255; 256]), 1, 1, false).unwrap();
    assert_eq!(
        scenario.config().write_through_limit(),
        Some(TierConfig::DEFAULT_WRITE_THROUGH_LIMIT)
    );
    let file = FileName::new(0);
    let mut ops = Vec::new();
    for (multipart, polls) in [(false, 1), (true, 1), (true, 2), (true, 3)] {
        ops.push(Op::GiveUpWrite {
            file,
            size: FileSize::new(PAGE_SIZE + 1),
            multipart,
            polls,
        });
        ops.push(Op::Put {
            file,
            size: FileSize::new(PAGE_SIZE),
        });
    }
    let mut harness = EquivalenceHarness::<ActiveInspector>::new(&scenario);
    block_on(harness.run(&ops));
}

#[cfg(unix)]
#[test]
fn shared_owner_and_client_match_the_reference_model() {
    use t4_models::{FileName, FileSize, PAGE_SIZE};

    let mut completed = 0;
    arbtest(|u| {
        let scenario = Scenario::arbitrary_bounded(u, 1, 16, false)?;
        let file = FileName::new(0);
        // Force a client overwrite even in a script with no mutations.
        let mut ops = vec![
            Op::Put {
                file,
                size: FileSize::new(PAGE_SIZE),
            },
            Op::PutMultipart {
                file,
                size: FileSize::new(PAGE_SIZE + 1),
            },
        ];
        ops.extend_from_slice(scenario.operations());
        block_on(EquivalenceHarness::<ActiveInspector>::run_shared(
            &scenario, &ops,
        ));
        completed += 1;
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(250))
    .size_min(128)
    .size_max(1024)
    .run();
    assert!(completed > 0);
}
