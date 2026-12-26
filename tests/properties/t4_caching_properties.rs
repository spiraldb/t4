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
