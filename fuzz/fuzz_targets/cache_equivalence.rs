#![no_main]

//! A read may answer a version written over behind the cache's back: the cache may still trust
//! it (`doc/03-cache.md`, decision 11).

#[path = "../../tests/support/equivalence.rs"]
mod equivalence;

use equivalence::{
    CacheInspector, EquivalenceHarness, EquivalenceOptions, ExpectedVersionBytes, IoUringFallback,
};
use libfuzzer_sys::fuzz_target;
use pollster::block_on;
use t4::T4Caching;
use t4::policy::{ChunkId, Tier};
use t4_models::Scenario;

struct FuzzInspector;

impl CacheInspector for FuzzInspector {
    fn abandon_persistence(cache: &T4Caching) {
        cache.abandon_persistence();
    }

    fn check_at_rest(cache: &T4Caching) -> Option<Result<Vec<(Tier, ChunkId)>, String>> {
        Some(cache.check_at_rest())
    }

    async fn check_what_a_kill_keeps(
        cache: &T4Caching,
        expected: &ExpectedVersionBytes<'_>,
    ) -> Result<(), String> {
        cache.check_what_a_kill_keeps(expected).await
    }
}

fuzz_target!(|scenario: Scenario| {
    let options = EquivalenceOptions::new(IoUringFallback::Skip, false);
    if let Some(mut harness) = EquivalenceHarness::<FuzzInspector>::new(&scenario, options) {
        block_on(harness.run(scenario.operations()));
    }
});
