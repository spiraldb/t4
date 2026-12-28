#![no_main]

//! A read may answer a version written over behind the cache's back: the cache may still trust
//! it (`doc/03-cache.md`, decision 11).

#[path = "../../tests/support/equivalence.rs"]
mod equivalence;

use equivalence::{CacheInspector, EquivalenceHarness, ExpectedVersionBytes};
use libfuzzer_sys::fuzz_target;
use pollster::block_on;
use t4::T4Caching;
use t4::policy::{ChunkId, Tier};
use t4_models::Scenario;

struct FuzzInspector;

impl CacheInspector for FuzzInspector {
    // Fork workers can exhaust kernel resources before the previous cache releases them.
    #[cfg(unix)]
    fn pause_after_transient_build_error(attempt: u32) {
        std::thread::sleep(std::time::Duration::from_millis(1 << attempt));
    }

    fn abandon_persistence(cache: &T4Caching) {
        cache.abandon_persistence();
    }

    fn wait_until_at_rest(
        cache: &T4Caching,
        timeout: std::time::Duration,
    ) -> Option<Result<Vec<(Tier, ChunkId)>, String>> {
        Some(cache.wait_until_at_rest(timeout))
    }

    async fn check_what_a_kill_keeps(
        cache: &T4Caching,
        expected: &ExpectedVersionBytes<'_>,
    ) -> Result<(), String> {
        cache.check_what_a_kill_keeps(expected).await
    }
}

fuzz_target!(|scenario: Scenario| {
    let mut harness = EquivalenceHarness::<FuzzInspector>::new(&scenario);
    block_on(harness.run(scenario.operations()));
});
