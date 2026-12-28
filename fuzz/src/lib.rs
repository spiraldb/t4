//! The fuzz binaries and corpus tests use the same checks.

#[path = "../../tests/support/equivalence.rs"]
mod equivalence;

use arbitrary::{Arbitrary, Unstructured};
use equivalence::{CacheInspector, EquivalenceHarness, ExpectedVersionBytes};
use pollster::block_on;
use t4::__fuzz::{FuzzedFrame, FuzzedLogBase, FuzzedLogRecords};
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

/// The binaries keep typed inputs for `cargo fuzz fmt`. Replay decodes bytes before the same checks.
pub struct FuzzTargets;

impl FuzzTargets {
    // Match the typed libfuzzer_sys macro. It rejects short inputs and decode errors.
    fn replay<'a, T: Arbitrary<'a>>(bytes: &'a [u8], check: fn(T)) {
        if bytes.len() >= T::size_hint(0).0
            && let Ok(input) = T::arbitrary_take_rest(Unstructured::new(bytes))
        {
            check(input);
        }
    }

    pub fn cache_equivalence(bytes: &[u8]) {
        Self::replay(bytes, Self::check_scenario);
    }

    pub fn check_scenario(scenario: Scenario) {
        let mut harness = EquivalenceHarness::<FuzzInspector>::new(&scenario);
        block_on(harness.run(scenario.operations()));
    }

    pub fn frames(body: &[u8]) {
        let frame = FuzzedFrame::new(body);
        frame.check_as_client_frame();
        frame.check_as_owner_frame();
    }

    pub fn log_base(bytes: &[u8]) {
        Self::replay(bytes, Self::check_base);
    }

    pub fn check_base(base: FuzzedLogBase) {
        base.check();
    }

    pub fn log_records(bytes: &[u8]) {
        Self::replay(bytes, Self::check_records);
    }

    pub fn check_records(input: LogRecords) {
        match input {
            LogRecords::ValidMultiRecord(records) => records.check_valid_multi_record(),
            LogRecords::General(records) => records.check(),
        }
    }
}

#[derive(Debug)]
pub enum LogRecords {
    ValidMultiRecord(FuzzedLogRecords),
    General(FuzzedLogRecords),
}

impl<'a> Arbitrary<'a> for LogRecords {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        if u.arbitrary()? {
            Ok(Self::ValidMultiRecord(
                FuzzedLogRecords::arbitrary_valid_multi_record(u)?,
            ))
        } else {
            Ok(Self::General(u.arbitrary()?))
        }
    }
}

#[cfg(t4_simulated)]
pub use shared::OwnerInput;

#[cfg(t4_simulated)]
mod shared {
    use std::fmt;
    use std::num::NonZeroU8;
    use std::ops::Range;
    use std::time::Duration;

    use super::FuzzTargets;
    use arbitrary::{Arbitrary, Unstructured};
    use t4::__fuzz::{
        FuzzedHello, FuzzedPath, FuzzedRead, FuzzedSession, FuzzedSpan, FuzzedStep, SharedScenario,
    };
    use t4::policy::{PlannedGet, ReadIntent, ReadPlan};

    const MIB: u64 = 1 << 20;
    const MOST_READS: i32 = 3;
    const MOST_STEPS: usize = 40;

    include!("../../src/cache/t4_caching/shared_fuzzing/session_generator.rs");

    #[derive(Debug)]
    pub struct OwnerInput(FuzzedSession);

    impl<'a> Arbitrary<'a> for OwnerInput {
        fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
            Ok(Self(ArbitrarySession::arbitrary(u)?.0))
        }
    }

    impl FuzzTargets {
        pub fn shared_owner(bytes: &[u8]) {
            Self::replay(bytes, Self::check_owner);
        }

        pub fn check_owner(input: OwnerInput) {
            input.0.check();
        }

        pub fn shared_mode(bytes: &[u8]) {
            Self::replay(bytes, Self::check_shared);
        }

        pub fn check_shared((seed, scenario): (u64, SharedScenario)) {
            scenario.run(seed);
        }
    }
}
