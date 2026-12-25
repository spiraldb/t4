#![no_main]

//! Shared mode's owner, serving a client whose frames the input picks while a well-behaved client
//! reads beside it. Its owner and clients run on shuttle: build it with
//! `RUSTFLAGS="--cfg t4_simulated"` (`fuzz/README.md`).

#[cfg(t4_simulated)]
mod scenario {
    use std::fmt;
    use std::num::NonZeroU8;
    use std::ops::Range;
    use std::time::Duration;

    use arbitrary::{Arbitrary, Unstructured};
    use libfuzzer_sys::fuzz_target;
    use t4::__fuzz::{FuzzedHello, FuzzedPath, FuzzedRead, FuzzedSession, FuzzedSpan, FuzzedStep};
    use t4::policy::{PlannedGet, ReadIntent, ReadPlan};

    const MIB: u64 = 1 << 20;

    fuzz_target!(|scenario: ArbitrarySession| scenario.0.check());

    const MOST_READS: i32 = 3;
    const MOST_STEPS: usize = 40;

    include!("../../src/cache/cache_stores/shared/fuzzing/session_generator.rs");
}

#[cfg(not(t4_simulated))]
libfuzzer_sys::fuzz_target!(|_input: &[u8]| {
    panic!("shared_owner runs on shuttle: build it with RUSTFLAGS=\"--cfg t4_simulated\"");
});
