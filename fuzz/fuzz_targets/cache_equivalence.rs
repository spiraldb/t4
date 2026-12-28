#![no_main]

//! A read may answer a version written over behind the cache's back: the cache may still trust
//! it (`doc/03-cache.md`, decision 11).

libfuzzer_sys::fuzz_target!(
    |input: t4_models::Scenario| t4_fuzz::FuzzTargets::check_scenario(input)
);
