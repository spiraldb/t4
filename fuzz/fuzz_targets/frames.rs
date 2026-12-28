#![no_main]

libfuzzer_sys::fuzz_target!(|input: &[u8]| t4_fuzz::FuzzTargets::frames(input));
