#![no_main]

libfuzzer_sys::fuzz_target!(
    |input: t4::__fuzz::FuzzedLogBase| t4_fuzz::FuzzTargets::check_base(input)
);
