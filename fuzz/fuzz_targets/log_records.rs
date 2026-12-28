#![no_main]

libfuzzer_sys::fuzz_target!(
    |input: t4_fuzz::LogRecords| t4_fuzz::FuzzTargets::check_records(input)
);
