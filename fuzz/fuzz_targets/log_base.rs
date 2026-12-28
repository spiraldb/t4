#![no_main]

use libfuzzer_sys::fuzz_target;
use t4::__fuzz::FuzzedLogBase;

fuzz_target!(|base: FuzzedLogBase| base.check());
