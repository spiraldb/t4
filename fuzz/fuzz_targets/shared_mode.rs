#![cfg_attr(
    not(t4_simulated),
    expect(
        clippy::panic,
        reason = "This target requires the simulated transport."
    )
)]
#![no_main]

//! An owner and its clients run by a script, on shuttle: build it with
//! `RUSTFLAGS="--cfg t4_simulated"` (`fuzz/README.md`).

#[cfg(t4_simulated)]
libfuzzer_sys::fuzz_target!(|input: (u64, t4::__fuzz::SharedScenario)| {
    t4_fuzz::FuzzTargets::check_shared(input)
});

#[cfg(not(t4_simulated))]
libfuzzer_sys::fuzz_target!(|_input: &[u8]| {
    panic!("shared_mode runs on shuttle: build it with RUSTFLAGS=\"--cfg t4_simulated\"");
});
