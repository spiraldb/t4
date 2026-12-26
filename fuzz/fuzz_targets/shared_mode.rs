#![no_main]

//! An owner and its clients run by a script, on shuttle: build it with
//! `RUSTFLAGS="--cfg t4_simulated"` (`fuzz/README.md`).

#[cfg(t4_simulated)]
mod scenario {
    use t4::__fuzz::SharedScenario;

    libfuzzer_sys::fuzz_target!(|input: (u64, SharedScenario)| {
        input.1.run(input.0);
    });
}

#[cfg(not(t4_simulated))]
libfuzzer_sys::fuzz_target!(|_input: &[u8]| {
    panic!("shared_mode runs on shuttle: build it with RUSTFLAGS=\"--cfg t4_simulated\"");
});
