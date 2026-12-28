#![no_main]

//! Shared mode's owner, serving a client whose frames the input picks while a well-behaved client
//! reads beside it. Its owner and clients run on shuttle: build it with
//! `RUSTFLAGS="--cfg t4_simulated"` (`fuzz/README.md`).

#[cfg(t4_simulated)]
libfuzzer_sys::fuzz_target!(|input: t4_fuzz::OwnerInput| t4_fuzz::FuzzTargets::check_owner(input));

#[cfg(not(t4_simulated))]
libfuzzer_sys::fuzz_target!(|_input: &[u8]| {
    panic!("shared_owner runs on shuttle: build it with RUSTFLAGS=\"--cfg t4_simulated\"");
});
