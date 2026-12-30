#![cfg_attr(
    not(t4_simulated),
    expect(
        clippy::panic,
        reason = "This target requires the simulated transport."
    )
)]
#![no_main]

//! Shared mode's owner, serving a client whose frames the input picks while a well-behaved client
//! reads beside it. Its owner and clients run on shuttle: build it with
//! `RUSTFLAGS="--cfg t4_simulated"` (`fuzz/README.md`).

#[cfg(t4_simulated)]
libfuzzer_sys::fuzz_target!(|session: t4::__fuzz::FuzzedSession| {
    t4_fuzz::FuzzTargets::check_owner(session)
});

#[cfg(not(t4_simulated))]
libfuzzer_sys::fuzz_target!(|_input: &[u8]| {
    panic!("shared_owner runs on shuttle: build it with RUSTFLAGS=\"--cfg t4_simulated\"");
});
