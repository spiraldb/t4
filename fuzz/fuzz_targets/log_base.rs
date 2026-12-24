#![no_main]

mod log_version;

use arbitrary::{Arbitrary, Unstructured};
use libfuzzer_sys::fuzz_target;
use log_version::ArbitraryVersion;
use t4::__fuzz::FuzzedLogBase;

fuzz_target!(|input: Input| {
    let base = match input {
        Input::Body(body) => FuzzedLogBase::new(&body),
        Input::Versions { next_id, versions } => FuzzedLogBase::of_versions(
            next_id,
            versions
                .into_iter()
                .map(ArbitraryVersion::into_fuzzed)
                .collect(),
        ),
    };
    base.check_in(|| tempfile::tempdir().unwrap());
});

#[derive(Debug)]
enum Input {
    Body(Vec<u8>),
    Versions {
        next_id: u64,
        versions: Vec<ArbitraryVersion>,
    },
}

impl<'a> Arbitrary<'a> for Input {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        if u.arbitrary()? {
            return Ok(Self::Body(u.arbitrary()?));
        }
        let next_id = u.int_in_range(0..=6)?;
        let versions = ArbitraryVersion::arbitrary_list(u, 4)?;
        Ok(Self::Versions { next_id, versions })
    }
}
