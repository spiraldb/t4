#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use libfuzzer_sys::fuzz_target;
use t4::__fuzz::FuzzedLogRecords;

fuzz_target!(|target: TargetInput| {
    match target {
        TargetInput::ValidMultiRecord(records) => records.check_valid_multi_record(),
        TargetInput::General(input) => input.check(),
    }
});

#[derive(Debug)]
enum TargetInput {
    ValidMultiRecord(FuzzedLogRecords),
    General(FuzzedLogRecords),
}

impl<'a> Arbitrary<'a> for TargetInput {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        if u.arbitrary()? {
            Ok(Self::ValidMultiRecord(
                FuzzedLogRecords::arbitrary_valid_multi_record(u)?,
            ))
        } else {
            Ok(Self::General(u.arbitrary()?))
        }
    }
}
