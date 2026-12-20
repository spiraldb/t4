#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use libfuzzer_sys::fuzz_target;
use t4::__fuzz::{FuzzedLogEntry, FuzzedLogRecords, FuzzedVersion};

const MIB: u32 = 1 << 20;

fuzz_target!(|input: Input| {
    let records = input.into_fuzzed();
    let dir = tempfile::tempdir().unwrap();
    records.check(dir.path());
});

#[derive(Debug)]
enum Input {
    Raw(Vec<u8>),
    AfterHeader(Vec<u8>),
    AfterBase(Vec<u8>),
    Structured {
        base: Option<(u64, Vec<Version>)>,
        batches: Vec<Vec<Entry>>,
        mutations: Vec<Mutation>,
    },
}

impl Input {
    fn into_fuzzed(self) -> FuzzedLogRecords {
        match self {
            Self::Raw(bytes) => FuzzedLogRecords::raw(bytes),
            Self::AfterHeader(tail) => FuzzedLogRecords::after_header(tail),
            Self::AfterBase(tail) => FuzzedLogRecords::after_base(tail),
            Self::Structured {
                base,
                batches,
                mutations,
            } => {
                let batches = batches
                    .into_iter()
                    .map(|batch| batch.into_iter().map(Entry::into_fuzzed).collect())
                    .collect();
                let mut records = match base {
                    Some((next_id, versions)) => FuzzedLogRecords::of_base_and_batches(
                        next_id,
                        versions.into_iter().map(Version::into_fuzzed).collect(),
                        batches,
                    ),
                    None => FuzzedLogRecords::of_batches(batches),
                };
                for mutation in mutations {
                    records = mutation.apply(records);
                }
                records
            }
        }
    }
}

#[derive(Debug)]
struct Version {
    id: u64,
    size: u64,
    path: Vec<u8>,
    e_tag: String,
    blocks: Vec<(u32, u32)>,
}

impl Version {
    fn into_fuzzed(self) -> FuzzedVersion {
        FuzzedVersion::new(self.id, self.size, self.path, self.e_tag, self.blocks)
    }
}

#[derive(Debug)]
enum Entry {
    Path {
        id: u64,
        size: u64,
        path: Vec<u8>,
        e_tag: String,
    },
    Add {
        version: u64,
        index: u32,
        chunk: u32,
    },
    Free {
        chunk: u32,
    },
}

impl Entry {
    fn into_fuzzed(self) -> FuzzedLogEntry {
        match self {
            Self::Path {
                id,
                size,
                path,
                e_tag,
            } => FuzzedLogEntry::Path {
                id,
                size,
                path,
                e_tag,
            },
            Self::Add {
                version,
                index,
                chunk,
            } => FuzzedLogEntry::Add {
                version,
                index,
                chunk,
            },
            Self::Free { chunk } => FuzzedLogEntry::Free { chunk },
        }
    }
}

#[derive(Debug)]
enum Mutation {
    BitFlip { offset: usize, bit: u8 },
    ZeroRun { offset: usize, len: usize },
    Truncate { len: usize },
    AppendRaw(Vec<u8>),
}

impl Mutation {
    fn apply(self, records: FuzzedLogRecords) -> FuzzedLogRecords {
        match self {
            Self::BitFlip { offset, bit } => records.with_bit_flip(offset, bit),
            Self::ZeroRun { offset, len } => records.with_zero_run(offset, len),
            Self::Truncate { len } => records.with_truncate(len),
            Self::AppendRaw(bytes) => records.with_trailing_bytes(bytes),
        }
    }
}

impl<'a> Arbitrary<'a> for Input {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        match u.int_in_range(0..=5)? {
            0 => Ok(Self::Raw(u.arbitrary()?)),
            1 => Ok(Self::AfterHeader(u.arbitrary()?)),
            2 => Ok(Self::AfterBase(u.arbitrary()?)),
            _ => {
                let base = if u.arbitrary()? {
                    let next_id = u.int_in_range(0..=6)?;
                    let mut versions = (0..u.int_in_range(0..=3)?)
                        .map(|_| Version::arbitrary(u))
                        .collect::<arbitrary::Result<Vec<_>>>()?;
                    if u.arbitrary()? {
                        versions.sort_by(|one, other| one.path.cmp(&other.path));
                    }
                    Some((next_id, versions))
                } else {
                    None
                };
                let batches = (0..u.int_in_range(0..=6)?)
                    .map(|_| {
                        (0..u.int_in_range(0..=6)?)
                            .map(|_| Entry::arbitrary(u))
                            .collect::<arbitrary::Result<Vec<_>>>()
                    })
                    .collect::<arbitrary::Result<Vec<_>>>()?;
                let mutations = (0..u.int_in_range(0..=3)?)
                    .map(|_| Mutation::arbitrary(u))
                    .collect::<arbitrary::Result<Vec<_>>>()?;
                Ok(Self::Structured {
                    base,
                    batches,
                    mutations,
                })
            }
        }
    }
}

impl<'a> Arbitrary<'a> for Version {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let id = u.int_in_range(0..=6)?;
        let size = u64::from(u.int_in_range(0..=4 * MIB + 1)?);
        let path = (0..u.int_in_range(0..=2)?)
            .map(|_| u.int_in_range(b'a'..=b'c'))
            .collect::<arbitrary::Result<_>>()?;
        let e_tag = u.arbitrary()?;
        let mut blocks = (0..u.int_in_range(0..=4)?)
            .map(|_| Ok((u.int_in_range(0..=5)?, u.int_in_range(0..=8)?)))
            .collect::<arbitrary::Result<Vec<_>>>()?;
        if u.arbitrary()? {
            blocks.sort_unstable();
        }
        Ok(Self {
            id,
            size,
            path,
            e_tag,
            blocks,
        })
    }
}

impl<'a> Arbitrary<'a> for Entry {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        match u.int_in_range(0..=2)? {
            0 => {
                let id = u.int_in_range(0..=8)?;
                let size = u64::from(u.int_in_range(0..=4 * MIB + 1)?);
                let path = (0..u.int_in_range(0..=2)?)
                    .map(|_| u.int_in_range(b'a'..=b'c'))
                    .collect::<arbitrary::Result<_>>()?;
                let e_tag = u.arbitrary()?;
                Ok(Self::Path {
                    id,
                    size,
                    path,
                    e_tag,
                })
            }
            1 => Ok(Self::Add {
                version: u.int_in_range(0..=8)?,
                index: u.int_in_range(0..=5)?,
                chunk: u.int_in_range(0..=8)?,
            }),
            _ => Ok(Self::Free {
                chunk: u.int_in_range(0..=8)?,
            }),
        }
    }
}

impl<'a> Arbitrary<'a> for Mutation {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        match u.int_in_range(0..=3)? {
            0 => Ok(Self::BitFlip {
                offset: usize::from(u.arbitrary::<u16>()?),
                bit: u.int_in_range(0..=7)?,
            }),
            1 => Ok(Self::ZeroRun {
                offset: usize::from(u.arbitrary::<u16>()?),
                len: usize::from(u.int_in_range(1u16..=64)?),
            }),
            2 => Ok(Self::Truncate {
                len: usize::from(u.arbitrary::<u16>()?),
            }),
            _ => Ok(Self::AppendRaw(u.arbitrary()?)),
        }
    }
}
