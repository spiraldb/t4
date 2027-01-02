#![expect(
    clippy::expect_used,
    reason = "An unexpected result fails the scenario."
)]
#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
use std::num::NonZeroU8;
use std::ops::Range;
use std::time::Duration;

use arbitrary::Arbitrary;
use arbitrary::Unstructured;
#[cfg(test)]
use arbtest::arbitrary;

use super::FuzzedHello;
use super::FuzzedPath;
use super::FuzzedRead;
use super::FuzzedSession;
use super::FuzzedSpan;
use super::FuzzedStep;
use crate::cache::policy::PlannedGet;
use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPlan;

const MIB: u64 = 1 << 20;

impl<'a> Arbitrary<'a> for FuzzedSession {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        // These bounds determine how shared_owner decodes the nightly corpus.
        Self::arbitrary_bounded(u, 3, 40)
    }
}

impl FuzzedSession {
    /// Steps mostly name one of these few reads, so that they meet on one.
    const WORKING_READS: u16 = 8;
    /// The least read number a byte can't hold.
    const PAST_A_BYTE: u16 = 1 << 8;
    /// Past every read `read` often names.
    const BATCH_READS_FROM: u16 = Self::PAST_A_BYTE + Self::WORKING_READS;
    /// Not one of `call`'s, so that those still say whose read an answer is.
    const BATCH_CALL: u8 = u8::MAX;

    pub(super) fn arbitrary_bounded(
        u: &mut Unstructured<'_>,
        most_reads: i32,
        most_steps: usize,
    ) -> arbitrary::Result<Self> {
        let seed = u.arbitrary()?;
        let coalescing = u.arbitrary()?;
        let fence = u.arbitrary()?;
        let hello = Self::hello(u)?;
        let reads = (0..u.int_in_range(0..=most_reads)?)
            .map(|_| Ok(FuzzedRead::new(u.arbitrary()?, Self::range(u)?)))
            .collect::<arbitrary::Result<_>>()?;
        let mut steps = Vec::new();
        while !u.is_empty() && steps.len() < most_steps {
            let kind = u.int_in_range(0..=24)?;
            if kind == 20 && most_steps - steps.len() >= 4 {
                steps.extend(FuzzedStep::oversized_during_fetch(
                    Self::call(u)?,
                    Self::read(u)?,
                ));
            } else {
                steps.push(Self::step(u, kind)?);
            }
        }
        Ok(Self::new(seed, hello, steps, reads).with_transport(coalescing, fence))
    }

    fn hello(u: &mut Unstructured<'_>) -> arbitrary::Result<FuzzedHello> {
        let region = u.arbitrary()?;
        Ok(match u.int_in_range(0..=9)? {
            0 => FuzzedHello::Versioned {
                version: u.arbitrary()?,
                region,
            },
            1 => FuzzedHello::ReadOnly { region },
            2 => FuzzedHello::Raw {
                bytes: Self::bytes(u, 24)?,
                region,
            },
            3 => FuzzedHello::DescriptorMismatch { region },
            4 => FuzzedHello::WrongFile { region },
            _ => FuzzedHello::Admitted { region },
        })
    }

    fn step(u: &mut Unstructured<'_>, kind: u8) -> arbitrary::Result<FuzzedStep> {
        Ok(match kind {
            14..=16 => Self::retire(u)?,
            17 | 18 => {
                let read = Self::read(u)?;
                let mut batch = vec![
                    FuzzedStep::start_read(Self::call(u)?, read),
                    if u.arbitrary()? {
                        FuzzedStep::ForgetAllPaths
                    } else {
                        FuzzedStep::ForgetPath {
                            path: FuzzedPath::Picked(0),
                            scope: u.int_in_range(0..=3)?,
                            e_tag: None,
                            size: None,
                        }
                    },
                ];
                if u.arbitrary()? {
                    batch.push(FuzzedStep::EndRead { read });
                }
                if u.arbitrary()? {
                    batch.push(Self::retire(u)?);
                }
                FuzzedStep::Batch(batch)
            }
            1 => {
                let count = u.int_in_range(3..=8u64)?;
                let stride = *u.choose(&[1, 2, 4096, 8192, 16384])?;
                FuzzedStep::StartRead {
                    call: Self::call(u)?,
                    read: Self::read(u)?,
                    path: FuzzedPath::Picked(u.int_in_range(0..=1)?),
                    e_tag: None,
                    size: None,
                    spans: (0..count).map(|i| i * stride..i * stride + 1).collect(),
                    intent: None,
                    output: None,
                }
            }
            0 => FuzzedStep::StartRead {
                call: Self::call(u)?,
                read: Self::read(u)?,
                path: Self::path(u)?,
                e_tag: match u.int_in_range(0..=7)? {
                    0 => Some(u.arbitrary()?),
                    _ => None,
                },
                size: match u.int_in_range(0..=7)? {
                    0 => Some(u.int_in_range(0..=4 * MIB)?),
                    1 => Some(Self::any_size(u)?),
                    _ => None,
                },
                spans: match u.choose_index(5)? {
                    0 => vec![0..1, 8192..8193],
                    1 => vec![Self::range(u)?, Self::range(u)?],
                    2 => vec![],
                    _ => vec![Self::range(u)?],
                },
                intent: match u.int_in_range(0..=5)? {
                    0 => Some(ReadIntent::Latency),
                    1 => Some(ReadIntent::Throughput),
                    2 => Some(ReadIntent::Warm),
                    3 => Some(ReadIntent::Bypass),
                    _ => None,
                },
                output: match u.int_in_range(0..=3)? {
                    0 => None,
                    1 => Some(Self::named_span(u)?),
                    _ => Some(FuzzedSpan::Fresh),
                },
            },
            2 => FuzzedStep::TakeGets {
                call: Self::call(u)?,
                read: Self::read(u)?,
                plan: Self::plan(u)?,
            },
            3 => FuzzedStep::Land {
                read: Self::read(u)?,
                fetch: Self::fetch(u)?,
                len: Self::len(u)?,
            },
            4 => FuzzedStep::LandStaged {
                read: Self::read(u)?,
                fetch: Self::fetch(u)?,
                len: Self::len(u)?,
                staged: match u.int_in_range(0..=2)? {
                    0 => Self::named_span(u)?,
                    _ => FuzzedSpan::Fresh,
                },
            },
            5 => FuzzedStep::Commit {
                call: Self::call(u)?,
                read: Self::read(u)?,
                fetch: Self::fetch(u)?,
            },
            6 => FuzzedStep::Abandon {
                read: Self::read(u)?,
                fetch: Self::fetch(u)?,
            },
            7 => FuzzedStep::Finish {
                call: Self::call(u)?,
                read: Self::read(u)?,
            },
            8 => FuzzedStep::EndRead {
                read: Self::read(u)?,
            },
            9 => FuzzedStep::KnownSize {
                call: Self::call(u)?,
                path: Self::path(u)?,
                e_tag: if u.arbitrary()? {
                    Some(Self::e_tag(u)?)
                } else {
                    None
                },
            },
            10 => match u.int_in_range(0..=3)? {
                0 => FuzzedStep::Hello {
                    version: u.arbitrary()?,
                    region: u.arbitrary()?,
                },
                1 => FuzzedStep::CutOff {
                    length: match u.arbitrary()? {
                        true => u.int_in_range(0..=MIB)?,
                        false => Self::any_size(u)?,
                    },
                    body: Self::bytes(u, 64)?,
                },
                _ => FuzzedStep::Frame {
                    body: Self::bytes(u, 64)?,
                },
            },
            11 => FuzzedStep::Scribble {
                offset: u.arbitrary()?,
                len: u.int_in_range(0..=MIB as u32)?,
                byte: u.arbitrary()?,
            },
            12 | 13 => FuzzedStep::Fence,
            19 | 20 => FuzzedStep::Oversized {
                call: Self::call(u)?,
                read: Self::read(u)?,
            },
            // A session may have 256 reads open, whatever their numbers. Other steps rarely
            // start one of these, so the owner takes each up to its limit.
            21 if u.ratio(1, 8)? => {
                let count = u.int_in_range(255..=257)?;
                FuzzedStep::Batch(
                    (Self::BATCH_READS_FROM..Self::BATCH_READS_FROM + count)
                        .map(|read| FuzzedStep::start_read(Self::BATCH_CALL, read))
                        .collect(),
                )
            }
            // A few pipelined frames, or about the 2,048 an inbox holds.
            21 => FuzzedStep::Burst {
                read: Self::read(u)?,
                fetch: Self::fetch(u)?,
                count: if u.ratio(1, 4)? {
                    u.int_in_range(2047..=2052)?
                } else {
                    u.int_in_range(2..=16)?
                },
            },
            _ => FuzzedStep::Proceed {
                read: Self::read(u)?,
                file: u.int_in_range(0..=3)?,
                staged: u.arbitrary()?,
            },
        })
    }

    fn retire(u: &mut Unstructured<'_>) -> arbitrary::Result<FuzzedStep> {
        if u.ratio(1, 4)? {
            return Ok(FuzzedStep::ForgetAllPaths);
        }
        let bounds = u.int_in_range(0..=9)?;
        Ok(FuzzedStep::ForgetPath {
            path: if bounds == 0 {
                FuzzedPath::Named(vec![b'p'; 1025])
            } else {
                Self::path(u)?
            },
            scope: u.int_in_range(0..=3)?,
            e_tag: match bounds {
                1 => Some("e".repeat(1025)),
                2 => Some(u.arbitrary()?),
                _ => None,
            },
            size: u.arbitrary()?,
        })
    }

    /// Mostly a working read; often one a byte can't tell from those; sometimes any.
    fn read(u: &mut Unstructured<'_>) -> arbitrary::Result<u16> {
        Ok(match u.int_in_range(0..=7)? {
            0 => u.arbitrary()?,
            1 | 2 => Self::PAST_A_BYTE + u.int_in_range(0..=Self::WORKING_READS - 1)?,
            _ => u.int_in_range(0..=Self::WORKING_READS - 1)?,
        })
    }

    fn call(u: &mut Unstructured<'_>) -> arbitrary::Result<u8> {
        u.int_in_range(0..=7)
    }

    fn fetch(u: &mut Unstructured<'_>) -> arbitrary::Result<u8> {
        u.int_in_range(0..=2)
    }

    fn len(u: &mut Unstructured<'_>) -> arbitrary::Result<Option<u32>> {
        Ok(match u.arbitrary()? {
            true => None,
            false => Some(u.int_in_range(0..=2 * MIB as u32 + 4096)?),
        })
    }

    fn e_tag(u: &mut Unstructured<'_>) -> arbitrary::Result<String> {
        match u.int_in_range(0..=3)? {
            0 => Ok(String::new()),
            1 => Ok("e".repeat(1024)),
            2 => Ok("e".repeat(1025)),
            _ => u.arbitrary(),
        }
    }

    fn path(u: &mut Unstructured<'_>) -> arbitrary::Result<FuzzedPath> {
        Ok(match u.int_in_range(0..=7)? {
            0 => FuzzedPath::Named(Self::bytes(u, 16)?),
            _ => FuzzedPath::Picked(u.int_in_range(0..=3)?),
        })
    }

    /// Of any order of magnitude, as a uniform `u64` is nearly always past 2^60.
    fn any_size(u: &mut Unstructured<'_>) -> arbitrary::Result<u64> {
        let bits = u.int_in_range(0..=64)?;
        Ok(u.arbitrary::<u64>()?.checked_shr(64 - bits).unwrap_or(0))
    }

    /// Mostly within a few blocks; sometimes any, reversed or past any file.
    fn range(u: &mut Unstructured<'_>) -> arbitrary::Result<Range<u64>> {
        Ok(match u.int_in_range(0..=7)? {
            0 => Self::any_size(u)?..Self::any_size(u)?,
            _ => {
                let start = u.int_in_range(0..=3 * MIB)?;
                start..start + u.int_in_range(0..=3 * MIB)?
            }
        })
    }

    /// Mostly on a page, as an output's span must be, within the 4 MiB the harness names
    /// spans in.
    fn named_span(u: &mut Unstructured<'_>) -> arbitrary::Result<FuzzedSpan> {
        Ok(FuzzedSpan::Named {
            offset: match u.int_in_range(0..=2)? {
                0 => Self::any_size(u)?,
                _ => u.int_in_range(0..=1023_u64)? * 4096,
            },
            len: match u.arbitrary()? {
                true => u.int_in_range(0..=4 * MIB)?,
                false => Self::any_size(u)?,
            },
        })
    }

    fn plan(u: &mut Unstructured<'_>) -> arbitrary::Result<ReadPlan> {
        let gets = (0..u.int_in_range(0..=3)?)
            .map(|_| {
                let blocks = match u.int_in_range(0..=7)? {
                    0 => u.arbitrary::<u32>()?..u.arbitrary()?,
                    _ => {
                        let start = u.int_in_range(0..=3)?;
                        start..start + u.int_in_range(0..=3)?
                    }
                };
                let race = NonZeroU8::new(u.int_in_range(1..=3)?).expect("one at least");
                let get = PlannedGet::new(blocks, race);
                Ok(match u.int_in_range(0..=3)? {
                    0 => get.with_late_race(Duration::from_millis(u.int_in_range(0..=100)?)),
                    _ => get,
                })
            })
            .collect::<arbitrary::Result<_>>()?;
        Ok(ReadPlan::new(gets))
    }

    fn bytes(u: &mut Unstructured<'_>, most: usize) -> arbitrary::Result<Vec<u8>> {
        let len = u.int_in_range(0..=most)?;
        Ok(u.bytes(len)?.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Step 21 opens reads one time in eight and bursts otherwise, one time in four past the
    /// 2,048 frames an inbox holds.
    #[test]
    fn a_generated_step_opens_more_reads_than_a_session_may_or_bursts() {
        use FuzzedStep::*;

        let step = |bytes: &[u8]| {
            FuzzedSession::step(&mut Unstructured::new(bytes), 21).expect("enough bytes")
        };
        let [at_limit, past_limit] = [step(&[0, 1]), step(&[0, 2])];
        let [short_burst, long_burst] = [step(&[1, 3, 0, 0, 1, 0]), step(&[1, 1, 0, 0, 0, 5])];
        assert!(matches!(&at_limit, Batch(reads) if reads.len() == 256));
        assert!(matches!(&past_limit, Batch(reads) if reads.len() == 257));
        assert!(matches!(short_burst, Burst { count: 2, .. }));
        assert!(matches!(long_burst, Burst { count: 2052, .. }));

        let one_more = FuzzedStep::start_read(0, 0);
        let sessions = [
            vec![
                at_limit,
                ExpectConnected(true),
                one_more,
                ExpectConnected(false),
            ],
            vec![past_limit, ExpectConnected(false)],
            vec![short_burst],
            vec![long_burst],
        ];
        for (seed, steps) in (0..).zip(sessions) {
            let hello = FuzzedHello::Admitted { region: true };
            FuzzedSession::new(seed, hello, steps, vec![]).check();
        }
    }
}
