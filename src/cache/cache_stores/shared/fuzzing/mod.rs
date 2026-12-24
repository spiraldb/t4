//! An owner served one client whose frames the fuzzer picks, while a well-behaved client reads
//! beside it (`fuzz/README.md`, `shared_owner`).
use std::ops::Range;

use object_store::ObjectMeta;
use shuttle::future::block_on;

use super::protocol::Transport;
use crate::cache::policy::{ReadIntent, ReadPlan};
use crate::cache::{BLOCK_SIZE_U64, T4Caching};
use crate::io::file_system::FileSystem;
use crate::io::sync::{Arc, thread};
#[cfg(t4_simulated)]
use crate::io::test_schedule::TestSchedule;

mod misbehaving_client;
mod shared_files;

use misbehaving_client::MisbehavingClient;
use shared_files::SharedFiles;

#[derive(Debug)]
pub struct FuzzedSession {
    seed: u64,
    hello: FuzzedHello,
    steps: Vec<FuzzedStep>,
    reads: Vec<FuzzedRead>,
}

#[derive(Clone, Debug)]
pub enum FuzzedHello {
    Admitted {
        region: bool,
    },
    Versioned {
        version: u32,
        region: bool,
    },
    /// Its descriptor of the cache file can't write it.
    ReadOnly {
        region: bool,
    },
    /// A hello's bytes, as many as there are, with its descriptors.
    Raw {
        bytes: Vec<u8>,
        region: bool,
    },
}

/// Each frame is well formed; most aren't where the protocol allows them. A fetch's bytes are its
/// true bytes where the client knows the fetch, as a shared file's must be.
#[derive(Clone, Debug)]
pub enum FuzzedStep {
    StartRead {
        call: u8,
        read: u8,
        path: FuzzedPath,
        /// The file's own unless set.
        e_tag: Option<String>,
        size: Option<u64>,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        output: Option<FuzzedSpan>,
    },
    TakeGets {
        call: u8,
        read: u8,
        plan: ReadPlan,
    },
    /// `len` bytes, or the rest of the fetch.
    Land {
        read: u8,
        fetch: u8,
        len: Option<u32>,
    },
    LandStaged {
        read: u8,
        fetch: u8,
        len: Option<u32>,
        staged: FuzzedSpan,
    },
    Commit {
        call: u8,
        read: u8,
        fetch: u8,
    },
    Abandon {
        read: u8,
        fetch: u8,
    },
    Finish {
        call: u8,
        read: u8,
    },
    EndRead {
        read: u8,
    },
    KnownSize {
        call: u8,
        path: FuzzedPath,
    },
    Hello {
        version: u32,
        region: bool,
    },
    /// Any body, after its length.
    Frame {
        body: Vec<u8>,
    },
    /// A length, and fewer bytes than it says, maybe: the client killed mid-frame.
    CutOff {
        length: u64,
        body: Vec<u8>,
    },
    /// The client writes its own region, lent or not.
    Scribble {
        offset: u64,
        len: u32,
        byte: u8,
    },
    /// Waits for the owner to answer what came before, or close.
    Fence,
    /// What a well-behaved client sends next for `read`, as far as the owner's answers say: a
    /// read of `file` if none, then its plans, its fetches (`staged` in the region, if any) and
    /// their commits, its finish, and its end.
    Proceed {
        read: u8,
        file: u8,
        staged: bool,
    },
}

#[derive(Clone, Debug)]
pub enum FuzzedPath {
    /// One of the store's files, or past them a path it doesn't hold.
    Picked(u8),
    Named(Vec<u8>),
}

#[derive(Clone, Debug)]
pub enum FuzzedSpan {
    /// Free in the region, and as long as the bytes need.
    Fresh,
    Named {
        offset: u64,
        len: u64,
    },
}

/// A read of the well-behaved client's, of the files it shares with the other.
#[derive(Clone, Debug)]
pub struct FuzzedRead {
    file: u8,
    range: Range<u64>,
}

impl FuzzedRead {
    pub fn new(file: u8, range: Range<u64>) -> Self {
        Self { file, range }
    }
}

impl FuzzedSession {
    const CACHE_FILE: &str = "cache";
    const LOG_FILE: &str = "cache.log";
    const MOST_WAITS: u32 = 10_000;

    /// `seed` picks the schedule: an input replays exactly.
    pub fn new(
        seed: u64,
        hello: FuzzedHello,
        steps: Vec<FuzzedStep>,
        reads: Vec<FuzzedRead>,
    ) -> Self {
        Self {
            seed,
            hello,
            steps,
            reads,
        }
    }

    /// Panics if the owner panics or hangs, if the well-behaved client reads a wrong byte, or
    /// if, once all is quiet, the owner holds anything of the session's or its cache isn't whole.
    pub fn check(self) {
        let session = Arc::new(self);
        #[cfg(t4_simulated)]
        TestSchedule::fuzzed(session.seed, move || session.run());
        #[cfg(not(t4_simulated))]
        {
            let mut config = shuttle::Config::new();
            config.stack_size = 512 * 1024;
            let scheduler = shuttle::scheduler::PctScheduler::new_from_seed(session.seed, 3, 1);
            shuttle::Runner::new(scheduler, config).run(move || session.run());
        }
    }

    fn run(&self) {
        let files = Arc::new(SharedFiles::put());
        let transport = Transport::default();
        let file_system = FileSystem::default();
        let owner = Self::cache(&file_system, &files, &transport).expect("the owner");
        let reader = Self::cache(&file_system, &files, &transport).expect("a client of the owner");
        let reading = {
            let (files, reads) = (Arc::clone(&files), self.reads.clone());
            thread::spawn(move || {
                for read in reads {
                    // An object store refuses an empty range.
                    let meta = &files.read_by_both()[usize::from(read.file) % 2];
                    let start = read.range.start.min(meta.size - 1);
                    let range = start..read.range.end.clamp(start + 1, meta.size);
                    Self::assert_reads(&files, &reader, meta, range);
                }
            })
        };

        let mut client = MisbehavingClient::connect(&file_system, &transport, &self.hello);
        for step in &self.steps {
            client.take(step, &files);
        }
        // Closed or still served, the connection never leaves the owner stuck.
        client.fence();
        let region = client.close();
        reading.join().expect("the well-behaved client's reads");

        let cache_store = owner.cache_store();
        Self::wait_until("every session ended", || cache_store.live_sessions() == 0);
        if let Some(region) = region {
            Self::wait_until("the owner unmapped the region", || !region.lent_to_owner());
        }
        for meta in files.read_by_both() {
            Self::assert_reads(&files, &owner, meta, 0..meta.size);
        }
        let owner_cache = cache_store.local_cache().expect("the owner's cache");
        let mut waits = 0;
        while let Err(error) = owner_cache.check_at_rest() {
            waits += 1;
            assert!(
                waits < Self::MOST_WAITS,
                "the owner's cache once quiet: {error}"
            );
            thread::yield_now();
        }
    }

    fn cache(
        file_system: &FileSystem,
        files: &SharedFiles,
        transport: &Transport,
    ) -> crate::Result<T4Caching> {
        T4Caching::builder(files.store())
            .with_memory_capacity(2 * BLOCK_SIZE_U64)
            .with_disk_file(Self::CACHE_FILE, 3 * BLOCK_SIZE_U64)
            .with_log_file(Self::LOG_FILE)
            .with_multiprocess_sharing()
            .with_test_transport(transport.clone())
            .with_test_file_system(file_system.clone())
            .build()
    }

    fn assert_reads(files: &SharedFiles, cache: &T4Caching, meta: &ObjectMeta, range: Range<u64>) {
        let read = block_on(cache.open_listed(meta.clone()).read(range.clone(), None));
        match read {
            Ok(bytes) => assert!(
                files.hold(meta, range.clone(), &bytes),
                "{} {range:?} read wrong",
                meta.location
            ),
            Err(error) => panic!("{} {range:?} failed: {error}", meta.location),
        }
    }

    fn wait_until(what: &str, done: impl Fn() -> bool) {
        let mut waits = 0;
        while !done() {
            waits += 1;
            assert!(waits < Self::MOST_WAITS, "{what}, never");
            thread::yield_now();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU8;
    use std::time::Duration;

    use arbtest::arbitrary::{self, Arbitrary, Unstructured};

    use super::*;
    use crate::cache::policy::PlannedGet;

    const MIB: u64 = BLOCK_SIZE_U64;

    struct ArbitrarySession(FuzzedSession);

    impl<'a> Arbitrary<'a> for ArbitrarySession {
        fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
            let seed = u.arbitrary()?;
            let hello = Self::hello(u)?;
            let reads = (0..u.int_in_range(0..=2)?)
                .map(|_| Ok(FuzzedRead::new(u.arbitrary()?, Self::range(u)?)))
                .collect::<arbitrary::Result<Vec<_>>>()?;
            let mut steps = Vec::new();
            while !u.is_empty() && steps.len() < Self::MOST_STEPS {
                steps.push(Self::step(u)?);
            }
            Ok(Self(FuzzedSession::new(seed, hello, steps, reads)))
        }
    }

    impl ArbitrarySession {
        const MOST_STEPS: usize = 16;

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
                _ => FuzzedHello::Admitted { region },
            })
        }

        fn step(u: &mut Unstructured<'_>) -> arbitrary::Result<FuzzedStep> {
            Ok(match u.int_in_range(0..=19)? {
                0 | 1 => FuzzedStep::StartRead {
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
                    range: Self::range(u)?,
                    intent: match u.int_in_range(0..=5)? {
                        0 => Some(ReadIntent::Latency),
                        1 => Some(ReadIntent::Throughput),
                        2 => Some(ReadIntent::Warm),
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
                _ => FuzzedStep::Proceed {
                    read: Self::read(u)?,
                    file: u.int_in_range(0..=3)?,
                    staged: u.arbitrary()?,
                },
            })
        }

        fn read(u: &mut Unstructured<'_>) -> arbitrary::Result<u8> {
            u.int_in_range(0..=3)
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

        fn path(u: &mut Unstructured<'_>) -> arbitrary::Result<FuzzedPath> {
            Ok(match u.int_in_range(0..=7)? {
                0 => FuzzedPath::Named(Self::bytes(u, 16)?),
                _ => FuzzedPath::Picked(u.int_in_range(0..=3)?),
            })
        }

        fn any_size(u: &mut Unstructured<'_>) -> arbitrary::Result<u64> {
            let bits = u.int_in_range(0..=64)?;
            Ok(u.arbitrary::<u64>()?.checked_shr(64 - bits).unwrap_or(0))
        }

        fn range(u: &mut Unstructured<'_>) -> arbitrary::Result<Range<u64>> {
            Ok(match u.int_in_range(0..=7)? {
                0 => Self::any_size(u)?..Self::any_size(u)?,
                _ => {
                    let start = u.int_in_range(0..=3 * MIB)?;
                    start..start + u.int_in_range(0..=3 * MIB)?
                }
            })
        }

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
                .collect::<arbitrary::Result<Vec<_>>>()?;
            Ok(ReadPlan::new(gets))
        }

        fn bytes(u: &mut Unstructured<'_>, most: usize) -> arbitrary::Result<Vec<u8>> {
            let len = u.int_in_range(0..=most)?;
            Ok(u.bytes(len)?.to_vec())
        }
    }

    #[test]
    fn arbtest_shared_owner_fuzzed_session_replay() {
        arbtest::arbtest(|u| {
            let session: ArbitrarySession = u.arbitrary()?;
            session.0.check();
            Ok(())
        })
        .budget_ms(300);
    }
}
