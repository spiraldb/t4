#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "An unexpected result fails the scenario."
)]
//! An owner served one client whose frames the fuzzer picks, while a well-behaved client reads
//! beside it (`fuzz/README.md`, `shared_owner`).
use std::ops::Range;

use object_store::ObjectMeta;
use shuttle::future::block_on;

use crate::cache::BLOCK_SIZE_U64;
use crate::cache::T4Caching;
use crate::cache::cache_stores::TestTransport;
use crate::cache::cache_stores::fuzzing::FuzzedHello;
use crate::cache::cache_stores::fuzzing::FuzzedPath;
use crate::cache::cache_stores::fuzzing::FuzzedSpan;
use crate::cache::cache_stores::fuzzing::FuzzedStep;
use crate::cache::cache_stores::fuzzing::MisbehavingClient;
use crate::cache::cache_stores::fuzzing::SharedFiles;
use crate::io::file_system::FileSystem;
use crate::io::sync::Arc;
use crate::io::sync::thread;
#[cfg(t4_simulated)]
use crate::io::test_schedule::TestSchedule;

#[cfg(any(test, feature = "__fuzz"))]
mod session_generator;

#[doc(hidden)]
#[derive(Debug)]
pub struct FuzzedSession {
    seed: u64,
    coalescing_frames: bool,
    fence_before_close: bool,
    hello: FuzzedHello,
    steps: Vec<FuzzedStep>,
    reads: Vec<FuzzedRead>,
}

/// A read of the well-behaved client's, of the files it shares with the other.
#[derive(Clone, Debug)]
struct FuzzedRead {
    file: u8,
    range: Range<u64>,
}

impl FuzzedRead {
    fn new(file: u8, range: Range<u64>) -> Self {
        Self { file, range }
    }
}

impl FuzzedSession {
    const LOG_FILE: &str = "cache.log";
    const MOST_WAITS: u32 = 10_000;

    /// `seed` picks the schedule: an input replays exactly.
    fn new(seed: u64, hello: FuzzedHello, steps: Vec<FuzzedStep>, reads: Vec<FuzzedRead>) -> Self {
        Self {
            seed,
            coalescing_frames: false,
            fence_before_close: true,
            hello,
            steps,
            reads,
        }
    }

    fn with_transport(mut self, coalescing_frames: bool, fence_before_close: bool) -> Self {
        self.coalescing_frames = coalescing_frames;
        self.fence_before_close = fence_before_close;
        self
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
            let scheduler = shuttle::scheduler::RandomScheduler::new_from_seed(session.seed, 1);
            shuttle::Runner::new(scheduler, config).run(move || session.run());
        }
    }

    fn run(&self) {
        let files = Arc::new(SharedFiles::put());
        let mut transport = TestTransport::default();
        if self.coalescing_frames {
            transport = transport.coalescing_frames();
        }
        let file_system = FileSystem::default();
        let owner = self
            .cache(&file_system, &files, &transport)
            .expect("the owner");
        let reader = self
            .cache(&file_system, &files, &transport)
            .expect("a client of the owner");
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

        let region_released = MisbehavingClient::play(
            &file_system,
            &transport,
            &self.hello,
            &self.steps,
            &files,
            self.fence_before_close,
        );
        reading.join().expect("the well-behaved client's reads");

        let cache_store = owner.cache_store();
        Self::wait_until("every session ended", || cache_store.live_sessions() == 0);
        Self::wait_until("the owner unmapped the region", region_released);
        for meta in files.read_by_both() {
            Self::assert_reads(&files, &owner, meta, 0..meta.size);
        }
        let owner_cache = cache_store.local_cache().expect("the owner's cache");
        if let Err(error) = owner_cache.yield_until_at_rest(Self::MOST_WAITS) {
            panic!("the owner's cache once quiet: {error}");
        }
    }

    fn cache(
        &self,
        file_system: &FileSystem,
        files: &SharedFiles,
        transport: &TestTransport,
    ) -> crate::Result<T4Caching> {
        T4Caching::builder(files.store())
            .with_bypass_below(if self.seed & 1 == 0 { 0 } else { 65536 })
            .with_memory_capacity(2 * BLOCK_SIZE_U64)
            .with_disk_file(MisbehavingClient::CACHE_FILE, 3 * BLOCK_SIZE_U64)
            .with_log_file(Self::LOG_FILE)
            .with_multiprocess_sharing()
            .with_test_transport(transport.clone())
            .with_test_file_system(file_system.clone())
            .build()
    }

    fn assert_reads(files: &SharedFiles, cache: &T4Caching, meta: &ObjectMeta, range: Range<u64>) {
        let handle = cache.open_listed(meta.clone());
        let ranges = [meta.size - 1..meta.size, range.clone(), 0..1];
        let parts = block_on(handle.read_ranges(&ranges, None)).expect("valid ranges");
        assert_eq!(parts.len(), ranges.len());
        for (part, span) in parts.iter().zip(ranges) {
            assert!(files.hold(meta, span, part));
        }
        let read = block_on(handle.read(range.clone(), None));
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
    use super::*;

    #[test]
    fn mismatched_descriptors_and_oversized_retirements_end_the_session() {
        for region in [false, true] {
            for hello in [
                FuzzedHello::DescriptorMismatch { region },
                FuzzedHello::WrongFile { region },
            ] {
                FuzzedSession::new(9, hello, vec![], vec![]).check();
            }
        }
        for scope in 0..=3 {
            let step = FuzzedStep::ForgetPath {
                path: if scope == 0 {
                    FuzzedPath::Named(vec![b'p'; 1025])
                } else {
                    FuzzedPath::Picked(0)
                },
                scope,
                e_tag: Some("e".repeat(1025)),
                size: None,
            };
            FuzzedSession::new(
                14,
                FuzzedHello::Admitted { region: true },
                vec![step],
                vec![],
            )
            .with_transport(true, true)
            .check();
        }
    }

    #[test]
    fn arbtest_shared_owner_fuzzed_session_replay() {
        arbtest::arbtest(|u| {
            FuzzedSession::arbitrary_bounded(u, 2, 16)?.check();
            Ok(())
        })
        .budget_ms(300);
    }
}
