#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::collections::HashMap;
use std::collections::VecDeque;
use std::num::NonZeroU8;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
#[cfg(any(unix, feature = "simulation"))]
use std::task::Context;
#[cfg(any(unix, feature = "simulation"))]
use std::task::Poll;
#[cfg(any(unix, feature = "simulation"))]
use std::task::Waker;
use std::time::Duration;

use arbtest::arbtest;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use pollster::block_on;
#[cfg(feature = "simulation")]
use t4::__internal::CacheVerifier;
#[cfg(any(unix, feature = "simulation"))]
use t4::__internal::policy::Admit;
use t4::__internal::policy::Io;
use t4::__internal::policy::IoEvent;
use t4::__internal::policy::IoPhase;
use t4::__internal::policy::LocatedRead;
use t4::__internal::policy::PlannedGet;
use t4::__internal::policy::ReadPlan;
use t4::__internal::policy::ReadPolicy;
use t4::RemoteByteStream;
use t4::RemoteCache;
#[cfg(any(unix, feature = "simulation"))]
use t4::RemoteFile;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4_models::BLOCK_SIZE;
use t4_models::ObjectContent;
use t4_models::PAGE_SIZE;
#[cfg(any(unix, feature = "simulation"))]
use t4_models::PageAlignment;

use super::PropertyBudget;
use super::read_plan_properties::ControlledPlacement;
#[cfg(any(unix, feature = "simulation"))]
use super::read_plan_properties::GateableSource;
use super::read_plan_properties::PlacementAdapter;

// Io::DiskRead exposes only the drive and length. Concurrent probes use distinct
// page counts so that a duplicate terminal cannot hide a lost sibling.
#[derive(Debug, PartialEq, Eq, Hash)]
enum IoLeg {
    Get(Vec<u8>, Range<u64>, u8),
    Disk(u32, u32),
}

#[derive(Default, Debug)]
struct IoLifecycleOracle {
    events: Vec<(IoLeg, IoPhase)>,
    // Each phase has one bit per racer. Disk reads use bit zero.
    panics: [u8; 6],
    propagated: Option<IoPhase>,
}

impl IoLifecycleOracle {
    fn record(&mut self, event: &IoEvent<'_>) -> bool {
        let phase = event.phase();
        let (leg, bit) = match event.io() {
            Io::Get { path, bytes, racer } => (
                IoLeg::Get(path.to_vec(), bytes.clone(), *racer),
                1u8 << racer,
            ),
            Io::DiskRead { drive, bytes } => (IoLeg::Disk(*drive, *bytes), 1),
        };
        let [started, answered, finished, landed, failed, cancelled] = self.panics;
        let mask = match phase {
            IoPhase::Started => started,
            IoPhase::Answered { .. } => answered,
            IoPhase::Finished { .. } => finished,
            IoPhase::Landed { .. } => landed,
            IoPhase::Failed { .. } => failed,
            IoPhase::Cancelled { .. } => cancelled,
        };
        let panic = mask & bit != 0;
        if panic && !matches!(phase, IoPhase::Cancelled { .. }) {
            self.propagated.get_or_insert(phase);
        }
        self.events.push((leg, phase));
        panic
    }

    // Check outside the callback. Drop catches a panic from Cancelled, which
    // also hides any assertion failure inside that callback.
    fn verify(&self) {
        use IoPhase::*;
        let mut legs = HashMap::new();
        for (leg, phase) in &self.events {
            let previous = legs.insert(leg, *phase);
            let valid = match (leg, previous, phase) {
                (_, None, Started)
                | (IoLeg::Get(..), Some(Started), Answered { .. })
                | (_, Some(Started | Answered { .. }), Failed { .. } | Cancelled { .. })
                | (IoLeg::Get(..), Some(Finished { .. }), Landed { .. }) => true,
                (IoLeg::Get(..), Some(done @ Finished { .. }), Cancelled { .. }) => {
                    self.propagated == Some(done)
                }
                (IoLeg::Get(_, range, _), Some(Answered { .. }), Finished { bytes, .. }) => {
                    *bytes == range.end - range.start
                }
                (IoLeg::Disk(_, len), Some(Started), Finished { bytes, .. }) => {
                    *bytes == u64::from(*len)
                }
                _ => false,
            };
            assert!(valid, "invalid transition for {leg:?}: {self:?}");
        }
        for (leg, phase) in legs {
            assert!(
                matches!(
                    (leg, phase),
                    (_, Failed { .. } | Cancelled { .. })
                        | (IoLeg::Get(..), Landed { .. })
                        | (IoLeg::Disk(..), Finished { .. })
                ),
                "incomplete leg {leg:?}: {self:?}"
            );
        }
    }

    #[cfg(any(unix, feature = "simulation"))]
    fn verify_disk_success(&self, bytes: u32) {
        assert!(
            self.events.iter().any(|(leg, phase)| {
                *leg == IoLeg::Disk(0, bytes) && matches!(phase, IoPhase::Finished { .. })
            }),
            "no successful disk read of {bytes} bytes: {self:?}"
        );
    }

    // Counts of successful, failed, and cancelled legs, respectively.
    fn outcomes(&self, disk: bool) -> [usize; 3] {
        let mut counts = [0; 3];
        for (leg, phase) in &self.events {
            if matches!(leg, IoLeg::Disk(..)) == disk {
                match phase {
                    IoPhase::Finished { .. } if disk => counts[0] += 1,
                    IoPhase::Landed { .. } if !disk => counts[0] += 1,
                    IoPhase::Failed { .. } => counts[1] += 1,
                    IoPhase::Cancelled { .. } => counts[2] += 1,
                    _ => {}
                }
            }
        }
        counts
    }

    fn take(log: &Mutex<Self>) -> Self {
        let trace = std::mem::take(&mut *log.lock().unwrap());
        trace.verify();
        trace
    }

    fn scripted(panics: [u8; 6]) -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self {
            panics,
            ..Self::default()
        }))
    }

    fn propagated(&self) -> Option<IoPhase> {
        self.propagated
    }
}

struct LifecyclePolicy {
    log: Arc<Mutex<IoLifecycleOracle>>,
    racers: NonZeroU8,
    late: bool,
}

impl LifecyclePolicy {
    fn new(log: &Arc<Mutex<IoLifecycleOracle>>, racers: u8, late: bool) -> Self {
        Self {
            log: Arc::clone(log),
            racers: NonZeroU8::new(racers).unwrap(),
            late,
        }
    }
}

impl ReadPolicy for LifecyclePolicy {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        ReadPlan::new(
            read.remote_runs()
                .map(|run| {
                    let get = PlannedGet::new(run, self.racers);
                    if self.late {
                        get.with_late_race(Duration::from_millis(10))
                    } else {
                        get
                    }
                })
                .collect(),
        )
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if self.log.lock().unwrap().record(event) {
            // Unwind without the global panic hook or a held mutex.
            std::panic::resume_unwind(Box::new(event.phase()));
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Fail,
    Stall,
    StallBody,
    Answer,
}

struct RaceSource {
    replies: Mutex<VecDeque<Reply>>,
    content: ObjectContent,
}

impl RaceSource {
    fn new(replies: &[Reply], content: ObjectContent) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.iter().copied().collect()),
            content,
        })
    }

    fn recover(&self) {
        self.replies.lock().unwrap().clear();
    }
}

#[async_trait]
impl RemoteStorage for RaceSource {
    async fn get(
        &self,
        _: &str,
        _: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Reply::Answer);
        match reply {
            Reply::Fail => Err("scripted GET failure".into()),
            Reply::Stall => std::future::pending().await,
            Reply::StallBody => Ok(Box::pin(stream::pending())),
            Reply::Answer => Ok(Box::pin(stream::iter([Ok(Bytes::from(
                self.content.bytes(range),
            ))]))),
        }
    }
}

impl RaceSource {
    fn race(replies: &[Reply], late: bool, panics: [u8; 6]) {
        use std::panic::AssertUnwindSafe;
        use std::panic::catch_unwind;

        use futures_util::FutureExt;

        let racers = replies.len() - usize::from(late);
        let content = ObjectContent::new(45, PAGE_SIZE + 13);
        let source = RaceSource::new(replies, content);
        let log = IoLifecycleOracle::scripted(panics);
        let placement = ControlledPlacement::new();
        let cache = RemoteCache::builder(Arc::<RaceSource>::clone(&source))
            .with_memory_capacity(BLOCK_SIZE)
            .with_placement_policy(move |_| PlacementAdapter::new(placement))
            .with_sleep(|_| Box::pin(std::future::ready(())))
            .with_read_policy(LifecyclePolicy::new(&log, racers as u8, late))
            .build()
            .unwrap();
        let file = cache.open("race", "v1", content.size());
        let range = 3..content.size();
        // One poll fires the ready timer. Drop all pending legs inside the catch.
        let result = catch_unwind(AssertUnwindSafe(|| {
            file.read(range.clone(), None).now_or_never()
        }));
        let trace = IoLifecycleOracle::take(&log);
        match (trace.propagated(), result) {
            (Some(expected), Err(payload)) => {
                assert_eq!(payload.downcast_ref::<IoPhase>(), Some(&expected));
            }
            (None, Ok(result)) => {
                let answered = replies.contains(&Reply::Answer);
                let failed = replies
                    .iter()
                    .filter(|&&reply| reply == Reply::Fail)
                    .count();
                let wins = usize::from(answered);
                assert_eq!(
                    trace.outcomes(false),
                    [wins, failed, replies.len() - failed - wins]
                );
                if answered {
                    assert_eq!(result.unwrap().unwrap(), content.bytes(range.clone()));
                } else if failed == replies.len() {
                    assert!(result.unwrap().is_err());
                } else {
                    assert!(result.is_none());
                }
            }
            _ => panic!("unexpected callback unwind: {trace:?}"),
        }

        // A stranded claim must not block another GET or a write to the same key.
        source.recover();
        let got = file
            .read(range.clone(), None)
            .now_or_never()
            .unwrap()
            .unwrap();
        assert_eq!(got, content.bytes(range.clone()));
        assert_eq!(
            IoLifecycleOracle::take(&log).outcomes(false),
            [1, 0, racers - 1]
        );
        let next = ObjectContent::new(46, content.size());
        let written =
            block_on(cache.admit_committed("race", "v2", [Bytes::from(next.whole_bytes())]));
        assert_eq!(
            written.try_read_memory(range.clone()).unwrap(),
            next.bytes(range)
        );
        block_on(cache.shutdown()).unwrap();
    }
}

#[test]
fn arbtest_io_callbacks_preserve_the_first_unwind_and_cancel_every_loser() {
    use Reply::*;
    // Exercise simultaneous panics even under a one-case replay budget.
    for (reply, panics) in [
        (Answer, [8, 0, 0, 0, 0, 255]),
        (Answer, [0, 1, 0, 0, 0, 255]),
        (Answer, [0, 0, 1, 0, 0, 255]),
        (Answer, [0, 0, 0, 1, 0, 255]),
        (Fail, [0, 0, 0, 0, 1, 255]),
        (Answer, [0, 0, 0, 0, 0, 255]),
    ] {
        RaceSource::race(&[reply, Stall, Stall, Stall], false, panics);
    }
    RaceSource::race(&[Fail], false, [0; 6]);
    RaceSource::race(&[StallBody, Answer], true, [0, 0, 1, 0, 0, 1]);
    RaceSource::race(&[Stall, Stall, Fail], true, [0, 0, 0, 0, 4, 3]);
    arbtest(|u| {
        let width = u.int_in_range(1..=5)?;
        let mut replies = vec![Stall; width];
        let late = u.arbitrary()?;
        if late {
            if u.arbitrary()? {
                replies[width - 1] = StallBody;
            }
            replies.push(*u.choose(&[Answer, Fail, Stall])?);
        } else {
            let failed = u.int_in_range(0..=width)?;
            replies[..failed].fill(Fail);
            if failed < width && u.arbitrary()? {
                replies[u.int_in_range(failed..=width - 1)?] = Answer;
            }
        }
        // A dense Started mask can prevent all later callbacks.
        let panics = if u.arbitrary()? {
            u.arbitrary()?
        } else {
            let mut masks = [0, 0, 0, 0, 0, u.arbitrary()?];
            masks[u.int_in_range(0..=4)?] = u.arbitrary()?;
            masks
        };
        RaceSource::race(&replies, late, panics);
        Ok(())
    })
    .size_min(16)
    .budget_ms(PropertyBudget::ms(150))
    .run();
}

#[cfg(any(unix, feature = "simulation"))]
struct DiskTrial {
    cache: RemoteCache,
    placement: Arc<ControlledPlacement>,
    source: Arc<GateableSource>,
    log: Arc<Mutex<IoLifecycleOracle>>,
    #[cfg(feature = "simulation")]
    sim: t4::sim::Simulation,
    #[cfg(feature = "simulation")]
    depth: u32,
    #[cfg(not(feature = "simulation"))]
    _dir: tempfile::TempDir,
}

#[cfg(any(unix, feature = "simulation"))]
impl DiskTrial {
    fn new(depth: u32, racers: u8, seed: u64) -> Self {
        let placement = ControlledPlacement::new();
        let source = GateableSource::new();
        let log = Arc::default();
        let builder = RemoteCache::builder(Arc::<GateableSource>::clone(&source))
            .with_memory_capacity(BLOCK_SIZE)
            .with_disk_queue_depth(depth)
            .with_direct_io(false)
            .with_read_policy(LifecyclePolicy::new(&log, racers, false))
            .with_placement_policy({
                let inner = Arc::clone(&placement);
                move |_| PlacementAdapter::new(inner)
            });
        #[cfg(feature = "simulation")]
        let sim = {
            use t4::sim::IoCompletionOrder;
            let sim = t4::sim::Simulation::new(seed);
            sim.set_completion_order(match seed % 3 {
                0 => IoCompletionOrder::Fifo,
                1 => IoCompletionOrder::Lifo,
                _ => IoCompletionOrder::SeededRandom,
            });
            sim
        };
        #[cfg(feature = "simulation")]
        let builder = builder
            .with_simulation(&sim)
            .with_disk_file("trial", 12 * BLOCK_SIZE);
        #[cfg(not(feature = "simulation"))]
        let dir = tempfile::tempdir().unwrap();
        #[cfg(not(feature = "simulation"))]
        let builder =
            builder.with_disk_file(dir.path().join(format!("trial-{seed}")), 12 * BLOCK_SIZE);
        Self {
            cache: builder.build().unwrap(),
            placement,
            source,
            log,
            #[cfg(feature = "simulation")]
            sim,
            #[cfg(feature = "simulation")]
            depth,
            #[cfg(not(feature = "simulation"))]
            _dir: dir,
        }
    }

    fn write(&self, content: ObjectContent, plan: &[(u32, Admit)]) -> RemoteFile {
        let path = format!("object-{}", content.id());
        self.source.register(path.clone(), content);
        self.placement.configure_admits(path.as_bytes(), plan);
        block_on(
            self.cache
                .admit_committed(path, "v1", [Bytes::from(content.whole_bytes())]),
        )
    }

    fn drain(&self, admits: usize) {
        #[cfg(feature = "simulation")]
        {
            self.sim.run_until_idle();
            assert!(!self.sim.has_pending_work());
            assert_eq!(self.placement.disk_admits(), admits);
        }
        #[cfg(not(feature = "simulation"))]
        self.placement.wait_disk_admits(admits);
    }

    fn exact(got: RemoteResult<Bytes>, content: ObjectContent, range: Range<u64>) {
        let bytes = got.unwrap();
        assert_eq!(bytes, content.bytes(range.clone()));
        PageAlignment::assert_offset(&bytes, range.start, "disk trial");
    }

    fn verify(&self, disk: [usize; 3], gets: [usize; 3]) {
        let trace = IoLifecycleOracle::take(&self.log);
        assert_eq!(trace.outcomes(true), disk, "{trace:?}");
        assert_eq!(trace.outcomes(false), gets, "{trace:?}");
    }

    fn interleave(&self, steps: &[u8]) {
        let content = ObjectContent::new(0, BLOCK_SIZE + 16 * PAGE_SIZE);
        let file = self.write(content, &[(0, Admit::Disk), (1, Admit::Disk)]);
        self.drain(2);
        for (index, &step) in steps.iter().enumerate() {
            self.round(&file, content, index, step);
        }
        self.disk_unwind(&file, content, steps[0]);
        block_on(self.cache.shutdown()).unwrap();
    }

    fn disk_unwind(&self, file: &RemoteFile, content: ObjectContent, step: u8) {
        use std::panic::AssertUnwindSafe;
        use std::panic::catch_unwind;

        let started = step & 1;
        let range = 0..PAGE_SIZE * (1 + u64::from(step >> 4));
        *self.log.lock().unwrap() = IoLifecycleOracle {
            panics: [started, 0, 1 - started, 0, 0, 1],
            ..Default::default()
        };
        let read = || block_on(file.read(range.clone(), None));
        let payload = catch_unwind(AssertUnwindSafe(read)).unwrap_err();
        let trace = IoLifecycleOracle::take(&self.log);
        assert_eq!(
            *payload.downcast_ref::<IoPhase>().unwrap(),
            trace.propagated().unwrap()
        );
        assert_eq!(
            trace.outcomes(true),
            [usize::from(1 - started), 0, usize::from(started)]
        );
        Self::exact(read(), content, range);
        self.verify([1, 0, 0], [0; 3]);
    }

    fn round(&self, file: &RemoteFile, content: ObjectContent, index: usize, step: u8) {
        #[cfg(feature = "simulation")]
        let before = self.sim.io_stats();
        #[cfg(feature = "simulation")]
        self.sim.set_manual_stepping(true);

        // Bits 0..3 select the poll count. Bit 3 puts the survivor first.
        // The high nibble schedules backend steps between polls.
        let polls = step & 7;
        let abandoned = BLOCK_SIZE - PAGE_SIZE + 1..BLOCK_SIZE + 2 * PAGE_SIZE - 1;
        let live = BLOCK_SIZE - 3 * PAGE_SIZE + 1..BLOCK_SIZE + 4 * PAGE_SIZE - 1;
        let mut discard = Box::pin(file.read(abandoned.clone(), None));
        let mut survivor = Box::pin(file.read(live.clone(), None));
        let mut cx = Context::from_waker(Waker::noop());
        let survivor_first = step & 8 != 0;
        let answer = survivor_first.then(|| survivor.as_mut().poll(&mut cx));
        #[cfg(feature = "simulation")]
        let mut advances = 0;
        let next = ObjectContent::new(index as u64 + 1, PAGE_SIZE + u64::from(step) + 1);
        let mut write = None;
        let mut completed = false;
        for poll in 0..polls {
            if poll == 1 {
                write = Some(self.write(next, &[(0, Admit::Disk)]));
            }
            if let Poll::Ready(result) = discard.as_mut().poll(&mut cx) {
                Self::exact(result, content, abandoned);
                completed = true;
                break;
            }
            #[cfg(feature = "simulation")]
            if step & (16 << (poll % 4)) != 0 {
                self.sim.step();
                advances += 1;
            }
        }
        drop(discard);
        let written = write.unwrap_or_else(|| self.write(next, &[(0, Admit::Disk)]));
        let first = answer.unwrap_or_else(|| survivor.as_mut().poll(&mut cx));
        self.drain(index + 3);
        #[cfg(feature = "simulation")]
        {
            self.sim.set_manual_stepping(false);
            let after = self.sim.io_stats();
            assert_eq!(after.chunk_writes() - before.chunk_writes(), 1);
            let reads = after.chunk_reads() - before.chunk_reads();
            // Without a step before drop, only the survivor can reach disk.
            // At depth one, a single step on the survivor also leaves both
            // abandoned legs outside the driver, one in the pending slot.
            if advances == 0 || (survivor_first && advances == 1 && self.depth == 1) {
                assert_eq!(reads, 2);
            } else {
                assert!((2..=4).contains(&reads));
            }
        }
        let result = match first {
            Poll::Ready(result) => result,
            Poll::Pending => block_on(survivor),
        };
        Self::exact(result, content, live);
        let trace = IoLifecycleOracle::take(&self.log);
        let [finished, failed, cancelled] = trace.outcomes(true);
        assert_eq!(trace.outcomes(false), [0; 3]);
        assert_eq!(failed, 0);
        assert_eq!(finished + cancelled, if polls == 0 { 2 } else { 4 });
        assert_eq!(cancelled == 0, polls == 0 || completed);
        for pages in [3, 4] {
            trace.verify_disk_success(pages * PAGE_SIZE as u32);
        }

        // Check the publication itself. A remote retry can hide a lost write.
        let range = 0..next.size();
        Self::exact(block_on(written.read(range.clone(), None)), next, range);
        self.verify([1, 0, 0], [0; 3]);

        // Reuse the sole memory chunk after every cancellation round.
        let hot = ObjectContent::new(100 + index as u64, next.size());
        let memory = self.write(hot, &[(0, Admit::Memory)]);
        assert_eq!(
            memory.try_read_memory(0..hot.size()).unwrap(),
            hot.whole_bytes()
        );
        #[cfg(feature = "simulation")]
        CacheVerifier::check_remote_at_rest(&self.cache).unwrap();
    }
}

#[cfg(any(unix, feature = "simulation"))]
#[test]
fn arbtest_abandoned_reads_preserve_disk_writes() {
    DiskTrial::new(1, 1, 23).interleave(&[0, 1, 10, 0x19, 0xf7]);
    arbtest(|u| {
        let depth = u.int_in_range(1..=3)?;
        let trial = DiskTrial::new(depth, 1, u.arbitrary()?);
        let count = u.int_in_range(2..=8)?;
        trial.interleave(u.bytes(count)?);
        Ok(())
    })
    .size_min(24)
    .budget_ms(PropertyBudget::ms(200))
    .run();
}

#[cfg(feature = "simulation")]
#[derive(Clone, Copy, PartialEq, Eq)]
enum DiskFault {
    Error,
    Eof,
    ShortThenEof,
    Disconnected,
}

#[cfg(feature = "simulation")]
impl DiskFault {
    const ALL: [Self; 4] = [
        Self::Error,
        Self::Eof,
        Self::ShortThenEof,
        Self::Disconnected,
    ];

    fn inject(self, sim: &t4::sim::Simulation) -> u64 {
        match self {
            Self::Error => sim.fail_next_chunk_read(std::io::ErrorKind::Other),
            Self::Eof => sim.short_read_next_chunk(0),
            Self::ShortThenEof => {
                sim.short_read_next_chunk(PAGE_SIZE as usize);
                sim.short_read_next_chunk(0);
                return 2;
            }
            // The old handle still locates its disk chunk. The closed
            // worker receiver rejects the submission synchronously.
            Self::Disconnected => {
                sim.crash_process();
                return 0;
            }
        }
        1
    }
}

#[cfg(feature = "simulation")]
impl DiskTrial {
    fn fault(seed: u64, racers: u8, memory: u32, pages: u64, fault: DiskFault) {
        let trial = Self::new(2, racers, seed);
        let content = ObjectContent::new(seed, BLOCK_SIZE + 16 * PAGE_SIZE);
        let file = trial.write(
            content,
            &[(memory, Admit::Memory), (1 - memory, Admit::Disk)],
        );
        trial.drain(1);
        let range = BLOCK_SIZE - pages * PAGE_SIZE + 1..BLOCK_SIZE + (pages + 1) * PAGE_SIZE - 1;
        let read = || {
            Self::exact(
                block_on(file.read(range.clone(), None)),
                content,
                range.clone(),
            )
        };
        read();
        trial.verify([1, 0, 0], [0; 3]);
        let before = trial.sim.io_stats();
        let expected_attempts = fault.inject(&trial.sim);
        read();
        trial.verify([0, 1, 0], [1, 0, 0]);
        let attempts = trial.sim.io_stats().chunk_reads() - before.chunk_reads();
        assert_eq!(attempts, expected_attempts);
        if fault != DiskFault::Disconnected {
            // The failed read fetched directly. Eviction lets the next read
            // race the missing block under the configured policy.
            read();
            trial.verify([0; 3], [1, 0, usize::from(racers - 1)]);
            trial.drain(2);
            read();
            trial.verify([1, 0, 0], [0; 3]);
            CacheVerifier::check_remote_at_rest(&trial.cache).unwrap();
            block_on(trial.cache.shutdown()).unwrap();
        }
    }
}

#[cfg(feature = "simulation")]
#[test]
fn arbtest_disk_failures_report_once_and_refetch_exact_bytes() {
    for (index, fault) in DiskFault::ALL.into_iter().enumerate() {
        DiskTrial::fault(37, 3, (index % 2) as u32, 3, fault);
    }
    arbtest(|u| {
        DiskTrial::fault(
            u.arbitrary()?,
            u.int_in_range(2..=5)?,
            u.int_in_range(0..=1)?,
            u.int_in_range(2..=14)?,
            *u.choose(&DiskFault::ALL)?,
        );
        Ok(())
    })
    .size_min(24)
    .budget_ms(PropertyBudget::ms(200))
    .run();
}
