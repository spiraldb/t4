#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::collections::BTreeMap;
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use arbtest::arbitrary::Arbitrary;
use arbtest::arbitrary::Unstructured;
use arbtest::arbitrary::{self};
use arbtest::arbtest;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::join_all;
use futures_util::stream;
use pollster::block_on;
use t4::__internal::policy::Admit;
use t4::__internal::policy::FetchRuns;
use t4::__internal::policy::FixedPlacementPolicy;
use t4::__internal::policy::IoEvent;
use t4::__internal::policy::LocatedRead;
use t4::__internal::policy::RaceStragglers;
use t4::__internal::policy::ReadPlan;
use t4::__internal::policy::ReadPolicy;
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4_models::BLOCK_SIZE;
use t4_models::FileSize;
use t4_models::ObjectContent;
use t4_models::PAGE_SIZE;
use t4_models::PageAlignment;
use t4_models::TestGate;

use super::PropertyBudget;
#[cfg(feature = "__fuzz")]
use super::remote_cache_properties::RemoteHarness;
use super::remote_cache_properties::VersionedRemoteSource;

#[derive(Default)]
struct PeerWakeSignal {
    woken: Mutex<bool>,
    ready: std::sync::Condvar,
}

impl std::task::Wake for PeerWakeSignal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.woken.lock().unwrap() = true;
        self.ready.notify_all();
    }
}

impl PeerWakeSignal {
    fn clear(&self) {
        *self.woken.lock().unwrap() = false;
    }

    fn wait(&self, timeout: Duration) -> bool {
        let guard = self.woken.lock().unwrap();
        let (mut guard, _) = self
            .ready
            .wait_timeout_while(guard, timeout, |woken| !*woken)
            .unwrap();
        std::mem::replace(&mut *guard, false)
    }
}

#[derive(Default)]
struct VirtualClock {
    now: Duration,
    alarms: BTreeMap<Duration, Vec<std::sync::Weak<TestGate>>>,
}

impl VirtualClock {
    const MAX_TICKS: usize = 1024;

    fn sleep(&mut self, delay: Duration) -> futures_util::future::BoxFuture<'static, ()> {
        let gate = Arc::new(TestGate::default());
        self.alarms
            .entry(self.now + delay)
            .or_default()
            .push(Arc::downgrade(&gate));
        Box::pin(async move { gate.wait().await })
    }

    fn advance(&mut self) -> bool {
        while let Some((at, alarms)) = self.alarms.pop_first() {
            let mut fired = false;
            for alarm in alarms.into_iter().filter_map(|alarm| alarm.upgrade()) {
                alarm.open();
                fired = true;
            }
            if fired {
                self.now = at;
                return true;
            }
        }
        false
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum StallTarget {
    FirstGet,
    MergedSecondGet,
    LateRacerError,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum PeerPolicy {
    FetchRuns,
    CustomLateRace,
    RaceStragglers,
}

struct PeerReads {
    mode: PeerPolicy,
    stragglers: RaceStragglers,
    delays: Arc<Mutex<Vec<Duration>>>,
}

impl ReadPolicy for PeerReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let plan = match self.mode {
            PeerPolicy::FetchRuns => FetchRuns::default().plan(read),
            PeerPolicy::RaceStragglers => self.stragglers.plan(read),
            PeerPolicy::CustomLateRace => {
                let plan = FetchRuns::default().plan(read);
                ReadPlan::new(
                    plan.gets()
                        .iter()
                        .map(|get| {
                            let delay = if get.blocks().start % 2 == 0 {
                                500
                            } else {
                                1500
                            };
                            get.clone().with_late_race(Duration::from_millis(delay))
                        })
                        .collect(),
                )
            }
        };
        for get in plan.gets() {
            if let Some(delay) = get.late_race() {
                if self.mode == PeerPolicy::RaceStragglers {
                    let blocks = get.blocks();
                    let len =
                        read.block_bytes(blocks.end - 1).end - read.block_bytes(blocks.start).start;
                    assert_eq!(delay, self.stragglers.trigger_for(len));
                }
                self.delays.lock().unwrap().push(delay);
            }
        }
        plan
    }

    fn merged_late_race(&self, merged_bytes: u64, earliest: Duration) -> Duration {
        match self.mode {
            PeerPolicy::RaceStragglers => self.stragglers.merged_late_race(merged_bytes, earliest),
            PeerPolicy::FetchRuns | PeerPolicy::CustomLateRace => earliest,
        }
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        #[cfg(feature = "simulation")]
        if matches!(
            event.io(),
            t4::__internal::policy::Io::Get {
                path: b"sample",
                ..
            }
        ) {
            // Fill the quantile window with one reproducible transfer sample.
            for _ in 0..RaceStragglers::HEARD {
                self.stragglers.on_io(event);
            }
            return;
        }
        self.stragglers.on_io(event);
    }
}

struct StalledSource {
    #[cfg(feature = "simulation")]
    sim: t4::sim::Simulation,
    content: ObjectContent,
    target: StallTarget,
    first_gate: Arc<TestGate>,
    partial: bool,
    clock: Arc<Mutex<VirtualClock>>,
    calls: Mutex<Vec<(Range<u64>, Duration)>>,
    extra: Arc<TestGate>,
    finish: Arc<TestGate>,
}

#[async_trait]
impl RemoteStorage for StalledSource {
    async fn get(
        &self,
        _path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        use futures_util::StreamExt;
        #[cfg(feature = "simulation")]
        if _path == "sample" {
            let sim = self.sim.clone();
            sim.advance_time(Duration::from_millis(10));
            return Ok(Box::pin(stream::once(async move {
                sim.advance_time(Duration::from_millis(100));
                Ok(Bytes::from(vec![0; BLOCK_SIZE as usize]))
            })));
        }
        let index = {
            let mut calls = self.calls.lock().unwrap();
            calls.push((range.clone(), self.clock.lock().unwrap().now));
            calls.len() - 1
        };
        let mut bytes = Bytes::from(self.content.bytes(range.clone()));
        if index == 0 {
            let gate = Arc::clone(&self.first_gate);
            let n = if self.partial {
                bytes.len().min(PAGE_SIZE as usize) / 2
            } else {
                0
            };
            let head = bytes.split_to(n);
            return Ok(Box::pin(
                stream::iter((!head.is_empty()).then_some(Ok(head))).chain(stream::once(
                    async move {
                        gate.wait().await;
                        Ok(bytes)
                    },
                )),
            ));
        }
        if self.target != StallTarget::FirstGet && range.start >= 2 * BLOCK_SIZE {
            if index == 1 {
                assert_eq!(range, 2 * BLOCK_SIZE..self.content.size());
                let head = bytes.split_to(PAGE_SIZE as usize);
                let next = bytes.split_to(17);
                let extra = Arc::clone(&self.extra);
                let finish = Arc::clone(&self.finish);
                return Ok(Box::pin(
                    stream::iter([Ok(head)])
                        .chain(stream::once(async move {
                            extra.wait().await;
                            Ok(next)
                        }))
                        .chain(stream::once(async move {
                            finish.wait().await;
                            Ok(bytes)
                        })),
                ));
            }
            self.extra.open();
            if range.start == 2 * BLOCK_SIZE + PAGE_SIZE {
                if self.target == StallTarget::LateRacerError {
                    return Err("late GET failed".into());
                }
                // The original body advances 17 bytes after the racer chooses its offset.
                VersionedRemoteSource::yield_once().await;
            } else {
                assert_eq!(range, 2 * BLOCK_SIZE..3 * BLOCK_SIZE);
                self.finish.open();
            }
        }
        Ok(Box::pin(stream::iter([Ok(bytes)])))
    }
}

#[derive(Clone, Copy, Debug)]
enum StallPlacementMode {
    Clock,
    Memory,
    Disk,
    Discard,
    Bypass,
}

#[derive(Clone, Debug)]
struct StalledPeerScenario {
    memory_blocks: u64,
    #[cfg(unix)]
    disk_blocks: Option<u64>,
    placement: StallPlacementMode,
    file_size: u64,
    stalled_range: Range<u64>,
    peer_ranges: Vec<Range<u64>>,
    stall_after_partial: bool,
    network_cap_blocks: Option<u64>,
    merged_up_to_blocks: u64,
    read_policy: PeerPolicy,
    stall_target: StallTarget,
    resume_stalled: bool,
    immutable: bool,
}

impl StalledPeerScenario {
    fn merge_peers(&mut self, tail: u64) {
        self.network_cap_blocks = Some(2);
        self.merged_up_to_blocks = self.merged_up_to_blocks.max(2);
        self.stalled_range = 0..2 * BLOCK_SIZE;
        self.file_size = 3 * BLOCK_SIZE + tail;
        self.peer_ranges = vec![
            2 * BLOCK_SIZE..3 * BLOCK_SIZE,
            3 * BLOCK_SIZE..self.file_size,
        ];
        if matches!(self.placement, StallPlacementMode::Bypass) {
            self.placement = StallPlacementMode::Discard;
        }
        if self.stall_target == StallTarget::LateRacerError
            && self.read_policy == PeerPolicy::FetchRuns
        {
            self.read_policy = PeerPolicy::CustomLateRace;
        }
    }

    fn bounded_nonempty_range(
        u: &mut Unstructured<'_>,
        file_size: u64,
    ) -> arbitrary::Result<Range<u64>> {
        let start = u.int_in_range(0u64..=(file_size - 1))?;
        let max_len = (file_size - start).min(2 * BLOCK_SIZE);
        let len = u.int_in_range(1u64..=max_len)?;
        Ok(start..(start + len))
    }
}

impl<'a> Arbitrary<'a> for StalledPeerScenario {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let memory_blocks = u.int_in_range(1u64..=2)?;
        let disk_blocks = if u.arbitrary()? {
            Some(u.int_in_range(2u64..=4)?)
        } else {
            None
        };
        #[cfg(not(unix))]
        let _ = disk_blocks;
        let placement = match u.choose_index(5)? {
            0 => StallPlacementMode::Clock,
            1 => StallPlacementMode::Memory,
            2 => StallPlacementMode::Disk,
            3 => StallPlacementMode::Discard,
            _ => StallPlacementMode::Bypass,
        };
        let file_size = FileSize::arbitrary_within(u, 3)?.bytes().max(1);
        let stalled_range = Self::bounded_nonempty_range(u, file_size)?;
        let peer_count = u.int_in_range(1usize..=3)?;
        let mut peer_ranges = Vec::with_capacity(peer_count);
        // Bias first peer into the same first block as `stalled_range` so `InFlight` stall
        // recovery is directly exercised alongside wider ranges.
        let stalled_block_start = (stalled_range.start / BLOCK_SIZE) * BLOCK_SIZE;
        let stalled_block_end = (stalled_block_start + BLOCK_SIZE).min(file_size);
        let p0_start = u.int_in_range(stalled_block_start..=(stalled_block_end - 1))?;
        let p0_end = u.int_in_range((p0_start + 1)..=file_size)?;
        peer_ranges.push(p0_start..p0_end);
        for _ in 1..peer_count {
            peer_ranges.push(Self::bounded_nonempty_range(u, file_size)?);
        }

        let stall_target = *u.choose(&[
            StallTarget::FirstGet,
            StallTarget::FirstGet,
            StallTarget::MergedSecondGet,
            StallTarget::LateRacerError,
        ])?;
        let mut scenario = Self {
            memory_blocks,
            #[cfg(unix)]
            disk_blocks,
            placement,
            file_size,
            stalled_range,
            peer_ranges,
            stall_after_partial: u.arbitrary()?,
            network_cap_blocks: *u.choose(&[None, Some(1), Some(2)])?,
            merged_up_to_blocks: *u.choose(&[0, 2, 4])?,
            read_policy: *u.choose(&[
                PeerPolicy::FetchRuns,
                PeerPolicy::CustomLateRace,
                PeerPolicy::RaceStragglers,
            ])?,
            stall_target,
            resume_stalled: u.arbitrary()?,
            immutable: u.arbitrary()?,
        };
        if stall_target != StallTarget::FirstGet {
            scenario.merge_peers(*u.choose(&[BLOCK_SIZE, BLOCK_SIZE / 2, PAGE_SIZE])?);
        }
        Ok(scenario)
    }
}

struct StalledPeerHarness;

impl StalledPeerHarness {
    #[cfg_attr(
        feature = "simulation",
        expect(
            clippy::cognitive_complexity,
            reason = "The assertions follow one scenario in execution order."
        )
    )]
    fn run(scenario: &StalledPeerScenario) {
        let content = ObjectContent::new(77, scenario.file_size);
        let first_gate = Arc::new(TestGate::default());
        let clock = Arc::new(Mutex::new(VirtualClock::default()));
        let delays = Arc::new(Mutex::new(Vec::new()));
        let merged = scenario.stall_target != StallTarget::FirstGet;
        let source = Arc::new(StalledSource {
            #[cfg(feature = "simulation")]
            sim: t4::sim::Simulation::new(17),
            content,
            target: scenario.stall_target,
            first_gate: Arc::clone(&first_gate),
            partial: scenario.stall_after_partial,
            clock: Arc::clone(&clock),
            calls: Mutex::new(Vec::new()),
            extra: Arc::new(TestGate::default()),
            finish: Arc::new(TestGate::default()),
        });

        let configure = |mut builder: t4::CacheBuilder<RemoteCache>| {
            #[cfg(feature = "simulation")]
            if merged {
                builder = builder.with_simulation(&source.sim);
            }
            let timers = Arc::clone(&clock);
            builder = builder
                .with_memory_capacity(scenario.memory_blocks * BLOCK_SIZE)
                .with_direct_io(false)
                .with_read_policy(PeerReads {
                    mode: scenario.read_policy,
                    stragglers: RaceStragglers::default(),
                    delays: Arc::clone(&delays),
                })
                .with_sleep(move |delay| timers.lock().unwrap().sleep(delay))
                .with_waiting_gets_merged(scenario.merged_up_to_blocks * BLOCK_SIZE)
                .with_in_flight_wait_timeout(if merged {
                    Duration::from_secs(2)
                } else {
                    Duration::from_millis(25)
                });
            if let Some(cap) = scenario.network_cap_blocks {
                builder = builder.with_network_bytes_in_flight(cap * BLOCK_SIZE);
            }
            match scenario.placement {
                StallPlacementMode::Clock => builder,
                StallPlacementMode::Bypass => builder
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass)),
                StallPlacementMode::Memory => builder
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory)),
                StallPlacementMode::Disk => builder
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk)),
                StallPlacementMode::Discard => builder.with_placement_policy(|sizes| {
                    FixedPlacementPolicy::new(sizes, Admit::Discard)
                }),
            }
        };

        let (_dir, cache) = {
            #[cfg(unix)]
            let built_disk = scenario.disk_blocks.map(|disk_blocks| {
                let dir = tempfile::tempdir().expect("tempdir");
                let builder = configure(RemoteCache::builder(
                    Arc::clone(&source) as Arc<dyn RemoteStorage>
                ))
                .with_disk_file(dir.path().join("stall.cache"), disk_blocks * BLOCK_SIZE);
                (Some(dir), builder.build().unwrap())
            });
            #[cfg(unix)]
            let pair = built_disk.unwrap_or_else(|| {
                let cache = configure(RemoteCache::builder(
                    Arc::clone(&source) as Arc<dyn RemoteStorage>
                ))
                .build()
                .expect("memory-only stalled-peer RemoteCache builds");
                (None, cache)
            });
            #[cfg(not(unix))]
            let pair = (
                None::<tempfile::TempDir>,
                configure(RemoteCache::builder(
                    Arc::clone(&source) as Arc<dyn RemoteStorage>
                ))
                .build()
                .expect("memory-only stalled-peer RemoteCache builds"),
            );
            pair
        };

        #[cfg(feature = "simulation")]
        if merged && scenario.read_policy == PeerPolicy::RaceStragglers {
            let sample = cache.open("sample", "v1", BLOCK_SIZE);
            block_on(sample.read(0..BLOCK_SIZE, None)).unwrap();
        }
        let version = if scenario.immutable {
            t4::ObjectVersion::Immutable
        } else {
            "v1".into()
        };
        let file = cache.open("stalled-obj", version, scenario.file_size);

        let mut noop_cx = Context::from_waker(Waker::noop());
        let mut stalled_fut = Box::pin(file.read(scenario.stalled_range.clone(), None));
        assert!(
            stalled_fut.as_mut().poll(&mut noop_cx).is_pending(),
            "first reader must stall on gated primary GET"
        );

        delays.lock().unwrap().clear();
        let mut peers = pin!(join_all(
            scenario
                .peer_ranges
                .iter()
                .map(|range| file.read(range.clone(), None))
        ));
        let mut primary = Some(stalled_fut);
        let wake_signal = Arc::new(PeerWakeSignal::default());
        let waker = Waker::from(Arc::clone(&wake_signal));
        let mut cx = Context::from_waker(&waker);
        if merged {
            assert!(peers.as_mut().poll(&mut cx).is_pending());
            assert_eq!(source.calls.lock().unwrap().len(), 1);
            // Release the full permit only after both neighboring peers enter the queue.
            drop(primary.take());
        }
        let mut alarm_ticks = 0usize;
        let peer_results = loop {
            wake_signal.clear();
            if let Poll::Ready(results) = peers.as_mut().poll(&mut cx) {
                break results;
            }
            if clock.lock().unwrap().advance() {
                alarm_ticks += 1;
                assert!(
                    alarm_ticks <= VirtualClock::MAX_TICKS,
                    "stalled peers exceeded the tick limit: {scenario:?}"
                );
            } else {
                assert!(
                    wake_signal.wait(Duration::from_secs(5)),
                    "stalled peers timed out awaiting real I/O wake without live virtual alarms: {scenario:?}"
                );
            }
        };
        if merged {
            let calls = source.calls.lock().unwrap();
            let delays = delays.lock().unwrap();
            if scenario.read_policy != PeerPolicy::FetchRuns {
                assert_eq!(delays.len(), 2);
                assert_eq!(calls[2].0, 2 * BLOCK_SIZE + PAGE_SIZE..scenario.file_size);
                let elapsed = calls[2].1 - calls[1].1;
                let expected = match scenario.read_policy {
                    PeerPolicy::CustomLateRace => {
                        let minimum = *delays.iter().min().unwrap();
                        assert_eq!(minimum, Duration::from_millis(500));
                        minimum
                    }
                    #[cfg(feature = "simulation")]
                    PeerPolicy::RaceStragglers => {
                        let span = scenario.file_size - 2 * BLOCK_SIZE;
                        Duration::from_micros(10_000 + 100_000 * span / BLOCK_SIZE)
                    }
                    #[cfg(not(feature = "simulation"))]
                    PeerPolicy::RaceStragglers => RaceStragglers::START,
                    PeerPolicy::FetchRuns => unreachable!(),
                };
                // The host clock deducts elapsed time before the first timer poll.
                #[cfg(not(feature = "simulation"))]
                assert!(elapsed <= expected);
                #[cfg(feature = "simulation")]
                assert_eq!(elapsed, expected);
            }
            if scenario.read_policy == PeerPolicy::FetchRuns
                || scenario.stall_target == StallTarget::LateRacerError
            {
                assert_eq!(calls.last().unwrap().0, 2 * BLOCK_SIZE..3 * BLOCK_SIZE);
            } else {
                assert_eq!(calls.len(), 3, "the late racer must finish both peers");
            }
        }

        for (range, got) in scenario.peer_ranges.iter().zip(peer_results) {
            let bytes = got.expect("peer read must recover");
            assert_eq!(bytes.as_ref(), &content.bytes(range.clone())[..]);
            PageAlignment::assert_offset(&bytes, range.start, "stalled-peer recovery read");
        }

        first_gate.open();
        if let Some(stalled_fut) = primary
            && scenario.resume_stalled
        {
            let primary = block_on(stalled_fut).expect("resumed stalled reader must succeed");
            assert_eq!(
                primary.as_ref(),
                &content.bytes(scenario.stalled_range.clone())[..]
            );
            PageAlignment::assert_offset(
                &primary,
                scenario.stalled_range.start,
                "resumed stalled primary read",
            );
        }

        // Follow-up read verifies the late or dropped stalled reader left cached blocks coherent.
        let verify_range = 0..scenario.file_size.min(BLOCK_SIZE + 513);
        let after = block_on(file.read(verify_range.clone(), None)).unwrap();
        assert_eq!(after.as_ref(), &content.bytes(verify_range)[..]);
        PageAlignment::assert_offset(&after, 0, "post-stall coherence read");
        drop(after);

        #[cfg(feature = "__fuzz")]
        RemoteHarness::assert_at_rest(&cache);
    }
}

#[test]
fn remote_cache_stalled_peer_recovery_matches_reference_model() {
    let mut completed = 0usize;
    arbtest(|u| {
        let scenario: StalledPeerScenario = u.arbitrary()?;
        StalledPeerHarness::run(&scenario);
        completed += 1;
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(200))
    .size_min(64)
    .size_max(512)
    .run();
    assert!(completed > 0, "expected at least one completed scenario");
}

#[test]
fn remote_cache_stalled_peer_deterministic_seeds() {
    let mut completed = 0usize;
    let mut saw_resume = false;
    let mut saw_drop = false;
    let mut saw_tight_cap = false;
    for seed in [
        0x7001_0001_0000_0100u64,
        0x7002_0002_0000_0100u64,
        0x7003_0003_0000_0100u64,
        0x7004_0004_0000_0100u64,
        0x7005_0005_0000_0100u64,
        0x7006_0006_0000_0100u64,
        0x8580_a777_0000_009c,
    ] {
        arbtest(|u| {
            let scenario: StalledPeerScenario = u.arbitrary()?;
            if scenario.stall_target == StallTarget::FirstGet {
                saw_resume |= scenario.resume_stalled;
                saw_drop |= !scenario.resume_stalled;
            }
            saw_tight_cap |= scenario.network_cap_blocks == Some(1);
            StalledPeerHarness::run(&scenario);
            if completed == 0 {
                let mut merged = scenario;
                merged.placement = StallPlacementMode::Discard;
                #[cfg(unix)]
                {
                    merged.disk_blocks = None;
                }
                merged.stall_target = StallTarget::MergedSecondGet;
                merged.merge_peers(BLOCK_SIZE / 2);
                for policy in [
                    PeerPolicy::FetchRuns,
                    PeerPolicy::RaceStragglers,
                    PeerPolicy::CustomLateRace,
                ] {
                    merged.read_policy = policy;
                    StalledPeerHarness::run(&merged);
                }
                merged.stall_target = StallTarget::LateRacerError;
                StalledPeerHarness::run(&merged);
            }
            completed += 1;
            Ok(())
        })
        .seed(seed)
        .run();
    }
    assert_eq!(completed, 7);
    assert!(
        saw_resume && saw_drop && saw_tight_cap,
        "stalled-peer seeds must cover resumed and dropped primary readers and tight network cap"
    );
}

#[cfg(unix)]
#[test]
fn shared_stalled_peer_admission_at_the_open_read_limit() {
    const LIMIT: usize = 256;
    let dir = tempfile::tempdir().unwrap();
    let content = ObjectContent::new(77, PAGE_SIZE);
    let source = Arc::new(StalledSource {
        #[cfg(feature = "simulation")]
        sim: t4::sim::Simulation::new(17),
        content,
        target: StallTarget::FirstGet,
        first_gate: Arc::default(),
        partial: true,
        clock: Arc::default(),
        calls: Mutex::default(),
        extra: Arc::default(),
        finish: Arc::default(),
    });
    let shared = || {
        RemoteCache::builder(Arc::clone(&source) as Arc<dyn RemoteStorage>)
            .with_memory_capacity(2 * BLOCK_SIZE)
            .with_disk_file(dir.path().join("cache"), 4 * BLOCK_SIZE)
            .with_direct_io(false)
            .with_multiprocess_sharing()
            .build()
            .unwrap()
    };
    let _owner = shared();
    let client = shared();
    let file = client.open("shared", "v1", PAGE_SIZE);
    let signal = Arc::new(PeerWakeSignal::default());
    let waker = Waker::from(Arc::clone(&signal));
    let mut cx = Context::from_waker(&waker);
    let mut first = pin!(file.read(0..PAGE_SIZE, None));
    loop {
        signal.clear();
        assert!(first.as_mut().poll(&mut cx).is_pending());
        if !source.calls.lock().unwrap().is_empty() {
            break;
        }
        assert!(signal.wait(Duration::from_secs(5)));
    }

    // Hold every read slot of the session on one claim. The next read bypasses the owner.
    let mut peers = (1..LIMIT)
        .map(|i| Box::pin(file.read(i as u64..PAGE_SIZE, None)))
        .collect::<Vec<_>>();
    for peer in &mut peers {
        assert!(peer.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(source.calls.lock().unwrap().len(), 1);
    let excess = LIMIT as u64 + 1..PAGE_SIZE;
    let mut bypass = pin!(file.read(excess.clone(), None));
    let bytes = loop {
        signal.clear();
        if let Poll::Ready(bytes) = bypass.as_mut().poll(&mut cx) {
            break bytes.unwrap();
        }
        assert!(
            signal.wait(Duration::from_secs(5)),
            "the excess read waits on the stalled claim"
        );
    };
    assert_eq!(bytes.as_ref(), content.bytes(excess));
    source.first_gate.open();
    assert_eq!(
        block_on(first).unwrap().as_ref(),
        content.bytes(0..PAGE_SIZE)
    );
    for (i, result) in block_on(join_all(peers)).into_iter().enumerate() {
        let start = i as u64 + 1;
        let bytes = result.unwrap();
        assert_eq!(bytes.as_ref(), content.bytes(start..PAGE_SIZE));
        PageAlignment::assert_offset(&bytes, start, "shared peer");
    }
    assert_eq!(source.calls.lock().unwrap().len(), 2);
}

#[cfg(unix)]
mod mismatched_bodies {
    use std::pin::Pin;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use futures_util::StreamExt;
    use futures_util::future::Either;
    use futures_util::future::select;
    use t4::__internal::policy::BlockKey;
    use t4::__internal::policy::BlockRead;
    use t4::__internal::policy::ChunkId;
    use t4::__internal::policy::DiskHit;
    use t4::__internal::policy::MemoryVictim;
    use t4::__internal::policy::PlacementPolicy;
    use t4::__internal::policy::Tier;
    use t4::ObjectVersion;
    use t4::ReadIntent;

    use super::*;

    const FAULTY: u8 = 0xad;
    const CLEAN: u8 = 0x5c;

    /// The first GET returns the whole first block, waits, and then returns a tail of
    /// the wrong length. Each later GET returns clean bytes.
    struct FaultyOnce {
        size: u64,
        split: usize,
        tail_len: usize,
        faulted: AtomicBool,
        at_tail: Arc<TestGate>,
        release: Arc<TestGate>,
        tail_sent: Arc<AtomicBool>,
    }

    #[async_trait]
    impl RemoteStorage for FaultyOnce {
        async fn get(
            &self,
            path: &str,
            version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            if self.faulted.swap(true, Ordering::AcqRel) {
                return CleanSource.get(path, version, range).await;
            }
            assert_eq!(range, 0..self.size);
            let mut prefix = Bytes::from(vec![FAULTY; BLOCK_SIZE as usize]);
            let first = prefix.split_to(self.split);
            let at_tail = Arc::clone(&self.at_tail);
            let release = Arc::clone(&self.release);
            let tail_sent = Arc::clone(&self.tail_sent);
            let tail = Bytes::from(vec![FAULTY; self.tail_len]);
            Ok(Box::pin(stream::iter([Ok(first), Ok(prefix)]).chain(
                stream::once(async move {
                    at_tail.open();
                    release.wait().await;
                    tail_sent.store(true, Ordering::Release);
                    Ok(tail)
                }),
            )))
        }
    }

    impl FaultyOnce {
        /// Polls `read` until it returns. Returns `None` if it is still pending `polls` polls
        /// after this source sent the tail.
        fn poll_after_tail<F: Future>(
            &self,
            mut read: Pin<&mut F>,
            mut polls: u8,
        ) -> Option<F::Output> {
            let mut cx = Context::from_waker(Waker::noop());
            loop {
                if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                    return Some(result);
                }
                // The poll that takes an oversized tail also starts the abort.
                if self.tail_sent.load(Ordering::Acquire) {
                    if polls == 0 {
                        return None;
                    }
                    polls -= 1;
                }
                std::thread::yield_now();
            }
        }
    }

    struct CleanSource;

    #[async_trait]
    impl RemoteStorage for CleanSource {
        async fn get(
            &self,
            _: &str,
            _: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            let bytes = Bytes::from(vec![CLEAN; (range.end - range.start) as usize]);
            Ok(Box::pin(stream::iter([Ok(bytes)])))
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum OwnerExit {
        /// A clean shutdown before the client receives the tail.
        BeforeTail,
        /// A drop when the read returns or is dropped. The owner can miss the abort.
        AfterRead,
        /// A clean shutdown after the client.
        Last,
    }

    /// A shared client reads two blocks. The response for the second block has the wrong length.
    #[derive(Clone, Debug)]
    struct MismatchedBody {
        /// The owner's answer for each block of the read.
        admit: Admit,
        version: ObjectVersion,
        size: u64,
        split: usize,
        tail_len: usize,
        owner_exit: OwnerExit,
        successor_opens_first: bool,
        /// The read gets this many polls after the tail and is then dropped. `None` awaits it.
        cancel_after: Option<u8>,
        client_reads_again: bool,
    }

    impl<'a> Arbitrary<'a> for MismatchedBody {
        fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
            let tail = u.int_in_range(1..=BLOCK_SIZE as usize)?;
            let tail_len = if u.arbitrary()? {
                tail + u.int_in_range(1..=PAGE_SIZE as usize)?
            } else {
                u.int_in_range(0..=tail - 1)?
            };
            Ok(Self {
                admit: *u.choose(&[Admit::Disk, Admit::Memory, Admit::Bypass])?,
                version: if u.arbitrary()? {
                    ObjectVersion::Immutable
                } else {
                    "v1".into()
                },
                size: BLOCK_SIZE + tail as u64,
                split: u.int_in_range(1..=BLOCK_SIZE as usize - 1)?,
                tail_len,
                owner_exit: *u.choose(&[
                    OwnerExit::BeforeTail,
                    OwnerExit::AfterRead,
                    OwnerExit::Last,
                ])?,
                successor_opens_first: u.arbitrary()?,
                cancel_after: if u.arbitrary()? {
                    Some(u.int_in_range(0..=3)?)
                } else {
                    None
                },
                client_reads_again: u.arbitrary()?,
            })
        }
    }

    impl MismatchedBody {
        fn tail(&self) -> u64 {
            self.size - BLOCK_SIZE
        }

        fn is_oversized(&self) -> bool {
            self.tail_len as u64 > self.tail()
        }

        fn open(&self, cache: &RemoteCache) -> t4::RemoteFile {
            cache.open("shared", self.version.clone(), self.size)
        }

        /// Returns the reason that the read gives for the wrong length.
        fn error(&self) -> String {
            if self.is_oversized() {
                format!("only {} left", self.tail())
            } else {
                format!("ended {} bytes short", self.tail() - self.tail_len as u64)
            }
        }

        /// Each block holds the bytes of one response. The faulty tail never reaches a reader.
        /// The first block of an oversized response is retired with it. A bypass keeps no block.
        async fn check_whole_read(&self, cache: &RemoteCache, context: &str) {
            let bytes = self.open(cache).read(0..self.size, None).await.unwrap();
            let (first, tail) = bytes.split_at(BLOCK_SIZE as usize);
            let fill = first[0];
            assert!(
                first.iter().all(|&byte| byte == fill) && tail.iter().all(|&byte| byte == CLEAN),
                "{context} returned mixed blocks: {self:?}"
            );
            assert!(
                fill == CLEAN
                    || (fill == FAULTY && !self.is_oversized() && self.admit != Admit::Bypass),
                "{context} returned the first block of an oversized or bypassed response: {self:?}"
            );
        }

        /// The read of the faulty response fails with the wrong length. One case can succeed.
        /// An owner that leaves before the tail can disconnect while the client waits for the
        /// reply to its abort of an oversized body. That read leaves the abort unacknowledged
        /// and fetches the range directly.
        fn check_faulty_read(&self, result: RemoteResult<Bytes>) {
            match result {
                Ok(bytes) if self.owner_exit == OwnerExit::BeforeTail && self.is_oversized() => {
                    assert!(
                        bytes.len() == self.size as usize
                            && bytes.iter().all(|&byte| byte == CLEAN),
                        "the direct fetch returned faulty bytes: {self:?}"
                    );
                }
                result => {
                    let error = result.unwrap_err().to_string();
                    assert!(error.contains(&self.error()), "{error}: {self:?}");
                }
            }
        }

        async fn check(&self) {
            let dir = tempfile::tempdir().unwrap();
            let admit = self.admit;
            let build = |storage: Arc<dyn RemoteStorage>| {
                RemoteCache::builder(storage)
                    .with_memory_capacity(BLOCK_SIZE)
                    .with_disk_file(dir.path().join("cache"), 3 * BLOCK_SIZE)
                    .with_log_file(dir.path().join("log"))
                    .with_direct_io(false)
                    .with_multiprocess_sharing()
                    .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit))
                    .build()
                    .unwrap()
            };
            let clean = || build(Arc::new(CleanSource));
            let source = Arc::new(FaultyOnce {
                size: self.size,
                split: self.split,
                tail_len: self.tail_len,
                faulted: AtomicBool::new(false),
                at_tail: Arc::default(),
                release: Arc::default(),
                tail_sent: Arc::default(),
            });
            let mut owner = Some(clean());
            let client = build(Arc::<FaultyOnce>::clone(&source));
            let file = self.open(&client);
            let mut read = Box::pin(file.read(0..self.size, None));
            assert!(matches!(
                select(read.as_mut(), pin!(source.at_tail.wait())).await,
                Either::Right(_)
            ));

            // The second round trip follows the owner poll that settles block zero.
            // An admitted block commits the path. A bypassed block does not.
            client.known_size("shared", &self.version).await;
            assert_eq!(
                client.known_size("shared", &self.version).await,
                (self.admit != Admit::Bypass).then_some(self.size)
            );
            let mut successor = None;
            if self.owner_exit == OwnerExit::BeforeTail {
                let owner = owner.take().unwrap();
                owner.shutdown().await.unwrap();
                drop(owner);
                successor = self.successor_opens_first.then(clean);
            }

            source.release.open();
            let outcome = match self.cancel_after {
                Some(polls) => source.poll_after_tail(read.as_mut(), polls),
                None => Some(read.as_mut().await),
            };
            drop(read);
            if self.owner_exit == OwnerExit::AfterRead {
                drop(owner.take());
            }
            if let Some(result) = outcome {
                self.check_faulty_read(result);
            }

            if self.owner_exit != OwnerExit::Last {
                let peer = successor.get_or_insert_with(clean);
                // Prove that the old log holds the first block until the client delivers its abort.
                // Only a block on disk outlives its owner.
                if self.owner_exit == OwnerExit::BeforeTail {
                    let logged = if self.admit == Admit::Disk {
                        FAULTY
                    } else {
                        CLEAN
                    };
                    assert_eq!(self.open(peer).read(0..1, None).await.unwrap()[0], logged);
                }
            }
            if self.client_reads_again {
                // The retirement goes before the next frame of the client.
                self.check_whole_read(&client, "the client").await;
            }
            // Without another read, only the shutdown can deliver an unacknowledged abort.
            client.shutdown().await.unwrap();
            for cache in owner.into_iter().chain(successor) {
                cache.shutdown().await.unwrap();
            }

            let fresh = clean();
            self.check_whole_read(&fresh, "the log").await;
            fresh.shutdown().await.unwrap();
        }
    }

    #[test]
    fn shared_reads_recover_from_mismatched_bodies_and_canceled_aborts() {
        let mut completed = 0usize;
        arbtest(|u| {
            let scenario: MismatchedBody = u.arbitrary()?;
            block_on(scenario.check());
            completed += 1;
            Ok(())
        })
        .budget_ms(PropertyBudget::ms(250))
        .size_min(32)
        .run();
        assert!(completed > 0, "expected at least one completed scenario");
    }

    /// Covers each way to lose or deliver the abort under each admission, without a random
    /// budget.
    #[test]
    fn shared_mismatched_body_matrix() {
        for (admit, bits) in [Admit::Disk, Admit::Memory, Admit::Bypass]
            .into_iter()
            .flat_map(|admit| (0..48u8).map(move |bits| (admit, bits)))
        {
            let [oversized, successor_opens_first, cancel, client_reads_again] =
                [0, 1, 2, 3].map(|bit| bits >> bit & 1 == 1);
            let owner_exit = [OwnerExit::BeforeTail, OwnerExit::AfterRead, OwnerExit::Last]
                [usize::from(bits >> 4)];
            let tail = 2 * PAGE_SIZE as usize;
            let scenario = MismatchedBody {
                admit,
                version: if bits % 3 == 0 {
                    ObjectVersion::Immutable
                } else {
                    "v1".into()
                },
                size: BLOCK_SIZE + tail as u64,
                split: 1 + usize::from(bits) * 4097,
                tail_len: if oversized { tail + 1 } else { tail - 1 },
                owner_exit,
                successor_opens_first,
                cancel_after: cancel.then_some(bits % 3),
                client_reads_again,
            };
            block_on(scenario.check());
        }
    }

    /// A GET opens `reached` and then waits for `release`.
    #[derive(Default)]
    struct StalledGet {
        reached: TestGate,
        release: TestGate,
    }

    impl StalledGet {
        async fn pass(&self) {
            self.reached.open();
            self.release.wait().await;
        }
    }

    /// Stalls the first GET of the fill and then answers it with clean bytes. Answers the first
    /// GET of the bypassed range with one piece, a stall, and a piece that is too long.
    struct OversizedBypassSource {
        bypassed: Range<u64>,
        first: usize,
        excess: usize,
        fill_stalled: AtomicBool,
        faulted: AtomicBool,
        fill: StalledGet,
        oversized: Arc<StalledGet>,
    }

    #[async_trait]
    impl RemoteStorage for OversizedBypassSource {
        async fn get(
            &self,
            path: &str,
            version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            if version == Some(BypassedSharer::PRIOR_TAG) {
                return CleanSource.get(path, version, range).await;
            }
            if range == self.bypassed && !self.faulted.swap(true, Ordering::AcqRel) {
                let len = (range.end - range.start) as usize;
                let first = Bytes::from(vec![FAULTY; self.first]);
                let rest = Bytes::from(vec![FAULTY; len - self.first + self.excess]);
                let stall = Arc::clone(&self.oversized);
                return Ok(Box::pin(stream::iter([Ok(first)]).chain(stream::once(
                    async move {
                        stall.pass().await;
                        Ok(rest)
                    },
                ))));
            }
            if range.start >= BypassedSharer::FILL_START
                && !self.fill_stalled.swap(true, Ordering::AcqRel)
            {
                self.fill.pass().await;
            }
            CleanSource.get(path, version, range).await
        }
    }

    /// Admits each read that starts in the block of the fill and bypasses every other read.
    struct BypassBelowFill {
        fixed: FixedPlacementPolicy,
    }

    impl PlacementPolicy for BypassBelowFill {
        fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
            self.fixed.on_memory_hit(chunk, read);
        }

        fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
            self.fixed.on_disk_hit(chunk, read)
        }

        fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
            if read.read().start < BypassedSharer::FILL_START {
                Admit::Bypass
            } else {
                self.fixed.on_remote_read(read)
            }
        }

        fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
            self.fixed.on_admit(tier, chunk, block);
        }

        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            self.fixed.pick_memory_victims(count)
        }

        fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
            self.fixed.pick_disk_victims(count)
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum BypassBy {
        /// CLOCK bypasses each cold read below its threshold.
        Threshold,
        /// A custom policy answers `Admit::Bypass` and sends the fill to this tier.
        Policy { fill: Admit },
    }

    /// A fill stages a version and stalls in its GET. A bypassed read then leases the same
    /// version. Its response completes one block and then brings too many bytes.
    #[derive(Clone, Debug)]
    struct BypassedSharer {
        bypass_by: BypassBy,
        version: ObjectVersion,
        /// The path first holds a version with another tag.
        prior: bool,
        size: u64,
        /// The bypassed read takes this many bytes before the end of block zero.
        lead: u64,
        /// The bypassed read takes this many bytes of block one.
        trail: u64,
        /// The length of the first piece. It reaches the end of block zero.
        first: usize,
        excess: usize,
        /// The fill commits the version before the bypassed read receives the excess.
        fill_ends_first: bool,
        /// One cache reads in process. Otherwise a client can make either read.
        shared: bool,
        fill_reader: usize,
        bypass_reader: usize,
    }

    impl<'a> Arbitrary<'a> for BypassedSharer {
        fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
            let lead = u.int_in_range(1..=PAGE_SIZE)?;
            let trail = u.int_in_range(1..=PAGE_SIZE)?;
            let tagged = u.arbitrary()?;
            let shared = u.arbitrary()?;
            Ok(Self {
                bypass_by: *u.choose(&[
                    BypassBy::Threshold,
                    BypassBy::Policy {
                        fill: Admit::Memory,
                    },
                    BypassBy::Policy { fill: Admit::Disk },
                ])?,
                version: if tagged {
                    "v1".into()
                } else {
                    ObjectVersion::Immutable
                },
                prior: tagged && u.arbitrary()?,
                size: Self::FILL_START + u.int_in_range(Self::THRESHOLD..=BLOCK_SIZE)?,
                lead,
                trail,
                first: u.int_in_range(lead..=lead + trail)? as usize,
                excess: u.int_in_range(1..=PAGE_SIZE as usize)?,
                fill_ends_first: u.arbitrary()?,
                shared,
                fill_reader: usize::from(shared && u.arbitrary()?),
                bypass_reader: usize::from(shared && u.arbitrary()?),
            })
        }
    }

    impl BypassedSharer {
        const PATH: &str = "shared";
        const PRIOR_TAG: &str = "v0";
        /// The fill reads the third block. The bypassed read crosses the first two.
        const FILL_START: u64 = 2 * BLOCK_SIZE;
        /// Longer than each bypassed read and no longer than each fill.
        const THRESHOLD: u64 = 2 * PAGE_SIZE + 1;

        fn bypassed(&self) -> Range<u64> {
            BLOCK_SIZE - self.lead..BLOCK_SIZE + self.trail
        }

        /// The owner comes first. A client follows it in a shared scenario.
        fn build_caches(
            &self,
            dir: &std::path::Path,
        ) -> (Arc<OversizedBypassSource>, Vec<RemoteCache>) {
            let source = Arc::new(OversizedBypassSource {
                bypassed: self.bypassed(),
                first: self.first,
                excess: self.excess,
                fill_stalled: AtomicBool::new(false),
                faulted: AtomicBool::new(false),
                fill: StalledGet::default(),
                oversized: Arc::default(),
            });
            let build = || {
                let mut builder =
                    RemoteCache::builder(Arc::<OversizedBypassSource>::clone(&source))
                        .with_memory_capacity(4 * BLOCK_SIZE)
                        .with_disk_file(dir.join("cache"), 4 * BLOCK_SIZE)
                        .with_log_file(dir.join("log"))
                        .with_direct_io(false);
                if self.shared {
                    builder = builder.with_multiprocess_sharing();
                }
                builder = match self.bypass_by {
                    BypassBy::Threshold => builder.with_bypass_below(Self::THRESHOLD),
                    BypassBy::Policy { fill } => {
                        builder.with_placement_policy(move |sizes| BypassBelowFill {
                            fixed: FixedPlacementPolicy::new(sizes, fill),
                        })
                    }
                };
                builder.build().unwrap()
            };
            let caches = (0..=usize::from(self.shared)).map(|_| build()).collect();
            (source, caches)
        }

        /// A client answers first. Its reply follows each frame that it sent before.
        async fn assert_known(
            &self,
            caches: &[RemoteCache],
            version: &ObjectVersion,
            expected: Option<u64>,
            context: &str,
        ) {
            for cache in caches.iter().rev() {
                assert_eq!(
                    cache.known_size(Self::PATH, version).await,
                    expected,
                    "{context}: {self:?}"
                );
            }
        }

        fn assert_clean(&self, bytes: &Bytes, range: &Range<u64>, context: &str) {
            assert!(
                bytes.len() as u64 == range.end - range.start
                    && bytes.iter().all(|&byte| byte == CLEAN),
                "{context} returned faulty bytes: {self:?}"
            );
        }

        fn open(&self, cache: &RemoteCache) -> t4::RemoteFile {
            cache.open(Self::PATH, self.version.clone(), self.size)
        }

        fn fill_range(&self) -> Range<u64> {
            Self::FILL_START..self.size
        }

        /// Commits the prior version, if the scenario has one. Returns its known size.
        async fn commit_prior(&self, owner: &RemoteCache) -> Option<u64> {
            if !self.prior {
                return None;
            }
            let size = self.size + 1;
            let range = Self::FILL_START..size;
            let file = owner.open(Self::PATH, Self::PRIOR_TAG, size);
            let bytes = file
                .read(range.clone(), Some(ReadIntent::Warm))
                .await
                .unwrap();
            self.assert_clean(&bytes, &range, "the prior version");
            Some(size)
        }

        /// A clean read stages the version again and commits it. No read returns a faulty byte.
        async fn check_clean_refill(&self, caches: &[RemoteCache]) {
            let fill_range = self.fill_range();
            let bytes = self
                .open(&caches[self.fill_reader])
                .read(fill_range.clone(), Some(ReadIntent::Warm))
                .await
                .unwrap();
            self.assert_clean(&bytes, &fill_range, "the second fill");
            drop(bytes);
            self.assert_known(caches, &self.version, Some(self.size), "a clean fill")
                .await;
            self.assert_known(caches, &Self::PRIOR_TAG.into(), None, "after a clean fill")
                .await;
            for cache in caches.iter().rev() {
                let bytes = self.open(cache).read(0..self.size, None).await.unwrap();
                self.assert_clean(&bytes, &(0..self.size), "a whole read");
            }
            #[cfg(feature = "__fuzz")]
            RemoteHarness::assert_at_rest(&caches[0]);
        }

        /// Only a prior version that stays known can keep a chunk on the owner.
        #[cfg(feature = "__fuzz")]
        fn assert_revoked_at_rest(&self, owner: &RemoteCache, prior_known: Option<u64>) {
            if prior_known.is_none() {
                let used = owner.wait_until_at_rest(Duration::from_secs(5)).unwrap();
                assert!(used.is_empty(), "revoked chunk(s) {used:?} for {self:?}");
            } else {
                RemoteHarness::assert_at_rest(owner);
            }
        }

        async fn check(&self) {
            let dir = tempfile::tempdir().unwrap();
            let (source, caches) = self.build_caches(dir.path());
            let prior = ObjectVersion::from(Self::PRIOR_TAG);
            let mut prior_known = self.commit_prior(&caches[0]).await;

            let fill_range = self.fill_range();
            let fill_file = self.open(&caches[self.fill_reader]);
            let mut fill = Box::pin(fill_file.read(fill_range.clone(), None));
            assert!(matches!(
                select(fill.as_mut(), pin!(source.fill.reached.wait())).await,
                Either::Right(_)
            ));
            let bypass_file = self.open(&caches[self.bypass_reader]);
            let mut bypass = Box::pin(bypass_file.read(self.bypassed(), None));
            assert!(matches!(
                select(bypass.as_mut(), pin!(source.oversized.reached.wait())).await,
                Either::Right(_)
            ));
            // Neither read has settled an admitted block, so the version is still uncommitted.
            self.assert_known(&caches, &self.version, None, "a staged version")
                .await;
            self.assert_known(&caches, &prior, prior_known, "before the fill")
                .await;

            if self.fill_ends_first {
                source.fill.release.open();
                let bytes = fill.as_mut().await.unwrap();
                self.assert_clean(&bytes, &fill_range, "the fill");
                // The fill replaces the prior version. The excess then revokes the fill.
                prior_known = None;
                self.assert_known(&caches, &self.version, Some(self.size), "a settled fill")
                    .await;
            }
            source.oversized.release.open();
            let error = bypass.as_mut().await.unwrap_err().to_string();
            let left = self.lead + self.trail - self.first as u64;
            assert!(
                error.contains(&format!("only {left} left")),
                "{error}: {self:?}"
            );
            self.assert_known(&caches, &self.version, None, "an oversized response")
                .await;
            if !self.fill_ends_first {
                // The fill shares the revoked version, so its clean block cannot commit it.
                source.fill.release.open();
                let bytes = fill.as_mut().await.unwrap();
                self.assert_clean(&bytes, &fill_range, "the fill");
            }
            drop((fill, bypass));
            self.assert_known(&caches, &self.version, None, "a revoked version")
                .await;
            self.assert_known(&caches, &prior, prior_known, "after the excess")
                .await;
            // A client holds no memory, so the owner answers. The prior version has another tag
            // and size, so its blocks cannot be a hit for this handle.
            assert!(
                self.open(&caches[0])
                    .try_read_memory(fill_range.clone())
                    .is_none(),
                "a block of the revoked version is a hit: {self:?}"
            );
            // The revoked version must leave no chunk or block before a clean read stages it again.
            #[cfg(feature = "__fuzz")]
            self.assert_revoked_at_rest(&caches[0], prior_known);

            self.check_clean_refill(&caches).await;
            for cache in caches.iter().rev() {
                cache.shutdown().await.unwrap();
            }
        }
    }

    #[test]
    fn oversized_bypasses_revoke_the_version_that_a_fill_shares() {
        let mut completed = 0usize;
        arbtest(|u| {
            let scenario: BypassedSharer = u.arbitrary()?;
            block_on(scenario.check());
            completed += 1;
            Ok(())
        })
        .budget_ms(PropertyBudget::ms(250))
        .size_min(32)
        .run();
        assert!(completed > 0, "expected at least one completed scenario");
    }

    /// Covers each bypass, version, order and pair of readers without a random budget.
    #[test]
    fn bypassed_sharer_matrix() {
        let bypasses = [
            BypassBy::Threshold,
            BypassBy::Policy {
                fill: Admit::Memory,
            },
            BypassBy::Policy { fill: Admit::Disk },
        ];
        // Each pair is the reader of the fill and the reader of the bypassed read.
        let readers = [None, Some((0, 0)), Some((0, 1)), Some((1, 0)), Some((1, 1))];
        for (case, (bypass_by, readers)) in bypasses
            .into_iter()
            .flat_map(|bypass_by| readers.map(|readers| (bypass_by, readers)))
            .enumerate()
        {
            for bits in 0..6u8 {
                let (lead, trail) = (1 + case as u64 * 97, 1 + u64::from(bits) * 811);
                let (fill_reader, bypass_reader) = readers.unwrap_or_default();
                let scenario = BypassedSharer {
                    bypass_by,
                    version: if bits / 2 == 0 {
                        ObjectVersion::Immutable
                    } else {
                        "v1".into()
                    },
                    prior: bits / 2 == 2,
                    size: BypassedSharer::FILL_START + BypassedSharer::THRESHOLD + case as u64,
                    lead,
                    trail,
                    first: (lead + trail * u64::from(bits % 3) / 2) as usize,
                    excess: 1 + usize::from(bits) * 409,
                    fill_ends_first: bits % 2 == 1,
                    shared: readers.is_some(),
                    fill_reader,
                    bypass_reader,
                };
                block_on(scenario.check());
            }
        }
    }
}
