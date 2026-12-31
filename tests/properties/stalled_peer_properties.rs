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
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4::policy::Admit;
use t4::policy::FetchRuns;
use t4::policy::FixedPlacementPolicy;
use t4::policy::IoEvent;
use t4::policy::LocatedRead;
use t4::policy::RaceStragglers;
use t4::policy::ReadPlan;
use t4::policy::ReadPolicy;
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

    fn on_io(&self, event: &IoEvent<'_>) {
        #[cfg(feature = "simulation")]
        if matches!(
            event.io(),
            t4::policy::Io::Get {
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

        let configure = |mut builder: t4::RemoteCacheBuilder| {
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
                builder = builder.with_network_rate(cap * BLOCK_SIZE, Duration::from_secs(1));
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
                let minimum = *delays.iter().min().unwrap();
                assert_eq!(calls[2].0, 2 * BLOCK_SIZE + PAGE_SIZE..scenario.file_size);
                let elapsed = calls[2].1 - calls[1].1;
                assert!(elapsed <= minimum);
                // The host clock subtracts elapsed time before the call to the sleep provider.
                // A simulated clock stays fixed until the driver advances the virtual timer.
                #[cfg(feature = "simulation")]
                assert_eq!(elapsed, minimum);
                if scenario.read_policy == PeerPolicy::CustomLateRace {
                    assert_eq!(minimum, Duration::from_millis(500));
                }
                #[cfg(feature = "simulation")]
                if scenario.read_policy == PeerPolicy::RaceStragglers {
                    let tail = scenario.file_size - 3 * BLOCK_SIZE;
                    assert_eq!(
                        minimum,
                        Duration::from_micros(10_000 + 100_000 * tail / BLOCK_SIZE)
                    );
                }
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
