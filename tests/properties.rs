//! PR-gated `arbtest` property tests and deterministic regression tests backed by `t4-models`.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::num::NonZeroU8;
use std::ops::Range;
use std::pin::{Pin, pin};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use arbtest::arbitrary::{self, Arbitrary, Unstructured};
use arbtest::arbtest;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::{join, join_all};
use futures_util::stream;
use pollster::block_on;
use t4::policy::{
    Admit, BlockKey, BlockRead, BlockSource, BlockWrite, ChunkId, DiskHit, FetchRuns, Io, IoEvent,
    IoPhase, LocatedRead, MemoryVictim, PlacementPolicy, PlannedGet, ReadIntent, ReadPlan,
    ReadPolicy, Tier, TierSizes, VictimAction,
};
use t4::{RemoteByteStream, RemoteCache, RemoteFile, RemoteResult, RemoteStorage};
use t4_models::{
    BLOCK_SIZE, ByteRange, ByteScript, FileSize, ModelBlockSource, ModelPlannedGet, ObjectContent,
    PAGE_SIZE, PageAlignment, ReadPlanOracle,
};

#[cfg(feature = "object-store")]
#[path = "support/equivalence.rs"]
mod equivalence;

#[cfg(all(unix, feature = "object-store"))]
use equivalence::IoUringPolicy;

#[cfg(all(unix, not(feature = "object-store")))]
#[path = "support/io_uring.rs"]
mod io_uring;

#[cfg(all(unix, not(feature = "object-store")))]
use io_uring::IoUringPolicy;

#[derive(Clone, Copy, Debug)]
enum SpillMode {
    Never,
    WhenDiskAvailable,
    Scripted,
}

struct PropertyBudget;

impl PropertyBudget {
    /// Honors `ARBTEST_BUDGET_MS` when set in the environment so scheduled runs can scale
    /// property-test budgets, falling back to `default_ms` on PR and local runs.
    fn ms(default_ms: u64) -> u64 {
        match std::env::var("ARBTEST_BUDGET_MS") {
            Ok(raw) => raw.trim().parse::<u64>().unwrap_or_else(|_| {
                panic!("ARBTEST_BUDGET_MS={raw}: expected integer milliseconds")
            }),
            Err(_) => default_ms,
        }
    }
}

/// Shared scripted `PlacementPolicy` used by both `RemoteCache` and `T4Caching` property harnesses.
struct ScriptedPlacement {
    sizes: TierSizes,
    script: ByteScript,
    spill: SpillMode,
}

impl ScriptedPlacement {
    fn new(sizes: TierSizes, script: Vec<u8>, spill: SpillMode) -> Self {
        Self {
            sizes,
            script: ByteScript::new(script),
            spill,
        }
    }

    fn pick_chunks(&self, tier_chunks: u32, count: usize) -> Vec<ChunkId> {
        if tier_chunks == 0 || count == 0 {
            return Vec::new();
        }
        let take = usize::from(self.script.next_byte() % (count as u8 + 1));
        (0..take)
            .map(|_| ChunkId::new(u32::from(self.script.next_byte()) % tier_chunks))
            .collect()
    }
}

impl PlacementPolicy for ScriptedPlacement {
    fn on_memory_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) {}

    fn on_disk_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
        if self.script.next_byte().is_multiple_of(2) {
            DiskHit::Stay
        } else {
            DiskHit::Promote
        }
    }

    fn on_remote_read(&self, _read: &BlockRead<'_>) -> Admit {
        match self.script.next_byte() % 4 {
            0 => Admit::Memory,
            1 => Admit::Disk,
            2 => Admit::Discard,
            _ => Admit::Bypass,
        }
    }

    fn on_write(&self, _write: &BlockWrite<'_>) -> Admit {
        match self.script.next_byte() % 4 {
            0 => Admit::Memory,
            1 => Admit::Disk,
            2 => Admit::Discard,
            _ => Admit::Bypass,
        }
    }

    fn on_admit(&self, _tier: Tier, _chunk: ChunkId, _block: BlockKey) {}

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.pick_chunks(self.sizes.memory_chunks().get(), count)
            .into_iter()
            .map(|chunk| {
                let action = if self.script.next_byte().is_multiple_of(2) {
                    VictimAction::ToDisk
                } else {
                    VictimAction::Drop
                };
                MemoryVictim::new(chunk, action)
            })
            .collect()
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.pick_chunks(self.sizes.disk_chunks().map_or(0, |n| n.get()), count)
    }

    fn spill_to_disk_when_memory_full(&self) -> bool {
        if self.sizes.disk_chunks().is_none() {
            return false;
        }
        match self.spill {
            SpillMode::Never => false,
            SpillMode::WhenDiskAvailable => true,
            SpillMode::Scripted => self.script.next_byte().is_multiple_of(2),
        }
    }
}

/// Deterministic end-to-end verification that `RemoteCache` honors accepted custom `ReadPolicy`
/// plans (including plans strictly distinguishable from `FetchRuns` fallback across `Memory`,
/// `Disk`, `Remote`, and `InFlight` sources) and falls back to `FetchRuns::default()` on every
/// rejection category. Exhaustive random bitmap validation lives in `cache::policy::read::tests`
/// and Verus `ValidatedReadPlan::validate`.
mod read_plan_properties {
    use super::*;

    struct AsyncGate {
        state: Mutex<(bool, Vec<Waker>)>,
    }

    impl AsyncGate {
        fn new() -> Self {
            Self {
                state: Mutex::new((true, Vec::new())),
            }
        }

        fn close(&self) {
            let mut state = self.state.lock().unwrap();
            state.0 = false;
            state.1.clear();
        }

        fn open(&self) {
            let wakers = {
                let mut state = self.state.lock().unwrap();
                state.0 = true;
                std::mem::take(&mut state.1)
            };
            for waker in wakers {
                waker.wake();
            }
        }

        fn wait(self: &Arc<Self>) -> impl Future<Output = ()> {
            let gate = Arc::clone(self);
            std::future::poll_fn(move |cx| {
                let mut state = gate.state.lock().unwrap();
                if state.0 {
                    Poll::Ready(())
                } else {
                    state.1.push(cx.waker().clone());
                    Poll::Pending
                }
            })
        }
    }

    struct GateableSource {
        objects: Mutex<HashMap<String, ObjectContent>>,
        gate: Arc<AsyncGate>,
        gated_path: Mutex<Option<String>>,
    }

    impl GateableSource {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                objects: Mutex::new(HashMap::new()),
                gate: Arc::new(AsyncGate::new()),
                gated_path: Mutex::new(None),
            })
        }

        fn register(&self, path: String, content: ObjectContent) {
            self.objects.lock().unwrap().insert(path, content);
        }

        fn unregister(&self, path: &str) {
            self.objects.lock().unwrap().remove(path);
        }

        fn arm_gate(&self, path: String) {
            self.gate.close();
            *self.gated_path.lock().unwrap() = Some(path);
        }

        fn release_gate(&self) {
            *self.gated_path.lock().unwrap() = None;
            self.gate.open();
        }
    }

    #[async_trait]
    impl RemoteStorage for GateableSource {
        async fn get(
            &self,
            path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            if self.gated_path.lock().unwrap().as_deref() == Some(path) {
                self.gate.wait().await;
            }
            let content = *self
                .objects
                .lock()
                .unwrap()
                .get(path)
                .ok_or_else(|| format!("missing test object {path}"))?;
            Ok(Box::pin(stream::iter([Ok(Bytes::from(
                content.bytes(range),
            ))])))
        }
    }

    #[derive(Default)]
    struct PlacementState {
        admits: HashMap<(Vec<u8>, u32), Admit>,
        memory_fifo: VecDeque<ChunkId>,
        disk_fifo: VecDeque<ChunkId>,
        disk_admits: usize,
    }

    struct ControlledPlacement {
        state: Mutex<PlacementState>,
        disk_admitted: Condvar,
    }

    impl ControlledPlacement {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Mutex::new(PlacementState::default()),
                disk_admitted: Condvar::new(),
            })
        }

        fn configure_admits(&self, path: &[u8], plan: &[(u32, Admit)]) {
            let mut state = self.state.lock().unwrap();
            state.admits.clear();
            for &(block, admit) in plan {
                state.admits.insert((path.to_vec(), block), admit);
            }
        }

        fn disk_admits(&self) -> usize {
            self.state.lock().unwrap().disk_admits
        }

        fn wait_disk_admits(&self, target: usize) {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut state = self.state.lock().unwrap();
            while state.disk_admits < target {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(!remaining.is_zero(), "timed out waiting for disk admission");
                let (next, _) = self.disk_admitted.wait_timeout(state, remaining).unwrap();
                state = next;
            }
        }
    }

    struct PlacementAdapter {
        inner: Arc<ControlledPlacement>,
    }

    impl PlacementPolicy for PlacementAdapter {
        fn on_memory_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) {}
        fn on_disk_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
            DiskHit::Stay
        }
        fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
            self.inner
                .state
                .lock()
                .unwrap()
                .admits
                .get(&(read.path().to_vec(), read.block().index()))
                .copied()
                .unwrap_or(Admit::Discard)
        }
        fn on_admit(&self, tier: Tier, chunk: ChunkId, _block: BlockKey) {
            let mut state = self.inner.state.lock().unwrap();
            match tier {
                Tier::Memory => state.memory_fifo.push_back(chunk),
                Tier::Disk => {
                    state.disk_fifo.push_back(chunk);
                    state.disk_admits += 1;
                    self.inner.disk_admitted.notify_all();
                }
            }
        }
        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            let mut state = self.inner.state.lock().unwrap();
            let take = count.min(state.memory_fifo.len());
            state
                .memory_fifo
                .drain(..take)
                .map(|chunk| MemoryVictim::new(chunk, VictimAction::Drop))
                .collect()
        }
        fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
            let mut state = self.inner.state.lock().unwrap();
            let take = count.min(state.disk_fifo.len());
            state.disk_fifo.drain(..take).collect()
        }
    }

    #[cfg(all(unix, feature = "object-store"))]
    #[test]
    fn deleted_disk_version_stays_retired_after_fifo_eviction() {
        use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
        use std::os::unix::fs::MetadataExt;

        for compact in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("fifo.log");
            let store = Arc::new(InMemory::new());
            let placement = ControlledPlacement::new();
            let build = |cap| {
                let inner = placement.clone();
                t4::T4Caching::builder(store.clone())
                    .with_memory_capacity(BLOCK_SIZE)
                    .with_disk_file(dir.path().join("fifo.cache"), 4 * BLOCK_SIZE)
                    .with_log_file(&log)
                    .with_max_tracked_paths(cap)
                    .with_max_log_bytes(if compact { 512 } else { 1 << 20 })
                    .with_placement_policy(move |_| PlacementAdapter { inner })
                    .with_direct_io(false)
                    .build()
            };
            let cache = match build(1) {
                Ok(cache) => cache,
                Err(error) if IoUringPolicy::allow_fallback(&error) => return,
                Err(error) => panic!("{error}"),
            };
            block_on(async {
                let a = Path::from("a");
                let b = Path::from("b");
                let trigger = Path::from("c".repeat(600));
                let data = Bytes::from_static(b"version one");
                for path in [&a, &b, &trigger] {
                    store.put(path, data.clone().into()).await.unwrap();
                }
                let old = store.head(&a).await.unwrap();
                for (i, path) in [&a, &b].into_iter().enumerate() {
                    placement.configure_admits(path.as_ref().as_bytes(), &[(0, Admit::Disk)]);
                    assert_eq!(cache.get_range(path, 0..4).await.unwrap(), data.slice(..4));
                    placement.wait_disk_admits(i + 1);
                }
                assert_eq!(cache.known_size(&a).await, None);
                cache.delete(&a).await.unwrap();
                let inode = std::fs::metadata(&log).unwrap().ino();
                if compact {
                    // Keep at most two replay candidates even if retirement fails for a.
                    cache.delete(&b).await.unwrap();
                    placement.configure_admits(trigger.as_ref().as_bytes(), &[(0, Admit::Disk)]);
                    cache.get_range(&trigger, 0..4).await.unwrap();
                    placement.wait_disk_admits(3);
                }
                cache.shutdown().await.unwrap();
                drop(cache);
                assert_eq!(std::fs::metadata(&log).unwrap().ino() != inode, compact);
                let reopened = build(2).unwrap();
                let survivor = if compact { &trigger } else { &b };
                assert_eq!(reopened.known_size(survivor).await, Some(data.len() as u64));
                let read = reopened.open_listed(old).read(0..4, None).await;
                assert!(
                    matches!(read, Err(object_store::Error::NotFound { .. })),
                    "compact={compact}, {read:?}"
                );
                reopened.shutdown().await.unwrap();
            });
        }
    }

    struct ObservedLocatedRead {
        file_size: u64,
        first_block: u32,
        sources: Vec<ModelBlockSource>,
        fallback_gets: Vec<ModelPlannedGet>,
        raced_gets: Vec<ModelPlannedGet>,
    }

    impl ObservedLocatedRead {
        fn assert_fetch_runs_valid(&self, bypassed: &[u32], expected_remote: &[u32]) {
            let oracle =
                ReadPlanOracle::new(self.file_size, self.first_block, self.sources.clone());
            for (label, gets) in [
                ("FetchRuns::default()", &self.fallback_gets),
                ("FetchRuns::racing_footers(FOOTER_RACE)", &self.raced_gets),
            ] {
                assert!(
                    oracle.accepts_bitmap(gets),
                    "{label} violated ValidatedReadPlan for {oracle:?} (bypassed={bypassed:?}): {gets:?}"
                );
                let mut covered = Vec::new();
                for get in gets {
                    for block in get.blocks() {
                        assert!(
                            !bypassed.contains(&block),
                            "{label} overlapped bypassed block {block}: {gets:?}"
                        );
                        covered.push(block);
                    }
                }
                assert_eq!(
                    covered, expected_remote,
                    "{label} must cover every non-bypass remote block once without overlaps"
                );
            }
        }
    }

    enum ReadPhase {
        Setup {
            race: NonZeroU8,
        },
        Probe {
            candidate: Option<ReadPlan>,
            observed: Option<ObservedLocatedRead>,
        },
    }

    struct ReadsState {
        phase: ReadPhase,
        recording: bool,
        started_gets: Vec<(Range<u64>, u8)>,
    }

    struct ControlledReads {
        state: Mutex<ReadsState>,
    }

    impl ControlledReads {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Mutex::new(ReadsState {
                    phase: ReadPhase::Setup {
                        race: NonZeroU8::MIN,
                    },
                    recording: false,
                    started_gets: Vec::new(),
                }),
            })
        }

        fn set_setup(&self, race: NonZeroU8) {
            let mut state = self.state.lock().unwrap();
            state.phase = ReadPhase::Setup { race };
            state.recording = false;
            state.started_gets.clear();
        }

        fn set_probe(&self, candidate: Option<ReadPlan>) {
            let mut state = self.state.lock().unwrap();
            state.phase = ReadPhase::Probe {
                candidate,
                observed: None,
            };
            state.recording = true;
            state.started_gets.clear();
        }

        fn take_probe_result(&self) -> (Option<ObservedLocatedRead>, Vec<(Range<u64>, u8)>) {
            let mut state = self.state.lock().unwrap();
            state.recording = false;
            let gets = std::mem::take(&mut state.started_gets);
            let observed = match &mut state.phase {
                ReadPhase::Probe { observed, .. } => observed.take(),
                ReadPhase::Setup { .. } => None,
            };
            (observed, gets)
        }

        fn model_source(source: BlockSource) -> ModelBlockSource {
            match source {
                BlockSource::Memory => ModelBlockSource::Memory,
                BlockSource::Disk => ModelBlockSource::Disk,
                BlockSource::Remote => ModelBlockSource::Remote,
                BlockSource::InFlight { requests } => ModelBlockSource::InFlight { requests },
            }
        }

        fn to_t4_plan(gets: &[ModelPlannedGet]) -> ReadPlan {
            ReadPlan::new(
                gets.iter()
                    .map(|get| PlannedGet::new(get.blocks(), get.race()))
                    .collect(),
            )
        }

        fn expected_io_events(
            oracle: &ReadPlanOracle,
            gets: &[ModelPlannedGet],
        ) -> Vec<(Range<u64>, u8)> {
            let mut events = Vec::new();
            for get in gets {
                let blocks = get.blocks();
                let start = oracle.block_bytes(blocks.start).start;
                let end = oracle.block_bytes(blocks.end - 1).end;
                for racer in 0..get.race().get() {
                    events.push((start..end, racer));
                }
            }
            events.sort_by_key(|(range, racer)| (range.start, range.end, *racer));
            events
        }
    }

    struct ReadsAdapter {
        inner: Arc<ControlledReads>,
    }

    impl ReadPolicy for ReadsAdapter {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            let mut state = self.inner.state.lock().unwrap();
            match &mut state.phase {
                ReadPhase::Setup { race } => {
                    let race = *race;
                    ReadPlan::new(
                        read.remote_runs()
                            .map(|run| PlannedGet::new(run, race))
                            .collect(),
                    )
                }
                ReadPhase::Probe {
                    candidate,
                    observed,
                } => {
                    if observed.is_none() {
                        let blocks = read.blocks();
                        let sources = blocks
                            .clone()
                            .map(|b| {
                                ControlledReads::model_source(
                                    read.source(b).expect("block inside read.blocks()"),
                                )
                            })
                            .collect();
                        let default_plan = FetchRuns::default().plan(read);
                        let fallback_gets = default_plan
                            .gets()
                            .iter()
                            .map(|g| ModelPlannedGet::new(g.blocks(), g.race()))
                            .collect();
                        let raced_gets = FetchRuns::racing_footers(FetchRuns::FOOTER_RACE)
                            .plan(read)
                            .gets()
                            .iter()
                            .map(|g| ModelPlannedGet::new(g.blocks(), g.race()))
                            .collect();
                        *observed = Some(ObservedLocatedRead {
                            file_size: read.file_size(),
                            first_block: blocks.start,
                            sources,
                            fallback_gets,
                            raced_gets,
                        });
                        candidate.clone().unwrap_or(default_plan)
                    } else {
                        FetchRuns::default().plan(read)
                    }
                }
            }
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            if event.phase() == IoPhase::Started
                && let Io::Get { bytes, racer, .. } = event.io()
            {
                let mut state = self.inner.state.lock().unwrap();
                if state.recording {
                    state.started_gets.push((bytes.clone(), *racer));
                }
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    struct PlanCheckOutcome {
        accepted: bool,
        distinguishable_from_fallback: bool,
    }

    struct ReadPlanHarness {
        #[cfg(unix)]
        _dir: Option<tempfile::TempDir>,
        has_disk: bool,
        source: Arc<GateableSource>,
        placement: Arc<ControlledPlacement>,
        reads: Arc<ControlledReads>,
        cache: RemoteCache,
        next_case_id: u64,
    }

    impl ReadPlanHarness {
        fn new() -> Self {
            let source = GateableSource::new();
            let placement = ControlledPlacement::new();
            let reads = ControlledReads::new();

            #[cfg(unix)]
            {
                let dir = tempfile::tempdir().unwrap();
                let disk_builder = RemoteCache::builder(source.clone())
                    .with_memory_capacity(16 * BLOCK_SIZE)
                    .with_disk_file(dir.path().join("read_plan.cache"), 16 * BLOCK_SIZE)
                    .with_direct_io(false)
                    .with_placement_policy({
                        let placement = Arc::clone(&placement);
                        move |_sizes| PlacementAdapter { inner: placement }
                    })
                    .with_read_policy(ReadsAdapter {
                        inner: Arc::clone(&reads),
                    });
                match disk_builder.build() {
                    Ok(cache) => {
                        return Self {
                            _dir: Some(dir),
                            has_disk: true,
                            source,
                            placement,
                            reads,
                            cache,
                            next_case_id: 0,
                        };
                    }
                    Err(error) if IoUringPolicy::allow_fallback(&error) => {}
                    Err(error) => panic!("building read-plan harness cache failed: {error}"),
                }
            }

            let cache = RemoteCache::builder(source.clone())
                .with_memory_capacity(16 * BLOCK_SIZE)
                .with_placement_policy({
                    let placement = Arc::clone(&placement);
                    move |_sizes| PlacementAdapter { inner: placement }
                })
                .with_read_policy(ReadsAdapter {
                    inner: Arc::clone(&reads),
                })
                .build()
                .expect("memory-only RemoteCache builds");
            Self {
                #[cfg(unix)]
                _dir: None,
                has_disk: false,
                source,
                placement,
                reads,
                cache,
                next_case_id: 0,
            }
        }

        fn run_explicit_plan(
            &mut self,
            oracle: ReadPlanOracle,
            candidate: &[ModelPlannedGet],
            probe_range: Range<u64>,
        ) -> PlanCheckOutcome {
            self.next_case_id += 1;
            let case_id = self.next_case_id;
            let path = format!("rp-{case_id}");
            let file_size = oracle.file_size();
            let first_block = oracle.first_block();

            let content = ObjectContent::new(case_id, file_size);
            self.source.register(path.clone(), content);

            let mut admits = Vec::new();
            let mut memory_blocks = Vec::new();
            let mut disk_blocks = Vec::new();
            let mut in_flight_blocks = Vec::new();
            for (offset, &source) in oracle.sources().iter().enumerate() {
                let block = first_block + offset as u32;
                match source {
                    ModelBlockSource::Memory => {
                        admits.push((block, Admit::Memory));
                        memory_blocks.push(block);
                    }
                    ModelBlockSource::Disk => {
                        admits.push((block, Admit::Disk));
                        disk_blocks.push(block);
                    }
                    ModelBlockSource::Remote => admits.push((block, Admit::Discard)),
                    ModelBlockSource::InFlight { requests } => {
                        admits.push((block, Admit::Discard));
                        in_flight_blocks.push((block, requests));
                    }
                }
            }
            self.placement.configure_admits(path.as_bytes(), &admits);

            let file = self.cache.open(path.clone(), Some("v1".into()), file_size);

            let outcome = block_on(async {
                self.reads.set_setup(NonZeroU8::MIN);
                for &block in &memory_blocks {
                    let b = oracle.block_bytes(block);
                    let got = file.read(b.start..b.start + 1, None).await.unwrap();
                    assert_eq!(got.as_ref(), &content.bytes(b.start..b.start + 1)[..]);
                }

                if !disk_blocks.is_empty() {
                    let before = self.placement.disk_admits();
                    for &block in &disk_blocks {
                        let b = oracle.block_bytes(block);
                        let got = file.read(b.start..b.start + 1, None).await.unwrap();
                        assert_eq!(got.as_ref(), &content.bytes(b.start..b.start + 1)[..]);
                    }
                    self.placement.wait_disk_admits(before + disk_blocks.len());
                }

                let mut holders: Vec<Pin<Box<dyn Future<Output = RemoteResult<Bytes>> + '_>>> =
                    Vec::new();
                if !in_flight_blocks.is_empty() {
                    self.source.arm_gate(path.clone());
                    let mut cx = Context::from_waker(Waker::noop());
                    for &(block, requests) in &in_flight_blocks {
                        self.reads
                            .set_setup(NonZeroU8::new(requests as u8).unwrap());
                        let b = oracle.block_bytes(block);
                        let mut fut = Box::pin(file.read(b.start..b.start + 1, None));
                        assert!(
                            fut.as_mut().poll(&mut cx).is_pending(),
                            "gated holder for block {block} should stay in flight"
                        );
                        holders.push(fut);
                    }
                }

                self.reads
                    .set_probe(Some(ControlledReads::to_t4_plan(candidate)));
                let mut probe = pin!(file.read(probe_range.clone(), None));

                let actual_bytes = if holders.is_empty() {
                    probe.await.expect("probe read must succeed")
                } else {
                    let mut cx = Context::from_waker(Waker::noop());
                    let first_poll = probe.as_mut().poll(&mut cx);
                    self.source.release_gate();
                    match first_poll {
                        Poll::Ready(result) => {
                            for holder in join_all(holders).await {
                                holder.expect("in-flight holder must succeed");
                            }
                            result
                        }
                        Poll::Pending => {
                            let (probe_res, holder_results) = join(probe, join_all(holders)).await;
                            for holder in holder_results {
                                holder.expect("in-flight holder must succeed");
                            }
                            probe_res
                        }
                    }
                    .expect("probe read must succeed")
                };

                assert_eq!(
                    actual_bytes.as_ref(),
                    &content.bytes(probe_range.clone())[..],
                    "probe read returned wrong bytes"
                );
                PageAlignment::assert_offset(&actual_bytes, probe_range.start, "probe read");

                let (observed, mut actual_ios) = self.reads.take_probe_result();
                let observed = observed.expect("ReadPolicy::plan must have been called");
                assert_eq!(observed.file_size, oracle.file_size());
                assert_eq!(observed.first_block, oracle.first_block());
                assert_eq!(observed.sources, oracle.sources());

                actual_ios.sort_by_key(|(range, racer)| (range.start, range.end, *racer));
                let accepted = oracle.accepts_bitmap(candidate);
                let fallback_ios =
                    ControlledReads::expected_io_events(&oracle, &observed.fallback_gets);
                let expected_ios = if accepted {
                    ControlledReads::expected_io_events(&oracle, candidate)
                } else {
                    fallback_ios.clone()
                };
                assert_eq!(
                    actual_ios, expected_ios,
                    "LocatedRead::accepts disagreed with bitmap oracle!\noracle={oracle:?}\ncandidate={candidate:?}\noracle_accepts={accepted}"
                );
                PlanCheckOutcome {
                    accepted,
                    distinguishable_from_fallback: expected_ios != fallback_ios,
                }
            });

            self.source.unregister(&path);
            outcome
        }
    }

    #[test]
    fn read_plan_acceptance_and_fallback_matrix() {
        let mut harness = ReadPlanHarness::new();

        // Zero-byte file boundary check.
        let empty = harness.cache.open("rp-empty", Some("v0".into()), 0);
        assert!(block_on(empty.read(0..1, None)).is_err());
        assert!(empty.try_read_memory(0..1).is_none());

        // Explicit matrix proving distinguishable accepted plans (where dispatched Io::Get
        // events strictly differ from FetchRuns fallback) and every rejection category.
        let file_size = 5 * BLOCK_SIZE + PAGE_SIZE;
        let probe = (BLOCK_SIZE + 17)..(4 * BLOCK_SIZE + 123);
        let middle_hit = if harness.has_disk {
            ModelBlockSource::Disk
        } else {
            ModelBlockSource::Memory
        };
        let base_sources = vec![
            ModelBlockSource::Remote,
            ModelBlockSource::Memory,
            middle_hit,
            ModelBlockSource::Remote,
        ];
        let race = |n| NonZeroU8::new(n).unwrap();

        let accepted_cases: &[(&str, Vec<ModelPlannedGet>)] = &[
            ("merged over cached hits", vec![ModelPlannedGet::once(1..5)]),
            (
                "widened to outer blocks",
                vec![ModelPlannedGet::once(0..2), ModelPlannedGet::once(4..6)],
            ),
            (
                "raced remote runs",
                vec![
                    ModelPlannedGet::new(1..2, race(2)),
                    ModelPlannedGet::new(4..5, race(2)),
                ],
            ),
        ];
        for (label, candidate) in accepted_cases {
            let oracle = ReadPlanOracle::new(file_size, 1, base_sources.clone());
            let outcome = harness.run_explicit_plan(oracle, candidate, probe.clone());
            assert!(outcome.accepted, "{label}: expected acceptance");
            assert!(
                outcome.distinguishable_from_fallback,
                "{label}: expected Io::Get events to differ from FetchRuns fallback"
            );
        }

        let rejected_cases: &[(&str, Vec<ModelPlannedGet>)] = &[
            ("missing remote block", vec![ModelPlannedGet::once(1..2)]),
            (
                "overlapping GETs",
                vec![ModelPlannedGet::once(1..4), ModelPlannedGet::once(3..5)],
            ),
            (
                "out-of-bounds GET",
                vec![ModelPlannedGet::once(1..2), ModelPlannedGet::once(4..7)],
            ),
            (
                "empty GET",
                vec![
                    ModelPlannedGet::once(1..2),
                    ModelPlannedGet::once(2..2),
                    ModelPlannedGet::once(4..5),
                ],
            ),
        ];
        for (label, candidate) in rejected_cases {
            let oracle = ReadPlanOracle::new(file_size, 1, base_sources.clone());
            let outcome = harness.run_explicit_plan(oracle, candidate, probe.clone());
            assert!(!outcome.accepted, "{label}: expected rejection");
        }

        // InFlight racing acceptance (`race > requests`) vs rejection (`race <= requests`).
        let in_flight_sources = vec![
            ModelBlockSource::Remote,
            ModelBlockSource::InFlight { requests: 2 },
            ModelBlockSource::Memory,
            ModelBlockSource::Remote,
        ];
        let raced_ok = harness.run_explicit_plan(
            ReadPlanOracle::new(file_size, 1, in_flight_sources.clone()),
            &[ModelPlannedGet::new(1..5, race(3))],
            probe.clone(),
        );
        assert!(raced_ok.accepted && raced_ok.distinguishable_from_fallback);

        let raced_too_few = harness.run_explicit_plan(
            ReadPlanOracle::new(file_size, 1, in_flight_sources),
            &[ModelPlannedGet::new(1..5, race(2))],
            probe,
        );
        assert!(!raced_too_few.accepted);
    }

    #[test]
    fn arbtest_fetch_runs_plans_satisfy_validated_read_plan_and_skip_bypass() {
        const SUFFIXES: [&str; 3] = [".bin", ".parquet", ".vortex"];
        const INTENTS: [Option<ReadIntent>; 4] = [
            None,
            Some(ReadIntent::Latency),
            Some(ReadIntent::Throughput),
            Some(ReadIntent::Warm),
        ];

        let source = GateableSource::new();
        let placement = ControlledPlacement::new();
        let reads = ControlledReads::new();
        let cache = RemoteCache::builder(source.clone())
            .with_memory_capacity(16 * BLOCK_SIZE)
            .with_placement_policy({
                let placement = Arc::clone(&placement);
                move |_sizes| PlacementAdapter { inner: placement }
            })
            .with_read_policy(ReadsAdapter {
                inner: Arc::clone(&reads),
            })
            .build()
            .expect("memory-only RemoteCache builds");
        let mut case_id = 0u64;
        let mut inspected = 0usize;

        arbtest(|u| {
            case_id += 1;
            let total_blocks = u.int_in_range(1u32..=10)?;
            let file_size =
                u64::from(total_blocks - 1) * BLOCK_SIZE + u.int_in_range(1u64..=BLOCK_SIZE)?;
            let start = u.int_in_range(0u64..=file_size - 1)?;
            let end = u.int_in_range(start + 1..=file_size)?;
            let suffix = SUFFIXES[u.choose_index(SUFFIXES.len())?];
            let intent = INTENTS[u.choose_index(INTENTS.len())?];
            let path = format!("fr-{case_id}{suffix}");

            let first_block = (start / BLOCK_SIZE) as u32;
            let last_block = ((end - 1) / BLOCK_SIZE) as u32;
            let mut admits = Vec::new();
            let mut memory_blocks = Vec::new();
            let mut bypassed_blocks = Vec::new();
            let mut remote_blocks = Vec::new();
            let mut in_flight_blocks = Vec::new();

            for block in first_block..=last_block {
                match u.choose_index(4)? {
                    0 => {
                        admits.push((block, Admit::Memory));
                        memory_blocks.push(block);
                    }
                    1 => {
                        admits.push((block, Admit::Discard));
                        remote_blocks.push(block);
                    }
                    2 => {
                        admits.push((block, Admit::Bypass));
                        bypassed_blocks.push(block);
                    }
                    _ => {
                        let requests = NonZeroU8::new(u.int_in_range(1u8..=3)?).unwrap();
                        admits.push((block, Admit::Discard));
                        in_flight_blocks.push((block, requests));
                    }
                }
            }

            let content = ObjectContent::new(case_id, file_size);
            source.register(path.clone(), content);
            placement.configure_admits(path.as_bytes(), &admits);
            let file = cache.open(path.clone(), Some("v1".into()), file_size);

            block_on(async {
                reads.set_setup(NonZeroU8::MIN);
                for &block in &memory_blocks {
                    let b_start = u64::from(block) * BLOCK_SIZE;
                    let got = file.read(b_start..b_start + 1, None).await.unwrap();
                    assert_eq!(got.as_ref(), &content.bytes(b_start..b_start + 1)[..]);
                }

                let mut holders: Vec<Pin<Box<dyn Future<Output = RemoteResult<Bytes>> + '_>>> =
                    Vec::new();
                if !in_flight_blocks.is_empty() {
                    source.arm_gate(path.clone());
                    let mut cx = Context::from_waker(Waker::noop());
                    for &(block, race) in &in_flight_blocks {
                        reads.set_setup(race);
                        let b_start = u64::from(block) * BLOCK_SIZE;
                        let mut fut = Box::pin(file.read(b_start..b_start + 1, None));
                        assert!(fut.as_mut().poll(&mut cx).is_pending());
                        holders.push(fut);
                    }
                }

                reads.set_probe(None);
                let mut probe = pin!(file.read(start..end, intent));
                let got = if holders.is_empty() {
                    probe.await.unwrap()
                } else {
                    let mut cx = Context::from_waker(Waker::noop());
                    let first_poll = probe.as_mut().poll(&mut cx);
                    source.release_gate();
                    match first_poll {
                        Poll::Ready(res) => {
                            for holder in join_all(holders).await {
                                holder.unwrap();
                            }
                            res.unwrap()
                        }
                        Poll::Pending => {
                            let (res, holder_results) = join(probe, join_all(holders)).await;
                            for holder in holder_results {
                                holder.unwrap();
                            }
                            res.unwrap()
                        }
                    }
                };
                assert_eq!(got.as_ref(), &content.bytes(start..end)[..]);

                let (observed, _) = reads.take_probe_result();
                match observed {
                    Some(obs) => {
                        obs.assert_fetch_runs_valid(&bypassed_blocks, &remote_blocks);
                        inspected += 1;
                    }
                    None => {
                        assert!(remote_blocks.is_empty() && in_flight_blocks.is_empty());
                    }
                }
            });

            source.unregister(&path);
            Ok(())
        })
        .budget_ms(PropertyBudget::ms(150))
        .run();

        assert!(
            inspected > 0,
            "expected arbtest to exercise FetchRuns::default().plan(&located)"
        );
    }
}

/// Property 2: `RemoteCache` (runs even under `--no-default-features`) matches `t4-models` across
/// versioned (`Some(etag)`) and immutable (`None`) handles, memory-only and disk-backed tiers,
/// small memory pools forcing `CallerPins` copy fallback and disk spillover, and 4 KiB alignment.
mod remote_cache_properties {
    use super::*;
    use t4::policy::FixedPlacementPolicy;

    #[derive(Clone, Debug)]
    struct RemoteHandleSpec {
        path: String,
        version: Option<String>,
        content: ObjectContent,
    }

    #[derive(Clone, Debug)]
    enum RemotePolicyMode {
        Clock,
        SpilloverScripted { script: Vec<u8>, spill: SpillMode },
    }

    #[derive(Clone, Copy, Debug)]
    enum AdmitTarget {
        ImmutableAlpha,
        ImmutableBeta,
        VersionV3Alpha { slot: usize },
        VersionV3Beta,
    }

    #[derive(Clone, Debug)]
    enum RemoteOp {
        Read {
            handle: usize,
            range: Range<u64>,
            intent: Option<ReadIntent>,
            retain_pin: bool,
        },
        TryReadMemory {
            handle: usize,
            range: Range<u64>,
            retain_pin: bool,
        },
        ConcurrentReads {
            reads: [(usize, Range<u64>); 3],
        },
        AdmitCommitted {
            target: AdmitTarget,
            pieces: u8,
            split_seed: u8,
        },
        CancelRead {
            handle: usize,
            range: Range<u64>,
            polls: u8,
        },
        #[cfg(unix)]
        ShutdownAndReopen,
        ReleasePins,
    }

    #[derive(Clone, Debug)]
    struct RemoteScenario {
        memory_blocks: u64,
        #[cfg(unix)]
        disk_blocks: Option<u64>,
        policy: RemotePolicyMode,
        handles: Vec<RemoteHandleSpec>,
        alpha_v3_content: ObjectContent,
        beta_v3_content: ObjectContent,
        ops: Vec<RemoteOp>,
    }

    impl RemoteScenario {
        fn arbitrary_intent(u: &mut Unstructured<'_>) -> arbitrary::Result<Option<ReadIntent>> {
            Ok(match u.int_in_range(0u8..=3)? {
                0 => None,
                1 => Some(ReadIntent::Latency),
                2 => Some(ReadIntent::Throughput),
                _ => Some(ReadIntent::Warm),
            })
        }

        #[cfg(unix)]
        fn requests_disk(&self) -> bool {
            self.disk_blocks.is_some()
        }
    }

    impl<'a> Arbitrary<'a> for RemoteScenario {
        fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
            // Small memory pools (1 or 2 blocks) force CallerPins copy fallback and disk spillover.
            let memory_blocks = u.int_in_range(1u64..=2)?;
            #[cfg(unix)]
            let disk_blocks = if u.arbitrary()? {
                Some(u.int_in_range(2u64..=4)?)
            } else {
                None
            };
            let policy = if u.arbitrary()? {
                RemotePolicyMode::Clock
            } else {
                let spill = match u.choose_index(3)? {
                    0 => SpillMode::Never,
                    1 => SpillMode::WhenDiskAvailable,
                    _ => SpillMode::Scripted,
                };
                RemotePolicyMode::SpilloverScripted {
                    script: u.arbitrary()?,
                    spill,
                }
            };

            // Include same path with both `None` (immutable) and `Some(etag)` versions to verify
            // distinct keys never collide and versioned slots can upgrade to `Some("v3")`.
            let templates: [(&str, Option<&str>); 5] = [
                ("alpha", None),
                ("alpha", Some("v1")),
                ("alpha", Some("v2")),
                ("beta", None),
                ("beta", Some("v1")),
            ];
            let mut handles = Vec::with_capacity(templates.len());
            for (idx, (path, version)) in templates.into_iter().enumerate() {
                let size = FileSize::arbitrary_within(u, 2)?.bytes();
                handles.push(RemoteHandleSpec {
                    path: path.to_owned(),
                    version: version.map(str::to_owned),
                    content: ObjectContent::new((idx as u64) + 1, size),
                });
            }
            let alpha_v3_content =
                ObjectContent::new(101, FileSize::arbitrary_within(u, 2)?.bytes());
            let beta_v3_content =
                ObjectContent::new(102, FileSize::arbitrary_within(u, 2)?.bytes());

            let op_count = u.int_in_range(6usize..=18)?;
            let mut ops = Vec::with_capacity(op_count);
            for _ in 0..op_count {
                #[cfg(unix)]
                let choice_count = 12usize;
                #[cfg(not(unix))]
                let choice_count = 11usize;
                let op = match u.choose_index(choice_count)? {
                    0..=3 => RemoteOp::Read {
                        handle: u.choose_index(handles.len())?,
                        range: ByteRange::arbitrary_bounded_within(u, 2)?,
                        intent: Self::arbitrary_intent(u)?,
                        retain_pin: u.arbitrary()?,
                    },
                    4 | 5 => RemoteOp::TryReadMemory {
                        handle: u.choose_index(handles.len())?,
                        range: ByteRange::arbitrary_bounded_within(u, 2)?,
                        retain_pin: u.arbitrary()?,
                    },
                    6 => RemoteOp::ConcurrentReads {
                        reads: [
                            (
                                u.choose_index(handles.len())?,
                                ByteRange::arbitrary_bounded_within(u, 2)?,
                            ),
                            (
                                u.choose_index(handles.len())?,
                                ByteRange::arbitrary_bounded_within(u, 2)?,
                            ),
                            (
                                u.choose_index(handles.len())?,
                                ByteRange::arbitrary_bounded_within(u, 2)?,
                            ),
                        ],
                    },
                    7 | 8 => {
                        let target = match u.choose_index(4)? {
                            0 => AdmitTarget::ImmutableAlpha,
                            1 => AdmitTarget::ImmutableBeta,
                            2 => AdmitTarget::VersionV3Alpha {
                                slot: u.int_in_range(1usize..=2)?,
                            },
                            _ => AdmitTarget::VersionV3Beta,
                        };
                        RemoteOp::AdmitCommitted {
                            target,
                            pieces: u.int_in_range(1u8..=5)?,
                            split_seed: u.arbitrary()?,
                        }
                    }
                    9 => RemoteOp::CancelRead {
                        handle: u.choose_index(handles.len())?,
                        range: ByteRange::arbitrary_bounded_within(u, 2)?,
                        polls: u.int_in_range(1u8..=3)?,
                    },
                    #[cfg(unix)]
                    11 => RemoteOp::ShutdownAndReopen,
                    _ => RemoteOp::ReleasePins,
                };
                ops.push(op);
            }

            Ok(Self {
                memory_blocks,
                #[cfg(unix)]
                disk_blocks,
                policy,
                handles,
                alpha_v3_content,
                beta_v3_content,
                ops,
            })
        }
    }

    struct VersionedRemoteSource {
        entries: Mutex<HashMap<(String, Option<String>), ObjectContent>>,
        chunk_script: ByteScript,
    }

    impl VersionedRemoteSource {
        fn new(handles: &[RemoteHandleSpec], script: Vec<u8>) -> Arc<Self> {
            let entries = handles
                .iter()
                .map(|spec| ((spec.path.clone(), spec.version.clone()), spec.content))
                .collect();
            Arc::new(Self {
                entries: Mutex::new(entries),
                chunk_script: ByteScript::new(script),
            })
        }

        fn register(&self, path: String, version: Option<String>, content: ObjectContent) {
            self.entries
                .lock()
                .unwrap()
                .insert((path, version), content);
        }

        async fn yield_once() {
            let mut yielded = false;
            std::future::poll_fn(move |cx| {
                if yielded {
                    Poll::Ready(())
                } else {
                    yielded = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
        }
    }

    #[async_trait]
    impl RemoteStorage for VersionedRemoteSource {
        async fn get(
            &self,
            path: &str,
            version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            let content = self
                .entries
                .lock()
                .unwrap()
                .get(&(path.to_owned(), version.map(str::to_owned)))
                .copied()
                .ok_or_else(|| format!("unknown object ({path:?}, {version:?})"))?;
            let all = Bytes::from(content.bytes(range));
            let pieces_count = usize::from(self.chunk_script.next_byte() % 3) + 1;
            if pieces_count == 1 || all.len() <= 1 {
                return Ok(Box::pin(stream::iter([Ok(all)])));
            }
            let mut rest = all;
            let mut pieces = Vec::with_capacity(pieces_count);
            for remaining in (1..=pieces_count).rev() {
                if remaining == 1 || rest.is_empty() {
                    if !rest.is_empty() {
                        pieces.push(rest);
                    }
                    break;
                }
                let cut = (rest.len() / remaining).max(1);
                pieces.push(rest.split_to(cut));
            }
            Ok(Box::pin(stream::unfold(
                (pieces.into_iter(), 0usize),
                |(mut iter, idx)| async move {
                    if idx == 1 {
                        Self::yield_once().await;
                    }
                    let piece = iter.next()?;
                    Some((Ok(piece), (iter, idx + 1)))
                },
            )))
        }
    }

    struct HeldSlice {
        bytes: Bytes,
        content: ObjectContent,
        range: Range<u64>,
    }

    impl HeldSlice {
        fn verify_intact(&self) {
            assert_eq!(
                self.bytes.as_ref(),
                &self.content.bytes(self.range.clone())[..],
                "retained caller-pinned slice was corrupted after subsequent cache activity"
            );
            PageAlignment::assert_offset(
                &self.bytes,
                self.range.start,
                "retained caller-pinned slice",
            );
        }
    }

    struct RemoteHarness;

    impl RemoteHarness {
        fn make_base_builder(
            scenario: &RemoteScenario,
            source: Arc<dyn RemoteStorage>,
        ) -> t4::RemoteCacheBuilder {
            let mut builder = RemoteCache::builder(source)
                .with_memory_capacity(scenario.memory_blocks * BLOCK_SIZE)
                .with_direct_io(false);
            if let RemotePolicyMode::SpilloverScripted { script, spill } = &scenario.policy {
                let script = script.clone();
                let spill = *spill;
                builder = builder.with_placement_policy(move |sizes| {
                    ScriptedPlacement::new(sizes, script, spill)
                });
            }
            builder
        }

        #[cfg(unix)]
        fn open_disk_cache(
            scenario: &RemoteScenario,
            source: Arc<dyn RemoteStorage>,
            dir: &std::path::Path,
            disk_blocks: u64,
        ) -> t4::Result<RemoteCache> {
            Self::make_base_builder(scenario, source)
                .with_disk_file(dir.join("remote.cache"), disk_blocks * BLOCK_SIZE)
                .with_log_file(dir.join("remote.log"))
                .build()
        }

        fn build_cache(
            scenario: &RemoteScenario,
            source: Arc<dyn RemoteStorage>,
        ) -> (Option<tempfile::TempDir>, RemoteCache) {
            #[cfg(unix)]
            if let Some(disk_blocks) = scenario.disk_blocks {
                let dir = tempfile::tempdir().expect("tempdir");
                match Self::open_disk_cache(scenario, Arc::clone(&source), dir.path(), disk_blocks)
                {
                    Ok(cache) => return (Some(dir), cache),
                    Err(error) if IoUringPolicy::allow_fallback(&error) => {}
                    Err(error) => panic!("building RemoteCache failed: {error}"),
                }
            }

            let cache = Self::make_base_builder(scenario, source)
                .build()
                .expect("memory-only RemoteCache builds");
            (None, cache)
        }

        fn split_into_pieces(mut bytes: Bytes, pieces: u8, split_seed: u8) -> Vec<Bytes> {
            let count = usize::from(pieces.clamp(1, 5));
            if count == 1 || bytes.is_empty() {
                return vec![bytes];
            }
            let mut out = Vec::with_capacity(count);
            for idx in 0..(count - 1) {
                if bytes.is_empty() {
                    out.push(Bytes::new());
                    continue;
                }
                let remaining_pieces = count - idx;
                let base = (bytes.len() / remaining_pieces).max(1);
                let jitter = usize::from(split_seed.wrapping_add(idx as u8 * 37)) % (base.max(1));
                let cut = (base + jitter).min(bytes.len());
                out.push(bytes.split_to(cut));
            }
            out.push(bytes);
            out
        }

        #[cfg(feature = "__fuzz")]
        fn assert_at_rest(cache: &RemoteCache) {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                match cache.check_at_rest() {
                    Ok(_) => return,
                    Err(error) if Instant::now() > deadline => {
                        panic!("RemoteCache failed check_at_rest: {error}");
                    }
                    Err(_) => std::thread::sleep(Duration::from_millis(1)),
                }
            }
        }

        fn verify_read_outcome(
            actual: RemoteResult<Bytes>,
            expected: Option<Range<u64>>,
            content: &ObjectContent,
            range: &Range<u64>,
            context: &str,
        ) -> Option<(Bytes, Range<u64>)> {
            match (actual, expected) {
                (Ok(bytes), Some(resolved)) => {
                    assert_eq!(
                        bytes.as_ref(),
                        &content.bytes(resolved.clone())[..],
                        "{context} mismatch on {range:?}"
                    );
                    PageAlignment::assert_offset(&bytes, resolved.start, context);
                    Some((bytes, resolved))
                }
                (Err(_), None) => None,
                (actual, expected) => panic!(
                    "{context} outcome mismatch on {range:?} (size={}): actual={actual:?}, expected={expected:?}",
                    content.size()
                ),
            }
        }

        fn run(scenario: &RemoteScenario) {
            let chunk_script = match &scenario.policy {
                RemotePolicyMode::Clock => vec![1, 2, 3],
                RemotePolicyMode::SpilloverScripted { script, .. } => script.clone(),
            };
            let source = VersionedRemoteSource::new(&scenario.handles, chunk_script);
            let source_dyn: Arc<dyn RemoteStorage> = source.clone();
            #[cfg(unix)]
            let (dir, mut cache) = Self::build_cache(scenario, Arc::clone(&source_dyn));
            #[cfg(not(unix))]
            let (dir, cache) = Self::build_cache(scenario, Arc::clone(&source_dyn));

            let mut active_specs = scenario.handles.clone();
            let mut files: Vec<(RemoteFile, ObjectContent)> = active_specs
                .iter()
                .map(|spec| {
                    (
                        cache.open(spec.path.clone(), spec.version.clone(), spec.content.size()),
                        spec.content,
                    )
                })
                .collect();

            let mut retained: Vec<HeldSlice> = Vec::new();
            block_on(async {
                for op in &scenario.ops {
                    match op {
                        RemoteOp::Read {
                            handle,
                            range,
                            intent,
                            retain_pin,
                        } => {
                            let (file, content) = &files[*handle];
                            let expected =
                                ByteRange::Bounded(range.clone()).resolve(content.size());
                            let actual = file.read(range.clone(), *intent).await;
                            if let Some((bytes, resolved)) = Self::verify_read_outcome(
                                actual,
                                expected,
                                content,
                                range,
                                "RemoteFile::read",
                            ) && *retain_pin
                                && retained.len() < 4
                            {
                                retained.push(HeldSlice {
                                    bytes,
                                    content: *content,
                                    range: resolved,
                                });
                            }
                        }
                        RemoteOp::TryReadMemory {
                            handle,
                            range,
                            retain_pin,
                        } => {
                            let (file, content) = &files[*handle];
                            let expected =
                                ByteRange::Bounded(range.clone()).resolve(content.size());
                            if let Some(bytes) = file.try_read_memory(range.clone()) {
                                let resolved = expected.expect(
                                    "try_read_memory returned Some for an invalid or empty range",
                                );
                                assert_eq!(
                                    bytes.as_ref(),
                                    &content.bytes(resolved.clone())[..],
                                    "RemoteFile::try_read_memory mismatch on {range:?}"
                                );
                                PageAlignment::assert_offset(
                                    &bytes,
                                    resolved.start,
                                    "RemoteFile::try_read_memory",
                                );
                                if *retain_pin && retained.len() < 4 {
                                    retained.push(HeldSlice {
                                        bytes,
                                        content: *content,
                                        range: resolved,
                                    });
                                }
                            }
                        }
                        RemoteOp::ConcurrentReads { reads } => {
                            let results = join_all(reads.iter().map(|(handle, range)| {
                                let (file, _) = &files[*handle];
                                file.read(range.clone(), None)
                            }))
                            .await;
                            for ((handle, range), actual) in reads.iter().zip(results) {
                                let (_, content) = &files[*handle];
                                let expected =
                                    ByteRange::Bounded(range.clone()).resolve(content.size());
                                let _ = Self::verify_read_outcome(
                                    actual,
                                    expected,
                                    content,
                                    range,
                                    "RemoteFile concurrent read",
                                );
                            }
                        }
                        RemoteOp::AdmitCommitted {
                            target,
                            pieces,
                            split_seed,
                        } => {
                            let (slot, path, version, content) = match *target {
                                AdmitTarget::ImmutableAlpha => {
                                    (0usize, "alpha".to_owned(), None, active_specs[0].content)
                                }
                                AdmitTarget::ImmutableBeta => {
                                    (3usize, "beta".to_owned(), None, active_specs[3].content)
                                }
                                AdmitTarget::VersionV3Alpha { slot } => (
                                    slot,
                                    "alpha".to_owned(),
                                    Some("v3".to_owned()),
                                    scenario.alpha_v3_content,
                                ),
                                AdmitTarget::VersionV3Beta => (
                                    4usize,
                                    "beta".to_owned(),
                                    Some("v3".to_owned()),
                                    scenario.beta_v3_content,
                                ),
                            };
                            source.register(path.clone(), version.clone(), content);
                            let full = Bytes::from(content.whole_bytes());
                            let chunk_pieces = Self::split_into_pieces(full, *pieces, *split_seed);
                            let admitted = cache
                                .admit_committed(path.clone(), version.clone(), chunk_pieces)
                                .await;
                            assert_eq!(admitted.path(), path);
                            assert_eq!(admitted.version(), version.as_deref());
                            assert_eq!(admitted.size(), content.size());
                            active_specs[slot] = RemoteHandleSpec {
                                path,
                                version,
                                content,
                            };
                            files[slot] = (admitted, content);
                        }
                        RemoteOp::CancelRead {
                            handle,
                            range,
                            polls,
                        } => {
                            let (file, content) = &files[*handle];
                            let expected =
                                ByteRange::Bounded(range.clone()).resolve(content.size());
                            let completed = {
                                let mut fut = pin!(file.read(range.clone(), None));
                                let mut cx = Context::from_waker(Waker::noop());
                                let mut ready = None;
                                for _ in 0..*polls {
                                    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
                                        ready = Some(out);
                                        break;
                                    }
                                }
                                ready
                            };
                            if let Some(actual) = completed {
                                let _ = Self::verify_read_outcome(
                                    actual,
                                    expected,
                                    content,
                                    range,
                                    "RemoteFile::read (completed before cancel)",
                                );
                            }
                        }
                        #[cfg(unix)]
                        RemoteOp::ShutdownAndReopen => {
                            for held in &retained {
                                held.verify_intact();
                            }
                            cache.shutdown().await.unwrap();
                            if let (Some(dir), Some(disk_blocks)) =
                                (dir.as_ref(), scenario.disk_blocks)
                            {
                                // Release all clones of `RemoteCache` held by `RemoteFile`s so
                                // `flock` on `remote.cache` releases synchronously before reopen.
                                files.clear();
                                drop(cache);
                                cache = Self::open_disk_cache(
                                    scenario,
                                    Arc::clone(&source_dyn),
                                    dir.path(),
                                    disk_blocks,
                                )
                                .expect("reopening RemoteCache on disk + log files succeeds");
                                files = active_specs
                                    .iter()
                                    .map(|spec| {
                                        (
                                            cache.open(
                                                spec.path.clone(),
                                                spec.version.clone(),
                                                spec.content.size(),
                                            ),
                                            spec.content,
                                        )
                                    })
                                    .collect();
                            }
                        }
                        RemoteOp::ReleasePins => {
                            for held in &retained {
                                held.verify_intact();
                            }
                            retained.clear();
                        }
                    }
                }
                for held in &retained {
                    held.verify_intact();
                }
                retained.clear();
                #[cfg(feature = "__fuzz")]
                Self::assert_at_rest(&cache);
            });
            let _ = dir;
        }
    }

    #[test]
    fn remote_cache_matches_reference_model() {
        let mut completed = 0usize;
        arbtest(|u| {
            let scenario: RemoteScenario = u.arbitrary()?;
            RemoteHarness::run(&scenario);
            completed += 1;
            Ok(())
        })
        .budget_ms(PropertyBudget::ms(250))
        .size_min(128)
        .size_max(1024)
        .run();
        assert!(completed > 0, "expected at least one completed scenario");
    }

    #[test]
    fn remote_cache_deterministic_seeds() {
        let mut completed = 0usize;
        let mut saw_admit_committed = false;
        let mut saw_cancel_read = false;
        #[cfg(unix)]
        let mut saw_shutdown_reopen = false;
        #[cfg(unix)]
        let mut saw_memory_only = false;
        #[cfg(unix)]
        let mut saw_disk_backed = false;
        for seed in [
            // Low 32 bits of an arbtest seed encode the entropy buffer length (512 bytes).
            0x1111_2222_0000_0200u64,
            0x5555_6666_0000_0200u64,
            0x9999_AAAA_0000_0200u64,
            0x1234_5678_0000_0200u64,
            0xABCD_EF01_0000_0200u64,
            0x2468_ACE0_0000_0200u64,
        ] {
            arbtest(|u| {
                let scenario: RemoteScenario = u.arbitrary()?;
                saw_admit_committed |= scenario
                    .ops
                    .iter()
                    .any(|op| matches!(op, RemoteOp::AdmitCommitted { .. }));
                saw_cancel_read |= scenario
                    .ops
                    .iter()
                    .any(|op| matches!(op, RemoteOp::CancelRead { .. }));
                #[cfg(unix)]
                {
                    saw_shutdown_reopen |= scenario
                        .ops
                        .iter()
                        .any(|op| matches!(op, RemoteOp::ShutdownAndReopen));
                    if scenario.requests_disk() {
                        saw_disk_backed = true;
                    } else {
                        saw_memory_only = true;
                    }
                }
                RemoteHarness::run(&scenario);
                completed += 1;
                Ok(())
            })
            .seed(seed)
            .run();
        }
        assert_eq!(completed, 6);
        assert!(
            saw_admit_committed && saw_cancel_read,
            "deterministic RemoteCache seeds must exercise AdmitCommitted and CancelRead"
        );
        #[cfg(unix)]
        assert!(
            saw_memory_only && saw_disk_backed && saw_shutdown_reopen,
            "deterministic RemoteCache seeds must exercise memory-only, disk-backed, and ShutdownAndReopen"
        );
    }

    struct ManualSleepGate {
        state: Mutex<(bool, Vec<Waker>)>,
    }

    impl ManualSleepGate {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Mutex::new((false, Vec::new())),
            })
        }

        fn open(&self) {
            let wakers = {
                let mut state = self.state.lock().unwrap();
                state.0 = true;
                std::mem::take(&mut state.1)
            };
            for waker in wakers {
                waker.wake();
            }
        }

        async fn wait(&self) {
            std::future::poll_fn(|cx| {
                let mut state = self.state.lock().unwrap();
                if state.0 {
                    Poll::Ready(())
                } else {
                    state.1.push(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await;
        }
    }

    #[derive(Default)]
    struct ControlledSleeps {
        gates: Arc<Mutex<Vec<Arc<ManualSleepGate>>>>,
    }

    impl ControlledSleeps {
        fn make_sleep(
            &self,
            expected_timeout: Duration,
        ) -> impl Fn(Duration) -> futures_util::future::BoxFuture<'static, ()> + Send + Sync + 'static
        {
            let gates = Arc::clone(&self.gates);
            move |duration| {
                assert_eq!(
                    duration, expected_timeout,
                    "unexpected sleep duration requested"
                );
                let gate = ManualSleepGate::new();
                gates.lock().unwrap().push(Arc::clone(&gate));
                Box::pin(async move {
                    gate.wait().await;
                })
            }
        }

        fn open_all(&self) -> usize {
            // Count only new timers. Old timers mask the wait for disk I/O.
            let snapshot = std::mem::take(&mut *self.gates.lock().unwrap());
            for gate in &snapshot {
                gate.open();
            }
            snapshot.len()
        }
    }

    struct StallFirstRemoteSource {
        content: ObjectContent,
        first_gate: Arc<ManualSleepGate>,
        stall_after_partial: bool,
        gets: Mutex<usize>,
    }

    impl StallFirstRemoteSource {
        fn new(
            content: ObjectContent,
            first_gate: Arc<ManualSleepGate>,
            stall_after_partial: bool,
        ) -> Arc<Self> {
            Arc::new(Self {
                content,
                first_gate,
                stall_after_partial,
                gets: Mutex::new(0),
            })
        }
    }

    #[async_trait]
    impl RemoteStorage for StallFirstRemoteSource {
        async fn get(
            &self,
            _path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            let call_idx = {
                let mut gets = self.gets.lock().unwrap();
                let current = *gets;
                *gets += 1;
                current
            };
            let slice = Bytes::from(self.content.bytes(range));
            if call_idx == 0 {
                let gate = Arc::clone(&self.first_gate);
                if self.stall_after_partial && slice.len() > 64 {
                    let cut = (slice.len() / 2).min(PAGE_SIZE as usize);
                    let head = slice.slice(..cut);
                    let tail = slice.slice(cut..);
                    return Ok(Box::pin(stream::unfold(0u8, move |stage| {
                        let gate = Arc::clone(&gate);
                        let head = head.clone();
                        let tail = tail.clone();
                        async move {
                            match stage {
                                0 => Some((Ok(head), 1)),
                                1 => {
                                    gate.wait().await;
                                    Some((Ok(tail), 2))
                                }
                                _ => None,
                            }
                        }
                    })));
                }
                return Ok(Box::pin(stream::unfold(Some(slice), move |pending| {
                    let gate = Arc::clone(&gate);
                    async move {
                        let bytes = pending?;
                        gate.wait().await;
                        Some((Ok(bytes), None))
                    }
                })));
            }
            Ok(Box::pin(stream::iter([Ok(slice)])))
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum StallPlacementMode {
        Clock,
        Memory,
        Disk,
        Discard,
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
        tight_network_cap: bool,
        resume_stalled: bool,
        immutable: bool,
    }

    impl StalledPeerScenario {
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
            #[cfg(unix)]
            let disk_blocks = if u.arbitrary()? {
                Some(u.int_in_range(2u64..=4)?)
            } else {
                None
            };
            let placement = match u.choose_index(4)? {
                0 => StallPlacementMode::Clock,
                1 => StallPlacementMode::Memory,
                2 => StallPlacementMode::Disk,
                _ => StallPlacementMode::Discard,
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

            Ok(Self {
                memory_blocks,
                #[cfg(unix)]
                disk_blocks,
                placement,
                file_size,
                stalled_range,
                peer_ranges,
                stall_after_partial: u.arbitrary()?,
                tight_network_cap: u.arbitrary()?,
                resume_stalled: u.arbitrary()?,
                immutable: u.arbitrary()?,
            })
        }
    }

    struct StalledPeerHarness;

    impl StalledPeerHarness {
        const TIMEOUT: Duration = Duration::from_millis(25);

        fn run(scenario: &StalledPeerScenario) {
            let content = ObjectContent::new(77, scenario.file_size);
            let first_gate = ManualSleepGate::new();
            let sleeps = ControlledSleeps::default();
            let source = StallFirstRemoteSource::new(
                content,
                Arc::clone(&first_gate),
                scenario.stall_after_partial,
            );

            let configure = |mut builder: t4::RemoteCacheBuilder| {
                builder = builder
                    .with_memory_capacity(scenario.memory_blocks * BLOCK_SIZE)
                    .with_direct_io(false)
                    .with_read_policy(FetchRuns::default())
                    .with_sleep(sleeps.make_sleep(Self::TIMEOUT))
                    .with_in_flight_wait_timeout(Self::TIMEOUT);
                if scenario.tight_network_cap {
                    builder = builder.with_network_rate(BLOCK_SIZE, Duration::from_secs(1));
                }
                match scenario.placement {
                    StallPlacementMode::Clock => builder,
                    StallPlacementMode::Memory => builder.with_placement_policy(|sizes| {
                        FixedPlacementPolicy::new(sizes, Admit::Memory)
                    }),
                    StallPlacementMode::Disk => builder.with_placement_policy(|sizes| {
                        FixedPlacementPolicy::new(sizes, Admit::Disk)
                    }),
                    StallPlacementMode::Discard => builder.with_placement_policy(|sizes| {
                        FixedPlacementPolicy::new(sizes, Admit::Discard)
                    }),
                }
            };

            let (_dir, cache) = {
                #[cfg(unix)]
                let built_disk = scenario.disk_blocks.and_then(|disk_blocks| {
                    let dir = tempfile::tempdir().expect("tempdir");
                    let builder = configure(RemoteCache::builder(
                        source.clone() as Arc<dyn RemoteStorage>
                    ))
                    .with_disk_file(dir.path().join("stall.cache"), disk_blocks * BLOCK_SIZE);
                    match builder.build() {
                        Ok(cache) => Some((Some(dir), cache)),
                        Err(error) if IoUringPolicy::allow_fallback(&error) => None,
                        Err(error) => panic!("building stalled-peer RemoteCache failed: {error}"),
                    }
                });
                #[cfg(unix)]
                let pair = built_disk.unwrap_or_else(|| {
                    let cache = configure(RemoteCache::builder(
                        source.clone() as Arc<dyn RemoteStorage>
                    ))
                    .build()
                    .expect("memory-only stalled-peer RemoteCache builds");
                    (None, cache)
                });
                #[cfg(not(unix))]
                let pair = (
                    None::<tempfile::TempDir>,
                    configure(RemoteCache::builder(
                        source.clone() as Arc<dyn RemoteStorage>
                    ))
                    .build()
                    .expect("memory-only stalled-peer RemoteCache builds"),
                );
                pair
            };

            let version = (!scenario.immutable).then(|| "v1".to_owned());
            let file = cache.open("stalled-obj", version, scenario.file_size);

            let mut noop_cx = Context::from_waker(Waker::noop());
            let mut stalled_fut = Box::pin(file.read(scenario.stalled_range.clone(), None));
            assert!(
                stalled_fut.as_mut().poll(&mut noop_cx).is_pending(),
                "first reader must stall on gated primary GET"
            );

            // Drive all peer readers concurrently, firing 25ms timeout gates whenever peers park
            // on the stalled `InFlight` claim or wedged `Network` byte cap.
            let mut peer_futs: Vec<_> = scenario
                .peer_ranges
                .iter()
                .map(|range| Some(Box::pin(file.read(range.clone(), None))))
                .collect();
            let mut peer_results: Vec<Option<Bytes>> = vec![None; peer_futs.len()];
            for _ in 0..64 {
                let mut pending_any = false;
                for (idx, slot) in peer_futs.iter_mut().enumerate() {
                    let Some(fut) = slot.as_mut() else {
                        continue;
                    };
                    match fut.as_mut().poll(&mut noop_cx) {
                        Poll::Ready(res) => {
                            peer_results[idx] = Some(res.expect("peer read must recover"));
                            *slot = None;
                        }
                        Poll::Pending => pending_any = true,
                    }
                }
                if !pending_any {
                    break;
                }
                let opened = sleeps.open_all();
                if opened == 0 {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }

            for (range, got) in scenario.peer_ranges.iter().zip(peer_results) {
                let bytes = got.expect("all peer readers must complete via 25ms stall bypass");
                assert_eq!(bytes.as_ref(), &content.bytes(range.clone())[..]);
                PageAlignment::assert_offset(&bytes, range.start, "stalled-peer recovery read");
            }

            if scenario.resume_stalled {
                first_gate.open();
                let _ = sleeps.open_all();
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
            } else {
                drop(stalled_fut);
                first_gate.open();
            }

            // Follow-up read verifies the late or dropped stalled reader left cached blocks coherent.
            let verify_range = 0..scenario.file_size.min(BLOCK_SIZE + 513);
            let after = block_on(file.read(verify_range.clone(), None)).unwrap();
            assert_eq!(after.as_ref(), &content.bytes(verify_range.clone())[..]);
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
                saw_resume |= scenario.resume_stalled;
                saw_drop |= !scenario.resume_stalled;
                saw_tight_cap |= scenario.tight_network_cap;
                StalledPeerHarness::run(&scenario);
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
}

/// Property 1: `T4Caching` (disk-backed AND memory-only) matches `t4_models::ReferenceStore`
/// across `put`, `put_multipart`, `delete`, external writes, `get`, `get_range`, `get_opts`,
/// `open`, `open_listed`, `FileHandle::read`, `FileHandle::try_read_memory`, `Restart`, `Kill`
/// (with `abandon_persistence`, `check_at_rest`, and `check_what_a_kill_keeps` under `__fuzz`),
/// online log compaction, bounded tracked paths, write-through, and 4 KiB pointer alignment.
#[cfg(feature = "object-store")]
mod t4_caching_properties {
    use super::equivalence::{self, EquivalenceHarness, EquivalenceOptions, IoUringFallback};
    use super::*;

    use t4_models::{Op, Scenario};

    #[cfg(feature = "__fuzz")]
    struct ActiveInspector;

    #[cfg(feature = "__fuzz")]
    impl equivalence::CacheInspector for ActiveInspector {
        fn abandon_persistence(cache: &t4::T4Caching) {
            cache.abandon_persistence();
        }

        fn check_at_rest(cache: &t4::T4Caching) -> Option<Result<Vec<(Tier, ChunkId)>, String>> {
            Some(cache.check_at_rest())
        }

        async fn check_what_a_kill_keeps(
            cache: &t4::T4Caching,
            expected: &equivalence::ExpectedVersionBytes<'_>,
        ) -> Result<(), String> {
            cache.check_what_a_kill_keeps(expected).await
        }
    }

    #[cfg(not(feature = "__fuzz"))]
    type ActiveInspector = equivalence::NoopCacheInspector;

    struct T4CachingRunner;

    impl T4CachingRunner {
        fn run(scenario: &Scenario) {
            let options = EquivalenceOptions::new(IoUringFallback::MemoryOnly, true);
            let mut harness = EquivalenceHarness::<ActiveInspector>::new(scenario, options)
                .expect("MemoryOnly fallback always builds");
            block_on(harness.run(scenario.operations()));
        }
    }

    #[test]
    fn t4_caching_matches_reference_model() {
        let mut completed = 0usize;
        arbtest(|u| {
            let scenario = Scenario::arbitrary_bounded(u, 2, 16, true)?;
            T4CachingRunner::run(&scenario);
            completed += 1;
            Ok(())
        })
        .budget_ms(PropertyBudget::ms(250))
        .size_min(64)
        .size_max(1024)
        .run();
        assert!(completed > 0, "expected at least one completed scenario");
    }

    #[test]
    fn t4_caching_deterministic_seeds() {
        let mut completed = 0usize;
        let mut saw_memory_only = false;
        let mut saw_disk_requested = false;
        let mut saw_small_log = false;
        let mut saw_bounded_paths = false;
        let mut saw_write_through = false;
        let mut saw_no_write_through = false;
        let mut saw_kill = false;

        let seeds = (0u64..12)
            .map(|idx| ((0xCAFE_BAB1u64 + idx) << 32) | 0x0000_0400)
            // Seed verified to trigger online log compaction, bounded-path eviction, and disk kill.
            .chain(std::iter::once(0xCAFE_BB0F_0000_0400));

        for seed in seeds {
            // Low 32 bits of an arbtest seed encode the entropy buffer length (1024 bytes).
            arbtest(|u| {
                let scenario = Scenario::arbitrary_bounded(u, 2, 24, true)?;
                let config = scenario.config();
                saw_memory_only |= config.is_memory_only();
                saw_disk_requested |= !config.is_memory_only();
                saw_small_log |= config.max_log_bytes().is_some();
                saw_bounded_paths |= config.max_tracked_paths().is_some();
                saw_write_through |= config.write_through_limit().is_some();
                saw_no_write_through |= config.write_through_limit().is_none();
                saw_kill |= scenario
                    .operations()
                    .iter()
                    .any(|op| matches!(op, Op::Kill { .. }));
                T4CachingRunner::run(&scenario);
                completed += 1;
                Ok(())
            })
            .seed(seed)
            .run();
        }
        assert_eq!(completed, 13);
        assert!(
            saw_memory_only && saw_disk_requested,
            "deterministic T4Caching seeds must include both memory-only and disk-backed scenarios"
        );
        assert!(
            saw_small_log && saw_bounded_paths && saw_write_through && saw_no_write_through,
            "deterministic T4Caching seeds must exercise small max_log_bytes, max_tracked_paths, and write-through on/off"
        );
        assert!(
            saw_kill,
            "deterministic T4Caching seeds must exercise Op::Kill"
        );
    }
}

/// Property 4: Fixed deterministic regression tests for tricky corner cases independent of
/// random `arbtest` budgets.
mod regressions {
    use super::*;

    struct SingleObjectSource {
        content: ObjectContent,
    }

    impl SingleObjectSource {
        fn new(content: ObjectContent) -> Arc<Self> {
            Arc::new(Self { content })
        }
    }

    #[async_trait]
    impl RemoteStorage for SingleObjectSource {
        async fn get(
            &self,
            _path: &str,
            _version: Option<&str>,
            range: Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            let bytes = Bytes::from(self.content.bytes(range));
            Ok(Box::pin(stream::iter([Ok(bytes)])))
        }
    }

    struct RegressionRunner;

    impl RegressionRunner {
        fn build_remote_caches(
            source: Arc<dyn RemoteStorage>,
            memory_blocks: u64,
        ) -> Vec<(Option<tempfile::TempDir>, RemoteCache)> {
            let mut caches = Vec::with_capacity(2);
            let mem_only = RemoteCache::builder(Arc::clone(&source))
                .with_memory_capacity(memory_blocks * BLOCK_SIZE)
                .build()
                .expect("memory-only RemoteCache builds");
            caches.push((None, mem_only));

            #[cfg(unix)]
            {
                let dir = tempfile::tempdir().expect("tempdir");
                let disk_res = RemoteCache::builder(source)
                    .with_memory_capacity(memory_blocks * BLOCK_SIZE)
                    .with_disk_file(dir.path().join("reg.cache"), 4 * BLOCK_SIZE)
                    .with_direct_io(false)
                    .build();
                match disk_res {
                    Ok(cache) => caches.push((Some(dir), cache)),
                    Err(error) if IoUringPolicy::allow_fallback(&error) => {}
                    Err(error) => panic!("disk-backed RemoteCache failed: {error}"),
                }
            }
            caches
        }

        #[cfg(feature = "object-store")]
        fn build_t4_caches(
            memory_blocks: u64,
        ) -> Vec<(
            Option<tempfile::TempDir>,
            Arc<object_store::memory::InMemory>,
            t4::T4Caching,
        )> {
            use object_store::ObjectStore;
            use object_store::memory::InMemory;
            use t4::T4Caching;

            let mut caches = Vec::with_capacity(2);
            let mem_store = Arc::new(InMemory::new());
            let mem_cache = T4Caching::builder(Arc::clone(&mem_store) as Arc<dyn ObjectStore>)
                .with_memory_capacity(memory_blocks * BLOCK_SIZE)
                .with_direct_io(false)
                .build()
                .expect("memory-only T4Caching builds");
            caches.push((None, mem_store, mem_cache));

            #[cfg(unix)]
            {
                let dir = tempfile::tempdir().expect("tempdir");
                let disk_store = Arc::new(InMemory::new());
                let disk_res = T4Caching::builder(Arc::clone(&disk_store) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(memory_blocks * BLOCK_SIZE)
                    .with_disk_file(dir.path().join("reg.cache"), 4 * BLOCK_SIZE)
                    .with_log_file(dir.path().join("reg.log"))
                    .with_direct_io(false)
                    .build();
                match disk_res {
                    Ok(cache) => caches.push((Some(dir), disk_store, cache)),
                    Err(error) if IoUringPolicy::allow_fallback(&error) => {}
                    Err(error) => panic!("disk-backed T4Caching failed: {error}"),
                }
            }
            caches
        }
    }

    #[test]
    fn regression_zero_byte_object() {
        // ReadPlanOracle on 0-byte file.
        let oracle = ReadPlanOracle::new(0, 0, Vec::new());
        assert_eq!(oracle.file_blocks(), 0);
        assert!(oracle.accepts_bitmap(&[]));
        assert!(!oracle.accepts_bitmap(&[ModelPlannedGet::once(0..1)]));

        // RemoteCache (memory-only & disk-backed).
        let source = SingleObjectSource::new(ObjectContent::new(1, 0));
        for (_dir, cache) in RegressionRunner::build_remote_caches(source, 1) {
            let file = cache.open("empty", Some("v0".into()), 0);
            assert!(file.try_read_memory(0..0).is_none());
            assert!(file.try_read_memory(0..1).is_none());
            block_on(async {
                assert!(file.read(0..0, None).await.is_err());
                assert!(file.read(0..1, None).await.is_err());
            });
        }

        // T4Caching (memory-only & disk-backed) under object-store feature.
        #[cfg(feature = "object-store")]
        {
            use object_store::path::Path;
            use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt};

            let path = Path::from("zero");
            for (_dir, store, cache) in RegressionRunner::build_t4_caches(1) {
                block_on(async {
                    store.put(&path, Bytes::new().into()).await.unwrap();
                    let meta = cache.head(&path).await.unwrap();
                    assert_eq!(meta.size, 0);
                    let got = cache.get(&path).await.unwrap();
                    assert_eq!(got.range, 0..0);
                    assert!(got.bytes().await.unwrap().is_empty());

                    let suffix_zero = cache
                        .get_opts(
                            &path,
                            GetOptions {
                                range: Some(GetRange::Suffix(0)),
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                    assert_eq!(suffix_zero.range, 0..0);
                    assert!(suffix_zero.bytes().await.unwrap().is_empty());

                    assert!(cache.get_range(&path, 0..1).await.is_err());

                    let handle = cache.open_listed(meta);
                    assert!(handle.try_read_memory(0..1).is_none());
                    assert!(handle.read(0..1, None).await.is_err());
                });
            }
        }
    }

    #[test]
    fn regression_exact_1mib_block_boundaries() {
        for (id, size) in [
            (10u64, BLOCK_SIZE),
            (11, 2 * BLOCK_SIZE),
            (12, 2 * BLOCK_SIZE + 1),
        ] {
            let content = ObjectContent::new(id, size);
            let source = SingleObjectSource::new(content);
            let probe_ranges = [
                0..1,
                PAGE_SIZE - 1..PAGE_SIZE + 1,
                BLOCK_SIZE - 1..BLOCK_SIZE,
                BLOCK_SIZE - PAGE_SIZE..BLOCK_SIZE,
                BLOCK_SIZE - 1..BLOCK_SIZE + 1,
                BLOCK_SIZE..2 * BLOCK_SIZE,
                BLOCK_SIZE..3 * BLOCK_SIZE,
            ];

            for (_dir, cache) in RegressionRunner::build_remote_caches(source, 2) {
                let file = cache.open("boundary", Some("v1".into()), size);
                block_on(async {
                    for range in &probe_ranges {
                        let expected = ByteRange::Bounded(range.clone()).resolve(size);
                        let actual = file.read(range.clone(), None).await;
                        match (actual, expected) {
                            (Ok(bytes), Some(resolved)) => {
                                assert_eq!(bytes.as_ref(), &content.bytes(resolved.clone())[..]);
                                PageAlignment::assert_offset(
                                    &bytes,
                                    resolved.start,
                                    "boundary cold/warm read",
                                );
                                if let Some(mem) = file.try_read_memory(range.clone()) {
                                    assert_eq!(mem.as_ref(), &content.bytes(resolved.clone())[..]);
                                    PageAlignment::assert_offset(
                                        &mem,
                                        resolved.start,
                                        "boundary try_read_memory",
                                    );
                                }
                            }
                            (Err(_), None) => {
                                assert!(file.try_read_memory(range.clone()).is_none());
                            }
                            (actual, expected) => panic!(
                                "boundary mismatch for size={size} range={range:?}: actual={actual:?}, expected={expected:?}"
                            ),
                        }
                    }
                });
            }
        }
    }

    #[test]
    fn regression_caller_pins_exhaustion_and_interleaved_reads() {
        let size = 3 * BLOCK_SIZE + 777;
        let content = ObjectContent::new(99, size);
        let source = SingleObjectSource::new(content);

        for memory_blocks in [1u64, 2] {
            for (_dir, cache) in
                RegressionRunner::build_remote_caches(source.clone(), memory_blocks)
            {
                let file = cache.open("pins", Some("v1".into()), size);
                block_on(async {
                    let r0 = 137..(PAGE_SIZE + 513);
                    let r1 = (BLOCK_SIZE + 509)..(BLOCK_SIZE + PAGE_SIZE + 1001);
                    let r2 = (2 * BLOCK_SIZE + 19)..(2 * BLOCK_SIZE + 4096 + 77);
                    let r_cross = (BLOCK_SIZE - 257)..(2 * BLOCK_SIZE + 257);

                    // Pin block 0 across multiple returned slices to exhaust CallerPins.
                    let pin_a = file.read(r0.clone(), None).await.unwrap();
                    let pin_b = file.read(r0.clone(), None).await.unwrap();
                    let pin_c = file.try_read_memory(r0.clone());
                    assert_eq!(pin_a.as_ref(), &content.bytes(r0.clone())[..]);
                    assert_eq!(pin_b.as_ref(), &content.bytes(r0.clone())[..]);
                    PageAlignment::assert_offset(&pin_a, r0.start, "pin_a");
                    PageAlignment::assert_offset(&pin_b, r0.start, "pin_b");
                    if let Some(ref hit) = pin_c {
                        assert_eq!(hit.as_ref(), &content.bytes(r0.clone())[..]);
                        PageAlignment::assert_offset(hit, r0.start, "pin_c");
                    }

                    // Interleaved & concurrent reads while pins remain held force copy fallback
                    // and disk spillover (when disk is present).
                    let (b1, b2, bc, b0_again) = futures_util::future::join4(
                        file.read(r1.clone(), None),
                        file.read(r2.clone(), None),
                        file.read(r_cross.clone(), None),
                        file.read(r0.clone(), None),
                    )
                    .await;

                    for (got, range, label) in [
                        (b1.unwrap(), &r1, "b1"),
                        (b2.unwrap(), &r2, "b2"),
                        (bc.unwrap(), &r_cross, "bc"),
                        (b0_again.unwrap(), &r0, "b0_again"),
                    ] {
                        assert_eq!(got.as_ref(), &content.bytes(range.clone())[..], "{label}");
                        PageAlignment::assert_offset(&got, range.start, label);
                    }

                    // Verify retained pins were never overwritten or corrupted.
                    assert_eq!(pin_a.as_ref(), &content.bytes(r0.clone())[..]);
                    assert_eq!(pin_b.as_ref(), &content.bytes(r0.clone())[..]);
                    if let Some(hit) = pin_c {
                        assert_eq!(hit.as_ref(), &content.bytes(r0.clone())[..]);
                    }
                    drop((pin_a, pin_b));

                    // Post-release reads continue to work cleanly.
                    let after = file.read(r2.clone(), None).await.unwrap();
                    assert_eq!(after.as_ref(), &content.bytes(r2.clone())[..]);
                    PageAlignment::assert_offset(&after, r2.start, "after pin release");
                });
            }
        }
    }

    #[cfg(feature = "object-store")]
    #[test]
    fn regression_alternating_v1_v2_path_replacements() {
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        use t4_models::{FileName, FileSize, ReadOutcome, ReadRequest, ReferenceStore};

        for (_dir, store, cache) in RegressionRunner::build_t4_caches(2) {
            let f0 = FileName::new(0);
            let path = Path::from(f0.path_str());
            let mut model = ReferenceStore::new();
            let range = 73..(PAGE_SIZE + 901);

            block_on(async {
                // 1. Adapter write v1 -> read and pin handle_v1.
                let v1 = model.next_content(FileSize::new(BLOCK_SIZE + 4096));
                cache
                    .put(&path, Bytes::from(v1.whole_bytes()).into())
                    .await
                    .unwrap();
                model.write_through(f0, Some(v1));
                let meta_v1 = store.head(&path).await.unwrap();
                let etag_v1 = meta_v1.e_tag.clone().unwrap();
                model.bind_current_etag(f0, etag_v1.clone());

                let handle_v1 = cache.open_listed(meta_v1.clone());
                let bytes_v1 = handle_v1.read(range.clone(), None).await.unwrap();
                assert_eq!(bytes_v1.as_ref(), &v1.bytes(range.clone())[..]);
                PageAlignment::assert_offset(&bytes_v1, range.start, "handle_v1 initial");
                model.observe_refresh(f0, &etag_v1);

                // 2. External write v2 behind the cache's back.
                let v2 = model.next_content(FileSize::new(BLOCK_SIZE + 8192));
                store
                    .put(&path, Bytes::from(v2.whole_bytes()).into())
                    .await
                    .unwrap();
                model.write_behind(f0, Some(v2));
                let meta_v2 = store.head(&path).await.unwrap();
                let etag_v2 = meta_v2.e_tag.clone().unwrap();
                assert_ne!(etag_v1, etag_v2);
                model.bind_current_etag(f0, etag_v2.clone());

                // Path-based read may answer cached v1 OR v2, per ReferenceStore.
                let path_bytes = cache.get_range(&path, range.clone()).await.unwrap();
                let path_outcome = ReadOutcome::Bytes {
                    range: range.clone(),
                    bytes: path_bytes,
                };
                assert!(model.allows_path_read(
                    &ReadRequest::new(f0, ByteRange::Bounded(range.clone())),
                    &path_outcome
                ));

                // handle_v1 MUST still read v1 (cached) or fail (uncached block) — NEVER v2!
                let h1_outcome = match handle_v1.read(range.clone(), None).await {
                    Ok(bytes) => {
                        PageAlignment::assert_offset(&bytes, range.start, "handle_v1 cached");
                        ReadOutcome::Bytes {
                            range: range.clone(),
                            bytes,
                        }
                    }
                    Err(object_store::Error::Precondition { .. }) => ReadOutcome::Precondition,
                    Err(object_store::Error::NotFound { .. }) => ReadOutcome::NotFound,
                    Err(_) => ReadOutcome::Other,
                };
                assert!(model.allows_pinned_read(
                    f0,
                    &etag_v1,
                    &ByteRange::Bounded(range.clone()),
                    &h1_outcome
                ));

                // Uncached block 1 on handle_v1 must fail with Precondition or NotFound rather
                // than mix v2.
                let block1_range = BLOCK_SIZE..(BLOCK_SIZE + 256);
                let h1_uncached = handle_v1.read(block1_range.clone(), None).await;
                assert!(
                    matches!(
                        h1_uncached,
                        Err(object_store::Error::Precondition { .. }
                            | object_store::Error::NotFound { .. })
                    ),
                    "uncached block on stale pinned handle must fail with Precondition or NotFound, got {h1_uncached:?}"
                );

                // The Precondition above forgets stale v1 from KnownFiles; a path-based get now
                // witnesses v2, retiring v1 for path reads while handle_v1 stays pinned to v1.
                let refreshed_v2 = cache.get(&path).await.unwrap();
                let refreshed_etag = refreshed_v2.meta.e_tag.clone().unwrap();
                assert_eq!(refreshed_etag, etag_v2);
                assert_eq!(
                    refreshed_v2.bytes().await.unwrap().as_ref(),
                    &v2.whole_bytes()[..]
                );
                model.observe_refresh(f0, &refreshed_etag);
                assert!(!model.allows_path_read(
                    &ReadRequest::new(f0, ByteRange::Bounded(range.clone())),
                    &ReadOutcome::of(Some(v1), &ByteRange::Bounded(range.clone())),
                ));
                assert!(model.allows_pinned_read(
                    f0,
                    &etag_v1,
                    &ByteRange::Bounded(range.clone()),
                    &ReadOutcome::of(Some(v1), &ByteRange::Bounded(range.clone())),
                ));

                // 3. Adapter write v3 invalidates KnownFiles immediately: path reads must see v3.
                let v3 = model.next_content(FileSize::new(BLOCK_SIZE + 2048));
                cache
                    .put(&path, Bytes::from(v3.whole_bytes()).into())
                    .await
                    .unwrap();
                model.write_through(f0, Some(v3));
                let meta_v3 = store.head(&path).await.unwrap();
                let etag_v3 = meta_v3.e_tag.clone().unwrap();
                model.bind_current_etag(f0, etag_v3.clone());

                let got_v3 = cache.get_range(&path, range.clone()).await.unwrap();
                assert_eq!(got_v3.as_ref(), &v3.bytes(range.clone())[..]);
                PageAlignment::assert_offset(&got_v3, range.start, "adapter write v3");

                // open_listed with meta_v3 opens v3 and reads aligned bytes from memory.
                let handle_v3 = cache.open_listed(meta_v3);
                assert_eq!(handle_v3.meta().e_tag.as_deref(), Some(etag_v3.as_str()));
                if let Some(mem_v3) = handle_v3.try_read_memory(range.clone()) {
                    assert_eq!(mem_v3.as_ref(), &v3.bytes(range.clone())[..]);
                    PageAlignment::assert_offset(&mem_v3, range.start, "handle_v3 mem hit");
                }

                // 4. Adapter delete invalidates KnownFiles immediately: path reads must fail.
                cache.delete(&path).await.unwrap();
                model.write_through(f0, None);
                assert!(matches!(
                    cache.get(&path).await,
                    Err(object_store::Error::NotFound { .. })
                ));
                assert!(matches!(
                    cache.head(&path).await,
                    Err(object_store::Error::NotFound { .. })
                ));

                // handle_v3 was locally retired by `cache.delete`: stale hits are forbidden and
                // reads must fail with NotFound / Precondition.
                assert!(
                    handle_v3.try_read_memory(range.clone()).is_none(),
                    "locally retired handle_v3 must not hit try_read_memory after delete"
                );
                let h3_outcome = match handle_v3.read(range.clone(), None).await {
                    Ok(bytes) => ReadOutcome::Bytes {
                        range: range.clone(),
                        bytes,
                    },
                    Err(object_store::Error::NotFound { .. }) => ReadOutcome::NotFound,
                    Err(object_store::Error::Precondition { .. }) => ReadOutcome::Precondition,
                    Err(_) => ReadOutcome::Other,
                };
                assert!(model.allows_pinned_read(
                    f0,
                    &etag_v3,
                    &ByteRange::Bounded(range),
                    &h3_outcome
                ));
            });
        }
    }

    #[cfg(feature = "object-store")]
    #[test]
    fn regression_repeated_copy_invalidates_prior_etag() {
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        use t4_models::{FileName, FileSize, ReadOutcome, ReferenceStore};

        for (_dir, store, cache) in RegressionRunner::build_t4_caches(2) {
            let src = FileName::new(0);
            let dst = FileName::new(1);
            let path_src = Path::from(src.path_str());
            let path_dst = Path::from(dst.path_str());
            let mut model = ReferenceStore::new();
            let block0 = 91..(PAGE_SIZE + 511);
            let block1 = BLOCK_SIZE..(BLOCK_SIZE + 512);

            block_on(async {
                let content = model.next_content(FileSize::new(BLOCK_SIZE + 4096));
                cache
                    .put(&path_src, Bytes::from(content.whole_bytes()).into())
                    .await
                    .unwrap();
                model.write_through(src, Some(content));
                let src_etag = store.head(&path_src).await.unwrap().e_tag.unwrap();
                model.bind_current_etag(src, src_etag);

                // First copy(src, dst): populate block 0 on dst under its first ETag.
                cache.copy(&path_src, &path_dst).await.unwrap();
                assert!(model.apply_copy(src, dst, true));
                let etag_b1 = store.head(&path_dst).await.unwrap().e_tag.unwrap();
                model.bind_current_etag(dst, etag_b1.clone());
                assert!(model.allows_opened_etag(dst, &etag_b1));

                let handle_b1 = cache.open(&path_dst).await.unwrap();
                assert_eq!(handle_b1.meta().e_tag.as_deref(), Some(etag_b1.as_str()));
                let b0 = handle_b1.read(block0.clone(), None).await.unwrap();
                assert_eq!(b0.as_ref(), &content.bytes(block0.clone())[..]);
                PageAlignment::assert_offset(&b0, block0.start, "copy #1 block 0");

                // Second copy(src, dst): same ObjectContent, fresh ETag invalidating `etag_b1`.
                cache.copy(&path_src, &path_dst).await.unwrap();
                assert!(model.apply_copy(src, dst, true));
                let etag_b2 = store.head(&path_dst).await.unwrap().e_tag.unwrap();
                assert_ne!(etag_b1, etag_b2);
                model.bind_current_etag(dst, etag_b2.clone());

                assert!(
                    !model.allows_opened_etag(dst, &etag_b1),
                    "second copy must invalidate prior ETag even when ObjectContent is unchanged"
                );
                assert!(model.allows_opened_etag(dst, &etag_b2));

                // Opening dst now must yield `etag_b2` (never stale `etag_b1`).
                let handle_b2 = cache.open(&path_dst).await.unwrap();
                let opened_etag = handle_b2.meta().e_tag.as_deref().unwrap();
                assert_eq!(opened_etag, etag_b2.as_str());
                assert!(model.allows_opened_etag(dst, opened_etag));

                // Already-pinned `handle_b1` fails on uncached block 1 (Precondition), which the
                // model permits only because `etag_b1` is no longer current.
                let b1_stale = handle_b1.read(block1.clone(), None).await;
                assert!(
                    matches!(
                        b1_stale,
                        Err(object_store::Error::Precondition { .. }
                            | object_store::Error::NotFound { .. })
                    ),
                    "uncached read on handle pinned to invalidated copy ETag must fail with Precondition or NotFound, got {b1_stale:?}"
                );
                assert!(model.allows_pinned_read(
                    dst,
                    &etag_b1,
                    &ByteRange::Bounded(block1.clone()),
                    &ReadOutcome::precondition(),
                ));

                // Previously cached block 0 on `handle_b1` was locally retired by the second
                // adapter `copy`, so it must reject stale hits and fail with Precondition.
                assert!(
                    handle_b1.try_read_memory(block0.clone()).is_none(),
                    "locally retired handle_b1 must not hit try_read_memory after second copy"
                );
                let b0_stale_outcome = match handle_b1.read(block0.clone(), None).await {
                    Ok(bytes) => ReadOutcome::Bytes {
                        range: block0.clone(),
                        bytes,
                    },
                    Err(object_store::Error::Precondition { .. }) => ReadOutcome::Precondition,
                    Err(object_store::Error::NotFound { .. }) => ReadOutcome::NotFound,
                    Err(_) => ReadOutcome::Other,
                };
                assert!(model.allows_pinned_read(
                    dst,
                    &etag_b1,
                    &ByteRange::Bounded(block0.clone()),
                    &b0_stale_outcome,
                ));

                // Fresh `handle_b2` must succeed on both block 0 and block 1.
                for range in [block0, block1] {
                    let bytes = handle_b2.read(range.clone(), None).await.unwrap();
                    PageAlignment::assert_offset(&bytes, range.start, "copy #2 read");
                    let outcome = ReadOutcome::Bytes {
                        range: range.clone(),
                        bytes,
                    };
                    assert!(model.allows_pinned_read(
                        dst,
                        &etag_b2,
                        &ByteRange::Bounded(range.clone()),
                        &outcome,
                    ));
                    assert!(!model.allows_pinned_read(
                        dst,
                        &etag_b2,
                        &ByteRange::Bounded(range),
                        &ReadOutcome::precondition(),
                    ));
                }
            });
        }
    }
}
