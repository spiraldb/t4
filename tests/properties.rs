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
use t4::{PAGE_SIZE_U64, RemoteByteStream, RemoteCache, RemoteFile, RemoteResult, RemoteStorage};
use t4_models::{
    BLOCK_SIZE, ByteRange, ByteScript, FileSize, ModelBlockSource, ModelPlannedGet, ObjectContent,
    PAGE_SIZE, ReadPlanOracle,
};

struct AlignmentCheck;

impl AlignmentCheck {
    /// Verifies `t4`'s 4 KiB page-offset pointer invariant on every non-empty read slice.
    fn assert_page_offset(bytes: &Bytes, file_offset: u64, context: &str) {
        if bytes.is_empty() {
            return;
        }
        assert_eq!(
            bytes.as_ptr() as u64 % PAGE_SIZE_U64,
            file_offset % PAGE_SIZE_U64,
            "{context}: pointer {:p} (mod 4 KiB = {}) disagrees with file offset {file_offset} (mod 4 KiB = {})",
            bytes.as_ptr(),
            bytes.as_ptr() as u64 % PAGE_SIZE_U64,
            file_offset % PAGE_SIZE_U64,
        );
    }

    #[cfg(unix)]
    fn is_io_uring_disallowed(error: &t4::Error) -> bool {
        matches!(
            error,
            t4::Error::Io(io_err)
                if matches!(io_err.raw_os_error(), Some(libc::EPERM | libc::ENOSYS))
        )
    }
}

#[derive(Clone, Copy, Debug)]
enum SpillMode {
    Never,
    WhenDiskAvailable,
    Scripted,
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

/// Property 3: `LocatedRead::accepts` exercised through a custom `ReadPolicy` on `RemoteCache`
/// agrees with `t4_models::ReadPlanOracle::accepts_bitmap` across arbitrary file sizes,
/// `BlockSource` vectors (`Memory`, `Disk`, `Remote`, `InFlight`), and candidate `ReadPlan`s.
mod read_plan_properties {
    use super::*;

    struct AsyncGate {
        state: Mutex<GateState>,
    }

    struct GateState {
        open: bool,
        wakers: Vec<Waker>,
    }

    impl AsyncGate {
        fn new() -> Self {
            Self {
                state: Mutex::new(GateState {
                    open: true,
                    wakers: Vec::new(),
                }),
            }
        }

        fn close(&self) {
            let mut state = self.state.lock().unwrap();
            state.open = false;
            state.wakers.clear();
        }

        fn open(&self) {
            let wakers = {
                let mut state = self.state.lock().unwrap();
                state.open = true;
                std::mem::take(&mut state.wakers)
            };
            for waker in wakers {
                waker.wake();
            }
        }

        fn wait(self: &Arc<Self>) -> GateWait {
            GateWait {
                gate: Arc::clone(self),
            }
        }
    }

    struct GateWait {
        gate: Arc<AsyncGate>,
    }

    impl Future for GateWait {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let mut state = self.gate.state.lock().unwrap();
            if state.open {
                Poll::Ready(())
            } else {
                state.wakers.push(cx.waker().clone());
                Poll::Pending
            }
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
            let should_wait = self.gated_path.lock().unwrap().as_deref() == Some(path);
            if should_wait {
                self.gate.wait().await;
            }
            let content = *self
                .objects
                .lock()
                .unwrap()
                .get(path)
                .ok_or_else(|| format!("missing test object {path}"))?;
            let bytes = Bytes::from(content.bytes(range));
            Ok(Box::pin(stream::iter([Ok(bytes)])))
        }
    }

    struct ControlledPlacementState {
        admits: HashMap<(Vec<u8>, u32), Admit>,
        memory_fifo: VecDeque<ChunkId>,
        disk_fifo: VecDeque<ChunkId>,
        disk_admits: usize,
    }

    struct ControlledPlacement {
        state: Mutex<ControlledPlacementState>,
        disk_admitted: Condvar,
    }

    impl ControlledPlacement {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Mutex::new(ControlledPlacementState {
                    admits: HashMap::new(),
                    memory_fifo: VecDeque::new(),
                    disk_fifo: VecDeque::new(),
                    disk_admits: 0,
                }),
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
            let state = self.inner.state.lock().unwrap();
            state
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
            (0..take)
                .filter_map(|_| state.memory_fifo.pop_front())
                .map(|chunk| MemoryVictim::new(chunk, VictimAction::Drop))
                .collect()
        }

        fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
            let mut state = self.inner.state.lock().unwrap();
            let take = count.min(state.disk_fifo.len());
            (0..take)
                .filter_map(|_| state.disk_fifo.pop_front())
                .collect()
        }
    }

    struct ObservedLocatedRead {
        file_size: u64,
        first_block: u32,
        sources: Vec<ModelBlockSource>,
        fallback_gets: Vec<ModelPlannedGet>,
    }

    enum ReadPhase {
        Setup {
            race: NonZeroU8,
        },
        Probe {
            candidate: ReadPlan,
            observed: Option<ObservedLocatedRead>,
        },
    }

    struct ControlledReadsState {
        phase: ReadPhase,
        recording: bool,
        started_gets: Vec<(Range<u64>, u8)>,
    }

    struct ControlledReads {
        state: Mutex<ControlledReadsState>,
    }

    impl ControlledReads {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Mutex::new(ControlledReadsState {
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

        fn set_probe(&self, candidate: ReadPlan) {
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
                    let gets = read
                        .remote_runs()
                        .map(|run| PlannedGet::new(run, race))
                        .collect();
                    ReadPlan::new(gets)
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
                        *observed = Some(ObservedLocatedRead {
                            file_size: read.file_size(),
                            first_block: blocks.start,
                            sources,
                            fallback_gets,
                        });
                        candidate.clone()
                    } else {
                        FetchRuns::default().plan(read)
                    }
                }
            }
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            if event.phase() != IoPhase::Started {
                return;
            }
            if let Io::Get { bytes, racer, .. } = event.io() {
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

    /// Drives `ReadPolicy::plan` on a real `RemoteCache` and verifies acceptance against
    /// `ReadPlanOracle::accepts_bitmap`.
    ///
    /// `LocatedRead::accepts` is `pub(in crate::cache)`, so integration tests verify acceptance
    /// via the `Io::Get` events `t4` actually dispatches and ensure deterministic tests cover both
    /// rejections and accepted plans whose `Io::Get` events differ from the default `FetchRuns`
    /// fallback.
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
                    Err(error) if AlignmentCheck::is_io_uring_disallowed(&error) => {}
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

        fn run_case(&mut self, u: &mut Unstructured<'_>) -> arbitrary::Result<PlanCheckOutcome> {
            // Generate 0-byte, exact-block, short-final-block, and multi-block file sizes (0..=5 blocks).
            let file_size = if u.ratio(1u8, 12u8)? {
                0
            } else {
                let whole = u.int_in_range(0u64..=4)?;
                let tail = match u.int_in_range(0u8..=3)? {
                    0 if whole > 0 => 0,
                    1 => u.int_in_range(1..=PAGE_SIZE)?,
                    2 => BLOCK_SIZE - u.int_in_range(1..=PAGE_SIZE)?,
                    _ => u.int_in_range(1..=BLOCK_SIZE - 1)?,
                };
                whole * BLOCK_SIZE + tail
            };

            if file_size == 0 {
                self.next_case_id += 1;
                let path = format!("rp-{}", self.next_case_id);
                let oracle = ReadPlanOracle::new(0, 0, Vec::new());
                let candidate = oracle.arbitrary_candidate_plan(u)?;
                let accepted = oracle.accepts_bitmap(&candidate);
                assert_eq!(accepted, candidate.is_empty());
                let file = self.cache.open(path, Some("v0".into()), 0);
                assert!(block_on(file.read(0..1, None)).is_err());
                assert!(file.try_read_memory(0..1).is_none());
                return Ok(PlanCheckOutcome {
                    accepted,
                    distinguishable_from_fallback: false,
                });
            }

            let total_blocks = u32::try_from(file_size.div_ceil(BLOCK_SIZE)).unwrap();
            let first_block = u.int_in_range(0..=total_blocks - 1)?;
            let last_block = u.int_in_range(first_block + 1..=total_blocks)?;
            let window_len = (last_block - first_block) as usize;

            let mut desired_sources = Vec::with_capacity(window_len);
            for _ in 0..window_len {
                let source = match u.int_in_range(0u8..=3)? {
                    0 => ModelBlockSource::Memory,
                    1 if self.has_disk => ModelBlockSource::Disk,
                    2 => ModelBlockSource::InFlight {
                        requests: u32::from(u.int_in_range(1u8..=3)?),
                    },
                    _ => ModelBlockSource::Remote,
                };
                desired_sources.push(source);
            }
            // Guarantee at least one Remote or InFlight block so `ReadPolicy::plan` is invoked.
            if desired_sources
                .iter()
                .all(|src| matches!(src, ModelBlockSource::Memory | ModelBlockSource::Disk))
            {
                let replace = u.choose_index(desired_sources.len())?;
                desired_sources[replace] = ModelBlockSource::Remote;
            }

            let oracle = ReadPlanOracle::new(file_size, first_block, desired_sources.clone());
            let candidate = oracle.arbitrary_candidate_plan(u)?;

            let probe_start = u64::from(first_block) * BLOCK_SIZE
                + u.int_in_range(
                    0..=(oracle.block_bytes(first_block).end
                        - oracle.block_bytes(first_block).start
                        - 1)
                    .min(PAGE_SIZE),
                )?;
            let last_bytes = oracle.block_bytes(last_block - 1);
            let last_len = last_bytes.end - last_bytes.start;
            let probe_end = last_bytes.start + u.int_in_range(1..=last_len.min(PAGE_SIZE))?;
            let probe_range = if probe_start < probe_end {
                probe_start..probe_end
            } else {
                oracle.block_bytes(first_block).start..last_bytes.end
            };

            Ok(self.run_explicit_plan(oracle, &candidate, probe_range))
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
                    ModelBlockSource::Remote => {
                        admits.push((block, Admit::Discard));
                    }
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
                        let poll = fut.as_mut().poll(&mut cx);
                        assert!(
                            poll.is_pending(),
                            "gated holder for block {block} should stay in flight"
                        );
                        holders.push(fut);
                    }
                }

                self.reads.set_probe(ControlledReads::to_t4_plan(candidate));
                let mut probe = pin!(file.read(probe_range.clone(), None));

                let actual_bytes = if holders.is_empty() {
                    probe.await.expect("probe read must succeed")
                } else {
                    let mut cx = Context::from_waker(Waker::noop());
                    let first_poll = probe.as_mut().poll(&mut cx);
                    self.source.release_gate();
                    let probe_result = match first_poll {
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
                    };
                    probe_result.expect("probe read must succeed")
                };

                assert_eq!(
                    actual_bytes.as_ref(),
                    &content.bytes(probe_range.clone())[..],
                    "probe read returned wrong bytes"
                );
                AlignmentCheck::assert_page_offset(&actual_bytes, probe_range.start, "probe read");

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
    fn read_plan_acceptance_matches_bitmap_oracle() {
        let mut harness = ReadPlanHarness::new();
        arbtest(|u| {
            let _ = harness.run_case(u)?;
            Ok(())
        })
        .budget_ms(250)
        .size_min(32)
        .size_max(512)
        .run();
    }

    #[test]
    fn read_plan_acceptance_deterministic_seeds() {
        let mut harness = ReadPlanHarness::new();
        let mut completed = 0usize;
        for seed in [
            // Low 32 bits of an arbtest seed encode the entropy buffer length (512 bytes).
            0x0102_0304_0000_0200u64,
            0xDEAD_BEEF_0000_0200u64,
            0xA5A5_5A5A_0000_0200u64,
        ] {
            arbtest(|u| {
                let _ = harness.run_case(u)?;
                completed += 1;
                Ok(())
            })
            .seed(seed)
            .run();
        }
        assert_eq!(completed, 3);

        // Explicit matrix proving both distinguishable accepted plans (where dispatched Io::Get
        // events strictly differ from FetchRuns fallback) and every rejection category.
        let file_size = 4 * BLOCK_SIZE + PAGE_SIZE;
        let probe = (BLOCK_SIZE + 17)..(3 * BLOCK_SIZE + 123);
        let base_sources = vec![
            ModelBlockSource::Remote,
            ModelBlockSource::Memory,
            ModelBlockSource::Remote,
        ];
        let race = |n| NonZeroU8::new(n).unwrap();

        let accepted_cases: &[(&str, Vec<ModelPlannedGet>)] = &[
            ("merged over memory hit", vec![ModelPlannedGet::once(1..4)]),
            (
                "widened to outer blocks",
                vec![ModelPlannedGet::once(0..2), ModelPlannedGet::once(3..5)],
            ),
            (
                "raced remote runs",
                vec![
                    ModelPlannedGet::new(1..2, race(2)),
                    ModelPlannedGet::new(3..4, race(2)),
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
                vec![ModelPlannedGet::once(1..3), ModelPlannedGet::once(2..4)],
            ),
            (
                "out-of-bounds GET",
                vec![ModelPlannedGet::once(1..2), ModelPlannedGet::once(3..6)],
            ),
            (
                "empty GET",
                vec![
                    ModelPlannedGet::once(1..2),
                    ModelPlannedGet::once(2..2),
                    ModelPlannedGet::once(3..4),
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
            ModelBlockSource::Remote,
        ];
        let raced_ok = harness.run_explicit_plan(
            ReadPlanOracle::new(file_size, 1, in_flight_sources.clone()),
            &[ModelPlannedGet::new(1..4, race(3))],
            probe.clone(),
        );
        assert!(raced_ok.accepted && raced_ok.distinguishable_from_fallback);

        let raced_too_few = harness.run_explicit_plan(
            ReadPlanOracle::new(file_size, 1, in_flight_sources),
            &[ModelPlannedGet::new(1..4, race(2))],
            probe,
        );
        assert!(!raced_too_few.accepted);
    }
}

/// Property 2: `RemoteCache` (runs even under `--no-default-features`) matches `t4-models` across
/// versioned (`Some(etag)`) and immutable (`None`) handles, memory-only and disk-backed tiers,
/// small memory pools forcing `CallerPins` copy fallback and disk spillover, and 4 KiB alignment.
mod remote_cache_properties {
    use super::*;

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
        ReleasePins,
    }

    #[derive(Clone, Debug)]
    struct RemoteScenario {
        memory_blocks: u64,
        #[cfg(unix)]
        disk_blocks: Option<u64>,
        policy: RemotePolicyMode,
        handles: Vec<RemoteHandleSpec>,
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
            // distinct keys never collide.
            let templates: [(&str, Option<&str>); 4] = [
                ("alpha", None),
                ("alpha", Some("v1")),
                ("alpha", Some("v2")),
                ("beta", None),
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

            let op_count = u.int_in_range(4usize..=16)?;
            let mut ops = Vec::with_capacity(op_count);
            for _ in 0..op_count {
                let op = match u.choose_index(8)? {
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
                ops,
            })
        }
    }

    struct VersionedRemoteSource {
        entries: HashMap<(String, Option<String>), ObjectContent>,
        chunk_script: ByteScript,
    }

    impl VersionedRemoteSource {
        fn new(handles: &[RemoteHandleSpec], script: Vec<u8>) -> Arc<Self> {
            let entries = handles
                .iter()
                .map(|spec| ((spec.path.clone(), spec.version.clone()), spec.content))
                .collect();
            Arc::new(Self {
                entries,
                chunk_script: ByteScript::new(script),
            })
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
                        pieces.push(Ok(rest));
                    }
                    break;
                }
                let cut = (rest.len() / remaining).max(1);
                pieces.push(Ok(rest.split_to(cut)));
            }
            Ok(Box::pin(stream::iter(pieces)))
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
            AlignmentCheck::assert_page_offset(
                &self.bytes,
                self.range.start,
                "retained caller-pinned slice",
            );
        }
    }

    struct RemoteHarness;

    impl RemoteHarness {
        fn build_cache(
            scenario: &RemoteScenario,
            source: Arc<dyn RemoteStorage>,
        ) -> (Option<tempfile::TempDir>, RemoteCache) {
            let make_builder = || {
                let mut builder = RemoteCache::builder(Arc::clone(&source))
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
            };

            #[cfg(unix)]
            if let Some(disk_blocks) = scenario.disk_blocks {
                let dir = tempfile::tempdir().expect("tempdir");
                match make_builder()
                    .with_disk_file(dir.path().join("remote.cache"), disk_blocks * BLOCK_SIZE)
                    .build()
                {
                    Ok(cache) => return (Some(dir), cache),
                    Err(error) if AlignmentCheck::is_io_uring_disallowed(&error) => {}
                    Err(error) => panic!("building RemoteCache failed: {error}"),
                }
            }

            let cache = make_builder()
                .build()
                .expect("memory-only RemoteCache builds");
            (None, cache)
        }

        fn run(scenario: &RemoteScenario) {
            let chunk_script = match &scenario.policy {
                RemotePolicyMode::Clock => vec![1, 2, 3],
                RemotePolicyMode::SpilloverScripted { script, .. } => script.clone(),
            };
            let source = VersionedRemoteSource::new(&scenario.handles, chunk_script);
            let (_dir, cache) = Self::build_cache(scenario, source);

            let files: Vec<(RemoteFile, ObjectContent)> = scenario
                .handles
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
                            match (actual, expected) {
                                (Ok(bytes), Some(resolved)) => {
                                    assert_eq!(
                                        bytes.as_ref(),
                                        &content.bytes(resolved.clone())[..],
                                        "RemoteFile::read mismatch on {range:?}"
                                    );
                                    AlignmentCheck::assert_page_offset(
                                        &bytes,
                                        resolved.start,
                                        "RemoteFile::read",
                                    );
                                    if *retain_pin && retained.len() < 4 {
                                        retained.push(HeldSlice {
                                            bytes,
                                            content: *content,
                                            range: resolved,
                                        });
                                    }
                                }
                                (Err(_), None) => {}
                                (actual, expected) => panic!(
                                    "RemoteFile::read outcome mismatch on {range:?} (size={}): actual={actual:?}, expected={expected:?}",
                                    content.size()
                                ),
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
                                AlignmentCheck::assert_page_offset(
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
                                match (actual, expected) {
                                    (Ok(bytes), Some(resolved)) => {
                                        assert_eq!(
                                            bytes.as_ref(),
                                            &content.bytes(resolved.clone())[..]
                                        );
                                        AlignmentCheck::assert_page_offset(
                                            &bytes,
                                            resolved.start,
                                            "RemoteFile concurrent read",
                                        );
                                    }
                                    (Err(_), None) => {}
                                    (actual, expected) => panic!(
                                        "concurrent read mismatch: actual={actual:?}, expected={expected:?}"
                                    ),
                                }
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
            });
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
        .budget_ms(250)
        .size_min(128)
        .size_max(1024)
        .run();
        assert!(completed > 0, "expected at least one completed scenario");
    }

    #[test]
    fn remote_cache_deterministic_seeds() {
        let mut completed = 0usize;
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
        ] {
            arbtest(|u| {
                let scenario: RemoteScenario = u.arbitrary()?;
                #[cfg(unix)]
                if scenario.requests_disk() {
                    saw_disk_backed = true;
                } else {
                    saw_memory_only = true;
                }
                RemoteHarness::run(&scenario);
                completed += 1;
                Ok(())
            })
            .seed(seed)
            .run();
        }
        assert_eq!(completed, 4);
        #[cfg(unix)]
        assert!(
            saw_memory_only && saw_disk_backed,
            "deterministic RemoteCache seeds must exercise both memory-only and disk-backed modes"
        );
    }
}

/// Property 1: `T4Caching` (disk-backed AND memory-only) matches `t4_models::ReferenceStore`
/// across `put`, `delete`, external writes, `get`, `get_range`, `open_listed`, `FileHandle::read`,
/// `FileHandle::try_read_memory`, and 4 KiB page-offset pointer alignment.
#[cfg(feature = "object-store")]
mod t4_caching_properties {
    use super::*;

    use futures_util::stream::TryStreamExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutPayload};
    use t4::{FileHandle, T4Caching, T4CachingBuilder};
    use t4_models::{
        FileName, Op, PolicyChoice, ReadOutcome, ReadRequest, ReadsChoice, ReferenceStore,
        Scenario, TierConfig,
    };

    struct StoreAdapter;

    impl StoreAdapter {
        fn path(file: FileName) -> Path {
            Path::from(file.path_str())
        }

        fn payload(content: ObjectContent) -> PutPayload {
            PutPayload::from(Bytes::from(content.whole_bytes()))
        }

        fn get_range(range: &ByteRange) -> Option<GetRange> {
            match range {
                ByteRange::Full => None,
                ByteRange::Bounded(bounds) => Some(GetRange::Bounded(bounds.clone())),
                ByteRange::Offset(offset) => Some(GetRange::Offset(*offset)),
                ByteRange::Suffix(suffix) => Some(GetRange::Suffix(*suffix)),
            }
        }

        /// Executes `request` through `get`, `get_range`, or `get_opts`, retaining zero-copy
        /// `Bytes` directly inside [`ReadOutcome`] so caller pins stay live across verification.
        async fn read(request: &ReadRequest, store: &T4Caching) -> ReadOutcome<Bytes> {
            let path = Self::path(request.file());
            match request.range() {
                ByteRange::Full => {
                    let Ok(got) = store.get(&path).await else {
                        return ReadOutcome::Failed;
                    };
                    let range = got.range.clone();
                    match got.bytes().await {
                        Ok(bytes) => ReadOutcome::Bytes { range, bytes },
                        Err(_) => ReadOutcome::Failed,
                    }
                }
                ByteRange::Bounded(bounds) => match store.get_range(&path, bounds.clone()).await {
                    Ok(bytes) => {
                        let resolved = bounds.start..bounds.start + bytes.len() as u64;
                        ReadOutcome::Bytes {
                            range: resolved,
                            bytes,
                        }
                    }
                    Err(_) => ReadOutcome::Failed,
                },
                other => {
                    let options = GetOptions {
                        range: Self::get_range(other),
                        ..GetOptions::default()
                    };
                    let Ok(got) = store.get_opts(&path, options).await else {
                        return ReadOutcome::Failed;
                    };
                    let range = got.range.clone();
                    match got.bytes().await {
                        Ok(bytes) => ReadOutcome::Bytes { range, bytes },
                        Err(_) => ReadOutcome::Failed,
                    }
                }
            }
        }
    }

    struct ScriptedReads {
        script: ByteScript,
    }

    impl ReadPolicy for ScriptedReads {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            let blocks = read.blocks();
            let starts = blocks.len() as u32 + 2;
            let gets = (0..self.script.next_byte() % 4)
                .map(|_| {
                    let start = blocks.start.saturating_sub(1)
                        + u32::from(self.script.next_byte()) % starts;
                    let end = start + u32::from(self.script.next_byte()) % 4;
                    let race = NonZeroU8::new(self.script.next_byte() % 3 + 1).expect("1..=3");
                    PlannedGet::new(start..end, race)
                })
                .collect();
            ReadPlan::new(gets)
        }

        fn on_io(&self, _event: &IoEvent<'_>) {}
    }

    struct PinnedHandle {
        file: FileName,
        e_tag: String,
        handle: FileHandle,
    }

    struct T4CachingHarness {
        #[cfg(unix)]
        dir: Option<tempfile::TempDir>,
        config: TierConfig,
        write_through_limit: u64,
        store: Arc<InMemory>,
        cache: Option<T4Caching>,
        model: ReferenceStore,
        pinned: Vec<PinnedHandle>,
    }

    impl T4CachingHarness {
        fn arbitrary_write_through_limit(u: &mut Unstructured<'_>) -> arbitrary::Result<u64> {
            match u.int_in_range(0u8..=3)? {
                0 => Ok(0),
                1 => Ok(PAGE_SIZE),
                2 => Ok(BLOCK_SIZE),
                _ => Ok(T4CachingBuilder::DEFAULT_WRITE_THROUGH_LIMIT),
            }
        }

        fn new(scenario: &Scenario, write_through_limit: u64) -> Self {
            let mut harness = Self {
                #[cfg(unix)]
                dir: (!scenario.config().is_memory_only())
                    .then(|| tempfile::tempdir().expect("tempdir")),
                config: scenario.config().clone(),
                write_through_limit,
                store: Arc::new(InMemory::new()),
                cache: None,
                model: ReferenceStore::new(),
                pinned: Vec::new(),
            };
            match harness.build() {
                Ok(()) => harness,
                #[cfg(unix)]
                Err(error) if AlignmentCheck::is_io_uring_disallowed(&error) => {
                    harness.dir = None;
                    harness
                        .build()
                        .expect("memory-only T4Caching fallback must build");
                    harness
                }
                Err(error) => panic!("building T4Caching failed: {error}"),
            }
        }

        fn build(&mut self) -> t4::Result<()> {
            let config = &self.config;
            let mut builder = T4Caching::builder(Arc::clone(&self.store) as Arc<dyn ObjectStore>)
                .with_memory_capacity(config.memory_blocks() * BLOCK_SIZE)
                .with_queue_depth(config.queue_depth())
                .with_direct_io(false);
            if self.write_through_limit > 0 {
                builder = builder.with_write_through_limit(self.write_through_limit);
            }

            #[cfg(unix)]
            if let Some(dir) = &self.dir {
                for &file in config.disk_files().indices() {
                    let path = dir.path().join(format!("cache{file}"));
                    builder =
                        builder.with_disk_file(path, (config.disk_blocks() + file) * BLOCK_SIZE);
                }
                builder = builder.with_log_file(
                    dir.path()
                        .join(format!("cache{}.log", config.disk_files().primary())),
                );
            }

            if let ReadsChoice::Scripted(script) = config.reads() {
                builder = builder.with_read_policy(ScriptedReads {
                    script: ByteScript::new(script.clone()),
                });
            }
            if let PolicyChoice::Scripted(script) = config.policy() {
                let script = script.clone();
                builder = builder.with_placement_policy(move |sizes| {
                    ScriptedPlacement::new(sizes, script, SpillMode::Scripted)
                });
            }
            self.cache = Some(builder.build()?);
            Ok(())
        }

        fn cache(&self) -> &T4Caching {
            self.cache.as_ref().expect("cache is live outside restart")
        }

        async fn run(&mut self, operations: &[Op]) {
            for (step, operation) in operations.iter().enumerate() {
                self.apply(operation).await;
                self.learn_versions().await;
                self.exercise_pinned_handles(step, operation).await;
            }
        }

        async fn learn_versions(&mut self) {
            let current_files: Vec<FileName> = self
                .model
                .files()
                .filter_map(|(file, state)| state.current().map(|_| file))
                .collect();
            for file in current_files {
                let meta = self.store.head(&StoreAdapter::path(file)).await.unwrap();
                let e_tag = meta.e_tag.expect("InMemory assigns ETags");
                self.model.bind_current_etag(file, e_tag);
            }
        }

        async fn apply(&mut self, operation: &Op) {
            match *operation {
                Op::Put { file, size } => {
                    let content = self.model.next_content(size);
                    self.cache()
                        .put(&StoreAdapter::path(file), StoreAdapter::payload(content))
                        .await
                        .unwrap();
                    self.model.write_through(file, Some(content));
                }
                Op::PutMultipart { file, size } => {
                    let content = self.model.next_content(size);
                    let bytes = Bytes::from(content.whole_bytes());
                    let half = bytes.len() / 2;
                    let mut upload = self
                        .cache()
                        .put_multipart(&StoreAdapter::path(file))
                        .await
                        .unwrap();
                    upload.put_part(bytes.slice(..half).into()).await.unwrap();
                    upload.put_part(bytes.slice(half..).into()).await.unwrap();
                    upload.complete().await.unwrap();
                    self.model.write_through(file, Some(content));
                }
                Op::PutBehind { file, size } => {
                    let content = self.model.next_content(size);
                    self.store
                        .put(&StoreAdapter::path(file), StoreAdapter::payload(content))
                        .await
                        .unwrap();
                    self.model.write_behind(file, Some(content));
                }
                Op::Delete { file } => {
                    self.cache()
                        .delete(&StoreAdapter::path(file))
                        .await
                        .unwrap();
                    self.model.write_through(file, None);
                }
                Op::DeleteBehind { file } => {
                    self.store.delete(&StoreAdapter::path(file)).await.unwrap();
                    self.model.write_behind(file, None);
                }
                Op::Copy { from, to } => {
                    let copied = self
                        .cache()
                        .copy(&StoreAdapter::path(from), &StoreAdapter::path(to))
                        .await;
                    assert!(
                        self.model.apply_copy(from, to, copied.is_ok()),
                        "{copied:?}"
                    );
                }
                Op::Rename { from, to } => {
                    let renamed = self
                        .cache()
                        .rename(&StoreAdapter::path(from), &StoreAdapter::path(to))
                        .await;
                    assert!(
                        self.model.apply_rename(from, to, renamed.is_ok()),
                        "{renamed:?}"
                    );
                }
                Op::Head { file } => {
                    let size = self
                        .cache()
                        .head(&StoreAdapter::path(file))
                        .await
                        .ok()
                        .map(|meta| meta.size);
                    assert!(
                        self.model.allows_head_size(file, size),
                        "{file:?}: head returned {size:?}, model {:?}",
                        self.model.file(file)
                    );
                }
                Op::Get(ref request) => {
                    let outcome = StoreAdapter::read(request, self.cache()).await;
                    self.check_path_read(request, &outcome);
                }
                Op::GetAtOnce(ref requests) => {
                    let results =
                        join_all(requests.iter().map(|r| StoreAdapter::read(r, self.cache())))
                            .await;
                    for (request, outcome) in requests.iter().zip(&results) {
                        self.check_path_read(request, outcome);
                    }
                }
                Op::GiveUp { ref read, polls } => {
                    let mut fut = pin!(StoreAdapter::read(read, self.cache()));
                    let mut cx = Context::from_waker(Waker::noop());
                    for _ in 0..polls {
                        if let Poll::Ready(outcome) = fut.as_mut().poll(&mut cx) {
                            self.check_path_read(read, &outcome);
                            break;
                        }
                    }
                }
                Op::Restart { ref on } | Op::Kill { ref on } => {
                    // Drop handles before dropping the cache so disk file locks release cleanly.
                    self.pinned.clear();
                    self.cache = None;
                    if let Some(on) = on {
                        self.config.set_disk_files(on.clone());
                    }
                    self.build().unwrap();
                    self.model.restart();
                }
            }
        }

        fn check_path_read(&self, request: &ReadRequest, outcome: &ReadOutcome<Bytes>) {
            assert!(
                self.model.allows_path_read(request, outcome),
                "{request:?} answered {outcome:?}; model: {:?}",
                self.model.file(request.file())
            );
            // When no external write left a stale ETag in KnownFiles, `T4Caching::get*` never
            // falls back to `InMemory::get_opts`, so returned bytes must be 4 KiB offset-aligned.
            if self.model.file(request.file()).stale().is_empty()
                && let ReadOutcome::Bytes { range, bytes } = outcome
            {
                AlignmentCheck::assert_page_offset(bytes, range.start, "T4Caching path read");
            }
        }

        /// Opens handles via `T4Caching::open` and `T4Caching::open_listed` and exercises
        /// `FileHandle::read` and `FileHandle::try_read_memory` on both newly opened and
        /// previously retained handles.
        async fn exercise_pinned_handles(&mut self, step: usize, operation: &Op) {
            // Periodically open files through `T4Caching::open` (consulting `KnownFiles`) and
            // `open_listed` to exercise ETag tracking and pinned handles across writes/deletes.
            if step.is_multiple_of(3) {
                for index in 0..FileName::COUNT {
                    let file = FileName::new(index);
                    match self.cache().open(&StoreAdapter::path(file)).await {
                        Ok(handle) => {
                            let e_tag = handle.meta().e_tag.clone().expect("object has ETag");
                            assert!(
                                self.model.allows_opened_etag(file, &e_tag),
                                "open returned disallowed ETag {e_tag} for {file:?}; model={:?}",
                                self.model.file(file)
                            );
                        }
                        Err(_) => {
                            assert!(
                                self.model.file(file).current().is_none(),
                                "open failed for existing {file:?}; model={:?}",
                                self.model.file(file)
                            );
                        }
                    }
                }

                let listed: Vec<_> = self.store.list(None).try_collect().await.unwrap();
                for meta in listed {
                    if let Some(file) = Self::file_from_path(&meta.location) {
                        let handle = self.cache().open_listed(meta);
                        let e_tag = handle.meta().e_tag.clone().expect("listed object has ETag");
                        assert!(
                            self.model.allows_opened_etag(file, &e_tag),
                            "open_listed returned unexpected ETag {e_tag} for {file:?}"
                        );
                        if self.pinned.len() >= 4 {
                            self.pinned.remove(0);
                        }
                        self.pinned.push(PinnedHandle {
                            file,
                            e_tag,
                            handle,
                        });
                    }
                }
            }

            let probe_range = match operation {
                Op::Get(req) => match req.range() {
                    ByteRange::Bounded(r) => r.clone(),
                    ByteRange::Offset(start) => *start..start.saturating_add(PAGE_SIZE + 17),
                    ByteRange::Full | ByteRange::Suffix(_) => 13..(PAGE_SIZE + 513),
                },
                _ => ((step as u64 * 37) % PAGE_SIZE)..(((step as u64 * 37) % PAGE_SIZE) + 1024),
            };

            for pinned in &self.pinned {
                let mem_hit = pinned.handle.try_read_memory(probe_range.clone());
                assert!(
                    self.model.allows_pinned_memory_hit(
                        pinned.file,
                        &pinned.e_tag,
                        probe_range.clone(),
                        mem_hit.as_deref(),
                    ),
                    "try_read_memory returned invalid bytes for pinned ({:?}, {})",
                    pinned.file,
                    pinned.e_tag
                );
                if let Some(ref bytes) = mem_hit {
                    AlignmentCheck::assert_page_offset(
                        bytes,
                        probe_range.start,
                        "FileHandle::try_read_memory",
                    );
                }

                let outcome = match pinned.handle.read(probe_range.clone(), None).await {
                    Ok(bytes) => {
                        let resolved = probe_range.start..probe_range.start + bytes.len() as u64;
                        ReadOutcome::Bytes {
                            range: resolved,
                            bytes,
                        }
                    }
                    Err(_) => ReadOutcome::Failed,
                };
                assert!(
                    self.model.allows_pinned_read(
                        pinned.file,
                        &pinned.e_tag,
                        &ByteRange::Bounded(probe_range.clone()),
                        &outcome,
                    ),
                    "FileHandle::read violated version pinning for ({:?}, {}) on {probe_range:?}: {outcome:?}",
                    pinned.file,
                    pinned.e_tag
                );
                if let ReadOutcome::Bytes { bytes, .. } = &outcome {
                    AlignmentCheck::assert_page_offset(
                        bytes,
                        probe_range.start,
                        "FileHandle::read",
                    );
                }
            }
        }

        fn file_from_path(path: &Path) -> Option<FileName> {
            let suffix = path.as_ref().strip_prefix("file-")?;
            let index: usize = suffix.parse().ok()?;
            (index < FileName::COUNT).then(|| FileName::new(index))
        }
    }

    #[test]
    fn t4_caching_matches_reference_model() {
        let mut completed = 0usize;
        arbtest(|u| {
            let scenario = Scenario::arbitrary_bounded(u, 2, 12, true)?;
            let write_through_limit = T4CachingHarness::arbitrary_write_through_limit(u)?;
            let mut harness = T4CachingHarness::new(&scenario, write_through_limit);
            block_on(harness.run(scenario.operations()));
            completed += 1;
            Ok(())
        })
        .budget_ms(250)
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
        for seed in [
            // Low 32 bits of an arbtest seed encode the entropy buffer length (512 bytes).
            0xCAFE_BAB1_0000_0200u64,
            0xCAFE_BAB2_0000_0200u64,
            0xCAFE_BAB3_0000_0200u64,
            0xCAFE_BAB4_0000_0200u64,
        ] {
            for limit in [0, PAGE_SIZE, T4CachingBuilder::DEFAULT_WRITE_THROUGH_LIMIT] {
                arbtest(|u| {
                    let scenario = Scenario::arbitrary_bounded(u, 2, 12, true)?;
                    if scenario.config().is_memory_only() {
                        saw_memory_only = true;
                    } else {
                        saw_disk_requested = true;
                    }
                    let mut harness = T4CachingHarness::new(&scenario, limit);
                    block_on(harness.run(scenario.operations()));
                    completed += 1;
                    Ok(())
                })
                .seed(seed)
                .run();
            }
        }
        assert_eq!(completed, 12);
        assert!(
            saw_memory_only && saw_disk_requested,
            "deterministic T4Caching seeds must include both memory-only and disk-backed scenarios"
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
                    Err(error) if AlignmentCheck::is_io_uring_disallowed(&error) => {}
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
                    Err(error) if AlignmentCheck::is_io_uring_disallowed(&error) => {}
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
                                AlignmentCheck::assert_page_offset(
                                    &bytes,
                                    resolved.start,
                                    "boundary cold/warm read",
                                );
                                if let Some(mem) = file.try_read_memory(range.clone()) {
                                    assert_eq!(mem.as_ref(), &content.bytes(resolved.clone())[..]);
                                    AlignmentCheck::assert_page_offset(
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
                    AlignmentCheck::assert_page_offset(&pin_a, r0.start, "pin_a");
                    AlignmentCheck::assert_page_offset(&pin_b, r0.start, "pin_b");
                    if let Some(ref hit) = pin_c {
                        assert_eq!(hit.as_ref(), &content.bytes(r0.clone())[..]);
                        AlignmentCheck::assert_page_offset(hit, r0.start, "pin_c");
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
                        AlignmentCheck::assert_page_offset(&got, range.start, label);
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
                    AlignmentCheck::assert_page_offset(&after, r2.start, "after pin release");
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
                AlignmentCheck::assert_page_offset(&bytes_v1, range.start, "handle_v1 initial");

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
                        AlignmentCheck::assert_page_offset(&bytes, range.start, "handle_v1 cached");
                        ReadOutcome::Bytes {
                            range: range.clone(),
                            bytes,
                        }
                    }
                    Err(_) => ReadOutcome::Failed,
                };
                assert!(model.allows_pinned_read(
                    f0,
                    &etag_v1,
                    &ByteRange::Bounded(range.clone()),
                    &h1_outcome
                ));

                // Uncached block 1 on handle_v1 must fail with Precondition rather than mix v2.
                let block1_range = BLOCK_SIZE..(BLOCK_SIZE + 256);
                let h1_uncached = handle_v1.read(block1_range.clone(), None).await;
                assert!(
                    h1_uncached.is_err(),
                    "uncached block on stale pinned handle must fail, not return v2"
                );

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
                AlignmentCheck::assert_page_offset(&got_v3, range.start, "adapter write v3");

                // open_listed with meta_v3 opens v3 and reads aligned bytes from memory.
                let handle_v3 = cache.open_listed(meta_v3);
                assert_eq!(handle_v3.meta().e_tag.as_deref(), Some(etag_v3.as_str()));
                if let Some(mem_v3) = handle_v3.try_read_memory(range.clone()) {
                    assert_eq!(mem_v3.as_ref(), &v3.bytes(range.clone())[..]);
                    AlignmentCheck::assert_page_offset(&mem_v3, range.start, "handle_v3 mem hit");
                }

                // 4. Adapter delete invalidates KnownFiles immediately: path reads must fail.
                cache.delete(&path).await.unwrap();
                model.write_through(f0, None);
                assert!(cache.get(&path).await.is_err());
                assert!(cache.head(&path).await.is_err());

                // handle_v3 may still serve cached block 0 or fail, never corrupt bytes.
                let h3_outcome = match handle_v3.read(range.clone(), None).await {
                    Ok(bytes) => {
                        AlignmentCheck::assert_page_offset(
                            &bytes,
                            range.start,
                            "handle_v3 after delete",
                        );
                        ReadOutcome::Bytes {
                            range: range.clone(),
                            bytes,
                        }
                    }
                    Err(_) => ReadOutcome::Failed,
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
                AlignmentCheck::assert_page_offset(&b0, block0.start, "copy #1 block 0");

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
                    b1_stale.is_err(),
                    "uncached read on handle pinned to invalidated copy ETag must fail"
                );
                assert!(model.allows_pinned_read(
                    dst,
                    &etag_b1,
                    &ByteRange::Bounded(block1.clone()),
                    &ReadOutcome::failed(),
                ));

                // Cached block 0 on `handle_b1` may still return `content` bytes or fail.
                let b0_stale_outcome = match handle_b1.read(block0.clone(), None).await {
                    Ok(bytes) => {
                        AlignmentCheck::assert_page_offset(&bytes, block0.start, "stale copy b0");
                        ReadOutcome::Bytes {
                            range: block0.clone(),
                            bytes,
                        }
                    }
                    Err(_) => ReadOutcome::Failed,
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
                    AlignmentCheck::assert_page_offset(&bytes, range.start, "copy #2 read");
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
                        &ReadOutcome::failed(),
                    ));
                }
            });
        }
    }
}
