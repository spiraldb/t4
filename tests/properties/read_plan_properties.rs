#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::collections::HashMap;
use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroU8;
use std::ops::Range;
use std::pin::Pin;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use arbtest::arbtest;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::stream;
use pollster::block_on;
use t4::__internal::policy::Admit;
use t4::__internal::policy::BlockKey;
use t4::__internal::policy::BlockRead;
use t4::__internal::policy::BlockSource;
use t4::__internal::policy::BlockWrite;
use t4::__internal::policy::ChunkId;
use t4::__internal::policy::DiskHit;
use t4::__internal::policy::FetchRuns;
use t4::__internal::policy::Io;
use t4::__internal::policy::IoEvent;
use t4::__internal::policy::IoPhase;
use t4::__internal::policy::LocatedRead;
use t4::__internal::policy::MemoryVictim;
use t4::__internal::policy::PlacementPolicy;
use t4::__internal::policy::PlannedGet;
use t4::__internal::policy::ReadPlan;
use t4::__internal::policy::ReadPolicy;
use t4::__internal::policy::Tier;
use t4::__internal::policy::VictimAction;
use t4::ReadIntent;
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4_models::BLOCK_SIZE;
use t4_models::ModelBlockSource;
use t4_models::ModelPlannedGet;
use t4_models::ObjectContent;
use t4_models::PAGE_SIZE;
use t4_models::PageAlignment;
use t4_models::ReadPlanOracle;
use t4_models::TestGate;

use super::PropertyBudget;

pub(super) struct GateableSource {
    objects: Mutex<HashMap<String, ObjectContent>>,
    gate: TestGate,
    gated_path: Mutex<Option<String>>,
}

impl GateableSource {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            objects: Mutex::new(HashMap::new()),
            gate: TestGate::default(),
            gated_path: Mutex::new(None),
        })
    }

    pub(super) fn register(&self, path: String, content: ObjectContent) {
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

#[test]
fn direct_reads_preserve_page_offsets_through_the_last_byte_of_a_max_size_file() {
    let source = GateableSource::new();
    let content = ObjectContent::new(42, u64::MAX);
    source.register("large".into(), content);
    let cache = RemoteCache::builder(source)
        .with_memory_capacity(4 * BLOCK_SIZE)
        .build()
        .unwrap();
    let file = cache.open("large", t4::ObjectVersion::Immutable, content.size());
    for length in [1, PAGE_SIZE - 1, PAGE_SIZE, PAGE_SIZE + 1] {
        let range = u64::MAX - length..u64::MAX;
        let bytes = block_on(file.read(range.clone(), None)).unwrap();
        PageAlignment::assert_offset(&bytes, range.start, "direct read");
        assert_eq!(bytes, content.bytes(range));
    }
}

#[derive(Default)]
struct PlacementState {
    admits: HashMap<(Vec<u8>, u32), Admit>,
    memory_fifo: VecDeque<ChunkId>,
    disk_fifo: VecDeque<ChunkId>,
    disk_admits: usize,
}

pub(super) struct ControlledPlacement {
    state: Mutex<PlacementState>,
    disk_admitted: Condvar,
}

impl ControlledPlacement {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(PlacementState::default()),
            disk_admitted: Condvar::new(),
        })
    }

    pub(super) fn configure_admits(&self, path: &[u8], plan: &[(u32, Admit)]) {
        let mut state = self.state.lock().unwrap();
        state.admits.clear();
        for &(block, admit) in plan {
            state.admits.insert((path.to_vec(), block), admit);
        }
    }

    fn configured_admit(&self, path: &[u8], block: BlockKey) -> Option<Admit> {
        self.state
            .lock()
            .unwrap()
            .admits
            .get(&(path.to_vec(), block.index()))
            .copied()
    }

    pub(super) fn disk_admits(&self) -> usize {
        self.state.lock().unwrap().disk_admits
    }

    pub(super) fn wait_disk_admits(&self, target: usize) {
        let (state, _) = self
            .disk_admitted
            .wait_timeout_while(
                self.state.lock().unwrap(),
                Duration::from_secs(5),
                |state| state.disk_admits < target,
            )
            .unwrap();
        assert!(
            state.disk_admits >= target,
            "timed out waiting for disk admission"
        );
    }
}

pub(super) struct PlacementAdapter {
    inner: Arc<ControlledPlacement>,
}

impl PlacementAdapter {
    pub(super) fn new(inner: Arc<ControlledPlacement>) -> Self {
        Self { inner }
    }
}

impl PlacementPolicy for PlacementAdapter {
    fn on_memory_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) {}
    fn on_disk_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
        DiskHit::Stay
    }
    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.inner
            .configured_admit(read.path(), read.block())
            .unwrap_or(Admit::Discard)
    }
    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        self.inner
            .configured_admit(write.path(), write.block())
            .unwrap_or(Admit::Memory)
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
    use std::os::unix::fs::MetadataExt;

    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;

    for compact in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("fifo.log");
        let store = Arc::new(InMemory::new());
        let placement = ControlledPlacement::new();
        let build = |cap| {
            let inner = Arc::clone(&placement);
            t4::T4Caching::builder(Arc::<InMemory>::clone(&store))
                .with_memory_capacity(BLOCK_SIZE)
                .with_disk_file(dir.path().join("fifo.cache"), 4 * BLOCK_SIZE)
                .with_log_file(&log)
                .with_max_tracked_paths(cap)
                .with_max_log_bytes(if compact { 512 } else { 1 << 20 })
                .with_placement_policy(move |_| PlacementAdapter::new(inner))
                .with_direct_io(false)
                .build()
        };
        let cache = build(1).unwrap();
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
        let oracle = ReadPlanOracle::new(self.file_size, self.first_block, self.sources.clone());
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
                    // A retry can widen across blocks that the first round reserved for bypass.
                    ReadPlan::new(vec![PlannedGet::once(0..read.file_blocks())])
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

#[derive(Default)]
struct ProbeOptions {
    bypassed: Vec<u32>,
    cancel: Vec<u32>,
}

impl ProbeOptions {
    fn carved(&self, gets: &[ModelPlannedGet], targets: &[u32]) -> Vec<ModelPlannedGet> {
        let mut result = Vec::new();
        for get in gets {
            let blocks: Vec<_> = get.blocks().collect();
            for part in blocks.split(|b| self.bypassed.contains(b)) {
                let Some((&first, &last)) = part.first().zip(part.last()) else {
                    continue;
                };
                let range = first..last + 1;
                if range == get.blocks() || part.iter().any(|b| targets.contains(b)) {
                    result.push(ModelPlannedGet::new(range, get.race()));
                }
            }
        }
        result
    }
}

struct ReadPlanHarness {
    #[cfg(unix)]
    _dir: tempfile::TempDir,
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

        let builder = RemoteCache::builder(Arc::<GateableSource>::clone(&source))
            .with_memory_capacity(16 * BLOCK_SIZE)
            .with_placement_policy({
                let placement = Arc::clone(&placement);
                move |_sizes| PlacementAdapter::new(placement)
            })
            .with_read_policy(ReadsAdapter {
                inner: Arc::clone(&reads),
            });
        #[cfg(unix)]
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        let builder = builder
            .with_disk_file(dir.path().join("read_plan.cache"), 16 * BLOCK_SIZE)
            .with_direct_io(false);
        let cache = builder.build().unwrap();
        Self {
            #[cfg(unix)]
            _dir: dir,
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
        self.run_probe(oracle, candidate, probe_range, ProbeOptions::default())
    }

    fn run_probe(
        &mut self,
        oracle: ReadPlanOracle,
        candidate: &[ModelPlannedGet],
        probe_range: Range<u64>,
        options: ProbeOptions,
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
            if options.bypassed.contains(&block) {
                admits.push((block, Admit::Bypass));
                continue;
            }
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

        let file = self.cache.open(path.clone(), "v1", file_size);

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

            let plan = ReadPlan::new(
                candidate
                    .iter()
                    .map(|model| PlannedGet::new(model.blocks(), model.race()))
                    .collect(),
            );
            self.reads.set_probe(Some(plan));
            let mut probe = pin!(file.read(probe_range.clone(), None));

            let actual_bytes = if holders.is_empty() {
                probe.await.expect("probe read must succeed")
            } else {
                let mut cx = Context::from_waker(Waker::noop());
                let first_poll = probe.as_mut().poll(&mut cx);
                let holders = holders
                    .into_iter()
                    .zip(in_flight_blocks)
                    .filter_map(|(holder, (block, _))| {
                        (!options.cancel.contains(&block)).then_some(holder)
                    })
                    .collect::<Vec<_>>();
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
            let targets: Vec<_> = oracle
                .sources()
                .iter()
                .enumerate()
                .filter_map(|(i, source)| {
                    matches!(
                        source,
                        ModelBlockSource::Remote | ModelBlockSource::InFlight { .. }
                    )
                    .then_some(first_block + i as u32)
                })
                .collect();
            assert_eq!(observed.is_none(), targets.is_empty());
            let fallback = if let Some(observed) = observed {
                assert_eq!(observed.file_size, oracle.file_size());
                assert_eq!(observed.first_block, oracle.first_block());
                assert_eq!(observed.sources, oracle.sources());
                observed.fallback_gets
            } else {
                Vec::new()
            };
            let accepted = oracle.accepts_bitmap(candidate);
            let chosen = if accepted && !targets.is_empty() {
                candidate
            } else {
                &fallback
            };
            let mut gets = options.carved(chosen, &targets);
            let retry: Vec<_> = options
                .cancel
                .iter()
                .copied()
                .filter(|b| !chosen.iter().any(|g| g.blocks().contains(b)))
                .collect();
            if !retry.is_empty() {
                gets.extend(
                    options.carved(&[ModelPlannedGet::once(0..oracle.file_blocks())], &retry),
                );
            }
            let fallback_ios = ControlledReads::expected_io_events(&oracle, &fallback);
            let mut expected_ios = ControlledReads::expected_io_events(&oracle, &gets);
            for run in options.bypassed.chunk_by(|a, b| *a + 1 == *b) {
                let start = oracle.block_bytes(run[0]).start.max(probe_range.start);
                let end = oracle
                    .block_bytes(*run.last().unwrap())
                    .end
                    .min(probe_range.end);
                expected_ios.push((start..end, 0));
                for &block in run {
                    let at = oracle.block_bytes(block).start;
                    assert!(file.try_read_memory(at..at + 1).is_none());
                }
            }
            actual_ios.sort_by_key(|(range, racer)| (range.start, range.end, *racer));
            expected_ios.sort_by_key(|(range, racer)| (range.start, range.end, *racer));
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
    let empty = harness.cache.open("rp-empty", "v0", 0);
    assert!(block_on(empty.read(0..1, None)).is_err());
    assert!(empty.try_read_memory(0..1).is_none());

    // Explicit matrix proving distinguishable accepted plans (where dispatched Io::Get
    // events strictly differ from FetchRuns fallback) and every rejection category.
    let file_size = 5 * BLOCK_SIZE + PAGE_SIZE;
    let probe = (BLOCK_SIZE + 17)..(4 * BLOCK_SIZE + 123);
    let middle_hit = if cfg!(unix) {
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
    const INTENTS: [Option<ReadIntent>; 5] = [
        None,
        Some(ReadIntent::Latency),
        Some(ReadIntent::Throughput),
        Some(ReadIntent::Warm),
        Some(ReadIntent::Bypass),
    ];

    let source = GateableSource::new();
    let placement = ControlledPlacement::new();
    let reads = ControlledReads::new();
    let cache = RemoteCache::builder(Arc::<GateableSource>::clone(&source))
        .with_memory_capacity(16 * BLOCK_SIZE)
        .with_placement_policy({
            let placement = Arc::clone(&placement);
            move |_sizes| PlacementAdapter::new(placement)
        })
        .with_read_policy(ReadsAdapter {
            inner: Arc::clone(&reads),
        })
        .build()
        .expect("memory-only RemoteCache builds");

    // A single replay seed can hit only memory. Always probe one cold block first.
    {
        let path = "fr-cold.bin";
        source.register(path.to_owned(), ObjectContent::new(0, BLOCK_SIZE));
        placement.configure_admits(path.as_bytes(), &[(0, Admit::Discard)]);
        reads.set_probe(None);
        let file = cache.open(path.to_owned(), "v1", BLOCK_SIZE);
        block_on(file.read(0..1, None)).unwrap();
        let (observed, _) = reads.take_probe_result();
        observed
            .expect("a cold read must invoke the planner")
            .assert_fetch_runs_valid(&[], &[0]);
        source.unregister(path);
    }

    let mut case_id = 0u64;
    let mut inspected = 0usize;

    arbtest(|u| {
        case_id += 1;
        let total_blocks = u.int_in_range(1u32..=10)?;
        let file_size =
            u64::from(total_blocks - 1) * BLOCK_SIZE + u.int_in_range(1u64..=BLOCK_SIZE)?;
        let start = u.int_in_range(0u64..=file_size - 1)?;
        let requested_end = match u.choose_index(4)? {
            0 => u64::MAX,
            1 => file_size + 1,
            _ => u.int_in_range(start + 1..=file_size)?,
        };
        let end = requested_end.min(file_size);
        let invalid_start = *u.choose(&[file_size, file_size + 1, u64::MAX])?;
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
        let file = cache.open(path.clone(), "v1", file_size);

        block_on(async {
            let invalid = invalid_start..u64::MAX;
            assert!(matches!(
                file.read(invalid.clone(), intent)
                    .await
                    .unwrap_err()
                    .downcast_ref::<t4::Error>(),
                Some(t4::Error::RangeOutOfBounds)
            ));
            assert!(file.try_read_memory(invalid).is_none());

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
            let mut probe = pin!(file.read(start..requested_end, intent));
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
        std::env::var_os("ARBTEST_SEED").is_some() || inspected > 0,
        "expected unseeded arbtest sweep to exercise FetchRuns::default().plan(&located)"
    );
}

#[test]
fn arbtest_custom_policy_bypass_carving_and_retry_oracle() {
    use ModelBlockSource::Disk;
    use ModelBlockSource::InFlight;
    use ModelBlockSource::Memory;
    use ModelBlockSource::Remote;
    let mut harness = ReadPlanHarness::new();
    // Guarantee a retry across both a bypass and a warm fragment even with a short budget.
    harness.run_probe(
        ReadPlanOracle::new(
            6 * BLOCK_SIZE,
            1,
            vec![Memory, Memory, Remote, InFlight { requests: 2 }],
        ),
        &[ModelPlannedGet::once(3..4)],
        BLOCK_SIZE + 17..5 * BLOCK_SIZE - 1,
        ProbeOptions {
            bypassed: vec![2],
            cancel: vec![4],
        },
    );
    arbtest(|u| {
        let total = u.int_in_range(1u32..=10)?;
        let first = u.int_in_range(0..=total - 1)?;
        let last = u.int_in_range(first..=total - 1)?;
        let size = u64::from(total - 1) * BLOCK_SIZE + u.int_in_range(1..=BLOCK_SIZE)?;
        let start = u.int_in_range(
            u64::from(first) * BLOCK_SIZE..=((u64::from(first) + 1) * BLOCK_SIZE).min(size) - 1,
        )?;
        let end = u.int_in_range(
            (u64::from(last) * BLOCK_SIZE).max(start) + 1
                ..=((u64::from(last) + 1) * BLOCK_SIZE).min(size),
        )?;
        let mut options = ProbeOptions::default();
        let mut sources = Vec::new();
        for block in first..=last {
            sources.push(match u.choose_index(5)? {
                0 => Memory,
                1 if cfg!(unix) => Disk,
                2 => {
                    options.bypassed.push(block);
                    Memory
                }
                3 => {
                    if u.arbitrary()? {
                        options.cancel.push(block);
                    }
                    InFlight {
                        requests: u.int_in_range(1..=3)?,
                    }
                }
                _ => Remote,
            });
        }
        let oracle = ReadPlanOracle::new(size, first, sources);
        let mut candidate = oracle.arbitrary_candidate_plan(u)?;
        if u.choose_index(3)? == 0 {
            candidate = vec![ModelPlannedGet::new(0..total, NonZeroU8::new(4).unwrap())];
        } else {
            for i in 0..candidate.len() {
                let race = NonZeroU8::new(u.int_in_range(1..=4)?).unwrap();
                candidate[i] = ModelPlannedGet::new(candidate[i].blocks(), race);
                candidate.swap(i, u.int_in_range(0..=i)?);
            }
        }
        harness.run_probe(oracle, &candidate, start..end, options);
        Ok(())
    })
    .size_min(64)
    .budget_ms(PropertyBudget::ms(180))
    .run();
}
