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
use t4::RemoteByteStream;
use t4::RemoteCache;
#[cfg(any(unix, feature = "simulation"))]
use t4::RemoteFile;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4::policy::Admit;
use t4::policy::BlockKey;
use t4::policy::BlockRead;
use t4::policy::BlockSource;
use t4::policy::ChunkId;
use t4::policy::DiskHit;
use t4::policy::FetchRuns;
use t4::policy::Io;
use t4::policy::IoEvent;
use t4::policy::IoPhase;
use t4::policy::LocatedRead;
use t4::policy::MemoryVictim;
use t4::policy::PlacementPolicy;
use t4::policy::PlannedGet;
use t4::policy::ReadIntent;
use t4::policy::ReadPlan;
use t4::policy::ReadPolicy;
use t4::policy::Tier;
use t4::policy::VictimAction;
use t4_models::BLOCK_SIZE;
use t4_models::ModelBlockSource;
use t4_models::ModelPlannedGet;
use t4_models::ObjectContent;
use t4_models::PAGE_SIZE;
use t4_models::PageAlignment;
use t4_models::ReadPlanOracle;
use t4_models::TestGate;

use super::PropertyBudget;

struct GateableSource {
    objects: Mutex<HashMap<String, ObjectContent>>,
    gate: TestGate,
    gated_path: Mutex<Option<String>>,
}

impl GateableSource {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            objects: Mutex::new(HashMap::new()),
            gate: TestGate::default(),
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

    fn configured_admit(&self, path: &[u8], block: BlockKey) -> Option<Admit> {
        self.state
            .lock()
            .unwrap()
            .admits
            .get(&(path.to_vec(), block.index()))
            .copied()
    }

    fn disk_admits(&self) -> usize {
        self.state.lock().unwrap().disk_admits
    }

    fn wait_disk_admits(&self, target: usize) {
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
            .configured_admit(read.path(), read.block())
            .unwrap_or(Admit::Discard)
    }
    fn on_write(&self, write: &t4::policy::BlockWrite<'_>) -> Admit {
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
                .with_placement_policy(move |_| PlacementAdapter { inner })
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
                move |_sizes| PlacementAdapter { inner: placement }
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
    let empty = harness.cache.open("rp-empty", Some("v0".into()), 0);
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
    const INTENTS: [Option<ReadIntent>; 4] = [
        None,
        Some(ReadIntent::Latency),
        Some(ReadIntent::Throughput),
        Some(ReadIntent::Warm),
    ];

    let source = GateableSource::new();
    let placement = ControlledPlacement::new();
    let reads = ControlledReads::new();
    let cache = RemoteCache::builder(Arc::<GateableSource>::clone(&source))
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

    // A single replay seed can hit only memory. Always probe one cold block first.
    {
        let path = "fr-cold.bin";
        source.register(path.to_owned(), ObjectContent::new(0, BLOCK_SIZE));
        placement.configure_admits(path.as_bytes(), &[(0, Admit::Discard)]);
        reads.set_probe(None);
        let file = cache.open(path.to_owned(), Some("v1".into()), BLOCK_SIZE);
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
    // One bit per racer for Started, Answered, Failed, and Cancelled.
    panics: [u8; 4],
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
            Io::DiskRead { drive, bytes } => (IoLeg::Disk(*drive, *bytes), 0),
        };
        let mask = match phase {
            IoPhase::Started => self.panics[0],
            IoPhase::Answered { .. } => self.panics[1],
            IoPhase::Failed { .. } => self.panics[2],
            IoPhase::Cancelled { .. } => self.panics[3],
            IoPhase::Finished { .. } | IoPhase::Landed { .. } => 0,
        };
        let panic = mask & bit != 0;
        if panic && !matches!(phase, IoPhase::Cancelled { .. }) {
            self.propagated = Some(phase);
        }
        // A panic in Started prevents construction of the report.
        if !panic || phase != IoPhase::Started {
            self.events.push((leg, phase));
        }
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
                    IoPhase::Finished { .. } => counts[0] += 1,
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

    fn scripted(panics: [u8; 4]) -> Arc<Mutex<Self>> {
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
    fn race(replies: &[Reply], late: bool, panics: [u8; 4]) {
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
            .with_placement_policy(move |_| PlacementAdapter { inner: placement })
            .with_sleep(|_| Box::pin(std::future::ready(())))
            .with_read_policy(LifecyclePolicy::new(&log, racers as u8, late))
            .build()
            .unwrap();
        let file = cache.open("race", Some("v1".into()), content.size());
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
        let written = block_on(cache.admit_committed(
            "race",
            Some("v2".into()),
            [Bytes::from(next.whole_bytes())],
        ));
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
        (Answer, [8, 0, 0, 255]),
        (Answer, [0, 1, 0, 255]),
        (Fail, [0, 0, 1, 255]),
        (Answer, [0, 0, 0, 255]),
    ] {
        RaceSource::race(&[reply, Stall, Stall, Stall], false, panics);
    }
    RaceSource::race(&[Fail], false, [0; 4]);
    RaceSource::race(&[StallBody, Answer], true, [0, 0, 0, 1]);
    RaceSource::race(&[Stall, Stall, Fail], true, [0, 0, 4, 3]);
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
        let panics = if u.arbitrary()? {
            u.arbitrary()?
        } else {
            [0, 0, 0, u.arbitrary()?]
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
            .with_queue_depth(depth)
            .with_direct_io(false)
            .with_read_policy(LifecyclePolicy::new(&log, racers, false))
            .with_placement_policy({
                let inner = Arc::clone(&placement);
                move |_| PlacementAdapter { inner }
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
        block_on(self.cache.admit_committed(
            path,
            Some("v1".into()),
            [Bytes::from(content.whole_bytes())],
        ))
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
        block_on(self.cache.shutdown()).unwrap();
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
        self.cache.check_at_rest().unwrap();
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
            trial.cache.check_at_rest().unwrap();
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
