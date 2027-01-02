use futures_util::future::join;

use super::*;
#[cfg(feature = "shuttle")]
use crate::cache::cache_stores::TestTransport;
use crate::cache::t4_caching::known_files::KnownFiles;

impl VersionCatalog {
    const WORKLOAD_PATHS: usize = Self::NUM_PATHS + 1;

    fn with_stripe_collision() -> Arc<Self> {
        let mut paths: Vec<Path> = (0..Self::NUM_PATHS)
            .map(|idx| Path::from(format!("chaos/file-{idx}.bin")))
            .collect();
        let stripe = KnownFiles::stripe_of(&paths[0]);
        let collision = (0..)
            .map(|n| Path::from(format!("chaos/collision-{n}")))
            .find(|path| KnownFiles::stripe_of(path) == stripe)
            .unwrap();
        paths.push(collision);
        debug_assert_eq!(paths.len(), Self::WORKLOAD_PATHS);
        Self::build_with_paths(paths)
    }
}

#[derive(Debug)]
struct WorkloadStore(Arc<ChaosObjectStore>);

impl fmt::Display for WorkloadStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

// The proxy's native multipart path bypasses its history. Commit through its PUT path
// so the backing lock covers both the write and its oracle record.
#[derive(Debug)]
struct WorkloadUpload {
    store: Arc<ChaosObjectStore>,
    path: Path,
    options: PutOptions,
    parts: Vec<Bytes>,
}

#[async_trait]
impl MultipartUpload for WorkloadUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.parts.extend(data);
        Box::pin(async {
            ChaosYield::polls(1).await;
            Ok(())
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        ChaosYield::polls(1).await;
        let data = PutPayload::from_iter(std::mem::take(&mut self.parts));
        self.store
            .put_opts(&self.path, data, self.options.clone())
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.parts.clear();
        Ok(())
    }
}

#[async_trait]
impl ObjectStore for WorkloadStore {
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(WorkloadUpload {
            store: Arc::clone(&self.0),
            path: path.clone(),
            options: opts.attributes.into(),
            parts: Vec::new(),
        }))
    }

    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.0.put_opts(path, payload, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        self.0.get_opts(path, opts).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.0.delete_stream(paths)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, opts).await
    }
}

/// Resolves chaos workload seeds from `T4_CHAOS_WORKLOAD_SEEDS` (comma-separated decimal/`0x` hex
/// seeds or `<start>+<count>` range), deriving deterministic per-iteration seeds under Shuttle so
/// `T4_SHUTTLE_REPLAY` reproduces the exact workload on both PR and nightly runs.
struct ChaosSeedConfig;

impl ChaosSeedConfig {
    #[cfg(not(feature = "shuttle"))]
    const DEFAULT_SEED: u64 = 0xC4A0_5000;
    const SEEDS_ENV: &'static str = "T4_CHAOS_WORKLOAD_SEEDS";

    fn explicit_seeds() -> Option<Vec<u64>> {
        let raw = std::env::var(Self::SEEDS_ENV).ok()?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        let seeds: Vec<u64> = if let Some((start_str, count_str)) = trimmed.split_once('+') {
            let start = Self::parse_u64(start_str, &raw);
            let count = count_str.trim().parse::<u64>().unwrap_or_else(|_| {
                panic!(
                    "{}={raw}: expected integer count after '+'",
                    Self::SEEDS_ENV
                )
            });
            assert!(count > 0, "{} count must be > 0", Self::SEEDS_ENV);
            (0..count)
                .map(|offset| Self::mix(start.wrapping_add(offset)))
                .collect()
        } else {
            trimmed
                .split(',')
                .map(|part| Self::parse_u64(part, &raw))
                .collect()
        };
        assert!(
            !seeds.is_empty(),
            "{}={raw}: must name at least one seed",
            Self::SEEDS_ENV
        );
        Some(seeds)
    }

    #[cfg(feature = "shuttle")]
    fn shuttle_seed() -> u64 {
        use shuttle::rand::RngCore;
        // Replay consumes the same draw even with an explicit workload seed.
        let draw = shuttle::rand::thread_rng().next_u64();
        match Self::explicit_seeds() {
            Some(seeds) => seeds[draw as usize % seeds.len()],
            None => Self::mix(draw),
        }
    }

    fn mix(mut x: u64) -> u64 {
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    fn parse_u64(token: &str, full: &str) -> u64 {
        let trimmed = token.trim();
        let parsed = if let Some(hex) = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
        {
            u64::from_str_radix(hex, 16)
        } else {
            trimmed.parse::<u64>()
        };
        parsed.unwrap_or_else(|_| {
            panic!(
                "chaos workload seed '{trimmed}' (from '{full}'): expected decimal or 0x hex u64"
            )
        })
    }
}

/// Multi-actor workload runner executing mixed `T4Caching` operations and mid-poll cancellations
/// under `HostileExecutor` while validating `LinearizabilityOracle` invariants.
pub(super) struct ChaosWorkload {
    seed: u64,
    chaos: Arc<ChaosObjectStore>,
    oracle: Arc<LinearizabilityOracle>,
}

impl ChaosWorkload {
    const NUM_WORKERS: usize = 3;

    fn new(seed: u64, catalog: Arc<VersionCatalog>) -> Self {
        let oracle = LinearizabilityOracle::new(catalog);
        let chaos = ChaosObjectStore::with_oracle(seed, Arc::clone(&oracle));
        Self {
            seed,
            chaos,
            oracle,
        }
    }

    fn seed_initial_files(&self) {
        for path_idx in 0..VersionCatalog::WORKLOAD_PATHS {
            let (_, payload) = self.oracle.allocate_next_payload(path_idx);
            let path = self.oracle.catalog().path(path_idx);
            self.chaos.write_behind(path, payload);
        }
    }

    fn base_builder(&self, dir: &CacheDirectory) -> CacheBuilder<T4Caching> {
        dir.holding(
            T4Caching::builder(Arc::new(WorkloadStore(Arc::clone(&self.chaos))))
                .with_memory_capacity(2 * MIB)
                .with_disk_file(dir.path().join("chaos.cache"), 4 * MIB)
                .with_log_file(dir.path().join("chaos.log"))
                .with_max_log_bytes(512)
                .with_max_tracked_paths(2)
                .with_write_through(2 * MIB)
                // A merged GET would join a FaultyRead's block with a neighbor's.
                .with_waiting_gets_merged(0)
                .with_direct_io(false),
        )
    }

    pub(super) fn run_in_process_scenario(&self, steps_per_worker: usize) {
        let dir = CacheDirectory::new();
        self.seed_initial_files();
        let store = self.base_builder(&dir).build().unwrap();

        let seed = self.seed;
        let hostile_worker = (seed as usize) % Self::NUM_WORKERS;
        let mut handles = Vec::with_capacity(Self::NUM_WORKERS);
        for worker_id in 0..Self::NUM_WORKERS {
            let actor = store.clone();
            let chaos = Arc::clone(&self.chaos);
            let oracle = Arc::clone(&self.oracle);
            handles.push(thread::spawn(move || {
                let mut runner = ChaosWorker {
                    retained: None,
                    worker_id,
                    rng: ChaosRng::new(seed.wrapping_add(1 + worker_id as u64)),
                    exec: HostileExecutor::new().with_poll_lock(worker_id == hostile_worker),
                    chaos,
                    oracle,
                };
                for step in 0..steps_per_worker {
                    runner.execute_step(&actor, 0, step);
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        self.verify_settled_and_converged(&store, 0);
    }

    pub(super) fn run_shared_takeover_scenario(&self, steps_per_worker: usize) {
        let dir = CacheDirectory::new();
        self.seed_initial_files();
        #[cfg(feature = "shuttle")]
        let transport = TestTransport::default();

        let build_shared = || {
            let builder = self.base_builder(&dir).with_multiprocess_sharing();
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };

        let owner = build_shared();
        let client = build_shared();
        assert!(owner.cache_store().local_cache().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        // Hold the sole `owner` handle in an option slot so Worker 0 drops the FINAL owner
        // mid-run while Workers 1 and 2 are concurrently driving `client` operations.
        let owner_slot = Arc::new(Mutex::new(Some(owner)));
        let takeover_step = steps_per_worker / 2;

        let seed = self.seed;
        let hostile_worker = (seed as usize) % Self::NUM_WORKERS;
        let mut handles = Vec::with_capacity(Self::NUM_WORKERS);
        for worker_id in 0..Self::NUM_WORKERS {
            let owner_slot = Arc::clone(&owner_slot);
            let client = client.clone();
            let chaos = Arc::clone(&self.chaos);
            let oracle = Arc::clone(&self.oracle);
            handles.push(thread::spawn(move || {
                let mut runner = ChaosWorker {
                    retained: None,
                    worker_id,
                    rng: ChaosRng::new(seed.wrapping_add(1 + worker_id as u64)),
                    exec: HostileExecutor::new().with_poll_lock(worker_id == hostile_worker),
                    chaos,
                    oracle,
                };
                for step in 0..steps_per_worker {
                    if worker_id == 0 && step == takeover_step {
                        // Drop any retained handle first so its `Arc<T4Caching>` does not keep the
                        // outgoing owner instance alive across shared-cache takeover.
                        runner.retained = None;
                        let dropped_owner = owner_slot
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .take();
                        drop(dropped_owner);
                    }
                    if worker_id == 0
                        && step < takeover_step
                        && let Some(owner_clone) = owner_slot
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .clone()
                    {
                        runner.execute_step(&owner_clone, 0, step);
                        drop(owner_clone);
                    } else {
                        runner.execute_step(&client, 1, step);
                    }
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        drop(
            owner_slot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );

        // Ensure `client` completes ownership takeover after `owner` has exited.
        #[cfg(feature = "shuttle")]
        let mut attempts = 0usize;
        wait_until(
            || {
                #[cfg(feature = "shuttle")]
                {
                    attempts += 1;
                    assert!(
                        attempts <= 400,
                        "shared client did not take over cache ownership within 400 attempts"
                    );
                    transport.advance_clock(Duration::from_millis(50));
                }
                #[cfg(not(feature = "shuttle"))]
                if client.cache_store().local_cache().is_none() {
                    thread::sleep(Duration::from_millis(5));
                }
                let _ = block_on(client.cache_store().known_size(b"", None));
                client.cache_store().local_cache().is_some()
            },
            "shared client takes over cache ownership after mid-run owner drop",
        );

        self.verify_settled_and_converged(&client, 1);
    }

    fn verify_settled_and_converged(&self, store: &T4Caching, actor_id: usize) {
        self.chaos.set_chaos(false);
        self.chaos.clear_faults();

        assert_eq!((store.staged_bytes(), store.staged_pieces()), (0, 0));
        AtRestCheck::verify(store);

        let verifier = HostileExecutor::new();

        let read_current = |idx| {
            let path = self.oracle.catalog().path(idx);
            let answer = verifier.drive(store.get(path)).unwrap();
            self.oracle
                .verify_answer(idx, &answer, self.oracle.highest_seq(idx), false);
            verifier.drive(answer.bytes()).unwrap()
        };

        // Local writes, copies and deletes must agree with the store before revalidation.
        for path_idx in 0..VersionCatalog::WORKLOAD_PATHS {
            let path = self.oracle.catalog().path(path_idx);
            let (expected, latest_was_local) = self.oracle.current_expected(path_idx);
            if !latest_was_local {
                continue;
            }
            match expected {
                Some(expected_bytes) => {
                    assert_eq!(
                        read_current(path_idx),
                        expected_bytes,
                        "local mutation on {path}"
                    );
                }
                None => {
                    let res = verifier.drive(store.get(path));
                    assert!(
                        matches!(res, Err(object_store::Error::NotFound { .. })),
                        "locally deleted path {path} must return NotFound, got {res:?}"
                    );
                }
            }
        }

        // Stage B: Refresh external `write_behind` overwrites via `list(None)` and revalidate any
        // external `delete_behind` tombstones via conditional `If-None-Match`, then verify 100%
        // equivalence across EVERY path in the backing store.
        let listed: Vec<ObjectMeta> = verifier
            .drive(store.list(None).try_collect())
            .expect("post-chaos listing succeeds");
        for meta in &listed {
            if let Some(path_idx) = self.oracle.catalog().path_index(&meta.location) {
                let (_, floor_meta) = self.oracle.floors(actor_id, path_idx);
                self.oracle
                    .verify_meta(path_idx, meta, floor_meta, "final list");
            }
        }

        for path_idx in 0..VersionCatalog::WORKLOAD_PATHS {
            let path = self.oracle.catalog().path(path_idx);
            let backing = self.chaos.read_backing_direct(path);
            if backing.is_none() {
                let revalidate = GetOptions {
                    if_none_match: Some("__chaos_revalidate__".to_owned()),
                    ..GetOptions::default()
                };
                drop(verifier.drive(store.get_opts(path, revalidate)));
            }

            match backing {
                Some(expected_bytes) => {
                    let full = read_current(path_idx);
                    assert_eq!(full, expected_bytes, "final full read mismatch on {path}");

                    let sub_end = (expected_bytes.len() as u64).min(4096);
                    let sub = verifier
                        .drive(store.get_range(path, 0..sub_end))
                        .unwrap_or_else(|err| panic!("final get_range({path}) failed: {err}"));
                    assert_eq!(
                        sub,
                        expected_bytes.slice(0..sub_end as usize),
                        "final range read mismatch on {path}"
                    );
                }
                None => {
                    let err = verifier
                        .drive(store.get(path))
                        .expect_err("deleted backing path must return NotFound");
                    assert!(
                        matches!(err, object_store::Error::NotFound { .. }),
                        "expected NotFound for {path}, got {err}"
                    );
                }
            }
        }

        AtRestCheck::verify(store);
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Condition {
    Match,
    NoneMatch,
    ModifiedSince,
}

struct RetainedRead {
    idx: usize,
    handle: FileHandle,
    original: VersionRecord,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChaosOp {
    Get,
    ConditionalRead,
    FaultyRead,
    GetRange,
    GetRanges,
    Head,
    List,
    OpenAndRead,
    ReadListed,
    Put,
    Delete,
    WriteBehind,
    DeleteBehind,
    CancelMidPoll,
    Copy,
    Retain,
    TimestampRead,
    ChangeEncoding,
    ReadListedWrongSize,
    ReadListedUntagged,
    PutMultipart,
    DeleteStream,
    RaceCallerHints,
    Invalidate,
    InvalidateAll,
    ResumeRetained,
}

impl ChaosOp {
    const RANDOM: [Self; 24] = [
        Self::Get,
        Self::ConditionalRead,
        Self::FaultyRead,
        Self::GetRange,
        Self::GetRanges,
        Self::Head,
        Self::List,
        Self::OpenAndRead,
        Self::ReadListed,
        Self::Put,
        Self::Delete,
        Self::WriteBehind,
        Self::DeleteBehind,
        Self::CancelMidPoll,
        Self::Copy,
        Self::Retain,
        Self::TimestampRead,
        Self::ChangeEncoding,
        Self::ReadListedWrongSize,
        Self::ReadListedUntagged,
        Self::PutMultipart,
        Self::DeleteStream,
        Self::Invalidate,
        Self::InvalidateAll,
    ];

    fn from_random_index(index: usize) -> Self {
        Self::RANDOM[index]
    }

    fn touches_other_paths(self) -> bool {
        matches!(
            self,
            Self::List
                | Self::InvalidateAll
                | Self::CancelMidPoll
                | Self::Copy
                | Self::DeleteStream
                | Self::TimestampRead
        )
    }
}

struct ChaosWorker {
    retained: Option<RetainedRead>,
    worker_id: usize,
    rng: ChaosRng,
    exec: HostileExecutor,
    chaos: Arc<ChaosObjectStore>,
    oracle: Arc<LinearizabilityOracle>,
}

impl ChaosWorker {
    fn faulty_read(&self, store: &T4Caching, actor: usize, idx: usize) {
        let token = self.oracle.uncontended_token(idx);
        let (bytes_floor, meta_floor) = self.oracle.floors(actor, idx);
        let Some(version) = self.oracle.current(idx) else {
            return;
        };
        let (meta, full) = version.into_object(self.oracle.catalog());
        let fault = match self.rng.below(6) {
            0 => ProxyFault::ShiftedBody(full),
            1 => ProxyFault::TruncatedBody { trim_bytes: 1 },
            2 => ProxyFault::OversizedBody { extra_bytes: 1 },
            3 => ProxyFault::MismatchedEtagResponse {
                bogus_etag: "different".into(),
            },
            4 => ProxyFault::EmptyChunks(64),
            _ => ProxyFault::EmptyChunks(65),
        };
        let start = if meta.size > MIB { MIB } else { 1024 };
        let range = start..start + 2048;
        let path = &meta.location;
        let mut opts = GetOptions::new()
            .with_if_match(meta.e_tag.clone())
            .with_range(Some(range.clone()));
        // A cold second block exercises cache admission. Forward shorter ranges
        // so the cache cannot round the origin request down to offset zero.
        let cached = start == MIB && matches!(fault, ProxyFault::ShiftedBody(_));
        for attempt in [Some(fault), None] {
            let forward = attempt.is_some() && !cached;
            if !forward {
                // Replace any unverified wrong-size hint from ReadListedWrongSize.
                store.open_listed(meta.clone());
            }
            opts.if_none_match = forward.then(|| "other".into());
            let request = RequestFault::new(attempt);
            opts.extensions.insert(Arc::clone(&request));
            let result = self.exec.drive(async {
                let answer = store.get_opts(path, opts.clone()).await?;
                assert_eq!(answer.meta.e_tag, meta.e_tag);
                assert_eq!(answer.range, range);
                self.oracle
                    .verify_answer(idx, &answer, meta_floor, !forward);
                answer.bytes().await
            });
            request.verify(
                &result,
                forward,
                token.is_some_and(|t| self.oracle.remained_uncontended(idx, t)),
            );
            if let Ok(bytes) = result {
                self.oracle.verify_read_bytes(
                    idx,
                    Some(range.clone()),
                    meta.e_tag.as_deref(),
                    &bytes,
                    bytes_floor,
                    "fault or clean retry",
                );
            }
        }
    }

    fn conditional_read(
        &self,
        store: &T4Caching,
        actor: usize,
        idx: usize,
        candidate: ObjectMeta,
        head: bool,
        condition: Condition,
    ) -> bool {
        let path = self.oracle.catalog().path(idx);
        let (bytes_floor, meta_floor) = self.oracle.floors(actor, idx);
        let tag = candidate.e_tag.unwrap();
        let if_match = condition == Condition::Match;
        let mut opts = GetOptions {
            head,
            if_match: if_match.then(|| tag.clone()),
            if_none_match: (condition == Condition::NoneMatch).then(|| tag.clone()),
            if_modified_since: (condition == Condition::ModifiedSince)
                .then_some(candidate.last_modified),
            range: (!head).then_some(GetRange::Bounded(0..1024)),
            ..Default::default()
        };
        opts.extensions.insert(OriginConditionRejected::default());
        match self.exec.drive(store.get_opts(path, opts.clone())) {
            Ok(answer) => {
                opts.check_preconditions(&answer.meta).unwrap();
                self.oracle
                    .verify_answer(idx, &answer, meta_floor, if_match && !head);
                if !head {
                    let expected_etag = answer.meta.e_tag.clone();
                    match self.exec.drive(answer.bytes()) {
                        Ok(bytes) => self.oracle.verify_read_bytes(
                            idx,
                            Some(0..1024),
                            expected_etag.as_deref(),
                            &bytes,
                            bytes_floor,
                            "conditional body",
                        ),
                        Err(err) if if_match => Self::assert_body_error(err),
                        Err(
                            object_store::Error::NotFound { .. }
                            | object_store::Error::Generic { store: "chaos", .. },
                        ) => {}
                        Err(err) => panic!("unexpected conditional body error: {err:?}"),
                    }
                }
            }
            Err(object_store::Error::NotModified { .. }) if !if_match => {
                self.oracle.note_condition(actor, idx, &opts);
                return true;
            }
            Err(object_store::Error::Precondition { .. }) if if_match => {
                self.oracle.note_precondition(actor, idx, &opts);
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(object_store::Error::Generic { store: "chaos", .. }) if !head => {}
            Err(err) => panic!("unexpected conditional error: {err:?}"),
        }
        false
    }

    fn read_handle(&self, handle: &FileHandle, idx: usize, floor: u64) -> bool {
        let check = |bytes: &Bytes| {
            self.oracle.verify_read_bytes(
                idx,
                Some(0..512),
                handle.meta().e_tag.as_deref(),
                bytes,
                floor,
                "handle read",
            );
        };
        if let Some(bytes) = handle.try_read_memory(0..512) {
            check(&bytes);
        }
        match self.exec.drive(handle.read(0..512, None)) {
            Ok(bytes) => check(&bytes),
            Err(err) => {
                Self::assert_body_error(err);
                return false;
            }
        }
        if let Some(bytes) = handle.try_read_memory(0..512) {
            check(&bytes);
        }
        true
    }

    /// Exercises `copy` / `copy_if_not_exists`, probing both destination invalidation and
    /// missing-source retirement before and after the operation.
    fn copy(&self, store: &T4Caching, actor: usize, from: usize, to: usize) {
        let catalog = self.oracle.catalog();
        self.head(store, actor, to);
        let source = catalog.path(from);
        let destination = catalog.path(to);
        if self.rng.chance(1, 2) {
            self.head(store, actor, from);
            self.chaos.delete_behind(source);
        }
        let source_before = self.oracle.highest_seq(from);
        let create = self.rng.chance(1, 2);
        let result = if create {
            self.exec
                .drive(store.copy_if_not_exists(source, destination))
        } else {
            self.exec.drive(store.copy(source, destination))
        };
        match result {
            Ok(()) => self.oracle.note_completed_local_mutation(actor, to),
            Err(object_store::Error::NotFound { .. }) => {
                self.oracle.note_missing_source(actor, from, source_before);
            }
            Err(object_store::Error::AlreadyExists { .. }) if create => {}
            Err(error) => panic!("unexpected copy error: {error:?}"),
        }
        self.head(store, actor, from);
        self.head(store, actor, to);
    }

    fn head(&self, store: &T4Caching, actor: usize, idx: usize) {
        let floor = self.oracle.floors(actor, idx).1;
        match self.exec.drive(store.head(self.oracle.catalog().path(idx))) {
            Ok(meta) => {
                self.oracle.verify_meta(idx, &meta, floor, "chaos head");
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => panic!("unexpected metadata error: {error:?}"),
        }
    }

    /// Captures an `OpenCachedFile` handle on `A`, then shifts the live `KnownFiles` slot to `B`
    /// with the same `(e_tag, size)` and a different `ContentEncoding`.
    fn retain(&mut self, store: &T4Caching, actor: usize, idx: usize) {
        let path = self.oracle.catalog().path(idx);
        let (_, payload) = self.oracle.allocate_next_payload(idx);
        self.chaos.write_behind(path, payload);
        let Some(original) = self.oracle.current(idx) else {
            return;
        };
        self.conditional_read(
            store,
            actor,
            idx,
            original.meta.clone(),
            true,
            Condition::Match,
        );
        match self.exec.drive(store.open(path)) {
            Ok(handle) if handle.meta() == &original.meta => {
                self.retained = Some(RetainedRead {
                    idx,
                    handle,
                    original: original.clone(),
                });
                self.chaos.change_encoding(idx);
                self.conditional_read(store, actor, idx, original.meta, true, Condition::Match);
            }
            Ok(_) => {}
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => panic!("unexpected metadata error: {error:?}"),
        }
    }

    /// Rolls attributes back to `A`, reads through the retained handle, and verifies a follow-up
    /// `HEAD` observes the rolled-back attributes once an uncontended inner-store `GET` completed.
    fn resume(&self, store: &T4Caching, actor: usize, retained: RetainedRead) {
        let RetainedRead {
            idx,
            handle,
            original,
        } = retained;
        let path = self.oracle.catalog().path(idx);
        let rollback = self.chaos.rollback(idx, original);
        let (bytes, meta) = self.oracle.floors(actor, idx);
        let success = self.read_handle(&handle, idx, bytes);
        // A warm handle can return cached bytes without a new observation.
        let floor = rollback
            .filter(|&seq| success && self.oracle.observed_uncontended_get(idx, seq))
            .unwrap_or(meta);
        match self
            .exec
            .drive(store.get_opts(path, GetOptions::new().with_head(true)))
        {
            Ok(answer) => self.oracle.verify_answer(idx, &answer, floor, false),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => panic!("unexpected metadata error: {error:?}"),
        }
    }

    /// Exercises `If-Modified-Since` 304 retirement when warm payload bytes survive `KnownFiles`
    /// FIFO eviction and an unverified caller hint supplies the newest ETag.
    fn timestamp_read(&self, store: &T4Caching, actor: usize, idx: usize) {
        let catalog = self.oracle.catalog();
        let path = catalog.path(idx);
        // Warm a fresh version before metadata eviction. A caller can also supply an older hint.
        let (_, warm) = self.oracle.allocate_next_payload(idx);
        self.chaos.write_behind(path, warm);
        let warm_meta = self.oracle.pick_known_meta(idx, true);
        self.conditional_read(store, actor, idx, warm_meta.clone(), true, Condition::Match);
        let hint = self.oracle.pick_known_meta(idx, self.rng.chance(1, 2));
        let warm_handle = store.open_listed(warm_meta);
        self.read_handle(&warm_handle, idx, self.oracle.floors(actor, idx).0);
        // Other paths can evict metadata while the payload stays warm.
        for offset in 1..VersionCatalog::WORKLOAD_PATHS {
            let other = (idx + offset) % VersionCatalog::WORKLOAD_PATHS;
            store.open_listed(self.oracle.pick_known_meta(other, true));
        }
        let handle = store.open_listed(hint.clone());
        let uncontended_before = self.oracle.uncontended_token(idx);
        let (_, payload) = self.oracle.allocate_next_payload(idx);
        self.chaos.write_behind(path, payload);
        let before = self.oracle.highest_seq(idx);
        let latest = self.oracle.pick_known_meta(idx, true);
        let rejected =
            self.conditional_read(store, actor, idx, latest, false, Condition::ModifiedSince);
        // `KnownFiles::forget_on_error` executes `PathRetirement::All` on a timestamp-only 304,
        // retiring every older cached version regardless of whether `KnownFiles` still held a
        // verified entry when no concurrent step overlapped `idx`.
        let uncontended =
            uncontended_before.is_some_and(|token| self.oracle.remained_uncontended(idx, token));
        let floor = if rejected && uncontended {
            before
        } else {
            self.oracle.floors(actor, idx).0
        };
        self.read_handle(&warm_handle, idx, floor);
        self.read_handle(&handle, idx, floor);
        self.conditional_read(store, actor, idx, hint, false, Condition::Match);
    }

    fn multipart(&self, store: &T4Caching, actor: usize, idx: usize) {
        let path = self.oracle.catalog().path(idx);
        let (_, payload) = self.oracle.allocate_next_payload(idx);
        let mut upload = self.exec.drive(store.put_multipart(path)).unwrap();
        let first = upload.put_part(payload.slice(..512).into());
        if self.rng.chance(1, 3) {
            assert!(self.exec.cancel_after_polls(first, 1).is_none());
            self.exec.drive(upload.abort()).unwrap();
            return;
        }
        self.exec.drive(first).unwrap();
        self.exec
            .drive(upload.put_part(payload.slice(512..).into()))
            .unwrap();
        if self.rng.chance(1, 2) {
            let (_, other) = self.oracle.allocate_next_payload(idx);
            let (multipart, put) = self
                .exec
                .drive(join(upload.complete(), store.put(path, other.into())));
            multipart.unwrap();
            put.unwrap();
        } else {
            self.exec.drive(upload.complete()).unwrap();
        }
        self.oracle.note_completed_local_mutation(actor, idx);
    }

    fn delete_stream(&self, store: &T4Caching, actor: usize, idx: usize) {
        // Pair path 0 with its stripe-colliding partner so every run exercises same-stripe deletes.
        let other = if idx == 0 {
            VersionCatalog::NUM_PATHS
        } else {
            (idx + 1) % VersionCatalog::WORKLOAD_PATHS
        };
        let catalog = self.oracle.catalog();
        let items = [
            Ok(catalog.path(idx).clone()),
            Err(object_store::Error::Generic {
                store: "input",
                source: "delete input".into(),
            }),
            Ok(catalog.path(other).clone()),
        ];
        let mut results = store.delete_stream(stream::iter(items).boxed());
        for target in [idx, other] {
            let deleted = self.exec.drive(results.next()).unwrap().unwrap();
            assert_eq!(&deleted, catalog.path(target));
            self.oracle.note_completed_local_mutation(actor, target);
            if target == idx {
                assert!(matches!(
                    self.exec.drive(results.next()),
                    Some(Err(object_store::Error::Generic { store: "input", .. }))
                ));
                if self.rng.chance(1, 2) {
                    if let Some(result) = self.exec.cancel_after_polls(results.next(), 1) {
                        assert_eq!(&result.unwrap().unwrap(), catalog.path(other));
                        self.oracle.note_completed_local_mutation(actor, other);
                    }
                    return;
                }
            }
        }
        assert!(self.exec.drive(results.next()).is_none());
    }

    fn invalidate_all(&self, store: &T4Caching, actor: usize) {
        let before: [u64; VersionCatalog::WORKLOAD_PATHS] =
            std::array::from_fn(|idx| self.oracle.highest_seq(idx));
        self.exec.drive(store.invalidate_all());
        for (idx, seq) in before.into_iter().enumerate() {
            self.oracle.note_invalidation(actor, idx, seq);
        }
    }

    fn get_range(&self, store: &T4Caching, actor: usize, idx: usize) {
        let path = self.oracle.catalog().path(idx);
        let floor = self.oracle.unpinned_floor(actor, idx);
        let before = self.oracle.highest_seq(idx);
        let range = match self.rng.below(4) {
            0 => 64..2048,
            // The first byte exists even on the smallest object.
            2 => (8 * 1024 - 512)..(MIB + 512),
            3 if self
                .oracle
                .current(idx)
                .is_some_and(|record| record.meta.size >= MIB + 512) =>
            {
                (MIB - 512)..(MIB + 512)
            }
            _ => 0..4096,
        };
        match self.exec.drive(store.get_range(path, range.clone())) {
            Ok(bytes) => self.oracle.verify_read_bytes(
                idx,
                Some(range),
                None,
                &bytes,
                floor,
                "chaos get_range",
            ),
            // Only a shrink can put the start of the last range past EOF.
            Err(object_store::Error::Generic {
                store: "InMemory", ..
            }) if range.start >= VersionCatalog::SIZES[0] as u64
                && self
                    .oracle
                    .lock_path(idx)
                    .by_seq
                    .range(before + 1..)
                    .any(|(_, record)| record.meta.size <= range.start) => {}
            Err(err) => Self::assert_body_error(err),
        }
    }

    fn execute_step(&mut self, store: &T4Caching, actor_id: usize, step: usize) {
        // Start on one path so even short schedules race a cold HEAD and LIST
        // against caller hints and conditional responses. Other workers then mix in writes.
        let (path_idx, op) = match (step, self.worker_id) {
            (0, 0) => (0, ChaosOp::List),
            (0, 1) => (0, ChaosOp::Head),
            (0, 2) => (0, ChaosOp::RaceCallerHints),
            (1, 0) => (VersionCatalog::NUM_PATHS, ChaosOp::PutMultipart),
            (1, 1) => (0, ChaosOp::ReadListedWrongSize),
            (1, 2) => (0, ChaosOp::ReadListedUntagged),
            (2, 1) => (0, ChaosOp::DeleteStream),
            (2, 0 | 2) => (1 + self.worker_id, ChaosOp::FaultyRead),
            _ if self.retained.is_some() && self.rng.chance(3, 4) => {
                (self.retained.as_ref().unwrap().idx, ChaosOp::ResumeRetained)
            }
            _ => (
                (self.rng.below(VersionCatalog::WORKLOAD_PATHS) + step)
                    % VersionCatalog::WORKLOAD_PATHS,
                ChaosOp::from_random_index(self.rng.below(ChaosOp::RANDOM.len())),
            ),
        };
        let path = self.oracle.catalog().path(path_idx).clone();

        // A racing observation can fence a GET or keep a verified ETag on a 304.
        // Track overlap without serialization. Lists and copies can affect other paths.
        let touched = || {
            (0..VersionCatalog::WORKLOAD_PATHS)
                .filter(|&idx| idx == path_idx || op.touches_other_paths())
        };
        for idx in touched() {
            self.oracle.enter_step(idx);
        }
        match op {
            ChaosOp::Invalidate => {
                let before = self.oracle.highest_seq(path_idx);
                self.exec.drive(store.invalidate(&path));
                self.oracle.note_invalidation(actor_id, path_idx, before);
            }
            ChaosOp::InvalidateAll => self.invalidate_all(store, actor_id),
            // Full `get`
            ChaosOp::Get => {
                let (floor_bytes, floor_meta) = self.oracle.floors(actor_id, path_idx);
                let res = self.exec.drive(async {
                    let ans = store.get(&path).await?;
                    self.oracle.verify_answer(path_idx, &ans, floor_meta, false);
                    let meta = ans.meta.clone();
                    let bytes = ans.bytes().await?;
                    Ok::<_, object_store::Error>((meta, bytes))
                });
                if let Ok((meta, bytes)) = res {
                    self.oracle.verify_read_bytes(
                        path_idx,
                        None,
                        meta.e_tag.as_deref(),
                        &bytes,
                        floor_bytes,
                        "chaos get",
                    );
                } else {
                    Self::assert_body_error(res.unwrap_err());
                }
            }
            ChaosOp::FaultyRead => self.faulty_read(store, actor_id, path_idx),
            ChaosOp::ConditionalRead => {
                self.conditional_read(
                    store,
                    actor_id,
                    path_idx,
                    self.oracle.pick_known_meta(path_idx, self.rng.chance(1, 2)),
                    self.rng.chance(1, 2),
                    [
                        Condition::Match,
                        Condition::NoneMatch,
                        Condition::ModifiedSince,
                    ][self.rng.below(3)],
                );
            }
            ChaosOp::GetRange => self.get_range(store, actor_id, path_idx),
            // `get_ranges` across two sub-ranges
            ChaosOp::GetRanges => {
                let floor_bytes = self.oracle.unpinned_floor(actor_id, path_idx);
                let ranges = [0..256, 4096..4608];
                let res = self.exec.drive(store.get_ranges(&path, &ranges));
                match res {
                    Ok(slices) => {
                        self.oracle.verify_read_ranges(
                            path_idx,
                            &ranges,
                            &slices,
                            floor_bytes,
                            "chaos get_ranges",
                        );
                    }
                    Err(err) => Self::assert_body_error(err),
                }
            }
            ChaosOp::Head => self.head(store, actor_id, path_idx),
            // `list` (and occasionally `list_with_delimiter`)
            ChaosOp::List => {
                let floors: [u64; VersionCatalog::WORKLOAD_PATHS] =
                    std::array::from_fn(|idx| self.oracle.floors(actor_id, idx).1);
                if self.rng.chance(1, 3) {
                    let listed = self
                        .exec
                        .drive(store.list_with_delimiter(None))
                        .expect("InMemory list_with_delimiter succeeds");
                    for meta in &listed.objects {
                        if let Some(idx) = self.oracle.catalog().path_index(&meta.location) {
                            self.oracle.verify_meta(
                                idx,
                                meta,
                                floors[idx],
                                "chaos list_with_delimiter",
                            );
                        }
                    }
                } else {
                    let listed: Vec<ObjectMeta> = self
                        .exec
                        .drive(store.list(None).try_collect())
                        .expect("InMemory list succeeds");
                    for meta in &listed {
                        if let Some(idx) = self.oracle.catalog().path_index(&meta.location) {
                            self.oracle
                                .verify_meta(idx, meta, floors[idx], "chaos list");
                        }
                    }
                }
            }
            // `open` + `FileHandle::read`
            ChaosOp::OpenAndRead => {
                let (floor_bytes, floor_meta) = self.oracle.floors(actor_id, path_idx);
                let res = self.exec.drive(async {
                    let handle = store.open(&path).await?;
                    let meta = handle.meta().clone();
                    let range = if meta.size > MIB {
                        (MIB - 512)..(MIB + 512)
                    } else {
                        0..1024.min(meta.size)
                    };
                    let bytes = handle.read(range.clone(), None).await?;
                    Ok::<_, object_store::Error>((meta, range, bytes))
                });
                match res {
                    Ok((meta, range, bytes)) => {
                        self.oracle
                            .verify_meta(path_idx, &meta, floor_meta, "chaos open meta");
                        self.oracle.verify_read_bytes(
                            path_idx,
                            Some(range),
                            meta.e_tag.as_deref(),
                            &bytes,
                            floor_bytes,
                            "chaos open read",
                        );
                    }
                    Err(err) => Self::assert_body_error(err),
                }
            }
            ChaosOp::PutMultipart => self.multipart(store, actor_id, path_idx),
            ChaosOp::DeleteStream => self.delete_stream(store, actor_id, path_idx),
            ChaosOp::ReadListedWrongSize => {
                let mut hint = self.oracle.pick_known_meta(path_idx, true);
                hint.size += 1;
                let handle = store.open_listed(hint);
                assert!(handle.try_read_memory(0..512).is_none());
                let error = self.exec.drive(handle.read(0..512, None)).unwrap_err();
                assert!(
                    matches!(
                        error,
                        object_store::Error::NotFound { .. }
                            | object_store::Error::Precondition { .. }
                    ),
                    "unexpected wrong-size error: {error:?}"
                );
            }
            ChaosOp::ReadListedUntagged => {
                let mut hint = self.oracle.pick_known_meta(path_idx, true);
                hint.e_tag = None;
                hint.version = None;
                let handle = store.open_listed(hint);
                assert!(handle.meta().e_tag.is_none());
                assert!(handle.try_read_memory(0..512).is_none());
                let (floor, _) = self.oracle.floors(actor_id, path_idx);
                self.read_handle(&handle, path_idx, floor);
            }
            ChaosOp::ReadListed => {
                let (floor, _) = self.oracle.floors(actor_id, path_idx);
                let hint = self.oracle.pick_known_meta(path_idx, self.rng.chance(1, 2));
                self.read_handle(&store.open_listed(hint), path_idx, floor);
            }
            // Local `store.put` (with attributes half the time)
            ChaosOp::Put => {
                let (version_index, payload) = self.oracle.allocate_next_payload(path_idx);
                let opts: PutOptions = if version_index.is_multiple_of(2) {
                    Attributes::from_iter([(
                        Attribute::ContentEncoding,
                        if self.worker_id.is_multiple_of(2) {
                            "gzip"
                        } else {
                            "zstd"
                        },
                    )])
                    .into()
                } else {
                    PutOptions::default()
                };
                self.exec
                    .drive(store.put_opts(&path, payload.into(), opts))
                    .expect("local put succeeds");
                self.oracle
                    .note_completed_local_mutation(actor_id, path_idx);
            }
            // Local `store.delete`
            ChaosOp::Delete => {
                self.exec
                    .drive(store.delete(&path))
                    .expect("local delete succeeds");
                self.oracle
                    .note_completed_local_mutation(actor_id, path_idx);
            }
            // External `write_behind`
            ChaosOp::WriteBehind => {
                let (_, payload) = self.oracle.allocate_next_payload(path_idx);
                self.chaos.write_behind(&path, payload);
            }
            // External `delete_behind`
            ChaosOp::DeleteBehind => {
                self.chaos.delete_behind(&path);
            }
            // Mid-poll `cancel_after_polls(1..=3)` under `HostileExecutor` task lock
            ChaosOp::CancelMidPoll => {
                let polls = 1 + self.rng.below(3);
                let floor_bytes = self.oracle.unpinned_floor(actor_id, path_idx);
                if self.rng.chance(2, 3) {
                    if let Some(Ok(bytes)) = self
                        .exec
                        .cancel_after_polls(store.get_range(&path, 0..1024), polls)
                    {
                        self.oracle.verify_read_bytes(
                            path_idx,
                            Some(0..1024),
                            None,
                            &bytes,
                            floor_bytes,
                            "chaos cancelled-ready get_range",
                        );
                    }
                } else {
                    drop(
                        self.exec
                            .cancel_after_polls(store.list(None).try_collect::<Vec<_>>(), polls),
                    );
                }
            }
            ChaosOp::Copy => {
                let to = (path_idx + 1 + self.rng.below(VersionCatalog::WORKLOAD_PATHS - 1))
                    % VersionCatalog::WORKLOAD_PATHS;
                self.copy(store, actor_id, path_idx, to);
            }
            ChaosOp::Retain => self.retain(store, actor_id, path_idx),
            ChaosOp::TimestampRead => self.timestamp_read(store, actor_id, path_idx),
            ChaosOp::ChangeEncoding => self.chaos.change_encoding(path_idx),
            ChaosOp::RaceCallerHints => {
                let (_, payload) = self.oracle.allocate_next_payload(0);
                self.chaos
                    .write_behind(self.oracle.catalog().path(0), payload);
                let first = self.oracle.pick_known_meta(0, false);
                let latest = self.oracle.pick_known_meta(0, true);
                for (head, hint) in [(true, &latest), (false, &first)] {
                    let (floor, _) = self.oracle.floors(actor_id, 0);
                    let handle = store.open_listed(hint.clone());
                    self.conditional_read(
                        store,
                        actor_id,
                        0,
                        first.clone(),
                        head,
                        Condition::Match,
                    );
                    self.conditional_read(
                        store,
                        actor_id,
                        0,
                        latest.clone(),
                        head,
                        Condition::NoneMatch,
                    );
                    self.read_handle(&handle, 0, floor);
                }
                self.head(store, actor_id, path_idx);
            }
            ChaosOp::ResumeRetained => {
                let retained = self.retained.take().unwrap();
                self.resume(store, actor_id, retained);
            }
        }
        for idx in touched() {
            self.oracle.leave_step(idx);
        }
    }

    fn assert_body_error(err: object_store::Error) {
        assert!(
            matches!(
                err,
                object_store::Error::NotFound { .. }
                    | object_store::Error::Precondition { .. }
                    | object_store::Error::Generic { store: "chaos", .. }
            ),
            "unexpected error variant during chaos workload: {err:?}"
        );
    }
}

impl ChaosWorkload {
    pub(super) fn run_scenarios(run: fn(&Self, usize)) {
        let catalog = VersionCatalog::with_stripe_collision();
        let scenario = move |seed, steps| {
            eprintln!("chaos workload: T4_CHAOS_WORKLOAD_SEEDS={seed:#x}");
            run(&Self::new(seed, Arc::clone(&catalog)), steps);
        };
        #[cfg(feature = "shuttle")]
        TestSchedule::iterations(16, move || scenario(ChaosSeedConfig::shuttle_seed(), 6));
        #[cfg(not(feature = "shuttle"))]
        TestSchedule::once(move || {
            for seed in ChaosSeedConfig::explicit_seeds()
                .unwrap_or_else(|| vec![ChaosSeedConfig::DEFAULT_SEED])
            {
                scenario(seed, 64);
            }
        });
    }
}
