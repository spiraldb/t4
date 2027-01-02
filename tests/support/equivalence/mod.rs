#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
//! Shared `T4Caching` vs `t4_models::ReferenceStore` equivalence runner used by both
//! `tests/properties.rs` and `fuzz/fuzz_targets/cache_equivalence.rs`.

mod race_store;
mod races;
pub(super) mod script;
pub(super) mod scripted_policies;

use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::stream::TryStreamExt;
use object_store::GetOptions;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutOptions;
use object_store::PutResult;
use object_store::path::Path;
pub(super) use race_store::PathReadResult;
use race_store::RaceStore;
use race_store::StoreAdapter;
pub(super) use race_store::WriteIdentity;
use scripted_policies::CacheCounters;
use scripted_policies::PickableChunks;
use scripted_policies::ScriptedPolicy;
use scripted_policies::ScriptedReads;
use scripted_policies::SpillMode;
use t4::__internal::CacheVerifier;
use t4::__internal::policy::ChunkId;
use t4::__internal::policy::FetchRuns;
use t4::__internal::policy::Tier;
use t4::CacheBuilder;
use t4::FileHandle;
use t4::T4Caching;
use t4_models::BLOCK_SIZE;
use t4_models::ByteRange;
use t4_models::FileName;
use t4_models::ObjectContent;
use t4_models::Op;
use t4_models::PAGE_SIZE;
use t4_models::PageAlignment;
use t4_models::PolicyChoice;
use t4_models::ReadOutcome;
use t4_models::ReadRequest;
use t4_models::ReadSurface;
use t4_models::ReadsChoice;
use t4_models::ReferenceStore;
use t4_models::Scenario;
use t4_models::StoreErrorKind;
use t4_models::TierConfig;
use t4_models::assert_same_bytes;
use t4_models::store_error_kind;

/// Lookup callback for expected bytes of a committed `(path, e_tag, size, range)` block.
pub(super) type ExpectedVersionBytes<'a> =
    dyn Fn(&[u8], &str, u64, Range<u64>) -> Option<Bytes> + 'a;

/// The fuzz target and the properties with `__fuzz` also check disk bytes after a kill.
pub(super) trait CacheInspector {
    #[cfg(unix)]
    fn pause_after_transient_build_error(_attempt: u32) {}

    async fn check_what_a_kill_keeps(
        _cache: &T4Caching,
        _expected: &ExpectedVersionBytes<'_>,
    ) -> Result<(), String> {
        Ok(())
    }
}

type DiskBuilder =
    Box<dyn Fn(CacheBuilder<T4Caching>, &std::path::Path, u64) -> CacheBuilder<T4Caching>>;

struct PinnedHandle {
    file: FileName,
    handle: FileHandle,
}

/// Executes a [`Scenario`] against a live [`T4Caching`] over an in-memory store, checking every
/// step against [`ReferenceStore`] and (via `I`) at-rest invariants and crash persistence.
pub(super) struct EquivalenceHarness<I: CacheInspector> {
    #[cfg(unix)]
    dir: Option<tempfile::TempDir>,
    #[cfg(unix)]
    disk_builder: Option<DiskBuilder>,
    config: TierConfig,
    memory_blocks: u64,
    store: Arc<RaceStore>,
    cache: Option<T4Caching>,
    model: ReferenceStore,
    counters: Arc<CacheCounters>,
    pickable: Option<Arc<PickableChunks>>,
    pinned: Vec<PinnedHandle>,
    short_reads: Vec<Bytes>,
    writes: std::vec::IntoIter<WriteIdentity>,
    _inspector: PhantomData<I>,
}

impl<I: CacheInspector> EquivalenceHarness<I> {
    pub(super) fn new(scenario: &Scenario) -> Self {
        // Reuse existing input bytes so the corpus keeps its layout.
        let writes = scenario
            .operations()
            .iter()
            .enumerate()
            .filter_map(|(step, op)| match op {
                Op::Put { size, .. } | Op::PutBehind { size, .. } => Some(
                    WriteIdentity::ALL[(size.bytes() as usize + step) % WriteIdentity::ALL.len()],
                ),
                _ => None,
            });
        let config = scenario.config();
        // The fuzz corpus encodes the first write size separately from the queue byte.
        let disk_only = scenario.operations().iter().find_map(|op| match op {
            Op::Put { size, .. } | Op::PutBehind { size, .. } | Op::PutMultipart { size, .. } => {
                Some(size.bytes() & PAGE_SIZE != 0)
            }
            _ => None,
        });
        let harness = if cfg!(unix) && !config.is_memory_only() && disk_only == Some(true) {
            Self::with_memory(scenario, writes.collect(), 0, None)
        } else {
            Self::with_writes(scenario, writes.collect())
        };
        if config.queue_depth().is_multiple_of(4) {
            harness.omit_list_tag();
        }
        harness
    }

    pub(super) fn omit_list_tag(&self) {
        self.store.omit_list_tag();
    }

    pub(super) fn with_writes(scenario: &Scenario, writes: Vec<WriteIdentity>) -> Self {
        Self::with_memory(scenario, writes, scenario.config().memory_blocks(), None)
    }

    pub(super) fn with_memory(
        scenario: &Scenario,
        writes: Vec<WriteIdentity>,
        memory_blocks: u64,
        disk_builder: Option<DiskBuilder>,
    ) -> Self {
        let mut harness = Self::unbuilt(scenario, writes, memory_blocks, disk_builder);
        harness.build().expect("T4Caching builds");
        harness
    }

    fn unbuilt(
        scenario: &Scenario,
        writes: Vec<WriteIdentity>,
        memory_blocks: u64,
        disk_builder: Option<DiskBuilder>,
    ) -> Self {
        #[cfg(not(unix))]
        assert!(disk_builder.is_none());
        Self {
            #[cfg(unix)]
            dir: (!scenario.config().is_memory_only() && disk_builder.is_none())
                .then(|| tempfile::tempdir().expect("tempdir")),
            #[cfg(unix)]
            disk_builder,
            config: scenario.config().clone(),
            memory_blocks,
            store: Arc::new(RaceStore::default()),
            cache: None,
            model: ReferenceStore::with_log_slot(scenario.config().disk_files().primary()),
            counters: Arc::default(),
            pickable: None,
            pinned: Vec::new(),
            short_reads: Vec::new(),
            writes: writes.into_iter(),
            _inspector: PhantomData,
        }
    }

    fn build(&mut self) -> t4::Result<()> {
        #[cfg(unix)]
        for attempt in 0..10 {
            match self.build_once() {
                Err(t4::Error::Io(error)) if Self::short_of_resources(&error) => {
                    I::pause_after_transient_build_error(attempt);
                }
                built => return built,
            }
        }
        self.build_once()
    }

    #[cfg(unix)]
    fn short_of_resources(error: &std::io::Error) -> bool {
        matches!(
            error.raw_os_error(),
            Some(libc::EAGAIN | libc::ENOMEM | libc::EMFILE | libc::ENFILE)
        )
    }

    fn build_once(&mut self) -> t4::Result<()> {
        let config = &self.config;
        let mut builder = T4Caching::builder(Arc::clone(&self.store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(self.memory_blocks * BLOCK_SIZE)
            .with_zero_copy_min_bytes(config.zero_copy_min_bytes())
            .with_bypass_below(config.bypass_below())
            // So the cache files can be on tmpfs (`fuzz/README.md`).
            .with_direct_io(false);

        if !config.use_default_queue_depth() {
            builder = builder.with_disk_queue_depth(config.queue_depth());
        }
        if let Some(limit) = config.merged_up_to() {
            builder = builder.with_waiting_gets_merged(limit);
        }
        if let Some(limit) = config.write_through_limit() {
            builder = builder.with_write_through(limit);
        }
        if let Some(max_log_bytes) = config.max_log_bytes() {
            builder = builder.with_max_log_bytes(max_log_bytes);
        }
        if let Some(max_tracked_paths) = config.max_tracked_paths() {
            builder = builder.with_max_tracked_paths(max_tracked_paths);
        }

        #[cfg(unix)]
        if !config.is_memory_only() {
            let dir = self
                .dir
                .as_ref()
                .map_or_else(|| std::path::Path::new("sim"), tempfile::TempDir::path);
            for &file in config.disk_files().indices() {
                let path = dir.join(format!("cache{file}"));
                if let Some(configure) = &self.disk_builder {
                    builder = configure(builder, &path, file);
                }
                builder = builder.with_disk_file(path, config.disk_blocks() * BLOCK_SIZE);
            }
            if config.with_log() {
                builder = builder
                    .with_log_file(dir.join(format!("cache{}.log", config.disk_files().primary())));
            }
        }

        self.counters = Arc::default();
        builder = match config.reads() {
            ReadsChoice::Default => builder.with_read_policy(
                self.store
                    .record_reads(FetchRuns::default(), &self.counters),
            ),
            ReadsChoice::Racing { stragglers } => builder
                .with_footer_racing(true)
                .with_sleep(|_| Box::pin(std::future::ready(())))
                .with_straggler_quantile(stragglers.then_some(0.9)),
            ReadsChoice::Scripted(script) => builder.with_read_policy(
                self.store
                    .record_reads(ScriptedReads::new(script.clone()), &self.counters),
            ),
        };
        let (builder, pickable) = match config.policy() {
            PolicyChoice::Clock => (builder, None),
            PolicyChoice::Scripted(script) => {
                let script = script.clone();
                let pickable = Arc::new(PickableChunks::default());
                let shared = Arc::clone(&pickable);
                let builder = builder.with_placement_policy(move |sizes| {
                    ScriptedPolicy::new(sizes, script, shared, SpillMode::Scripted)
                });
                (builder, Some(pickable))
            }
        };
        self.cache = Some(builder.build()?);
        self.pickable = pickable;
        Ok(())
    }

    pub(super) fn cache(&self) -> &T4Caching {
        self.cache
            .as_ref()
            .expect("a cache, but while it is built again")
    }

    pub(super) async fn run_step(&mut self, step: usize, operation: &Op) {
        self.apply(step, operation).await;
        self.check_model().await;
        self.exercise_pinned_handles(step, operation).await;
        self.check_what_a_kill_keeps(operation).await;
        let in_use = CacheVerifier::wait_until_at_rest(self.cache(), Duration::from_secs(5))
            .unwrap_or_else(|error| {
                panic!("after {operation:?}, the cache is out of step: {error}")
            });
        self.check_policy_can_pick(&in_use, operation);
        self.check_counters();
        self.short_reads.clear();
    }

    fn retire_picks(&self, file: FileName) {
        if let Some(policy) = &self.pickable {
            policy.retire(&policy.versions_at(file.path_str().as_bytes()));
        }
    }

    fn check_counters(&self) {
        let stats = self.cache().stats();
        let expected = self.memory_blocks * BLOCK_SIZE;
        assert_eq!(stats.memory_capacity_bytes(), expected);
        if self.memory_blocks == 0 {
            assert_eq!(stats.memory_used_bytes(), 0);
            assert_eq!(stats.memory_pinned_bytes(), 0);
        }
        let snapshot = || self.cache().stats();
        let policy = self.pickable.as_deref();
        // The public race controls exclude the custom policy that records GETs.
        if matches!(self.config.reads(), ReadsChoice::Racing { .. }) {
            self.counters.check_evictions(snapshot, policy);
        } else {
            self.counters.check(snapshot, policy);
        }
    }

    pub(super) async fn run(&mut self, operations: &[Op]) {
        self.run_script(operations.iter().cloned().flat_map(script::Op::expand))
            .await;
        #[cfg(unix)]
        if let Some(last_restart) = operations
            .iter()
            .rfind(|op| matches!(op, Op::Restart { .. }))
        {
            self.verify_rotated_log_rejected_at_teardown(last_restart)
                .await;
        }
    }

    /// This replay compares one live owner and its socket client after each local mutation.
    /// It skips these operations so both roles have one exact, deterministic result.
    ///
    /// - `PutBehind` and `DeleteBehind` can leave each role with a different stale version.
    /// - `Copy` and `Rename` affect two paths. This replay checks one path per mutation.
    /// - `List` and `OpenListedHint` depend on each role's metadata history.
    /// - `GetAtOnce`, `RaceWriteAndObserve`, `GiveUp`, and `GiveUpWrite` depend on the schedule.
    /// - `Restart` and `Kill` can change the owner.
    #[cfg(all(test, unix))]
    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    pub(super) async fn run_shared(
        scenario: &Scenario,
        operations: &[script::Op],
        writes: Vec<WriteIdentity>,
        memory_blocks: [u64; 2],
    ) {
        let mut harness = Self::unbuilt(scenario, writes, memory_blocks[0], None);
        let dir = harness.dir.as_ref().unwrap().path();
        let counters = [Arc::default(), Arc::default()];
        let build = |role: usize| {
            let mut builder = T4Caching::builder(Arc::<RaceStore>::clone(&harness.store))
                .with_read_policy(
                    harness
                        .store
                        .record_reads(FetchRuns::default(), &counters[role]),
                )
                .with_bypass_below(scenario.config().bypass_below())
                .with_memory_capacity(memory_blocks[role] * BLOCK_SIZE)
                .with_zero_copy_min_bytes(scenario.config().zero_copy_min_bytes())
                .with_disk_file(dir.join("cache"), 4 * BLOCK_SIZE)
                .with_log_file(dir.join("cache.log"))
                .with_direct_io(false)
                .with_multiprocess_sharing()
                .with_write_through(64 << 20);
            if let Some(limit) = scenario.config().merged_up_to() {
                builder = builder.with_waiting_gets_merged(limit);
            }
            builder.build().unwrap()
        };
        let roles = [build(0), build(1)];
        let check_counters = || {
            for (counter, cache) in counters.iter().zip(&roles) {
                counter.check(|| cache.stats(), None);
            }
        };
        for (step, op) in operations.iter().enumerate() {
            check_counters();
            let writer = step % 2;
            harness.cache = Some(roles[writer].clone());
            let script::Op::Store(op) = op else {
                harness.invalidate(op, &roles).await;
                continue;
            };
            let file = match *op {
                Op::Put { file, .. } | Op::PutMultipart { file, .. } | Op::Delete { file } => file,
                Op::Get(_) | Op::Head { .. } | Op::ConditionalGet { .. } | Op::GetRanges { .. } => {
                    harness.apply(step, op).await;
                    harness.check_short_reads(&roles[0], op);
                    continue;
                }
                _ => continue,
            };
            let previous_tag = harness.model.file(file).current_etag().map(str::to_owned);
            harness.apply(step, op).await;
            harness.check_model().await;
            let path = StoreAdapter::path(file);
            let content = harness.model.file(file).current();
            let size = content.map(ObjectContent::size);
            // Only the owner admits writes. A client retires the old version on both sides.
            for cache in &roles {
                assert_eq!(
                    cache.known_size(&path).await,
                    if writer == 0 { size } else { None }
                );
            }
            for (role, cache) in roles.iter().enumerate() {
                harness.cache = Some(cache.clone());
                // A conditional HEAD refreshes this role's metadata. Pin an identical
                // overwrite first so the other role can still return the earlier time.
                let pinned = if role != writer
                    && content.is_some()
                    && harness.model.file(file).current_etag() == previous_tag.as_deref()
                {
                    Some(cache.open(&path).await.unwrap())
                } else {
                    None
                };
                harness
                    .conditional(file, &ByteRange::Full, true, false, true)
                    .await;
                harness
                    .conditional(file, &ByteRange::Full, false, true, true)
                    .await;
                harness
                    .conditional(file, &ByteRange::Full, false, false, false)
                    .await;
                let Some(version) = content else {
                    harness
                        .conditional(file, &ByteRange::Full, false, true, false)
                        .await;
                    assert!(matches!(
                        cache.open(&path).await,
                        Err(object_store::Error::NotFound { .. })
                    ));
                    continue;
                };
                let handle = match pinned {
                    Some(handle) => handle,
                    None => cache.open(&path).await.unwrap(),
                };
                let expected = harness.store.head(&path).await.unwrap();
                harness.assert_cached_meta(file, handle.meta(), &expected);
                if let Some(size) = size.filter(|size| *size > 0) {
                    let range = 0..size.min(PAGE_SIZE);
                    let intent = PathReadResult::intent(step);
                    let bypass = intent == Some(t4::ReadIntent::Bypass)
                        || (range.end < scenario.config().bypass_below()
                            && intent != Some(t4::ReadIntent::Warm));
                    let cold = bypass && roles[0].known_size(&path).await.is_none();
                    let bytes = handle.read(range.clone(), intent).await.unwrap();
                    assert_eq!(bytes, version.bytes(range.clone()));
                    harness.retain_short(&bytes);
                    let hit = handle.try_read_memory(range.clone());
                    if cold {
                        assert!(hit.is_none(), "cold bypass filled memory at step {step}");
                        assert_eq!(
                            roles[0].known_size(&path).await,
                            None,
                            "cold bypass admitted {path} at step {step}"
                        );
                    } else {
                        assert_eq!(hit, (role == 0 && memory_blocks[0] > 0).then_some(bytes));
                        assert_eq!(cache.known_size(&path).await, Some(size));
                    }
                }
                harness
                    .check_shared_batches(file, version.size(), step)
                    .await;
                // A full If-Match GET can warm the block before the small read.
                harness
                    .conditional(file, &ByteRange::Full, false, true, false)
                    .await;
            }
            harness.check_short_reads(&roles[0], op);
        }
        check_counters();
        let [owner, survivor] = roles;
        harness.cache = Some(survivor.clone());
        owner.shutdown().await.unwrap();
        drop(owner);
        let path = StoreAdapter::path(FileName::new(0));
        for _ in 0..2 {
            survivor.known_size(&path).await;
        }
        assert_eq!(survivor.stats().mode(), t4::CacheMode::SharedOwner);
        let live = harness
            .model
            .files()
            .find_map(|(file, state)| state.current().map(|v| (file, v)));
        if let Some((file, version)) = live {
            harness
                .check_shared_batches(file, version.size(), operations.len())
                .await;
        }
        survivor.shutdown().await.unwrap();
    }

    /// Each block a build after a kill now would serve from disk is the block's own.
    async fn check_what_a_kill_keeps(&self, after: &Op) {
        let model = &self.model;
        let expected = |path: &[u8], e_tag: &str, size: u64, range: Range<u64>| {
            model
                .expected_version_bytes(path, e_tag, size, range)
                .map(Bytes::from)
        };
        if let Err(error) = I::check_what_a_kill_keeps(self.cache(), &expected).await {
            panic!("after {after:?}, a build after a kill: {error}");
        }
    }

    /// The cache gives each victim it doesn't free back to the policy.
    fn check_policy_can_pick(&self, in_use: &[(Tier, ChunkId)], after: &Op) {
        let Some(pickable) = &self.pickable else {
            return;
        };
        for &(tier, chunk) in in_use {
            assert!(
                pickable.of(tier).contains_key(&chunk.index()),
                "after {after:?}, {chunk:?} in {tier:?} holds a block the policy can't pick"
            );
        }
    }

    /// A pinned span pauses while HEAD adds attributes and the origin deletes the object.
    #[cfg(test)]
    pub(super) async fn check_untagged_delete(
        scenario: &Scenario,
        file: FileName,
        size: t4_models::FileSize,
        spans: &[Range<u64>],
    ) {
        let mut harness = Self::with_writes(scenario, vec![WriteIdentity::Version]);
        harness.apply(0, &Op::PutBehind { file, size }).await;
        let path = StoreAdapter::path(file);
        let cache = harness.cache().clone();
        let listed: Vec<_> = cache.list(None).try_collect().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert!(listed[0].e_tag.is_none() && listed[0].version.is_some());
        harness.observe_list_entry(0, &listed[0]);

        let mut read = pin!(cache.get_ranges(&path, spans));
        assert!(Self::poll_budget(read.as_mut(), 1).is_none());
        assert_eq!(cache.head(&path).await.unwrap(), listed[0]);
        harness.apply(1, &Op::DeleteBehind { file }).await;
        let Err(object_store::Error::Generic {
            store: "retry HEAD",
            source,
        }) = read.await
        else {
            panic!("expected a transient HEAD error");
        };
        harness
            .model
            .observe_missing_version(file, &source.to_string(), spans);
        harness.apply(2, &Op::Head { file }).await;
    }

    fn retain_short(&mut self, bytes: &Bytes) {
        if bytes.len() < self.config.zero_copy_min_bytes() {
            self.short_reads.push(bytes.clone());
        }
    }

    #[cfg(all(test, unix))]
    fn check_short_reads(&mut self, owner: &T4Caching, op: &Op) {
        if !self.short_reads.is_empty() {
            CacheVerifier::wait_until_at_rest(owner, Duration::from_secs(5))
                .unwrap_or_else(|error| panic!("short read pinned a chunk after {op:?}: {error}"));
        }
        self.short_reads.clear();
    }

    #[cfg(all(test, unix))]
    async fn check_shared_batches(&mut self, file: FileName, size: u64, step: usize) {
        let tail = size.saturating_sub(13)..u64::MAX;
        let middle = (BLOCK_SIZE / 2).min(size.saturating_sub(1));
        for spans in [
            vec![],
            vec![tail.clone(), 0..9, 1..7, middle..middle + 1, tail],
            vec![0..9, size..u64::MAX],
            vec![0..9, 4..4],
            vec![0..9, u64::MAX..size],
        ] {
            self.check_range_surfaces(file, &spans, step).await;
        }
    }

    /// These probes use a stationary version after a local write.
    #[cfg(test)]
    pub(super) async fn check_range_surfaces(
        &mut self,
        file: FileName,
        spans: &[Range<u64>],
        step: usize,
    ) {
        let path = StoreAdapter::path(file);
        let version = self.model.file(file).current().unwrap();
        let expected: Option<Vec<_>> = spans
            .iter()
            .map(|r| ByteRange::Bounded(r.clone()).resolve(version.size()))
            .collect();
        let opened = self.cache().open(&path).await.unwrap();
        let listed = self
            .cache()
            .open_listed(self.store.head(&path).await.unwrap());
        let intent = PathReadResult::intent(step);
        for result in [
            opened.read_ranges(spans, intent).await,
            listed.read_ranges(spans, intent).await,
            self.cache().get_ranges(&path, spans).await,
        ] {
            if let Some(expected) = &expected {
                let parts = result.unwrap();
                assert_eq!(parts.len(), expected.len());
                for (part, range) in parts.iter().zip(expected) {
                    PageAlignment::assert_offset(part, range.start, "range batch");
                    assert_same_bytes(part, &version.bytes(range.clone()));
                    self.retain_short(part);
                }
            } else {
                assert_eq!(
                    store_error_kind!(&result.unwrap_err()),
                    StoreErrorKind::InvalidRange
                );
            }
        }
    }

    async fn check_ranges(&mut self, file: FileName, spans: &[Range<u64>]) {
        let answer = self
            .cache()
            .get_ranges(&StoreAdapter::path(file), spans)
            .await;
        self.check_range_answer(file, spans, answer);
    }

    fn check_range_answer(
        &mut self,
        file: FileName,
        spans: &[Range<u64>],
        answer: object_store::Result<Vec<Bytes>>,
    ) {
        if spans.is_empty() {
            assert!(answer.unwrap().is_empty());
            return;
        }
        if let Ok(parts) = &answer {
            for part in parts {
                self.retain_short(part);
            }
        }
        if let Err(object_store::Error::Generic {
            store: "retry HEAD",
            source,
        }) = &answer
        {
            self.model
                .observe_missing_version(file, &source.to_string(), spans);
            return;
        }
        let matches = |candidate: Option<ObjectContent>| {
            let Some(version) = candidate else {
                return matches!(answer, Err(object_store::Error::NotFound { .. }));
            };
            let ranges: Option<Vec<_>> = spans
                .iter()
                .map(|span| ByteRange::Bounded(span.clone()).resolve(version.size()))
                .collect();
            match (&answer, ranges) {
                (Ok(parts), Some(ranges)) => {
                    parts.len() == ranges.len()
                        && parts
                            .iter()
                            .zip(ranges)
                            .all(|(part, range)| *part == version.bytes(range))
                }
                (Err(err), None) => store_error_kind!(err) == StoreErrorKind::InvalidRange,
                _ => false,
            }
        };
        let state = self.model.file(file);
        let mut allowed = state
            .readable_for_spans(spans)
            .filter(|candidate| matches(*candidate));
        let first = allowed
            .next()
            .expect("one readable version must explain all ranges");
        let unique = allowed.next().is_none();
        drop(allowed);
        if first.is_none() {
            self.model.observe_not_found(file);
        } else if first == state.current() {
            if !unique {
                self.model.mark_observed(file);
            } else if answer.is_ok() {
                self.model.observe_current_ranges(file, spans);
            } else {
                self.model.observe_current(file, true);
            }
        }
    }

    fn assert_cached_meta(&self, file: FileName, got: &ObjectMeta, expected: &ObjectMeta) {
        StoreAdapter::assert_meta_second(&self.model, file, got);
        // Identical writes share a strong tag. A cache hit can retain the earlier time.
        if expected
            .e_tag
            .as_deref()
            .is_some_and(|tag| tag.starts_with(WriteIdentity::CONTENT_TAG_PREFIX))
            && got.e_tag == expected.e_tag
        {
            assert!(got.last_modified <= expected.last_modified);
            assert!(
                self.store.committed_time(got),
                "unknown time for content tag: {got:?}"
            );
            assert_eq!(
                (got.location.as_ref(), got.size, &got.e_tag, &got.version),
                (
                    expected.location.as_ref(),
                    expected.size,
                    &expected.e_tag,
                    &expected.version
                )
            );
        } else {
            assert_eq!(got, expected);
        }
    }

    async fn conditional(
        &mut self,
        file: FileName,
        range: &ByteRange,
        head: bool,
        if_match: bool,
        stale: bool,
    ) {
        let path = StoreAdapter::path(file);
        let state = self.model.file(file);
        let tag = if stale {
            state.stale_hint().map(|(tag, _)| tag)
        } else {
            state.current_etag()
        }
        .unwrap_or("never-written")
        .to_owned();
        let opts = GetOptions {
            head,
            range: StoreAdapter::get_range(range),
            if_match: if_match.then(|| tag.clone()),
            if_none_match: (!if_match).then(|| tag.clone()),
            ..Default::default()
        };
        let expected = self.store.get_opts(&path, opts.clone()).await;
        let answer = self.cache().get_opts(&path, opts.clone()).await;
        let pinned = !head && if_match && self.model.allows_stale_if_match(file, range, &tag);
        match answer {
            Ok(got) => {
                opts.check_preconditions(&got.meta).unwrap();
                let version = if pinned {
                    assert_eq!(got.meta.e_tag.as_ref(), Some(&tag));
                    self.model.version(path.as_ref(), &tag).unwrap()
                } else {
                    let expected = expected.unwrap().meta;
                    if !head && if_match {
                        self.assert_cached_meta(file, &got.meta, &expected);
                    } else {
                        assert_eq!(got.meta, expected);
                    }
                    state.current().unwrap()
                };
                assert_eq!(got.meta.size, version.size());
                let resolved = range.resolve(version.size()).unwrap();
                assert_eq!(got.range, resolved);
                if !head {
                    let bytes = got.bytes().await.unwrap();
                    assert_same_bytes(&bytes, &version.bytes(resolved));
                    self.retain_short(&bytes);
                }
                if pinned {
                    self.model.observe_refresh(file, &tag);
                } else {
                    self.model.observe_current(file, true);
                }
            }
            Err(error) => {
                let kind = store_error_kind!(&error);
                let invalid = kind == StoreErrorKind::InvalidRange;
                if pinned
                    && invalid
                    && range
                        .resolve(self.model.version(path.as_ref(), &tag).unwrap().size())
                        .is_none()
                {
                    return;
                }
                let expected = expected.unwrap_err();
                StoreErrorKind::assert_same(&expected, &error);
                if matches!(error, object_store::Error::Generic { .. }) {
                    assert!(invalid);
                }
                if kind == StoreErrorKind::NotFound {
                    self.model.observe_not_found(file);
                } else if kind == StoreErrorKind::Precondition && if_match {
                    self.model.observe_precondition(file, &tag);
                } else if kind == StoreErrorKind::NotModified {
                    self.model.observe_not_modified(file, &tag);
                }
            }
        }
    }

    /// Take caller pins immediately before teardown. Other steps check quiescence with no pins.
    async fn retain_slices(&mut self) -> Vec<(Bytes, Vec<u8>, u64)> {
        let mut pins = Vec::new();
        for index in 0..FileName::COUNT {
            let file = FileName::new(index);
            let state = self.model.file(file);
            let Some(version) = state.current() else {
                continue;
            };
            if version.size() == 0 || !state.stale().is_empty() {
                continue;
            }
            let handle = self.cache().open(&StoreAdapter::path(file)).await.unwrap();
            assert_eq!(handle.meta().e_tag.as_deref(), state.current_etag());
            let start = (version.size() - 1).min(37);
            let range = start..version.size().min(start + PAGE_SIZE);
            let bytes = handle.read(range.clone(), None).await.unwrap();
            assert_eq!(handle.meta().version.as_deref(), state.current_version());
            self.model.observe_current(file, true);
            pins.push((bytes, version.bytes(range), start));
            if pins.len() == 4 {
                break;
            }
        }
        pins
    }

    #[cfg(unix)]
    fn snapshot_log(&self) -> Option<std::path::PathBuf> {
        let dir = self.dir.as_ref()?.path();
        let log = dir.join(format!("cache{}.log", self.config.disk_files().primary()));
        if !self.config.with_log() || !log.try_exists().unwrap() {
            return None;
        }
        let stale = dir.join("stale.log");
        if stale.try_exists().unwrap() {
            std::fs::remove_file(&stale).unwrap();
        }
        std::fs::hard_link(log, &stale).unwrap();
        Some(stale)
    }

    /// Verifies at scenario teardown (so mid-run `Op::Restart` steps stay warm) that a clean
    /// reopen restores warm disk blocks while rotating `CacheFileOwner`, causing a subsequent
    /// reopen against the pre-rotation hard-linked `stale.log` to start completely cold.
    #[cfg(unix)]
    async fn verify_rotated_log_rejected_at_teardown(&mut self, operation: &Op) {
        if !self.config.with_log() || self.dir.is_none() {
            return;
        }
        self.pinned.clear();
        self.cache().shutdown().await.unwrap();
        self.cache = None;
        let Some(stale) = self.snapshot_log() else {
            self.build().unwrap();
            return;
        };
        self.build().unwrap();
        self.model.restart_on(self.config.disk_files().primary());
        // Check the warm replay before the probe. A copy of a disk file changes its inode
        // and masks an owner mismatch, so release the locks at teardown and reuse the files.
        self.check_what_a_kill_keeps(operation).await;
        for (bytes, expected, start) in self.retain_slices().await {
            PageAlignment::assert_offset(&bytes, start, "warm replay");
            assert_eq!(bytes, expected);
        }
        self.check_counters();
        self.cache = None;
        let dir = self.dir.as_ref().unwrap().path();
        let mut builder = T4Caching::builder(Arc::<RaceStore>::clone(&self.store))
            .with_memory_capacity(self.memory_blocks * BLOCK_SIZE)
            .with_direct_io(false)
            .with_log_file(stale);
        for &file in self.config.disk_files().indices() {
            builder = builder.with_disk_file(
                dir.join(format!("cache{file}")),
                self.config.disk_blocks() * BLOCK_SIZE,
            );
        }
        let probe = builder.build().unwrap();
        for (file, _) in self.model.files() {
            assert_eq!(
                probe.known_size(&StoreAdapter::path(file)).await,
                None,
                "stale log restored {file:?}"
            );
        }
        I::check_what_a_kill_keeps(&probe, &|_, _, _, _| None)
            .await
            .unwrap();
    }

    async fn restart(&mut self, operation: &Op, on: Option<&t4_models::CacheFileNames>) {
        let kill = matches!(operation, Op::Kill { .. });
        let pins = self.retain_slices().await;
        if kill {
            CacheVerifier::abandon_persistence(self.cache());
        } else {
            self.cache().shutdown().await.unwrap();
            // A forwarded conditional read retires a superseded path even after the disk closes.
            let file = self
                .model
                .files()
                .find(|(_, state)| !state.stale().is_empty())
                .map_or_else(|| FileName::new(0), |(file, _)| file);
            self.conditional(file, &ByteRange::Full, false, false, true)
                .await;
        }
        self.check_counters();
        self.pinned.clear();
        self.cache = None;
        if let Some(on) = on {
            self.config.set_disk_files(on.clone());
        }
        self.build().unwrap();
        self.model.restart_on(self.config.disk_files().primary());
        for (bytes, expected, start) in pins {
            PageAlignment::assert_offset(&bytes, start, "retained across cache teardown");
            assert_eq!(bytes, expected);
        }
    }

    async fn multipart(
        &self,
        path: &Path,
        content: ObjectContent,
    ) -> object_store::Result<PutResult> {
        let bytes = Bytes::from(content.whole_bytes());
        let half = bytes.len() / 2;
        let mut upload = self.cache().put_multipart(path).await?;
        upload.put_part(bytes.slice(..half).into()).await?;
        upload.put_part(bytes.slice(half..).into()).await?;
        upload.complete().await
    }

    fn poll_budget<F: Future>(future: F, polls: u8) -> Option<F::Output> {
        let mut future = pin!(future);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..polls {
            if let Poll::Ready(answer) = future.as_mut().poll(&mut cx) {
                return Some(answer);
            }
        }
        None
    }

    async fn cancel_write(
        &mut self,
        file: FileName,
        content: ObjectContent,
        multipart: bool,
        polls: u8,
    ) {
        let path = StoreAdapter::path(file);
        let before = self.store.head(&path).await;
        let completed = if multipart {
            Self::poll_budget(self.multipart(&path, content), polls)
        } else {
            let opts = RaceStore::put_options(false);
            Self::poll_budget(
                self.cache()
                    .put_opts(&path, StoreAdapter::payload(content), opts),
                polls,
            )
        };
        assert!(completed.is_none(), "write completed before cancellation");
        match (before, self.store.head(&path).await) {
            (Ok(old), Ok(now)) => assert_eq!(old, now),
            (
                Err(object_store::Error::NotFound { .. }),
                Err(object_store::Error::NotFound { .. }),
            ) => {}
            pair => panic!("canceled write changed the store: {pair:?}"),
        }
        let read = ReadRequest::new(file, ByteRange::Full);
        let answer = PathReadResult::read(&read, self.cache(), 0).await;
        self.check_answer(&read, &answer);
        self.retire_after_read(&read, &answer);
    }

    #[expect(
        clippy::cognitive_complexity,
        reason = "The match covers every operation in the scenario."
    )]
    pub(super) async fn apply(&mut self, step: usize, operation: &Op) {
        match operation {
            &Op::Put { file, size }
            | &Op::PutBehind { file, size }
            | &Op::PutMultipart { file, size } => {
                let path = StoreAdapter::path(file);
                let content = size.content(self.model.file(file).current());
                let behind = matches!(operation, Op::PutBehind { .. });
                // A successful local put can admit its replacement before it returns.
                let prior = self
                    .pickable
                    .as_ref()
                    .map(|policy| policy.versions_at(path.as_ref().as_bytes()));
                let result = if matches!(operation, Op::PutMultipart { .. }) {
                    self.multipart(&path, content).await.unwrap()
                } else {
                    let identity = self.writes.next().unwrap_or_default();
                    let store: &dyn ObjectStore = if behind {
                        self.store.as_ref()
                    } else {
                        self.cache()
                    };
                    let mut opts = PutOptions::default();
                    opts.extensions.insert(identity);
                    let result = store
                        .put_opts(&path, StoreAdapter::payload(content), opts)
                        .await
                        .unwrap();
                    assert_eq!(
                        result.e_tag.is_some(),
                        !matches!(identity, WriteIdentity::Version | WriteIdentity::Untagged)
                    );
                    assert_eq!(
                        result.version.is_some(),
                        matches!(identity, WriteIdentity::Version)
                    );
                    result
                };
                if behind {
                    self.model.write_behind(file, Some(content));
                } else {
                    if let (Some(policy), Some(ids)) = (&self.pickable, prior) {
                        policy.retire(&ids);
                    }
                    self.model.write_through(file, Some(content));
                }
                let meta = self.store.snapshot(&path).await.unwrap();
                assert_eq!(result.e_tag, meta.e_tag);
                assert_eq!(result.version, meta.version);
                StoreAdapter::bind_commit(&mut self.model, file, &meta);
            }
            &Op::GiveUpWrite {
                file,
                size,
                multipart,
                polls,
            } => {
                let content = self.model.next_content(size);
                self.cancel_write(file, content, multipart, polls).await;
            }
            &Op::Delete { file } => {
                self.cache()
                    .delete(&StoreAdapter::path(file))
                    .await
                    .unwrap();
                self.retire_picks(file);
                self.model.write_through(file, None);
            }
            &Op::DeleteBehind { file } => {
                self.store.delete(&StoreAdapter::path(file)).await.unwrap();
                self.model.write_behind(file, None);
            }
            &Op::Copy { from, to } | &Op::Rename { from, to } => {
                let rename = matches!(operation, Op::Rename { .. });
                let (source, dest) = (StoreAdapter::path(from), StoreAdapter::path(to));
                // A fork preserves the pre-operation state even for a rename to the same path.
                let reference = self.store.fork();
                let mutate =
                    async |store: &dyn ObjectStore, create_only| match (rename, create_only) {
                        (false, false) => store.copy(&source, &dest).await,
                        (false, true) => store.copy_if_not_exists(&source, &dest).await,
                        (true, false) => store.rename(&source, &dest).await,
                        (true, true) => store.rename_if_not_exists(&source, &dest).await,
                    };
                let mut create_only = step.is_multiple_of(2);
                let succeeded = loop {
                    let expected = mutate(&reference, create_only).await;
                    let actual = mutate(self.cache(), create_only).await;
                    match (expected, actual) {
                        (Ok(()), Ok(())) => break true,
                        (Err(expected), Err(actual)) => {
                            StoreErrorKind::assert_same(&expected, &actual);
                            if create_only
                                && matches!(expected, object_store::Error::AlreadyExists { .. })
                            {
                                create_only = false;
                                continue;
                            }
                            assert!(matches!(expected, object_store::Error::NotFound { .. }));
                            break false;
                        }
                        pair => panic!("store and cache disagree on {operation:?}: {pair:?}"),
                    }
                };
                assert!(if rename {
                    self.model.apply_rename(from, to, succeeded)
                } else {
                    self.model.apply_copy(from, to, succeeded)
                });
                if succeeded {
                    self.retire_picks(to);
                    if rename {
                        self.retire_picks(from);
                    }
                }
                if succeeded && self.model.file(to).current().is_some() {
                    let meta = self.store.snapshot(&dest).await.unwrap();
                    StoreAdapter::bind_commit(&mut self.model, to, &meta);
                }
            }
            Op::GetRanges { file, spans } => self.check_ranges(*file, spans).await,
            Op::ConditionalGet {
                file,
                range,
                head,
                cond,
            } => {
                self.conditional(*file, range, *head, cond.if_match(), cond.stale())
                    .await
            }
            &Op::RaceWriteAndObserve {
                file,
                size,
                observe,
                after_commit,
            } => {
                let content = size.content(self.model.file(file).current());
                self.race(file, content, observe.operation(file), after_commit)
                    .await;
            }
            &Op::List { delimited, prefix } => {
                let prefix = prefix.then(|| StoreAdapter::path(FileName::new(0)));
                let objects = if delimited {
                    let listed = self
                        .cache()
                        .list_with_delimiter(prefix.as_ref())
                        .await
                        .unwrap();
                    assert!(listed.common_prefixes.is_empty());
                    listed.objects
                } else {
                    self.cache()
                        .list(prefix.as_ref())
                        .try_collect()
                        .await
                        .unwrap()
                };
                let expected: Vec<_> = self
                    .store
                    .list(prefix.as_ref())
                    .try_collect()
                    .await
                    .unwrap();
                assert_eq!(objects, expected);
                for (index, meta) in objects.iter().enumerate() {
                    self.observe_list_entry(index, meta);
                }
            }
            &Op::OpenListedHint { file, kind } => {
                let path = StoreAdapter::path(file);
                let Ok(mut meta) = self.store.head(&path).await else {
                    return;
                };
                if kind.stale() {
                    meta.version = None;
                    if let Some((tag, size)) = self.model.file(file).stale_hint() {
                        meta.e_tag = Some(tag.to_owned());
                        meta.size = size;
                    } else {
                        meta.e_tag = Some("never-written".into());
                        meta.size = meta.size.max(1);
                    }
                } else if kind.wrong_size() {
                    if meta.size == 0 {
                        return;
                    }
                    // Keep every planned block inside the real file. Otherwise a widened
                    // GET can start past EOF and fail before the store returns metadata.
                    meta.size = if meta.size == 1 { 2 } else { meta.size - 1 };
                } else if kind.weak() {
                    meta.e_tag = Some("W/\"listed\"".into());
                } else if kind.untagged() {
                    meta.e_tag = None;
                }
                let handle = self.cache().open_listed(meta.clone());
                self.model
                    .observe_open_listed_hint(file, meta.e_tag.as_deref(), meta.size);
                assert_eq!(handle.meta().e_tag, meta.e_tag);
                assert_eq!(handle.meta().size, meta.size);
                let span = 0..PAGE_SIZE;
                let hit = handle.try_read_memory(span.clone());
                let result = self.handle_batch(file, &handle, span.clone(), step).await;
                let outcome = Self::handle_outcome(result, span.start);
                if let ReadOutcome::Bytes { bytes, .. } = &outcome {
                    self.retain_short(bytes);
                }
                if Self::strong_tag(&handle).is_none() {
                    assert!(hit.is_none());
                    assert!(
                        self.model
                            .allows_unpinned_read(file, meta.size, span, &outcome)
                    );
                    if matches!(outcome, ReadOutcome::Bytes { .. }) {
                        self.model.observe_current(file, true);
                    }
                } else if kind.wrong_size() || meta.e_tag.as_deref() == Some("never-written") {
                    assert!(hit.is_none());
                    assert!(
                        matches!(outcome, ReadOutcome::Precondition),
                        "{kind:?}: {meta:?} {outcome:?}, state {:?}",
                        self.model.file(file)
                    );
                } else if let Some(tag) = meta.e_tag {
                    assert!(self.model.allows_pinned_memory_hit(
                        file,
                        &tag,
                        span.clone(),
                        hit.as_deref()
                    ));
                    assert!(self.model.allows_pinned_read(
                        file,
                        &tag,
                        &ByteRange::Bounded(span),
                        &outcome
                    ));
                    self.model.observe_pinned_error(file, &tag, &outcome);
                    if !kind.stale() && matches!(outcome, ReadOutcome::Bytes { .. }) {
                        self.model.mark_observed(file);
                    }
                }
            }
            &Op::Head { file } => {
                let head = self.cache().head(&StoreAdapter::path(file)).await;
                match head {
                    Ok(meta) => {
                        self.observe_open(file, &meta);
                    }
                    Err(error) => {
                        assert!(
                            matches!(error, object_store::Error::NotFound { .. }),
                            "{file:?}: head returned unexpected error ({error:?}), the model {:?}",
                            self.model.file(file)
                        );
                        assert!(
                            self.model.allows_head_size(file, None),
                            "{file:?}: head failed ({error:?}), the model {:?}",
                            self.model.file(file)
                        );
                        self.model.observe_not_found(file);
                    }
                }
            }
            Op::Get(read) => {
                let result = PathReadResult::read(read, self.cache(), step).await;
                self.check_answer(read, &result);
                self.retire_after_read(read, &result);
            }
            Op::GiveUp {
                read,
                polls,
                surface,
            } if *surface != ReadSurface::Single => {
                let file = read.file();
                let path = StoreAdapter::path(file);
                let span = match read.range() {
                    ByteRange::Bounded(range) => range.clone(),
                    _ => 2 * PAGE_SIZE..2 * PAGE_SIZE + 1,
                };
                if *surface == ReadSurface::Ranges {
                    let spans = [span, 0..1];
                    let future = self.cache().get_ranges(&path, &spans);
                    if let Some(answer) = Self::poll_budget(future, *polls) {
                        self.check_range_answer(file, &spans, answer);
                    } else {
                        self.model.mark_observed(file);
                    }
                } else {
                    let handle = match self.cache().open(&path).await {
                        Ok(handle) => handle,
                        Err(error) => {
                            assert!(matches!(error, object_store::Error::NotFound { .. }));
                            assert!(self.model.allows_head_size(file, None));
                            self.model.observe_not_found(file);
                            return;
                        }
                    };
                    self.observe_open(file, handle.meta());
                    let future = self.handle_batch(file, &handle, span.clone(), step);
                    if let Some(answer) = Self::poll_budget(future, *polls) {
                        let outcome = Self::handle_outcome(answer, span.start);
                        if let Some(tag) = Self::strong_tag(&handle) {
                            assert!(self.model.allows_pinned_read(
                                file,
                                tag,
                                &ByteRange::Bounded(span),
                                &outcome
                            ));
                            self.model.observe_pinned_error(file, tag, &outcome);
                        } else {
                            assert!(self.model.allows_unpinned_read(
                                file,
                                handle.meta().size,
                                span,
                                &outcome
                            ));
                        }
                    } else {
                        self.model.mark_observed(file);
                    }
                }
            }
            Op::GiveUp { read, polls, .. } => {
                let completed =
                    Self::poll_budget(PathReadResult::read(read, self.cache(), step), *polls);
                if let Some(result) = completed {
                    self.check_answer(read, &result);
                    self.retire_after_read(read, &result);
                } else {
                    self.model.mark_observed(read.file());
                }
            }
            Op::Restart { on } | Op::Kill { on } => {
                self.restart(operation, on.as_ref()).await;
            }
            Op::GetAtOnce(reads) => {
                let results = join_all(
                    reads
                        .iter()
                        .map(|read| PathReadResult::read(read, self.cache(), step)),
                )
                .await;
                for (read, result) in reads.iter().zip(&results) {
                    self.check_answer(read, result);
                }
                for (read, result) in reads.iter().zip(&results) {
                    self.retire_after_read(read, result);
                }
            }
        }
    }

    pub(super) fn observe_open(&mut self, file: FileName, meta: &ObjectMeta) {
        assert_eq!(meta.location, StoreAdapter::path(file));
        StoreAdapter::assert_meta_second(&self.model, file, meta);
        self.model.observe_open(
            file,
            meta.size,
            meta.e_tag.as_deref(),
            meta.version.as_deref(),
        );
    }

    fn observe_list_entry(&mut self, index: usize, meta: &ObjectMeta) {
        let file = FileName::from_path_str(meta.location.as_ref()).unwrap();
        let state = self.model.file(file);
        assert_eq!(meta.size, state.current().unwrap().size());
        let omit = self.store.lists_without_tags();
        let tag = if omit { None } else { state.current_etag() };
        assert_eq!(meta.e_tag.as_deref(), tag);
        assert_eq!(meta.version.as_deref(), state.current_version());
        let retires = self.list_retires_blocks(index);
        if omit {
            self.model.observe_untagged_list(file, retires);
        } else {
            self.model.observe_current_listed(file, retires);
        }
    }

    // A LIST can update the FIFO head, then evict it. Only a later entry can hit the fence.
    pub(super) fn list_retires_blocks(&self, index: usize) -> bool {
        self.config
            .max_tracked_paths()
            .is_none_or(|cap| cap >= self.config.active_file_count() || (index < 2 && index < cap))
    }

    pub(super) fn check_answer(&self, read: &ReadRequest, result: &PathReadResult) {
        self.check_answer_with_etag_requirement(read, result, true);
    }

    pub(super) fn check_answer_with_etag_requirement(
        &self,
        read: &ReadRequest,
        result: &PathReadResult,
        require_etag: bool,
    ) {
        result.check(&self.model, read, require_etag);
    }

    fn retire_after_read(&mut self, read: &ReadRequest, result: &PathReadResult) {
        if let Some(bytes) = result.bytes() {
            self.retain_short(bytes);
        }
        result.retire_after_read(&mut self.model, read);
    }

    /// The harness's own check, so any other failure is the cache's.
    async fn check_model(&self) {
        for index in 0..FileName::COUNT {
            let file = FileName::new(index);
            let path = StoreAdapter::path(file);
            let expected = self.model.file(file).current().map(ObjectContent::size);
            match self.store.head(&path).await {
                Ok(meta) => {
                    assert_eq!(Some(meta.size), expected, "{path}");
                    let state = self.model.file(file);
                    assert_eq!(state.current_etag(), meta.e_tag.as_deref());
                    assert_eq!(state.current_version(), meta.version.as_deref());
                }
                Err(object_store::Error::NotFound { .. }) => assert_eq!(expected, None, "{path}"),
                Err(error) => panic!("head of {path} failed: {error}"),
            }
        }
    }

    fn strong_tag(handle: &FileHandle) -> Option<&str> {
        handle
            .meta()
            .e_tag
            .as_deref()
            .filter(|tag| !tag.starts_with("W/"))
    }

    fn handle_outcome(result: object_store::Result<Bytes>, start: u64) -> ReadOutcome<Bytes> {
        match result {
            Ok(bytes) => {
                PageAlignment::assert_offset(&bytes, start, "handle read");
                ReadOutcome::Bytes {
                    range: start..start + bytes.len() as u64,
                    bytes,
                }
            }
            Err(error) => store_error_kind!(&error).into(),
        }
    }

    async fn handle_batch(
        &self,
        file: FileName,
        handle: &FileHandle,
        probe: Range<u64>,
        step: usize,
    ) -> object_store::Result<Bytes> {
        // A weak handle can outlive a truncate. Keep its error attributable to the probe.
        let tag = Self::strong_tag(handle);
        let last = handle.meta().size.saturating_sub(1);
        let other = if tag.is_some()
            || self
                .model
                .file(file)
                .current()
                .is_some_and(|current| current.size() > last)
        {
            last..last + 1
        } else {
            probe.clone()
        };
        let spans = [probe.clone(), other.clone(), probe];
        let parts = handle
            .read_ranges(&spans, PathReadResult::intent(step))
            .await?;
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0], parts[2]);
        for (part, span) in parts.iter().zip(&spans) {
            PageAlignment::assert_offset(part, span.start, "handle batch");
        }
        let answer = Self::handle_outcome(Ok(parts[1].clone()), other.start);
        if let Some(tag) = tag {
            assert!(
                self.model
                    .allows_pinned_read(file, tag, &ByteRange::Bounded(other), &answer)
            );
        } else {
            assert!(
                self.model
                    .allows_unpinned_read(file, handle.meta().size, other, &answer)
            );
        }
        Ok(parts[0].clone())
    }

    /// Check fresh and retained handles against each pinned version.
    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    async fn exercise_pinned_handles(&mut self, step: usize, operation: &Op) {
        if step.is_multiple_of(3) {
            for index in 0..self.config.active_file_count() {
                let file = FileName::new(index);
                match self.cache().open(&StoreAdapter::path(file)).await {
                    Ok(handle) => {
                        self.observe_open(file, handle.meta());
                    }
                    Err(error) => {
                        assert!(
                            matches!(error, object_store::Error::NotFound { .. }),
                            "open returned unexpected error ({error:?}) for {file:?}; model={:?}",
                            self.model.file(file)
                        );
                        assert!(
                            self.model.allows_head_size(file, None),
                            "open failed NotFound for existing {file:?}; model={:?}",
                            self.model.file(file)
                        );
                        self.model.observe_not_found(file);
                    }
                }
            }

            let listed: Vec<_> = self.cache().list(None).try_collect().await.unwrap();
            let mut listed_files = BTreeSet::new();
            for (index, meta) in listed.into_iter().enumerate() {
                if let Some(file) = FileName::from_path_str(meta.location.as_ref()) {
                    assert!(
                        listed_files.insert(file),
                        "duplicate listed entry for {file:?}"
                    );
                    self.observe_list_entry(index, &meta);
                    let handle = self.cache().open_listed(meta.clone());
                    assert_eq!(handle.meta().e_tag, meta.e_tag);
                    assert_eq!(handle.meta().version, meta.version);
                    // Keep a handle for each file across a full FIFO sweep.
                    if self.pinned.len() >= self.config.active_file_count().max(4) {
                        self.pinned.remove(0);
                    }
                    self.pinned.push(PinnedHandle { file, handle });
                }
            }
            let expected_live: BTreeSet<FileName> = self
                .model
                .files()
                .filter_map(|(file, state)| state.current().map(|_| file))
                .collect();
            assert_eq!(
                listed_files, expected_live,
                "T4Caching::list file set mismatch"
            );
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
            let tag = Self::strong_tag(&pinned.handle);
            if let Some(tag) = tag {
                assert!(
                    self.model.allows_pinned_memory_hit(
                        pinned.file,
                        tag,
                        probe_range.clone(),
                        mem_hit.as_deref(),
                    ),
                    "try_read_memory returned invalid bytes for pinned ({:?}, {})",
                    pinned.file,
                    tag
                );
                if let Some(bytes) = &mem_hit {
                    PageAlignment::assert_offset(
                        bytes,
                        probe_range.start,
                        "FileHandle::try_read_memory",
                    );
                }
            } else {
                assert!(mem_hit.is_none());
            }
            let result = if step.is_multiple_of(2) {
                self.handle_batch(pinned.file, &pinned.handle, probe_range.clone(), step)
                    .await
            } else {
                pinned
                    .handle
                    .read(probe_range.clone(), PathReadResult::intent(step))
                    .await
            };
            let outcome = Self::handle_outcome(result, probe_range.start);
            if let ReadOutcome::Bytes { bytes, .. } = &outcome
                && bytes.len() < self.config.zero_copy_min_bytes()
            {
                self.short_reads.push(bytes.clone());
            }
            let Some(tag) = tag else {
                assert!(
                    self.model.allows_unpinned_read(
                        pinned.file,
                        pinned.handle.meta().size,
                        probe_range.clone(),
                        &outcome
                    ),
                    "unvalidated handle {:?} at {probe_range:?}: {outcome:?}",
                    pinned.handle.meta()
                );
                if matches!(outcome, ReadOutcome::Bytes { .. }) {
                    self.model.observe_current(pinned.file, true);
                }
                continue;
            };
            assert!(
                self.model.allows_pinned_read(
                    pinned.file,
                    tag,
                    &ByteRange::Bounded(probe_range.clone()),
                    &outcome,
                ),
                "FileHandle::read violated version pinning for ({:?}, {}) on {probe_range:?}: {outcome:?}",
                pinned.file,
                tag
            );
            self.model.observe_pinned_error(pinned.file, tag, &outcome);
            if matches!(outcome, ReadOutcome::Bytes { .. })
                && self.model.file(pinned.file).current_etag() == Some(tag)
            {
                self.model.observe_refresh(pinned.file, tag);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_distinct_live_picks_raise_the_eviction_bound() {
        use object_store::memory::InMemory;
        use t4_models::ByteScript;

        let picks = Arc::new(PickableChunks::default());
        let policy = Arc::clone(&picks);
        let cache = T4Caching::builder(Arc::new(InMemory::new()))
            .with_memory_capacity(2 * BLOCK_SIZE)
            .with_write_through(64 << 20)
            .with_placement_policy(move |sizes| {
                ScriptedPolicy::new(sizes, vec![0], policy, SpillMode::Never)
            })
            .build()
            .unwrap();
        let path = Path::from("old");
        pollster::block_on(cache.put(&path, Bytes::from_static(b"x").into())).unwrap();
        assert_eq!(picks.of(Tier::Memory).len(), 1);
        let ids = picks.versions_at(b"old");
        assert_eq!(ids.len(), 1);
        pollster::block_on(cache.delete(&path)).unwrap();
        picks.retire(&ids);
        // Name both slots twice. One held a retired block and the other was never admitted.
        let raw = ByteScript::new(vec![254, 255]);
        picks.pick(Tier::Memory, 4, 2, &raw);
        assert_eq!(picks.live_picks(), 0);

        pollster::block_on(cache.put(&path, Bytes::from_static(b"y").into())).unwrap();
        picks.pick(Tier::Memory, 4, 2, &raw);
        assert_eq!(picks.live_picks(), 1);
    }
}
