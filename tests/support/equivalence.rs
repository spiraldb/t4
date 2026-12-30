#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
//! Shared `T4Caching` vs `t4_models::ReferenceStore` equivalence runner used by both
//! `tests/properties.rs` and `fuzz/fuzz_targets/cache_equivalence.rs`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::num::NonZeroU8;
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::stream::BoxStream;
use futures_util::stream::TryStreamExt;
use object_store::CopyOptions;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::GetResult;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::PutResult;
use object_store::memory::InMemory;
use object_store::path::Path;
use t4::FileHandle;
use t4::T4Caching;
use t4::T4CachingBuilder;
use t4::policy::Admit;
use t4::policy::BlockKey;
use t4::policy::BlockRead;
use t4::policy::BlockSource;
use t4::policy::BlockWrite;
use t4::policy::ChunkId;
use t4::policy::DiskHit;
use t4::policy::IoEvent;
use t4::policy::LocatedRead;
use t4::policy::MemoryVictim;
use t4::policy::PlacementPolicy;
use t4::policy::PlannedGet;
use t4::policy::ReadPlan;
use t4::policy::ReadPolicy;
use t4::policy::Tier;
use t4::policy::TierSizes;
use t4::policy::VictimAction;
use t4_models::BLOCK_SIZE;
use t4_models::ByteRange;
use t4_models::ByteScript;
use t4_models::FileName;
use t4_models::ObjectContent;
use t4_models::Op;
use t4_models::PAGE_SIZE;
use t4_models::PageAlignment;
use t4_models::PolicyChoice;
use t4_models::ReadOutcome;
use t4_models::ReadRequest;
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

/// Hook into `T4Caching`'s `__fuzz`-gated internal consistency and kill-simulation checks.
///
/// The fuzz target and `--features __fuzz` test builds implement this with the real `T4Caching`
/// hooks; non-`__fuzz` test builds pass [`NoopCacheInspector`].
pub(super) trait CacheInspector {
    #[cfg(unix)]
    fn pause_after_transient_build_error(_attempt: u32) {}

    fn abandon_persistence(cache: &T4Caching);
    fn wait_until_at_rest(
        cache: &T4Caching,
        timeout: Duration,
    ) -> Option<Result<Vec<(Tier, ChunkId)>, String>>;
    async fn check_what_a_kill_keeps(
        cache: &T4Caching,
        expected: &ExpectedVersionBytes<'_>,
    ) -> Result<(), String>;
}

/// Fallback inspector for test builds compiled without `t4`'s `__fuzz` feature.
#[allow(dead_code)]
pub(super) struct NoopCacheInspector;

impl CacheInspector for NoopCacheInspector {
    fn abandon_persistence(_cache: &T4Caching) {}

    fn wait_until_at_rest(
        _cache: &T4Caching,
        _timeout: Duration,
    ) -> Option<Result<Vec<(Tier, ChunkId)>, String>> {
        None
    }

    async fn check_what_a_kill_keeps(
        _cache: &T4Caching,
        _expected: &ExpectedVersionBytes<'_>,
    ) -> Result<(), String> {
        Ok(())
    }
}

pub(super) struct PathReadResult {
    outcome: ReadOutcome<Bytes>,
    observed_meta: Option<ObjectMeta>,
    // A joined buffer loses the addresses of the original stream chunks.
    stream_aligned: Option<bool>,
}

impl PathReadResult {
    pub(super) fn with_meta(outcome: ReadOutcome<Bytes>, meta: ObjectMeta) -> Self {
        Self {
            outcome,
            observed_meta: Some(meta),
            stream_aligned: None,
        }
    }

    fn observed_etag(&self) -> Option<&str> {
        self.observed_meta
            .as_ref()
            .and_then(|meta| meta.e_tag.as_deref())
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) enum WriteIdentity {
    #[default]
    ETag,
    Version,
    Untagged,
}

impl WriteIdentity {
    fn apply(self, tag: &mut Option<String>, version: &mut Option<String>) {
        match self {
            Self::ETag => {}
            Self::Version => *version = tag.take(),
            Self::Untagged => *tag = None,
        }
    }
}

/// A marked PUT and each multipart step suspend once before the store can commit.
/// The fuzz crate lacks async-trait, so these methods use the trait's boxed signatures.
#[derive(Debug, Default)]
struct RaceStore {
    inner: InMemory,
    // InMemory assigns a fresh ETag to every commit, including copies.
    identities: Mutex<BTreeMap<String, WriteIdentity>>,
    missing_version: Mutex<Option<String>>,
}

#[derive(Clone)]
struct YieldAfterCommit(bool);

impl std::fmt::Display for RaceStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl RaceStore {
    fn fork(&self) -> InMemory {
        self.inner.fork()
    }

    fn expose(identities: &BTreeMap<String, WriteIdentity>, meta: &mut ObjectMeta) {
        if let Some(identity) = identities.get(meta.e_tag.as_ref().unwrap()) {
            identity.apply(&mut meta.e_tag, &mut meta.version);
        }
    }

    async fn pause() {
        let mut pending = true;
        std::future::poll_fn(move |cx| {
            if std::mem::take(&mut pending) {
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }
}

#[derive(Debug)]
struct RaceUpload(Box<dyn MultipartUpload>);

impl MultipartUpload for RaceUpload {
    fn put_part(&mut self, payload: PutPayload) -> object_store::UploadPart {
        let part = self.0.put_part(payload);
        Box::pin(async move {
            RaceStore::pause().await;
            part.await
        })
    }

    fn complete<'s: 'f, 'f>(&'s mut self) -> BoxFuture<'f, object_store::Result<PutResult>> {
        Box::pin(async move {
            RaceStore::pause().await;
            self.0.complete().await
        })
    }

    fn abort<'s: 'f, 'f>(&'s mut self) -> BoxFuture<'f, object_store::Result<()>> {
        self.0.abort()
    }
}

impl ObjectStore for RaceStore {
    fn put_opts<'s: 'f, 'p: 'f, 'f>(
        &'s self,
        path: &'p Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> BoxFuture<'f, object_store::Result<PutResult>> {
        Box::pin(async move {
            let after = opts.extensions.get::<YieldAfterCommit>().map(|flag| flag.0);
            let identity = opts.extensions.get::<WriteIdentity>().copied();
            let put = self.inner.put_opts(path, payload, opts);
            match after {
                Some(false) => {
                    Self::pause().await;
                    put.await
                }
                Some(true) => {
                    let result = put.await;
                    Self::pause().await;
                    result
                }
                None => {
                    let mut result = put.await?;
                    if let Some(identity) = identity {
                        let tag = result.e_tag.clone().unwrap();
                        self.identities.lock().unwrap().insert(tag, identity);
                        identity.apply(&mut result.e_tag, &mut result.version);
                    }
                    Ok(result)
                }
            }
        })
    }

    fn put_multipart_opts<'s: 'f, 'p: 'f, 'f>(
        &'s self,
        path: &'p Path,
        opts: PutMultipartOptions,
    ) -> BoxFuture<'f, object_store::Result<Box<dyn MultipartUpload>>> {
        Box::pin(async move {
            let upload = self.inner.put_multipart_opts(path, opts).await?;
            Ok(Box::new(RaceUpload(upload)) as Box<dyn MultipartUpload>)
        })
    }

    fn get_opts<'s: 'f, 'p: 'f, 'f>(
        &'s self,
        path: &'p Path,
        opts: GetOptions,
    ) -> BoxFuture<'f, object_store::Result<GetResult>> {
        Box::pin(async move {
            if opts.head
                && let Some(version) = self.missing_version.lock().unwrap().take()
            {
                return Err(object_store::Error::Generic {
                    store: "retry HEAD",
                    source: version.into(),
                });
            }
            if let Some(version) = &opts.version {
                Self::pause().await;
                // InMemory ignores version selectors. Reject a vanished pin before range checks.
                let current = self.inner.head(path).await;
                if !current.is_ok_and(|meta| meta.e_tag.as_ref() == Some(version)) {
                    *self.missing_version.lock().unwrap() = Some(version.clone());
                    return Err(object_store::Error::NotFound {
                        path: path.to_string(),
                        source: "version no longer available".into(),
                    });
                }
            }
            if opts.if_match.is_some() || opts.if_none_match.is_some() {
                let mut meta = self.inner.head(path).await?;
                Self::expose(&self.identities.lock().unwrap(), &mut meta);
                opts.check_preconditions(&meta)?;
            }
            let mut answer = self.inner.get_opts(path, opts).await?;
            Self::expose(&self.identities.lock().unwrap(), &mut answer.meta);
            Ok(answer)
        })
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let objects = self.inner.list(prefix);
        let identities = self.identities.lock().unwrap().clone();
        Box::pin(objects.map_ok(move |mut meta| {
            Self::expose(&identities, &mut meta);
            meta
        }))
    }

    fn list_with_delimiter<'s: 'f, 'p: 'f, 'f>(
        &'s self,
        prefix: Option<&'p Path>,
    ) -> BoxFuture<'f, object_store::Result<ListResult>> {
        Box::pin(async move {
            let mut list = self.inner.list_with_delimiter(prefix).await?;
            let identities = self.identities.lock().unwrap();
            for meta in &mut list.objects {
                Self::expose(&identities, meta);
            }
            Ok(list)
        })
    }

    fn copy_opts<'s: 'f, 'a: 'f, 'b: 'f, 'f>(
        &'s self,
        from: &'a Path,
        to: &'b Path,
        opts: CopyOptions,
    ) -> BoxFuture<'f, object_store::Result<()>> {
        self.inner.copy_opts(from, to, opts)
    }
}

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

    fn failed_read(error: &object_store::Error) -> PathReadResult {
        PathReadResult {
            outcome: store_error_kind!(error).into(),
            observed_meta: None,
            stream_aligned: None,
        }
    }

    async fn collect_get_result(result: object_store::Result<GetResult>) -> PathReadResult {
        let got = match result {
            Ok(got) => got,
            Err(error) => return Self::failed_read(&error),
        };
        let meta = got.meta.clone();
        let range = got.range.clone();
        let mut chunks = match got.into_stream().try_collect::<Vec<Bytes>>().await {
            Ok(chunks) => chunks,
            Err(error) => return Self::failed_read(&error),
        };
        let mut offset = range.start;
        let mut aligned = true;
        for chunk in &chunks {
            aligned &= chunk.is_empty() || chunk.as_ptr() as u64 % PAGE_SIZE == offset % PAGE_SIZE;
            offset += chunk.len() as u64;
        }
        assert_eq!(offset, range.end, "stream length disagrees with {range:?}");
        let bytes = if chunks.len() <= 1 {
            chunks.pop().unwrap_or_default()
        } else {
            Bytes::from(chunks.concat())
        };
        let mut result = PathReadResult::with_meta(ReadOutcome::Bytes { range, bytes }, meta);
        result.stream_aligned = Some(aligned);
        result
    }

    /// Executes `request` through `get`, `get_range`, or `get_opts`, retaining zero-copy
    /// `Bytes` directly inside [`ReadOutcome`] so caller pins stay live across verification.
    async fn read(request: &ReadRequest, store: &T4Caching) -> PathReadResult {
        let path = Self::path(request.file());
        match request.range() {
            ByteRange::Full => Self::collect_get_result(store.get(&path).await).await,
            ByteRange::Bounded(bounds) => match store.get_range(&path, bounds.clone()).await {
                Ok(bytes) => {
                    let resolved = bounds.start..bounds.start + bytes.len() as u64;
                    PathReadResult {
                        outcome: ReadOutcome::Bytes {
                            range: resolved,
                            bytes,
                        },
                        observed_meta: None,
                        stream_aligned: None,
                    }
                }
                Err(error) => Self::failed_read(&error),
            },
            other => {
                let options = GetOptions {
                    range: Self::get_range(other),
                    ..GetOptions::default()
                };
                Self::collect_get_result(store.get_opts(&path, options).await).await
            }
        }
    }
}

struct PinnedHandle {
    file: FileName,
    e_tag: String,
    handle: FileHandle,
}

/// Executes a [`Scenario`] against a live [`T4Caching`] over an in-memory store, checking every
/// step against [`ReferenceStore`] and (via `I`) at-rest invariants and crash persistence.
pub(super) struct EquivalenceHarness<I: CacheInspector> {
    #[cfg(unix)]
    dir: Option<tempfile::TempDir>,
    config: TierConfig,
    store: Arc<RaceStore>,
    cache: Option<T4Caching>,
    model: ReferenceStore,
    pickable: Option<Arc<PickableChunks>>,
    pinned: Vec<PinnedHandle>,
    writes: std::vec::IntoIter<WriteIdentity>,
    _inspector: PhantomData<I>,
}

impl<I: CacheInspector> EquivalenceHarness<I> {
    pub(super) fn new(scenario: &Scenario) -> Self {
        // Fuzz inputs already encode the size. Reuse its low bits to preserve the corpus format.
        let writes = scenario.operations().iter().filter_map(|op| match op {
            Op::Put { size, .. } | Op::PutBehind { size, .. } => Some(match size.bytes() % 4 {
                1 => WriteIdentity::Version,
                2 => WriteIdentity::Untagged,
                _ => WriteIdentity::ETag,
            }),
            _ => None,
        });
        Self::with_writes(scenario, writes.collect())
    }

    pub(super) fn with_writes(scenario: &Scenario, writes: Vec<WriteIdentity>) -> Self {
        let mut harness = Self::unbuilt(scenario);
        harness.writes = writes.into_iter();
        harness.build().expect("T4Caching builds");
        harness
    }

    fn unbuilt(scenario: &Scenario) -> Self {
        Self {
            #[cfg(unix)]
            dir: (!scenario.config().is_memory_only())
                .then(|| tempfile::tempdir().expect("tempdir")),
            config: scenario.config().clone(),
            store: Arc::new(RaceStore::default()),
            cache: None,
            model: ReferenceStore::with_log_slot(scenario.config().disk_files().primary()),
            pickable: None,
            pinned: Vec::new(),
            writes: Default::default(),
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
            .with_memory_capacity(config.memory_blocks() * BLOCK_SIZE)
            .with_queue_depth(config.queue_depth())
            // So the cache files can be on tmpfs (`fuzz/README.md`).
            .with_direct_io(false);

        if let Some(limit) = config.write_through_limit() {
            builder = if limit == T4CachingBuilder::DEFAULT_WRITE_THROUGH_LIMIT {
                builder.with_write_through()
            } else {
                builder.with_write_through_limit(limit)
            };
        }
        if let Some(max_log_bytes) = config.max_log_bytes() {
            builder = builder.with_max_log_bytes(max_log_bytes);
        }
        if let Some(max_tracked_paths) = config.max_tracked_paths() {
            builder = builder.with_max_tracked_paths(max_tracked_paths);
        }

        #[cfg(unix)]
        if let Some(dir) = &self.dir {
            for &file in config.disk_files().indices() {
                let path = dir.path().join(format!("cache{file}"));
                builder = builder.with_disk_file(path, config.disk_blocks() * BLOCK_SIZE);
            }
            if config.with_log() {
                builder = builder.with_log_file(
                    dir.path()
                        .join(format!("cache{}.log", config.disk_files().primary())),
                );
            }
        }

        if let ReadsChoice::Scripted(script) = config.reads() {
            builder = builder.with_read_policy(ScriptedReads::new(script.clone()));
        }
        let (builder, pickable) = match config.policy() {
            PolicyChoice::Clock => (builder, None),
            PolicyChoice::Scripted(script) => {
                let script = script.clone();
                let pickable = Arc::new(PickableChunks::default());
                let shared = Arc::clone(&pickable);
                let builder = builder
                    .with_placement_policy(move |sizes| ScriptedPolicy::new(sizes, script, shared));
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
        if let Some(in_use) = self.at_rest(operation) {
            self.check_policy_can_pick(&in_use, operation);
        }
    }

    pub(super) async fn run(&mut self, operations: &[Op]) {
        for (step, operation) in operations.iter().enumerate() {
            self.run_step(step, operation).await;
        }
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
    // With `--all-targets`, `fuzz/src/lib.rs` includes this file via `#[path]` but its tests never call `run_shared`.
    #[allow(dead_code)]
    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    pub(super) async fn run_shared(scenario: &Scenario, operations: &[Op]) {
        let mut harness = Self::unbuilt(scenario);
        let dir = harness.dir.as_ref().unwrap().path();
        let build = || {
            T4Caching::builder(Arc::<RaceStore>::clone(&harness.store))
                .with_memory_capacity(16 * BLOCK_SIZE)
                .with_disk_file(dir.join("cache"), 4 * BLOCK_SIZE)
                .with_log_file(dir.join("cache.log"))
                .with_direct_io(false)
                .with_multiprocess_sharing()
                .with_write_through()
                .build()
                .unwrap()
        };
        let roles = [build(), build()];
        for (step, op) in operations.iter().enumerate() {
            let writer = step % 2;
            harness.cache = Some(roles[writer].clone());
            let file = match *op {
                Op::Put { file, .. } | Op::PutMultipart { file, .. } | Op::Delete { file } => file,
                Op::Get(_) | Op::Head { .. } | Op::ConditionalGet { .. } | Op::GetRanges { .. } => {
                    harness.apply(step, op).await;
                    continue;
                }
                _ => continue,
            };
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
                // The two KnownFiles tables are independent. A conditional HEAD observes the store.
                harness
                    .conditional(file, &ByteRange::Full, true, false, true)
                    .await;
                harness
                    .conditional(file, &ByteRange::Full, false, true, true)
                    .await;
                harness
                    .conditional(file, &ByteRange::Full, false, true, false)
                    .await;
                harness
                    .conditional(file, &ByteRange::Full, false, false, false)
                    .await;
                let Some(version) = content else {
                    assert!(matches!(
                        cache.open(&path).await,
                        Err(object_store::Error::NotFound { .. })
                    ));
                    continue;
                };
                let handle = cache.open(&path).await.unwrap();
                assert_eq!(handle.meta(), &harness.store.head(&path).await.unwrap());
                if let Some(size) = size.filter(|size| *size > 0) {
                    let range = 0..size.min(PAGE_SIZE);
                    let bytes = handle.read(range.clone(), None).await.unwrap();
                    assert_eq!(bytes, version.bytes(range.clone()));
                    assert_eq!(handle.try_read_memory(range), (role == 0).then_some(bytes));
                    assert_eq!(cache.known_size(&path).await, Some(size));
                }
            }
        }
        roles[1].shutdown().await.unwrap();
        roles[0].shutdown().await.unwrap();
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

    fn at_rest(&self, after: &Op) -> Option<Vec<(Tier, ChunkId)>> {
        I::wait_until_at_rest(self.cache(), Duration::from_secs(5)).map(|result| {
            result.unwrap_or_else(|error| {
                panic!("after {after:?}, the cache is out of step: {error}")
            })
        })
    }

    /// The cache gives each victim it doesn't free back to the policy.
    fn check_policy_can_pick(&self, in_use: &[(Tier, ChunkId)], after: &Op) {
        let Some(pickable) = &self.pickable else {
            return;
        };
        for &(tier, chunk) in in_use {
            assert!(
                pickable.of(tier).contains(&chunk.index()),
                "after {after:?}, {chunk:?} in {tier:?} holds a block the policy can't pick"
            );
        }
    }

    /// A pinned span pauses while HEAD adds attributes and the origin deletes the object.
    #[cfg(test)]
    #[allow(dead_code, reason = "The fuzz crate also includes this module.")]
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

    async fn check_ranges(&mut self, file: FileName, spans: &[Range<u64>]) {
        let answer = self
            .cache()
            .get_ranges(&StoreAdapter::path(file), spans)
            .await;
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
                    assert_eq!(got.meta, expected.unwrap().meta);
                    state.current().unwrap()
                };
                assert_eq!(got.meta.size, version.size());
                let resolved = range.resolve(version.size()).unwrap();
                assert_eq!(got.range, resolved);
                if !head {
                    assert_same_bytes(&got.bytes().await.unwrap(), &version.bytes(resolved));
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

    async fn race(
        &mut self,
        file: FileName,
        content: ObjectContent,
        observe: Op,
        after_commit: bool,
    ) {
        // Establish a single pre-write version even after an external mutation.
        if !self.model.file(file).stale().is_empty() {
            self.conditional(file, &ByteRange::Full, true, false, true)
                .await;
        }
        let path = StoreAdapter::path(file);
        let cache = self.cache();
        let mut opts = PutOptions::default();
        opts.extensions.insert(YieldAfterCommit(after_commit));
        let write = cache.put_opts(&path, StoreAdapter::payload(content), opts);
        let mut siblings = Vec::new();
        let observation = async {
            match observe {
                Op::Get(_) => {
                    let result = cache.get(&path).await?;
                    let meta = result.meta.clone();
                    Ok((meta, Some(result.bytes().await?)))
                }
                Op::Head { .. } => cache.head(&path).await.map(|meta| (meta, None)),
                Op::List { .. } => {
                    let listed: Vec<ObjectMeta> = cache.list(None).try_collect().await?;
                    let mut target = None;
                    for (index, meta) in listed.into_iter().enumerate() {
                        if meta.location == path {
                            assert!(target.replace(meta).is_none());
                        } else {
                            siblings.push((index, meta));
                        }
                    }
                    let meta = target.ok_or_else(|| object_store::Error::NotFound {
                        path: path.to_string(),
                        source: "absent from LIST".into(),
                    })?;
                    Ok((meta, None))
                }
                Op::OpenListedHint { .. } => {
                    let hint = self.store.head(&path).await?;
                    let handle = cache.open_listed(hint.clone());
                    assert_eq!(handle.meta(), &hint);
                    let size = hint.size;
                    let bytes = if size == 0 {
                        Bytes::new()
                    } else {
                        handle.read(0..size, None).await?
                    };
                    Ok((hint, Some(bytes)))
                }
                _ => unreachable!(),
            }
        };
        let (result, observed) = join(write, observation).await;
        let new_tag = result.unwrap().e_tag.unwrap();
        if matches!(observe, Op::List { .. }) {
            // The mutation races only its target. LIST also refreshes the other paths.
            let mut expected: Vec<_> = self.store.list(None).try_collect().await.unwrap();
            expected.retain(|meta| meta.location != path);
            assert_eq!(siblings.len(), expected.len());
            for ((index, meta), expected) in siblings.into_iter().zip(expected) {
                assert_eq!(meta, expected);
                self.observe_list_entry(index, &meta);
            }
        }
        match observed {
            Ok((meta, bytes)) => {
                let version = if meta.e_tag.as_ref() == Some(&new_tag) {
                    content
                } else {
                    let state = self.model.file(file);
                    assert_eq!(meta.e_tag.as_deref(), state.current_etag());
                    assert_eq!(meta.version.as_deref(), state.current_version());
                    state.current().unwrap()
                };
                assert_eq!(meta.size, version.size());
                if let Some(bytes) = bytes {
                    assert_eq!(bytes, version.whole_bytes());
                }
            }
            Err(object_store::Error::NotFound { .. }) => {
                assert!(self.model.file(file).current().is_none())
            }
            Err(error) => panic!("unexpected race error: {error:?}"),
        }
        self.model.write_through(file, Some(content));
        self.model.bind_current_etag(file, &new_tag);
        let head = self.cache().head(&path).await.unwrap();
        assert_eq!(head.e_tag.as_ref(), Some(&new_tag));
        assert_eq!(head.size, content.size());
        let read = ReadRequest::new(file, ByteRange::Full);
        let answer = StoreAdapter::read(&read, self.cache()).await;
        assert_eq!(answer.observed_etag(), Some(new_tag.as_str()));
        self.check_answer(&read, &answer);
        self.retire_after_read(&read, &answer);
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
        self.cache = None;
        let dir = self.dir.as_ref().unwrap().path();
        let mut builder = T4Caching::builder(Arc::<RaceStore>::clone(&self.store))
            .with_memory_capacity(BLOCK_SIZE)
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
            I::abandon_persistence(self.cache());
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
            let mut opts = PutOptions::default();
            opts.extensions.insert(YieldAfterCommit(false));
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
        let answer = StoreAdapter::read(&read, self.cache()).await;
        self.check_answer(&read, &answer);
        self.retire_after_read(&read, &answer);
    }

    #[expect(
        clippy::cognitive_complexity,
        reason = "The match covers every operation in the scenario."
    )]
    async fn apply(&mut self, step: usize, operation: &Op) {
        match operation {
            &Op::Put { file, size } | &Op::PutBehind { file, size } => {
                let content = self.model.next_content(size);
                let identity = self.writes.next().unwrap_or_default();
                let behind = matches!(operation, Op::PutBehind { .. });
                let store: &dyn ObjectStore = if behind {
                    self.store.as_ref()
                } else {
                    self.cache()
                };
                let mut opts = PutOptions::default();
                opts.extensions.insert(identity);
                let result = store
                    .put_opts(
                        &StoreAdapter::path(file),
                        StoreAdapter::payload(content),
                        opts,
                    )
                    .await
                    .unwrap();
                if behind {
                    self.model.write_behind(file, Some(content));
                } else {
                    self.model.write_through(file, Some(content));
                }
                assert_eq!(
                    result.e_tag.is_some(),
                    matches!(identity, WriteIdentity::ETag)
                );
                assert_eq!(
                    result.version.is_some(),
                    matches!(identity, WriteIdentity::Version)
                );
                if let Some(tag) = result.e_tag {
                    self.model.bind_current_etag(file, tag);
                } else {
                    self.model.bind_current_version(file, result.version);
                }
            }
            &Op::PutMultipart { file, size } => {
                let content = self.model.next_content(size);
                self.multipart(&StoreAdapter::path(file), content)
                    .await
                    .unwrap();
                self.model.write_through(file, Some(content));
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
                let content = self.model.next_content(size);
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
                } else if kind.untagged() {
                    meta.e_tag = None;
                }
                let handle = self.cache().open_listed(meta.clone());
                self.model
                    .observe_open_listed_hint(file, meta.e_tag.as_deref(), meta.size);
                let state = self.model.file(file);
                assert_eq!(handle.meta().e_tag, meta.e_tag);
                assert_eq!(handle.meta().size, meta.size);
                let span = 0..PAGE_SIZE;
                let hit = handle.try_read_memory(span.clone());
                let outcome = match handle.read(span.clone(), None).await {
                    Ok(bytes) => {
                        PageAlignment::assert_offset(&bytes, span.start, "listed handle");
                        ReadOutcome::Bytes {
                            range: 0..bytes.len() as u64,
                            bytes,
                        }
                    }
                    Err(err) => store_error_kind!(&err).into(),
                };
                let extent = span.start..span.end.min(meta.size);
                if (kind.wrong_size()
                    && (meta.e_tag.is_some() || extent.end > state.current().unwrap().size()))
                    || meta.e_tag.as_deref() == Some("never-written")
                {
                    assert!(hit.is_none());
                    assert!(
                        matches!(outcome, ReadOutcome::Precondition),
                        "{kind:?}: {meta:?} {outcome:?}, state {state:?}"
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
                } else {
                    assert!(hit.is_none());
                    assert!(outcome.matches(state.current(), &ByteRange::Bounded(extent)));
                }
                if !kind.stale() && matches!(outcome, ReadOutcome::Bytes { .. }) {
                    self.model.mark_observed(file);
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
                let result = StoreAdapter::read(read, self.cache()).await;
                self.check_answer(read, &result);
                self.retire_after_read(read, &result);
            }
            Op::GiveUp { read, polls } => {
                let completed = Self::poll_budget(StoreAdapter::read(read, self.cache()), *polls);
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
                        .map(|read| StoreAdapter::read(read, self.cache())),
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

    fn observe_open(&mut self, file: FileName, meta: &ObjectMeta) {
        assert_eq!(meta.location, StoreAdapter::path(file));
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
        assert_eq!(meta.e_tag.as_deref(), state.current_etag());
        assert_eq!(meta.version.as_deref(), state.current_version());
        self.model
            .observe_current_listed(file, self.list_retires_blocks(index));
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
        assert!(
            self.model.allows_path_read(read, &result.outcome),
            "{read:?} answered {:?}; the model: {:?}",
            result.outcome,
            self.model.file(read.file())
        );
        if let Some(meta) = &result.observed_meta {
            assert_eq!(
                meta.location,
                StoreAdapter::path(read.file()),
                "{read:?} returned wrong meta.location {:?}",
                meta.location
            );
            // Assert metadata size, resolved range, and payload parity against a single readable
            // version even if `meta.e_tag` was stripped.
            assert!(
                self.model
                    .file(read.file())
                    .readable_for(read.range())
                    .flatten()
                    .any(|version| {
                        version.size() == meta.size
                            && result.outcome.matches(Some(version), read.range())
                    }),
                "{read:?} meta.size {} / outcome {:?} matches no readable version; model: {:?}",
                meta.size,
                result.outcome,
                self.model.file(read.file())
            );
            if let Some(e_tag) = meta.e_tag.as_deref() {
                assert!(meta.version.is_none());
                assert!(
                    self.model
                        .allows_path_read_etag(read.file(), read.range(), e_tag),
                    "{read:?} returned disallowed ETag {e_tag}; the model: {:?}",
                    self.model.file(read.file())
                );
                let version = self
                    .model
                    .version(&read.file().path_str(), e_tag)
                    .expect("allowed ETag must have a recorded version");
                assert_eq!(
                    meta.size,
                    version.size(),
                    "{read:?} meta.size {} disagrees with returned ETag {e_tag} size {}",
                    meta.size,
                    version.size()
                );
                assert!(
                    result.outcome.matches(Some(version), read.range()),
                    "{read:?} bytes disagree with returned ETag {e_tag}"
                );
            } else if require_etag {
                let state = self.model.file(read.file());
                assert!(
                    state.current_etag().is_none(),
                    "{read:?} stripped ETag from {meta:?}"
                );
                assert_eq!(meta.version.as_deref(), state.current_version());
                assert!(result.outcome.matches(state.current(), read.range()));
            }
        }
        // Untagged reads and stale misses can forward the store buffer without a cache copy.
        if self.model.file(read.file()).current_etag().is_some()
            && self.model.file(read.file()).stale().is_empty()
            && let ReadOutcome::Bytes { range, bytes } = &result.outcome
        {
            match result.stream_aligned {
                Some(aligned) => assert!(aligned, "{read:?} returned a misaligned stream chunk"),
                None => PageAlignment::assert_offset(bytes, range.start, "T4Caching path read"),
            }
        }
    }

    fn retire_after_read(&mut self, read: &ReadRequest, result: &PathReadResult) {
        if let Some(e_tag) = result.observed_etag() {
            self.model.observe_refresh(read.file(), e_tag);
        } else if result.observed_meta.is_some() {
            self.model.observe_current(read.file(), true);
        } else if matches!(result.outcome, ReadOutcome::NotFound) {
            self.model.observe_not_found(read.file());
        } else {
            self.model
                .observe_unambiguous_path_read(read, &result.outcome);
        }
    }

    /// The harness's own check, so any other failure is the cache's.
    async fn check_model(&mut self) {
        for index in 0..FileName::COUNT {
            let file = FileName::new(index);
            let path = StoreAdapter::path(file);
            let expected = self.model.file(file).current().map(ObjectContent::size);
            match self.store.head(&path).await {
                Ok(meta) => {
                    assert_eq!(Some(meta.size), expected, "{path}");
                    if let Some(tag) = &meta.e_tag {
                        self.model.bind_current_etag(file, tag);
                    }
                    let state = self.model.file(file);
                    assert_eq!(state.current_etag(), meta.e_tag.as_deref());
                    assert_eq!(state.current_version(), meta.version.as_deref());
                }
                Err(object_store::Error::NotFound { .. }) => assert_eq!(expected, None, "{path}"),
                Err(error) => panic!("head of {path} failed: {error}"),
            }
        }
    }

    /// Opens handles via `T4Caching::open` and `T4Caching::open_listed` and exercises
    /// `FileHandle::read` and `FileHandle::try_read_memory` on both newly opened and
    /// previously retained handles.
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
                    let Some(e_tag) = meta.e_tag else {
                        assert!(handle.try_read_memory(0..PAGE_SIZE).is_none());
                        continue;
                    };
                    // Keep a handle for each file across a full FIFO sweep.
                    if self.pinned.len() >= self.config.active_file_count().max(4) {
                        self.pinned.remove(0);
                    }
                    self.pinned.push(PinnedHandle {
                        file,
                        e_tag,
                        handle,
                    });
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
            if let Some(bytes) = &mem_hit {
                PageAlignment::assert_offset(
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
                Err(error) => store_error_kind!(&error).into(),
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
            self.model
                .observe_pinned_error(pinned.file, &pinned.e_tag, &outcome);
            if let ReadOutcome::Bytes { bytes, .. } = &outcome {
                PageAlignment::assert_offset(bytes, probe_range.start, "FileHandle::read");
                if self.model.file(pinned.file).current_etag() == Some(pinned.e_tag.as_str()) {
                    self.model.observe_refresh(pinned.file, &pinned.e_tag);
                }
            }
        }
    }
}

struct ScriptedPolicy {
    sizes: TierSizes,
    script: ByteScript,
    pickable: Arc<PickableChunks>,
}

#[derive(Default)]
struct PickableChunks {
    memory: Mutex<BTreeSet<u32>>,
    disk: Mutex<BTreeSet<u32>>,
}

impl PickableChunks {
    fn of(&self, tier: Tier) -> MutexGuard<'_, BTreeSet<u32>> {
        match tier {
            Tier::Memory => self.memory.lock().unwrap(),
            Tier::Disk => self.disk.lock().unwrap(),
        }
    }
}

impl ScriptedPolicy {
    fn new(sizes: TierSizes, script: Vec<u8>, pickable: Arc<PickableChunks>) -> Self {
        Self {
            sizes,
            script: ByteScript::new(script),
            pickable,
        }
    }

    fn next_byte(&self) -> u8 {
        self.script.next_byte()
    }

    fn chunk_count(&self, tier: Tier) -> u32 {
        match tier {
            Tier::Memory => self.sizes.memory_chunks().get(),
            Tier::Disk => self.sizes.disk_chunks().map_or(0, |n| n.get()),
        }
    }

    fn heard(&self, tier: Tier, chunk: ChunkId) {
        assert!(
            chunk.index() < self.chunk_count(tier),
            "the cache named {chunk:?}, past the {tier:?} tier's {} chunks",
            self.chunk_count(tier)
        );
    }

    fn pick(&self, tier: Tier, count: usize) -> Vec<ChunkId> {
        let tier_chunks = self.chunk_count(tier);
        if tier_chunks == 0 || count == 0 {
            return Vec::new();
        }
        let mut admitted = self.pickable.of(tier);
        let wanted = match self.next_byte() {
            0..32 => 0,
            byte => usize::from(byte)
                .checked_rem(count)
                .map_or(0, |extra| 1 + extra),
        };
        (0..wanted)
            .map(|_| {
                let byte = self.next_byte();
                if byte < 0xC0 && !admitted.is_empty() {
                    let picked = *admitted
                        .iter()
                        .nth(usize::from(byte) % admitted.len())
                        .unwrap();
                    admitted.remove(&picked);
                    ChunkId::new(picked)
                } else {
                    ChunkId::new(u32::from(byte) % tier_chunks)
                }
            })
            .collect()
    }

    fn next_admit(&self) -> Admit {
        match self.next_byte() % 4 {
            0 => Admit::Memory,
            1 => Admit::Disk,
            2 => Admit::Discard,
            _ => Admit::Bypass,
        }
    }
}

impl PlacementPolicy for ScriptedPolicy {
    fn on_memory_hit(&self, chunk: ChunkId, _read: &BlockRead<'_>) {
        self.heard(Tier::Memory, chunk);
    }

    fn on_disk_hit(&self, chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
        self.heard(Tier::Disk, chunk);
        if self.next_byte().is_multiple_of(2) {
            DiskHit::Stay
        } else {
            DiskHit::Promote
        }
    }

    fn on_remote_read(&self, _read: &BlockRead<'_>) -> Admit {
        self.next_admit()
    }

    fn on_write(&self, _write: &BlockWrite<'_>) -> Admit {
        self.next_admit()
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, _block: BlockKey) {
        self.heard(tier, chunk);
        self.pickable.of(tier).insert(chunk.index());
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.pick(Tier::Memory, count)
            .into_iter()
            .map(|chunk| {
                let action = if self.next_byte().is_multiple_of(2) {
                    VictimAction::ToDisk
                } else {
                    VictimAction::Drop
                };
                MemoryVictim::new(chunk, action)
            })
            .collect()
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.pick(Tier::Disk, count)
    }

    fn spill_to_disk_when_memory_full(&self) -> bool {
        self.sizes.disk_chunks().is_some() && self.next_byte().is_multiple_of(2)
    }
}

/// Many of its plans are ones the cache must refuse: `LocatedRead::accepts` is under test.
struct ScriptedReads {
    script: ByteScript,
}

impl ScriptedReads {
    fn new(script: Vec<u8>) -> Self {
        Self {
            script: ByteScript::new(script),
        }
    }
}

impl ReadPolicy for ScriptedReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let blocks = read.blocks();
        let choice = self.script.next_byte();
        if choice.is_multiple_of(2) {
            let race = NonZeroU8::new(1 + self.script.next_byte() % 3).unwrap();
            let mut runs: Vec<_> = read.remote_runs().collect();
            if choice & 2 == 0 && !runs.is_empty() {
                // Bridge hits and bypasses only when the race beats every in-flight request.
                let wide = blocks.start.saturating_sub(1)..(blocks.end + 1).min(read.file_blocks());
                if wide.clone().all(|block| {
                    !matches!(read.source(block),
                    Some(BlockSource::InFlight { requests }) if requests >= u32::from(race.get()))
                }) {
                    runs = vec![wide];
                }
            }
            if choice & 8 != 0
                && let Some(last) = runs.last_mut()
                && last.len() > 1
            {
                let end = last.end;
                last.end -= 1;
                runs.push(end - 1..end);
            }
            if choice & 4 != 0 {
                runs.reverse();
            }
            return ReadPlan::new(
                runs.into_iter()
                    .map(|run| PlannedGet::new(run, race))
                    .collect(),
            );
        }
        let starts = blocks.len() as u32 + 2;
        let gets = (0..self.script.next_byte() % 4)
            .map(|_| {
                let start =
                    blocks.start.saturating_sub(1) + u32::from(self.script.next_byte()) % starts;
                let end = start + u32::from(self.script.next_byte()) % 4;
                let race = NonZeroU8::new(self.script.next_byte() % 3 + 1).expect("1 to 3");
                PlannedGet::new(start..end, race)
            })
            .collect();
        ReadPlan::new(gets)
    }

    fn on_io(&self, _event: &IoEvent<'_>) {}
}
