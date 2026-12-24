//! Shared `T4Caching` vs `t4_models::ReferenceStore` equivalence runner used by both
//! `tests/properties.rs` and `fuzz/fuzz_targets/cache_equivalence.rs`.

use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::num::NonZeroU8;
use std::ops::Range;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::future::join_all;
use futures_util::stream::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, GetResult, ObjectStore, ObjectStoreExt, PutPayload};
use t4::policy::{
    Admit, BlockKey, BlockRead, BlockWrite, ChunkId, DiskHit, IoEvent, LocatedRead, MemoryVictim,
    PlacementPolicy, PlannedGet, ReadPlan, ReadPolicy, Tier, TierSizes, VictimAction,
};
use t4::{FileHandle, T4Caching, T4CachingBuilder};
use t4_models::{
    BLOCK_SIZE, ByteRange, ByteScript, FileName, ObjectContent, Op, PAGE_SIZE, PageAlignment,
    PolicyChoice, ReadOutcome, ReadRequest, ReadsChoice, ReferenceStore, Scenario, TierConfig,
};

#[cfg(unix)]
#[path = "io_uring.rs"]
mod io_uring;

#[cfg(unix)]
#[allow(unused_imports)]
pub use io_uring::IoUringPolicy;

/// Lookup callback for expected bytes of a committed `(path, e_tag, size, range)` block.
pub type ExpectedVersionBytes<'a> = dyn Fn(&[u8], &str, u64, Range<u64>) -> Option<Bytes> + 'a;

/// Hook into `T4Caching`'s `__fuzz`-gated internal consistency and kill-simulation checks.
///
/// The fuzz target and `--features __fuzz` test builds implement this with the real `T4Caching`
/// hooks; non-`__fuzz` test builds pass [`NoopCacheInspector`].
pub trait CacheInspector {
    fn abandon_persistence(cache: &T4Caching);
    fn check_at_rest(cache: &T4Caching) -> Option<Result<Vec<(Tier, ChunkId)>, String>>;
    async fn check_what_a_kill_keeps(
        cache: &T4Caching,
        expected: &ExpectedVersionBytes<'_>,
    ) -> Result<(), String>;
}

/// Fallback inspector for test builds compiled without `t4`'s `__fuzz` feature.
#[allow(dead_code)]
pub struct NoopCacheInspector;

impl CacheInspector for NoopCacheInspector {
    fn abandon_persistence(_cache: &T4Caching) {}

    fn check_at_rest(_cache: &T4Caching) -> Option<Result<Vec<(Tier, ChunkId)>, String>> {
        None
    }

    async fn check_what_a_kill_keeps(
        _cache: &T4Caching,
        _expected: &ExpectedVersionBytes<'_>,
    ) -> Result<(), String> {
        Ok(())
    }
}

/// What to do when `io_uring` is disallowed in the host environment (`EPERM` / `ENOSYS`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub enum IoUringFallback {
    /// Return `None` from [`EquivalenceHarness::new`] (used by the fuzz target).
    Skip,
    /// Fall back to memory-only mode (used by PR property tests).
    MemoryOnly,
}

#[derive(Clone, Copy, Debug)]
pub struct EquivalenceOptions {
    #[cfg_attr(not(unix), expect(dead_code))]
    io_uring_fallback: IoUringFallback,
    exercise_pinned_handles: bool,
}

impl EquivalenceOptions {
    pub const fn new(io_uring_fallback: IoUringFallback, exercise_pinned_handles: bool) -> Self {
        Self {
            io_uring_fallback,
            exercise_pinned_handles,
        }
    }
}

struct PathReadResult {
    outcome: ReadOutcome<Bytes>,
    observed_etag: Option<String>,
    not_found: bool,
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

    fn is_invalid_get_range(error: &(dyn std::error::Error + 'static)) -> bool {
        fn has_cause<T: std::error::Error + 'static>(
            _: &T,
            mut current: Option<&(dyn std::error::Error + 'static)>,
        ) -> bool {
            while let Some(source) = current {
                if source.is::<T>() {
                    return true;
                }
                current = source.source();
            }
            false
        }
        let invalid = Range { start: 1, end: 0 };
        has_cause(
            &GetRange::Bounded(invalid).is_valid().unwrap_err(),
            Some(error),
        )
    }

    fn classify_error(error: &object_store::Error) -> ReadOutcome<Bytes> {
        match error {
            object_store::Error::NotFound { .. } => ReadOutcome::NotFound,
            object_store::Error::Precondition { .. } => ReadOutcome::Precondition,
            object_store::Error::Generic { source, .. }
                if Self::is_invalid_get_range(&**source) =>
            {
                ReadOutcome::InvalidRange
            }
            _ => ReadOutcome::Other,
        }
    }

    fn failed_read(error: &object_store::Error) -> PathReadResult {
        PathReadResult {
            outcome: Self::classify_error(error),
            observed_etag: None,
            not_found: matches!(error, object_store::Error::NotFound { .. }),
        }
    }

    async fn collect_get_result(result: object_store::Result<GetResult>) -> PathReadResult {
        match result {
            Ok(got) => {
                let observed_etag = got.meta.e_tag.clone();
                let range = got.range.clone();
                match got.bytes().await {
                    Ok(bytes) => PathReadResult {
                        outcome: ReadOutcome::Bytes { range, bytes },
                        observed_etag,
                        not_found: false,
                    },
                    Err(error) => Self::failed_read(&error),
                }
            }
            Err(error) => Self::failed_read(&error),
        }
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
                        observed_etag: None,
                        not_found: false,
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
pub struct EquivalenceHarness<I: CacheInspector> {
    #[cfg(unix)]
    dir: Option<tempfile::TempDir>,
    config: TierConfig,
    store: Arc<InMemory>,
    cache: Option<T4Caching>,
    model: ReferenceStore,
    pickable: Option<Arc<PickableChunks>>,
    pinned: Vec<PinnedHandle>,
    options: EquivalenceOptions,
    _inspector: PhantomData<I>,
}

impl<I: CacheInspector> EquivalenceHarness<I> {
    #[cfg(unix)]
    const MOST_WAIT: Duration = Duration::from_millis(512);

    /// Returns `None` only when `io_uring` is disallowed and `options` requests
    /// [`IoUringFallback::Skip`].
    pub fn new(scenario: &Scenario, options: EquivalenceOptions) -> Option<Self> {
        let mut harness = Self {
            #[cfg(unix)]
            dir: (!scenario.config().is_memory_only())
                .then(|| tempfile::tempdir().expect("tempdir")),
            config: scenario.config().clone(),
            store: Arc::new(InMemory::new()),
            cache: None,
            model: ReferenceStore::new(),
            pickable: None,
            pinned: Vec::new(),
            options,
            _inspector: PhantomData,
        };
        match harness.build() {
            Ok(()) => Some(harness),
            #[cfg(unix)]
            Err(error) if IoUringPolicy::allow_fallback(&error) => {
                match options.io_uring_fallback {
                    IoUringFallback::Skip => None,
                    IoUringFallback::MemoryOnly => {
                        harness.dir = None;
                        harness
                            .build()
                            .expect("memory-only T4Caching fallback must build");
                        Some(harness)
                    }
                }
            }
            Err(error) => panic!("building the cache failed: {error}"),
        }
    }

    /// A build refused for want of threads or io_uring rings, which the kernel retires a while
    /// after the last cache drops, is tried again for about a second: a fork run's workers start
    /// out building caches thousands of times a second.
    fn build(&mut self) -> t4::Result<()> {
        #[cfg(unix)]
        {
            let mut wait = Duration::from_millis(1);
            loop {
                match self.build_once() {
                    Err(t4::Error::Io(error))
                        if Self::short_of_resources(&error) && wait <= Self::MOST_WAIT =>
                    {
                        std::thread::sleep(wait);
                        wait *= 2;
                    }
                    built => return built,
                }
            }
        }
        #[cfg(not(unix))]
        {
            self.build_once()
        }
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
                builder = builder.with_disk_file(path, (config.disk_blocks() + file) * BLOCK_SIZE);
            }
            builder = builder.with_log_file(
                dir.path()
                    .join(format!("cache{}.log", config.disk_files().primary())),
            );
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

    fn cache(&self) -> &T4Caching {
        self.cache
            .as_ref()
            .expect("a cache, but while it is built again")
    }

    pub async fn run(&mut self, operations: &[Op]) {
        for (step, operation) in operations.iter().enumerate() {
            self.apply(operation).await;
            self.check_model().await;
            self.learn_versions().await;
            if self.options.exercise_pinned_handles {
                self.exercise_pinned_handles(step, operation).await;
            }
            if let Some(in_use) = self.at_rest(operation) {
                self.check_policy_can_pick(&in_use, operation);
                self.check_what_a_kill_keeps(operation).await;
            }
        }
    }

    /// A read after an operation sees the store as it is then, so this learns every version
    /// the cache can name.
    async fn learn_versions(&mut self) {
        let current_files: Vec<FileName> = self
            .model
            .files()
            .filter_map(|(file, state)| state.current().map(|_| file))
            .collect();
        for file in current_files {
            let meta = self.store.head(&StoreAdapter::path(file)).await.unwrap();
            let e_tag = meta.e_tag.expect("the store gives each version an e-tag");
            self.model.bind_current_etag(file, e_tag);
        }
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

    /// Retries: a read given up on may leave I/O in flight, holding its chunks until it's done.
    fn at_rest(&self, after: &Op) -> Option<Vec<(Tier, ChunkId)>> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match I::check_at_rest(self.cache())? {
                Ok(in_use) => return Some(in_use),
                Err(error) if Instant::now() > deadline => {
                    panic!("after {after:?}, the cache is out of step: {error}")
                }
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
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
                let head = self.cache().head(&StoreAdapter::path(file)).await;
                match head {
                    Ok(meta) => {
                        let e_tag = meta.e_tag.expect("the store gives each version an e-tag");
                        assert!(
                            self.model.allows_opened_etag(file, &e_tag),
                            "{file:?}: head returned disallowed ETag {e_tag}, the model {:?}",
                            self.model.file(file)
                        );
                        let version = self
                            .model
                            .version(&file.path_str(), &e_tag)
                            .expect("allowed ETag must have a recorded version");
                        assert_eq!(
                            meta.size,
                            version.size(),
                            "{file:?}: head size {} disagrees with ETag {e_tag} size {}",
                            meta.size,
                            version.size(),
                        );
                        self.model.observe_refresh(file, &e_tag);
                    }
                    Err(error) => {
                        assert!(
                            self.model.allows_head_size(file, None),
                            "{file:?}: head failed ({error:?}), the model {:?}",
                            self.model.file(file)
                        );
                        if matches!(error, object_store::Error::NotFound { .. }) {
                            self.model.observe_not_found(file);
                        }
                    }
                }
            }
            Op::Get(ref read) => {
                let result = StoreAdapter::read(read, self.cache()).await;
                self.check_answer(read, &result);
                self.retire_after_read(read, &result);
            }
            Op::GiveUp { ref read, polls } => {
                let completed = {
                    let mut answer = pin!(StoreAdapter::read(read, self.cache()));
                    let mut cx = Context::from_waker(Waker::noop());
                    let mut ready = None;
                    for _ in 0..polls {
                        if let Poll::Ready(result) = answer.as_mut().poll(&mut cx) {
                            ready = Some(result);
                            break;
                        }
                    }
                    ready
                };
                if let Some(result) = completed {
                    self.check_answer(read, &result);
                    self.retire_after_read(read, &result);
                } else {
                    self.model.mark_observed(read.file());
                }
            }
            Op::Restart { ref on } | Op::Kill { ref on } => {
                if matches!(operation, Op::Kill { .. }) {
                    I::abandon_persistence(self.cache());
                }
                // Drop handles and cache first so its files' lock is free for the rebuild.
                self.pinned.clear();
                self.cache = None;
                if let Some(on) = on {
                    self.config.set_disk_files(on.clone());
                }
                self.build().unwrap();
                self.model.restart();
            }
            Op::GetAtOnce(ref reads) => {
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

    fn check_answer(&self, read: &ReadRequest, result: &PathReadResult) {
        assert!(
            self.model.allows_path_read(read, &result.outcome),
            "{read:?} answered {:?}; the model: {:?}",
            result.outcome,
            self.model.file(read.file())
        );
        if let Some(e_tag) = result.observed_etag.as_deref() {
            assert!(
                self.model.allows_opened_etag(read.file(), e_tag),
                "{read:?} returned disallowed ETag {e_tag}; the model: {:?}",
                self.model.file(read.file())
            );
            let version = self.model.version(&read.file().path_str(), e_tag);
            assert!(
                result.outcome.matches(version, read.range()),
                "{read:?} bytes disagree with returned ETag {e_tag}"
            );
        }
        // When no external write left a stale ETag in KnownFiles, `T4Caching::get*` never
        // falls back to `InMemory::get_opts`, so returned bytes must be 4 KiB offset-aligned.
        if self.model.file(read.file()).stale().is_empty()
            && let ReadOutcome::Bytes { range, bytes } = &result.outcome
        {
            PageAlignment::assert_offset(bytes, range.start, "T4Caching path read");
        }
    }

    fn retire_after_read(&mut self, read: &ReadRequest, result: &PathReadResult) {
        if let Some(e_tag) = result.observed_etag.as_deref() {
            self.model.observe_refresh(read.file(), e_tag);
        } else if result.not_found {
            self.model.observe_not_found(read.file());
        } else {
            self.model
                .observe_unambiguous_path_read(read, &result.outcome);
        }
    }

    /// The harness's own check, so any other failure is the cache's.
    async fn check_model(&self) {
        for (file, state) in self.model.files() {
            let path = StoreAdapter::path(file);
            let size = self.store.head(&path).await.ok().map(|meta| meta.size);
            assert_eq!(size, state.current().map(ObjectContent::size), "{path}");
        }
    }

    /// Opens handles via `T4Caching::open` and `T4Caching::open_listed` and exercises
    /// `FileHandle::read` and `FileHandle::try_read_memory` on both newly opened and
    /// previously retained handles.
    async fn exercise_pinned_handles(&mut self, step: usize, operation: &Op) {
        if step.is_multiple_of(3) {
            for index in 0..self.config.active_file_count() {
                let file = FileName::new(index);
                match self.cache().open(&StoreAdapter::path(file)).await {
                    Ok(handle) => {
                        let e_tag = handle.meta().e_tag.clone().expect("object has ETag");
                        assert!(
                            self.model.allows_opened_etag(file, &e_tag),
                            "open returned disallowed ETag {e_tag} for {file:?}; model={:?}",
                            self.model.file(file)
                        );
                        self.model.observe_refresh(file, &e_tag);
                    }
                    Err(error) => {
                        assert!(
                            self.model.file(file).current().is_none(),
                            "open failed for existing {file:?}; model={:?}",
                            self.model.file(file)
                        );
                        if matches!(error, object_store::Error::NotFound { .. }) {
                            self.model.observe_not_found(file);
                        }
                    }
                }
            }

            let listed: Vec<_> = self.cache().list(None).try_collect().await.unwrap();
            let mut listed_files = BTreeSet::new();
            for meta in listed {
                if let Some(file) = FileName::from_path_str(meta.location.as_ref()) {
                    assert!(
                        listed_files.insert(file),
                        "duplicate listed entry for {file:?}"
                    );
                    let expected = self
                        .model
                        .file(file)
                        .current()
                        .expect("listed file must exist in model");
                    assert_eq!(
                        meta.size,
                        expected.size(),
                        "listed size mismatch for {file:?}"
                    );
                    assert_eq!(
                        meta.e_tag.as_deref(),
                        self.model.file(file).current_etag(),
                        "listed ETag mismatch for {file:?}"
                    );
                    let handle = self.cache().open_listed(meta);
                    let e_tag = handle.meta().e_tag.clone().expect("listed object has ETag");
                    assert!(
                        self.model.allows_opened_etag(file, &e_tag),
                        "open_listed returned unexpected ETag {e_tag} for {file:?}"
                    );
                    self.model.observe_refresh(file, &e_tag);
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
            if let Some(ref bytes) = mem_hit {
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
                Err(ref error) => StoreAdapter::classify_error(error),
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
