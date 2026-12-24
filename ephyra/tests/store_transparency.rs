//! While every write goes through the cache, `T4Caching` answers each `ObjectStore` read as the
//! store under it does. Unix only, as the disk tier is.
#![cfg(unix)]

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use ephyra::{Arbitrary, Gen, GenExt, Source, any, gens};
use futures_util::TryStreamExt;
use futures_util::stream::{self, BoxStream};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, CopyMode, CopyOptions, Error, GetOptions, GetRange, GetResult,
    GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    RenameTargetMode, UpdateVersion, UploadPart,
};
use pollster::block_on;
use t4::{FileHandle, T4Caching};
use t4_models::{BLOCK_SIZE, ObjectContent, PAGE_SIZE, PageAlignment};

/// Two siblings and a similar directory name exercise prefix and capacity limits.
#[derive(Arbitrary, Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ObjectName {
    First,
    Second,
    Third,
}

impl ObjectName {
    const ALL: [Self; 3] = [Self::First, Self::Second, Self::Third];

    fn from_path(path: &Path) -> Option<Self> {
        match path.as_ref() {
            "table/part-0" => Some(Self::First),
            "table2/part-0" => Some(Self::Second),
            "table/part-1" => Some(Self::Third),
            _ => None,
        }
    }

    fn path(self) -> Path {
        Path::from(match self {
            Self::First => "table/part-0",
            Self::Second => "table2/part-0",
            Self::Third => "table/part-1",
        })
    }
}

/// A size or an offset, near a page's or a block's edge.
#[derive(Arbitrary, Clone, Copy, Debug)]
struct ByteCount {
    #[ephyra(gen = gens::pick_from(vec![0, 0, 0, 1, 2]))]
    blocks: u64,
    #[ephyra(gen = gens::pick_from(vec![
        0, 1, 100, PAGE_SIZE - 1, PAGE_SIZE, PAGE_SIZE + 1, BLOCK_SIZE / 2, BLOCK_SIZE - 1,
    ]))]
    extra: u64,
}

impl ByteCount {
    fn get(self) -> u64 {
        self.blocks * BLOCK_SIZE + self.extra
    }
}

#[derive(Arbitrary, Clone, Copy, Debug)]
struct ByteSpan {
    start: ByteCount,
    len: ByteCount,
}

impl From<ByteSpan> for Range<u64> {
    fn from(span: ByteSpan) -> Self {
        span.start.get()..span.start.get() + span.len.get()
    }
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum ReadRange {
    Whole,
    Bounded(ByteSpan),
    Offset(ByteCount),
    Suffix(ByteCount),
}

impl From<ReadRange> for Option<GetRange> {
    fn from(range: ReadRange) -> Self {
        match range {
            ReadRange::Whole => None,
            ReadRange::Bounded(span) => Some(GetRange::Bounded(span.into())),
            ReadRange::Offset(start) => Some(GetRange::Offset(start.get())),
            ReadRange::Suffix(len) => Some(GetRange::Suffix(len.get())),
        }
    }
}

#[derive(Arbitrary, Clone, Copy, Debug, PartialEq, Eq)]
enum ETags {
    Current,
    Superseded,
    SupersededOrCurrent,
    Any,
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum Date {
    BeforeLastWrite,
    OfLastWrite,
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum ReadCondition {
    /// Mostly of the current version: the only such reads the cache serves.
    Match(
        #[ephyra(gen = gens::pick_from(vec![
            ETags::Current, ETags::Current, ETags::Current,
            ETags::Superseded, ETags::SupersededOrCurrent, ETags::Any,
        ]))]
        ETags,
    ),
    NoneMatch(ETags),
    ModifiedSince(Date),
    UnmodifiedSince(Date),
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum WriteMode {
    Overwrite,
    Create,
    UpdateCurrent,
    UpdateSuperseded,
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum Listing {
    Recursive,
    AfterFirst,
    Delimited,
}

#[derive(Arbitrary, Clone, Debug)]
enum Read {
    Get {
        name: ObjectName,
        range: ReadRange,
        #[ephyra(gen = gens::bool_with(0.2))]
        head: bool,
        condition: Option<ReadCondition>,
    },
    GetRanges {
        name: ObjectName,
        /// One at least: for none, stores differ on whether a missing object is an error.
        #[ephyra(gen = gens::vec(any::<ByteSpan>()).len(1..=4))]
        spans: Vec<ByteSpan>,
    },
    List {
        listing: Listing,
        only_table: bool,
    },
    /// Opens a file by metadata listed straight from the store, of its current version or the
    /// one before, as a caller that kept a listing would.
    OpenListed {
        name: ObjectName,
        superseded: bool,
    },
    /// Exercises a previously retained `FileHandle` (`try_read_memory` and `read`) against its
    /// pinned version's bytes.
    ExerciseHandle {
        #[ephyra(gen = gens::int(0usize..=3))]
        slot: usize,
        span: ByteSpan,
    },
}

#[derive(Arbitrary, Clone, Debug)]
enum Write {
    Put {
        name: ObjectName,
        size: ByteCount,
        mode: WriteMode,
    },
    PutMultipart {
        name: ObjectName,
        #[ephyra(gen = gens::vec(any::<ByteCount>()).len(1..=3))]
        parts: Vec<ByteCount>,
        #[ephyra(gen = gens::bool_with(0.8))]
        complete: bool,
    },
    Copy {
        from: ObjectName,
        to: ObjectName,
        #[ephyra(gen = gens::bool_with(0.2))]
        create_only: bool,
    },
    Rename {
        from: ObjectName,
        to: ObjectName,
        #[ephyra(gen = gens::bool_with(0.2))]
        create_only: bool,
    },
    Delete {
        name: ObjectName,
    },
}

#[derive(Arbitrary, Clone, Debug)]
enum CancelTarget {
    Get {
        name: ObjectName,
        range: ReadRange,
        #[ephyra(gen = gens::bool_with(0.2))]
        head: bool,
        condition: Option<ReadCondition>,
    },
    GetRanges {
        name: ObjectName,
        #[ephyra(gen = gens::vec(any::<ByteSpan>()).len(1..=4))]
        spans: Vec<ByteSpan>,
    },
    Put {
        name: ObjectName,
        size: ByteCount,
        mode: WriteMode,
    },
    PutMultipart {
        name: ObjectName,
        #[ephyra(gen = gens::vec(any::<ByteCount>()).len(1..=3))]
        parts: Vec<ByteCount>,
    },
}

#[derive(Arbitrary, Clone, Debug)]
struct CancelOp {
    target: CancelTarget,
    #[ephyra(gen = gens::int(0u8..=3))]
    polls: u8,
}

#[derive(Arbitrary, Clone, Debug)]
enum Step {
    Read(Read),
    Write(Write),
    Cancel(CancelOp),
    /// Shuts down or drops the cache and builds it again on the same files.
    Restart {
        graceful_shutdown: bool,
    },
}

impl Step {
    fn sequence() -> impl Gen<Value = Vec<Self>> {
        let step = |g: &mut Source| match g.index(12) {
            0 => Self::Restart {
                graceful_shutdown: g.draw(&any()),
            },
            1 => Self::Cancel(g.draw(&any())),
            2..=4 => Self::Write(g.draw(&any())),
            _ => Self::Read(g.draw(&any())),
        };
        gens::vec(step.with_shrink(|step: &Self, visit| any::<Self>().shrink(step, visit)))
            .len(1..=24)
    }
}

#[derive(Arbitrary, Clone, Debug)]
struct CacheShape {
    #[ephyra(gen = gens::int(1u64..=3))]
    memory_blocks: u64,
    #[ephyra(gen = gens::option(gens::int(1u64..=4)))]
    disk_blocks: Option<u64>,
    #[ephyra(gen = gens::option(gens::pick_from(vec![64 << 20, BLOCK_SIZE, PAGE_SIZE])))]
    write_through_limit: Option<u64>,
    #[ephyra(gen = gens::option(gens::int(1usize..=2)))]
    max_tracked_paths: Option<usize>,
}

impl CacheShape {
    fn build(&self, store: &Arc<RecordedStore>, dir: &std::path::Path) -> T4Caching {
        let mut builder = T4Caching::builder(Arc::clone(store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(self.memory_blocks * BLOCK_SIZE)
            .with_direct_io(false);
        if let Some(blocks) = self.disk_blocks {
            builder = builder
                .with_disk_file(dir.join("t4.cache"), blocks * BLOCK_SIZE)
                .with_log_file(dir.join("t4.log"));
        }
        if let Some(limit) = self.write_through_limit {
            builder = builder.with_write_through_limit(limit);
        }
        if let Some(paths) = self.max_tracked_paths {
            builder = builder.with_max_tracked_paths(paths);
        }
        builder.build().expect("the cache builds")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecordedErrorKind {
    NotFound,
    Precondition,
    NotModified,
}

#[derive(Clone, Debug)]
struct RecordedGet {
    path: Path,
    options: GetOptions,
    observed_etag: Option<String>,
    error_kind: Option<RecordedErrorKind>,
}

#[derive(Clone, Copy, Debug, Default)]
struct CancelWriteProgress {
    entered: bool,
    committed: bool,
}

/// Records each object that a get or a HEAD asks for, along with its observed ETag or
/// invalidating error kind so the oracle mirrors `KnownFiles` provenance transitions exactly.
#[derive(Debug, Default)]
struct RecordedStore {
    memory: InMemory,
    gets: Mutex<Vec<RecordedGet>>,
    cancel_mode: AtomicBool,
    cancel_write: Arc<Mutex<CancelWriteProgress>>,
}

impl RecordedStore {
    fn begin_cancel(&self) {
        *self.cancel_write.lock().unwrap() = CancelWriteProgress::default();
        self.cancel_mode.store(true, Ordering::Release);
    }

    fn end_cancel(&self) -> CancelWriteProgress {
        self.cancel_mode.store(false, Ordering::Release);
        std::mem::take(&mut *self.cancel_write.lock().unwrap())
    }

    fn is_cancel_mode(&self) -> bool {
        self.cancel_mode.load(Ordering::Acquire)
    }

    fn mark_write_entered(&self) {
        self.cancel_write.lock().unwrap().entered = true;
    }

    fn mark_write_committed(&self) {
        self.cancel_write.lock().unwrap().committed = true;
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

#[derive(Debug)]
struct CancellingMultipartUpload {
    inner: Box<dyn MultipartUpload>,
    cancel_write: Arc<Mutex<CancelWriteProgress>>,
}

#[async_trait]
impl MultipartUpload for CancellingMultipartUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part = self.inner.put_part(data);
        Box::pin(async move {
            RecordedStore::yield_once().await;
            part.await
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.cancel_write.lock().unwrap().entered = true;
        RecordedStore::yield_once().await;
        let result = self.inner.complete().await;
        self.cancel_write.lock().unwrap().committed = true;
        result
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

impl fmt::Display for RecordedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.memory.fmt(f)
    }
}

#[async_trait]
impl ObjectStore for RecordedStore {
    async fn put_opts(
        &self,
        path: &Path,
        content: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let cancel_mode = self.is_cancel_mode();
        if cancel_mode {
            self.mark_write_entered();
            Self::yield_once().await;
        }
        let result = self.memory.put_opts(path, content, options).await;
        if cancel_mode {
            self.mark_write_committed();
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let inner = self.memory.put_multipart_opts(path, options).await?;
        if self.is_cancel_mode() {
            Ok(Box::new(CancellingMultipartUpload {
                inner,
                cancel_write: Arc::clone(&self.cancel_write),
            }))
        } else {
            Ok(inner)
        }
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let cancel_mode = self.is_cancel_mode();
        if cancel_mode {
            Self::yield_once().await;
        }
        let recorded_options = options.clone();
        let head = options.head;
        let result = self.memory.get_opts(path, options).await;
        let observed_etag = result.as_ref().ok().and_then(|res| res.meta.e_tag.clone());
        let error_kind = match &result {
            Err(Error::NotFound { .. }) => Some(RecordedErrorKind::NotFound),
            Err(Error::Precondition { .. }) => Some(RecordedErrorKind::Precondition),
            Err(Error::NotModified { .. }) => Some(RecordedErrorKind::NotModified),
            _ => None,
        };
        self.gets.lock().unwrap().push(RecordedGet {
            path: path.clone(),
            options: recorded_options,
            observed_etag,
            error_kind,
        });
        if cancel_mode
            && !head
            && let Ok(res) = result
        {
            let meta = res.meta.clone();
            let range = res.range.clone();
            let attributes = res.attributes.clone();
            let extensions = res.extensions.clone();
            let bytes = res.bytes().await?;
            let mid = bytes.len() / 2;
            let first = bytes.slice(..mid);
            let second = bytes.slice(mid..);
            let payload = stream::unfold(0u8, move |stage| {
                let first = first.clone();
                let second = second.clone();
                async move {
                    match stage {
                        0 => Some((Ok(first), 1)),
                        1 => {
                            Self::yield_once().await;
                            Some((Ok(second), 2))
                        }
                        _ => None,
                    }
                }
            });
            return Ok(GetResult {
                payload: GetResultPayload::Stream(Box::pin(payload)),
                meta,
                range,
                attributes,
                extensions,
            });
        }
        result
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.memory.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.memory.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.memory.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.memory.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.memory.rename_opts(from, to, options).await
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum ObjectProvenance {
    #[default]
    Absent,
    Listed(String),
    Verified(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TrackedEntry {
    fifo_gen: u64,
    observed_gen: u64,
    provenance: ObjectProvenance,
    has_attributes: bool,
}

/// Exact per-path metadata provenance tracker mirroring `KnownFiles` + `BoundedPathMap`
/// (`Absent`, `Listed(e_tag)`, `Verified(e_tag)`), including FIFO eviction and observation
/// generation watermark checks during `LIST`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct MetadataProvenance {
    entries: HashMap<Path, TrackedEntry>,
    fifo: VecDeque<(u64, Path)>,
    current_generation: u64,
    max_evicted_generation: u64,
    max_tracked_paths: Option<usize>,
}

impl MetadataProvenance {
    fn new(max_tracked_paths: Option<usize>) -> Self {
        Self {
            entries: HashMap::new(),
            fifo: VecDeque::new(),
            current_generation: 0,
            max_evicted_generation: 0,
            max_tracked_paths,
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.fifo.clear();
        self.current_generation = 0;
        self.max_evicted_generation = 0;
    }

    fn get_path(&self, path: &Path) -> ObjectProvenance {
        self.entries
            .get(path)
            .map_or(ObjectProvenance::Absent, |entry| entry.provenance.clone())
    }

    fn get(&self, name: ObjectName) -> ObjectProvenance {
        self.get_path(&name.path())
    }

    fn e_tag(&self, name: ObjectName) -> Option<&str> {
        match self
            .entries
            .get(&name.path())
            .map(|entry| &entry.provenance)
        {
            Some(ObjectProvenance::Listed(e_tag) | ObjectProvenance::Verified(e_tag)) => {
                Some(e_tag.as_str())
            }
            _ => None,
        }
    }

    fn is_listed_path(&self, path: &Path, e_tag: &str) -> bool {
        matches!(
            self.entries.get(path).map(|entry| &entry.provenance),
            Some(ObjectProvenance::Listed(tag)) if tag == e_tag
        )
    }

    fn is_listed(&self, name: ObjectName, e_tag: &str) -> bool {
        self.is_listed_path(&name.path(), e_tag)
    }

    /// Mirrors `BoundedPathMap::insert`: updating an existing key preserves its FIFO slot while
    /// advancing `observed_gen`; inserting an absent key evicts the oldest live entry when at
    /// capacity (updating `max_evicted_generation` from `observed_gen`) and assigns the new
    /// `current_generation` as both `fifo_gen` and `observed_gen`.
    fn insert_with_attrs(
        &mut self,
        path: Path,
        provenance: ObjectProvenance,
        has_attributes: bool,
    ) {
        if let Some(existing) = self.entries.get(&path)
            && existing.provenance == provenance
            && (existing.has_attributes || !has_attributes)
        {
            return;
        }
        if let Some(existing) = self.entries.get_mut(&path) {
            self.current_generation = self.current_generation.wrapping_add(1);
            existing.observed_gen = self.current_generation;
            existing.provenance = provenance;
            existing.has_attributes = has_attributes;
            return;
        }
        if let Some(cap) = self.max_tracked_paths {
            while self.entries.len() >= cap {
                let Some((evicted_fifo_gen, oldest)) = self.fifo.pop_front() else {
                    break;
                };
                if let Some(entry) = self.entries.get(&oldest)
                    && entry.fifo_gen == evicted_fifo_gen
                {
                    let observed = entry.observed_gen;
                    self.entries.remove(&oldest);
                    self.max_evicted_generation = self.max_evicted_generation.max(observed);
                }
            }
        }
        self.current_generation = self.current_generation.wrapping_add(1);
        let observed_gen = self.current_generation;
        self.entries.insert(
            path.clone(),
            TrackedEntry {
                fifo_gen: observed_gen,
                observed_gen,
                provenance,
                has_attributes,
            },
        );
        self.fifo.push_back((observed_gen, path));
    }

    /// Mirrors `KnownFiles::remember_listed`: preserves any existing `Verified` entry and
    /// installs `Listed(e_tag)` only when the path is currently `Absent` or `Listed(_)`.
    fn open_listed_path(&mut self, path: Path, e_tag: String) {
        if matches!(
            self.entries.get(&path).map(|entry| &entry.provenance),
            Some(ObjectProvenance::Verified(_))
        ) {
            return;
        }
        self.insert_with_attrs(path, ObjectProvenance::Listed(e_tag), false);
    }

    fn open_listed(&mut self, name: ObjectName, e_tag: String) {
        self.open_listed_path(name.path(), e_tag);
    }

    fn observe_verified(&mut self, name: ObjectName, e_tag: String) {
        self.insert_with_attrs(name.path(), ObjectProvenance::Verified(e_tag), true);
    }

    /// Replays `KnownFiles::remember` with `before_listing` across each listed object in stream
    /// order: skips already-`Verified` paths of the same ETag, updates existing entries in place
    /// when `observed_gen <= before_generation`, and inserts absent paths while
    /// `max_evicted_generation <= before_generation`.
    fn observe_listing(&mut self, objects: &[ObjectMeta]) {
        let before_generation = self.current_generation;
        for meta in objects {
            let Some(e_tag) = meta.e_tag.clone() else {
                continue;
            };
            match self.entries.get(&meta.location) {
                Some(entry) => {
                    if matches!(
                        &entry.provenance,
                        ObjectProvenance::Verified(existing)
                            if Some(existing.as_str()) == meta.e_tag.as_deref()
                    ) {
                        continue;
                    }
                    if entry.observed_gen > before_generation {
                        continue;
                    }
                }
                None => {
                    if self.max_evicted_generation > before_generation {
                        continue;
                    }
                }
            }
            self.insert_with_attrs(
                meta.location.clone(),
                ObjectProvenance::Verified(e_tag),
                false,
            );
        }
    }

    fn bump_observation(&mut self, name: ObjectName) {
        if let Some(existing) = self.entries.get_mut(&name.path()) {
            self.current_generation = self.current_generation.wrapping_add(1);
            existing.observed_gen = self.current_generation;
        }
    }

    fn invalidate(&mut self, name: ObjectName) {
        self.entries.remove(&name.path());
    }
}

struct RetainedHandle {
    name: ObjectName,
    e_tag: String,
    handle: FileHandle,
}

/// A cache over a store that nothing else writes.
struct CachedStore {
    shape: CacheShape,
    dir: tempfile::TempDir,
    store: Arc<RecordedStore>,
    /// Independent shadow store executing every mutation identically so dropped writes or
    /// spurious write errors fail immediately rather than hiding behind shared backing state.
    reference: InMemory,
    /// `None` only while it is built again: its files are locked until it drops.
    cache: Option<T4Caching>,
    /// The version each object had before its last write.
    superseded: HashMap<ObjectName, ObjectMeta>,
    /// Versions retired by a local mutation; preserved across clean restarts (`shutdown` and
    /// `Drop`), which drain pending writes and seal the persistence log.
    retired_versions: HashSet<(ObjectName, String)>,
    /// Committed bytes for every `(name, e_tag)` observed so retained handles are verified
    /// against their exact pinned version.
    versions: HashMap<(ObjectName, String), Bytes>,
    /// Exact per-object `KnownFiles` provenance state machine.
    provenance: MetadataProvenance,
    /// Selected handles returned by `open_listed`, exercised across later reads and writes.
    retained_handles: Vec<RetainedHandle>,
    contents_written: u64,
}

impl CachedStore {
    fn new(shape: CacheShape) -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let store = Arc::new(RecordedStore::default());
        let reference = InMemory::new();
        let mut versions = HashMap::new();
        for name in ObjectName::ALL {
            let content = Bytes::from_static(b"stored before");
            let options: PutOptions = Self::attributes(0).into();
            let stored =
                block_on(store.put_opts(&name.path(), content.clone().into(), options.clone()))
                    .unwrap();
            let ref_put =
                block_on(reference.put_opts(&name.path(), content.clone().into(), options))
                    .unwrap();
            assert_eq!(stored.e_tag, ref_put.e_tag, "initial e_tag");
            let e_tag = stored.e_tag.expect("InMemory assigns an e_tag");
            versions.insert((name, e_tag), content);
        }
        let provenance = MetadataProvenance::new(shape.max_tracked_paths);
        let cache = Some(shape.build(&store, dir.path()));
        Self {
            shape,
            dir,
            store,
            reference,
            cache,
            superseded: HashMap::new(),
            retired_versions: HashSet::new(),
            versions,
            provenance,
            retained_handles: Vec::new(),
            contents_written: 0,
        }
    }

    fn cache(&self) -> &T4Caching {
        self.cache.as_ref().expect("a cache, but while rebuilt")
    }

    fn assert_at_rest(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match self.cache().check_at_rest() {
                Ok(_) => return,
                Err(error) if Instant::now() > deadline => {
                    panic!("cache failed check_at_rest: {error}");
                }
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
    }

    async fn stored(&self, name: ObjectName) -> Option<ObjectMeta> {
        self.store.memory.head(&name.path()).await.ok()
    }

    fn next_content(&mut self, size: ByteCount) -> Bytes {
        self.contents_written += 1;
        ObjectContent::new(self.contents_written, size.get())
            .whole_bytes()
            .into()
    }

    /// Those of the `write`th content written, so that no two versions share them.
    fn attributes(write: u64) -> Attributes {
        Attributes::from_iter([(Attribute::ContentType, format!("test/{write}"))])
    }

    async fn apply(&mut self, step: &Step) {
        match step {
            Step::Read(read) => self.compare(read).await,
            Step::Write(write) => self.write(write).await,
            Step::Cancel(cancel) => self.cancel(cancel).await,
            Step::Restart { graceful_shutdown } => {
                self.assert_at_rest();
                if *graceful_shutdown {
                    self.cache().shutdown().await.unwrap();
                }
                // Fresh `KnownFiles` starts empty after restart, while retired versions and
                // superseded metadata remain invalid across clean restarts.
                self.provenance.clear();
                // Drop retained handles before `self.cache = None` so disk locks release.
                self.retained_handles.clear();
                self.cache = None;
                self.cache = Some(self.shape.build(&self.store, self.dir.path()));
            }
        }
    }

    fn may_lack_attributes_for_if_match(
        &self,
        name: ObjectName,
        current_etag: Option<&str>,
    ) -> bool {
        current_etag.is_some_and(|e_tag| self.provenance.is_listed(name, e_tag))
    }

    async fn apply_recorded_gets(&mut self) {
        let events: Vec<RecordedGet> = std::mem::take(&mut *self.store.gets.lock().unwrap());
        for event in events {
            let Some(name) = ObjectName::from_path(&event.path) else {
                continue;
            };
            if let Some(e_tag) = event.observed_etag {
                self.provenance.observe_verified(name, e_tag);
            } else if let Some(kind) = event.error_kind {
                match kind {
                    RecordedErrorKind::NotFound => self.provenance.invalidate(name),
                    RecordedErrorKind::Precondition | RecordedErrorKind::NotModified => {
                        let kept_meta = match self.provenance.e_tag(name) {
                            Some(tag) => {
                                let stored = self.stored(name).await;
                                if stored.as_ref().and_then(|m| m.e_tag.as_deref()) == Some(tag) {
                                    stored
                                } else {
                                    self.superseded
                                        .get(&name)
                                        .filter(|m| m.e_tag.as_deref() == Some(tag))
                                        .cloned()
                                }
                            }
                            None => None,
                        };
                        let compatible = kept_meta.is_some_and(|meta| {
                            matches!(
                                (kind, event.options.check_preconditions(&meta)),
                                (
                                    RecordedErrorKind::Precondition,
                                    Err(Error::Precondition { .. })
                                ) | (
                                    RecordedErrorKind::NotModified,
                                    Err(Error::NotModified { .. })
                                )
                            )
                        });
                        if compatible {
                            self.provenance.bump_observation(name);
                        } else {
                            self.provenance.invalidate(name);
                        }
                    }
                }
            }
        }
    }

    async fn compare(&mut self, read: &Read) {
        match *read {
            Read::Get {
                name,
                range,
                head,
                condition,
            } => {
                let options = GetOptions {
                    range: range.into(),
                    head,
                    ..self.conditional(name, condition).await
                };
                // Its caller asked that the store be asked nothing (`doc/03-cache.md`, decision 11):
                // empty attributes are permitted only on a zero-request cache hit served from
                // `Listed(current_etag)` provenance.
                let current_etag = self.stored(name).await.and_then(|meta| meta.e_tag);
                let may_lack_attributes = !head
                    && matches!(condition, Some(ReadCondition::Match(ETags::Current)))
                    && self.may_lack_attributes_for_if_match(name, current_etag.as_deref());
                self.compare_get(name, options, may_lack_attributes).await;
            }
            Read::GetRanges { name, ref spans } => self.compare_get_ranges(name, spans).await,
            Read::List {
                listing,
                only_table,
            } => self.compare_listing(listing, only_table).await,
            Read::OpenListed { name, superseded } => {
                let listed = if superseded {
                    self.superseded.get(&name).cloned()
                } else {
                    self.stored(name).await
                };
                if let Some(meta) = listed {
                    let listed_etag = meta.e_tag.clone().expect("InMemory assigns an e_tag");
                    let handle = self.cache().open_listed(meta);
                    let handle_etag = handle
                        .meta()
                        .e_tag
                        .clone()
                        .expect("opened handle carries an e_tag");
                    if !superseded {
                        assert_eq!(handle_etag, listed_etag, "open_listed current e_tag");
                    }
                    assert!(
                        self.versions.contains_key(&(name, handle_etag.clone())),
                        "open_listed returned unknown version ({name:?}, {handle_etag})"
                    );
                    self.provenance.open_listed(name, listed_etag);
                    self.check_handle_memory_probe(&handle, name, &handle_etag, 0..PAGE_SIZE);
                    if self.retained_handles.len() >= 4 {
                        self.retained_handles.remove(0);
                    }
                    self.retained_handles.push(RetainedHandle {
                        name,
                        e_tag: handle_etag,
                        handle,
                    });
                }
            }
            Read::ExerciseHandle { slot, span } => {
                if self.retained_handles.is_empty() {
                    return;
                }
                let index = slot % self.retained_handles.len();
                self.exercise_handle(index, span.into()).await;
            }
        }
    }

    /// Executes every mutation identically against both `T4Caching` and the independent shadow
    /// `InMemory` store, verifying return outcomes, error kinds, ETags, and post-write state.
    async fn write(&mut self, write: &Write) {
        let mut before = Vec::new();
        for name in ObjectName::ALL {
            before.push((name, self.stored(name).await));
        }
        match *write {
            Write::Put { name, size, mode } => {
                let content = self.next_content(size);
                let options = PutOptions {
                    mode: self.put_mode(name, mode).await,
                    attributes: Self::attributes(self.contents_written),
                    ..PutOptions::default()
                };
                let answered = self
                    .cache()
                    .put_opts(&name.path(), content.clone().into(), options.clone())
                    .await;
                let expected = self
                    .reference
                    .put_opts(&name.path(), content.into(), options)
                    .await;
                self.provenance.invalidate(name);
                if let Some((expected, answered)) = Self::both_succeed(expected, answered) {
                    assert_eq!(answered.e_tag, expected.e_tag, "put e_tag");
                    assert_eq!(answered.version, expected.version, "put version");
                }
            }
            Write::PutMultipart {
                name,
                ref parts,
                complete,
            } => {
                let options = PutMultipartOptions {
                    attributes: Self::attributes(self.contents_written + 1),
                    ..PutMultipartOptions::default()
                };
                let answered_upload = self
                    .cache()
                    .put_multipart_opts(&name.path(), options.clone())
                    .await;
                let expected_upload = self
                    .reference
                    .put_multipart_opts(&name.path(), options)
                    .await;
                let (mut expected_upload, mut answered_upload) =
                    Self::both_succeed(expected_upload, answered_upload)
                        .expect("multipart upload starts");
                for &part in parts {
                    let content = self.next_content(part);
                    let answered = answered_upload.put_part(content.clone().into()).await;
                    let expected = expected_upload.put_part(content.into()).await;
                    Self::both_succeed(expected, answered);
                }
                if complete {
                    let answered = answered_upload.complete().await;
                    let expected = expected_upload.complete().await;
                    self.provenance.invalidate(name);
                    if let Some((expected, answered)) = Self::both_succeed(expected, answered) {
                        assert_eq!(answered.e_tag, expected.e_tag, "multipart e_tag");
                        assert_eq!(answered.version, expected.version, "multipart version");
                    }
                } else {
                    let answered = answered_upload.abort().await;
                    let expected = expected_upload.abort().await;
                    Self::both_succeed(expected, answered);
                }
            }
            Write::Copy {
                from,
                to,
                create_only,
            } => {
                let mode = if create_only {
                    CopyMode::Create
                } else {
                    CopyMode::Overwrite
                };
                let options = CopyOptions::new().with_mode(mode);
                let answered = self
                    .cache()
                    .copy_opts(&from.path(), &to.path(), options.clone())
                    .await;
                let expected = self
                    .reference
                    .copy_opts(&from.path(), &to.path(), options)
                    .await;
                self.provenance.invalidate(to);
                Self::both_succeed(expected, answered);
            }
            Write::Rename {
                from,
                to,
                create_only,
            } => {
                let mode = if create_only {
                    RenameTargetMode::Create
                } else {
                    RenameTargetMode::Overwrite
                };
                let options = RenameOptions::new().with_target_mode(mode);
                let answered = self
                    .cache()
                    .rename_opts(&from.path(), &to.path(), options.clone())
                    .await;
                let expected = self
                    .reference
                    .rename_opts(&from.path(), &to.path(), options)
                    .await;
                self.provenance.invalidate(from);
                self.provenance.invalidate(to);
                Self::both_succeed(expected, answered);
            }
            Write::Delete { name } => {
                let answered = self.cache().delete(&name.path()).await;
                let expected = self.reference.delete(&name.path()).await;
                self.provenance.invalidate(name);
                Self::both_succeed(expected, answered);
            }
        }
        self.finish_write_accounting(before).await;
    }

    fn poll_n_times<F: Future>(future: F, polls: u8) -> Option<F::Output> {
        let mut future = pin!(future);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..polls {
            if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
                return Some(out);
            }
        }
        None
    }

    async fn cancel(&mut self, cancel: &CancelOp) {
        match cancel.target {
            CancelTarget::Get {
                name,
                range,
                head,
                condition,
            } => {
                let options = GetOptions {
                    range: range.into(),
                    head,
                    ..self.conditional(name, condition).await
                };
                self.store.gets.lock().unwrap().clear();
                self.store.begin_cancel();
                {
                    let cache = self.cache();
                    let path = name.path();
                    let _ = Self::poll_n_times(
                        async move {
                            let res = cache.get_opts(&path, options).await?;
                            if !head {
                                let _ = res.bytes().await?;
                            }
                            Ok::<_, Error>(())
                        },
                        cancel.polls,
                    );
                }
                let _ = self.store.end_cancel();
                self.apply_recorded_gets().await;
            }
            CancelTarget::GetRanges { name, ref spans } => {
                let ranges: Vec<Range<u64>> = spans.iter().map(|&span| span.into()).collect();
                self.store.gets.lock().unwrap().clear();
                self.store.begin_cancel();
                {
                    let cache = self.cache();
                    let path = name.path();
                    let _ = Self::poll_n_times(cache.get_ranges(&path, &ranges), cancel.polls);
                }
                let _ = self.store.end_cancel();
                self.apply_recorded_gets().await;
            }
            CancelTarget::Put { name, size, mode } => {
                let mut before = Vec::new();
                for obj in ObjectName::ALL {
                    before.push((obj, self.stored(obj).await));
                }
                let content = self.next_content(size);
                let options = PutOptions {
                    mode: self.put_mode(name, mode).await,
                    attributes: Self::attributes(self.contents_written),
                    ..PutOptions::default()
                };
                self.store.begin_cancel();
                {
                    let cache = self.cache();
                    let path = name.path();
                    let payload: PutPayload = content.clone().into();
                    let opts = options.clone();
                    let _ = Self::poll_n_times(cache.put_opts(&path, payload, opts), cancel.polls);
                }
                let progress = self.store.end_cancel();
                if progress.committed {
                    let _ = self
                        .reference
                        .put_opts(&name.path(), content.into(), options)
                        .await;
                    self.provenance.invalidate(name);
                    self.finish_write_accounting(before).await;
                } else {
                    if progress.entered {
                        self.provenance.invalidate(name);
                    }
                    self.assert_backing_matches_reference().await;
                }
            }
            CancelTarget::PutMultipart { name, ref parts } => {
                let mut before = Vec::new();
                for obj in ObjectName::ALL {
                    before.push((obj, self.stored(obj).await));
                }
                let options = PutMultipartOptions {
                    attributes: Self::attributes(self.contents_written + 1),
                    ..PutMultipartOptions::default()
                };
                let part_contents: Vec<Bytes> =
                    parts.iter().map(|&part| self.next_content(part)).collect();
                self.store.begin_cancel();
                {
                    let cache = self.cache();
                    let path = name.path();
                    let opts = options.clone();
                    let pieces = part_contents.clone();
                    let _ = Self::poll_n_times(
                        async move {
                            let mut upload = cache.put_multipart_opts(&path, opts).await?;
                            for piece in pieces {
                                upload.put_part(piece.into()).await?;
                            }
                            upload.complete().await
                        },
                        cancel.polls,
                    );
                }
                let progress = self.store.end_cancel();
                if progress.committed {
                    let mut expected_upload = self
                        .reference
                        .put_multipart_opts(&name.path(), options)
                        .await
                        .expect("reference multipart upload starts");
                    for piece in part_contents {
                        expected_upload
                            .put_part(piece.into())
                            .await
                            .expect("reference multipart part succeeds");
                    }
                    expected_upload
                        .complete()
                        .await
                        .expect("reference multipart completes");
                    self.provenance.invalidate(name);
                    self.finish_write_accounting(before).await;
                } else {
                    if progress.entered {
                        self.provenance.invalidate(name);
                    }
                    self.assert_backing_matches_reference().await;
                }
            }
        }
    }

    async fn finish_write_accounting(&mut self, before: Vec<(ObjectName, Option<ObjectMeta>)>) {
        self.assert_backing_matches_reference().await;
        for (name, meta) in before {
            let after = self.stored(name).await;
            if after == meta {
                continue;
            }
            if let Some(old_meta) = meta {
                if let Some(old_etag) = old_meta.e_tag.as_deref()
                    && after.as_ref().map(|m| (m.e_tag.as_deref(), m.size))
                        != Some((Some(old_etag), old_meta.size))
                {
                    self.retired_versions.insert((name, old_etag.to_owned()));
                }
                self.superseded.insert(name, old_meta);
            }
            self.provenance.invalidate(name);
            if let Some(after_meta) = after
                && let Some(e_tag) = after_meta.e_tag
            {
                let body = Self::body(
                    self.store
                        .memory
                        .get(&name.path())
                        .await
                        .expect("committed object reads"),
                )
                .await;
                self.versions.insert((name, e_tag), body);
            }
        }
    }

    async fn assert_backing_matches_reference(&self) {
        for name in ObjectName::ALL {
            let path = name.path();
            let actual = self.store.memory.get(&path).await;
            let expected = self.reference.get(&path).await;
            let Some((expected, actual)) = Self::both_succeed(expected, actual) else {
                continue;
            };
            assert_eq!(actual.meta.location, expected.meta.location, "location");
            assert_eq!(actual.meta.size, expected.meta.size, "size");
            assert_eq!(actual.meta.e_tag, expected.meta.e_tag, "e_tag");
            assert_eq!(actual.meta.version, expected.meta.version, "version");
            assert_eq!(actual.attributes, expected.attributes, "attributes");
            Self::assert_same_bytes(&Self::body(actual).await, &Self::body(expected).await);
        }
    }

    fn check_handle_memory_probe(
        &self,
        handle: &FileHandle,
        name: ObjectName,
        e_tag: &str,
        range: Range<u64>,
    ) {
        let expected_all = self
            .versions
            .get(&(name, e_tag.to_owned()))
            .expect("handle version recorded");
        let resolved = GetRange::Bounded(range.clone()).as_range(expected_all.len() as u64);
        let retired = self.retired_versions.contains(&(name, e_tag.to_owned()));
        let hit = handle.try_read_memory(range);
        match (resolved, hit) {
            (Err(_), None) | (Ok(_), None) => {}
            (Err(_), Some(got)) => {
                panic!(
                    "try_read_memory returned {} bytes for invalid range on ({name:?}, {e_tag})",
                    got.len()
                );
            }
            (Ok(_), Some(got)) if retired => {
                panic!(
                    "try_read_memory returned {} bytes for locally retired version ({name:?}, {e_tag})",
                    got.len()
                );
            }
            (Ok(resolved), Some(got)) => {
                let expected = expected_all.slice(resolved.start as usize..resolved.end as usize);
                Self::assert_same_bytes(&got, &expected);
                PageAlignment::assert_offset(&got, resolved.start, "FileHandle::try_read_memory");
            }
        }
    }

    async fn exercise_handle(&mut self, index: usize, range: Range<u64>) {
        let name = self.retained_handles[index].name;
        let e_tag = self.retained_handles[index].e_tag.clone();
        self.check_handle_memory_probe(
            &self.retained_handles[index].handle,
            name,
            &e_tag,
            range.clone(),
        );
        let expected_all = self
            .versions
            .get(&(name, e_tag.clone()))
            .expect("retained handle version recorded")
            .clone();
        let resolved = GetRange::Bounded(range.clone()).as_range(expected_all.len() as u64);
        let retired = self.retired_versions.contains(&(name, e_tag.clone()));
        self.store.gets.lock().unwrap().clear();
        let result = self.retained_handles[index].handle.read(range, None).await;
        self.apply_recorded_gets().await;
        let still_current = self
            .stored(name)
            .await
            .and_then(|meta| meta.e_tag)
            .as_deref()
            == Some(e_tag.as_str());

        match (resolved, result) {
            (Err(_), Err(_)) => {}
            (Err(_), Ok(got)) => {
                panic!(
                    "FileHandle::read returned {} bytes for invalid range on ({name:?}, {e_tag})",
                    got.len(),
                );
            }
            (Ok(_), Ok(got)) if retired => {
                panic!(
                    "FileHandle::read returned {} bytes for locally retired version ({name:?}, {e_tag})",
                    got.len(),
                );
            }
            (Ok(resolved), Ok(got)) => {
                let expected = expected_all.slice(resolved.start as usize..resolved.end as usize);
                Self::assert_same_bytes(&got, &expected);
                PageAlignment::assert_offset(&got, resolved.start, "FileHandle::read");
            }
            (Ok(_), Err(error)) if retired || !still_current => {
                assert!(
                    matches!(error, Error::Precondition { .. } | Error::NotFound { .. }),
                    "stale FileHandle::read failed with unexpected error: {error:?}"
                );
            }
            (Ok(_), Err(error)) => {
                panic!("current FileHandle::read failed for ({name:?}, {e_tag}): {error:?}");
            }
        }
    }

    async fn put_mode(&self, name: ObjectName, mode: WriteMode) -> PutMode {
        let update = |meta: Option<&ObjectMeta>| {
            PutMode::Update(UpdateVersion {
                e_tag: Some(Self::e_tag(meta)),
                version: None,
            })
        };
        match mode {
            WriteMode::Overwrite => PutMode::Overwrite,
            WriteMode::Create => PutMode::Create,
            WriteMode::UpdateCurrent => update(self.stored(name).await.as_ref()),
            WriteMode::UpdateSuperseded => update(self.superseded.get(&name)),
        }
    }

    fn e_tag(meta: Option<&ObjectMeta>) -> String {
        meta.and_then(|meta| meta.e_tag.clone())
            .unwrap_or_else(|| "\"never written\"".to_owned())
    }

    async fn conditional(&self, name: ObjectName, condition: Option<ReadCondition>) -> GetOptions {
        let stored = self.stored(name).await;
        let e_tags = |e_tags| {
            let current = Self::e_tag(stored.as_ref());
            let superseded = Self::e_tag(self.superseded.get(&name));
            Some(match e_tags {
                ETags::Current => current,
                ETags::Superseded => superseded,
                ETags::SupersededOrCurrent => format!("{superseded}, {current}"),
                ETags::Any => "*".to_owned(),
            })
        };
        let date = |date| {
            let written = stored.as_ref()?.last_modified;
            Some(match date {
                Date::BeforeLastWrite => written - Duration::from_secs(1),
                Date::OfLastWrite => written,
            })
        };
        let mut options = GetOptions::default();
        match condition {
            None => {}
            Some(ReadCondition::Match(tags)) => options.if_match = e_tags(tags),
            Some(ReadCondition::NoneMatch(tags)) => options.if_none_match = e_tags(tags),
            Some(ReadCondition::ModifiedSince(since)) => options.if_modified_since = date(since),
            Some(ReadCondition::UnmodifiedSince(since)) => {
                options.if_unmodified_since = date(since);
            }
        }
        options
    }

    /// Attributes may be lacking only where the cache asked the store nothing: an answer it got
    /// tells them.
    async fn compare_get(
        &mut self,
        name: ObjectName,
        options: GetOptions,
        may_lack_attributes: bool,
    ) {
        let path = name.path();
        let head = options.head;
        let expected = self.store.memory.get_opts(&path, options.clone()).await;
        self.store.gets.lock().unwrap().clear();
        let answered = self.cache().get_opts(&path, options).await;
        let asked = self
            .store
            .gets
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.path == path);
        self.apply_recorded_gets().await;
        let Some((expected, answered)) = Self::both_succeed(expected, answered) else {
            return;
        };
        assert_eq!(answered.meta, expected.meta, "metadata");
        assert_eq!(answered.range, expected.range, "range");
        if !(may_lack_attributes && !asked && answered.attributes.is_empty()) {
            assert_eq!(answered.attributes, expected.attributes, "attributes");
        }
        // `InMemory` sends a HEAD's body all the same.
        if !head {
            Self::assert_same_bytes(&Self::body(answered).await, &Self::body(expected).await);
        }
    }

    async fn compare_get_ranges(&mut self, name: ObjectName, spans: &[ByteSpan]) {
        let path = name.path();
        let ranges: Vec<Range<u64>> = spans.iter().map(|&span| span.into()).collect();
        let expected = self.store.memory.get_ranges(&path, &ranges).await;
        self.store.gets.lock().unwrap().clear();
        let answered = self.cache().get_ranges(&path, &ranges).await;
        self.apply_recorded_gets().await;
        let Some((expected, answered)) = Self::both_succeed(expected, answered) else {
            return;
        };
        assert_eq!(answered.len(), expected.len(), "ranges answered");
        for (answered, expected) in answered.iter().zip(&expected) {
            Self::assert_same_bytes(answered, expected);
        }
    }

    async fn compare_listing(&mut self, listing: Listing, only_table: bool) {
        let table = Path::from("table");
        let prefix = only_table.then_some(&table);
        let (raw_objects, answered) = Self::list(self.cache(), listing, prefix).await;
        let (_, expected) = Self::list(&self.store.memory, listing, prefix).await;
        assert_eq!(answered, expected);
        self.provenance.observe_listing(&raw_objects);
    }

    /// Returns `(raw_objects, (sorted_objects, sorted_prefixes))` so comparison is order-agnostic
    /// while `MetadataProvenance::observe_listing` replays the exact stream order `T4Caching` saw.
    async fn list(
        store: &dyn ObjectStore,
        listing: Listing,
        prefix: Option<&Path>,
    ) -> (Vec<ObjectMeta>, (Vec<ObjectMeta>, Vec<Path>)) {
        let after = ObjectName::First.path();
        let (raw_objects, mut prefixes) = match listing {
            Listing::Recursive => (store.list(prefix).try_collect().await.unwrap(), Vec::new()),
            Listing::AfterFirst => {
                let listed = store.list_with_offset(prefix, &after);
                (listed.try_collect().await.unwrap(), Vec::new())
            }
            Listing::Delimited => {
                let listed = store.list_with_delimiter(prefix).await.unwrap();
                (listed.objects, listed.common_prefixes)
            }
        };
        let mut objects = raw_objects.clone();
        objects.sort_by(|a: &ObjectMeta, b| a.location.cmp(&b.location));
        prefixes.sort();
        (raw_objects, (objects, prefixes))
    }

    /// Both answers, unless both failed, with the same kind of error.
    fn both_succeed<T>(
        expected: object_store::Result<T>,
        answered: object_store::Result<T>,
    ) -> Option<(T, T)> {
        match (expected, answered) {
            (Ok(expected), Ok(answered)) => Some((expected, answered)),
            (Err(expected), Err(answered)) => {
                Self::assert_same_kind(&expected, &answered);
                None
            }
            (Ok(_), Err(answered)) => panic!("the store answers, the cache fails: {answered}"),
            (Err(expected), Ok(_)) => panic!("the cache answers, the store fails: {expected}"),
        }
    }

    fn assert_same_kind(expected: &Error, answered: &Error) {
        assert_eq!(
            std::mem::discriminant(answered),
            std::mem::discriminant(expected),
            "the cache fails with {answered:?}, the store with {expected:?}"
        );
    }

    async fn body(result: GetResult) -> Bytes {
        result.bytes().await.expect("the body reads")
    }

    /// Without `assert_eq!`, which would print megabytes.
    fn assert_same_bytes(answered: &Bytes, expected: &Bytes) {
        if answered == expected {
            return;
        }
        assert_eq!(answered.len(), expected.len(), "bytes answered");
        let differs = answered.iter().zip(expected).position(|(a, b)| a != b);
        panic!("the bytes differ from {differs:?} on");
    }
}

#[ephyra::test(gen = (any::<CacheShape>(), Step::sequence()), tests = 2_000)]
fn the_cache_answers_as_the_store(shape: CacheShape, steps: Vec<Step>) {
    let mut cached = CachedStore::new(shape);
    block_on(async {
        for step in &steps {
            cached.apply(step).await;
        }
    });
    cached.assert_at_rest();
}

#[test]
fn metadata_provenance_distinguishes_verified_and_write_through_listed_sequences() {
    // 1. Direct state-machine transitions.
    let mut tracker = MetadataProvenance::new(None);
    assert_eq!(tracker.get(ObjectName::First), ObjectProvenance::Absent);

    tracker.open_listed(ObjectName::First, "v1".into());
    assert!(tracker.is_listed(ObjectName::First, "v1"));

    // Store observation upgrades Listed -> Verified; later open_listed keeps Verified even for
    // another ETag (mirroring KnownFiles::remember_listed).
    tracker.observe_verified(ObjectName::First, "v1".into());
    assert_eq!(
        tracker.get(ObjectName::First),
        ObjectProvenance::Verified("v1".into())
    );
    assert!(!tracker.is_listed(ObjectName::First, "v1"));
    tracker.open_listed(ObjectName::First, "v1".into());
    assert_eq!(
        tracker.get(ObjectName::First),
        ObjectProvenance::Verified("v1".into())
    );
    tracker.open_listed(ObjectName::First, "v0".into());
    assert_eq!(
        tracker.get(ObjectName::First),
        ObjectProvenance::Verified("v1".into())
    );

    // Local mutation resets provenance to Absent so a subsequent open_listed installs Listed.
    tracker.invalidate(ObjectName::First);
    assert_eq!(tracker.get(ObjectName::First), ObjectProvenance::Absent);
    tracker.open_listed(ObjectName::First, "v2".into());
    assert!(tracker.is_listed(ObjectName::First, "v2"));

    // Capacity-1 FIFO eviction: inserting Second evicts First back to Absent.
    let mut cap1 = MetadataProvenance::new(Some(1));
    cap1.observe_verified(ObjectName::First, "v1".into());
    cap1.observe_verified(ObjectName::Second, "s1".into());
    assert_eq!(cap1.get(ObjectName::First), ObjectProvenance::Absent);
    cap1.open_listed(ObjectName::First, "v1".into());
    assert!(cap1.is_listed(ObjectName::First, "v1"));
    assert_eq!(cap1.get(ObjectName::Second), ObjectProvenance::Absent);

    // 2. End-to-end CachedStore sequences with write-through enabled.
    let shape = CacheShape {
        memory_blocks: 2,
        disk_blocks: Some(2),
        write_through_limit: Some(64 << 20),
        max_tracked_paths: None,
    };
    let mut cached = CachedStore::new(shape);
    let small = ByteCount {
        blocks: 0,
        extra: 100,
    };

    block_on(async {
        // Sequence A: PUT(V2) -> GET(V2) -> open_listed(V2) -> If-Match(V2) requires verified
        // attributes (open_listed must not downgrade Verified(V2) to Listed(V2)).
        cached
            .apply(&Step::Write(Write::Put {
                name: ObjectName::First,
                size: small,
                mode: WriteMode::Overwrite,
            }))
            .await;
        let v2_etag = cached
            .stored(ObjectName::First)
            .await
            .and_then(|meta| meta.e_tag)
            .expect("PUT assigns ETag");
        assert_eq!(
            cached.provenance.get(ObjectName::First),
            ObjectProvenance::Absent
        );

        cached
            .apply(&Step::Read(Read::Get {
                name: ObjectName::First,
                range: ReadRange::Whole,
                head: false,
                condition: None,
            }))
            .await;
        assert_eq!(
            cached.provenance.get(ObjectName::First),
            ObjectProvenance::Verified(v2_etag.clone())
        );

        cached
            .apply(&Step::Read(Read::OpenListed {
                name: ObjectName::First,
                superseded: false,
            }))
            .await;
        assert_eq!(
            cached.provenance.get(ObjectName::First),
            ObjectProvenance::Verified(v2_etag.clone())
        );
        assert!(
            !cached.may_lack_attributes_for_if_match(ObjectName::First, Some(&v2_etag)),
            "GET(V2) -> open_listed(V2) must stay Verified and require attributes on If-Match(V2)"
        );

        cached
            .apply(&Step::Read(Read::Get {
                name: ObjectName::First,
                range: ReadRange::Whole,
                head: false,
                condition: Some(ReadCondition::Match(ETags::Current)),
            }))
            .await;

        // Sequence B: write-through PUT(V3) -> open_listed(V3) -> If-Match(V3) permits empty
        // attributes on a zero-request cache hit because provenance is Listed(V3).
        cached
            .apply(&Step::Write(Write::Put {
                name: ObjectName::First,
                size: small,
                mode: WriteMode::Overwrite,
            }))
            .await;
        let v3_etag = cached
            .stored(ObjectName::First)
            .await
            .and_then(|meta| meta.e_tag)
            .expect("PUT assigns ETag");
        assert_ne!(v3_etag, v2_etag);
        assert_eq!(
            cached.provenance.get(ObjectName::First),
            ObjectProvenance::Absent
        );

        cached
            .apply(&Step::Read(Read::OpenListed {
                name: ObjectName::First,
                superseded: false,
            }))
            .await;
        assert_eq!(
            cached.provenance.get(ObjectName::First),
            ObjectProvenance::Listed(v3_etag.clone())
        );
        assert!(
            cached.may_lack_attributes_for_if_match(ObjectName::First, Some(&v3_etag)),
            "write-through PUT(V3) -> open_listed(V3) must permit empty attributes on zero-request If-Match(V3)"
        );

        cached
            .apply(&Step::Read(Read::Get {
                name: ObjectName::First,
                range: ReadRange::Whole,
                head: false,
                condition: Some(ReadCondition::Match(ETags::Current)),
            }))
            .await;
    });
}

#[test]
fn listing_replays_fifo_watermarks_at_capacity_one_followed_by_open_listed() {
    let paths = [
        Path::from("table/part-0"),
        Path::from("table/part-1"),
        Path::from("table/part-2"),
    ];
    let shape = CacheShape {
        memory_blocks: 2,
        disk_blocks: None,
        write_through_limit: Some(64 << 20),
        max_tracked_paths: Some(1),
    };

    for preseed_listed_first in [false, true] {
        for item_count in [2usize, 3] {
            // Test both:
            // - `probe_idx == 1` (item 2): left `Verified` by `LIST`, so `open_listed` preserves
            //   `Verified` and `If-Match` queries the store for full attributes even while item 2
            //   is warm in capacity-1 `PathTable`.
            // - `probe_idx == 0` (2-item) / `2` (3-item): evicted/skipped by `LIST`, so `open_listed`
            //   installs `Listed` and `If-Match` serves from warm write-through memory with 0 store
            //   requests and empty attributes.
            let non_verified_idx = if item_count == 3 { 2 } else { 0 };
            for probe_idx in [1usize, non_verified_idx] {
                let dir = tempfile::tempdir().expect("tempdir");
                let store = Arc::new(RecordedStore::default());
                let cache = shape.build(&store, dir.path());
                let mut provenance = MetadataProvenance::new(Some(1));

                block_on(async {
                    // Write `probe_idx` last so its block stays warm in capacity-1 `PathTable`, while
                    // `KnownFiles` remains empty (`gen = 0`, `max_evicted = 0`) after all PUTs.
                    let mut put_order: Vec<usize> =
                        (0..item_count).filter(|&idx| idx != probe_idx).collect();
                    put_order.push(probe_idx);

                    let mut expected_attrs = vec![Attributes::new(); item_count];
                    for idx in put_order {
                        let attrs = CachedStore::attributes((idx + 1) as u64);
                        let payload =
                            Bytes::from(ObjectContent::new((idx + 1) as u64, 128).whole_bytes());
                        cache
                            .put_opts(&paths[idx], payload.into(), attrs.clone().into())
                            .await
                            .unwrap();
                        expected_attrs[idx] = attrs;
                    }

                    if preseed_listed_first {
                        let first_meta = store.memory.head(&paths[0]).await.unwrap();
                        let first_etag = first_meta.e_tag.clone().unwrap();
                        let _ = cache.open_listed(first_meta);
                        provenance.open_listed_path(paths[0].clone(), first_etag);
                    }

                    let listed: Vec<ObjectMeta> = cache.list(None).try_collect().await.unwrap();
                    assert_eq!(listed.len(), item_count);
                    provenance.observe_listing(&listed);

                    // Whether starting empty or with `paths[0]` pre-seeded as `Listed` (whose
                    // in-place `Listed -> Verified` replacement advances `observed_gen` past
                    // `before_generation`), evicting `listed[0]` when `listed[1]` inserts raises
                    // `max_evicted > before_generation`, skipping `listed[2]` and leaving
                    // `listed[1]` `Verified` and all other items `Absent`.
                    let etag1 = listed[1].e_tag.clone().unwrap();
                    assert_eq!(
                        provenance.get_path(&listed[0].location),
                        ObjectProvenance::Absent
                    );
                    assert_eq!(
                        provenance.get_path(&listed[1].location),
                        ObjectProvenance::Verified(etag1)
                    );
                    if item_count == 3 {
                        assert_eq!(
                            provenance.get_path(&listed[2].location),
                            ObjectProvenance::Absent
                        );
                    }

                    let probe_meta = &listed[probe_idx];
                    let probe_etag = probe_meta.e_tag.clone().unwrap();
                    let _handle = cache.open_listed(probe_meta.clone());
                    provenance.open_listed_path(probe_meta.location.clone(), probe_etag.clone());

                    store.gets.lock().unwrap().clear();
                    let got = cache
                        .get_opts(
                            &probe_meta.location,
                            GetOptions {
                                if_match: Some(probe_etag.clone()),
                                ..GetOptions::default()
                            },
                        )
                        .await
                        .unwrap();

                    if probe_idx == 1 {
                        assert_eq!(
                            provenance.get_path(&probe_meta.location),
                            ObjectProvenance::Verified(probe_etag.clone())
                        );
                        assert!(!provenance.is_listed_path(&probe_meta.location, &probe_etag));
                        assert_eq!(got.attributes, expected_attrs[1]);
                        assert!(
                            store
                                .gets
                                .lock()
                                .unwrap()
                                .iter()
                                .any(|event| event.path == probe_meta.location),
                            "Verified entry from {item_count}-item LIST (preseed={preseed_listed_first}) must query store for missing attributes even when warm"
                        );
                    } else {
                        assert!(provenance.is_listed_path(&probe_meta.location, &probe_etag));
                        assert_eq!(
                            provenance.get_path(&listed[1].location),
                            ObjectProvenance::Absent
                        );
                        assert!(
                            store.gets.lock().unwrap().is_empty(),
                            "Listed entry on item {} after {item_count}-item LIST (preseed={preseed_listed_first}) must serve from write-through cache without querying store",
                            probe_idx + 1
                        );
                        assert!(got.attributes.is_empty());
                    }
                });
            }
        }
    }
}

#[test]
fn retired_versions_stay_retired_across_graceful_and_drop_restarts_and_cancellations() {
    for graceful_shutdown in [true, false] {
        let shape = CacheShape {
            memory_blocks: 2,
            disk_blocks: Some(4),
            write_through_limit: Some(64 << 20),
            max_tracked_paths: Some(2),
        };
        let mut cached = CachedStore::new(shape);
        let size = ByteCount {
            blocks: 1,
            extra: 100,
        };

        block_on(async {
            // Warm V0 into memory and disk, then overwrite with V1 and delete Second.
            cached
                .apply(&Step::Read(Read::Get {
                    name: ObjectName::First,
                    range: ReadRange::Whole,
                    head: false,
                    condition: None,
                }))
                .await;
            cached
                .apply(&Step::Read(Read::Get {
                    name: ObjectName::Second,
                    range: ReadRange::Whole,
                    head: false,
                    condition: None,
                }))
                .await;
            cached
                .apply(&Step::Write(Write::Put {
                    name: ObjectName::First,
                    size,
                    mode: WriteMode::Overwrite,
                }))
                .await;
            cached
                .apply(&Step::Write(Write::Delete {
                    name: ObjectName::Second,
                }))
                .await;

            // Exercise mid-poll cancellations on reads and writes before restart.
            for polls in 0..=3 {
                cached
                    .apply(&Step::Cancel(CancelOp {
                        target: CancelTarget::Get {
                            name: ObjectName::First,
                            range: ReadRange::Whole,
                            head: false,
                            condition: None,
                        },
                        polls,
                    }))
                    .await;
                cached
                    .apply(&Step::Cancel(CancelOp {
                        target: CancelTarget::PutMultipart {
                            name: ObjectName::First,
                            parts: vec![ByteCount {
                                blocks: 0,
                                extra: PAGE_SIZE,
                            }],
                        },
                        polls,
                    }))
                    .await;
            }

            // Restart (both `shutdown().await` and `Drop`) and verify superseded pre-restart
            // versions (First V0, Second V0, and First V1 retired when polls=3 committed) remain
            // in `retired_versions` and never resurrect from persistence replay.
            cached.apply(&Step::Restart { graceful_shutdown }).await;
            assert_eq!(cached.retired_versions.len(), 3);
            for name in ObjectName::ALL {
                cached
                    .apply(&Step::Read(Read::OpenListed {
                        name,
                        superseded: true,
                    }))
                    .await;
            }
            for slot in 0..2 {
                cached
                    .apply(&Step::Read(Read::ExerciseHandle {
                        slot,
                        span: ByteSpan {
                            start: ByteCount {
                                blocks: 0,
                                extra: 0,
                            },
                            len: ByteCount {
                                blocks: 0,
                                extra: 100,
                            },
                        },
                    }))
                    .await;
            }
        });
        cached.assert_at_rest();
    }
}
