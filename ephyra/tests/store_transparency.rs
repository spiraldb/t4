//! While every write goes through the cache, `T4Caching` answers each `ObjectStore` read as the
//! store under it does. Unix only, as the disk tier is.
#![cfg(unix)]

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ephyra::{Arbitrary, Gen, GenExt, Source, any, gens};
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, CopyOptions, Error, GetOptions, GetRange, GetResult, GetResultPayload,
    ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, UpdateVersion,
    UploadPart,
};
use pollster::block_on;
use t4::policy::{Admit, FixedPlacementPolicy};
use t4::{FileHandle, T4Caching};
use t4_models::{
    BLOCK_SIZE, ByteRange, ObjectContent, PAGE_SIZE, PageAlignment, ReadOutcome, StoreErrorKind,
    assert_same_bytes, store_error_kind,
};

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
enum OpenListedHint {
    Current,
    Superseded,
    WrongSizeSameETag,
    MissingETag,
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
        hint: OpenListedHint,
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
    PutOverPieceLimit {
        name: ObjectName,
    },
    DeleteStream {
        #[ephyra(gen = gens::vec(any::<ObjectName>()).len(2..=5))]
        names: Vec<ObjectName>,
        inject_input_error: bool,
        #[ephyra(gen = gens::option(gens::int(0usize..=3)))]
        drop_after: Option<usize>,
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
    #[ephyra(gen = gens::int(0u8..=5))]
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
    #[ephyra(gen = gens::pick_from(vec![1u64, 2, 15, 16, 17]))]
    memory_blocks: u64,
    #[ephyra(gen = gens::option(gens::int(1u64..=4)))]
    disk_blocks: Option<u64>,
    disk_write_through: bool,
    #[ephyra(gen = gens::option(gens::pick_from(vec![64 << 20, BLOCK_SIZE, PAGE_SIZE])))]
    write_through_limit: Option<u64>,
    #[ephyra(gen = gens::option(gens::int(1usize..=2)))]
    max_tracked_paths: Option<usize>,
}

impl CacheShape {
    fn staging_limit(&self) -> Option<u64> {
        self.write_through_limit
            .or((self.disk_blocks.is_some() && self.disk_write_through).then_some(64 << 20))
    }

    fn build(&self, store: &Arc<RecordedStore>, dir: &std::path::Path) -> T4Caching {
        let mut builder = T4Caching::builder(Arc::clone(store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(self.memory_blocks * BLOCK_SIZE)
            .with_direct_io(false);
        if let Some(blocks) = self.disk_blocks {
            builder = builder
                .with_disk_file(dir.join("t4.cache"), blocks * BLOCK_SIZE)
                .with_log_file(dir.join("t4.log"));
            if self.disk_write_through {
                builder = builder
                    .with_queue_depth(1)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk));
            }
        }
        if let Some(limit) = self.staging_limit() {
            builder = builder.with_write_through_limit(limit);
        }
        if let Some(paths) = self.max_tracked_paths {
            builder = builder.with_max_tracked_paths(paths);
        }
        builder.build().expect("the cache builds")
    }
}

#[derive(Clone, Debug)]
struct RecordedGet {
    path: Path,
    options: GetOptions,
    observed_etag: Option<String>,
    error_kind: Option<StoreErrorKind>,
}

#[derive(Clone, Copy, Debug, Default)]
struct CancelWriteProgress {
    entered: bool,
    committed: bool,
}

/// InMemory allocates a fresh numeric ETag for each commit, including copies and renames.
/// Only GET and HEAD expose that sequence as a version. All LIST variants omit it.
#[derive(Debug, Default)]
struct VersionedMemory {
    inner: InMemory,
    timestamp_override: Mutex<Option<ObjectMeta>>,
}

impl VersionedMemory {
    fn version(tag: Option<&str>) -> String {
        let seq = tag.expect("InMemory ETag").trim_matches('"');
        format!("v{seq}")
    }

    fn committed(mut result: PutResult) -> PutResult {
        result.version = Some(Self::version(result.e_tag.as_deref()));
        result
    }
}

impl fmt::Display for VersionedMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

#[async_trait]
impl ObjectStore for VersionedMemory {
    async fn put_opts(
        &self,
        path: &Path,
        data: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner
            .put_opts(path, data, options)
            .await
            .map(Self::committed)
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(VersionedUpload {
            inner: self.inner.put_multipart_opts(path, options).await?,
            cancel_write: None,
        }))
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let timestamp = self.timestamp_override.lock().unwrap().clone();
        let mut result = if let Some(meta) = timestamp.filter(|meta| meta.location == *path) {
            // Evaluate date conditions against the scripted clock before a range can fail.
            options.check_preconditions(&meta)?;
            let mut result = self
                .inner
                .get_opts(
                    path,
                    GetOptions {
                        if_modified_since: None,
                        if_unmodified_since: None,
                        ..options
                    },
                )
                .await?;
            assert_eq!(result.meta.e_tag, meta.e_tag);
            result.meta.last_modified = meta.last_modified;
            result
        } else {
            self.inner.get_opts(path, options).await?
        };
        result.meta.version = Some(Self::version(result.meta.e_tag.as_deref()));
        Ok(result)
    }

    async fn get_ranges(
        &self,
        path: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(path, ranges).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }

    // InMemory never sets version. The default list_with_offset filters this stream.
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[derive(Debug, Default)]
struct Deletes {
    started: Vec<Path>,
    deleted: Vec<Path>,
}

/// Records each object that a get or a HEAD asks for, along with its observed ETag or
/// invalidating error kind so the oracle mirrors `KnownFiles` provenance transitions exactly.
#[derive(Debug, Default)]
struct RecordedStore {
    memory: VersionedMemory,
    deletes: Arc<Mutex<Deletes>>,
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
struct VersionedUpload {
    inner: Box<dyn MultipartUpload>,
    cancel_write: Option<Arc<Mutex<CancelWriteProgress>>>,
}

#[async_trait]
impl MultipartUpload for VersionedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part = self.inner.put_part(data);
        if self.cancel_write.is_none() {
            return part;
        }
        Box::pin(async move {
            RecordedStore::yield_once().await;
            part.await
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if let Some(progress) = &self.cancel_write {
            progress.lock().unwrap().entered = true;
            RecordedStore::yield_once().await;
        }
        let result = self.inner.complete().await?;
        if let Some(progress) = &self.cancel_write {
            progress.lock().unwrap().committed = true;
        }
        Ok(VersionedMemory::committed(result))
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
        let cancel_mode = self.cancel_mode.load(Ordering::Acquire);
        if cancel_mode {
            self.cancel_write.lock().unwrap().entered = true;
            Self::yield_once().await;
        }
        let result = self.memory.put_opts(path, content, options).await;
        if cancel_mode && result.is_ok() {
            self.cancel_write.lock().unwrap().committed = true;
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(VersionedUpload {
            inner: self.memory.inner.put_multipart_opts(path, options).await?,
            cancel_write: self
                .cancel_mode
                .load(Ordering::Acquire)
                .then(|| Arc::clone(&self.cancel_write)),
        }))
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let cancel_mode = self.cancel_mode.load(Ordering::Acquire);
        if cancel_mode {
            Self::yield_once().await;
        }
        let recorded_options = options.clone();
        let head = options.head;
        let result = self.memory.get_opts(path, options).await;
        let observed_etag = result.as_ref().ok().and_then(|res| res.meta.e_tag.clone());
        let error_kind = result
            .as_ref()
            .err()
            .map(|err| store_error_kind!(err))
            .filter(|kind| {
                matches!(
                    kind,
                    StoreErrorKind::NotFound
                        | StoreErrorKind::Precondition
                        | StoreErrorKind::NotModified
                )
            });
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
            let first = stream::iter([Ok(bytes.slice(..mid))]);
            let payload = first.chain(stream::once(async move {
                Self::yield_once().await;
                Ok(bytes.slice(mid..))
            }));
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
        let started = Arc::clone(&self.deletes);
        let deleted = Arc::clone(&self.deletes);
        let paths =
            paths.inspect_ok(move |path| started.lock().unwrap().started.push(path.clone()));
        self.memory
            .delete_stream(paths.boxed())
            .inspect_ok(move |path| deleted.lock().unwrap().deleted.push(path.clone()))
            .boxed()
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
    Listed(Option<String>),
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
    current_generation: u64,
    max_evicted_generation: u64,
    max_tracked_paths: Option<usize>,
}

impl MetadataProvenance {
    fn new(max_tracked_paths: Option<usize>) -> Self {
        Self {
            entries: HashMap::new(),
            current_generation: 0,
            max_evicted_generation: 0,
            max_tracked_paths,
        }
    }

    fn clear(&mut self) {
        *self = Self::new(self.max_tracked_paths);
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
        match &self.entries.get(&name.path())?.provenance {
            ObjectProvenance::Listed(tag) => tag.as_deref(),
            ObjectProvenance::Verified(tag) => Some(tag),
            ObjectProvenance::Absent => None,
        }
    }

    fn is_listed_path(&self, path: &Path, e_tag: &str) -> bool {
        matches!(
            self.entries.get(path).map(|entry| &entry.provenance),
            Some(ObjectProvenance::Listed(Some(tag))) if tag == e_tag
        )
    }

    fn is_listed(&self, name: ObjectName, e_tag: &str) -> bool {
        self.is_listed_path(&name.path(), e_tag)
    }

    /// The first insertion fixes FIFO order. The last observation sets the eviction watermark.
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
        self.current_generation += 1;
        let observed_gen = self.current_generation;
        let fifo_gen = if let Some(existing) = self.entries.get(&path) {
            existing.fifo_gen
        } else {
            if self.max_tracked_paths == Some(self.entries.len()) {
                let (oldest, entry) = self.entries.iter().min_by_key(|(_, e)| e.fifo_gen).unwrap();
                self.max_evicted_generation = self.max_evicted_generation.max(entry.observed_gen);
                self.entries.remove(&oldest.clone());
            }
            observed_gen
        };
        self.entries.insert(
            path,
            TrackedEntry {
                fifo_gen,
                observed_gen,
                provenance,
                has_attributes,
            },
        );
    }

    /// Mirrors `KnownFiles::remember_listed`: preserves any existing `Verified` entry and
    /// installs `Listed(e_tag)` only when the path is currently `Absent` or `Listed(_)`.
    fn open_listed_path(&mut self, path: Path, e_tag: Option<String>) {
        if matches!(
            self.entries.get(&path).map(|entry| &entry.provenance),
            Some(ObjectProvenance::Verified(_))
        ) {
            return;
        }
        self.insert_with_attrs(path, ObjectProvenance::Listed(e_tag), false);
    }

    fn open_listed(&mut self, name: ObjectName, e_tag: String) {
        self.open_listed_path(name.path(), Some(e_tag));
    }

    fn observe_verified(&mut self, name: ObjectName, e_tag: String) {
        self.insert_with_attrs(name.path(), ObjectProvenance::Verified(e_tag), true);
    }

    fn observe_listing(&mut self, objects: &[ObjectMeta]) {
        let before = self.current_generation;
        for meta in objects {
            let observed = self
                .entries
                .get(&meta.location)
                .map_or(self.max_evicted_generation, |entry| entry.observed_gen);
            if observed <= before
                && let Some(tag) = &meta.e_tag
            {
                self.insert_with_attrs(
                    meta.location.clone(),
                    ObjectProvenance::Verified(tag.clone()),
                    false,
                );
            }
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
    reference: VersionedMemory,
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
        let reference = VersionedMemory::default();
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
        self.cache()
            .wait_until_at_rest(Duration::from_secs(5))
            .unwrap_or_else(|error| panic!("cache failed check_at_rest: {error}"));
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

    async fn apply_recorded_gets(&mut self) {
        let events: Vec<RecordedGet> = std::mem::take(&mut *self.store.gets.lock().unwrap());
        for event in events {
            let Some(name) = ObjectName::from_path(&event.path) else {
                continue;
            };
            if let Some(e_tag) = event.observed_etag {
                self.provenance.observe_verified(name, e_tag);
            } else if let Some(kind) = event.error_kind {
                let tag = self.provenance.e_tag(name);
                let current = self.stored(name).await;
                let compatible = !(kind == StoreErrorKind::NotModified
                    && event.options.if_none_match.is_none())
                    && current
                        .iter()
                        .chain(self.superseded.get(&name))
                        .any(|meta| {
                            tag == meta.e_tag.as_deref()
                                && event
                                    .options
                                    .check_preconditions(meta)
                                    .is_err_and(|err| store_error_kind!(&err) == kind)
                        });
                if compatible {
                    self.provenance.bump_observation(name);
                } else {
                    self.provenance.invalidate(name);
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
                self.compare_get(name, range, head, condition, None).await;
            }
            Read::GetRanges { name, ref spans } => self.compare_get_ranges(name, spans, None).await,
            Read::List {
                listing,
                only_table,
            } => self.compare_listing(listing, only_table).await,
            Read::OpenListed { name, hint } => {
                let listed = if matches!(hint, OpenListedHint::Superseded) {
                    self.superseded.get(&name).cloned()
                } else {
                    self.stored(name).await
                };
                let Some(mut meta) = listed else { return };
                meta.version = None;
                match hint {
                    OpenListedHint::WrongSizeSameETag => {
                        // A zero-length object has no valid range to pin.
                        if meta.size == 0 {
                            return;
                        }
                        self.compare_get(name, ReadRange::Whole, true, None, None)
                            .await;
                        meta.size += 1;
                        let handle = self.cache().open_listed(meta.clone());
                        assert!(handle.try_read_memory(0..1).is_none());
                        assert!(matches!(
                            handle.read(0..1, None).await,
                            Err(Error::Precondition { .. })
                        ));
                        self.apply_recorded_gets().await;
                        assert_eq!(
                            self.provenance.get(name),
                            ObjectProvenance::Verified(meta.e_tag.unwrap())
                        );
                        self.compare_get(name, ReadRange::Whole, true, None, None)
                            .await;
                        return;
                    }
                    OpenListedHint::MissingETag => {
                        meta.e_tag = None;
                        self.provenance.open_listed_path(name.path(), None);
                        let handle = self.cache().open_listed(meta);
                        assert!(handle.meta().e_tag.is_none());
                        assert!(handle.try_read_memory(0..PAGE_SIZE).is_none());
                        let expected = self.reference.get_range(&name.path(), 0..PAGE_SIZE).await;
                        let actual = handle.read(0..PAGE_SIZE, None).await;
                        if let Some((expected, actual)) = Self::both_succeed(expected, actual) {
                            assert_same_bytes(&actual, &expected);
                            assert!(self.store.gets.lock().unwrap().iter().any(|event| {
                                !event.options.head && event.options.if_match.is_none()
                            }));
                        }
                        self.apply_recorded_gets().await;
                        return;
                    }
                    _ => {}
                }
                let handle = self.cache().open_listed(meta.clone());
                assert_eq!(handle.meta().location, meta.location);
                assert_eq!(handle.meta().size, meta.size);
                assert_eq!(handle.meta().e_tag, meta.e_tag);
                let handle_etag = meta.e_tag.expect("InMemory assigns an e_tag");
                assert!(
                    self.versions.contains_key(&(name, handle_etag.clone())),
                    "open_listed returned unknown version ({name:?}, {handle_etag})"
                );
                self.provenance.open_listed(name, handle_etag.clone());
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
            Write::PutOverPieceLimit { name } => {
                let payload =
                    PutPayload::from_iter(std::iter::repeat_n(Bytes::from_static(b"x"), 16_385));
                let result = self
                    .cache()
                    .put(&name.path(), payload.clone())
                    .await
                    .unwrap();
                let expected = self.reference.put(&name.path(), payload).await.unwrap();
                assert_eq!(result.version, expected.version);
                assert_eq!(self.cache().known_size(&name.path()).await, None);
                self.assert_staging_released();
            }
            Write::DeleteStream {
                ref names,
                inject_input_error,
                drop_after,
            } => {
                *self.store.deletes.lock().unwrap() = Deletes::default();
                let mut paths: Vec<_> = names.iter().map(|name| Ok(name.path())).collect();
                if inject_input_error {
                    paths.insert(
                        1,
                        Err(Error::Generic {
                            store: "input",
                            source: "delete input".into(),
                        }),
                    );
                }
                let count = drop_after.unwrap_or(paths.len()).min(paths.len());
                let expected: Vec<_> = paths
                    .iter()
                    .take(count)
                    .filter_map(|path| path.as_ref().ok().cloned())
                    .collect();
                let mut results = self.cache().delete_stream(stream::iter(paths).boxed());
                for i in 0..count {
                    let result = results.next().await.expect("one result per input");
                    if inject_input_error && i == 1 {
                        assert!(matches!(result, Err(Error::Generic { store: "input", .. })));
                    } else {
                        assert_eq!(
                            result.unwrap(),
                            names[i - usize::from(inject_input_error && i > 1)].path()
                        );
                    }
                }
                if drop_after.is_none() {
                    assert!(results.next().await.is_none());
                }
                drop(results);
                let deletes = std::mem::take(&mut *self.store.deletes.lock().unwrap());
                assert_eq!(deletes.started, expected);
                assert_eq!(deletes.deleted, expected);
                for path in expected {
                    self.provenance
                        .invalidate(ObjectName::from_path(&path).unwrap());
                    self.reference.delete(&path).await.unwrap();
                }
            }
            Write::Put { name, .. } | Write::PutMultipart { name, .. } => {
                let path = name.path();
                let attrs = Self::attributes(self.contents_written + 1);
                let (mode, pieces) = match write {
                    Write::Put { size, mode, .. } => (
                        Some(self.put_mode(name, *mode).await),
                        vec![self.next_content(*size)],
                    ),
                    Write::PutMultipart { parts, .. } => (
                        None,
                        parts.iter().map(|&part| self.next_content(part)).collect(),
                    ),
                    _ => unreachable!(),
                };
                if matches!(
                    write,
                    Write::PutMultipart {
                        complete: false,
                        ..
                    }
                ) {
                    for store in [self.cache() as &dyn ObjectStore, &self.reference] {
                        let mut upload = Self::upload(store, &path, &pieces, attrs.clone())
                            .await
                            .unwrap();
                        upload.abort().await.unwrap();
                    }
                } else {
                    let actual =
                        Self::submit(self.cache(), &path, &pieces, mode.clone(), attrs.clone())
                            .await;
                    let expected = Self::submit(&self.reference, &path, &pieces, mode, attrs).await;
                    self.provenance.invalidate(name);
                    if let Some((expected, actual)) = Self::both_succeed(expected, actual) {
                        assert_eq!(actual.e_tag, expected.e_tag);
                        assert_eq!(actual.version, expected.version);
                    }
                }
            }
            Write::Copy {
                from,
                to,
                create_only,
            }
            | Write::Rename {
                from,
                to,
                create_only,
            } => {
                let rename = matches!(write, Write::Rename { .. });
                let (source, dest) = (from.path(), to.path());
                let mutate = async |store: &dyn ObjectStore| match (rename, create_only) {
                    (false, false) => store.copy(&source, &dest).await,
                    (false, true) => store.copy_if_not_exists(&source, &dest).await,
                    (true, false) => store.rename(&source, &dest).await,
                    (true, true) => store.rename_if_not_exists(&source, &dest).await,
                };
                let actual = mutate(self.cache()).await;
                let expected = mutate(&self.reference).await;
                if rename || matches!(actual, Err(Error::NotFound { .. })) {
                    self.provenance.invalidate(from);
                }
                self.provenance.invalidate(to);
                Self::both_succeed(expected, actual);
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
                self.compare_get(name, range, head, condition, Some(cancel.polls))
                    .await;
            }
            CancelTarget::GetRanges { name, ref spans } => {
                self.compare_get_ranges(name, spans, Some(cancel.polls))
                    .await;
            }
            CancelTarget::Put { name, .. } | CancelTarget::PutMultipart { name, .. } => {
                let before = vec![(name, self.stored(name).await)];
                let path = name.path();
                let attributes = Self::attributes(self.contents_written + 1);
                let (mode, pieces) = match &cancel.target {
                    CancelTarget::Put { size, mode, .. } => (
                        Some(self.put_mode(name, *mode).await),
                        vec![self.next_content(*size)],
                    ),
                    CancelTarget::PutMultipart { parts, .. } => (
                        None,
                        parts.iter().map(|&part| self.next_content(part)).collect(),
                    ),
                    _ => unreachable!(),
                };
                self.store.begin_cancel();
                let put = Self::submit(
                    self.cache(),
                    &path,
                    &pieces,
                    mode.clone(),
                    attributes.clone(),
                );
                let completed = Self::poll_n_times(put, cancel.polls);
                let pending = completed.is_none();
                let progress = self.store.end_cancel();
                if progress.entered {
                    self.provenance.invalidate(name);
                }
                if completed.is_some() || progress.committed {
                    let expected =
                        Self::submit(&self.reference, &path, &pieces, mode.clone(), attributes)
                            .await;
                    if let Some(actual) = completed {
                        assert_eq!(actual.is_ok(), progress.committed);
                        if let Some((expected, actual)) = Self::both_succeed(expected, actual) {
                            assert_eq!(actual.e_tag, expected.e_tag);
                            assert_eq!(actual.version, expected.version);
                        }
                    } else {
                        expected.unwrap();
                    }
                }
                if progress.committed {
                    ephyra::classify(pending && mode.is_some(), "cancel after PUT commit");
                    ephyra::classify(pending && mode.is_none(), "cancel after multipart commit");
                    self.finish_write_accounting(before).await;
                    self.compare_get(name, ReadRange::Whole, false, None, None)
                        .await;
                } else {
                    self.assert_backing_matches_reference().await;
                }
                self.assert_staging_released();
                self.assert_at_rest();
            }
        }
    }

    // The counters are private. Only an empty budget can stage both limits at once.
    // PutPayload clones share the slice array. Staging alone clones its individual Bytes.
    fn assert_staging_released(&self) {
        let Some(limit) = self.shape.staging_limit() else {
            return;
        };
        let page = Bytes::from_static(&[0; PAGE_SIZE as usize]);
        let mut pieces = vec![Bytes::new(); 16_384];
        for piece in pieces.iter_mut().take((limit / PAGE_SIZE) as usize) {
            *piece = page.clone();
        }
        pieces[0] = Bytes::from(vec![0; PAGE_SIZE as usize]);
        let payload = PutPayload::from_iter(pieces);
        let first = &payload.as_ref()[0];
        assert!(first.is_unique());
        self.store.begin_cancel();
        {
            let path = Path::from("budget-probe");
            let mut put = pin!(self.cache().put(&path, payload.clone()));
            assert!(
                put.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert!(
                !first.is_unique(),
                "full staging budget unavailable after cancellation"
            );
        }
        assert!(!self.store.end_cancel().committed);
        assert!(first.is_unique());
    }

    async fn submit(
        store: &dyn ObjectStore,
        path: &Path,
        pieces: &[Bytes],
        mode: Option<PutMode>,
        attributes: Attributes,
    ) -> object_store::Result<PutResult> {
        if let Some(mode) = mode {
            let opts = PutOptions {
                mode,
                attributes,
                ..Default::default()
            };
            return store.put_opts(path, pieces[0].clone().into(), opts).await;
        }
        Self::upload(store, path, pieces, attributes)
            .await?
            .complete()
            .await
    }

    async fn upload(
        store: &dyn ObjectStore,
        path: &Path,
        pieces: &[Bytes],
        attributes: Attributes,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let opts = PutMultipartOptions {
            attributes,
            ..Default::default()
        };
        let mut upload = store.put_multipart_opts(path, opts).await?;
        for piece in pieces {
            upload.put_part(piece.clone().into()).await?;
        }
        Ok(upload)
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
            assert_same_bytes(&Self::body(actual).await, &Self::body(expected).await);
        }
    }

    fn check_handle_memory_probe(
        &self,
        handle: &FileHandle,
        name: ObjectName,
        e_tag: &str,
        range: Range<u64>,
    ) {
        if let Some(bytes) = handle.try_read_memory(range.clone()) {
            self.check_slice(name, e_tag, range, bytes);
        }
    }

    fn check_slice(&self, name: ObjectName, tag: &str, range: Range<u64>, bytes: Bytes) {
        let key = (name, tag.to_owned());
        assert!(!self.retired_versions.contains(&key), "retired {key:?}");
        let expected = &self.versions[&key];
        let span = ByteRange::Bounded(range)
            .resolve(expected.len() as u64)
            .unwrap();
        PageAlignment::assert_offset(&bytes, span.start, "pinned read");
        assert_same_bytes(&bytes, &expected[span.start as usize..span.end as usize]);
    }

    async fn exercise_handle(&mut self, index: usize, range: Range<u64>) {
        let pinned = &self.retained_handles[index];
        let (name, tag) = (pinned.name, pinned.e_tag.clone());
        self.check_handle_memory_probe(&pinned.handle, name, &tag, range.clone());
        self.store.gets.lock().unwrap().clear();
        let result = pinned.handle.read(range.clone(), None).await;
        self.apply_recorded_gets().await;
        let size = self.versions[&(name, tag.clone())].len() as u64;
        match result {
            Ok(bytes) => self.check_slice(name, &tag, range, bytes),
            Err(error) => {
                let current = self.stored(name).await.and_then(|meta| meta.e_tag) == Some(tag);
                let outcome = ReadOutcome::<Bytes>::from(store_error_kind!(&error));
                assert!(
                    outcome.allows_pinned_error(&ByteRange::Bounded(range), size, current),
                    "{error:?}"
                );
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

    /// The poll budget covers the response and its body. Each ready result passes through
    /// the same assertions before the next await can suspend the read.
    async fn poll_read(&self, polls: Option<u8>, check: impl Future<Output = ()>) {
        self.store.gets.lock().unwrap().clear();
        if let Some(polls) = polls {
            self.store.begin_cancel();
            Self::poll_n_times(check, polls);
            self.store.end_cancel();
        } else {
            check.await;
        }
    }

    async fn compare_get(
        &mut self,
        name: ObjectName,
        range: ReadRange,
        head: bool,
        condition: Option<ReadCondition>,
        polls: Option<u8>,
    ) {
        let path = name.path();
        let options = GetOptions {
            range: range.into(),
            head,
            ..self.conditional(name, condition).await
        };
        // Only a zero-request hit from Listed(current_etag) can lack attributes (decision 11).
        let current = self.stored(name).await;
        let current_etag = current.as_ref().and_then(|meta| meta.e_tag.as_ref());
        let verified = self.provenance.entries.get(&path).is_some_and(|entry| {
            let ObjectProvenance::Verified(tag) = &entry.provenance else {
                return false;
            };
            entry.has_attributes && Some(tag) == current_etag
        });
        // Conditional or ranged HEAD passes through. An unconditional read across EOF
        // must refresh the size. Probe the metadata separately in these cases.
        let requires_head = (head && (condition.is_some() || options.range.is_some()))
            || (condition.is_none()
                && current.as_ref().is_some_and(|meta| match &options.range {
                    Some(GetRange::Bounded(r)) => {
                        ByteRange::Bounded(r.clone()).crosses_eof(meta.size)
                    }
                    Some(GetRange::Offset(start)) => {
                        ByteRange::Offset(*start).crosses_eof(meta.size)
                    }
                    _ => false,
                }));
        if verified && requires_head {
            self.store.gets.lock().unwrap().clear();
            assert_eq!(
                self.cache().head(&path).await.unwrap(),
                *current.as_ref().unwrap()
            );
            self.assert_no_head();
        }
        let may_lack_attributes = !head
            && matches!(condition, Some(ReadCondition::Match(ETags::Current)))
            && current_etag.is_some_and(|tag| self.provenance.is_listed(name, tag));
        let expected = self.store.memory.get_opts(&path, options.clone()).await;
        self.poll_read(polls, async {
            let answered = self.cache().get_opts(&path, options).await;
            let Some((expected, answered)) = Self::both_succeed(expected, answered) else {
                return;
            };
            let asked = self
                .store
                .gets
                .lock()
                .unwrap()
                .iter()
                .any(|event| event.path == path);
            let mut expected_meta = expected.meta.clone();
            if may_lack_attributes && !asked && answered.meta.version.is_none() {
                // A caller hint from LIST lacks both the version and the attributes.
                expected_meta.version = None;
            }
            assert_eq!(answered.meta, expected_meta, "metadata");
            assert_eq!(answered.range, expected.range, "range");
            if !(may_lack_attributes && !asked && answered.attributes.is_empty()) {
                assert_eq!(answered.attributes, expected.attributes, "attributes");
            }
            // InMemory also sends a body for HEAD.
            if !head {
                assert_same_bytes(&Self::body(answered).await, &Self::body(expected).await);
            }
        })
        .await;
        if verified && !requires_head {
            self.assert_no_head();
        }
        self.apply_recorded_gets().await;
    }

    fn assert_no_head(&self) {
        assert!(
            !self
                .store
                .gets
                .lock()
                .unwrap()
                .iter()
                .any(|event| event.options.head),
            "verified metadata must survive LIST and caller hints"
        );
    }

    async fn compare_get_ranges(
        &mut self,
        name: ObjectName,
        spans: &[ByteSpan],
        polls: Option<u8>,
    ) {
        let path = name.path();
        let ranges: Vec<Range<u64>> = spans.iter().map(|&span| span.into()).collect();
        let expected = self.store.memory.get_ranges(&path, &ranges).await;
        self.poll_read(polls, async {
            let answered = self.cache().get_ranges(&path, &ranges).await;
            let Some((expected, answered)) = Self::both_succeed(expected, answered) else {
                return;
            };
            assert_eq!(answered.len(), expected.len(), "ranges answered");
            for (answered, expected) in answered.iter().zip(&expected) {
                assert_same_bytes(answered, expected);
            }
        })
        .await;
        self.apply_recorded_gets().await;
    }

    async fn compare_listing(&mut self, listing: Listing, only_table: bool) {
        let table = Path::from("table");
        let prefix = only_table.then_some(&table);
        let (raw_objects, answered) = Self::list(self.cache(), listing, prefix).await;
        let (_, expected) = Self::list(&self.store.memory, listing, prefix).await;
        assert_eq!(answered, expected);
        assert!(raw_objects.iter().all(|meta| meta.version.is_none()));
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
                StoreErrorKind::assert_same(&expected, &answered);
                None
            }
            (Ok(_), Err(answered)) => panic!("the store answers, the cache fails: {answered}"),
            (Err(expected), Ok(_)) => panic!("the cache answers, the store fails: {expected}"),
        }
    }

    async fn body(result: GetResult) -> Bytes {
        result.bytes().await.expect("the body reads")
    }
}

#[ephyra::test(gen = (any::<CacheShape>(), Step::sequence()), tests = 2_000)]
fn the_cache_answers_as_the_store(shape: CacheShape, steps: Vec<Step>) {
    let mut cached = CachedStore::new(shape);
    block_on(async {
        let shape = &cached.shape;
        if shape.memory_blocks == 1
            && shape.disk_write_through
            && shape.disk_blocks.is_some()
            && shape.staging_limit() == Some(64 << 20)
        {
            // Three blocks can occupy the writer, fill its queue, and suspend the caller.
            let name = ObjectName::First;
            let size = ByteCount {
                blocks: 2,
                extra: PAGE_SIZE,
            };
            let target = CancelTarget::Put {
                name,
                size,
                mode: WriteMode::Overwrite,
            };
            cached.cancel(&CancelOp { target, polls: 2 }).await;
            let target = CancelTarget::PutMultipart {
                name,
                parts: vec![size],
            };
            cached.cancel(&CancelOp { target, polls: 3 }).await;
        }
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
    for tag in ["v1", "v0"] {
        tracker.open_listed(ObjectName::First, tag.into());
        assert_eq!(
            tracker.get(ObjectName::First),
            ObjectProvenance::Verified("v1".into())
        );
    }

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

    let mut cached = CachedStore::new(CacheShape {
        memory_blocks: 2,
        disk_blocks: Some(2),
        disk_write_through: false,
        write_through_limit: Some(64 << 20),
        max_tracked_paths: None,
    });
    block_on(async {
        let name = ObjectName::First;
        let mut previous = None;
        for verified in [true, false] {
            let size = ByteCount {
                blocks: 0,
                extra: 100,
            };
            cached
                .write(&Write::Put {
                    name,
                    size,
                    mode: WriteMode::Overwrite,
                })
                .await;
            let tag = cached.stored(name).await.unwrap().e_tag.unwrap();
            assert_ne!(previous.as_ref(), Some(&tag));
            assert_eq!(cached.provenance.get(name), ObjectProvenance::Absent);
            if verified {
                cached
                    .compare_get(name, ReadRange::Whole, false, None, None)
                    .await;
                assert_eq!(
                    cached.provenance.get(name),
                    ObjectProvenance::Verified(tag.clone())
                );
                cached.compare_listing(Listing::Recursive, false).await;
            }
            cached
                .compare(&Read::OpenListed {
                    name,
                    hint: OpenListedHint::Current,
                })
                .await;
            let expected = if verified {
                ObjectProvenance::Verified(tag.clone())
            } else {
                ObjectProvenance::Listed(Some(tag.clone()))
            };
            assert_eq!(cached.provenance.get(name), expected);
            assert_eq!(cached.provenance.is_listed(name, &tag), !verified);
            let condition = Some(ReadCondition::Match(ETags::Current));
            cached
                .compare_get(name, ReadRange::Whole, false, condition, None)
                .await;
            previous = Some(tag);
        }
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
        disk_write_through: false,
        disk_blocks: None,
        write_through_limit: Some(64 << 20),
        max_tracked_paths: Some(1),
    };

    for preseed_listed_first in [false, true] {
        for item_count in [2usize, 3] {
            // The second entry survives. The first is evicted and the watermark skips the third.
            let non_verified_idx = if item_count == 3 { 2 } else { 0 };
            for probe_idx in [1usize, non_verified_idx] {
                let dir = tempfile::tempdir().expect("tempdir");
                let store = Arc::new(RecordedStore::default());
                let cache = shape.build(&store, dir.path());
                let mut provenance = MetadataProvenance::new(Some(1));

                block_on(async {
                    // Write the probe last to keep its block warm.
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
                        provenance.open_listed_path(paths[0].clone(), Some(first_etag));
                    }

                    let listed: Vec<ObjectMeta> = cache.list(None).try_collect().await.unwrap();
                    assert_eq!(listed.len(), item_count);
                    provenance.observe_listing(&listed);

                    for (index, meta) in listed.iter().enumerate() {
                        let expected = if index == 1 {
                            ObjectProvenance::Verified(meta.e_tag.clone().unwrap())
                        } else {
                            ObjectProvenance::Absent
                        };
                        assert_eq!(provenance.get_path(&meta.location), expected);
                    }
                    let probe_meta = &listed[probe_idx];
                    let probe_etag = probe_meta.e_tag.clone().unwrap();
                    let _handle = cache.open_listed(probe_meta.clone());
                    provenance
                        .open_listed_path(probe_meta.location.clone(), probe_meta.e_tag.clone());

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

                    let asked = store.gets.lock().unwrap();
                    let path = &probe_meta.location;
                    let listed_hint = probe_idx != 1;
                    assert_eq!(provenance.is_listed_path(path, &probe_etag), listed_hint);
                    let expected = if listed_hint {
                        Attributes::new()
                    } else {
                        expected_attrs[1].clone()
                    };
                    assert_eq!(got.attributes, expected);
                    if listed_hint {
                        assert!(asked.is_empty());
                    } else {
                        assert!(asked.iter().any(|event| event.path == *path));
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
            disk_write_through: true,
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
            let name = ObjectName::First;
            for key in [name, ObjectName::Second] {
                cached
                    .compare_get(key, ReadRange::Whole, false, None, None)
                    .await;
            }
            cached
                .write(&Write::Put {
                    name,
                    size,
                    mode: WriteMode::Overwrite,
                })
                .await;
            cached
                .write(&Write::Delete {
                    name: ObjectName::Second,
                })
                .await;
            for polls in 0..=3 {
                cached
                    .compare_get(name, ReadRange::Whole, false, None, Some(polls))
                    .await;
                let parts = vec![ByteCount {
                    blocks: 0,
                    extra: PAGE_SIZE,
                }];
                let target = CancelTarget::PutMultipart { name, parts };
                cached.cancel(&CancelOp { target, polls }).await;
            }
            cached.apply(&Step::Restart { graceful_shutdown }).await;
            assert_eq!(cached.retired_versions.len(), 3);
            for name in ObjectName::ALL {
                cached
                    .compare(&Read::OpenListed {
                        name,
                        hint: OpenListedHint::Superseded,
                    })
                    .await;
            }
            for slot in 0..2 {
                cached.exercise_handle(slot, 0..100).await;
            }
        });
        cached.assert_at_rest();
    }
}

#[test]
fn timestamp_only_not_modified_requires_a_fresh_observation_after_external_overwrite() {
    block_on(async {
        let mut cached = CachedStore::new(CacheShape {
            memory_blocks: 2,
            disk_blocks: None,
            disk_write_through: false,
            write_through_limit: None,
            max_tracked_paths: None,
        });
        let name = ObjectName::First;
        let path = name.path();
        for rollback in [Duration::ZERO, Duration::from_secs(1)] {
            cached
                .compare_get(name, ReadRange::Whole, false, None, None)
                .await;
            let old = cached.stored(name).await.unwrap();
            assert_eq!(cached.provenance.e_tag(name), old.e_tag.as_deref());
            let bytes = Bytes::from(vec![42 + rollback.as_secs() as u8; old.size as usize]);
            let attributes = CachedStore::attributes(rollback.as_secs() + 1);
            cached
                .store
                .memory
                .put_opts(&path, bytes.clone().into(), attributes.clone().into())
                .await
                .unwrap();
            let mut new = cached.store.memory.inner.head(&path).await.unwrap();
            assert_ne!(new.e_tag, old.e_tag);
            new.last_modified = old.last_modified - rollback;
            *cached.store.memory.timestamp_override.lock().unwrap() = Some(new);
            let current = cached.stored(name).await.unwrap();

            let options = GetOptions::new().with_if_modified_since(Some(old.last_modified));
            assert!(matches!(
                cached.cache().get_opts(&path, options).await,
                Err(Error::NotModified { .. })
            ));
            cached.apply_recorded_gets().await;
            assert_eq!(cached.provenance.get(name), ObjectProvenance::Absent);

            let got = cached.cache().get(&path).await.unwrap();
            assert_eq!(got.meta, current);
            assert_eq!(got.attributes, attributes);
            assert_eq!(got.bytes().await.unwrap(), bytes);
            cached.apply_recorded_gets().await;
            assert_eq!(
                cached.provenance.get(name),
                ObjectProvenance::Verified(current.e_tag.unwrap())
            );
        }
    });
}
