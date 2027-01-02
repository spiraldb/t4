#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
#![cfg(test)]
//! While every write goes through the cache, `T4Caching` answers each `ObjectStore` read as the
//! store under it does. Unix only, as the disk tier is.
#![cfg(unix)]

use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ephyra::Arbitrary;
use ephyra::Gen;
use ephyra::GenExt;
use ephyra::Source;
use ephyra::any;
use ephyra::gens;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use futures_util::stream::{self};
use object_store::Attribute;
use object_store::Attributes;
use object_store::CopyOptions;
use object_store::Error;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutMode;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::PutResult;
use object_store::RenameOptions;
use object_store::UpdateVersion;
use object_store::UploadPart;
use object_store::memory::InMemory;
use object_store::path::Path;
use pollster::block_on;
use t4::__internal::CacheVerifier;
use t4::__internal::policy::Admit;
use t4::__internal::policy::FixedPlacementPolicy;
use t4::FileHandle;
use t4::ReadIntent;
use t4::T4Caching;
use t4_models::BLOCK_SIZE;
use t4_models::ByteRange;
use t4_models::ObjectContent;
use t4_models::PAGE_SIZE;
use t4_models::PageAlignment;
use t4_models::ReadOutcome;
use t4_models::StoreErrorKind;
use t4_models::TierConfig;
use t4_models::assert_same_bytes;
use t4_models::store_error_kind;

#[path = "store_transparency/deletes.rs"]
mod deletes;
use deletes::DeleteFault;
use deletes::Deletes;

#[path = "store_transparency/provenance.rs"]
mod provenance;
#[path = "store_transparency/requests.rs"]
mod requests;
use requests::RequestMarker;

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
            "table/part-0.parquet" => Some(Self::First),
            "table2/part-0.vortex" => Some(Self::Second),
            "table/part-1" => Some(Self::Third),
            _ => None,
        }
    }

    fn path(self) -> Path {
        Path::from(match self {
            Self::First => "table/part-0.parquet",
            Self::Second => "table2/part-0.vortex",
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
    #[ephyra(gen = gens::int(0u8..=15))]
    selector: u8,
}

impl From<ByteSpan> for Range<u64> {
    fn from(span: ByteSpan) -> Self {
        let start = span.start.get();
        if span.selector == 15 {
            start + 1..start
        } else {
            start..start + span.len.get()
        }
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
    Invalidate {
        name: ObjectName,
    },
    InvalidateAll,
    PutOverPieceLimit {
        name: ObjectName,
    },
    DeleteStream {
        #[ephyra(gen = gens::vec(any::<ObjectName>()).len(2..=5))]
        names: Vec<ObjectName>,
        inject_input_error: bool,
        fault: DeleteFault,
        #[ephyra(gen = gens::bool_with(0.01))]
        overflow: bool,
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
    #[ephyra(gen = gens::pick_from(vec![0, 8192, 65536]))]
    bypass_below: u64,
    #[ephyra(gen = gens::pick_from(vec![0, BLOCK_SIZE, 4 * BLOCK_SIZE]))]
    merged_up_to: u64,
    footer_racing: bool,
    #[ephyra(gen = gens::pick_from(vec![None, Some(ReadIntent::Warm), Some(ReadIntent::Latency), Some(ReadIntent::Throughput), Some(ReadIntent::Bypass)]))]
    intent: Option<ReadIntent>,
    #[ephyra(gen = gens::pick_from(TierConfig::ZERO_COPY_THRESHOLDS.to_vec()))]
    zero_copy_min_bytes: usize,
    #[ephyra(gen = gens::pick_from(vec![0u64, 1, 2, 15, 16, 17]))]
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
            .or_else(|| (self.disk_blocks.is_some() && self.disk_write_through).then_some(64 << 20))
    }

    fn build(&self, store: &Arc<RecordedStore>, dir: &std::path::Path) -> T4Caching {
        let memory_blocks = match (self.memory_blocks, self.disk_blocks) {
            (0, None) => 1,
            (blocks, _) => blocks,
        };
        let mut builder = T4Caching::builder(Arc::clone(store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(memory_blocks * BLOCK_SIZE)
            .with_footer_racing(self.footer_racing)
            .with_zero_copy_min_bytes(self.zero_copy_min_bytes)
            .with_waiting_gets_merged(self.merged_up_to)
            .with_direct_io(false);
        if let Some(blocks) = self.disk_blocks {
            builder = builder
                .with_disk_file(dir.join("t4.cache"), blocks * BLOCK_SIZE)
                .with_log_file(dir.join("t4.log"));
            if self.disk_write_through {
                builder = builder
                    .with_disk_queue_depth(1)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk));
            }
        }
        if self.disk_blocks.is_none() || !self.disk_write_through {
            builder = builder.with_bypass_below(self.bypass_below);
        }
        if let Some(limit) = self.staging_limit() {
            builder = builder.with_write_through(limit);
        }
        if let Some(paths) = self.max_tracked_paths {
            builder = builder.with_max_tracked_paths(paths);
        }
        let cache = builder.build().expect("the cache builds");
        assert_eq!(
            cache.stats().memory_capacity_bytes(),
            memory_blocks * BLOCK_SIZE
        );
        cache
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

#[path = "store_transparency/versioned_memory.rs"]
mod versioned_memory;
use versioned_memory::VersionedMemory;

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
        let progress = self
            .cancel_mode
            .load(Ordering::Acquire)
            .then(|| Arc::clone(&self.cancel_write));
        self.memory.start_upload(path, options, progress).await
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
        self.delete_results(paths)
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
        // Retained handles still refer to generations from before InvalidateAll.
        self.entries.clear();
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

    fn listed_generation(&self, name: ObjectName) -> Option<u64> {
        let entry = self.entries.get(&name.path())?;
        matches!(entry.provenance, ObjectProvenance::Listed(_)).then_some(entry.observed_gen)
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
    listed_generation: Option<u64>,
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
        CacheVerifier::wait_until_at_rest(self.cache(), Duration::from_secs(5))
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
                // Each generated read has at most one condition. Only one strong tag
                // can support the same error on the cached version.
                let condition = match kind {
                    StoreErrorKind::NotModified => event.options.if_none_match.as_deref(),
                    StoreErrorKind::Precondition => event.options.if_match.as_deref(),
                    _ => None,
                };
                // Every fixture tag has one pair of quotes, even if it contains a comma.
                let compatible = condition.is_some_and(|value| {
                    !value.starts_with("W/")
                        && !tag.is_some_and(|tag| tag.starts_with("W/"))
                        && value.matches('"').count() == 2
                        && current
                            .iter()
                            .chain(self.superseded.get(&name))
                            .any(|meta| tag == meta.e_tag.as_deref())
                        && match kind {
                            StoreErrorKind::NotModified => tag == Some(value),
                            StoreErrorKind::Precondition => tag != Some(value),
                            _ => false,
                        }
                });
                if compatible {
                    self.provenance.bump_observation(name);
                } else {
                    self.provenance.invalidate(name);
                }
            }
        }
    }

    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    async fn compare(&mut self, read: &Read) {
        match read {
            &Read::Get {
                name,
                range,
                head,
                condition,
            } => {
                self.compare_get(name, range, head, condition, None).await;
            }
            Read::GetRanges { name, spans } => self.compare_get_ranges(*name, spans, None).await,
            &Read::List {
                listing,
                only_table,
            } => self.compare_listing(listing, only_table).await,
            &Read::OpenListed { name, hint } => {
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
                        let result = self.handle_batch(&handle, name, 0..1).await;
                        if meta.e_tag.as_deref().unwrap().starts_with("W/") {
                            assert_eq!(
                                result.unwrap(),
                                self.reference.get_range(&name.path(), 0..1).await.unwrap()
                            );
                        } else {
                            assert!(matches!(result, Err(Error::Precondition { .. })));
                        }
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
                        let actual = self.handle_batch(&handle, name, 0..PAGE_SIZE).await;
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
                ephyra::classify(handle_etag.contains(','), "quoted comma listed handle");
                self.provenance.open_listed(name, handle_etag.clone());
                self.check_handle_memory_probe(&handle, name, &handle_etag, 0..PAGE_SIZE);
                if self.retained_handles.len() >= 4 {
                    self.retained_handles.remove(0);
                }
                self.retained_handles.push(RetainedHandle {
                    name,
                    e_tag: handle_etag,
                    listed_generation: self.provenance.listed_generation(name),
                    handle,
                });
            }
            &Read::ExerciseHandle { slot, span } => {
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
    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    async fn write(&mut self, write: &Write) {
        let mut before = Vec::new();
        for name in ObjectName::ALL {
            before.push((name, self.stored(name).await));
        }
        match write {
            &Write::PutOverPieceLimit { name } => {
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
                self.assert_at_rest();
            }
            &Write::Invalidate { name } => {
                self.cache().invalidate(&name.path()).await;
                self.check_invalidated(name).await;
                ephyra::label("invalidate");
            }
            Write::InvalidateAll => {
                self.cache().invalidate_all().await;
                self.provenance.clear();
                for name in ObjectName::ALL {
                    self.check_invalidated(name).await;
                }
                ephyra::label("invalidate all");
            }
            Write::DeleteStream {
                names,
                inject_input_error,
                drop_after,
                fault,
                overflow,
            } => {
                self.delete_stream(names, *inject_input_error, *drop_after, *fault, *overflow)
                    .await;
            }
            &Write::Put { name, .. } | &Write::PutMultipart { name, .. } => {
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
                        ephyra::classify(
                            self.shape.staging_limit().is_some()
                                && actual.e_tag.as_ref().is_some_and(|tag| tag.contains(',')),
                            "quoted comma PUT with write-through",
                        );
                        assert_eq!(actual.e_tag, expected.e_tag);
                        assert_eq!(actual.version, expected.version);
                    }
                }
            }
            &Write::Copy {
                from,
                to,
                create_only,
            }
            | &Write::Rename {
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
            &Write::Delete { name } => {
                let answered = self.cache().delete(&name.path()).await;
                let expected = self.reference.delete(&name.path()).await;
                self.provenance.invalidate(name);
                Self::both_succeed(expected, answered);
            }
        }
        self.finish_write_accounting(before).await;
    }

    async fn check_invalidated(&mut self, name: ObjectName) {
        self.provenance.invalidate(name);
        assert_eq!(self.cache().known_size(&name.path()).await, None);
        for pin in self.retained_handles.iter().filter(|pin| pin.name == name) {
            ephyra::label("invalidate retained handle");
            for offset in (0..pin.handle.meta().size).step_by(BLOCK_SIZE as usize) {
                assert!(pin.handle.try_read_memory(offset..offset + 1).is_none());
            }
        }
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
        match &cancel.target {
            &CancelTarget::Get {
                name,
                range,
                head,
                condition,
            } => {
                self.compare_get(name, range, head, condition, Some(cancel.polls))
                    .await;
            }
            CancelTarget::GetRanges { name, spans } => {
                self.compare_get_ranges(*name, spans, Some(cancel.polls))
                    .await;
            }
            &CancelTarget::Put { name, .. } | &CancelTarget::PutMultipart { name, .. } => {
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
                self.assert_at_rest();
            }
        }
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
            assert!(!e_tag.starts_with("W/"));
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

    async fn handle_batch(
        &self,
        handle: &FileHandle,
        name: ObjectName,
        range: Range<u64>,
    ) -> object_store::Result<Bytes> {
        let tag = handle
            .meta()
            .e_tag
            .as_deref()
            .filter(|tag| !tag.starts_with("W/"));
        let other = if tag.is_some() { 0..1 } else { range.clone() };
        let spans = [range.clone(), other.clone(), range];
        let parts = handle.read_ranges(&spans, self.shape.intent).await?;
        assert_eq!(parts.len(), spans.len());
        for (part, span) in parts.iter().zip(spans) {
            PageAlignment::assert_offset(part, span.start, "listed handle batch");
        }
        assert_eq!(parts[0], parts[2]);
        if let Some(tag) = tag {
            self.check_slice(name, tag, other, parts[1].clone());
        } else {
            assert_eq!(parts[0], parts[1]);
        }
        Ok(parts[0].clone())
    }

    async fn exercise_handle(&mut self, index: usize, range: Range<u64>) {
        self.check_handle_read(index, range.clone(), true).await;
        self.check_handle_read(index, range, false).await;
    }

    async fn check_handle_read(&mut self, index: usize, range: Range<u64>, batch: bool) {
        let pinned = &self.retained_handles[index];
        let (name, tag) = (pinned.name, pinned.e_tag.clone());
        self.check_handle_memory_probe(&pinned.handle, name, &tag, range.clone());
        self.store.gets.lock().unwrap().clear();
        let result = if batch {
            self.handle_batch(&pinned.handle, name, range.clone()).await
        } else {
            pinned.handle.read(range.clone(), self.shape.intent).await
        };
        if tag.starts_with("W/") && matches!(result, Err(Error::Precondition { .. })) {
            // ObjectRead rejects a clamped extent before it can publish the GET.
            // A detached hint or an older slot cannot evict the current entry.
            self.store.gets.lock().unwrap().clear();
            if pinned.listed_generation.is_some()
                && pinned.listed_generation == self.provenance.listed_generation(name)
            {
                self.provenance.invalidate(name);
            }
        } else {
            self.apply_recorded_gets().await;
        }
        let size = self.versions[&(name, tag.clone())].len() as u64;
        if tag.starts_with("W/") {
            let Some(span) = ByteRange::Bounded(range).resolve(size) else {
                assert_eq!(
                    store_error_kind!(&result.unwrap_err()),
                    StoreErrorKind::InvalidRange
                );
                return;
            };
            let expected = self.reference.get_range(&name.path(), span.clone()).await;
            if expected
                .as_ref()
                .is_ok_and(|bytes| bytes.len() as u64 != span.end - span.start)
            {
                assert!(matches!(result, Err(Error::Precondition { .. })));
            } else if let Some((expected, got)) = Self::both_succeed(expected, result) {
                assert_same_bytes(&got, &expected);
            }
            return;
        }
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
        let mut options = GetOptions {
            range: range.into(),
            head,
            ..self.conditional(name, condition).await
        };
        if let Some(intent) = self.shape.intent {
            options.extensions.insert(intent);
        }
        let marker = RequestMarker::attach(name, &mut options);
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
                    Some(GetRange::Suffix(len)) => ByteRange::Suffix(*len).crosses_eof(meta.size),
                    None => false,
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
        RequestMarker::check(
            marker.as_ref(),
            &self.store.gets.lock().unwrap(),
            self.provenance.entries.get(&path),
            head,
            condition.is_none(),
            requires_head,
        );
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
        let selector = spans.first().map_or(0, |span| span.selector);
        let ranges: Vec<Range<u64>> = match selector {
            8..=11 => {
                let gap = if selector < 10 {
                    BLOCK_SIZE - 128
                } else {
                    BLOCK_SIZE + 128
                };
                vec![gap..gap + 257, 0..19, 7..23, gap..gap + 257]
            }
            _ => spans.iter().map(|&span| span.into()).collect(),
        };
        let expected = if ranges.is_empty() {
            Ok(Vec::new())
        } else {
            self.store.memory.get_ranges(&path, &ranges).await
        };
        self.poll_read(polls, async {
            let answered = if selector % 2 == 1 && !ranges.is_empty() {
                match self.cache().open(&path).await {
                    Ok(file) => file.read_ranges(&ranges, self.shape.intent).await,
                    Err(error) => Err(error),
                }
            } else {
                self.cache().get_ranges(&path, &ranges).await
            };
            let Some((expected, answered)) = Self::both_succeed(expected, answered) else {
                return;
            };
            assert_eq!(answered.len(), expected.len(), "ranges answered");
            for ((answered, expected), range) in answered.iter().zip(&expected).zip(&ranges) {
                PageAlignment::assert_offset(answered, range.start, "sparse batch");
                assert_same_bytes(answered, expected);
            }
        })
        .await;
        // Only HEAD and pinned GETs publish metadata. An unpinned span checks bytes only.
        self.store.gets.lock().unwrap().retain(|event| {
            event.options.head || event.options.if_match.is_some() || event.error_kind.is_some()
        });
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

#[test]
fn oversized_suffix_after_a_wrong_size_hint_preserves_verified_metadata() {
    let mut cached = CachedStore::new(CacheShape {
        bypass_below: 0,
        merged_up_to: 4 * BLOCK_SIZE,
        footer_racing: false,
        intent: None,
        zero_copy_min_bytes: 0,
        memory_blocks: 1,
        disk_blocks: None,
        disk_write_through: false,
        write_through_limit: None,
        max_tracked_paths: None,
    });
    block_on(async {
        let name = ObjectName::First;
        cached
            .compare(&Read::OpenListed {
                name,
                hint: OpenListedHint::WrongSizeSameETag,
            })
            .await;
        let suffix = ReadRange::Suffix(ByteCount {
            blocks: 0,
            extra: 100,
        });
        cached.compare_get(name, suffix, false, None, None).await;
    });
    cached.assert_at_rest();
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
