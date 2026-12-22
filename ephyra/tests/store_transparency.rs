//! While every write goes through the cache, `T4Caching` answers each `ObjectStore` read as the
//! store under it does. Unix only, as the disk tier is.
#![cfg(unix)]

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ephyra::{Arbitrary, Gen, GenExt, Source, any, gens};
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, CopyMode, CopyOptions, Error, GetOptions, GetRange, GetResult,
    ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, RenameTargetMode,
    UpdateVersion,
};
use pollster::block_on;
use t4::T4Caching;
use t4_models::{BLOCK_SIZE, ObjectContent, PAGE_SIZE};

/// Two names, so that calls collide. The first's directory begins the second's, but is no prefix of
/// its path.
#[derive(Arbitrary, Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ObjectName {
    First,
    Second,
}

impl ObjectName {
    const ALL: [Self; 2] = [Self::First, Self::Second];

    fn path(self) -> Path {
        Path::from(match self {
            Self::First => "table/part-0",
            Self::Second => "table2/part-0",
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
enum Step {
    Read(Read),
    Write(Write),
    /// Drops the cache and builds it again on the same files.
    Restart,
}

impl Step {
    fn sequence() -> impl Gen<Value = Vec<Self>> {
        let step = |g: &mut Source| match g.index(10) {
            0 => Self::Restart,
            1..=3 => Self::Write(g.draw(&any())),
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

/// Records each object that a get or a HEAD asks for.
#[derive(Debug, Default)]
struct RecordedStore {
    memory: InMemory,
    gets: Mutex<Vec<Path>>,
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
        self.memory.put_opts(path, content, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.memory.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.gets.lock().unwrap().push(path.clone());
        self.memory.get_opts(path, options).await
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
}

/// A cache over a store that nothing else writes.
struct CachedStore {
    shape: CacheShape,
    dir: tempfile::TempDir,
    store: Arc<RecordedStore>,
    /// `None` only while it is built again: its files are locked until it drops.
    cache: Option<T4Caching>,
    /// The version each object had before its last write.
    superseded: HashMap<ObjectName, ObjectMeta>,
    /// Those whose current version was opened by `open_listed` since the cache was built.
    opened: HashSet<ObjectName>,
    contents_written: u64,
}

impl CachedStore {
    fn new(shape: CacheShape) -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let store = Arc::new(RecordedStore::default());
        for name in ObjectName::ALL {
            let content = Bytes::from_static(b"stored before");
            let options = Self::attributes(0).into();
            block_on(store.put_opts(&name.path(), content.into(), options)).unwrap();
        }
        let cache = Some(shape.build(&store, dir.path()));
        Self {
            shape,
            dir,
            store,
            cache,
            superseded: HashMap::new(),
            opened: HashSet::new(),
            contents_written: 0,
        }
    }

    fn cache(&self) -> &T4Caching {
        self.cache.as_ref().expect("a cache, but while rebuilt")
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
            Step::Restart => {
                // The cache trusts a listing it is handed, but for the paths it wrote since it was
                // built (`doc/03-cache.md`, decision 11): one from before is not the store's answer.
                self.superseded.clear();
                self.opened.clear();
                self.cache = None;
                self.cache = Some(self.shape.build(&self.store, self.dir.path()));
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
                // Its caller asked that the store be asked nothing (`doc/03-cache.md`, decision 11).
                let may_lack_attributes = !head
                    && self.opened.contains(&name)
                    && matches!(condition, Some(ReadCondition::Match(ETags::Current)));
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
                    self.cache().open_listed(meta);
                    self.opened.insert(name);
                }
            }
        }
    }

    /// Whether a write succeeds is the store's answer, passed on: only its effect on later reads
    /// is checked.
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
                let _ = self
                    .cache()
                    .put_opts(&name.path(), content.into(), options)
                    .await;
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
                let mut upload = self
                    .cache()
                    .put_multipart_opts(&name.path(), options)
                    .await
                    .unwrap();
                for &part in parts {
                    let content = self.next_content(part);
                    upload.put_part(content.into()).await.unwrap();
                }
                if complete {
                    upload.complete().await.unwrap();
                } else {
                    upload.abort().await.unwrap();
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
                let _ = self
                    .cache()
                    .copy_opts(&from.path(), &to.path(), options)
                    .await;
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
                let _ = self
                    .cache()
                    .rename_opts(&from.path(), &to.path(), options)
                    .await;
            }
            Write::Delete { name } => self.cache().delete(&name.path()).await.unwrap(),
        }
        for (name, meta) in before {
            if self.stored(name).await == meta {
                continue;
            }
            if let Some(meta) = meta {
                self.superseded.insert(name, meta);
            }
            self.opened.remove(&name);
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
    async fn compare_get(&self, name: ObjectName, options: GetOptions, may_lack_attributes: bool) {
        let path = name.path();
        let head = options.head;
        let expected = self.store.memory.get_opts(&path, options.clone()).await;
        self.store.gets.lock().unwrap().clear();
        let answered = self.cache().get_opts(&path, options).await;
        let asked = self.store.gets.lock().unwrap().contains(&path);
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

    async fn compare_get_ranges(&self, name: ObjectName, spans: &[ByteSpan]) {
        let path = name.path();
        let ranges: Vec<Range<u64>> = spans.iter().map(|&span| span.into()).collect();
        let expected = self.store.memory.get_ranges(&path, &ranges).await;
        let answered = self.cache().get_ranges(&path, &ranges).await;
        let Some((expected, answered)) = Self::both_succeed(expected, answered) else {
            return;
        };
        assert_eq!(answered.len(), expected.len(), "ranges answered");
        for (answered, expected) in answered.iter().zip(&expected) {
            Self::assert_same_bytes(answered, expected);
        }
    }

    async fn compare_listing(&self, listing: Listing, only_table: bool) {
        let table = Path::from("table");
        let prefix = only_table.then_some(&table);
        assert_eq!(
            Self::list(self.cache(), listing, prefix).await,
            Self::list(&self.store.memory, listing, prefix).await,
        );
    }

    /// The objects and the common prefixes listed, each sorted: a store may list in any order.
    async fn list(
        store: &dyn ObjectStore,
        listing: Listing,
        prefix: Option<&Path>,
    ) -> (Vec<ObjectMeta>, Vec<Path>) {
        let after = ObjectName::First.path();
        let (mut objects, mut prefixes) = match listing {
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
        objects.sort_by(|a: &ObjectMeta, b| a.location.cmp(&b.location));
        prefixes.sort();
        (objects, prefixes)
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
}
