//! The store every process reads, each through a view of its own that can hold its GETs, and
//! that counts the blocks the caches fetch.

use std::collections::BTreeMap;
use std::fmt;
use std::future::poll_fn;
use std::ops::Range;
use std::sync::atomic::AtomicBool as MarkerFlag;
use std::task::Poll;
use std::task::Waker;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use object_store::CopyOptions;
use object_store::GetOptions;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ListResult;
use object_store::MultipartUpload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::PutResult;
use object_store::RenameOptions;
use object_store::memory::InMemory;
use object_store::path::Path;
use shuttle::future::block_on;

use super::Condition;
use super::model::Content;
use super::model::Model;
use super::model::Version;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::T4Caching;
use crate::cache::policy::ReadIntent;
use crate::cache::t4_caching::known_files::KnownFiles;
use crate::io::io_task::TaskCompletion;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::mpsc;
use crate::io::sync::thread;
use crate::io::time::Clock;

#[derive(Clone, Debug)]
pub(super) struct RequestMarker(usize, ReadIntent);

impl RequestMarker {
    pub(super) fn attach(options: &mut GetOptions, file: usize, intent: ReadIntent) {
        options.extensions.insert(Self(file, intent));
        options.extensions.insert(intent);
    }
}

type ExposedTags = Arc<Mutex<BTreeMap<String, Option<String>>>>;
type Versions = Arc<Mutex<BTreeMap<String, (usize, Version, ObjectMeta)>>>;
type FetchCounts = Arc<Mutex<BTreeMap<(String, u64), u32>>>;

// Only a forwarded answer retains the store's response extensions. Cache hits and
// local answers that need a block fetch both construct a fresh response.
#[derive(Clone)]
struct RemoteAnswer;

pub(super) enum ConditionalOutcome {
    Matched { meta: ObjectMeta, forwarded: bool },
    NotModified { e_tag: String },
    NotFound,
    Precondition { retired_all: bool },
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct ListFormat {
    pub(super) omit_tag: bool,
    pub(super) subsecond: bool,
}

impl ListFormat {
    // HTTP dates lose the fraction that LIST can report for the same object.
    fn apply(self, meta: &mut ObjectMeta) {
        let Some(tag) = KnownFiles::single_etag(meta.e_tag.as_deref()) else {
            return;
        };
        if self.subsecond {
            let seq = tag.trim_matches('"').parse::<u64>().unwrap();
            meta.last_modified += std::time::Duration::from_millis(((seq + 1) % 4) * 250);
        }
        if self.omit_tag {
            meta.e_tag = None;
        }
    }

    fn matches(self, stored: &ObjectMeta, meta: &ObjectMeta) -> bool {
        let mut listed = stored.clone();
        self.apply(&mut listed);
        listed == *meta
    }
}

#[derive(Debug, Default)]
pub(super) struct Remote {
    store: InMemory,
    /// Each version put, by e-tag, with its file.
    versions: Versions,
    list: ListFormat,
    tags: ExposedTags,
    untagged_versions: Vec<(usize, Version, ObjectMeta)>,
    fetched: FetchCounts,
}

impl Remote {
    pub(super) fn new(list: ListFormat) -> Self {
        Self {
            list,
            ..Self::default()
        }
    }

    pub(super) fn path(file: usize) -> Path {
        Path::from(format!("file-{file}"))
    }

    pub(super) async fn write(&self, file: usize, version: Option<Version>) {
        Self::apply(&self.store, file, version.as_ref()).await;
        self.record(file, version).await;
    }

    pub(super) fn write_untagged(&mut self, file: usize, version: Version) {
        // InMemory completes both calls inline. Readers check this set after the
        // store releases its locks, so they cannot expose the new raw tag.
        let mut tags = self.tags.lock().unwrap();
        let mut meta = block_on(async {
            Self::apply(&self.store, file, Some(&version)).await;
            self.store.head(&Self::path(file)).await.unwrap()
        });
        Self::timestamp(&mut meta);
        tags.insert(meta.e_tag.take().unwrap(), None);
        self.untagged_versions.push((file, version, meta));
    }

    fn timestamp(meta: &mut ObjectMeta) {
        let seq = meta
            .e_tag
            .as_ref()
            .unwrap()
            .trim_matches('"')
            .parse::<u64>()
            .unwrap();
        meta.last_modified =
            (std::time::UNIX_EPOCH + std::time::Duration::from_secs((seq + 1) / 4)).into();
    }

    pub(super) fn write_weak(&mut self, file: usize, version: Version) {
        let mut tags = self.tags.lock().unwrap();
        let mut meta = block_on(async {
            Self::apply(&self.store, file, Some(&version)).await;
            self.store.head(&Self::path(file)).await.unwrap()
        });
        Self::timestamp(&mut meta);
        let raw = meta.e_tag.take().unwrap();
        let weak = format!("W/{raw}");
        meta.e_tag = Some(weak.clone());
        tags.insert(raw, meta.e_tag.clone());
        self.versions
            .lock()
            .unwrap()
            .insert(weak, (file, version, meta));
    }

    pub(super) async fn apply(store: &dyn ObjectStore, file: usize, version: Option<&Version>) {
        let path = Self::path(file);
        if let Some(version) = version {
            store
                .put(&path, version.bytes().clone().into())
                .await
                .unwrap();
        } else {
            store.delete(&path).await.unwrap();
        }
    }

    pub(super) async fn record(&self, file: usize, version: Option<Version>) {
        if let Some(version) = version {
            let mut meta = self.store.head(&Self::path(file)).await.unwrap();
            Self::timestamp(&mut meta);
            let tag = meta.e_tag.clone().unwrap();
            self.versions
                .lock()
                .unwrap()
                .insert(tag, (file, version, meta));
        }
    }

    pub(super) fn pinned_version(&self, file: usize, meta: &ObjectMeta, since: usize) -> Version {
        let (index, version) = self.observed_version(meta, &[since; Model::FILES], false);
        assert_eq!(index, file);
        assert!(
            version.step() >= since,
            "open predates the process observation"
        );
        version
    }

    pub(super) fn listed(
        &self,
        file: usize,
        current: usize,
        floor: usize,
        stale: bool,
    ) -> Option<(Version, ObjectMeta)> {
        self.versions
            .lock()
            .unwrap()
            .values()
            .chain(&self.untagged_versions)
            .filter(|(index, version, _)| *index == file && (version.step() < current) == stale)
            .min_by_key(|(_, version, _)| (version.step() >= floor, version.step()))
            .map(|(_, version, meta)| (version.clone(), meta.clone()))
    }

    pub(super) fn check_list(
        &self,
        model: &Model,
        objects: &[ObjectMeta],
        current: &[usize; Model::FILES],
        completed: usize,
    ) -> Vec<(usize, usize)> {
        let end = model.steps_at(completed);
        let mut seen = [false; Model::FILES];
        let mut listed = Vec::new();
        for meta in objects {
            let (file, observed) = self.observed_version(meta, current, true);
            let version = observed.step();
            assert!(!seen[file], "duplicate LIST entry for file {file}");
            assert!(
                (current[file]..=end[file]).contains(&version),
                "impossible LIST version for file {file}"
            );
            seen[file] = true;
            listed.push((file, version));
        }
        for file in 0..Model::FILES {
            if current[file] == end[file] {
                let live = model
                    .contents_during(file, completed, completed)
                    .next()
                    .is_some();
                assert_eq!(seen[file], live, "incomplete LIST for file {file}");
            }
        }
        listed
    }

    pub(super) fn metadata_step(
        &self,
        meta: &ObjectMeta,
        current: &[usize; Model::FILES],
    ) -> (usize, usize) {
        let (file, version) = self.observed_version(meta, current, false);
        (file, version.step())
    }

    fn observed_version(
        &self,
        meta: &ObjectMeta,
        current: &[usize; Model::FILES],
        listed: bool,
    ) -> (usize, Version) {
        if let Some(tag) = &meta.e_tag {
            let versions = self.versions.lock().unwrap();
            let (file, version, stored) = &versions[tag];
            // A cached snapshot can come from HEAD or LIST. A live LIST must
            // preserve the store's exact tag and timestamp projection.
            if listed || meta != stored {
                assert!(
                    self.list.matches(stored, meta),
                    "unexpected metadata {meta:?} for {stored:?}"
                );
            }
            return (*file, version.clone());
        }
        // Two writes can share a timestamp and size. Use the earliest eligible match.
        self.versions
            .lock()
            .unwrap()
            .values()
            .chain(&self.untagged_versions)
            .filter(|(_, _, stored)| self.list.matches(stored, meta))
            .min_by_key(|(file, version, _)| (version.step() < current[*file], version.step()))
            .map(|(file, version, _)| (*file, version.clone()))
            .expect("untagged metadata must match a recorded write")
    }

    pub(super) async fn conditional(
        &self,
        cache: &T4Caching,
        file: usize,
        kind: Condition,
        head: bool,
    ) -> ConditionalOutcome {
        let path = Self::path(file);
        let view = self.process_store();
        let current = view.head(&path).await.ok();
        let tag = current
            .as_ref()
            .and_then(|meta| meta.e_tag.clone())
            .unwrap_or_default();
        let options = GetOptions::new().with_head(head);
        let options = match kind {
            Condition::Match => options.with_if_match(Some(tag.clone())),
            Condition::Mismatch => options.with_if_match(Some("absent")),
            Condition::NoneMatch => options.with_if_none_match(Some(tag.clone())),
            Condition::NoneMismatch => options.with_if_none_match(Some("absent")),
            Condition::MatchAny => options.with_if_match(Some("*")),
            Condition::MatchList => options.with_if_match(Some(format!("absent, {tag}"))),
            Condition::NoneMatchAny => options.with_if_none_match(Some("*")),
            Condition::NoneMatchList => options.with_if_none_match(Some(format!("absent, {tag}"))),
            Condition::UnmodifiedSince | Condition::ModifiedAfter => {
                let date = current
                    .as_ref()
                    .map(|meta| meta.last_modified)
                    .unwrap_or_else(|| std::time::UNIX_EPOCH.into());
                let offset = std::time::Duration::from_secs(u64::from(matches!(
                    kind,
                    Condition::ModifiedAfter
                )));
                options.with_if_unmodified_since(Some(date - offset))
            }
            Condition::Historical => {
                let oldest = self
                    .versions
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|(index, ..)| *index == file)
                    .min_by_key(|(_, version, _)| version.step())
                    .and_then(|(_, _, meta)| meta.e_tag.clone());
                options.with_version(Some(oldest.unwrap_or_else(|| "missing".into())))
            }
        };
        match (
            view.get_opts(&path, options.clone()).await,
            cache.get_opts(&path, options.clone()).await,
        ) {
            (Ok(expected), Ok(got)) => {
                assert_eq!(expected.meta, got.meta);
                let forwarded = got.extensions.get::<RemoteAnswer>().is_some();
                if options.version.is_some() {
                    assert!(forwarded, "historical reads must reach the store");
                }
                let meta = got.meta.clone();
                if !head {
                    assert_eq!(expected.bytes().await.unwrap(), got.bytes().await.unwrap());
                }
                ConditionalOutcome::Matched { meta, forwarded }
            }
            (Err(expected), Err(got)) => {
                assert_eq!(
                    std::mem::discriminant(&expected),
                    std::mem::discriminant(&got)
                );
                match got {
                    object_store::Error::NotModified { .. } => {
                        ConditionalOutcome::NotModified { e_tag: tag }
                    }
                    object_store::Error::NotFound { .. } => ConditionalOutcome::NotFound,
                    object_store::Error::Precondition { .. } => ConditionalOutcome::Precondition {
                        retired_all: KnownFiles::single_etag(options.if_match.as_deref()).is_none(),
                    },
                    other => panic!("unexpected conditional error: {other:?}"),
                }
            }
            (expected, got) => panic!("conditional {kind:?} expected {expected:?}, got {got:?}"),
        }
    }

    /// A replayed block must match a write at or above this log's retirement floor.
    pub(super) fn bytes_of(
        &self,
        model: &Model,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
    ) -> Option<Bytes> {
        let versions = self.versions.lock().unwrap();
        if e_tag.starts_with("W/") {
            return None;
        }
        let (file, version, _) = versions.get(e_tag)?;
        let held = version.step() >= model.floor(*file)
            && Self::path(*file).as_ref().as_bytes() == path
            && version.content().size() == size
            && range.end <= size;
        held.then(|| (version.bytes()).slice(range.start as usize..range.end as usize))
    }

    pub(super) async fn size(&self, file: usize) -> Option<u64> {
        let head = self.store.head(&Self::path(file)).await;
        head.ok().map(|meta| meta.size)
    }

    /// Each copy gets its own ETag and write step, even when two paths share content.
    /// Write-through paths also compete for slots without a ranged `If-Match` GET.
    pub(super) fn fetched(
        &self,
        mut files: [bool; Model::FILES],
    ) -> (usize, BTreeMap<(Content, usize, u64), u32>) {
        // A concurrent GET can see a put before its caller records the ETag.
        // Resolve the tags only once all calls return.
        let versions = self.versions.lock().unwrap();
        let fetched = self
            .fetched
            .lock()
            .unwrap()
            .iter()
            .map(|((tag, block), count)| {
                let (file, version, _) = &versions[tag];
                files[*file] = true;
                ((version.content(), version.step(), *block), *count)
            })
            .collect();
        (files.into_iter().filter(|seen| *seen).count(), fetched)
    }

    pub(super) fn step_of_etag(&self, file: usize, e_tag: &str) -> Option<usize> {
        let versions = self.versions.lock().unwrap();
        let (stored_file, version, _) = versions.get(e_tag)?;
        (*stored_file == file).then(|| version.step())
    }

    pub(super) fn process_store(&self) -> ProcessStore {
        ProcessStore {
            store: self.store.clone(),
            tags: Arc::clone(&self.tags),
            versions: Arc::clone(&self.versions),
            list: self.list,
            fetched: Arc::clone(&self.fetched),
            gate: Mutex::default(),
            require_marker: Default::default(),
            applied: Default::default(),
            #[cfg(test)]
            pause_observation: Default::default(),
        }
    }
}

/// A process's store: the remote, its GETs held while the script says.
#[derive(Debug)]
pub(super) struct ProcessStore {
    store: InMemory,
    versions: Versions,
    list: ListFormat,
    tags: ExposedTags,
    fetched: FetchCounts,
    gate: Mutex<Gate>,
    require_marker: MarkerFlag,
    applied: Mutex<Option<mpsc::Sender<()>>>,
    #[cfg(test)]
    pause_observation: std::sync::Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

#[derive(Debug, Default)]
struct Gate {
    holding: bool,
    observations: usize,
    waiting: Vec<Waker>,
}

impl ProcessStore {
    // Serialize remote mutations in script order. A spawned write can still
    // race every other operation while it retires metadata or fills the cache.
    pub(super) fn next_mutation(&self) -> mpsc::Receiver<()> {
        let (tx, rx) = mpsc::channel();
        *self.applied.lock().unwrap() = Some(tx);
        rx
    }

    // InMemory assigns a fresh raw ETag to each write and completes HEAD inline.
    // The script can start a write before it actually reaches the store.
    pub(super) async fn check_rejection(&self, file: usize, rejected: Option<&str>) {
        let tag = rejected.expect("a rejected pin needs an ETag");
        match self.store.head(&Remote::path(file)).await {
            Ok(meta) => assert_ne!(
                meta.e_tag.as_deref(),
                Some(tag),
                "rejected the current ETag of file {file}"
            ),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => panic!("HEAD of file {file} failed: {error}"),
        }
    }

    pub(super) fn require_marker(&self, value: bool) {
        self.require_marker.store(value, Ordering::Relaxed);
    }

    fn expose(tags: &ExposedTags, meta: &mut ObjectMeta) {
        Remote::timestamp(meta);
        if let Some(tag) = tags.lock().unwrap().get(meta.e_tag.as_ref().unwrap()) {
            meta.e_tag.clone_from(tag);
        }
    }

    fn count_fetch(&self, options: &GetOptions, got: &GetResult) {
        let Some(e_tag) = &options.if_match else {
            return;
        };
        let blocks = got.range.start / BLOCK_SIZE_U64..got.range.end.div_ceil(BLOCK_SIZE_U64);
        let mut fetched = self.fetched.lock().unwrap();
        for block in blocks {
            *fetched.entry((e_tag.clone(), block)).or_default() += 1;
        }
    }

    pub(super) fn observations(&self) -> usize {
        self.gate.lock().unwrap().observations
    }

    #[cfg(test)]
    pub(super) fn pause_next_observation(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered, wait) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        *self.pause_observation.lock().unwrap() = Some((entered, resume));
        (wait, release)
    }

    #[cfg(test)]
    fn pause_if_requested(&self) {
        let pause = self.pause_observation.lock().unwrap().take();
        if let Some((entered, resume)) = pause {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
    }

    pub(super) fn hold(&self) {
        self.gate.lock().unwrap().holding = true;
    }

    #[cfg(test)]
    pub(super) fn held_gets(&self) -> usize {
        self.gate.lock().unwrap().waiting.len()
    }

    pub(super) fn release(&self) {
        let waiting = {
            let mut gate = self.gate.lock().unwrap();
            gate.holding = false;
            std::mem::take(&mut gate.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
    }

    async fn pass(&self) {
        poll_fn(|cx| {
            let mut gate = self.gate.lock().unwrap();
            if !gate.holding {
                return Poll::Ready(());
            }
            if !gate
                .waiting
                .iter()
                .any(|waiting| waiting.will_wake(cx.waker()))
            {
                gate.waiting.push(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
    }
}

impl fmt::Display for ProcessStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a process's view of {}", self.store)
    }
}

#[async_trait]
impl ObjectStore for ProcessStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let result = self.store.put_opts(location, payload, opts).await;
        if let Some(tx) = self.applied.lock().unwrap().take() {
            tx.send(()).unwrap();
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        mut options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if !options.head {
            self.pass().await;
        }
        #[cfg(test)]
        self.pause_if_requested();
        self.gate.lock().unwrap().observations += 1;
        if self.require_marker.load(Ordering::Relaxed) {
            let marker = options
                .extensions
                .get::<RequestMarker>()
                .expect("missing caller GET marker");
            assert_eq!(Remote::path(marker.0), *location);
            assert_eq!(
                options.extensions.get::<ReadIntent>().copied(),
                Some(marker.1)
            );
        }
        // InMemory ignores version IDs. Serve a recorded revision even after a delete.
        if let Some(id) = options.version {
            let (_, version, mut meta) = self
                .versions
                .lock()
                .unwrap()
                .get(&id)
                .filter(|(_, _, meta)| &meta.location == location)
                .cloned()
                .ok_or_else(|| object_store::Error::NotFound {
                    path: location.to_string(),
                    source: "unknown historical version".into(),
                })?;
            meta.version = Some(id);
            let bytes = if options.head {
                Bytes::new()
            } else {
                version.bytes().clone()
            };
            let mut answer = GetResult {
                payload: GetResultPayload::Stream(futures_util::stream::iter([Ok(bytes)]).boxed()),
                range: 0..meta.size,
                meta,
                attributes: Default::default(),
                extensions: Default::default(),
            };
            answer.extensions.insert(RemoteAnswer);
            return Ok(answer);
        }
        if (options.if_match.is_some()
            || options.if_none_match.is_some()
            || options.if_unmodified_since.is_some())
            && let Ok(mut head) = self.store.head(location).await
        {
            Self::expose(&self.tags, &mut head);
            if options.if_match.is_some()
                && head
                    .e_tag
                    .as_deref()
                    .is_some_and(|tag| tag.starts_with("W/"))
            {
                head.e_tag = None;
            }
            options.check_preconditions(&head)?;
            // Keep the native strong condition for fetch accounting.
            options.if_none_match = None;
            options.if_unmodified_since = None;
        }
        let mut got = self.store.get_opts(location, options.clone()).await?;
        got.extensions.insert(RemoteAnswer);
        if options.range.is_some() {
            self.count_fetch(&options, &got);
        }
        Self::expose(&self.tags, &mut got.meta);
        Ok(got)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let mut applied = self.applied.lock().unwrap().take();
        self.store
            .delete_stream(locations)
            .inspect(move |_| {
                if let Some(tx) = applied.take() {
                    tx.send(()).unwrap();
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let tags = Arc::clone(&self.tags);
        let format = self.list;
        self.store
            .list(prefix)
            .map_ok(move |mut meta| {
                Self::expose(&tags, &mut meta);
                format.apply(&mut meta);
                meta
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        #[cfg(test)]
        self.pause_if_requested();
        let mut listed = self.store.list_with_delimiter(prefix).await?;
        for meta in &mut listed.objects {
            Self::expose(&self.tags, meta);
            self.list.apply(meta);
        }
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.store.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.store.rename_opts(from, to, options).await
    }
}

// A cancelled timer must release its thread even if the script never ticks again.
struct Timer {
    thread: thread::Thread,
    cancelled: Arc<AtomicBool>,
}

impl Drop for Timer {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

impl Remote {
    pub(super) async fn sleep(clock: Clock, delay: std::time::Duration) {
        use crate::io::sync::atomic::AtomicBool;
        use crate::io::sync::atomic::Ordering;
        use crate::io::sync::thread;
        let deadline = clock.now() + delay;
        let done = Arc::new(TaskCompletion::new());
        let signal = Arc::clone(&done);
        let cancelled = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&cancelled);
        let worker = thread::spawn(move || {
            loop {
                clock.register_timer();
                if stop.load(Ordering::Acquire) {
                    return;
                }
                if clock.now() >= deadline {
                    signal.complete(Ok(()));
                    return;
                }
                thread::park();
            }
        });
        let _timer = Timer {
            thread: worker.thread().clone(),
            cancelled,
        };
        poll_fn(|cx| done.poll_result(cx)).await.unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn list_cannot_observe_an_untagged_put_before_its_tag_is_hidden() {
        TestSchedule::dfs(|| {
            let mut remote = Remote::default();
            let view = remote.process_store();
            let list = thread::spawn(move || block_on(view.list_with_delimiter(None)).unwrap());
            let version = Model::default().write_untagged(0, 1, 64);
            remote.write_untagged(0, version);
            for meta in list.join().unwrap().objects {
                assert_eq!(meta.e_tag, None);
            }
        });
    }

    #[test]
    fn untagged_open_rejects_a_snapshot_before_the_process_observation() {
        TestSchedule::once_panics("open predates the process observation", || {
            let mut remote = Remote::default();
            let mut model = Model::default();
            remote.write_untagged(0, model.write_untagged(0, 1, 64));
            remote.write_untagged(0, model.write_untagged(0, 2, 65));
            remote.pinned_version(0, &remote.untagged_versions[0].2, 2);
        });
    }

    #[test]
    fn identical_untagged_metadata_uses_the_earliest_version_since_list_started() {
        TestSchedule::once(|| {
            let mut remote = Remote::default();
            let mut model = Model::default();
            for step in 1..=3 {
                remote.write_untagged(1, model.write_untagged(1, step, 64));
            }
            let meta = remote.untagged_versions[0].2.clone();
            assert_eq!(meta, remote.untagged_versions[1].2);
            assert_eq!(meta, remote.untagged_versions[2].2);
            let mut current = [0; Model::FILES];
            current[1] = 2;
            assert_eq!(remote.metadata_step(&meta, &current), (1, 2));
        });
    }
}
