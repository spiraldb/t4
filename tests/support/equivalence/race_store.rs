use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;
use futures_util::stream::TryStreamExt;
use object_store::CopyOptions;
use object_store::GetOptions;
use object_store::GetRange;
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
use object_store::memory::InMemory;
use object_store::path::Path;
use t4::__internal::policy::Io;
use t4::__internal::policy::IoEvent;
use t4::__internal::policy::IoPhase;
use t4::__internal::policy::LocatedRead;
use t4::__internal::policy::ReadPlan;
use t4::__internal::policy::ReadPolicy;
use t4::T4Caching;
use t4_models::ByteRange;
use t4_models::FileName;
use t4_models::ObjectContent;
use t4_models::PAGE_SIZE;
use t4_models::PageAlignment;
use t4_models::ReadOutcome;
use t4_models::ReadRequest;
use t4_models::ReferenceStore;
use t4_models::store_error_kind;

use super::scripted_policies::CacheCounters;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum WriteIdentity {
    #[default]
    ETag,
    WeakETag,
    Content,
    Version,
    Untagged,
}

impl WriteIdentity {
    pub(super) const CONTENT_TAG_PREFIX: &str = r#""c-"#;

    pub(crate) const ALL: [Self; 5] = [
        Self::ETag,
        Self::Version,
        Self::Untagged,
        Self::WeakETag,
        Self::Content,
    ];

    fn apply(self, result: &mut PutResult, payload: &PutPayload) {
        let tag = &mut result.e_tag;
        match self {
            Self::ETag => {}
            Self::WeakETag => *tag = Some(format!("W/{}", tag.as_ref().unwrap())),
            Self::Content => {
                use std::hash::Hasher;
                let mut digest = std::hash::DefaultHasher::new();
                for chunk in payload.iter() {
                    digest.write(chunk);
                }
                let prefix = Self::CONTENT_TAG_PREFIX;
                *tag = Some(format!(r#"{prefix}{:016x}""#, digest.finish()));
            }
            Self::Version => result.version = tag.take(),
            Self::Untagged => *tag = None,
        }
    }
}

struct RecordedReads<P> {
    planner: P,
    counters: Arc<CacheCounters>,
    store: Arc<RaceStore>,
}

impl<P: ReadPolicy> ReadPolicy for RecordedReads<P> {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        self.planner.plan(read)
    }

    fn merged_late_race(&self, merged_bytes: u64, earliest: Duration) -> Duration {
        self.planner.merged_late_race(merged_bytes, earliest)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        self.planner.on_io(event);
        if let Io::Get { .. } = event.io() {
            match event.phase() {
                // The scheduler starts all racers, even those that lose before their first poll.
                IoPhase::Started => self.counters.start_get(),
                IoPhase::Answered { .. } => {
                    // InMemory delivers one ready piece in the same poll as the headers.
                    // Direct adapter forwards and reference reads have no Answered event.
                    let mut next = self.store.next_piece.lock().unwrap();
                    assert!(next.replace(Arc::clone(&self.counters)).is_none());
                }
                _ => {}
            }
        }
    }
}

/// A marked PUT and each multipart step suspend once before the store can commit.
/// The fuzz crate lacks async-trait, so these methods use the trait's boxed signatures.
#[derive(Debug, Default)]
pub(super) struct RaceStore {
    inner: InMemory,
    // InMemory assigns a fresh ETag to every commit, including copies.
    identities: Mutex<BTreeMap<String, (Path, PutResult)>>,
    next_piece: Arc<Mutex<Option<Arc<CacheCounters>>>>,
    pause_reads: AtomicBool,
    omit_list_tag: AtomicBool,
    #[cfg(test)]
    recheck: Mutex<Option<bool>>,
    missing_version: Mutex<Option<String>>,
}

#[derive(Clone)]
struct YieldAfterCommit(bool);

#[derive(Clone, Debug, PartialEq)]
pub(super) struct RequestMarker(Path);

impl RequestMarker {
    pub(super) fn new(path: &Path) -> Self {
        Self(path.clone())
    }
}

impl std::fmt::Display for RaceStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl RaceStore {
    pub(super) fn record_reads<P: ReadPolicy>(
        self: &Arc<Self>,
        planner: P,
        counters: &Arc<CacheCounters>,
    ) -> impl ReadPolicy + use<P> {
        RecordedReads {
            planner,
            counters: Arc::clone(counters),
            store: Arc::clone(self),
        }
    }

    pub(super) fn put_options(after_commit: bool) -> PutOptions {
        let mut opts = PutOptions::default();
        opts.extensions.insert(YieldAfterCommit(after_commit));
        opts
    }

    pub(super) async fn with_paused_reads<F: Future>(&self, race: F) -> F::Output {
        self.pause_reads.store(true, Ordering::Relaxed);
        let result = race.await;
        self.pause_reads.store(false, Ordering::Relaxed);
        result
    }

    pub(super) fn omit_list_tag(&self) {
        self.omit_list_tag.store(true, Ordering::Relaxed);
    }

    pub(super) fn lists_without_tags(&self) -> bool {
        self.omit_list_tag.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn expect_recheck(&self) {
        *self.recheck.lock().unwrap() = Some(false);
    }

    #[cfg(test)]
    pub(super) fn assert_rechecked(&self) {
        assert_eq!(
            self.recheck.lock().unwrap().take(),
            Some(true),
            "untagged LIST requires a confirmatory HEAD"
        );
    }

    pub(super) async fn put_content(&self, path: &Path, content: ObjectContent) -> ObjectMeta {
        let mut opts = PutOptions::default();
        opts.extensions.insert(WriteIdentity::Content);
        let result = self
            .put_opts(path, StoreAdapter::payload(content), opts)
            .await
            .unwrap();
        let meta = self.snapshot(path).await.unwrap();
        assert_eq!(result.e_tag, meta.e_tag);
        meta
    }

    pub(super) async fn snapshot(&self, path: &Path) -> object_store::Result<ObjectMeta> {
        let mut meta = self.inner.head(path).await?;
        Self::expose(&self.identities.lock().unwrap(), &mut meta);
        Ok(meta)
    }

    pub(super) fn fork(&self) -> InMemory {
        self.inner.fork()
    }

    fn timestamp(raw: &str) -> std::time::SystemTime {
        let seq = raw.trim_matches('"').parse::<u64>().unwrap();
        std::time::UNIX_EPOCH + Duration::from_millis((seq / 3) * 5500 + (seq % 3) * 250)
    }

    pub(super) fn committed_time(&self, meta: &ObjectMeta) -> bool {
        self.identities
            .lock()
            .unwrap()
            .iter()
            .any(|(raw, (path, identity))| {
                path == &meta.location
                    && identity.e_tag == meta.e_tag
                    && Self::timestamp(raw) == meta.last_modified.into()
            })
    }

    fn expose(identities: &BTreeMap<String, (Path, PutResult)>, meta: &mut ObjectMeta) {
        let raw = meta.e_tag.as_ref().unwrap();
        meta.last_modified = Self::timestamp(raw).into();
        if let Some((_, identity)) = identities.get(raw) {
            meta.e_tag.clone_from(&identity.e_tag);
            meta.version.clone_from(&identity.version);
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
            let put = async {
                let mut result = self.inner.put_opts(path, payload.clone(), opts).await?;
                if let Some(identity) = identity {
                    let tag = result.e_tag.clone().unwrap();
                    identity.apply(&mut result, &payload);
                    self.identities
                        .lock()
                        .unwrap()
                        .insert(tag, (path.clone(), result.clone()));
                }
                Ok(result)
            };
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
                None => put.await,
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
            #[cfg(test)]
            if opts.head
                && let Some(seen) = self.recheck.lock().unwrap().as_mut()
            {
                assert_eq!(
                    opts.extensions.get::<RequestMarker>(),
                    Some(&RequestMarker(path.clone())),
                    "write confirmation lost caller extensions"
                );
                *seen = true;
            }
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
            let mut opts = opts;
            if opts.if_match.is_some() || opts.if_none_match.is_some() {
                let mut meta = self.inner.head(path).await?;
                Self::expose(&self.identities.lock().unwrap(), &mut meta);
                if opts.if_match.is_some()
                    && meta
                        .e_tag
                        .as_deref()
                        .is_some_and(|tag| tag.starts_with("W/"))
                {
                    meta.e_tag = None;
                }
                opts.check_preconditions(&meta)?;
                opts.if_match = None;
                opts.if_none_match = None;
            }
            let mut answer = self.inner.get_opts(path, opts).await?;
            Self::expose(&self.identities.lock().unwrap(), &mut answer.meta);
            if self.pause_reads.load(Ordering::Relaxed) {
                Self::pause().await;
            }
            let next = Arc::clone(&self.next_piece);
            answer.payload = match answer.payload {
                GetResultPayload::Stream(stream) => {
                    GetResultPayload::Stream(Box::pin(stream.inspect_ok(move |piece| {
                        if let Some(counters) = next.lock().unwrap().take() {
                            counters.receive(piece);
                        }
                    })))
                }
                #[allow(unreachable_patterns, reason = "The fs feature adds a file payload.")]
                _ => unreachable!("InMemory returns a stream"),
            };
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
        let omit = self.lists_without_tags();
        let pause = self.pause_reads.load(Ordering::Relaxed);
        Box::pin(objects.and_then(move |mut meta| {
            Self::expose(&identities, &mut meta);
            if omit {
                meta.e_tag = None;
            }
            async move {
                if pause {
                    Self::pause().await;
                }
                Ok(meta)
            }
        }))
    }

    fn list_with_delimiter<'s: 'f, 'p: 'f, 'f>(
        &'s self,
        prefix: Option<&'p Path>,
    ) -> BoxFuture<'f, object_store::Result<ListResult>> {
        Box::pin(async move {
            let mut list = self.inner.list_with_delimiter(prefix).await?;
            let identities = self.identities.lock().unwrap();
            let omit = self.lists_without_tags();
            for meta in &mut list.objects {
                Self::expose(&identities, meta);
                if omit {
                    meta.e_tag = None;
                }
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

pub(super) struct StoreAdapter;

impl StoreAdapter {
    pub(super) fn assert_meta_second(model: &ReferenceStore, file: FileName, meta: &ObjectMeta) {
        let state = model.file(file);
        assert!(
            state.allows_meta_second(meta.last_modified.timestamp()),
            "metadata predates LIST for {file:?}: {meta:?}, model: {state:?}"
        );
    }

    pub(super) fn bind_commit(model: &mut ReferenceStore, file: FileName, meta: &ObjectMeta) {
        model.bind_current_meta(
            file,
            meta.last_modified.timestamp(),
            meta.e_tag.as_deref(),
            meta.version.as_deref(),
        );
    }

    pub(super) fn path(file: FileName) -> Path {
        Path::from(file.path_str())
    }

    pub(super) fn payload(content: ObjectContent) -> PutPayload {
        PutPayload::from(Bytes::from(content.whole_bytes()))
    }

    pub(super) fn get_range(range: &ByteRange) -> Option<GetRange> {
        match range {
            ByteRange::Full => None,
            ByteRange::Bounded(bounds) => Some(GetRange::Bounded(bounds.clone())),
            ByteRange::Offset(offset) => Some(GetRange::Offset(*offset)),
            ByteRange::Suffix(suffix) => Some(GetRange::Suffix(*suffix)),
        }
    }
}

pub(crate) struct PathReadResult {
    outcome: ReadOutcome<Bytes>,
    observed_meta: Option<ObjectMeta>,
    // A joined buffer loses the addresses of the original stream chunks.
    stream_aligned: Option<bool>,
}

impl PathReadResult {
    pub(crate) fn with_meta(outcome: ReadOutcome<Bytes>, meta: ObjectMeta) -> Self {
        Self {
            outcome,
            observed_meta: Some(meta),
            stream_aligned: None,
        }
    }

    pub(super) fn bytes(&self) -> Option<&Bytes> {
        match &self.outcome {
            ReadOutcome::Bytes { bytes, .. } => Some(bytes),
            _ => None,
        }
    }

    pub(super) fn observed_etag(&self) -> Option<&str> {
        self.observed_meta
            .as_ref()
            .and_then(|meta| meta.e_tag.as_deref())
    }

    pub(super) fn check(&self, model: &ReferenceStore, read: &ReadRequest, require_etag: bool) {
        assert!(
            model.allows_path_read(read, &self.outcome),
            "{read:?} answered {:?}; the model: {:?}",
            self.outcome,
            model.file(read.file())
        );
        if let Some(meta) = &self.observed_meta {
            StoreAdapter::assert_meta_second(model, read.file(), meta);
            assert_eq!(
                meta.location,
                StoreAdapter::path(read.file()),
                "{read:?} returned wrong meta.location {:?}",
                meta.location
            );
            // Assert metadata size, resolved range, and payload parity against a single readable
            // version even if `meta.e_tag` was stripped.
            assert!(
                model
                    .file(read.file())
                    .readable_for(read.range())
                    .flatten()
                    .any(|version| {
                        version.size() == meta.size
                            && self.outcome.matches(Some(version), read.range())
                    }),
                "{read:?} meta.size {} / outcome {:?} matches no readable version; model: {:?}",
                meta.size,
                self.outcome,
                model.file(read.file())
            );
            if let Some(e_tag) = meta.e_tag.as_deref() {
                assert!(meta.version.is_none());
                assert!(
                    model.allows_path_read_etag(read.file(), read.range(), e_tag),
                    "{read:?} returned disallowed ETag {e_tag}; the model: {:?}",
                    model.file(read.file())
                );
                let version = model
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
                    self.outcome.matches(Some(version), read.range()),
                    "{read:?} bytes disagree with returned ETag {e_tag}"
                );
            } else if require_etag {
                let state = model.file(read.file());
                assert!(
                    state.current_etag().is_none(),
                    "{read:?} stripped ETag from {meta:?}"
                );
                assert_eq!(meta.version.as_deref(), state.current_version());
                assert!(self.outcome.matches(state.current(), read.range()));
            }
        }
        // Untagged reads and stale misses can forward the store buffer without a cache copy.
        if model
            .file(read.file())
            .current_etag()
            .is_some_and(|tag| !tag.starts_with("W/"))
            && model.file(read.file()).stale().is_empty()
            && let ReadOutcome::Bytes { range, bytes } = &self.outcome
        {
            match self.stream_aligned {
                Some(aligned) => assert!(aligned, "{read:?} returned a misaligned stream chunk"),
                None => PageAlignment::assert_offset(bytes, range.start, "T4Caching path read"),
            }
        }
    }

    pub(super) fn retire_after_read(&self, model: &mut ReferenceStore, read: &ReadRequest) {
        if let Some(e_tag) = self.observed_etag() {
            model.observe_refresh(read.file(), e_tag);
        } else if self.observed_meta.is_some() {
            model.observe_current(read.file(), true);
        } else if matches!(self.outcome, ReadOutcome::NotFound) {
            model.observe_not_found(read.file());
        } else {
            model.observe_unambiguous_path_read(read, &self.outcome);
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

    pub(super) fn intent(selector: usize) -> Option<t4::ReadIntent> {
        use t4::ReadIntent;
        [
            None,
            Some(ReadIntent::Warm),
            Some(ReadIntent::Latency),
            Some(ReadIntent::Throughput),
            Some(ReadIntent::Bypass),
        ][selector % 5]
    }

    /// Executes `request` through `get`, `get_range`, or `get_opts`, retaining zero-copy
    /// `Bytes` directly inside [`ReadOutcome`] so caller pins stay live across verification.
    pub(super) async fn read(
        request: &ReadRequest,
        store: &T4Caching,
        selector: usize,
    ) -> PathReadResult {
        let path = StoreAdapter::path(request.file());
        match request.range() {
            ByteRange::Full => Self::collect_get_result(store.get(&path).await).await,
            ByteRange::Bounded(bounds) if selector.is_multiple_of(2) => {
                match store.get_range(&path, bounds.clone()).await {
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
                }
            }
            other => {
                let mut options = GetOptions {
                    range: StoreAdapter::get_range(other),
                    ..GetOptions::default()
                };
                if let Some(intent) = Self::intent(selector / 2) {
                    options.extensions.insert(intent);
                }
                Self::collect_get_result(store.get_opts(&path, options).await).await
            }
        }
    }
}
