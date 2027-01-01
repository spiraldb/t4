#![expect(
    clippy::unwrap_in_result,
    reason = "An unexpected result fails the scenario."
)]
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::future::poll_fn;
use std::ops::Range;
use std::pin::Pin;
use std::sync::PoisonError;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;
use futures_util::stream::StreamExt;
use futures_util::stream::TryStreamExt;
use futures_util::stream::{self};
use object_store::Attribute;
use object_store::Attributes;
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

use super::*;
use crate::cache::test_waker::HostileExecutor;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::mpsc;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

mod hostile_executor;
mod proxy_faults;
mod workload;

use proxy_faults::RequestFault;
use workload::ChaosWorkload;

/// Deterministic SplitMix64 generator with zero entropy so every failure replays identically.
struct ChaosRng {
    state: AtomicU64,
}

impl ChaosRng {
    fn new(seed: u64) -> Self {
        Self {
            state: AtomicU64::new(seed ^ 0x9E37_79B9_7F4A_7C15),
        }
    }

    fn next_u64(&self) -> u64 {
        let mut z = self
            .state
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
            .wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&self, upper: usize) -> usize {
        debug_assert!(upper > 0);
        (self.next_u64() as usize) % upper
    }

    fn chance(&self, numerator: u32, denominator: u32) -> bool {
        debug_assert!(denominator > 0);
        (self.next_u64() % u64::from(denominator)) < u64::from(numerator)
    }
}

/// Multi-poll async yielder that creates real `Poll::Pending` suspension points for
/// `HostileExecutor::cancel_after_polls` and Shuttle schedule interleavings.
struct ChaosYield;

impl ChaosYield {
    async fn polls(mut remaining: usize) {
        poll_fn(|cx| {
            if remaining == 0 {
                Poll::Ready(())
            } else {
                remaining -= 1;
                cx.waker().wake_by_ref();
                thread::yield_now();
                Poll::Pending
            }
        })
        .await;
    }
}

/// Precomputed self-identifying payloads across paths and version indices.
///
/// Every 8-byte word at `offset = 8 * word_idx` encodes `(path_idx, version_index, word_idx)` so any
/// slice of >= 16 bytes identifies its exact `(path_idx, version_index)` in O(1) and checks the full
/// byte range against torn or mixed-version reads.
struct VersionCatalog {
    paths: Vec<Path>,
    versions: Vec<Vec<Bytes>>,
}

impl VersionCatalog {
    const NUM_PATHS: usize = 4;
    const MAX_VERSIONS: usize = 40;
    const SIZES: [usize; 4] = [8 * 1024, 20 * 1024, (MIB as usize) + 4096, 12 * 1024];

    fn build() -> Arc<Self> {
        let paths = (0..Self::NUM_PATHS)
            .map(|idx| Path::from(format!("chaos/file-{idx}.bin")))
            .collect();
        Self::build_with_paths(paths)
    }

    fn build_with_paths(paths: Vec<Path>) -> Arc<Self> {
        let mut versions = Vec::with_capacity(paths.len());
        for path_idx in 0..paths.len() {
            let mut per_path = Vec::with_capacity(Self::MAX_VERSIONS + 1);
            per_path.push(Bytes::new());
            for version_index in 1..=Self::MAX_VERSIONS {
                let len = Self::SIZES[(path_idx + version_index) % Self::SIZES.len()];
                per_path.push(Self::encode_payload(path_idx, version_index as u16, len));
            }
            versions.push(per_path);
        }
        Arc::new(Self { paths, versions })
    }

    fn encode_payload(path_idx: usize, version_index: u16, len: usize) -> Bytes {
        debug_assert_eq!(len % 8, 0);
        let mut buf = Vec::with_capacity(len);
        let version_bytes = version_index.to_le_bytes();
        for word_idx in 0..(len / 8) {
            let word = word_idx as u32;
            let w = word.to_le_bytes();
            let check_lo = (path_idx as u8)
                .wrapping_mul(37)
                .wrapping_add(version_bytes[0])
                ^ w[0];
            let check_hi = version_bytes[1].wrapping_mul(53).wrapping_add(w[1]) ^ w[2];
            buf.extend_from_slice(&[
                path_idx as u8,
                version_bytes[0],
                version_bytes[1],
                w[0],
                w[1],
                w[2],
                check_lo,
                check_hi,
            ]);
        }
        Bytes::from(buf)
    }

    fn path(&self, path_idx: usize) -> &Path {
        &self.paths[path_idx]
    }

    fn path_index(&self, location: &Path) -> Option<usize> {
        self.paths
            .iter()
            .position(|candidate| candidate == location)
    }

    fn payload(&self, path_idx: usize, version_index: usize) -> &Bytes {
        &self.versions[path_idx][version_index]
    }

    fn decode_payload_id(&self, path_idx: usize, range_start: u64, slice: &[u8]) -> PayloadId {
        assert!(
            slice.len() >= 16,
            "chaos read slices are >= 16 bytes so an aligned 8-byte word is always covered"
        );
        let align_pad = ((8 - (range_start % 8)) % 8) as usize;
        let word = &slice[align_pad..align_pad + 8];
        let decoded_path = usize::from(word[0]);
        let decoded_version = usize::from(u16::from_le_bytes([word[1], word[2]]));
        assert!(
            decoded_path < self.paths.len(),
            "invalid source path for {path_idx}"
        );
        assert!(
            (1..=Self::MAX_VERSIONS).contains(&decoded_version),
            "corrupted catalog version tag {decoded_version} at offset {range_start} for path {path_idx}"
        );
        // Copies preserve the source word. The destination history must include this payload.
        PayloadId {
            path_idx: decoded_path,
            version: decoded_version,
        }
    }

    fn verify_slice(
        &self,
        path_idx: usize,
        requested_range: Option<Range<u64>>,
        actual: &[u8],
    ) -> PayloadId {
        let range_start = requested_range.as_ref().map_or(0, |r| r.start);
        let payload_id = self.decode_payload_id(path_idx, range_start, actual);
        let expected_full = self.payload(payload_id.path_idx, payload_id.version);
        let start = usize::try_from(range_start).expect("offset fits usize");
        let expected_end = match requested_range {
            Some(req) => usize::try_from(req.end)
                .expect("end fits usize")
                .min(expected_full.len()),
            None => expected_full.len(),
        };
        let expected_len = expected_end.saturating_sub(start);
        assert_eq!(
            actual.len(),
            expected_len,
            "truncated or oversized slice on path {path_idx} payload_id {payload_id:?}: got {} bytes, expected {expected_len}",
            actual.len()
        );
        let end = start + actual.len();
        assert_eq!(
            actual,
            &expected_full[start..end],
            "torn or corrupted bytes in {start}..{end} for path {path_idx} payload_id {payload_id:?}"
        );
        payload_id
    }

    fn verify_ranges(&self, path_idx: usize, ranges: &[Range<u64>], slices: &[Bytes]) -> PayloadId {
        assert_eq!(ranges.len(), slices.len());
        let mut common_payload = None;
        for (req, slice) in ranges.iter().zip(slices) {
            let payload_id = self.verify_slice(path_idx, Some(req.clone()), slice);
            if let Some(first_payload) = common_payload {
                assert_eq!(
                    payload_id, first_payload,
                    "get_ranges mixed catalog versions {first_payload:?} and {payload_id:?} on path {path_idx}"
                );
            } else {
                common_payload = Some(payload_id);
            }
        }
        common_payload.expect("non-empty ranges")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MutationOrigin {
    LocalCache,
    ExternalBehind,
    Rollback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PayloadId {
    path_idx: usize,
    version: usize,
}

#[derive(Clone, Debug)]
struct VersionRecord {
    payload: PayloadId,
    meta: ObjectMeta,
    attributes: Attributes,
}

impl PayloadId {
    fn bytes(self, catalog: &VersionCatalog) -> Bytes {
        catalog.payload(self.path_idx, self.version).clone()
    }
}

impl VersionRecord {
    fn bytes(&self, catalog: &VersionCatalog) -> Bytes {
        self.payload.bytes(catalog)
    }

    fn into_object(self, catalog: &VersionCatalog) -> (ObjectMeta, Bytes) {
        let bytes = self.bytes(catalog);
        (self.meta, bytes)
    }
}

#[derive(Default)]
struct PathHistory {
    latest_seq: u64,
    local_mutations: HashMap<thread::ThreadId, u64>,
    active_steps: usize,
    step_entries: u64,
    contended: bool,
    last_get_seq: Option<u64>,
    current_seq: Option<u64>,
    last_origin: Option<MutationOrigin>,
    next_version_index: usize,
    by_seq: BTreeMap<u64, VersionRecord>,
    retired_below_byte_seq: u64,
    retired_below_meta_seq: [u64; LinearizabilityOracle::MAX_ACTORS],
}

impl PathHistory {
    fn record_mutation(&mut self, origin: MutationOrigin) -> u64 {
        self.latest_seq += 1;
        self.last_origin = Some(origin);
        if origin == MutationOrigin::LocalCache {
            // Each worker polls its own requests. A multipart/PUT pair completes
            // together, so the later commit sets the floor for both.
            self.local_mutations
                .insert(thread::current().id(), self.latest_seq);
        }
        self.latest_seq
    }
}

/// Per-path monotonicity, retirement, and byte-integrity oracle shared across concurrent actors.
struct LinearizabilityOracle {
    catalog: Arc<VersionCatalog>,
    paths: Vec<Mutex<PathHistory>>,
}

impl LinearizabilityOracle {
    const MAX_ACTORS: usize = 2;

    fn new(catalog: Arc<VersionCatalog>) -> Arc<Self> {
        let paths = (0..catalog.paths.len())
            .map(|_| Mutex::new(PathHistory::default()))
            .collect();
        Arc::new(Self { catalog, paths })
    }

    fn catalog(&self) -> &Arc<VersionCatalog> {
        &self.catalog
    }

    fn lock_path(&self, path_idx: usize) -> MutexGuard<'_, PathHistory> {
        self.paths[path_idx]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn allocate_next_payload(&self, path_idx: usize) -> (usize, Bytes) {
        let mut hist = self.lock_path(path_idx);
        hist.next_version_index = (hist.next_version_index % VersionCatalog::MAX_VERSIONS) + 1;
        let version_index = hist.next_version_index;
        drop(hist);
        let bytes = self.catalog().payload(path_idx, version_index).clone();
        (version_index, bytes)
    }

    fn highest_seq(&self, path_idx: usize) -> u64 {
        self.lock_path(path_idx).latest_seq
    }

    fn floors(&self, actor_id: usize, path_idx: usize) -> (u64, u64) {
        let hist = self.lock_path(path_idx);
        (
            hist.retired_below_byte_seq,
            hist.retired_below_meta_seq[actor_id],
        )
    }

    // An unpinned range must respect this actor's metadata invalidations too.
    fn unpinned_floor(&self, actor: usize, idx: usize) -> u64 {
        let (bytes, meta) = self.floors(actor, idx);
        bytes.max(meta)
    }

    fn note_invalidation(&self, actor: usize, idx: usize, before: u64) {
        // Another worker on this instance can advance the floor during the call.
        let mut hist = self.lock_path(idx);
        hist.retired_below_meta_seq[actor] = hist.retired_below_meta_seq[actor].max(before);
    }

    fn note_completed_local_mutation(&self, actor_id: usize, path_idx: usize) {
        let mut hist = self.lock_path(path_idx);
        let retired_floor = hist
            .local_mutations
            .remove(&thread::current().id())
            .expect("the worker must commit its mutation before completion");
        hist.retired_below_byte_seq = hist.retired_below_byte_seq.max(retired_floor);
        hist.retired_below_meta_seq[actor_id] =
            hist.retired_below_meta_seq[actor_id].max(retired_floor);
    }

    fn note_missing_source(&self, actor: usize, idx: usize, before: u64) {
        let mut hist = self.lock_path(idx);
        // A gap in the version history denotes a delete. Use the first possible
        // one because another delete can race the response.
        let deleted = (before..=hist.latest_seq)
            .find(|seq| !hist.by_seq.contains_key(seq))
            .expect("copy returned NotFound for a source that always existed");
        hist.retired_below_meta_seq[actor] = hist.retired_below_meta_seq[actor].max(deleted);
        hist.retired_below_byte_seq = hist.retired_below_byte_seq.max(deleted);
    }

    fn note_precondition(&self, actor: usize, idx: usize, options: &GetOptions) {
        if options
            .extensions
            .get::<OriginConditionRejected>()
            .is_some_and(OriginConditionRejected::rejected)
        {
            self.note_condition(actor, idx, options);
        }
    }

    fn note_condition(&self, actor: usize, idx: usize, options: &GetOptions) {
        let mut hist = self.lock_path(idx);
        // A 304 proves only an upper bound on time. Keep every compatible
        // verified revision, including earlier versions with the same ETag.
        let floor = hist.retired_below_meta_seq[actor];
        if let Some((&seq, _)) = hist
            .by_seq
            .range(floor..)
            .find(|(_, record)| options.check_preconditions(&record.meta).is_err())
        {
            hist.retired_below_meta_seq[actor] = seq;
        }
    }

    fn current(&self, idx: usize) -> Option<VersionRecord> {
        let hist = self.lock_path(idx);
        hist.current_seq.map(|seq| hist.by_seq[&seq].clone())
    }

    fn apply_revision_to_listing(&self, meta: &mut ObjectMeta) {
        if let Some(idx) = self.catalog().path_index(&meta.location) {
            *meta = self.current(idx).unwrap().meta;
        }
    }

    fn record_store_put(&self, path_idx: usize, mut record: VersionRecord, origin: MutationOrigin) {
        let mut hist = self.lock_path(path_idx);
        let seq = hist.record_mutation(origin);
        if origin != MutationOrigin::Rollback {
            record.meta.last_modified = (std::time::UNIX_EPOCH + Duration::from_secs(seq)).into();
            record.meta.version = Some(seq.to_string());
        }
        hist.current_seq = Some(seq);
        hist.by_seq.insert(seq, record);
    }

    fn record_store_delete(&self, path_idx: usize, origin: MutationOrigin) {
        let mut hist = self.lock_path(path_idx);
        hist.record_mutation(origin);
        hist.current_seq = None;
    }

    fn pick_known_meta(&self, path_idx: usize, pick_latest: bool) -> ObjectMeta {
        let hist = self.lock_path(path_idx);
        let (_, record) = if pick_latest {
            hist.by_seq.last_key_value()
        } else {
            hist.by_seq.first_key_value()
        }
        .expect("each path starts with a known version");
        record.meta.clone()
    }

    fn verify_read_bytes(
        &self,
        path_idx: usize,
        requested_range: Option<Range<u64>>,
        expected_etag: Option<&str>,
        bytes: &[u8],
        floor_byte_seq: u64,
        context: &str,
    ) {
        let payload_id = self
            .catalog()
            .verify_slice(path_idx, requested_range, bytes);
        self.verify_payload(path_idx, payload_id, expected_etag, floor_byte_seq, context);
    }

    fn verify_payload(
        &self,
        idx: usize,
        version: PayloadId,
        tag: Option<&str>,
        floor: u64,
        context: &str,
    ) {
        assert!(
            self.lock_path(idx)
                .by_seq
                .range(floor..)
                .any(|(_, record)| {
                    record.payload == version
                        && tag.is_none_or(|tag| record.meta.e_tag.as_deref() == Some(tag))
                }),
            "{context}: no matching payload {version:?} for {tag:?} on path {idx} at or after {floor}"
        );
    }

    fn verify_read_ranges(
        &self,
        path_idx: usize,
        ranges: &[Range<u64>],
        slices: &[Bytes],
        floor_byte_seq: u64,
        context: &str,
    ) {
        let payload_id = self.catalog().verify_ranges(path_idx, ranges, slices);
        self.verify_payload(path_idx, payload_id, None, floor_byte_seq, context);
    }

    fn verify_meta(&self, idx: usize, meta: &ObjectMeta, floor: u64, context: &str) -> Attributes {
        self.lock_path(idx)
            .by_seq
            .range(floor..)
            .rev()
            .find(|(_, record)| &record.meta == meta)
            .unwrap_or_else(|| {
                panic!("{context}: stale or unknown {meta:?} on path {idx} with floor {floor}")
            })
            .1
            .attributes
            .clone()
    }

    fn enter_step(&self, idx: usize) {
        let mut history = self.lock_path(idx);
        history.contended = history.active_steps != 0;
        history.active_steps += 1;
        history.step_entries += 1;
    }

    fn leave_step(&self, idx: usize) {
        let mut hist = self.lock_path(idx);
        hist.active_steps -= 1;
        // A delete stream can stop after the store commits but before it returns.
        hist.local_mutations.remove(&thread::current().id());
    }

    fn note_store_get(&self, idx: usize) {
        let mut history = self.lock_path(idx);
        history.last_get_seq = history.current_seq;
    }

    fn observed_uncontended_get(&self, idx: usize, seq: u64) -> bool {
        let history = self.lock_path(idx);
        !history.contended && history.last_get_seq == Some(seq)
    }

    fn uncontended_token(&self, idx: usize) -> Option<u64> {
        let history = self.lock_path(idx);
        (history.active_steps == 1).then_some(history.step_entries)
    }

    fn remained_uncontended(&self, idx: usize, token: u64) -> bool {
        let history = self.lock_path(idx);
        history.active_steps == 1 && history.step_entries == token
    }

    fn verify_answer(&self, idx: usize, answer: &GetResult, floor: u64, allow_empty: bool) {
        // An If-Match hit on a warm block can return a caller's LIST hint.
        // The hint must exist in history, and its bytes must survive the floor.
        if allow_empty && answer.attributes.is_empty() {
            let hist = self.lock_path(idx);
            let meta = &answer.meta;
            assert!(
                hist.by_seq
                    .values()
                    .rev()
                    .any(|record| &record.meta == meta)
                    && hist.by_seq.range(floor..).rev().any(|(_, record)| {
                        record.meta.location == meta.location
                            && record.meta.e_tag == meta.e_tag
                            && record.meta.size == meta.size
                    }),
                "get_opts: stale or unknown {meta:?} on path {idx} with floor {floor}"
            );
            return;
        }
        let expected = self.verify_meta(idx, &answer.meta, floor, "get_opts");
        assert_eq!(
            answer.attributes, expected,
            "wrong attributes on path {idx}"
        );
    }

    fn current_expected(&self, path_idx: usize) -> (Option<Bytes>, bool) {
        let hist = self.lock_path(path_idx);
        let was_local = hist.last_origin == Some(MutationOrigin::LocalCache);
        let bytes = hist.current_seq.map(|seq| {
            let rec = hist.by_seq.get(&seq).expect("current seq recorded");
            rec.bytes(self.catalog())
        });
        (bytes, was_local)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RecordedRequest {
    Head(Path),
    Get(Path, Option<GetRange>),
    List,
    ListWithDelimiter,
    Put(Path),
    Delete(Path),
}

#[derive(Clone, Copy, Debug)]
enum MidStreamErrorKind {
    NotFound,
    Precondition,
    Generic,
}

impl MidStreamErrorKind {
    fn into_error(self, location: &Path) -> object_store::Error {
        match self {
            Self::NotFound => object_store::Error::NotFound {
                path: location.to_string(),
                source: "chaos mid-stream 404".into(),
            },
            Self::Precondition => object_store::Error::Precondition {
                path: location.to_string(),
                source: "chaos mid-stream 412".into(),
            },
            Self::Generic => object_store::Error::Generic {
                store: "chaos",
                source: "chaos mid-stream body reset".into(),
            },
        }
    }
}

#[derive(Clone)]
enum ProxyFault {
    MidStreamError {
        first_chunk_bytes: usize,
        kind: MidStreamErrorKind,
    },
    TruncatedBody {
        trim_bytes: usize,
    },
    OversizedBody {
        extra_bytes: usize,
    },
    /// Keep the requested headers but send bytes from offset zero.
    ShiftedBody(Bytes),
    EmptyChunks(usize),
    /// The proxy returns the wrong range and a body that matches that range.
    WrongRange(Range<u64>),
    /// Simulates an upstream proxy returning a mismatched ETag on a range GET while ignoring
    /// `If-Match`.
    MismatchedEtagResponse {
        bogus_etag: String,
    },
    /// Externally overwrites `target` with `replacement` when `trigger_range` is requested.
    ExternalOverwriteOnRange {
        target: Path,
        trigger_range: Range<u64>,
        replacement: Bytes,
    },
}

// A size mismatch can produce a local 412 even when the origin accepts If-Match.
#[derive(Clone, Default)]
struct OriginConditionRejected(Arc<AtomicBool>);

impl OriginConditionRejected {
    fn rejected(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

struct GetBarrier {
    entered_tx: Option<mpsc::Sender<()>>,
    release_rx: mpsc::Receiver<()>,
}

type StickyFaultRule = Arc<dyn Fn(&Path, &GetOptions) -> Option<ProxyFault> + Send + Sync>;

/// Deterministic fault- and delay-injecting `ObjectStore` wrapping `InMemory`.
struct ChaosObjectStore {
    inner: InMemory,
    backing_io: Arc<Mutex<()>>,
    oracle: Option<Arc<LinearizabilityOracle>>,
    rng: ChaosRng,
    chaos_enabled: AtomicBool,
    inject_chaos_stream_errors: AtomicBool,
    requests: Mutex<Vec<RecordedRequest>>,
    fault_queue: Mutex<VecDeque<ProxyFault>>,
    sticky_fault: Mutex<Option<StickyFaultRule>>,
    get_barriers: Mutex<VecDeque<GetBarrier>>,
}

impl fmt::Debug for ChaosObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChaosObjectStore")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for ChaosObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "chaos({})", self.inner)
    }
}

impl ChaosObjectStore {
    fn new(seed: u64) -> Arc<Self> {
        Arc::new(Self {
            inner: InMemory::new(),
            backing_io: Arc::new(Mutex::new(())),
            oracle: None,
            rng: ChaosRng::new(seed),
            chaos_enabled: AtomicBool::new(false),
            inject_chaos_stream_errors: AtomicBool::new(false),
            requests: Mutex::new(Vec::new()),
            fault_queue: Mutex::new(VecDeque::new()),
            sticky_fault: Mutex::new(None),
            get_barriers: Mutex::new(VecDeque::new()),
        })
    }

    fn with_oracle(seed: u64, oracle: Arc<LinearizabilityOracle>) -> Arc<Self> {
        Arc::new(Self {
            inner: InMemory::new(),
            backing_io: Arc::new(Mutex::new(())),
            oracle: Some(oracle),
            rng: ChaosRng::new(seed),
            chaos_enabled: AtomicBool::new(true),
            inject_chaos_stream_errors: AtomicBool::new(true),
            requests: Mutex::new(Vec::new()),
            fault_queue: Mutex::new(VecDeque::new()),
            sticky_fault: Mutex::new(None),
            get_barriers: Mutex::new(VecDeque::new()),
        })
    }

    fn lock_backing(&self) -> MutexGuard<'_, ()> {
        self.backing_io
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn set_chaos(&self, enabled: bool) {
        self.chaos_enabled.store(enabled, Ordering::Release);
        if !enabled {
            self.inject_chaos_stream_errors
                .store(false, Ordering::Release);
        }
    }

    fn take_requests(&self) -> Vec<RecordedRequest> {
        std::mem::take(&mut self.requests.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn push_fault(&self, fault: ProxyFault) {
        self.fault_queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(fault);
    }

    fn set_sticky_fault(
        &self,
        rule: impl Fn(&Path, &GetOptions) -> Option<ProxyFault> + Send + Sync + 'static,
    ) {
        *self
            .sticky_fault
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(rule));
    }

    fn clear_faults(&self) {
        self.fault_queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        *self
            .sticky_fault
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }

    fn gate_next_get(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        self.get_barriers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(GetBarrier {
                entered_tx: Some(entered_tx),
                release_rx,
            });
        (entered_rx, release_tx)
    }

    /// Mutates the backing `InMemory` store directly without notifying `T4Caching`.
    fn write_behind(&self, location: &Path, bytes: Bytes) -> PutResult {
        self.write_behind_opts(location, bytes, PutOptions::default())
    }

    fn write_behind_opts(&self, location: &Path, bytes: Bytes, opts: PutOptions) -> PutResult {
        self.apply_put_inner(location, bytes.into(), opts, MutationOrigin::ExternalBehind)
            .expect("InMemory put succeeds")
    }

    /// Deletes from the backing `InMemory` store directly without notifying `T4Caching`.
    fn delete_behind(&self, location: &Path) {
        drop(self.apply_delete_inner(location, MutationOrigin::ExternalBehind));
    }

    fn read_backing_direct(&self, location: &Path) -> Option<Bytes> {
        use futures_util::FutureExt;

        let _io = self.lock_backing();
        let res = self
            .inner
            .get_opts(location, GetOptions::default())
            .now_or_never()
            .expect("InMemory get_opts is immediate");
        match res {
            Ok(answer) => Some(
                answer
                    .bytes()
                    .now_or_never()
                    .expect("InMemory bytes is immediate")
                    .expect("InMemory payload succeeds"),
            ),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(other) => panic!("unexpected InMemory error: {other}"),
        }
    }

    fn head_backing_direct(&self, location: &Path) -> ObjectMeta {
        use futures_util::FutureExt;

        let _io = self.lock_backing();
        self.inner
            .get_opts(location, GetOptions::new().with_head(true))
            .now_or_never()
            .expect("InMemory head is immediate")
            .expect("InMemory object exists")
            .meta
    }

    // Only metadata changes between revisions with the same InMemory ETag.
    fn rollback(&self, idx: usize, original: VersionRecord) -> Option<u64> {
        let _io = self.lock_backing();
        let oracle = self.oracle.as_ref().unwrap();
        let current = oracle.current(idx)?;
        if current.meta.e_tag != original.meta.e_tag || current.meta == original.meta {
            return None;
        }
        assert_eq!(current.payload, original.payload);
        oracle.record_store_put(idx, original, MutationOrigin::Rollback);
        Some(oracle.highest_seq(idx))
    }

    fn change_encoding(&self, idx: usize) {
        let _io = self.lock_backing();
        let oracle = self.oracle.as_ref().unwrap();
        if let Some(mut record) = oracle.current(idx) {
            let gzip = Attributes::from_iter([(Attribute::ContentEncoding, "gzip")]);
            record.attributes = if record.attributes == gzip {
                Attributes::from_iter([(Attribute::ContentEncoding, "zstd")])
            } else {
                gzip
            };
            oracle.record_store_put(idx, record, MutationOrigin::ExternalBehind);
        }
    }

    fn apply_put_inner(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
        origin: MutationOrigin,
    ) -> object_store::Result<PutResult> {
        use futures_util::FutureExt;

        let sample: Vec<u8> = payload
            .iter()
            .flat_map(|chunk| chunk.iter().copied())
            .take(16)
            .collect();
        // Serialize backing `InMemory` mutation + `LinearizabilityOracle` sequence recording
        // against every concurrent `InMemory` read/list/delete so readers never observe an ETag
        // before its version record enters `oracle`.
        let _io = self.lock_backing();
        let put_res = self
            .inner
            .put_opts(location, payload, opts)
            .now_or_never()
            .expect("InMemory put_opts is immediate")?;
        if let Some(oracle) = &self.oracle
            && let Some(path_idx) = oracle.catalog().path_index(location)
        {
            let answer = self
                .inner
                .get_opts(location, GetOptions::new().with_head(true))
                .now_or_never()
                .expect("InMemory head is immediate")?;
            let payload_id = oracle.catalog().decode_payload_id(path_idx, 0, &sample);
            oracle.record_store_put(
                path_idx,
                VersionRecord {
                    payload: payload_id,
                    meta: answer.meta,
                    attributes: answer.attributes,
                },
                origin,
            );
        }
        Ok(put_res)
    }

    fn apply_delete_inner(
        &self,
        location: &Path,
        origin: MutationOrigin,
    ) -> object_store::Result<()> {
        use futures_util::FutureExt;

        let _io = self.lock_backing();
        let res = self
            .inner
            .delete(location)
            .now_or_never()
            .expect("InMemory delete is immediate");
        if let Some(oracle) = &self.oracle
            && let Some(path_idx) = oracle.catalog().path_index(location)
        {
            oracle.record_store_delete(path_idx, origin);
        }
        res
    }

    fn record_request(&self, req: RecordedRequest) {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(req);
    }

    fn next_fault(&self, location: &Path, options: &GetOptions) -> Option<ProxyFault> {
        if let Some(queued) = self
            .fault_queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
        {
            return Some(queued);
        }
        let sticky = self
            .sticky_fault
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        sticky.and_then(|rule| rule(location, options))
    }

    fn chunked_body_stream(
        &self,
        bytes: Bytes,
        chaos: bool,
    ) -> BoxStream<'static, object_store::Result<Bytes>> {
        if !chaos || bytes.len() <= 2048 {
            return stream::once(async move { Ok(bytes) }).boxed();
        }
        let split = (bytes.len() / 2).max(1024);
        let first = bytes.slice(..split);
        let second = bytes.slice(split..);
        let pause = self.rng.below(2);
        stream::iter([first, second])
            .enumerate()
            .then(move |(idx, piece)| async move {
                if idx == 1 && pause > 0 {
                    ChaosYield::polls(pause).await;
                }
                Ok(piece)
            })
            .boxed()
    }

    fn build_faulty_result(
        &self,
        location: &Path,
        answer: GetResult,
        body: Bytes,
        fault: ProxyFault,
    ) -> object_store::Result<GetResult> {
        let mut meta = answer.meta;
        let mut range = answer.range;
        let attributes = answer.attributes;
        let extensions = answer.extensions;

        let stream: BoxStream<'static, object_store::Result<Bytes>> = match fault {
            ProxyFault::MidStreamError {
                first_chunk_bytes,
                kind,
            } => {
                let cut = first_chunk_bytes.min(body.len());
                let first = body.slice(..cut);
                let err = kind.into_error(location);
                stream::iter([Ok(first), Err(err)])
                    .then(|item| async move {
                        ChaosYield::polls(1).await;
                        item
                    })
                    .boxed()
            }
            ProxyFault::TruncatedBody { trim_bytes } => {
                let kept = body.len().saturating_sub(trim_bytes.max(1));
                let truncated = body.slice(..kept);
                stream::once(async move { Ok(truncated) }).boxed()
            }
            ProxyFault::OversizedBody { extra_bytes } => {
                let split = body.len() / 2;
                let first = body.slice(..split);
                let mut tail = body[split..].to_vec();
                tail.resize(tail.len() + extra_bytes.max(1), 0xEE);
                stream::iter([Ok(first), Ok(Bytes::from(tail))]).boxed()
            }
            ProxyFault::ShiftedBody(full) => {
                assert!(range.start > 0);
                let split = body.len();
                let shifted = full.slice(..range.end as usize);
                stream::iter([Ok(shifted.slice(..split)), Ok(shifted.slice(split..))]).boxed()
            }
            ProxyFault::EmptyChunks(count) => {
                let empty = || std::iter::repeat_n(Bytes::new(), count);
                let split = body.len() / 2;
                stream::iter(
                    empty()
                        .chain([body.slice(..split)])
                        .chain(empty())
                        .chain([body.slice(split..)])
                        .map(Ok),
                )
                .boxed()
            }
            ProxyFault::WrongRange(wrong) => {
                let full = self
                    .read_backing_direct(location)
                    .unwrap_or_else(|| body.clone());
                range = wrong;
                let bytes = full.slice(range.start as usize..range.end as usize);
                stream::once(async move { Ok(bytes) }).boxed()
            }
            ProxyFault::MismatchedEtagResponse { bogus_etag } => {
                meta.e_tag = Some(bogus_etag);
                stream::once(async move { Ok(body) }).boxed()
            }
            ProxyFault::ExternalOverwriteOnRange { .. } => {
                unreachable!("handled before inner get_opts")
            }
        };

        Ok(GetResult {
            payload: GetResultPayload::Stream(stream),
            meta,
            range,
            attributes,
            extensions,
        })
    }
}

#[async_trait]
impl ObjectStore for ChaosObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let chaos = self.chaos_enabled.load(Ordering::Acquire);
        if chaos {
            ChaosYield::polls(self.rng.below(2)).await;
        }
        self.record_request(RecordedRequest::Put(location.clone()));
        let res = self.apply_put_inner(location, payload, opts, MutationOrigin::LocalCache);
        if chaos {
            ChaosYield::polls(self.rng.below(2)).await;
        }
        res
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let head = options.head;
        self.record_request(if head {
            RecordedRequest::Head(location.clone())
        } else {
            RecordedRequest::Get(location.clone(), options.range.clone())
        });

        let chaos = self.chaos_enabled.load(Ordering::Acquire);
        if chaos {
            // Yield on request entry so concurrent local puts/deletes and external
            // write_behind/delete_behind interleave after KnownBeforeSnapshot capture.
            ChaosYield::polls(self.rng.below(3)).await;
        }

        if !head {
            let barrier = self
                .get_barriers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front();
            if let Some(mut barrier) = barrier {
                if let Some(tx) = barrier.entered_tx.take() {
                    let _ = tx.send(());
                }
                let _ = barrier.release_rx.recv();
            }
        }

        let request = options.extensions.get::<Arc<RequestFault>>().cloned();
        let mut fault = if head || request.is_some() {
            None
        } else {
            self.next_fault(location, &options)
        };
        if let Some(ProxyFault::ExternalOverwriteOnRange {
            target,
            trigger_range,
            replacement,
        }) = &fault
        {
            if options.range == Some(GetRange::Bounded(trigger_range.clone())) {
                self.write_behind(target, replacement.clone());
                fault = None;
            } else {
                // Re-queue until the target sub-range arrives.
                self.push_fault(fault.take().expect("fault matched"));
            }
        }

        let answer = {
            use futures_util::FutureExt;

            let _io = self.lock_backing();
            // InMemory owns the bytes and ETag. The workload supplies a logical clock
            // and metadata revisions that do not change either of them.
            let mut options = options;
            let revision = self.oracle.as_ref().and_then(|oracle| {
                let idx = oracle.catalog().path_index(location)?;
                Some((oracle, idx, oracle.current(idx)?))
            });
            if let Some((_, _, record)) = &revision {
                options
                    .check_preconditions(&record.meta)
                    .inspect_err(|error| {
                        if matches!(error, object_store::Error::Precondition { .. })
                            && let Some(marker) =
                                options.extensions.get::<OriginConditionRejected>()
                        {
                            marker.0.store(true, Ordering::Relaxed);
                        }
                    })?;
                options.if_modified_since = None;
                options.if_unmodified_since = None;
            }
            let mut answer = self
                .inner
                .get_opts(location, options)
                .now_or_never()
                .expect("InMemory get_opts is immediate")?;
            if let Some((oracle, idx, record)) = revision {
                if !head {
                    oracle.note_store_get(idx);
                }
                answer.meta = record.meta;
                answer.attributes = record.attributes;
            }
            answer
        };

        if chaos {
            // Yield after capturing headers from `inner` and before returning them to `T4Caching`
            // so HEAD/GET answers arrive delayed and reordered against newer writes.
            ChaosYield::polls(self.rng.below(3)).await;
        }

        if head {
            return Ok(answer);
        }

        let meta = answer.meta.clone();
        let range = answer.range.clone();
        let attributes = answer.attributes.clone();
        let extensions = answer.extensions.clone();
        let body = answer.bytes().await?;

        // Only a successful origin GET consumes this request's fault. A warm hit,
        // a competing worker and a rejected precondition cannot consume it.
        let fault = if let Some(request) = request {
            request.inject()
        } else {
            fault.or_else(|| {
                (chaos
                    && self.inject_chaos_stream_errors.load(Ordering::Acquire)
                    && body.len() >= 1024
                    && self.rng.chance(1, 14))
                .then(|| ProxyFault::MidStreamError {
                    first_chunk_bytes: 512,
                    kind: MidStreamErrorKind::Generic,
                })
            })
        };

        if let Some(fault) = fault {
            let rebuilt = GetResult {
                payload: GetResultPayload::Stream(stream::empty().boxed()),
                meta,
                range,
                attributes,
                extensions,
            };
            return self.build_faulty_result(location, rebuilt, body, fault);
        }

        let stream = self.chunked_body_stream(body, chaos);
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let chaos = self.chaos_enabled.load(Ordering::Acquire);
        let pre_polls = if chaos { self.rng.below(2) } else { 0 };
        let post_polls = if chaos { self.rng.below(2) } else { 0 };
        let this_inner = self.inner.clone();
        let backing_io = Arc::clone(&self.backing_io);
        let oracle = self.oracle.clone();
        // Record via stream wrapper while keeping per-path oracle update synchronized.
        locations
            .then(move |loc| {
                let this_inner = this_inner.clone();
                let backing_io = Arc::clone(&backing_io);
                let oracle = oracle.clone();
                async move {
                    let path = loc?;
                    if pre_polls > 0 {
                        ChaosYield::polls(pre_polls).await;
                    }
                    let res = {
                        use futures_util::FutureExt;

                        let _io = backing_io.lock().unwrap_or_else(PoisonError::into_inner);
                        let res = this_inner
                            .delete(&path)
                            .now_or_never()
                            .expect("InMemory delete is immediate");
                        if let Some(oracle) = &oracle
                            && let Some(path_idx) = oracle.catalog().path_index(&path)
                        {
                            oracle.record_store_delete(path_idx, MutationOrigin::LocalCache);
                        }
                        res
                    };
                    if post_polls > 0 {
                        ChaosYield::polls(post_polls).await;
                    }
                    res.map(|()| path)
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.record_request(RecordedRequest::List);
        let chaos = self.chaos_enabled.load(Ordering::Acquire);
        let entry_polls = if chaos { self.rng.below(3) } else { 0 };
        let item_polls = if chaos { self.rng.below(2) } else { 0 };
        let prefix_owned = prefix.cloned();
        let inner = self.inner.clone();
        let backing_io = Arc::clone(&self.backing_io);
        let oracle = self.oracle.clone();
        stream::once(async move {
            if entry_polls > 0 {
                ChaosYield::polls(entry_polls).await;
            }
            let items: Vec<object_store::Result<ObjectMeta>> = {
                use futures_util::FutureExt;

                let _io = backing_io.lock().unwrap_or_else(PoisonError::into_inner);
                inner
                    .list(prefix_owned.as_ref())
                    .map_ok(|mut meta| {
                        if let Some(oracle) = &oracle {
                            oracle.apply_revision_to_listing(&mut meta);
                        }
                        meta
                    })
                    .collect::<Vec<_>>()
                    .now_or_never()
                    .expect("InMemory list is immediate")
            };
            stream::iter(items).then(move |item| async move {
                if item_polls > 0 {
                    ChaosYield::polls(item_polls).await;
                }
                item
            })
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.record_request(RecordedRequest::ListWithDelimiter);
        let chaos = self.chaos_enabled.load(Ordering::Acquire);
        if chaos {
            ChaosYield::polls(self.rng.below(3)).await;
        }
        let listed = {
            use futures_util::FutureExt;

            let _io = self.lock_backing();
            let mut listed = self
                .inner
                .list_with_delimiter(prefix)
                .now_or_never()
                .expect("InMemory list_with_delimiter is immediate")?;
            if let Some(oracle) = &self.oracle {
                for meta in &mut listed.objects {
                    oracle.apply_revision_to_listing(meta);
                }
            }
            listed
        };
        if chaos {
            ChaosYield::polls(self.rng.below(3)).await;
        }
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let chaos = self.chaos_enabled.load(Ordering::Acquire);
        if chaos {
            ChaosYield::polls(self.rng.below(2)).await;
        }
        let res = {
            use futures_util::FutureExt;

            let _io = self.lock_backing();
            self.inner
                .copy_opts(from, to, options)
                .now_or_never()
                .expect("InMemory copy_opts is immediate")?;
            if let Some(oracle) = &self.oracle {
                let mut record = oracle
                    .current(oracle.catalog().path_index(from).unwrap())
                    .unwrap();
                record.meta = self.inner.head(to).now_or_never().unwrap()?;
                oracle.record_store_put(
                    oracle.catalog().path_index(to).unwrap(),
                    record,
                    MutationOrigin::LocalCache,
                );
            }
            Ok(())
        };
        if chaos {
            ChaosYield::polls(self.rng.below(2)).await;
        }
        res
    }
}

/// Drains background disk writes and any cancelled-read I/O holds still completing on `IoWorker`,
/// then validates `ObjectCache::check_at_rest` whenever compiled with `shuttle` or `__fuzz`.
struct AtRestCheck;

impl AtRestCheck {
    fn verify(store: &T4Caching) {
        let cache_store = store.cache_store();
        let owned = cache_store
            .local_cache()
            .expect("active store owns the cache");
        #[cfg(not(any(feature = "shuttle", feature = "__fuzz")))]
        owned.wait_for_disk_writes();
        #[cfg(feature = "shuttle")]
        owned
            .yield_until_at_rest(1_000)
            .unwrap_or_else(|error| panic!("cache did not quiesce for check_at_rest: {error}"));
        #[cfg(all(not(feature = "shuttle"), feature = "__fuzz"))]
        owned
            .wait_until_at_rest(Duration::from_secs(5))
            .unwrap_or_else(|error| panic!("cache did not quiesce for check_at_rest: {error}"));
    }
}

#[test]
fn a_wrong_size_hint_retries_without_raising_the_meta_floor() {
    TestSchedule::once(|| {
        let catalog = VersionCatalog::build_with_paths(vec![Path::from("key")]);
        let oracle = LinearizabilityOracle::new(Arc::clone(&catalog));
        let chaos = ChaosObjectStore::with_oracle(0, Arc::clone(&oracle));
        chaos.set_chaos(false);
        let store = T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
            .with_memory_capacity(2 * MIB)
            .build()
            .unwrap();
        let path = catalog.path(0);
        chaos.write_behind(path, catalog.payload(0, 1).clone());
        block_on(store.invalidate(path));
        oracle.note_invalidation(0, 0, oracle.highest_seq(0));
        let mut hint = oracle.current(0).unwrap().meta;
        hint.size -= 1;
        let mut opts = GetOptions::new()
            .with_if_match(hint.e_tag.clone())
            .with_range(Some(0..1024));
        store.open_listed(hint);
        opts.extensions.insert(OriginConditionRejected::default());
        let (entered, release) = chaos.gate_next_get();
        let reader = store.clone();
        let request = opts.clone();
        let key = path.clone();
        let read = thread::spawn(move || block_on(reader.get_opts(&key, request)));
        entered.recv().unwrap();
        let verified = block_on(store.head(path)).unwrap();
        release.send(()).unwrap();
        let answer = read.join().unwrap().unwrap();
        assert_eq!(answer.meta, verified);
        assert_eq!(answer.range, 0..1024);
        assert_eq!(
            block_on(answer.bytes()).unwrap(),
            catalog.payload(0, 1).slice(..1024)
        );
        chaos.write_behind(path, catalog.payload(0, 2).clone());
        oracle.note_precondition(0, 0, &opts);
        assert_eq!(oracle.floors(0, 0).1, 1);
        let head = block_on(store.head(path)).unwrap();
        assert_eq!(head, verified);
        oracle.verify_meta(0, &head, oracle.floors(0, 0).1, "HEAD");

        // The same condition now fails at the origin.
        opts.head = true;
        opts.range = None;
        assert!(matches!(
            block_on(store.get_opts(path, opts.clone())),
            Err(object_store::Error::Precondition { .. })
        ));
        oracle.note_precondition(0, 0, &opts);
        assert_eq!(oracle.floors(0, 0).1, 2);
    });
}

#[test]
fn listed_if_match_can_reuse_bytes_after_an_encoding_change_and_invalidation() {
    TestSchedule::once(|| {
        let catalog = VersionCatalog::build_with_paths(vec![Path::from("key")]);
        let oracle = LinearizabilityOracle::new(Arc::clone(&catalog));
        let chaos = ChaosObjectStore::with_oracle(0, Arc::clone(&oracle));
        chaos.set_chaos(false);
        let store = T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
            .with_memory_capacity(2 * MIB)
            .with_max_tracked_paths(1)
            .build()
            .unwrap();
        let path = catalog.path(0);
        let bytes = catalog.payload(0, 1);
        chaos.write_behind(path, bytes.clone());
        let hint = oracle.current(0).unwrap().meta;
        chaos.change_encoding(0);
        let before = oracle.highest_seq(0);
        block_on(store.invalidate(path));
        oracle.note_invalidation(0, 0, before);
        let (_, floor) = oracle.floors(0, 0);
        assert_eq!(floor, 2);

        let warm = store.open_listed(oracle.current(0).unwrap().meta);
        let range = 0..1024;
        block_on(warm.read(range.clone(), None)).unwrap();
        // Evict the verified metadata while the block stays warm.
        let mut other = hint.clone();
        other.location = Path::from("other");
        store.open_listed(other);
        let listed = store.open_listed(hint.clone());
        assert!(listed.try_read_memory(range.clone()).is_some());
        let opts = GetOptions::new()
            .with_if_match(hint.e_tag.clone())
            .with_range(Some(range));
        let answer = block_on(store.get_opts(path, opts)).unwrap();
        assert_eq!(answer.meta, hint);
        assert!(answer.attributes.is_empty());
        oracle.verify_answer(0, &answer, floor, true);
        assert_eq!(block_on(answer.bytes()).unwrap(), bytes.slice(..1024));
    });
}

#[test]
fn mutation_floors_follow_commit_order_when_responses_race() {
    let catalog = VersionCatalog::build_with_paths(vec![Path::from("key")]);
    TestSchedule::check(move || {
        let oracle = LinearizabilityOracle::new(Arc::clone(&catalog));
        let store = ChaosObjectStore::with_oracle(0, Arc::clone(&oracle));
        store.set_chaos(false);
        let path = catalog.path(0);
        store.write_behind(path, catalog.payload(0, 1).clone());
        block_on(store.put(path, catalog.payload(0, 2).clone().into())).unwrap();

        let before = oracle.highest_seq(0);
        // Both workers report completion after the external overwrite.
        // The order of their reports must not affect either floor.
        let (overwritten, ready) = mpsc::channel();
        let peer = Arc::clone(&oracle);
        let worker = thread::spawn(move || {
            let path = peer.catalog().path(0);
            block_on(store.delete(path)).unwrap();
            store.write_behind(path, peer.catalog().payload(0, 3).clone());
            overwritten.send(()).unwrap();
            peer.note_completed_local_mutation(1, 0);
        });

        ready.recv().unwrap();
        // An invalidation on the peer can finish on either side of its delete response.
        oracle.note_invalidation(1, 0, before);
        oracle.note_completed_local_mutation(0, 0);
        worker.join().unwrap();
        assert_eq!(oracle.floors(0, 0), (3, 2));
        assert_eq!(oracle.floors(1, 0), (3, 3));

        oracle.note_invalidation(0, 0, oracle.highest_seq(0));
        assert_eq!(oracle.floors(0, 0), (3, 4));
        assert_eq!(oracle.floors(1, 0), (3, 3));
    });
}

#[test]
fn chaos_multi_actor_linearizability_in_process() {
    ChaosWorkload::run_scenarios(ChaosWorkload::run_in_process_scenario);
}

#[test]
fn chaos_multi_actor_linearizability_shared_takeover() {
    ChaosWorkload::run_scenarios(ChaosWorkload::run_shared_takeover_scenario);
}
