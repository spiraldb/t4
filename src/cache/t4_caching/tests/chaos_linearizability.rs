use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::{Future, poll_fn};
use std::ops::Range;
use std::pin::Pin;
use std::sync::PoisonError;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload,
    ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions,
    PutOptions, PutPayload, PutResult,
};

use super::*;
use crate::cache::test_waker::HostileExecutor;
use crate::io::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use crate::io::sync::{Arc, Mutex, MutexGuard, mpsc, thread};
use crate::io::test_schedule::TestSchedule;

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
        let mut versions = Vec::with_capacity(Self::NUM_PATHS);
        for path_idx in 0..Self::NUM_PATHS {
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
            decoded_path < Self::NUM_PATHS,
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

#[derive(Default)]
struct PathHistory {
    latest_seq: u64,
    active_steps: usize,
    contended: bool,
    last_get_seq: Option<u64>,
    current_seq: Option<u64>,
    last_origin: Option<MutationOrigin>,
    next_version_index: usize,
    by_seq: BTreeMap<u64, VersionRecord>,
    retired_below_byte_seq: u64,
    retired_below_meta_seq: [u64; LinearizabilityOracle::MAX_ACTORS],
}

/// Per-path monotonicity, retirement, and byte-integrity oracle shared across concurrent actors.
struct LinearizabilityOracle {
    catalog: Arc<VersionCatalog>,
    paths: Vec<Mutex<PathHistory>>,
}

impl LinearizabilityOracle {
    const MAX_ACTORS: usize = 2;

    fn new(catalog: Arc<VersionCatalog>) -> Arc<Self> {
        let paths = (0..VersionCatalog::NUM_PATHS)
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

    fn note_completed_local_mutation(&self, actor_id: usize, path_idx: usize, seq_before: u64) {
        let retired_floor = seq_before + 1;
        let mut hist = self.lock_path(path_idx);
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
        hist.latest_seq += 1;
        let seq = hist.latest_seq;
        if origin != MutationOrigin::Rollback {
            record.meta.last_modified = (std::time::UNIX_EPOCH + Duration::from_secs(seq)).into();
            record.meta.version = Some(seq.to_string());
        }
        hist.current_seq = Some(seq);
        hist.last_origin = Some(origin);
        hist.by_seq.insert(seq, record);
    }

    fn record_store_delete(&self, path_idx: usize, origin: MutationOrigin) {
        let mut hist = self.lock_path(path_idx);
        hist.latest_seq += 1;
        hist.current_seq = None;
        hist.last_origin = Some(origin);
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
    }

    fn leave_step(&self, idx: usize) {
        self.lock_path(idx).active_steps -= 1;
    }

    fn note_store_get(&self, idx: usize) {
        let mut history = self.lock_path(idx);
        history.last_get_seq = history.current_seq;
    }

    fn observed_uncontended_get(&self, idx: usize, seq: u64) -> bool {
        let history = self.lock_path(idx);
        !history.contended && history.last_get_seq == Some(seq)
    }

    fn is_sole_active_step(&self, idx: usize) -> bool {
        self.lock_path(idx).active_steps == 1
    }

    fn verify_answer(&self, idx: usize, answer: &GetResult, floor: u64, allow_empty: bool) {
        let expected = self.verify_meta(idx, &answer.meta, floor, "get_opts");
        // An If-Match body read can use a caller hint (`open_listed`) before any attribute
        // observation; regressions where a `Verified` If-Match body read drops its attribute
        // HEAD are covered by `attributes_and_bytes_are_of_one_version_when_the_file_changed_behind_the_cache`.
        if allow_empty && answer.attributes.is_empty() {
            return;
        }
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
            self.catalog()
                .payload(rec.payload.path_idx, rec.payload.version)
                .clone()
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
    /// Simulates a misconfigured `200`-for-`206` upstream proxy returning `0..meta.size` and the
    /// full object body when a sub-range `start..end` was requested.
    WrongRangeFullObject,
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
        let _ = self.apply_delete_inner(location, MutationOrigin::ExternalBehind);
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
        if let Some(ref oracle) = self.oracle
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
        if let Some(ref oracle) = self.oracle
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
            ProxyFault::WrongRangeFullObject => {
                let full = self
                    .read_backing_direct(location)
                    .unwrap_or_else(|| body.clone());
                range = 0..meta.size;
                stream::once(async move { Ok(full) }).boxed()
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

        let mut fault = if head {
            None
        } else {
            self.next_fault(location, &options)
        };
        if let Some(ProxyFault::ExternalOverwriteOnRange {
            ref target,
            ref trigger_range,
            ref replacement,
        }) = fault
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
                options.check_preconditions(&record.meta)?;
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

        let fault = fault.or_else(|| {
            if chaos
                && self.inject_chaos_stream_errors.load(Ordering::Acquire)
                && body.len() >= 1024
                && self.rng.chance(1, 14)
            {
                Some(ProxyFault::MidStreamError {
                    first_chunk_bytes: 512,
                    kind: MidStreamErrorKind::Generic,
                })
            } else {
                None
            }
        });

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
                        if let Some(ref oracle) = oracle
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
        let owned = cache_store.owned().expect("active store owns the cache");
        owned.wait_for_disk_writes();
        #[cfg(any(feature = "shuttle", feature = "__fuzz"))]
        Self::wait_until_at_rest(owned);
    }

    #[cfg(any(feature = "shuttle", feature = "__fuzz"))]
    fn wait_until_at_rest(owned: &crate::cache::storage::ObjectCache) {
        #[cfg(feature = "shuttle")]
        const MAX_WAITS: usize = 1_000;
        #[cfg(not(feature = "shuttle"))]
        const MAX_WAITS: usize = 5_000;

        for _ in 0..MAX_WAITS {
            match owned.check_at_rest() {
                Ok(_) => return,
                // A read cancelled mid-flight (`cancel_after_polls`) leaves its `AlignedBuf`
                // (`OwnedChunkHold`) in `BackendLoop` until the driver finishes the read.
                Err(error) if error.is_transient_chunk_hold() => {
                    #[cfg(feature = "shuttle")]
                    thread::yield_now();
                    #[cfg(not(feature = "shuttle"))]
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => panic!("cache failed check_at_rest: {error}"),
            }
        }
        owned
            .check_at_rest()
            .unwrap_or_else(|error| panic!("cache did not quiesce for check_at_rest: {error}"));
    }
}

/// Resolves chaos workload seeds from `T4_CHAOS_WORKLOAD_SEEDS` (comma-separated decimal/`0x` hex
/// seeds or `<start>+<count>` range), deriving deterministic per-iteration seeds under Shuttle so
/// `T4_SHUTTLE_REPLAY` reproduces the exact workload on both PR and nightly runs.
struct ChaosSeedConfig;

impl ChaosSeedConfig {
    #[cfg(not(feature = "shuttle"))]
    const DEFAULT_SEED: u64 = 0xC4A0_5000;
    const SEEDS_ENV: &'static str = "T4_CHAOS_WORKLOAD_SEEDS";

    fn explicit_seeds() -> Option<Vec<u64>> {
        let raw = std::env::var(Self::SEEDS_ENV).ok()?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        let seeds: Vec<u64> = if let Some((start_str, count_str)) = trimmed.split_once('+') {
            let start = Self::parse_u64(start_str, &raw);
            let count = count_str.trim().parse::<u64>().unwrap_or_else(|_| {
                panic!(
                    "{}={raw}: expected integer count after '+'",
                    Self::SEEDS_ENV
                )
            });
            assert!(count > 0, "{} count must be > 0", Self::SEEDS_ENV);
            (0..count)
                .map(|offset| Self::mix(start.wrapping_add(offset)))
                .collect()
        } else {
            trimmed
                .split(',')
                .map(|part| Self::parse_u64(part, &raw))
                .collect()
        };
        assert!(
            !seeds.is_empty(),
            "{}={raw}: must name at least one seed",
            Self::SEEDS_ENV
        );
        Some(seeds)
    }

    #[cfg(feature = "shuttle")]
    fn shuttle_seed() -> u64 {
        use shuttle::rand::RngCore;
        // Replay consumes the same draw even with an explicit workload seed.
        let draw = shuttle::rand::thread_rng().next_u64();
        match Self::explicit_seeds() {
            Some(seeds) => seeds[draw as usize % seeds.len()],
            None => Self::mix(draw),
        }
    }

    fn mix(mut x: u64) -> u64 {
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    fn parse_u64(token: &str, full: &str) -> u64 {
        let trimmed = token.trim();
        let parsed = if let Some(hex) = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
        {
            u64::from_str_radix(hex, 16)
        } else {
            trimmed.parse::<u64>()
        };
        parsed.unwrap_or_else(|_| {
            panic!(
                "chaos workload seed '{trimmed}' (from '{full}'): expected decimal or 0x hex u64"
            )
        })
    }
}

/// Multi-actor workload runner executing mixed `T4Caching` operations and mid-poll cancellations
/// under `HostileExecutor` while validating `LinearizabilityOracle` invariants.
struct ChaosWorkload {
    seed: u64,
    chaos: Arc<ChaosObjectStore>,
    oracle: Arc<LinearizabilityOracle>,
}

impl ChaosWorkload {
    const NUM_WORKERS: usize = 3;

    fn new(seed: u64, catalog: Arc<VersionCatalog>) -> Self {
        let oracle = LinearizabilityOracle::new(catalog);
        let chaos = ChaosObjectStore::with_oracle(seed, Arc::clone(&oracle));
        Self {
            seed,
            chaos,
            oracle,
        }
    }

    fn seed_initial_files(&self) {
        for path_idx in 0..VersionCatalog::NUM_PATHS {
            let (_, payload) = self.oracle.allocate_next_payload(path_idx);
            let path = self.oracle.catalog().path(path_idx);
            self.chaos.write_behind(path, payload);
        }
    }

    fn base_builder(&self, dir: &CacheDirectory) -> T4CachingBuilder {
        dir.holding(
            T4Caching::builder(Arc::clone(&self.chaos) as Arc<dyn ObjectStore>)
                .with_memory_capacity(2 * MIB)
                .with_disk_file(dir.path().join("chaos.cache"), 4 * MIB)
                .with_log_file(dir.path().join("chaos.log"))
                .with_max_log_bytes(512)
                .with_max_tracked_paths(2)
                .with_write_through_limit(2 * MIB)
                .with_direct_io(false),
        )
    }

    fn run_in_process_scenario(&self, steps_per_worker: usize) {
        let dir = CacheDirectory::new();
        self.seed_initial_files();
        let store = self.base_builder(&dir).build().unwrap();

        let seed = self.seed;
        let hostile_worker = (seed as usize) % Self::NUM_WORKERS;
        let mut handles = Vec::with_capacity(Self::NUM_WORKERS);
        for worker_id in 0..Self::NUM_WORKERS {
            let actor = store.clone();
            let chaos = Arc::clone(&self.chaos);
            let oracle = Arc::clone(&self.oracle);
            handles.push(thread::spawn(move || {
                let mut runner = ChaosWorker {
                    retained: None,
                    worker_id,
                    rng: ChaosRng::new(seed.wrapping_add(1 + worker_id as u64)),
                    exec: HostileExecutor::new().with_poll_lock(worker_id == hostile_worker),
                    chaos,
                    oracle,
                };
                for step in 0..steps_per_worker {
                    runner.execute_step(&actor, 0, step);
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        self.verify_settled_and_converged(&store);
    }

    fn run_shared_takeover_scenario(&self, steps_per_worker: usize) {
        let dir = CacheDirectory::new();
        self.seed_initial_files();
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();

        let build_shared = || {
            let builder = self.base_builder(&dir).with_multiprocess_sharing();
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };

        let owner = build_shared();
        let client = build_shared();
        assert!(owner.cache_store().owned().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        // Hold the sole `owner` handle in an option slot so Worker 0 drops the FINAL owner
        // mid-run while Workers 1 and 2 are concurrently driving `client` operations.
        let owner_slot = Arc::new(Mutex::new(Some(owner)));
        let takeover_step = steps_per_worker / 2;

        let seed = self.seed;
        let hostile_worker = (seed as usize) % Self::NUM_WORKERS;
        let mut handles = Vec::with_capacity(Self::NUM_WORKERS);
        for worker_id in 0..Self::NUM_WORKERS {
            let owner_slot = Arc::clone(&owner_slot);
            let client = client.clone();
            let chaos = Arc::clone(&self.chaos);
            let oracle = Arc::clone(&self.oracle);
            handles.push(thread::spawn(move || {
                let mut runner = ChaosWorker {
                    retained: None,
                    worker_id,
                    rng: ChaosRng::new(seed.wrapping_add(1 + worker_id as u64)),
                    exec: HostileExecutor::new().with_poll_lock(worker_id == hostile_worker),
                    chaos,
                    oracle,
                };
                for step in 0..steps_per_worker {
                    if worker_id == 0 && step == takeover_step {
                        // Drop any retained handle first so its `Arc<T4Caching>` does not keep the
                        // outgoing owner instance alive across shared-cache takeover.
                        runner.retained = None;
                        let dropped_owner = owner_slot
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .take();
                        drop(dropped_owner);
                    }
                    if worker_id == 0
                        && step < takeover_step
                        && let Some(owner_clone) = owner_slot
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .clone()
                    {
                        runner.execute_step(&owner_clone, 0, step);
                        drop(owner_clone);
                    } else {
                        runner.execute_step(&client, 1, step);
                    }
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        drop(
            owner_slot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );

        // Ensure `client` completes ownership takeover after `owner` has exited.
        let mut attempts = 0usize;
        wait_until(
            || {
                attempts += 1;
                assert!(
                    attempts <= 400,
                    "shared client did not take over cache ownership within 400 attempts"
                );
                #[cfg(feature = "shuttle")]
                transport.clock().advance(Duration::from_millis(50));
                #[cfg(not(feature = "shuttle"))]
                if client.cache_store().owned().is_none() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                let _ = block_on(client.cache_store().known_size(b""));
                client.cache_store().owned().is_some()
            },
            "shared client takes over cache ownership after mid-run owner drop",
        );

        self.verify_settled_and_converged(&client);
    }

    fn verify_settled_and_converged(&self, store: &T4Caching) {
        self.chaos.set_chaos(false);
        self.chaos.clear_faults();

        AtRestCheck::verify(store);

        let verifier = HostileExecutor::new();

        let read_current = |idx| {
            let path = self.oracle.catalog().path(idx);
            let answer = verifier.drive(store.get(path)).unwrap();
            self.oracle
                .verify_answer(idx, &answer, self.oracle.highest_seq(idx), false);
            verifier.drive(answer.bytes()).unwrap()
        };

        // Local writes, copies and deletes must agree with the store before revalidation.
        for path_idx in 0..VersionCatalog::NUM_PATHS {
            let path = self.oracle.catalog().path(path_idx);
            let (expected, latest_was_local) = self.oracle.current_expected(path_idx);
            if !latest_was_local {
                continue;
            }
            match expected {
                Some(expected_bytes) => {
                    assert_eq!(
                        read_current(path_idx),
                        expected_bytes,
                        "local mutation on {path}"
                    );
                }
                None => {
                    let res = verifier.drive(store.get(path));
                    assert!(
                        matches!(res, Err(object_store::Error::NotFound { .. })),
                        "locally deleted path {path} must return NotFound, got {res:?}"
                    );
                }
            }
        }

        // Stage B: Refresh external `write_behind` overwrites via `list(None)` and revalidate any
        // external `delete_behind` tombstones via conditional `If-None-Match`, then verify 100%
        // equivalence across EVERY path in the backing store.
        let listed: Vec<ObjectMeta> = verifier
            .drive(store.list(None).try_collect())
            .expect("post-chaos listing succeeds");
        for meta in &listed {
            if let Some(path_idx) = self.oracle.catalog().path_index(&meta.location) {
                let (_, floor_meta) = self.oracle.floors(0, path_idx);
                self.oracle
                    .verify_meta(path_idx, meta, floor_meta, "final list");
            }
        }

        for path_idx in 0..VersionCatalog::NUM_PATHS {
            let path = self.oracle.catalog().path(path_idx);
            let backing = self.chaos.read_backing_direct(path);
            if backing.is_none() {
                let revalidate = GetOptions {
                    if_none_match: Some("__chaos_revalidate__".to_owned()),
                    ..GetOptions::default()
                };
                let _ = verifier.drive(store.get_opts(path, revalidate));
            }

            match backing {
                Some(expected_bytes) => {
                    let full = read_current(path_idx);
                    assert_eq!(full, expected_bytes, "final full read mismatch on {path}");

                    let sub_end = (expected_bytes.len() as u64).min(4096);
                    let sub = verifier
                        .drive(store.get_range(path, 0..sub_end))
                        .unwrap_or_else(|err| panic!("final get_range({path}) failed: {err}"));
                    assert_eq!(
                        sub,
                        expected_bytes.slice(0..sub_end as usize),
                        "final range read mismatch on {path}"
                    );
                }
                None => {
                    let err = verifier
                        .drive(store.get(path))
                        .expect_err("deleted backing path must return NotFound");
                    assert!(
                        matches!(err, object_store::Error::NotFound { .. }),
                        "expected NotFound for {path}, got {err}"
                    );
                }
            }
        }

        AtRestCheck::verify(store);
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Condition {
    Match,
    NoneMatch,
    ModifiedSince,
}

struct RetainedRead {
    idx: usize,
    handle: FileHandle,
    original: VersionRecord,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChaosOp {
    Get,
    ConditionalRead,
    GetRange,
    GetRanges,
    Head,
    List,
    OpenAndRead,
    ReadListed,
    Put,
    Delete,
    WriteBehind,
    DeleteBehind,
    CancelMidPoll,
    Copy,
    Retain,
    TimestampRead,
    ChangeEncoding,
    RaceCallerHints,
    ResumeRetained,
}

impl ChaosOp {
    // Preserve the operation order for replay of workload seeds.
    const RANDOM: [Self; 17] = [
        Self::Get,
        Self::ConditionalRead,
        Self::GetRange,
        Self::GetRanges,
        Self::Head,
        Self::List,
        Self::OpenAndRead,
        Self::ReadListed,
        Self::Put,
        Self::Delete,
        Self::WriteBehind,
        Self::DeleteBehind,
        Self::CancelMidPoll,
        Self::Copy,
        Self::Retain,
        Self::TimestampRead,
        Self::ChangeEncoding,
    ];

    fn from_random_index(index: usize) -> Self {
        Self::RANDOM[index]
    }

    fn touches_other_paths(self) -> bool {
        matches!(self, Self::List | Self::CancelMidPoll | Self::Copy)
    }
}

struct ChaosWorker {
    retained: Option<RetainedRead>,
    worker_id: usize,
    rng: ChaosRng,
    exec: HostileExecutor,
    chaos: Arc<ChaosObjectStore>,
    oracle: Arc<LinearizabilityOracle>,
}

impl ChaosWorker {
    fn conditional_read(
        &self,
        store: &T4Caching,
        actor: usize,
        idx: usize,
        candidate: ObjectMeta,
        head: bool,
        condition: Condition,
    ) -> bool {
        let path = self.oracle.catalog().path(idx);
        let (bytes_floor, meta_floor) = self.oracle.floors(actor, idx);
        let tag = candidate.e_tag.unwrap();
        let if_match = condition == Condition::Match;
        let opts = GetOptions {
            head,
            if_match: if_match.then(|| tag.clone()),
            if_none_match: (condition == Condition::NoneMatch).then(|| tag.clone()),
            if_modified_since: (condition == Condition::ModifiedSince)
                .then_some(candidate.last_modified),
            range: (!head).then_some(GetRange::Bounded(0..1024)),
            ..Default::default()
        };
        match self.exec.drive(store.get_opts(path, opts.clone())) {
            Ok(answer) => {
                opts.check_preconditions(&answer.meta).unwrap();
                self.oracle
                    .verify_answer(idx, &answer, meta_floor, if_match && !head);
                if !head {
                    let expected_etag = answer.meta.e_tag.clone();
                    match self.exec.drive(answer.bytes()) {
                        Ok(bytes) => self.oracle.verify_read_bytes(
                            idx,
                            Some(0..1024),
                            expected_etag.as_deref(),
                            &bytes,
                            bytes_floor,
                            "conditional body",
                        ),
                        Err(err) => Self::assert_allowed_transient_error(err),
                    }
                }
            }
            Err(object_store::Error::NotModified { .. }) if !if_match => {
                self.oracle.note_condition(actor, idx, &opts);
                return true;
            }
            Err(object_store::Error::Precondition { .. }) if if_match => {
                self.oracle.note_condition(actor, idx, &opts);
            }
            Err(err) => Self::assert_allowed_transient_error(err),
        }
        false
    }

    fn read_handle(&self, handle: &FileHandle, idx: usize, floor: u64) -> bool {
        let check = |bytes: &Bytes| {
            self.oracle.verify_read_bytes(
                idx,
                Some(0..512),
                handle.meta().e_tag.as_deref(),
                bytes,
                floor,
                "handle read",
            );
        };
        if let Some(bytes) = handle.try_read_memory(0..512) {
            check(&bytes);
        }
        match self.exec.drive(handle.read(0..512, None)) {
            Ok(bytes) => check(&bytes),
            Err(err) => {
                Self::assert_allowed_transient_error(err);
                return false;
            }
        }
        if let Some(bytes) = handle.try_read_memory(0..512) {
            check(&bytes);
        }
        true
    }

    /// Exercises `copy` / `copy_if_not_exists`, probing both destination invalidation and
    /// missing-source retirement before and after the operation.
    fn copy(&self, store: &T4Caching, actor: usize, from: usize, to: usize) {
        let catalog = self.oracle.catalog();
        self.head(store, actor, to);
        let before = self.oracle.highest_seq(to);
        let source = catalog.path(from);
        let destination = catalog.path(to);
        if self.rng.chance(1, 2) {
            self.head(store, actor, from);
            self.chaos.delete_behind(source);
        }
        let source_before = self.oracle.highest_seq(from);
        let create = self.rng.chance(1, 2);
        let result = if create {
            self.exec
                .drive(store.copy_if_not_exists(source, destination))
        } else {
            self.exec.drive(store.copy(source, destination))
        };
        match result {
            Ok(()) => self.oracle.note_completed_local_mutation(actor, to, before),
            Err(object_store::Error::NotFound { .. }) => {
                self.oracle.note_missing_source(actor, from, source_before);
            }
            Err(object_store::Error::AlreadyExists { .. }) if create => {}
            Err(error) => Self::assert_allowed_transient_error(error),
        }
        self.head(store, actor, from);
        self.head(store, actor, to);
    }

    fn head(&self, store: &T4Caching, actor: usize, idx: usize) {
        let floor = self.oracle.floors(actor, idx).1;
        match self.exec.drive(store.head(self.oracle.catalog().path(idx))) {
            Ok(meta) => {
                self.oracle.verify_meta(idx, &meta, floor, "chaos head");
            }
            Err(error) => Self::assert_allowed_transient_error(error),
        }
    }

    /// Captures an `OpenCachedFile` handle on `A`, then shifts the live `KnownFiles` slot to `B`
    /// with the same `(e_tag, size)` and a different `ContentEncoding`.
    fn retain(&mut self, store: &T4Caching, actor: usize, idx: usize) {
        let path = self.oracle.catalog().path(idx);
        let (_, payload) = self.oracle.allocate_next_payload(idx);
        self.chaos.write_behind(path, payload);
        let Some(original) = self.oracle.current(idx) else {
            return;
        };
        self.conditional_read(
            store,
            actor,
            idx,
            original.meta.clone(),
            true,
            Condition::Match,
        );
        match self.exec.drive(store.open(path)) {
            Ok(handle) if handle.meta() == &original.meta => {
                self.retained = Some(RetainedRead {
                    idx,
                    handle,
                    original: original.clone(),
                });
                self.chaos.change_encoding(idx);
                self.conditional_read(store, actor, idx, original.meta, true, Condition::Match);
            }
            Ok(_) => {}
            Err(error) => Self::assert_allowed_transient_error(error),
        }
    }

    /// Rolls attributes back to `A`, reads through the retained handle, and verifies a follow-up
    /// `HEAD` observes the rolled-back attributes once an uncontended inner-store `GET` completed.
    fn resume(&self, store: &T4Caching, actor: usize, retained: RetainedRead) {
        let RetainedRead {
            idx,
            handle,
            original,
        } = retained;
        let path = self.oracle.catalog().path(idx);
        let rollback = self.chaos.rollback(idx, original);
        let (bytes, meta) = self.oracle.floors(actor, idx);
        let success = self.read_handle(&handle, idx, bytes);
        // A warm handle can return cached bytes without a new observation.
        let floor = rollback
            .filter(|&seq| success && self.oracle.observed_uncontended_get(idx, seq))
            .unwrap_or(meta);
        match self
            .exec
            .drive(store.get_opts(path, GetOptions::new().with_head(true)))
        {
            Ok(answer) => self.oracle.verify_answer(idx, &answer, floor, false),
            Err(error) => Self::assert_allowed_transient_error(error),
        }
    }

    /// Exercises `If-Modified-Since` 304 retirement when warm payload bytes survive `KnownFiles`
    /// FIFO eviction and an unverified caller hint supplies the newest ETag.
    fn timestamp_read(&self, store: &T4Caching, actor: usize, idx: usize) {
        let catalog = self.oracle.catalog();
        let path = catalog.path(idx);
        // Warm a fresh version before metadata eviction. A caller can also supply an older hint.
        let (_, warm) = self.oracle.allocate_next_payload(idx);
        self.chaos.write_behind(path, warm);
        let warm_meta = self.oracle.pick_known_meta(idx, true);
        self.conditional_read(store, actor, idx, warm_meta.clone(), true, Condition::Match);
        let hint = self.oracle.pick_known_meta(idx, self.rng.chance(1, 2));
        let warm_handle = store.open_listed(warm_meta);
        self.read_handle(&warm_handle, idx, self.oracle.floors(actor, idx).0);
        // Other paths can evict metadata while the payload stays warm.
        for offset in 1..VersionCatalog::NUM_PATHS {
            let other = (idx + offset) % VersionCatalog::NUM_PATHS;
            store.open_listed(self.oracle.pick_known_meta(other, true));
        }
        let handle = store.open_listed(hint.clone());
        let (_, payload) = self.oracle.allocate_next_payload(idx);
        self.chaos.write_behind(path, payload);
        let before = self.oracle.highest_seq(idx);
        let latest = self.oracle.pick_known_meta(idx, true);
        // White-box check: once the external overwrite completes with no overlapping step on
        // `idx`, `can_read_cache(&latest)` is true only when `latest` has NOT been installed as
        // `Verified` (a caller hint alone cannot verify it), so a timestamp-only 304 must retire
        // any older cached version.
        let lacks_verified_latest =
            self.oracle.is_sole_active_step(idx) && store.can_read_cache(&latest);
        let rejected =
            self.conditional_read(store, actor, idx, latest, false, Condition::ModifiedSince);
        // A verified entry can preserve its own bytes on a timestamp-only 304.
        let floor = if rejected && lacks_verified_latest {
            before
        } else {
            self.oracle.floors(actor, idx).0
        };
        self.read_handle(&warm_handle, idx, floor);
        self.read_handle(&handle, idx, floor);
        self.conditional_read(store, actor, idx, hint, false, Condition::Match);
    }

    fn execute_step(&mut self, store: &T4Caching, actor_id: usize, step: usize) {
        // Start on one path so even short schedules race a cold HEAD and LIST
        // against caller hints and conditional responses. Other workers then mix in writes.
        let (path_idx, op) = match (step, self.worker_id) {
            (0, 0) => (0, ChaosOp::List),
            (0, 1) => (0, ChaosOp::Head),
            (0, 2) => (0, ChaosOp::RaceCallerHints),
            _ if self.retained.is_some() && self.rng.chance(3, 4) => {
                (self.retained.as_ref().unwrap().idx, ChaosOp::ResumeRetained)
            }
            _ => (
                (self.rng.below(VersionCatalog::NUM_PATHS) + step) % VersionCatalog::NUM_PATHS,
                ChaosOp::from_random_index(self.rng.below(ChaosOp::RANDOM.len())),
            ),
        };
        let path = self.oracle.catalog().path(path_idx).clone();

        // A racing observation can fence a GET or keep a verified ETag on a 304.
        // Track overlap without serialization. Lists and copies can affect other paths.
        let touched = || {
            (0..VersionCatalog::NUM_PATHS)
                .filter(|&idx| idx == path_idx || op.touches_other_paths())
        };
        for idx in touched() {
            self.oracle.enter_step(idx);
        }
        match op {
            // Full `get`
            ChaosOp::Get => {
                let (floor_bytes, floor_meta) = self.oracle.floors(actor_id, path_idx);
                let res = self.exec.drive(async {
                    let ans = store.get(&path).await?;
                    self.oracle.verify_answer(path_idx, &ans, floor_meta, false);
                    let meta = ans.meta.clone();
                    let bytes = ans.bytes().await?;
                    Ok::<_, object_store::Error>((meta, bytes))
                });
                if let Ok((meta, bytes)) = res {
                    self.oracle.verify_read_bytes(
                        path_idx,
                        None,
                        meta.e_tag.as_deref(),
                        &bytes,
                        floor_bytes,
                        "chaos get",
                    );
                } else {
                    Self::assert_allowed_transient_error(res.unwrap_err());
                }
            }
            ChaosOp::ConditionalRead => {
                self.conditional_read(
                    store,
                    actor_id,
                    path_idx,
                    self.oracle.pick_known_meta(path_idx, self.rng.chance(1, 2)),
                    self.rng.chance(1, 2),
                    [
                        Condition::Match,
                        Condition::NoneMatch,
                        Condition::ModifiedSince,
                    ][self.rng.below(3)],
                );
            }
            // `get_range` (including ranges crossing 1 MiB when file is multi-block)
            ChaosOp::GetRange => {
                let (floor_bytes, _) = self.oracle.floors(actor_id, path_idx);
                let range = match self.rng.below(4) {
                    0 => 64..2048,
                    // Valid on all catalog sizes (>= 8 KiB) and crosses 1 MiB on multi-block versions.
                    2 => (8 * 1024 - 512)..(MIB + 512),
                    // Tight unaligned span straddling the exact 1 MiB block boundary on multi-block versions.
                    3 if self
                        .oracle
                        .current_expected(path_idx)
                        .0
                        .is_some_and(|bytes| bytes.len() as u64 >= MIB + 512) =>
                    {
                        (MIB - 512)..(MIB + 512)
                    }
                    _ => 0..4096,
                };
                let expected_range = range.clone();
                let res = self.exec.drive(store.get_range(&path, range));
                match res {
                    Ok(bytes) => {
                        self.oracle.verify_read_bytes(
                            path_idx,
                            Some(expected_range),
                            None,
                            &bytes,
                            floor_bytes,
                            "chaos get_range",
                        );
                    }
                    Err(err) => Self::assert_allowed_transient_error(err),
                }
            }
            // `get_ranges` across two sub-ranges
            ChaosOp::GetRanges => {
                let (floor_bytes, _) = self.oracle.floors(actor_id, path_idx);
                let ranges = [0..256, 4096..4608];
                let res = self.exec.drive(store.get_ranges(&path, &ranges));
                match res {
                    Ok(slices) => {
                        self.oracle.verify_read_ranges(
                            path_idx,
                            &ranges,
                            &slices,
                            floor_bytes,
                            "chaos get_ranges",
                        );
                    }
                    Err(err) => Self::assert_allowed_transient_error(err),
                }
            }
            ChaosOp::Head => self.head(store, actor_id, path_idx),
            // `list` (and occasionally `list_with_delimiter`)
            ChaosOp::List => {
                let floors: [u64; VersionCatalog::NUM_PATHS] =
                    std::array::from_fn(|idx| self.oracle.floors(actor_id, idx).1);
                if self.rng.chance(1, 3) {
                    let listed = self
                        .exec
                        .drive(store.list_with_delimiter(None))
                        .expect("InMemory list_with_delimiter succeeds");
                    for meta in &listed.objects {
                        if let Some(idx) = self.oracle.catalog().path_index(&meta.location) {
                            self.oracle.verify_meta(
                                idx,
                                meta,
                                floors[idx],
                                "chaos list_with_delimiter",
                            );
                        }
                    }
                } else {
                    let listed: Vec<ObjectMeta> = self
                        .exec
                        .drive(store.list(None).try_collect())
                        .expect("InMemory list succeeds");
                    for meta in &listed {
                        if let Some(idx) = self.oracle.catalog().path_index(&meta.location) {
                            self.oracle
                                .verify_meta(idx, meta, floors[idx], "chaos list");
                        }
                    }
                }
            }
            // `open` + `FileHandle::read`
            ChaosOp::OpenAndRead => {
                let (floor_bytes, floor_meta) = self.oracle.floors(actor_id, path_idx);
                let res = self.exec.drive(async {
                    let handle = store.open(&path).await?;
                    let meta = handle.meta().clone();
                    let range = if meta.size > MIB {
                        (MIB - 512)..(MIB + 512)
                    } else {
                        0..1024.min(meta.size)
                    };
                    let bytes = handle.read(range.clone(), None).await?;
                    Ok::<_, object_store::Error>((meta, range, bytes))
                });
                match res {
                    Ok((meta, range, bytes)) => {
                        self.oracle
                            .verify_meta(path_idx, &meta, floor_meta, "chaos open meta");
                        self.oracle.verify_read_bytes(
                            path_idx,
                            Some(range),
                            meta.e_tag.as_deref(),
                            &bytes,
                            floor_bytes,
                            "chaos open read",
                        );
                    }
                    Err(err) => Self::assert_allowed_transient_error(err),
                }
            }
            ChaosOp::ReadListed => {
                let (floor, _) = self.oracle.floors(actor_id, path_idx);
                let hint = self.oracle.pick_known_meta(path_idx, self.rng.chance(1, 2));
                self.read_handle(&store.open_listed(hint), path_idx, floor);
            }
            // Local `store.put` (with attributes half the time)
            ChaosOp::Put => {
                let seq_before = self.oracle.highest_seq(path_idx);
                let (version_index, payload) = self.oracle.allocate_next_payload(path_idx);
                let opts: PutOptions = if version_index.is_multiple_of(2) {
                    Attributes::from_iter([(
                        Attribute::ContentEncoding,
                        if self.worker_id.is_multiple_of(2) {
                            "gzip"
                        } else {
                            "zstd"
                        },
                    )])
                    .into()
                } else {
                    PutOptions::default()
                };
                self.exec
                    .drive(store.put_opts(&path, payload.into(), opts))
                    .expect("local put succeeds");
                self.oracle
                    .note_completed_local_mutation(actor_id, path_idx, seq_before);
            }
            // Local `store.delete`
            ChaosOp::Delete => {
                let seq_before = self.oracle.highest_seq(path_idx);
                let _ = self.exec.drive(store.delete(&path));
                self.oracle
                    .note_completed_local_mutation(actor_id, path_idx, seq_before);
            }
            // External `write_behind`
            ChaosOp::WriteBehind => {
                let (_, payload) = self.oracle.allocate_next_payload(path_idx);
                self.chaos.write_behind(&path, payload);
            }
            // External `delete_behind`
            ChaosOp::DeleteBehind => {
                self.chaos.delete_behind(&path);
            }
            // Mid-poll `cancel_after_polls(1..=3)` under `HostileExecutor` task lock
            ChaosOp::CancelMidPoll => {
                let polls = 1 + self.rng.below(3);
                let (floor_bytes, _) = self.oracle.floors(actor_id, path_idx);
                if self.rng.chance(2, 3) {
                    if let Some(Ok(bytes)) = self
                        .exec
                        .cancel_after_polls(store.get_range(&path, 0..1024), polls)
                    {
                        self.oracle.verify_read_bytes(
                            path_idx,
                            Some(0..1024),
                            None,
                            &bytes,
                            floor_bytes,
                            "chaos cancelled-ready get_range",
                        );
                    }
                } else {
                    let _ = self
                        .exec
                        .cancel_after_polls(store.list(None).try_collect::<Vec<_>>(), polls);
                }
            }
            ChaosOp::Copy => {
                let to = (path_idx + 1 + self.rng.below(VersionCatalog::NUM_PATHS - 1))
                    % VersionCatalog::NUM_PATHS;
                self.copy(store, actor_id, path_idx, to);
            }
            ChaosOp::Retain => self.retain(store, actor_id, path_idx),
            ChaosOp::TimestampRead => self.timestamp_read(store, actor_id, path_idx),
            ChaosOp::ChangeEncoding => self.chaos.change_encoding(path_idx),
            ChaosOp::RaceCallerHints => {
                let (_, payload) = self.oracle.allocate_next_payload(0);
                self.chaos
                    .write_behind(self.oracle.catalog().path(0), payload);
                let first = self.oracle.pick_known_meta(0, false);
                let latest = self.oracle.pick_known_meta(0, true);
                for (head, hint) in [(true, &latest), (false, &first)] {
                    let (floor, _) = self.oracle.floors(actor_id, 0);
                    let handle = store.open_listed(hint.clone());
                    self.conditional_read(
                        store,
                        actor_id,
                        0,
                        first.clone(),
                        head,
                        Condition::Match,
                    );
                    self.conditional_read(
                        store,
                        actor_id,
                        0,
                        latest.clone(),
                        head,
                        Condition::NoneMatch,
                    );
                    self.read_handle(&handle, 0, floor);
                }
                self.head(store, actor_id, path_idx);
            }
            ChaosOp::ResumeRetained => {
                let retained = self.retained.take().unwrap();
                self.resume(store, actor_id, retained);
            }
        }
        for idx in touched() {
            self.oracle.leave_step(idx);
        }
    }

    fn assert_allowed_transient_error(err: object_store::Error) {
        assert!(
            matches!(
                err,
                object_store::Error::NotFound { .. }
                    | object_store::Error::Precondition { .. }
                    | object_store::Error::Generic { .. }
            ),
            "unexpected error variant during chaos workload: {err:?}"
        );
    }
}

/// Wrapper future storing its inner `'static` future in a shared slot so an `arm_on_wake` callback
/// can drop the inner future (and the SOLE remaining `T4Caching` clone it owns!) right inside
/// `RawWaker::wake` while `HostileExecutor` holds the task lock.
struct DroppableFutureSlot<T> {
    inner: Arc<DroppableSlotState<T>>,
}

struct DroppableSlotState<T> {
    future: Mutex<Option<BoxFuture<'static, T>>>,
    drop_requested: AtomicBool,
}

impl<T> DroppableFutureSlot<T> {
    fn new(fut: BoxFuture<'static, T>) -> (Self, Arc<DroppableSlotState<T>>) {
        let state = Arc::new(DroppableSlotState {
            future: Mutex::new(Some(fut)),
            drop_requested: AtomicBool::new(false),
        });
        (
            Self {
                inner: Arc::clone(&state),
            },
            state,
        )
    }
}

impl<T> DroppableSlotState<T> {
    fn drop_now(&self) {
        self.drop_requested.store(true, Ordering::Release);
        let taken = self
            .future
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(taken);
    }
}

impl<T> Future for DroppableFutureSlot<T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.inner.drop_requested.load(Ordering::Acquire) {
            self.inner.drop_now();
            return Poll::Ready(None);
        }
        let mut fut = match self
            .inner
            .future
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            Some(fut) => fut,
            None => return Poll::Ready(None),
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(out) => Poll::Ready(Some(out)),
            Poll::Pending => {
                if self.inner.drop_requested.load(Ordering::Acquire) {
                    drop(fut);
                    Poll::Ready(None)
                } else {
                    *self
                        .inner
                        .future
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner) = Some(fut);
                    if self.inner.drop_requested.load(Ordering::Acquire) {
                        self.inner.drop_now();
                        Poll::Ready(None)
                    } else {
                        Poll::Pending
                    }
                }
            }
        }
    }
}

#[test]
fn chaos_proxy_contract_violations_and_mid_stream_errors_never_poison_cache() {
    TestSchedule::once(|| {
        let catalog = VersionCatalog::build();
        for admit in [Admit::Memory, Admit::Disk] {
            let dir = CacheDirectory::new();
            let chaos = ChaosObjectStore::new(0xFA01_7001);
            let store = dir
                .holding(
                    T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                        .with_memory_capacity(2 * MIB)
                        .with_disk_file(dir.path().join(format!("fault-{admit:?}")), 4 * MIB)
                        .with_log_file(dir.path().join(format!("fault-{admit:?}.log")))
                        .with_direct_io(false)
                        .with_placement_policy(move |sizes| {
                            FixedPlacementPolicy::new(sizes, admit)
                        }),
                )
                .build()
                .unwrap();
            let exec = HostileExecutor::new();

            let path = Path::from("proxy/multi-block.bin");
            let v1 = VersionCatalog::encode_payload(0, 1, 3 * MIB as usize);
            let v2 = VersionCatalog::encode_payload(0, 2, 3 * MIB as usize);
            chaos.write_behind(&path, v1.clone());

            // 1. Header-200 OK + mid-stream body errors after first chunk (`MC-27`):
            //    `Error::NotFound`, `Error::Precondition`, and `Error::Generic`.
            //    Note: on unconditional `store.get`, an internal cached `If-Match` `Precondition`
            //    falls back once to `T4Caching::forward`, so queueing two `Precondition` faults
            //    exercises both `observe_byte_stream` and `observe_answer_stream`!
            for kind in [
                MidStreamErrorKind::NotFound,
                MidStreamErrorKind::Precondition,
                MidStreamErrorKind::Generic,
            ] {
                chaos.push_fault(ProxyFault::MidStreamError {
                    first_chunk_bytes: 64 * 1024,
                    kind,
                });
                if matches!(kind, MidStreamErrorKind::Precondition) {
                    chaos.push_fault(ProxyFault::MidStreamError {
                        first_chunk_bytes: 64 * 1024,
                        kind,
                    });
                }
                let err = exec
                    .drive(async { store.get(&path).await?.bytes().await })
                    .expect_err("mid-stream error must fail read");
                match kind {
                    MidStreamErrorKind::NotFound => {
                        assert!(matches!(err, object_store::Error::NotFound { .. }))
                    }
                    MidStreamErrorKind::Precondition => {
                        assert!(matches!(err, object_store::Error::Precondition { .. }))
                    }
                    MidStreamErrorKind::Generic => {
                        assert!(matches!(err, object_store::Error::Generic { .. }))
                    }
                }
                AtRestCheck::verify(&store);
            }

            // 2. Truncated body stream (< meta.size on full get, and < requested range on sub-range).
            chaos.push_fault(ProxyFault::TruncatedBody { trim_bytes: 4096 });
            assert!(
                exec.drive(async { store.get(&path).await?.bytes().await })
                    .is_err(),
                "truncated full body stream must return error"
            );
            AtRestCheck::verify(&store);

            chaos.push_fault(ProxyFault::TruncatedBody { trim_bytes: 512 });
            assert!(
                exec.drive(store.get_range(&path, (2 * MIB)..(2 * MIB + 4096)))
                    .is_err(),
                "truncated range body stream must return error"
            );
            AtRestCheck::verify(&store);

            // 3. Oversized body stream (> meta.size on full get, and > requested range on sub-range).
            chaos.push_fault(ProxyFault::OversizedBody { extra_bytes: 4096 });
            assert!(
                exec.drive(async { store.get(&path).await?.bytes().await })
                    .is_err(),
                "oversized full body stream must return error"
            );
            AtRestCheck::verify(&store);

            chaos.push_fault(ProxyFault::OversizedBody { extra_bytes: 128 });
            assert!(
                exec.drive(store.get_range(&path, (2 * MIB)..(2 * MIB + 4096)))
                    .is_err(),
                "oversized range body stream must return error"
            );
            AtRestCheck::verify(&store);

            // 4. Wrong `GetResult.range` (`0..meta.size` returned for sub-range `2*MIB..2*MIB+1024`,
            //    simulating a `200`-for-`206` misconfigured upstream proxy).
            chaos.set_sticky_fault(|_, opts| {
                opts.range
                    .as_ref()
                    .map(|_| ProxyFault::WrongRangeFullObject)
            });
            let handle = exec.drive(store.open(&path)).unwrap();
            assert!(
                matches!(
                    exec.drive(handle.read((2 * MIB)..(2 * MIB + 1024), None)),
                    Err(object_store::Error::Precondition { .. })
                ),
                "FileHandle::read must reject 200-for-206 wrong GetResult.range"
            );
            let meta_v1 = chaos.head_backing_direct(&path);
            assert!(
                matches!(
                    exec.drive(
                        store
                            .open_listed(meta_v1.clone())
                            .read((2 * MIB)..(2 * MIB + 1024), None)
                    ),
                    Err(object_store::Error::Precondition { .. })
                ),
                "open_listed::read must reject 200-for-206 wrong GetResult.range"
            );
            assert!(
                matches!(
                    exec.drive(store.get_ranges(&path, &[0..64, (2 * MIB)..(2 * MIB + 64)])),
                    Err(object_store::Error::Precondition { .. })
                ),
                "get_ranges must reject 200-for-206 wrong GetResult.range"
            );
            assert!(
                exec.drive(store.get_range(&path, (2 * MIB)..(2 * MIB + 1024)))
                    .is_err(),
                "get_range must reject 200-for-206 wrong GetResult.range instead of returning full object"
            );
            assert!(
                exec.drive(
                    store.get_opts(
                        &path,
                        GetOptions::new()
                            .with_range(Some(GetRange::Bounded((2 * MIB)..(2 * MIB + 1024)))),
                    )
                )
                .is_err(),
                "unconditional get_opts(range) must reject 200-for-206 wrong GetResult.range"
            );
            chaos.clear_faults();
            AtRestCheck::verify(&store);

            // Verify fault-free recovery after all previous faults: exact V1 bytes and clean tiers.
            let clean_v1 = exec
                .drive(async { store.get(&path).await?.bytes().await })
                .expect("fault-free read after proxy errors must succeed");
            assert_eq!(clean_v1, v1);
            assert_eq!(
                catalog.decode_payload_id(0, 0, &clean_v1),
                PayloadId {
                    path_idx: 0,
                    version: 1
                }
            );
            AtRestCheck::verify(&store);

            // 5. Mid-`get_ranges` ETag change across sub-ranges:
            //    (a) Buggy proxy returning a mismatched ETag on sub-range `2*MIB..3*MIB` across
            //        attempts fails cleanly with `Precondition` and never mixes bytes or poisons
            //        already-warm block 0 / uncached block 2.
            let path_ranges = Path::from("proxy/ranges-etag.bin");
            chaos.write_behind(&path_ranges, v1.clone());
            chaos.set_sticky_fault(|loc, opts| {
                if loc.as_ref() == "proxy/ranges-etag.bin"
                    && opts.range == Some(GetRange::Bounded((2 * MIB)..(3 * MIB)))
                {
                    Some(ProxyFault::MismatchedEtagResponse {
                        bogus_etag: "proxy-wrong-etag".to_owned(),
                    })
                } else {
                    None
                }
            });
            assert!(
                matches!(
                    exec.drive(
                        store.get_ranges(&path_ranges, &[0..128, (2 * MIB)..(2 * MIB + 128)])
                    ),
                    Err(object_store::Error::Precondition { .. })
                ),
                "mismatched sub-range ETag must fail get_ranges with Precondition"
            );
            chaos.clear_faults();
            AtRestCheck::verify(&store);

            //    (b) Single mid-`get_ranges` external overwrite to V2 on second span retries
            //        coherently and returns pure V2 slices; subsequent full read also returns V2.
            chaos.push_fault(ProxyFault::ExternalOverwriteOnRange {
                target: path_ranges.clone(),
                trigger_range: (2 * MIB)..(3 * MIB),
                replacement: v2.clone(),
            });
            let spans = exec
                .drive(store.get_ranges(&path_ranges, &[0..128, (2 * MIB)..(2 * MIB + 128)]))
                .expect("single mid-get_ranges overwrite retries onto coherent V2");
            assert_eq!(spans[0], v2.slice(0..128));
            assert_eq!(
                spans[1],
                v2.slice((2 * MIB as usize)..(2 * MIB as usize + 128))
            );
            assert_eq!(
                exec.drive(async { store.get(&path_ranges).await?.bytes().await })
                    .unwrap(),
                v2
            );
            AtRestCheck::verify(&store);
        }
    });
}

impl ChaosWorkload {
    fn run_scenarios(run: fn(&Self, usize)) {
        let catalog = VersionCatalog::build();
        let scenario = move |seed, steps| {
            eprintln!("chaos workload: T4_CHAOS_WORKLOAD_SEEDS={seed:#x}");
            run(&Self::new(seed, Arc::clone(&catalog)), steps);
        };
        #[cfg(feature = "shuttle")]
        TestSchedule::iterations(16, move || scenario(ChaosSeedConfig::shuttle_seed(), 6));
        #[cfg(not(feature = "shuttle"))]
        TestSchedule::once(move || {
            for seed in ChaosSeedConfig::explicit_seeds()
                .unwrap_or_else(|| vec![ChaosSeedConfig::DEFAULT_SEED])
            {
                scenario(seed, 64);
            }
        });
    }
}

#[test]
fn chaos_multi_actor_linearizability_in_process() {
    ChaosWorkload::run_scenarios(ChaosWorkload::run_in_process_scenario);
}

#[test]
fn chaos_multi_actor_linearizability_shared_takeover() {
    ChaosWorkload::run_scenarios(ChaosWorkload::run_shared_takeover_scenario);
}

#[test]
fn list_updates_stale_verified_entry_after_external_overwrite_and_preserves_unchanged_attributes() {
    TestSchedule::check(|| {
        let dir = CacheDirectory::new();
        let chaos = ChaosObjectStore::new(0xB3F0_2E51);
        let store = dir
            .holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(2 * MIB)
                    .with_disk_file(dir.path().join("listing.cache"), 4 * MIB)
                    .with_log_file(dir.path().join("listing.log"))
                    .with_write_through_limit(MIB)
                    .with_direct_io(false),
            )
            .build()
            .unwrap();
        let exec = HostileExecutor::new();

        let attrs_v1 = Attributes::from_iter([
            (Attribute::ContentType, "application/octet-stream"),
            (Attribute::ContentEncoding, "gzip"),
            (Attribute::Metadata("generation".into()), "v1"),
        ]);
        let attrs_v2 = Attributes::from_iter([
            (Attribute::ContentType, "application/octet-stream"),
            (Attribute::ContentEncoding, "zstd"),
            (Attribute::Metadata("generation".into()), "v2"),
        ]);

        let path_stream = Path::from("listing/stream-refresh.bin");
        let path_delim = Path::from("listing/delim-refresh.bin");
        let v1_a = VersionCatalog::encode_payload(0, 1, 8192);
        let v2_a = VersionCatalog::encode_payload(0, 2, 16384);
        let v1_b = VersionCatalog::encode_payload(1, 1, 8192);
        let v2_b = VersionCatalog::encode_payload(1, 2, 16384);

        // Cache `Verified(V1, Some(attrs_v1))` via `put_opts` + `get_opts` on `path_stream`, and
        // via external write + `get_opts` on `path_delim`.
        exec.drive(store.put_opts(&path_stream, v1_a.clone().into(), attrs_v1.clone().into()))
            .unwrap();
        chaos.write_behind_opts(&path_delim, v1_b.clone(), attrs_v1.clone().into());

        for (p, expected) in [(&path_stream, &v1_a), (&path_delim, &v1_b)] {
            let ans = exec
                .drive(store.get_opts(p, GetOptions::default()))
                .unwrap();
            assert_eq!(ans.attributes, attrs_v1);
            assert_eq!(exec.drive(ans.bytes()).unwrap(), *expected);
        }
        let v1_stream_meta = chaos.head_backing_direct(&path_stream);
        let v1_delim_meta = chaos.head_backing_direct(&path_delim);
        let pre_overwrite_v1_handle = exec.drive(store.open(&path_stream)).unwrap();
        store.cache_store().owned().unwrap().wait_for_disk_writes();

        // 1. Calling `list(None)` and `list_with_delimiter(None)` while V1 is unchanged preserves
        //    `Some(attrs_v1)`: subsequent `store.get(&path)` serves `attrs_v1` + `V1` bytes with
        //    ZERO upstream `HEAD` or `GET` calls.
        chaos.take_requests();
        let listed: Vec<ObjectMeta> = exec.drive(store.list(None).try_collect()).unwrap();
        assert_eq!(listed.len(), 2);
        let delim = exec.drive(store.list_with_delimiter(None)).unwrap();
        assert_eq!(delim.objects.len() + delim.common_prefixes.len(), 1);
        chaos.take_requests();

        for (p, expected) in [(&path_stream, &v1_a), (&path_delim, &v1_b)] {
            let ans = exec.drive(store.get(p)).unwrap();
            assert_eq!(ans.attributes, attrs_v1);
            assert_eq!(exec.drive(ans.bytes()).unwrap(), *expected);
        }
        assert_eq!(
            chaos.take_requests(),
            Vec::<RecordedRequest>::new(),
            "unchanged listing must preserve cached Verified attributes with 0 HEAD/GET calls"
        );

        // 2. External overwrite to V2 followed by `store.list(None)` updates `KnownFiles` from
        //    `Verified(V1)` to `Verified(V2)` and retires `V1` from `PathTable`.
        chaos.write_behind_opts(&path_stream, v2_a.clone(), attrs_v2.clone().into());
        let v2_stream_meta = chaos.head_backing_direct(&path_stream);
        let listed_after: Vec<ObjectMeta> = exec.drive(store.list(None).try_collect()).unwrap();
        assert!(listed_after.iter().any(|m| m == &v2_stream_meta));

        // Stale V1 is retired from `PathTable` (so a pre-existing V1 handle fails `Precondition`
        // instead of serving cached V1 blocks), while `open_listed(v1_stream_meta)` upgrades to
        // `KnownFiles`'s newly listed `Verified(V2)` and serves `V2`!
        assert!(matches!(
            exec.drive(pre_overwrite_v1_handle.read(0..512, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(
            exec.drive(store.open_listed(v1_stream_meta).read(0..16384, None))
                .unwrap(),
            v2_a
        );

        let opened_a = exec.drive(store.open(&path_stream)).unwrap();
        assert_eq!(opened_a.meta(), &v2_stream_meta);
        assert_eq!(exec.drive(opened_a.read(0..16384, None)).unwrap(), v2_a);

        let listed_handle_a = store.open_listed(v2_stream_meta);
        assert_eq!(
            exec.drive(listed_handle_a.read(0..16384, None)).unwrap(),
            v2_a
        );

        let got_a = exec.drive(store.get(&path_stream)).unwrap();
        assert_eq!(got_a.attributes, attrs_v2);
        assert_eq!(exec.drive(got_a.bytes()).unwrap(), v2_a);

        // 3. Verify `list_with_delimiter(None)` on a top-level path also refreshes `Verified(V1)`
        //    to `Verified(V2)` and retires `V1` from `PathTable`.
        let top_path = Path::from("top-level-delim.bin");
        chaos.write_behind_opts(&top_path, v1_b.clone(), attrs_v1.clone().into());
        let top_v1_ans = exec.drive(store.get(&top_path)).unwrap();
        assert_eq!(top_v1_ans.attributes, attrs_v1);
        assert_eq!(exec.drive(top_v1_ans.bytes()).unwrap(), v1_b);
        let top_v1_meta = chaos.head_backing_direct(&top_path);
        let pre_overwrite_top_v1 = exec.drive(store.open(&top_path)).unwrap();

        chaos.write_behind_opts(&top_path, v2_b.clone(), attrs_v2.clone().into());
        let top_v2_meta = chaos.head_backing_direct(&top_path);
        let top_delim = exec.drive(store.list_with_delimiter(None)).unwrap();
        assert!(top_delim.objects.iter().any(|m| m == &top_v2_meta));
        assert!(matches!(
            exec.drive(pre_overwrite_top_v1.read(0..512, None)),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(
            exec.drive(store.open_listed(top_v1_meta).read(0..16384, None))
                .unwrap(),
            v2_b
        );
        assert_eq!(
            exec.drive(store.open(&top_path)).unwrap().meta(),
            &top_v2_meta
        );
        let got_top = exec.drive(store.get(&top_path)).unwrap();
        assert_eq!(got_top.attributes, attrs_v2);
        assert_eq!(exec.drive(got_top.bytes()).unwrap(), v2_b);
        assert_eq!(
            exec.drive(store.open_listed(top_v2_meta).read(0..16384, None))
                .unwrap(),
            v2_b
        );

        // Also confirm `path_delim` refreshed during step 2's `list(None)` stays valid and
        // `check_at_rest` passes cleanly.
        assert_eq!(
            exec.drive(store.open_listed(v1_delim_meta).read(0..8192, None))
                .unwrap(),
            v1_b
        );
        AtRestCheck::verify(&store);
    });
}

#[test]
fn hostile_executor_waker_lock_and_last_handle_drop_sweep() {
    TestSchedule::once(|| {
        // 1. Cold miss, warm RAM hit, warm disk hit, DiskWriter queue backpressure (`queue_depth=1`),
        //    and `shutdown().await` all driven under `HostileExecutor`'s held task lock.
        let dir = CacheDirectory::new();
        let chaos = ChaosObjectStore::new(0x4057_11E0);
        let exec = HostileExecutor::new();

        let p_ram = Path::from("hostile/ram.bin");
        let ram_bytes = VersionCatalog::encode_payload(0, 1, MIB as usize);
        chaos.write_behind(&p_ram, ram_bytes.clone());

        let ram_store = dir
            .holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(2 * MIB)
                    .with_disk_file(dir.path().join("ram.cache"), 2 * MIB)
                    .with_direct_io(false)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory)),
            )
            .build()
            .unwrap();
        // Cold miss -> warm RAM hit.
        assert_eq!(
            exec.drive(ram_store.get_range(&p_ram, 0..MIB)).unwrap(),
            ram_bytes
        );
        chaos.take_requests();
        assert_eq!(
            exec.drive(ram_store.get_range(&p_ram, 0..MIB)).unwrap(),
            ram_bytes
        );
        assert!(chaos.take_requests().is_empty(), "warm RAM hit");
        exec.drive(ram_store.shutdown()).unwrap();
        drop(ram_store);

        // Disk tier with `queue_depth = 1` (`max_batch = 1`): streaming a 4 MiB object lands 4
        // blocks back-to-back into a 1-slot `DiskQueue`, exercising `waiting_landings` backpressure,
        // warm disk read wakeup from `IoWorker`, and `shutdown().await`.
        let p_disk = Path::from("hostile/disk-backpressure.bin");
        let disk_bytes = VersionCatalog::encode_payload(1, 2, 4 * MIB as usize);
        chaos.write_behind(&p_disk, disk_bytes.clone());

        let disk_store = dir
            .holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(MIB)
                    .with_disk_file(dir.path().join("disk.cache"), 6 * MIB)
                    .with_log_file(dir.path().join("disk.log"))
                    .with_queue_depth(1)
                    .with_direct_io(false)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk)),
            )
            .build()
            .unwrap();
        assert_eq!(
            exec.drive(disk_store.get_range(&p_disk, 0..(4 * MIB)))
                .unwrap(),
            disk_bytes
        );
        disk_store
            .cache_store()
            .owned()
            .unwrap()
            .wait_for_disk_writes();
        chaos.take_requests();
        // Warm disk hit wakes `HostileExecutor` from `IoWorker` completion relay.
        assert_eq!(
            exec.drive(disk_store.get_range(&p_disk, 0..(4 * MIB)))
                .unwrap(),
            disk_bytes
        );
        assert!(chaos.take_requests().is_empty(), "warm disk hit");
        exec.drive(disk_store.shutdown()).unwrap();
        assert!(exec.clone_count() > 0 && exec.wake_count() > 0 && exec.drop_count() > 0);
        drop(disk_store);

        // 2. Contended `GetQueue` (`bytes_in_flight = 1 MiB` < concurrent 1 MiB reads):
        //    mid-wait `cancel_after_polls(1)` & `(2)` under held task lock + turn handoff to a
        //    live sibling waiter.
        let p_q0 = Path::from("hostile/q0.bin");
        let p_q1 = Path::from("hostile/q1.bin");
        let p_q2 = Path::from("hostile/q2.bin");
        let q_bytes = VersionCatalog::encode_payload(2, 3, MIB as usize);
        for p in [&p_q0, &p_q1, &p_q2] {
            chaos.write_behind(p, q_bytes.clone());
        }
        // Head/warm metadata first so subsequent `get_range` enters `GetQueue` immediately.
        let queue_store = dir
            .holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(4 * MIB)
                    .with_network_rate(MIB, Duration::from_secs(1))
                    .with_waiting_gets_merged(0),
            )
            .build()
            .unwrap();
        for p in [&p_q0, &p_q1, &p_q2] {
            let _ = exec.drive(queue_store.head(p)).unwrap();
        }

        let (entered_rx, release_tx) = chaos.gate_next_get();
        let holder_store = queue_store.clone();
        let p_q0_bg = p_q0.clone();
        let holder = thread::spawn(move || {
            let holder_exec = HostileExecutor::new();
            holder_exec.drive(holder_store.get_range(&p_q0_bg, 0..MIB))
        });
        entered_rx.recv().unwrap();

        // `GetQueue` (cap = 1 MiB) is now saturated by `p_q0`: cancel `p_q1` mid-wait after 1 poll
        // and after 2 polls (exercising displaced-waker drop + cancellation under held task lock).
        assert!(
            exec.cancel_after_polls(queue_store.get_range(&p_q1, 0..MIB), 1)
                .is_none()
        );
        assert!(
            exec.cancel_after_polls(queue_store.get_range(&p_q1, 0..MIB), 2)
                .is_none()
        );

        // Park a live waiter on `p_q2`, then release `p_q0` to verify turn handoff wakes `p_q2`.
        let (parked_tx, parked_rx) = mpsc::channel();
        let waiter_store = queue_store.clone();
        let p_q2_bg = p_q2.clone();
        let waiter = thread::spawn(move || {
            let waiter_exec = HostileExecutor::new();
            let mut fut = Box::pin(waiter_store.get_range(&p_q2_bg, 0..MIB));
            let mut signaled = false;
            waiter_exec.drive(poll_fn(|cx| {
                let poll = fut.as_mut().poll(cx);
                if poll.is_pending() && !signaled {
                    signaled = true;
                    let _ = parked_tx.send(());
                }
                poll
            }))
        });
        parked_rx.recv().unwrap();
        let _ = release_tx.send(());
        assert_eq!(holder.join().unwrap().unwrap(), q_bytes);
        assert_eq!(waiter.join().unwrap().unwrap(), q_bytes);
        drop(queue_store);

        // 3. Shared-mode `owner` + `client` concurrent reads, `cancel_after_polls(1)` mid-RPC
        //    (`CR-D-43`), and dropping the FINAL `client` AND FINAL `owner` handle inside
        //    `HostileExecutor::arm_on_wake` while holding the task lock!
        let shared_dir = CacheDirectory::new();
        #[cfg(feature = "shuttle")]
        let transport = crate::cache::cache_stores::TestTransport::default();
        let build_shared = || {
            let builder = shared_dir.holding(
                T4Caching::builder(Arc::clone(&chaos) as Arc<dyn ObjectStore>)
                    .with_memory_capacity(2 * MIB)
                    .with_disk_file(shared_dir.path().join("shared-hostile.cache"), 4 * MIB)
                    .with_log_file(shared_dir.path().join("shared-hostile.log"))
                    .with_direct_io(false)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .with_multiprocess_sharing(),
            );
            #[cfg(feature = "shuttle")]
            let builder = builder.with_test_transport(transport.clone());
            builder.build().unwrap()
        };

        let owner = build_shared();
        let client = build_shared();
        assert!(owner.cache_store().owned().is_some());
        assert!(client.cache_store().owner_connection().is_some());

        let p_shared = Path::from("hostile/shared-rpc.bin");
        let p_inflight = Path::from("hostile/shared-inflight.bin");
        let shared_bytes = VersionCatalog::encode_payload(3, 4, MIB as usize);
        chaos.write_behind(&p_shared, shared_bytes.clone());
        chaos.write_behind(&p_inflight, shared_bytes.clone());

        // Warm `p_shared` on disk in `owner`, then run concurrent `owner` + `client` reads.
        assert_eq!(
            exec.drive(owner.get_range(&p_shared, 0..MIB)).unwrap(),
            shared_bytes
        );
        owner.cache_store().owned().unwrap().wait_for_disk_writes();
        let _ = exec.drive(client.head(&p_shared)).unwrap();
        let _ = exec.drive(owner.head(&p_inflight)).unwrap();
        let _ = exec.drive(client.head(&p_inflight)).unwrap();

        let owner_bg = owner.clone();
        let p_shared_o = p_shared.clone();
        let t_owner = thread::spawn(move || {
            HostileExecutor::new().drive(owner_bg.get_range(&p_shared_o, 0..MIB))
        });
        let client_bg = client.clone();
        let p_shared_c = p_shared.clone();
        let t_client = thread::spawn(move || {
            HostileExecutor::new().drive(client_bg.get_range(&p_shared_c, 0..MIB))
        });
        assert_eq!(t_owner.join().unwrap().unwrap(), shared_bytes);
        assert_eq!(t_client.join().unwrap().unwrap(), shared_bytes);

        // Mid-RPC `cancel_after_polls(1)` (`CR-D-43`): park `owner`'s fetch on `p_inflight` so
        // `client`'s read blocks on an in-flight owner RPC, then cancel `client`'s read under the
        // held task lock after 1 poll.
        let (inf_entered_rx, inf_release_tx) = chaos.gate_next_get();
        let owner_fetcher = owner.clone();
        let p_inf_o = p_inflight.clone();
        let owner_fetch_job = thread::spawn(move || {
            HostileExecutor::new().drive(owner_fetcher.get_range(&p_inf_o, 0..MIB))
        });
        inf_entered_rx.recv().unwrap();
        assert!(
            exec.cancel_after_polls(client.get_range(&p_inflight, 0..MIB), 1)
                .is_none()
        );
        let _ = inf_release_tx.send(());
        assert_eq!(owner_fetch_job.join().unwrap().unwrap(), shared_bytes);
        owner.cache_store().owned().unwrap().wait_for_disk_writes();

        // 3a. Drop the FINAL `client` handle (`OwnerConnection::drop`) inside `arm_on_wake` while
        //     `HostileExecutor` holds the task lock!
        let weak_client_store = Arc::downgrade(&client.cache_store());
        let client_dropped_in_wake = Arc::new(AtomicBool::new(false));
        let p_client_drop = Path::from("hostile/client-final-drop.bin");
        chaos.write_behind(&p_client_drop, shared_bytes.clone());
        let _ = exec.drive(client.head(&p_client_drop)).unwrap();

        let (c_entered_rx, c_release_tx) = chaos.gate_next_get();
        let owner_holder = owner.clone();
        let p_cd_owner = p_client_drop.clone();
        let owner_gate_job = thread::spawn(move || {
            HostileExecutor::new().drive(owner_holder.get_range(&p_cd_owner, 0..MIB))
        });
        c_entered_rx.recv().unwrap();

        let client_wake_exec = HostileExecutor::new();
        let client_wake_arm = client_wake_exec.clone();
        // Move the sole remaining `client` clone into `DroppableFutureSlot` so `slot_state.drop_now()`
        // inside `arm_on_wake` drops the last reference to `client`!
        let in_poll = Arc::new(AtomicBool::new(false));
        let in_poll_bg = Arc::clone(&in_poll);
        let (mut client_slot_fut, client_slot_state) =
            DroppableFutureSlot::new(Box::pin(async move {
                client.get_range(&p_client_drop, 0..MIB).await
            }));
        assert!(weak_client_store.upgrade().is_some());
        let client_drive_job = thread::spawn(move || {
            client_wake_exec.drive(poll_fn(|cx| {
                in_poll_bg.store(true, Ordering::Release);
                let poll = Pin::new(&mut client_slot_fut).poll(cx);
                in_poll_bg.store(false, Ordering::Release);
                poll
            }))
        });
        wait_until(
            || {
                owner.cache_store().owned().unwrap().waiting_reads() == 1
                    && !in_poll.load(Ordering::Acquire)
            },
            "client read parked on owner in-flight claim after WaitingCall spin",
        );
        {
            // Arm `on_wake` once `client` has completed `StartRead`/`TakeGets` and is parked on
            // `Finish`, so the `OwnerFrame::Served` wakeup on `t4-client-reader` drops the final
            // `client` handle (`OwnerConnection::drop`) under the held task lock.
            let weak_check = weak_client_store.clone();
            let flag = Arc::clone(&client_dropped_in_wake);
            client_wake_arm.arm_on_wake(move || {
                client_slot_state.drop_now();
                flag.store(weak_check.upgrade().is_none(), Ordering::Release);
            });
        }
        let _ = c_release_tx.send(());
        assert_eq!(owner_gate_job.join().unwrap().unwrap(), shared_bytes);
        assert!(
            client_drive_job.join().unwrap().is_none(),
            "client future must be dropped inside arm_on_wake"
        );
        assert!(
            client_dropped_in_wake.load(Ordering::Acquire),
            "final client CacheStore/OwnerConnection must hit refcount 0 inside arm_on_wake"
        );

        // 3b. Drop the FINAL `owner` handle (`OwnerListener::drop` + `ObjectCache::drop`) inside
        //     `arm_on_wake` while `HostileExecutor` holds the task lock!
        //     Drop `owner` so `shared-hostile.log` seals `p_shared` on disk, then reopen as sole
        //     owner (cold RAM, warm disk) so `get_range(&p_shared)` suspends on `IoWorker` disk
        //     read and drops the final owner handle inside the disk-read wakeup callback.
        AtRestCheck::verify(&owner);
        drop(owner);

        let reopened_owner = build_shared();
        let _ = exec.drive(reopened_owner.head(&p_shared)).unwrap();
        let weak_reopened = Arc::downgrade(&reopened_owner.cache_store());
        let owner_dropped_in_wake = Arc::new(AtomicBool::new(false));
        let owner_wake_exec = HostileExecutor::new();
        let (reopened_slot_fut, reopened_slot_state) =
            DroppableFutureSlot::new(Box::pin(async move {
                reopened_owner.get_range(&p_shared, 0..MIB).await
            }));
        assert!(weak_reopened.upgrade().is_some());
        {
            let weak_check = weak_reopened.clone();
            let flag = Arc::clone(&owner_dropped_in_wake);
            owner_wake_exec.arm_on_wake(move || {
                reopened_slot_state.drop_now();
                flag.store(weak_check.upgrade().is_none(), Ordering::Release);
            });
        }
        let outcome = owner_wake_exec.drive(reopened_slot_fut);
        assert!(
            outcome.is_none(),
            "warm disk read on reopened owner must wake from IoWorker and drop final owner in arm_on_wake"
        );
        assert!(
            owner_dropped_in_wake.load(Ordering::Acquire),
            "final owner CacheStore/OwnerListener/ObjectCache must hit refcount 0 inside arm_on_wake"
        );
    });
}
