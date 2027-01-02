#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
#[cfg(feature = "__fuzz")]
use std::time::Duration;

use arbtest::arbitrary::Arbitrary;
use arbtest::arbitrary::Unstructured;
use arbtest::arbitrary::{self};
use arbtest::arbtest;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::TryStreamExt;
use futures_util::future::join_all;
use futures_util::stream;
use pollster::block_on;
use t4::ObjectVersion;
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteFile;
use t4::RemoteResult;
use t4::RemoteStorage;
#[cfg(unix)]
use t4::policy::Admit;
#[cfg(unix)]
use t4::policy::FixedPlacementPolicy;
use t4::policy::ReadIntent;
use t4_models::BLOCK_SIZE;
use t4_models::ByteRange;
use t4_models::ByteScript;
use t4_models::FileSize;
use t4_models::ObjectContent;
use t4_models::PageAlignment;
use t4_models::TierConfig;

use super::PropertyBudget;
#[cfg(feature = "object-store")]
use super::equivalence::scripted_policies;
#[cfg(not(feature = "object-store"))]
#[path = "../support/equivalence/scripted_policies.rs"]
#[allow(
    dead_code,
    reason = "Only the object store harness uses scripted read plans."
)]
mod scripted_policies;
use scripted_policies::CacheCounters;
use scripted_policies::PickableChunks;
use scripted_policies::ScriptedPolicy;
use scripted_policies::SpillMode;

#[derive(Clone, Copy, Debug)]
enum RemoteContent {
    Pattern(ObjectContent),
    Overflow,
}

impl RemoteContent {
    const PIECES: usize = 16_385;
    const BYTE: u8 = 0x5a;

    fn new(id: u64, size: u64) -> Self {
        Self::Pattern(ObjectContent::new(id, size))
    }

    fn overflow_pieces() -> impl Iterator<Item = Bytes> {
        std::iter::repeat_n(Bytes::from_static(&[Self::BYTE]), Self::PIECES)
    }

    fn size(self) -> u64 {
        match self {
            Self::Pattern(content) => content.size(),
            Self::Overflow => Self::PIECES as u64,
        }
    }

    fn bytes(self, range: Range<u64>) -> Vec<u8> {
        match self {
            Self::Pattern(content) => content.bytes(range),
            Self::Overflow => vec![Self::BYTE; (range.end - range.start) as usize],
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum PieceShape {
    Normal,
    Empty,
    MetadataOnlyOverflow,
}

#[derive(Clone, Debug)]
struct RemoteHandleSpec {
    path: String,
    version: ObjectVersion,
    content: RemoteContent,
}

impl RemoteHandleSpec {
    /// The path and tag limits of [`ObjectVersion`].
    fn is_cacheable(&self) -> bool {
        match &self.version {
            ObjectVersion::Tag(tag) => self.path.len() <= 1024 && tag.len() <= 1024,
            ObjectVersion::Immutable => self.path.len() < 1024,
            ObjectVersion::Uncached => false,
        }
    }
}

/// The cacheable versions that the log can name. A read that can cache a block adds its
/// version, and so does a commit that leaves its version known. A commit removes every other
/// version of its path. Invalidation removes all versions in its scope.
#[derive(Default)]
struct LoggedVersions {
    versions: HashSet<(String, ObjectVersion, u64)>,
}

impl LoggedVersions {
    fn identity(spec: &RemoteHandleSpec) -> (String, ObjectVersion, u64) {
        (spec.path.clone(), spec.version.clone(), spec.content.size())
    }

    fn add(&mut self, spec: &RemoteHandleSpec) {
        if spec.is_cacheable() {
            self.versions.insert(Self::identity(spec));
        }
    }

    /// A commit of `spec` retires every other version of its path.
    fn retire_others(&mut self, spec: &RemoteHandleSpec) {
        let committed = Self::identity(spec);
        self.versions
            .retain(|version| version.0 != committed.0 || *version == committed);
    }

    fn names(&self, spec: &RemoteHandleSpec) -> bool {
        self.versions.contains(&Self::identity(spec))
    }
}

#[derive(Clone, Debug)]
enum RemotePolicyMode {
    Clock,
    SpilloverScripted { script: Vec<u8>, spill: SpillMode },
}

#[derive(Clone, Copy, Debug)]
enum AdmitTarget {
    SameSize {
        slot: usize,
    },
    ReadmitTag {
        slot: usize,
    },
    VersionV3Alpha {
        slot: usize,
    },
    VersionV3Beta,
    /// Writes new bytes of a new size to any handle. A tagged handle gets a new tag.
    Resized {
        slot: usize,
        size: u64,
    },
}

#[derive(Clone, Debug)]
struct RemoteRequest {
    actor: usize,
    handle: usize,
    range: Range<u64>,
}

#[derive(Clone, Debug)]
enum RemoteOp {
    Read {
        request: RemoteRequest,
        intent: Option<ReadIntent>,
        retain_pin: bool,
    },
    TryReadMemory {
        request: RemoteRequest,
        retain_pin: bool,
    },
    ConcurrentReads {
        reads: [RemoteRequest; 3],
    },
    KnownSize {
        actor: usize,
        handle: usize,
    },
    AdmitCommitted {
        actor: usize,
        target: AdmitTarget,
        shape: PieceShape,
        pieces: u8,
        split_seed: u8,
    },
    Invalidate {
        actor: usize,
        handle: usize,
        all: bool,
        regionless: bool,
        cancel_after: Option<u8>,
    },
    CancelRead {
        request: RemoteRequest,
        polls: u8,
    },
    #[cfg(unix)]
    ShutdownAndReopen,
    #[cfg(unix)]
    ShutdownOwnerAndTakeover,
    ReleasePins,
}

#[derive(Clone, Debug)]
struct RemoteScenario {
    zero_copy_min_bytes: usize,
    bypass_below: u64,
    merged_up_to: Option<u64>,
    shared: bool,
    memory_blocks: u64,
    #[cfg(unix)]
    disk_blocks: Option<u64>,
    #[cfg(unix)]
    with_log: bool,
    max_paths: Option<usize>,
    small_log: bool,
    policy: RemotePolicyMode,
    handles: Vec<RemoteHandleSpec>,
    alpha_v3_content: RemoteContent,
    beta_v3_content: RemoteContent,
    ops: Vec<RemoteOp>,
}

impl RemoteScenario {
    fn arbitrary_range(u: &mut Unstructured<'_>) -> arbitrary::Result<Range<u64>> {
        if u.choose_index(16)? == 0 {
            let start = if u.arbitrary()? {
                u64::MAX - u.int_in_range(0..=4096)?
            } else {
                u.int_in_range(1..=3 * BLOCK_SIZE)?
            };
            let delta = u.int_in_range(1..=start)?;
            return Ok(start..start - delta);
        }
        ByteRange::arbitrary_bounded_within(u, 3)
    }

    fn arbitrary_intent(u: &mut Unstructured<'_>) -> arbitrary::Result<Option<ReadIntent>> {
        Ok(match u.int_in_range(0u8..=3)? {
            0 => None,
            1 => Some(ReadIntent::Latency),
            2 => Some(ReadIntent::Throughput),
            _ => Some(ReadIntent::Warm),
        })
    }

    #[cfg(unix)]
    fn requests_disk(&self) -> bool {
        self.disk_blocks.is_some()
    }

    /// A bounded path table can evict a path that the log still names. A read of that version
    /// adopts the path again and can evict another path.
    fn log_can_readopt(&self) -> bool {
        #[cfg(unix)]
        let logged = self.requests_disk() && self.with_log;
        #[cfg(not(unix))]
        let logged = false;
        logged && self.max_paths.is_some()
    }

    /// Reports whether `actor` commits a new size to a handle that `wanted` accepts.
    #[cfg(unix)]
    fn resizes(&self, actor: usize, wanted: impl Fn(&RemoteHandleSpec) -> bool) -> bool {
        self.ops.iter().any(|op| {
            matches!(
                op,
                RemoteOp::AdmitCommitted {
                    actor: by,
                    target: AdmitTarget::Resized { slot, .. },
                    ..
                } if *by == actor && wanted(&self.handles[*slot])
            )
        })
    }
}

impl<'a> Arbitrary<'a> for RemoteScenario {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        // Small memory pools (1 or 2 blocks) force CallerPins copy fallback and disk spillover.
        // The high bits select the shared mode and the CLOCK bypass threshold. A shared owner
        // runs either policy.
        let memory = u.arbitrary::<u8>()?;
        let memory_blocks = 1 + u64::from(memory % 2);
        let zero_copy_min_bytes = TierConfig::ZERO_COPY_THRESHOLDS[usize::from((memory >> 1) % 8)];
        let disk_blocks = if u.arbitrary()? {
            Some(u.int_in_range(2u64..=4)?)
        } else {
            None
        };
        let policy = if u.arbitrary()? {
            RemotePolicyMode::Clock
        } else {
            let spill = match u.choose_index(3)? {
                0 => SpillMode::Never,
                1 => SpillMode::WhenDiskAvailable,
                _ => SpillMode::Scripted,
            };
            RemotePolicyMode::SpilloverScripted {
                script: u.arbitrary()?,
                spill,
            }
        };

        let clock = matches!(policy, RemotePolicyMode::Clock);
        let shared = cfg!(unix) && disk_blocks.is_some() && memory & 16 != 0;
        let bypass_below = match memory >> 5 {
            5 | 6 if clock => 8 << 10,
            7 if clock => 64 << 10,
            _ => 0,
        };

        // Slot 5 can receive a new tag or repeat its current tag and bytes.
        let templates = [
            ("alpha", ObjectVersion::Immutable),
            ("alpha", "v1".into()),
            ("alpha", "v2".into()),
            ("beta", ObjectVersion::Uncached),
            ("beta", "v1".into()),
            ("alpha", "".into()),
            ("dir/\0part.parquet", ObjectVersion::Immutable),
            ("dir/\0part.parquet", "".into()),
        ];
        let mut handles = Vec::with_capacity(templates.len());
        for (idx, (path, version)) in templates.into_iter().enumerate() {
            let size = FileSize::arbitrary_within(u, 3)?.bytes();
            handles.push(RemoteHandleSpec {
                path: path.to_owned(),
                version,
                content: RemoteContent::new((idx as u64) + 1, size),
            });
        }
        for len in 1023..=1025 {
            for (path, version) in [
                ("p".repeat(len), ObjectVersion::Immutable),
                ("p".repeat(len), "".into()),
                (
                    "long-version".to_owned(),
                    ObjectVersion::Tag("v".repeat(len)),
                ),
            ] {
                handles.push(RemoteHandleSpec {
                    path,
                    version,
                    content: RemoteContent::new(
                        1 + handles.len() as u64,
                        FileSize::arbitrary_within(u, 3)?.bytes(),
                    ),
                });
            }
        }
        let alpha_v3_content = RemoteContent::new(101, FileSize::arbitrary_within(u, 3)?.bytes());
        let beta_v3_content = RemoteContent::new(102, FileSize::arbitrary_within(u, 3)?.bytes());

        let op_count = u.int_in_range(6usize..=18)?;
        let mut ops = Vec::with_capacity(op_count);
        let actor = |u: &mut Unstructured<'_>| -> arbitrary::Result<_> {
            Ok(usize::from(shared && u.arbitrary()?))
        };
        let request = |u: &mut Unstructured<'_>| -> arbitrary::Result<_> {
            Ok(RemoteRequest {
                actor: actor(u)?,
                handle: u.choose_index(handles.len())?,
                range: Self::arbitrary_range(u)?,
            })
        };
        // Pair a warm tag with a cold sibling before unrelated commits can evict either.
        if shared || bypass_below > 0 {
            let slot = u.int_in_range(1..=2)?;
            let len = u.int_in_range(1..=bypass_below.max(4096) - 1)?;
            ops.push(RemoteOp::Read {
                request: RemoteRequest {
                    actor: actor(u)?,
                    handle: slot,
                    range: 0..len,
                },
                intent: Some(ReadIntent::Warm),
                retain_pin: false,
            });
            if bypass_below > 0 {
                ops.push(RemoteOp::Read {
                    request: RemoteRequest {
                        actor: actor(u)?,
                        handle: 3 - slot,
                        range: 0..len,
                    },
                    intent: *u.choose(&[
                        None,
                        Some(ReadIntent::Latency),
                        Some(ReadIntent::Throughput),
                    ])?,
                    retain_pin: false,
                });
            }
            if shared {
                ops.push(RemoteOp::AdmitCommitted {
                    actor: 1,
                    target: AdmitTarget::VersionV3Alpha { slot },
                    shape: *u.choose(&[
                        PieceShape::Empty,
                        PieceShape::Normal,
                        PieceShape::MetadataOnlyOverflow,
                    ])?,
                    pieces: u.int_in_range(1..=5)?,
                    split_seed: u.arbitrary()?,
                });
            }
        }
        for _ in 0..op_count {
            let choice_count = 12 + usize::from(cfg!(unix)) + usize::from(shared);
            let op = match u.choose_index(choice_count)? {
                0..=3 => RemoteOp::Read {
                    request: request(u)?,
                    intent: Self::arbitrary_intent(u)?,
                    retain_pin: u.arbitrary()?,
                },
                4 | 5 => RemoteOp::TryReadMemory {
                    request: request(u)?,
                    retain_pin: u.arbitrary()?,
                },
                6 => RemoteOp::ConcurrentReads {
                    reads: [request(u)?, request(u)?, request(u)?],
                },
                7 | 8 => {
                    let target = match u.choose_index(8)? {
                        index @ 0..=2 => AdmitTarget::SameSize {
                            slot: [0, 3, 5][index],
                        },
                        3 => AdmitTarget::VersionV3Alpha {
                            slot: u.int_in_range(1usize..=2)?,
                        },
                        4 => AdmitTarget::VersionV3Beta,
                        5 => AdmitTarget::ReadmitTag { slot: 5 },
                        _ => AdmitTarget::Resized {
                            slot: u.choose_index(handles.len())?,
                            size: FileSize::arbitrary_within(u, 3)?.bytes(),
                        },
                    };
                    RemoteOp::AdmitCommitted {
                        actor: actor(u)?,
                        target,
                        shape: match target {
                            AdmitTarget::SameSize { .. }
                            | AdmitTarget::ReadmitTag { .. }
                            | AdmitTarget::Resized { .. } => PieceShape::Normal,
                            _ => *u.choose(&[
                                PieceShape::Normal,
                                PieceShape::Empty,
                                PieceShape::MetadataOnlyOverflow,
                            ])?,
                        },
                        pieces: u.int_in_range(1u8..=5)?,
                        split_seed: u.arbitrary()?,
                    }
                }
                9 => RemoteOp::CancelRead {
                    request: request(u)?,
                    polls: u.int_in_range(1u8..=3)?,
                },
                11 => RemoteOp::KnownSize {
                    actor: actor(u)?,
                    handle: u.choose_index(handles.len())?,
                },
                #[cfg(unix)]
                12 => RemoteOp::ShutdownAndReopen,
                #[cfg(unix)]
                13 => RemoteOp::ShutdownOwnerAndTakeover,
                _ => RemoteOp::ReleasePins,
            };
            ops.push(op);
        }

        // Draw the original scenario first so new operations cannot change its configuration.
        let mut scenario = Self {
            zero_copy_min_bytes,
            shared,
            bypass_below,
            merged_up_to: *u.choose(&[None, Some(0), Some(128 << 10), Some(1 << 20)])?,
            memory_blocks,
            #[cfg(unix)]
            disk_blocks,
            #[cfg(unix)]
            with_log: u.choose_index(3)? != 0,
            max_paths: u.arbitrary::<bool>()?.then_some(u.int_in_range(1..=3)?),
            small_log: u.arbitrary()?,
            policy,
            handles,
            alpha_v3_content,
            beta_v3_content,
            ops,
        };
        // Slot 5 preserves the original 12 histories on Unix and non-Unix targets.
        // A second invalidation can follow a refill.
        if u.choose_index(8)? == 5 {
            for _ in 0..u.int_in_range(1..=2)? {
                let at = u.int_in_range(0..=scenario.ops.len())?;
                let actor = actor(u)?;
                scenario.ops.insert(
                    at,
                    RemoteOp::Invalidate {
                        actor,
                        handle: u.choose_index(scenario.handles.len())?,
                        all: u.arbitrary()?,
                        regionless: actor == 1 && u.arbitrary()?,
                        cancel_after: u.arbitrary::<bool>()?.then_some(u.int_in_range(1..=3)?),
                    },
                );
            }
        }
        Ok(scenario)
    }
}

struct RemoteVersion {
    content: RemoteContent,
    can_refill: bool,
    retired: bool,
    superseded: bool,
}

pub(super) struct VersionedRemoteSource {
    entries: Mutex<BTreeMap<(String, Option<String>), RemoteVersion>>,
    chunk_script: ByteScript,
    get_count: AtomicUsize,
}

impl VersionedRemoteSource {
    fn new(handles: &[RemoteHandleSpec], script: Vec<u8>) -> Arc<Self> {
        let entries = handles
            .iter()
            .map(|spec| {
                (
                    (spec.path.clone(), spec.version.as_tag().map(str::to_owned)),
                    RemoteVersion {
                        content: spec.content,
                        can_refill: spec.version.is_cached(),
                        retired: false,
                        superseded: false,
                    },
                )
            })
            .collect();
        Arc::new(Self {
            entries: Mutex::new(entries),
            get_count: Default::default(),
            chunk_script: ByteScript::new(script),
        })
    }

    fn register(&self, path: String, version: &ObjectVersion, content: RemoteContent) {
        self.invalidate(Some(&path));
        self.entries.lock().unwrap().insert(
            (path, version.as_tag().map(str::to_owned)),
            RemoteVersion {
                content,
                can_refill: version.is_cached(),
                // An uncached write also retires the immutable key for this path.
                retired: !version.is_cached(),
                superseded: !version.is_cached(),
            },
        );
    }

    fn invalidate(&self, path: Option<&str>) {
        for ((key, _), entry) in self.entries.lock().unwrap().iter_mut() {
            if path.is_none_or(|path| path == key) {
                entry.retired = true;
                entry.superseded = true;
            }
        }
    }

    #[cfg(unix)]
    fn retired(&self) -> Vec<RemoteHandleSpec> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, entry)| entry.retired && entry.content.size() > 0)
            .map(|((path, version), entry)| RemoteHandleSpec {
                path: path.clone(),
                version: version
                    .clone()
                    .map_or(ObjectVersion::Immutable, ObjectVersion::Tag),
                content: entry.content,
            })
            .collect()
    }

    #[cfg(unix)]
    fn open_logged_cache(self: &Arc<Self>, dir: &tempfile::TempDir) -> RemoteCache {
        RemoteCache::builder(Arc::<VersionedRemoteSource>::clone(self))
            .with_memory_capacity(2 * BLOCK_SIZE)
            .with_disk_file(dir.path().join("cache"), 4 * BLOCK_SIZE)
            .with_log_file(dir.path().join("log"))
            .with_max_log_bytes(512)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    }

    fn get_count(&self) -> usize {
        self.get_count.load(Ordering::Relaxed)
    }

    /// Reports whether a commit or an invalidation retired the key of `file`.
    fn is_superseded(&self, file: &RemoteFile) -> bool {
        let key = (file.path().to_owned(), file.version().map(str::to_owned));
        self.entries.lock().unwrap()[&key].superseded
    }

    #[cfg(unix)]
    async fn check_retired(&self, cache: &RemoteCache) {
        for spec in self.retired() {
            // This explicit probe can refill the immutable key even for an uncached handle.
            let key = (spec.path.clone(), spec.version.as_tag().map(str::to_owned));
            let old = cache.open(spec.path, spec.version, spec.content.size());
            let before = self.get_count();
            let bytes = old.read(0..1, None).await.unwrap();
            assert_eq!(bytes.as_ref(), spec.content.bytes(0..1));
            assert!(
                self.get_count() > before,
                "replayed a retired block for {}",
                old.path()
            );
            self.entries.lock().unwrap().get_mut(&key).unwrap().retired = false;
        }
    }

    pub(super) async fn yield_once() {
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

#[async_trait]
impl RemoteStorage for VersionedRemoteSource {
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        self.get_count.fetch_add(1, Ordering::Relaxed);
        let content = self
            .entries
            .lock()
            .unwrap()
            .get_mut(&(path.to_owned(), version.map(str::to_owned)))
            .map(|entry| {
                // Only a fetch of this key's first block can repopulate the replay probe.
                // This also covers concurrent reads and reads canceled after the GET.
                if entry.can_refill {
                    entry.superseded = false;
                }
                if entry.can_refill && range.start == 0 {
                    entry.retired = false;
                }
                entry.content
            })
            .ok_or_else(|| format!("unknown object ({path:?}, {version:?})"))?;
        let all = Bytes::from(content.bytes(range));
        let pieces_count = usize::from(self.chunk_script.next_byte() % 3) + 1;
        if pieces_count == 1 || all.len() <= 1 {
            return Ok(Box::pin(stream::iter([Ok(all)])));
        }
        let mut rest = all;
        let mut pieces = Vec::with_capacity(pieces_count);
        for remaining in (1..=pieces_count).rev() {
            if remaining == 1 || rest.is_empty() {
                if !rest.is_empty() {
                    pieces.push(rest);
                }
                break;
            }
            let cut = (rest.len() / remaining).max(1);
            pieces.push(rest.split_to(cut));
        }
        Ok(Box::pin(stream::unfold(
            (pieces.into_iter(), 0usize),
            |(mut iter, idx)| async move {
                if idx == 1 {
                    Self::yield_once().await;
                }
                let piece = iter.next()?;
                Some((Ok(piece), (iter, idx + 1)))
            },
        )))
    }
}

struct HeldSlice {
    bytes: Bytes,
    content: RemoteContent,
    range: Range<u64>,
}

impl HeldSlice {
    fn verify_intact(&self) {
        assert_eq!(
            self.bytes.as_ref(),
            &self.content.bytes(self.range.clone())[..],
            "retained caller-pinned slice was corrupted after subsequent cache activity"
        );
        PageAlignment::assert_offset(
            &self.bytes,
            self.range.start,
            "retained caller-pinned slice",
        );
    }
}

// Each cache keeps its own network counters, even when a client takes ownership.
struct ActorSource {
    origin: Arc<VersionedRemoteSource>,
    counters: Arc<CacheCounters>,
}

#[async_trait]
impl RemoteStorage for ActorSource {
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        self.counters.start_get();
        let stream = self.origin.get(path, version, range).await?;
        let counters = Arc::clone(&self.counters);
        Ok(Box::pin(
            stream.inspect_ok(move |piece| counters.receive(piece)),
        ))
    }
}

struct RemoteActor {
    counters: Arc<CacheCounters>,
    pickable: Arc<PickableChunks>,
    cache: RemoteCache,
    files: Vec<(RemoteFile, RemoteContent)>,
    superseded: Vec<(RemoteFile, RemoteContent)>,
}

impl RemoteActor {
    fn new(
        cache: RemoteCache,
        specs: &[RemoteHandleSpec],
        counters: Arc<CacheCounters>,
        pickable: Arc<PickableChunks>,
    ) -> Self {
        let files = specs
            .iter()
            .map(|spec| {
                (
                    cache.open(&spec.path, spec.version.clone(), spec.content.size()),
                    spec.content,
                )
            })
            .collect();
        Self {
            counters,
            pickable,
            cache,
            files,
            superseded: Vec::new(),
        }
    }

    fn check_counters(&self, scripted: bool) {
        self.counters
            .check(|| self.cache.stats(), scripted.then_some(&self.pickable));
    }

    async fn check_post_shutdown_retirements(&self) {
        assert!(self.cache.stats().disk_healthy());
        for (file, _) in &self.files {
            self.cache
                .admit_committed(file.path(), ObjectVersion::Uncached, [])
                .await;
        }
        let after = self.cache.stats();
        assert!(after.disk_healthy());
        assert_eq!(
            self.cache.shutdown().await.is_ok(),
            after.persistence_healthy()
        );
        assert!(self.cache.stats().disk_healthy());
    }

    async fn known(&self, file: &RemoteFile) -> Option<u64> {
        self.cache
            .known_size(file.path(), file.object_version())
            .await
    }

    /// The answer for every open handle, in a fixed order.
    async fn known_sizes(&self) -> Vec<Option<u64>> {
        let mut sizes = Vec::new();
        for (file, _) in self.files.iter().chain(&self.superseded) {
            sizes.push(self.known(file).await);
        }
        sizes
    }
}

#[derive(Default)]
struct HeldSlices {
    retained: Vec<HeldSlice>,
    copied_below_threshold: Vec<HeldSlice>,
}

impl HeldSlices {
    fn keep(&mut self, slice: HeldSlice, threshold: usize, retain_pin: bool) {
        if !slice.bytes.is_empty() && slice.bytes.len() < threshold {
            if self.copied_below_threshold.len() < 16 {
                self.copied_below_threshold.push(slice);
            }
        } else if retain_pin && self.retained.len() < 4 {
            self.retained.push(slice);
        }
    }

    fn release_pins(&mut self) {
        for held in self.retained.drain(..) {
            held.verify_intact();
        }
    }

    /// The owner comes to rest only after its worker threads wind down and each retained
    /// slice is released: a slice can pin a chunk.
    #[cfg(feature = "__fuzz")]
    fn check_actors(&self, actors: &[RemoteActor]) {
        if let Some(client) = actors.get(1) {
            assert_eq!(
                client.cache.check_at_rest().unwrap_err(),
                "a client holds no cache: its owner does"
            );
        }
        if self.retained.is_empty() {
            RemoteHarness::assert_at_rest(&actors[0].cache);
        }
    }
}

pub(super) struct RemoteHarness;

impl RemoteHarness {
    fn make_base_builder(
        scenario: &RemoteScenario,
        source: Arc<dyn RemoteStorage>,
        pickable: &Arc<PickableChunks>,
    ) -> t4::RemoteCacheBuilder {
        let mut builder = RemoteCache::builder(source)
            .with_memory_capacity(scenario.memory_blocks * BLOCK_SIZE)
            .with_zero_copy_min_bytes(scenario.zero_copy_min_bytes)
            .with_bypass_below(scenario.bypass_below)
            .with_direct_io(false);
        if let Some(limit) = scenario.merged_up_to {
            builder = builder.with_waiting_gets_merged(limit);
        }
        if scenario.shared {
            builder = builder.with_multiprocess_sharing();
        }
        if let Some(limit) = scenario.max_paths {
            builder = builder.with_max_tracked_paths(limit);
        }
        if scenario.small_log {
            builder = builder.with_max_log_bytes(512);
        }
        if let RemotePolicyMode::SpilloverScripted { script, spill } = &scenario.policy {
            let script = script.clone();
            let spill = *spill;
            let pickable = Arc::clone(pickable);
            builder = builder.with_placement_policy(move |sizes| {
                ScriptedPolicy::new(sizes, script, pickable, spill)
            });
        }
        builder
    }

    fn split_into_pieces(mut bytes: Bytes, pieces: u8, split_seed: u8) -> Vec<Bytes> {
        let count = usize::from(pieces.clamp(1, 5));
        if count == 1 || bytes.is_empty() {
            return vec![bytes];
        }
        let mut out = Vec::with_capacity(count);
        for idx in 0..(count - 1) {
            if bytes.is_empty() {
                out.push(Bytes::new());
                continue;
            }
            let remaining_pieces = count - idx;
            let base = (bytes.len() / remaining_pieces).max(1);
            let jitter = usize::from(split_seed.wrapping_add(idx as u8 * 37)) % (base.max(1));
            let cut = (base + jitter).min(bytes.len());
            out.push(bytes.split_to(cut));
        }
        out.push(bytes);
        out
    }

    #[cfg(feature = "__fuzz")]
    pub(super) fn assert_at_rest(cache: &RemoteCache) {
        cache
            .wait_until_at_rest(Duration::from_secs(5))
            .unwrap_or_else(|error| panic!("RemoteCache failed check_at_rest: {error}"));
    }

    fn verify_read_outcome(
        actual: RemoteResult<Bytes>,
        expected: Option<Range<u64>>,
        content: &RemoteContent,
        range: &Range<u64>,
        context: &str,
    ) -> Option<HeldSlice> {
        match (actual, expected) {
            (Ok(bytes), Some(resolved)) => {
                assert_eq!(
                    bytes.as_ref(),
                    &content.bytes(resolved.clone())[..],
                    "{context} mismatch on {range:?}"
                );
                PageAlignment::assert_offset(&bytes, resolved.start, context);
                Some(HeldSlice {
                    bytes,
                    content: *content,
                    range: resolved,
                })
            }
            (Err(error), None) => {
                assert!(
                    matches!(
                        error.downcast_ref::<t4::Error>(),
                        Some(t4::Error::RangeOutOfBounds)
                    ),
                    "{context} on {range:?}: {error}"
                );
                None
            }
            (actual, expected) => panic!(
                "{context} outcome mismatch on {range:?} (size={}): actual={actual:?}, expected={expected:?}",
                content.size()
            ),
        }
    }

    async fn verify_known_sizes(actors: &[RemoteActor], source: &VersionedRemoteSource) {
        let before = source.get_count();
        // A canceled client read ends on the socket behind the blocks that it staged. The first
        // answer to the client follows that end, so the client goes first. The owner's table
        // then holds still while this check reads it in process.
        for (idx, actor) in actors.iter().enumerate().rev() {
            let mut visible_tags = BTreeMap::new();
            for (file, content) in actor.files.iter().chain(&actor.superseded) {
                let path = file.path();
                let version = file.object_version();
                let size = actor.known(file).await;
                assert_eq!(
                    actor.cache.known_size(path, &ObjectVersion::Uncached).await,
                    None
                );
                if source.is_superseded(file) {
                    assert_eq!(size, None, "superseded size for {path:?} {version:?}");
                    assert!(
                        file.try_read_memory(0..1).is_none(),
                        "superseded hit for {path:?} {version:?}"
                    );
                }
                if let Some(size) = size {
                    assert_eq!(size, content.size(), "{path:?} {version:?}");
                    if let Some(tag) = version.as_tag() {
                        assert_eq!(*visible_tags.entry(path).or_insert(tag), tag, "{path:?}");
                    }
                }
                if idx != 0 {
                    assert_eq!(
                        size,
                        actors[0].known(file).await,
                        "actors disagree on {path:?} {version:?}"
                    );
                }
            }
        }
        assert_eq!(source.get_count(), before);
    }

    fn poll_before_cancel<F: Future>(future: F, polls: u8) -> Option<F::Output> {
        let mut future = pin!(future);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..polls {
            if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
                return Some(out);
            }
        }
        None
    }

    async fn invalidate(
        owner: &RemoteActor,
        source: &VersionedRemoteSource,
        logged: &mut LoggedVersions,
        cache: &RemoteCache,
        path: Option<&str>,
        cancel_after: Option<u8>,
        settled: bool,
    ) {
        let before = owner.known_sizes().await;
        let stats = owner.cache.stats();
        let gets = source.get_count();
        let invalidate = async {
            if let Some(path) = path {
                cache.invalidate(path).await;
            } else {
                cache.invalidate_all().await;
            }
        };
        if let Some(polls) = cancel_after {
            if Self::poll_before_cancel(invalidate, polls).is_none() {
                // A live client orders its next lookup after both keys. A closed client
                // waits for the private handoff worker on the next shutdown.
                if cache.stats().mode() == t4::CacheMode::SharedDisconnected {
                    cache.shutdown().await.unwrap();
                } else {
                    let tag = ObjectVersion::Tag(String::new());
                    assert_eq!(cache.known_size(path.unwrap_or("alpha"), &tag).await, None);
                }
            }
        } else {
            invalidate.await;
        }
        // A closed client cannot send either key until reconnect. With one slot, the
        // second key overflows its queue and the client must replay a whole-cache reset.
        let path = path.filter(|key| {
            key.len() >= 1024
                || cache.stats().mode() != t4::CacheMode::SharedDisconnected
                || stats.tracked_paths_capacity() != 1
        });
        source.invalidate(path);
        logged
            .versions
            .retain(|(key, ..)| path.is_some_and(|p| p != key));
        // Only cancellation permits a second client request before the owner check.
        for ((file, _), known) in owner.files.iter().chain(&owner.superseded).zip(before) {
            if path.is_none_or(|path| file.path() == path) {
                assert_eq!(owner.known(file).await, None, "{file:?}");
                assert!(file.try_read_memory(0..1).is_none(), "{file:?}");
            } else {
                assert_eq!(owner.known(file).await, known, "{file:?}");
            }
        }
        assert_eq!(source.get_count(), gets);
        // A disk worker can finish an earlier demotion during the barrier.
        if settled || stats.disk_capacity_bytes() == 0 {
            assert_eq!(owner.cache.stats().evicted_blocks(), stats.evicted_blocks());
        }
    }

    async fn shutdown(actors: &[RemoteActor]) {
        for actor in actors.iter().rev() {
            actor.cache.shutdown().await.unwrap();
        }
    }

    /// Returns the number of cold reads that the scripted policy bypassed in full.
    fn run(scenario: &RemoteScenario) -> usize {
        let (scripted, chunk_script) = match &scenario.policy {
            RemotePolicyMode::Clock => (false, vec![1, 2, 3]),
            RemotePolicyMode::SpilloverScripted { script, .. } => (true, script.clone()),
        };
        let mut scripted_bypasses = 0;
        let source = VersionedRemoteSource::new(&scenario.handles, chunk_script);
        #[cfg(unix)]
        let dir = scenario.disk_blocks.map(|_| tempfile::tempdir().unwrap());
        let build = |specs: &[RemoteHandleSpec]| {
            let counters = Arc::new(CacheCounters::default());
            let pickable = Arc::new(PickableChunks::default());
            let origin: Arc<dyn RemoteStorage> = Arc::new(ActorSource {
                origin: Arc::clone(&source),
                counters: Arc::clone(&counters),
            });
            let builder = Self::make_base_builder(scenario, origin, &pickable);
            #[cfg(unix)]
            let builder = if let (Some(dir), Some(blocks)) = (&dir, scenario.disk_blocks) {
                let builder =
                    builder.with_disk_file(dir.path().join("remote.cache"), blocks * BLOCK_SIZE);
                if scenario.with_log {
                    builder.with_log_file(dir.path().join("remote.log"))
                } else {
                    builder
                }
            } else {
                builder
            };
            RemoteActor::new(builder.build().unwrap(), specs, counters, pickable)
        };
        let mut active_specs = scenario.handles.clone();
        let mut actors = vec![build(&active_specs)];
        if scenario.shared {
            actors.push(build(&active_specs));
        }
        let mut held = HeldSlices::default();
        let mut logged = LoggedVersions::default();
        let threshold = scenario.zero_copy_min_bytes;
        block_on(async {
            for (step, op) in scenario.ops.iter().enumerate() {
                match op {
                    RemoteOp::Read {
                        request,
                        intent,
                        retain_pin,
                    } => {
                        let actor = &actors[request.actor];
                        let (file, content) = &actor.files[request.handle];
                        let spec = &active_specs[request.handle];
                        let range = &request.range;
                        let expected = ByteRange::Bounded(range.clone()).resolve(content.size());
                        let small = expected
                            .as_ref()
                            .is_some_and(|r| r.end - r.start < scenario.bypass_below);
                        // An invalid range fails first. A small cold read bypasses every block
                        // under CLOCK. The scripted policy can bypass every block of any cold read.
                        let invalid = expected.is_none();
                        let fetches = expected.as_ref().is_some_and(|r| !r.is_empty());
                        let can_bypass = scripted || (small && *intent != Some(ReadIntent::Warm));
                        let can_cache_nothing =
                            invalid || (can_bypass && actor.known(file).await.is_none());
                        let previous = if can_cache_nothing {
                            Some((actor.known_sizes().await, actors[0].pickable.kept_reads()))
                        } else {
                            None
                        };
                        let before = source.get_count();
                        let actual = file.read(range.clone(), *intent).await;
                        if !file.object_version().is_cached() && !invalid {
                            assert!(source.get_count() > before);
                        }
                        if let Some(slice) = Self::verify_read_outcome(
                            actual,
                            expected,
                            content,
                            range,
                            "RemoteFile::read",
                        ) {
                            held.keep(slice, threshold, *retain_pin);
                        }
                        // Only the scripted policy counts. Under CLOCK the count stays at zero.
                        if let Some((previous, kept_before)) = previous
                            && actors[0].pickable.kept_reads() == kept_before
                        {
                            // The read must not commit its own path or evict another path.
                            // Only a valid read of a version that the log adopts again can do both.
                            let readopted = !invalid
                                && scenario.log_can_readopt()
                                && logged.names(spec)
                                && actor.known(file).await.is_some();
                            if !readopted {
                                assert_eq!(
                                    actor.known_sizes().await,
                                    previous,
                                    "a read that caches no block changed the known sizes: {file:?} {range:?}"
                                );
                                scripted_bypasses += usize::from(scripted && fetches);
                            }
                        } else {
                            logged.add(spec);
                            if small && *intent == Some(ReadIntent::Warm) && spec.is_cacheable() {
                                assert_eq!(
                                    actor.known(file).await,
                                    Some(file.size()),
                                    "warm read bypassed {file:?}"
                                );
                            }
                        }
                    }
                    RemoteOp::TryReadMemory {
                        request,
                        retain_pin,
                    } => {
                        let (file, content) = &actors[request.actor].files[request.handle];
                        let range = &request.range;
                        if let Some(bytes) = file.try_read_memory(range.clone()) {
                            assert!(file.object_version().is_cached());
                            let expected =
                                ByteRange::Bounded(range.clone()).resolve(content.size());
                            let slice = Self::verify_read_outcome(
                                Ok(bytes),
                                expected,
                                content,
                                range,
                                "RemoteFile::try_read_memory",
                            )
                            .unwrap();
                            held.keep(slice, threshold, *retain_pin);
                        }
                    }
                    RemoteOp::KnownSize { actor, handle } => {
                        let actor = &actors[*actor];
                        let (file, content) = &actor.files[*handle];
                        if let Some(size) = actor.known(file).await {
                            assert_eq!(size, content.size());
                        }
                    }
                    RemoteOp::ConcurrentReads { reads } => {
                        for request in reads {
                            logged.add(&active_specs[request.handle]);
                        }
                        let results = join_all(reads.iter().map(|request| {
                            let (file, _) = &actors[request.actor].files[request.handle];
                            file.read(request.range.clone(), None)
                        }))
                        .await;
                        for (request, actual) in reads.iter().zip(results) {
                            let (_, content) = &actors[request.actor].files[request.handle];
                            let range = &request.range;
                            let expected =
                                ByteRange::Bounded(range.clone()).resolve(content.size());
                            if let Some(slice) = Self::verify_read_outcome(
                                actual,
                                expected,
                                content,
                                range,
                                "RemoteFile concurrent read",
                            ) {
                                held.keep(slice, threshold, false);
                            }
                        }
                    }
                    RemoteOp::AdmitCommitted {
                        actor,
                        target,
                        shape,
                        pieces,
                        split_seed,
                    } => {
                        let RemoteActor { cache, files, .. } = &actors[*actor];
                        let (slot, path, version, content) = match *target {
                            AdmitTarget::SameSize { slot }
                            | AdmitTarget::ReadmitTag { slot }
                            | AdmitTarget::Resized { slot, .. } => {
                                let previous = &active_specs[slot];
                                // Give the old payload a chance to reach RAM or disk before replacement.
                                // A warm read caches its block below the bypass threshold too.
                                if previous.content.size() > 0 {
                                    let warm = Some(ReadIntent::Warm);
                                    let old = if previous.version.is_cached() {
                                        files[slot].0.read(0..1, warm).await.unwrap()
                                    } else {
                                        // An uncached write must displace an old immutable block.
                                        let immutable = cache.open(
                                            &previous.path,
                                            ObjectVersion::Immutable,
                                            previous.content.size(),
                                        );
                                        immutable.read(0..1, warm).await.unwrap()
                                    };
                                    assert_eq!(old.as_ref(), previous.content.bytes(0..1));
                                }
                                let mut version = previous.version.clone();
                                let mut content = previous.content;
                                let new_size = match *target {
                                    AdmitTarget::Resized { size, .. } => Some(size),
                                    AdmitTarget::SameSize { .. } => Some(content.size()),
                                    _ => None,
                                };
                                if let Some(size) = new_size {
                                    content = RemoteContent::new(200 + step as u64, size);
                                    if let Some(tag) = version.as_tag() {
                                        // A tag at the length limit keeps its length.
                                        let (revision, len) =
                                            (format!("revision-{step}-"), tag.len());
                                        version = format!("{revision:v<len$}").into();
                                    }
                                }
                                (slot, previous.path.clone(), version, content)
                            }
                            AdmitTarget::VersionV3Alpha { slot } => (
                                slot,
                                "alpha".to_owned(),
                                "v3".into(),
                                scenario.alpha_v3_content,
                            ),
                            AdmitTarget::VersionV3Beta => (
                                4usize,
                                "beta".to_owned(),
                                "v3".into(),
                                scenario.beta_v3_content,
                            ),
                        };
                        let (version, content, chunk_pieces) = match shape {
                            PieceShape::Normal => {
                                let full = Bytes::from(content.bytes(0..content.size()));
                                (
                                    version,
                                    content,
                                    Self::split_into_pieces(full, *pieces, *split_seed),
                                )
                            }
                            PieceShape::Empty => {
                                ("empty".into(), RemoteContent::new(0, 0), vec![Bytes::new()])
                            }
                            PieceShape::MetadataOnlyOverflow => (
                                "overflow".into(),
                                RemoteContent::Overflow,
                                RemoteContent::overflow_pieces().collect(),
                            ),
                        };
                        // A multi-block write can evict a hit to fill a gap in a small cache.
                        let keep_hit = matches!(target, AdmitTarget::ReadmitTag { .. })
                            && content.size() <= BLOCK_SIZE
                            && files[slot].0.try_read_memory(0..1).is_some();
                        let spec = RemoteHandleSpec {
                            path,
                            version,
                            content,
                        };
                        let RemoteHandleSpec { path, version, .. } = &spec;
                        let known_before = cache.known_size(path, version).await;
                        source.register(path.clone(), version, content);
                        let admitted = cache
                            .admit_committed(path.clone(), version.clone(), chunk_pieces)
                            .await;
                        assert_eq!(admitted.path(), path);
                        assert_eq!(admitted.object_version(), version);
                        assert_eq!(admitted.version(), version.as_tag());
                        assert_eq!(admitted.size(), content.size());
                        let known = if *actor == 0 {
                            spec.is_cacheable().then_some(content.size())
                        } else {
                            // A client admits no blocks. The owner keeps only this tag and size.
                            known_before.filter(|&size| {
                                version.as_tag().is_some() && size == content.size()
                            })
                        };
                        assert_eq!(
                            cache.known_size(path, version).await,
                            known,
                            "actor {actor} committed {path:?} {version:?}"
                        );
                        logged.retire_others(&spec);
                        if known.is_some() {
                            logged.add(&spec);
                        }
                        for (idx, peer) in actors.iter_mut().enumerate() {
                            peer.superseded.push(peer.files[slot].clone());
                            // A handle with this key reads the new bytes. A handle with a stale
                            // size names no object, so it leaves the model.
                            peer.superseded.retain_mut(|(old, expected)| {
                                if old.path() != path || old.object_version() != version {
                                    return true;
                                }
                                *expected = content;
                                old.size() == content.size()
                            });
                            let file = if idx == *actor {
                                admitted.clone()
                            } else {
                                peer.cache.open(path, version.clone(), content.size())
                            };
                            peer.files[slot] = (file, content);
                        }
                        if keep_hit {
                            assert_eq!(
                                admitted.try_read_memory(0..1).unwrap().as_ref(),
                                content.bytes(0..1)
                            );
                        }
                        if matches!(
                            target,
                            AdmitTarget::SameSize { .. }
                                | AdmitTarget::ReadmitTag { .. }
                                | AdmitTarget::Resized { .. }
                        ) {
                            let probe = 0..content.size().min(4097);
                            if !version.is_cached() {
                                assert!(admitted.try_read_memory(probe.clone()).is_none());
                            }
                            if !probe.is_empty() {
                                logged.add(&spec);
                                let bytes = admitted.read(probe.clone(), None).await.unwrap();
                                assert_eq!(bytes.as_ref(), content.bytes(probe));
                            }
                        }
                        active_specs[slot] = spec;
                    }
                    RemoteOp::Invalidate {
                        actor,
                        handle,
                        all,
                        regionless,
                        cancel_after,
                    } => {
                        let spec = &active_specs[*handle];
                        let path = (!all).then_some(spec.path.as_str());
                        // After shutdown a client delivers retirements on a regionless connection.
                        let closed;
                        let cache = if *regionless {
                            closed = build(&active_specs);
                            closed.cache.shutdown().await.unwrap();
                            &closed.cache
                        } else {
                            &actors[*actor].cache
                        };
                        // A first operation can warm one block without any eviction pressure.
                        // Later, the at-rest check drains disk work if no caller holds a pin.
                        if step == 0 && spec.content.size() > 0 {
                            let file = &actors[0].files[*handle].0;
                            let bytes = file.read(0..1, Some(ReadIntent::Warm)).await.unwrap();
                            assert_eq!(bytes.as_ref(), spec.content.bytes(0..1));
                            if !scripted && spec.is_cacheable() {
                                assert_eq!(actors[0].known(file).await, Some(file.size()));
                            }
                        }
                        let settled =
                            step == 0 || (cfg!(feature = "__fuzz") && held.retained.is_empty());
                        Self::invalidate(
                            &actors[0],
                            &source,
                            &mut logged,
                            cache,
                            path,
                            *cancel_after,
                            settled,
                        )
                        .await;
                        Self::verify_known_sizes(&actors, &source).await;
                        let (file, content) = &actors[*actor].files[*handle];
                        if file.size() > 0 {
                            let before = source.get_count();
                            let bytes = file.read(0..1, None).await.unwrap();
                            assert_eq!(bytes.as_ref(), content.bytes(0..1));
                            assert!(source.get_count() > before, "retired hit for {file:?}");
                            logged.add(spec);
                        }
                    }
                    RemoteOp::CancelRead { request, polls } => {
                        // The fetch of a canceled read can still cache its block.
                        logged.add(&active_specs[request.handle]);
                        let (file, content) = &actors[request.actor].files[request.handle];
                        let range = &request.range;
                        let expected = ByteRange::Bounded(range.clone()).resolve(content.size());
                        let completed =
                            Self::poll_before_cancel(file.read(range.clone(), None), *polls);
                        if let Some(actual) = completed
                            && let Some(slice) = Self::verify_read_outcome(
                                actual,
                                expected,
                                content,
                                range,
                                "RemoteFile::read (completed before cancel)",
                            )
                        {
                            held.keep(slice, threshold, false);
                        }
                    }
                    #[cfg(unix)]
                    RemoteOp::ShutdownAndReopen | RemoteOp::ShutdownOwnerAndTakeover => {
                        held.release_pins();
                        #[cfg(feature = "__fuzz")]
                        held.check_actors(&actors);
                        if matches!(op, RemoteOp::ShutdownOwnerAndTakeover) {
                            actors[0].cache.shutdown().await.unwrap();
                            actors.remove(0);
                            // A first probe can still see the closed socket. The next elects the survivor.
                            for _ in 0..2 {
                                actors[0]
                                    .cache
                                    .known_size("alpha", &ObjectVersion::Immutable)
                                    .await;
                            }
                            assert_eq!(actors[0].cache.stats().mode(), t4::CacheMode::SharedOwner);
                        } else {
                            Self::shutdown(&actors).await;
                            actors.clear();
                            actors.push(build(&active_specs));
                        }
                        for spec in source.retired() {
                            logged.add(&spec);
                        }
                        source.check_retired(&actors[0].cache).await;
                        if scenario.shared {
                            actors.push(build(&active_specs));
                        }
                    }
                    RemoteOp::ReleasePins => held.release_pins(),
                }
                Self::verify_known_sizes(&actors, &source).await;
                #[cfg(feature = "__fuzz")]
                held.check_actors(&actors);
                for actor in &actors {
                    actor.check_counters(scripted);
                }
            }
            for actor in &actors {
                for (old, content) in &actor.superseded {
                    if old.size() > 0 {
                        let bytes = old.read(0..1, None).await.unwrap();
                        assert_eq!(bytes.as_ref(), content.bytes(0..1));
                        PageAlignment::assert_offset(&bytes, 0, "superseded handle");
                    }
                }
            }
            held.release_pins();
            #[cfg(feature = "__fuzz")]
            {
                held.check_actors(&actors);
                // The result lists resident chunks. A caller pin instead causes an error.
                let owner = &actors[0].cache;
                for spec in &active_specs {
                    owner
                        .admit_committed(&spec.path, ObjectVersion::Uncached, [])
                        .await;
                }
                assert_eq!(owner.wait_until_at_rest(Duration::from_secs(5)), Ok(vec![]));
            }
            for slice in &held.copied_below_threshold {
                slice.verify_intact();
            }
            for actor in &actors {
                actor.check_counters(scripted);
            }
            Self::shutdown(&actors).await;
            for actor in &actors {
                actor.check_post_shutdown_retirements().await;
            }
        });
        scripted_bypasses
    }
}

#[test]
fn eviction_counters_cover_drops_demotions_and_disk_replacement() {
    // The same byte selects memory, a live victim, and demotion when disk exists.
    // The next byte value selects direct disk admission instead.
    for (disk, byte) in [(false, 36), (true, 36), (true, 37)] {
        if disk && !cfg!(unix) {
            continue;
        }
        let (stats, pickable) = scripted_reads(u64::from(disk), vec![byte], &[0, 1, 2, 3, 4], 0);
        // No path retires and no block returns. Each admission either survives or costs one eviction.
        pickable.check_single_pass(stats);
    }
}

#[cfg(unix)]
#[test]
fn disk_replacement_then_memory_admission_costs_one_eviction() {
    for (disk_blocks, script, reads) in [
        (1, vec![37, 37, 37, 37, 36], &[0, 1, 0][..]),
        (2, vec![37, 37, 37, 37, 0, 36, 36, 36], &[0, 1, 2, 0, 1, 2]),
    ] {
        let (stats, _) = scripted_reads(disk_blocks, script, reads, disk_blocks as usize + 1);
        assert_eq!(stats.remote_gets(), disk_blocks + 2);
        assert_eq!(stats.memory_used_bytes(), BLOCK_SIZE);
        assert_eq!(stats.evicted_blocks(), 1);
    }
}

fn scripted_reads(
    disk_blocks: u64,
    script: Vec<u8>,
    reads: &[u64],
    disk_fills: usize,
) -> (t4::CacheStats, Arc<PickableChunks>) {
    let spec = RemoteHandleSpec {
        path: "pressure".into(),
        version: ObjectVersion::Immutable,
        content: RemoteContent::new(1, 5 * BLOCK_SIZE),
    };
    let counters = Arc::new(CacheCounters::default());
    let pickable = Arc::new(PickableChunks::default());
    let policy = Arc::clone(&pickable);
    let builder = RemoteCache::builder(Arc::new(ActorSource {
        origin: VersionedRemoteSource::new(std::slice::from_ref(&spec), vec![2]),
        counters: Arc::clone(&counters),
    }))
    .with_memory_capacity(BLOCK_SIZE)
    .with_placement_policy(move |sizes| {
        ScriptedPolicy::new(sizes, script, policy, SpillMode::Never)
    });
    #[cfg(unix)]
    let dir = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    let builder = if disk_blocks > 0 {
        builder
            .with_disk_file(dir.path().join("cache"), disk_blocks * BLOCK_SIZE)
            .with_direct_io(false)
            .with_queue_depth(1)
    } else {
        builder
    };
    let cache = builder.build().unwrap();
    assert_eq!(
        cache.stats().disk_capacity_bytes(),
        disk_blocks * BLOCK_SIZE
    );
    let file = cache.open(spec.path, spec.version, spec.content.size());
    for (step, &index) in reads.iter().enumerate() {
        let start = index * BLOCK_SIZE;
        drop(block_on(file.read(start..start + 1, None)).unwrap());
        // Wait for the initial disk fills and replacement before the repeat reads.
        if step < disk_fills {
            pickable.wait_for_disk_blocks(step + 1);
        }
        counters.check(|| cache.stats(), Some(&pickable));
    }
    block_on(cache.shutdown()).unwrap();
    counters.check(|| cache.stats(), Some(&pickable));
    (cache.stats(), pickable)
}

#[test]
fn committed_writes_retire_the_opposite_namespace_in_both_directions() {
    block_on(async {
        for path in ["alpha", "dir/\0part.parquet", &"p".repeat(1023)] {
            let source = VersionedRemoteSource::new(&[], vec![]);
            let cache = RemoteCache::builder(source)
                .with_memory_capacity(4 * BLOCK_SIZE)
                .build()
                .unwrap();
            let immutable = cache
                .admit_committed(path, ObjectVersion::Immutable, [Bytes::from_static(b"I")])
                .await;
            for version in ["", "v3"] {
                let versioned = cache
                    .admit_committed(path, version, [Bytes::from_static(b"V")])
                    .await;
                assert!(immutable.try_read_memory(0..1).is_none());
                assert_eq!(versioned.try_read_memory(0..1).unwrap().as_ref(), b"V");
                cache
                    .admit_committed(path, ObjectVersion::Immutable, [Bytes::from_static(b"I")])
                    .await;
                assert!(versioned.try_read_memory(0..1).is_none());
                assert_eq!(immutable.try_read_memory(0..1).unwrap().as_ref(), b"I");
                let metadata = cache
                    .admit_committed(path, "overflow", RemoteContent::overflow_pieces())
                    .await;
                assert!(metadata.try_read_memory(0..1).is_none());
                assert!(versioned.try_read_memory(0..1).is_none());
                assert!(immutable.try_read_memory(0..1).is_none());
            }
        }
    });
}

#[cfg(unix)]
#[test]
fn uncached_reads_preserve_the_immutable_replay_probe() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let source = VersionedRemoteSource::new(&[], vec![]);
        let old = RemoteContent::new(1, 64);
        let new = RemoteContent::new(2, 64);
        source.register("beta".into(), &ObjectVersion::Immutable, old);
        {
            let cache = source.open_logged_cache(&dir);
            let file = cache.open("beta", ObjectVersion::Immutable, old.size());
            assert_eq!(
                file.read(0..1, None).await.unwrap().as_ref(),
                old.bytes(0..1)
            );
            cache.shutdown().await.unwrap();
        }
        {
            let cache = source.open_logged_cache(&dir);
            source.register("beta".into(), &ObjectVersion::Uncached, new);
            let bytes = Bytes::from(new.bytes(0..new.size()));
            let direct = cache
                .admit_committed("beta", ObjectVersion::Uncached, [bytes])
                .await;
            assert_eq!(
                direct.read(0..1, None).await.unwrap().as_ref(),
                new.bytes(0..1)
            );
            assert_eq!(source.retired().len(), 1);
            cache.shutdown().await.unwrap();
        }
        let cache = source.open_logged_cache(&dir);
        source.check_retired(&cache).await;
        assert_eq!(source.get_count(), 3);
        assert!(source.retired().is_empty());
    });
}

#[cfg(unix)]
#[test]
fn a_canceled_beta_fetch_preserves_alphas_replay_probe_with_the_same_tag() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let source = VersionedRemoteSource::new(&[], vec![1]);
        let old = RemoteContent::new(1, 64);
        let new = RemoteContent::new(2, 64);
        for path in ["alpha", "beta"] {
            source.register(path.into(), &"v1".into(), old);
        }
        let alpha = |cache: &RemoteCache| cache.open("alpha", "v1", old.size());
        {
            let cache = source.open_logged_cache(&dir);
            alpha(&cache).read(0..1, None).await.unwrap();
            cache.shutdown().await.unwrap();
        }
        {
            let cache = source.open_logged_cache(&dir);
            // First prove that the log can supply alpha without a second GET.
            let bytes = alpha(&cache).read(0..1, None).await.unwrap();
            assert_eq!(bytes.as_ref(), old.bytes(0..1));
            assert_eq!(source.get_count(), 1);
            for path in ["alpha", "beta"] {
                let version = ObjectVersion::from("v2");
                source.register(path.into(), &version, new);
                let bytes = Bytes::from(new.bytes(0..new.size()));
                cache.admit_committed(path, version, [bytes]).await;
            }
            assert_eq!(source.retired().len(), 2);
            let beta = cache.open("beta", "v1", old.size());
            {
                let mut read = pin!(beta.read(0..1, None));
                assert!(
                    read.as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            assert_eq!(source.get_count(), 2);
            cache.shutdown().await.unwrap();
        }
        let cache = source.open_logged_cache(&dir);
        let pending = source.retired();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].path, "alpha");
        assert_eq!(pending[0].version.as_tag(), Some("v1"));
        source.check_retired(&cache).await;
        assert_eq!(source.get_count(), 3);
    });
}

#[cfg(unix)]
#[test]
fn metadata_only_commit_retires_a_logged_version_across_restart() {
    block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let source = VersionedRemoteSource::new(&[], vec![0]);
        source.register("alpha".into(), &"".into(), RemoteContent::new(42, 17));
        let old = |cache: &RemoteCache| cache.open("alpha", String::new(), 17);
        {
            let cache = source.open_logged_cache(&dir);
            old(&cache).read(0..17, None).await.unwrap();
            cache.shutdown().await.unwrap();
        }
        {
            let cache = source.open_logged_cache(&dir);
            let file = old(&cache);
            let expected = file.read(0..17, None).await.unwrap();
            assert_eq!(source.get_count(), 1);
            assert_eq!(expected.as_ref(), ObjectContent::new(42, 17).whole_bytes());
            let pieces = RemoteContent::overflow_pieces();
            let new = cache.admit_committed("alpha", "v3", pieces).await;
            assert!(new.try_read_memory(0..1).is_none());
            assert!(file.try_read_memory(0..1).is_none());
            cache.shutdown().await.unwrap();
        }
        let cache = source.open_logged_cache(&dir);
        let bytes = old(&cache).read(0..17, None).await.unwrap();
        assert_eq!(source.get_count(), 2);
        assert_eq!(bytes.as_ref(), ObjectContent::new(42, 17).whole_bytes());
    });
}

#[test]
fn remote_cache_matches_reference_model() {
    let mut completed = 0usize;
    arbtest(|u| {
        let scenario: RemoteScenario = u.arbitrary()?;
        RemoteHarness::run(&scenario);
        completed += 1;
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(250))
    .size_min(128)
    .size_max(1024)
    .run();
    assert!(completed > 0, "expected at least one completed scenario");
}

#[test]
fn remote_cache_deterministic_seeds() {
    let mut completed = 0usize;
    let mut saw_admit_committed = false;
    let mut saw_cancel_read = false;
    #[cfg(unix)]
    let mut canceled_scopes = [[false; 2]; 2];
    #[cfg(unix)]
    let mut saw_takeover = false;
    let mut shared_scripted_bypasses = 0usize;
    #[cfg(unix)]
    let mut saw_client_resize = false;
    #[cfg(unix)]
    let mut saw_boundary_resize = false;
    #[cfg(unix)]
    let mut saw_shutdown_reopen = false;
    #[cfg(unix)]
    let mut saw_memory_only = false;
    #[cfg(unix)]
    let mut saw_disk_backed = false;
    for seed in [
        // The low 32 bits select a 512-byte entropy buffer.
        // Each pair starts with a warm block and tests both scopes on a logged cache.
        // The shared owner retires the block.
        0x0000_081f_0000_0200u64,
        0x0000_4b00_0000_0200u64,
        // A connected client retires the block.
        0x0000_54fa_0000_0200u64,
        0x0000_22d7_0000_0200u64,
        // A regionless client retires the block.
        0x0000_6f26_0000_0200u64,
        0x0000_4fac_0000_0200u64,
        // Poll both scopes on a connected client and then on a regionless client.
        0x0000_2f00_0000_0200u64,
        0x0000_aa91_0000_0200u64,
        0x0000_d9a3_0000_0200u64,
        0x0000_a344_0000_0200u64,
        // Two keys overflow a regionless client's one-slot queue before cancellation.
        0x0000_0a93_0000_0200u64,
        // A local cache can finish before cancellation.
        0x0000_07d8_0000_0200u64,
        // After takeover, the new owner and its client each get a poll limit.
        0x0000_05e9_0000_0200u64,
        0x0000_10f9_0000_0200u64,
        // The client invalidates all paths after takeover.
        0x0000_2906_0000_0200u64,
        // Shared client writes precede takeover, with and without a bypass threshold.
        0x0000_0078_0000_0200u64,
        0x0000_0059_0000_0200u64,
        // A shared owner runs the scripted policy, with a takeover and with a bounded, logged
        // path table. Each run bypasses several cold reads in full.
        0x0000_0105_0000_0200u64,
        0x0000_0189_0000_0200u64,
        // A client and an owner resize immutable handles and paths at the length limits.
        0x0000_00d4_0000_0200u64,
        0x0000_009b_0000_0200u64,
        0x1111_2222_0000_0200u64,
        0x5555_6666_0000_0200u64,
        0x9999_AAAA_0000_0200u64,
        0x1234_5678_0000_0200u64,
        0xABCD_EF01_0000_0200u64,
        0x2468_ACE0_0000_0200u64,
    ] {
        arbtest(|u| {
            let scenario: RemoteScenario = u.arbitrary()?;
            saw_admit_committed |= scenario
                .ops
                .iter()
                .any(|op| matches!(op, RemoteOp::AdmitCommitted { .. }));
            saw_cancel_read |= scenario
                .ops
                .iter()
                .any(|op| matches!(op, RemoteOp::CancelRead { .. }));
            #[cfg(unix)]
            {
                for op in &scenario.ops {
                    if let RemoteOp::Invalidate {
                        actor: 1,
                        all,
                        regionless,
                        cancel_after: Some(_),
                        ..
                    } = op
                    {
                        canceled_scopes[usize::from(*regionless)][usize::from(*all)] = true;
                    }
                }
                saw_takeover |= scenario.shared
                    && scenario.bypass_below > 0
                    && scenario.zero_copy_min_bytes > 0
                    && scenario
                        .ops
                        .iter()
                        .any(|op| matches!(op, RemoteOp::ShutdownOwnerAndTakeover));
                saw_client_resize |=
                    scenario.resizes(1, |spec| matches!(spec.version, ObjectVersion::Immutable));
                saw_boundary_resize |= scenario.resizes(0, |spec| {
                    let tag = spec.version.as_tag().map_or(0, str::len);
                    spec.path.len().max(tag) >= 1023
                });
                saw_shutdown_reopen |= scenario
                    .ops
                    .iter()
                    .any(|op| matches!(op, RemoteOp::ShutdownAndReopen));
                if scenario.requests_disk() {
                    saw_disk_backed = true;
                } else {
                    saw_memory_only = true;
                }
            }
            let scripted_bypasses = RemoteHarness::run(&scenario);
            if scenario.shared {
                shared_scripted_bypasses += scripted_bypasses;
            }
            completed += 1;
            Ok(())
        })
        .seed(seed)
        .run();
    }
    assert_eq!(completed, 27);
    #[cfg(unix)]
    assert_eq!(
        canceled_scopes, [[true; 2]; 2],
        "both scopes on both client types"
    );
    assert!(
        saw_admit_committed && saw_cancel_read,
        "deterministic RemoteCache seeds must exercise AdmitCommitted and CancelRead"
    );
    #[cfg(unix)]
    assert!(
        saw_memory_only && saw_disk_backed && saw_shutdown_reopen && saw_takeover,
        "deterministic seeds must cover memory, disk, reopen, and shared takeover with both thresholds"
    );
    // Only Unix shares a cache.
    assert!(
        cfg!(not(unix)) || shared_scripted_bypasses > 0,
        "deterministic seeds must bypass cold reads in full under a shared scripted policy"
    );
    #[cfg(unix)]
    assert!(
        saw_client_resize && saw_boundary_resize,
        "deterministic seeds must resize an immutable handle on a client and a key at the length limit"
    );
}
