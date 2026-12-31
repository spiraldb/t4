#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::collections::BTreeMap;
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
use futures_util::future::join_all;
use futures_util::stream;
use pollster::block_on;
use t4::ObjectVersion;
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteFile;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4::policy::Admit;
use t4::policy::BlockKey;
use t4::policy::BlockRead;
use t4::policy::BlockWrite;
use t4::policy::ChunkId;
use t4::policy::DiskHit;
#[cfg(unix)]
use t4::policy::FixedPlacementPolicy;
use t4::policy::MemoryVictim;
use t4::policy::PlacementPolicy;
use t4::policy::ReadIntent;
use t4::policy::Tier;
use t4::policy::TierSizes;
use t4::policy::VictimAction;
use t4_models::BLOCK_SIZE;
use t4_models::ByteRange;
use t4_models::ByteScript;
use t4_models::FileSize;
use t4_models::ObjectContent;
use t4_models::PageAlignment;
use t4_models::TierConfig;

use super::PropertyBudget;

#[derive(Clone, Copy, Debug)]
enum SpillMode {
    Never,
    WhenDiskAvailable,
    Scripted,
}

struct ScriptedPlacement {
    sizes: TierSizes,
    script: ByteScript,
    spill: SpillMode,
}

impl ScriptedPlacement {
    fn new(sizes: TierSizes, script: Vec<u8>, spill: SpillMode) -> Self {
        Self {
            sizes,
            script: ByteScript::new(script),
            spill,
        }
    }

    fn pick_chunks(&self, tier_chunks: u32, count: usize) -> Vec<ChunkId> {
        if tier_chunks == 0 || count == 0 {
            return Vec::new();
        }
        let take = usize::from(self.script.next_byte() % (count as u8 + 1));
        (0..take)
            .map(|_| ChunkId::new(u32::from(self.script.next_byte()) % tier_chunks))
            .collect()
    }
}

impl PlacementPolicy for ScriptedPlacement {
    fn on_memory_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) {}

    fn on_disk_hit(&self, _chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
        if self.script.next_byte().is_multiple_of(2) {
            DiskHit::Stay
        } else {
            DiskHit::Promote
        }
    }

    fn on_remote_read(&self, _read: &BlockRead<'_>) -> Admit {
        match self.script.next_byte() % 4 {
            0 => Admit::Memory,
            1 => Admit::Disk,
            2 => Admit::Discard,
            _ => Admit::Bypass,
        }
    }

    fn on_write(&self, _write: &BlockWrite<'_>) -> Admit {
        match self.script.next_byte() % 4 {
            0 => Admit::Memory,
            1 => Admit::Disk,
            2 => Admit::Discard,
            _ => Admit::Bypass,
        }
    }

    fn on_admit(&self, _tier: Tier, _chunk: ChunkId, _block: BlockKey) {}

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.pick_chunks(self.sizes.memory_chunks().get(), count)
            .into_iter()
            .map(|chunk| {
                let action = if self.script.next_byte().is_multiple_of(2) {
                    VictimAction::ToDisk
                } else {
                    VictimAction::Drop
                };
                MemoryVictim::new(chunk, action)
            })
            .collect()
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.pick_chunks(self.sizes.disk_chunks().map_or(0, |n| n.get()), count)
    }

    fn spill_to_disk_when_memory_full(&self) -> bool {
        if self.sizes.disk_chunks().is_none() {
            return false;
        }
        match self.spill {
            SpillMode::Never => false,
            SpillMode::WhenDiskAvailable => true,
            SpillMode::Scripted => self.script.next_byte().is_multiple_of(2),
        }
    }
}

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

#[derive(Clone, Debug)]
enum RemotePolicyMode {
    Clock,
    SpilloverScripted { script: Vec<u8>, spill: SpillMode },
}

#[derive(Clone, Copy, Debug)]
enum AdmitTarget {
    SameSize { slot: usize },
    ReadmitTag { slot: usize },
    VersionV3Alpha { slot: usize },
    VersionV3Beta,
}

#[derive(Clone, Debug)]
enum RemoteOp {
    Read {
        handle: usize,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        retain_pin: bool,
    },
    TryReadMemory {
        handle: usize,
        range: Range<u64>,
        retain_pin: bool,
    },
    ConcurrentReads {
        reads: [(usize, Range<u64>); 3],
    },
    AdmitCommitted {
        target: AdmitTarget,
        shape: PieceShape,
        pieces: u8,
        split_seed: u8,
    },
    CancelRead {
        handle: usize,
        range: Range<u64>,
        polls: u8,
    },
    #[cfg(unix)]
    ShutdownAndReopen,
    ReleasePins,
}

#[derive(Clone, Debug)]
struct RemoteScenario {
    zero_copy_min_bytes: usize,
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
}

impl<'a> Arbitrary<'a> for RemoteScenario {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        // Small memory pools (1 or 2 blocks) force CallerPins copy fallback and disk spillover.
        // The byte's spare bits pick the threshold, so that old seeds keep their operations.
        let memory = u.arbitrary::<u8>()?;
        let memory_blocks = 1 + u64::from(memory % 2);
        let zero_copy_min_bytes = TierConfig::ZERO_COPY_THRESHOLDS[usize::from((memory >> 1) % 8)];
        let disk_blocks = if u.arbitrary()? {
            Some(u.int_in_range(2u64..=4)?)
        } else {
            None
        };
        #[cfg(not(unix))]
        let _ = disk_blocks;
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
        for _ in 0..op_count {
            #[cfg(unix)]
            let choice_count = 12usize;
            #[cfg(not(unix))]
            let choice_count = 11usize;
            let op = match u.choose_index(choice_count)? {
                0..=3 => RemoteOp::Read {
                    handle: u.choose_index(handles.len())?,
                    range: ByteRange::arbitrary_bounded_within(u, 3)?,
                    intent: Self::arbitrary_intent(u)?,
                    retain_pin: u.arbitrary()?,
                },
                4 | 5 => RemoteOp::TryReadMemory {
                    handle: u.choose_index(handles.len())?,
                    range: ByteRange::arbitrary_bounded_within(u, 3)?,
                    retain_pin: u.arbitrary()?,
                },
                6 => RemoteOp::ConcurrentReads {
                    reads: [
                        (
                            u.choose_index(handles.len())?,
                            ByteRange::arbitrary_bounded_within(u, 3)?,
                        ),
                        (
                            u.choose_index(handles.len())?,
                            ByteRange::arbitrary_bounded_within(u, 3)?,
                        ),
                        (
                            u.choose_index(handles.len())?,
                            ByteRange::arbitrary_bounded_within(u, 3)?,
                        ),
                    ],
                },
                7 | 8 => {
                    let target = match u.choose_index(6)? {
                        index @ 0..=2 => AdmitTarget::SameSize {
                            slot: [0, 3, 5][index],
                        },
                        3 => AdmitTarget::VersionV3Alpha {
                            slot: u.int_in_range(1usize..=2)?,
                        },
                        4 => AdmitTarget::VersionV3Beta,
                        _ => AdmitTarget::ReadmitTag { slot: 5 },
                    };
                    RemoteOp::AdmitCommitted {
                        target,
                        shape: match target {
                            AdmitTarget::SameSize { .. } | AdmitTarget::ReadmitTag { .. } => {
                                PieceShape::Normal
                            }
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
                    handle: u.choose_index(handles.len())?,
                    range: ByteRange::arbitrary_bounded_within(u, 3)?,
                    polls: u.int_in_range(1u8..=3)?,
                },
                #[cfg(unix)]
                11 => RemoteOp::ShutdownAndReopen,
                _ => RemoteOp::ReleasePins,
            };
            ops.push(op);
        }

        Ok(Self {
            zero_copy_min_bytes,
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
        })
    }
}

struct RemoteVersion {
    content: RemoteContent,
    can_refill: bool,
    retired: bool,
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
        let mut entries = self.entries.lock().unwrap();
        for ((key, _), entry) in entries.iter_mut() {
            if *key == path {
                entry.retired = true;
            }
        }
        entries.insert(
            (path, version.as_tag().map(str::to_owned)),
            RemoteVersion {
                content,
                can_refill: version.is_cached(),
                // An uncached write also retires the immutable key for this path.
                retired: !version.is_cached(),
            },
        );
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

pub(super) struct RemoteHarness;

impl RemoteHarness {
    fn make_base_builder(
        scenario: &RemoteScenario,
        source: Arc<dyn RemoteStorage>,
    ) -> t4::RemoteCacheBuilder {
        let mut builder = RemoteCache::builder(source)
            .with_memory_capacity(scenario.memory_blocks * BLOCK_SIZE)
            .with_zero_copy_min_bytes(scenario.zero_copy_min_bytes)
            .with_direct_io(false);
        if let Some(limit) = scenario.max_paths {
            builder = builder.with_max_tracked_paths(limit);
        }
        if scenario.small_log {
            builder = builder.with_max_log_bytes(512);
        }
        if let RemotePolicyMode::SpilloverScripted { script, spill } = &scenario.policy {
            let script = script.clone();
            let spill = *spill;
            builder = builder
                .with_placement_policy(move |sizes| ScriptedPlacement::new(sizes, script, spill));
        }
        builder
    }

    #[cfg(unix)]
    fn open_disk_cache(
        scenario: &RemoteScenario,
        source: Arc<dyn RemoteStorage>,
        dir: &std::path::Path,
        disk_blocks: u64,
    ) -> t4::Result<RemoteCache> {
        let mut builder = Self::make_base_builder(scenario, source)
            .with_disk_file(dir.join("remote.cache"), disk_blocks * BLOCK_SIZE);
        if scenario.with_log {
            builder = builder.with_log_file(dir.join("remote.log"));
        }
        builder.build()
    }

    fn build_cache(
        scenario: &RemoteScenario,
        source: Arc<dyn RemoteStorage>,
    ) -> (Option<tempfile::TempDir>, RemoteCache) {
        #[cfg(unix)]
        if let Some(disk_blocks) = scenario.disk_blocks {
            let dir = tempfile::tempdir().expect("tempdir");
            let cache = Self::open_disk_cache(scenario, source, dir.path(), disk_blocks).unwrap();
            return (Some(dir), cache);
        }

        let cache = Self::make_base_builder(scenario, source)
            .build()
            .expect("memory-only RemoteCache builds");
        (None, cache)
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
    ) -> Option<(Bytes, Range<u64>)> {
        match (actual, expected) {
            (Ok(bytes), Some(resolved)) => {
                assert_eq!(
                    bytes.as_ref(),
                    &content.bytes(resolved.clone())[..],
                    "{context} mismatch on {range:?}"
                );
                PageAlignment::assert_offset(&bytes, resolved.start, context);
                Some((bytes, resolved))
            }
            (Err(_), None) => None,
            (actual, expected) => panic!(
                "{context} outcome mismatch on {range:?} (size={}): actual={actual:?}, expected={expected:?}",
                content.size()
            ),
        }
    }

    async fn verify_known_sizes(
        cache: &RemoteCache,
        source: &VersionedRemoteSource,
        files: &[(RemoteFile, RemoteContent)],
        superseded: &[(RemoteFile, RemoteContent)],
    ) {
        let before = source.get_count();
        let mut visible_tags = BTreeMap::new();
        // Each path has at most one active immutable handle. Old immutable handles share its key.
        let old_tags = superseded
            .iter()
            .filter(|(file, _)| file.version().is_some());
        for (file, content) in files.iter().chain(old_tags) {
            let path = file.path();
            assert_eq!(cache.known_size(path, &ObjectVersion::Uncached).await, None);
            let version = file.object_version();
            if let Some(size) = cache.known_size(path, version).await {
                assert_eq!(size, content.size(), "{path:?} {version:?}");
                if let Some(tag) = version.as_tag() {
                    assert_eq!(*visible_tags.entry(path).or_insert(tag), tag, "{path:?}");
                }
            }
        }
        assert_eq!(source.get_count(), before);
    }

    fn run(scenario: &RemoteScenario) {
        let chunk_script = match &scenario.policy {
            RemotePolicyMode::Clock => vec![1, 2, 3],
            RemotePolicyMode::SpilloverScripted { script, .. } => script.clone(),
        };
        let source = VersionedRemoteSource::new(&scenario.handles, chunk_script);
        let source_dyn: Arc<dyn RemoteStorage> = Arc::<VersionedRemoteSource>::clone(&source);
        #[cfg(unix)]
        let (dir, mut cache) = Self::build_cache(scenario, Arc::clone(&source_dyn));
        #[cfg(not(unix))]
        let (dir, cache) = Self::build_cache(scenario, Arc::clone(&source_dyn));

        let mut active_specs = scenario.handles.clone();
        let mut files: Vec<(RemoteFile, RemoteContent)> = active_specs
            .iter()
            .map(|spec| {
                (
                    cache.open(spec.path.clone(), spec.version.clone(), spec.content.size()),
                    spec.content,
                )
            })
            .collect();

        let mut superseded = Vec::new();
        let mut retained: Vec<HeldSlice> = Vec::new();
        block_on(async {
            for (step, op) in scenario.ops.iter().enumerate() {
                match op {
                    RemoteOp::Read {
                        handle,
                        range,
                        intent,
                        retain_pin,
                    } => {
                        let (file, content) = &files[*handle];
                        let expected = ByteRange::Bounded(range.clone()).resolve(content.size());
                        let before = source.get_count();
                        let actual = file.read(range.clone(), *intent).await;
                        if !file.object_version().is_cached() && expected.is_some() {
                            assert!(source.get_count() > before);
                        }
                        if let Some((bytes, resolved)) = Self::verify_read_outcome(
                            actual,
                            expected,
                            content,
                            range,
                            "RemoteFile::read",
                        ) && *retain_pin
                            && retained.len() < 4
                        {
                            retained.push(HeldSlice {
                                bytes,
                                content: *content,
                                range: resolved,
                            });
                        }
                    }
                    RemoteOp::TryReadMemory {
                        handle,
                        range,
                        retain_pin,
                    } => {
                        let (file, content) = &files[*handle];
                        let expected = ByteRange::Bounded(range.clone()).resolve(content.size());
                        if let Some(bytes) = file.try_read_memory(range.clone()) {
                            assert!(file.object_version().is_cached());
                            let resolved = expected.expect(
                                "try_read_memory returned Some for an invalid or empty range",
                            );
                            assert_eq!(
                                bytes.as_ref(),
                                &content.bytes(resolved.clone())[..],
                                "RemoteFile::try_read_memory mismatch on {range:?}"
                            );
                            PageAlignment::assert_offset(
                                &bytes,
                                resolved.start,
                                "RemoteFile::try_read_memory",
                            );
                            if *retain_pin && retained.len() < 4 {
                                retained.push(HeldSlice {
                                    bytes,
                                    content: *content,
                                    range: resolved,
                                });
                            }
                        }
                    }
                    RemoteOp::ConcurrentReads { reads } => {
                        let results = join_all(reads.iter().map(|(handle, range)| {
                            let (file, _) = &files[*handle];
                            file.read(range.clone(), None)
                        }))
                        .await;
                        for ((handle, range), actual) in reads.iter().zip(results) {
                            let (_, content) = &files[*handle];
                            let expected =
                                ByteRange::Bounded(range.clone()).resolve(content.size());
                            drop(Self::verify_read_outcome(
                                actual,
                                expected,
                                content,
                                range,
                                "RemoteFile concurrent read",
                            ));
                        }
                    }
                    RemoteOp::AdmitCommitted {
                        target,
                        shape,
                        pieces,
                        split_seed,
                    } => {
                        let (slot, path, version, content) = match *target {
                            AdmitTarget::SameSize { slot } | AdmitTarget::ReadmitTag { slot } => {
                                let previous = &active_specs[slot];
                                // Give the old payload a chance to reach RAM or disk before replacement.
                                if previous.content.size() > 0 {
                                    let old = if previous.version.is_cached() {
                                        files[slot].0.read(0..1, None).await.unwrap()
                                    } else {
                                        // An uncached write must displace an old immutable block.
                                        let immutable = cache.open(
                                            &previous.path,
                                            ObjectVersion::Immutable,
                                            previous.content.size(),
                                        );
                                        immutable.read(0..1, None).await.unwrap()
                                    };
                                    assert_eq!(old.as_ref(), previous.content.bytes(0..1));
                                }
                                let mut version = previous.version.clone();
                                let mut content = previous.content;
                                if matches!(target, AdmitTarget::SameSize { .. }) {
                                    content = RemoteContent::new(200 + step as u64, content.size());
                                    if version.as_tag().is_some() {
                                        version = format!("revision-{step}").into();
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
                        source.register(path.clone(), &version, content);
                        superseded.push(files[slot].clone());
                        let admitted = cache
                            .admit_committed(path.clone(), version.clone(), chunk_pieces)
                            .await;
                        assert_eq!(admitted.path(), path);
                        assert_eq!(admitted.object_version(), &version);
                        assert_eq!(admitted.version(), version.as_tag());
                        assert_eq!(admitted.size(), content.size());
                        let before = source.get_count();
                        for (old, _) in files.iter().chain(&superseded) {
                            if old.path() == path && old.object_version() != &version {
                                assert!(old.try_read_memory(0..1).is_none());
                                assert_eq!(
                                    cache.known_size(&path, old.object_version()).await,
                                    None
                                );
                            }
                        }
                        assert_eq!(source.get_count(), before);
                        if keep_hit {
                            assert_eq!(
                                admitted.try_read_memory(0..1).unwrap().as_ref(),
                                content.bytes(0..1)
                            );
                        }
                        if matches!(
                            target,
                            AdmitTarget::SameSize { .. } | AdmitTarget::ReadmitTag { .. }
                        ) {
                            // Handles with the same key see the latest bytes. Held slices stay intact.
                            for (old, expected) in &mut superseded {
                                if old.path() == path && old.object_version() == &version {
                                    *expected = content;
                                }
                            }
                            let probe = 0..content.size().min(4097);
                            if !version.is_cached() {
                                assert!(admitted.try_read_memory(probe.clone()).is_none());
                            }
                            if !probe.is_empty() {
                                let bytes = admitted.read(probe.clone(), None).await.unwrap();
                                assert_eq!(bytes.as_ref(), content.bytes(probe));
                            }
                        }
                        active_specs[slot] = RemoteHandleSpec {
                            path,
                            version,
                            content,
                        };
                        files[slot] = (admitted, content);
                    }
                    RemoteOp::CancelRead {
                        handle,
                        range,
                        polls,
                    } => {
                        let (file, content) = &files[*handle];
                        let expected = ByteRange::Bounded(range.clone()).resolve(content.size());
                        let completed = {
                            let mut fut = pin!(file.read(range.clone(), None));
                            let mut cx = Context::from_waker(Waker::noop());
                            let mut ready = None;
                            for _ in 0..*polls {
                                if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
                                    ready = Some(out);
                                    break;
                                }
                            }
                            ready
                        };
                        if let Some(actual) = completed {
                            drop(Self::verify_read_outcome(
                                actual,
                                expected,
                                content,
                                range,
                                "RemoteFile::read (completed before cancel)",
                            ));
                        }
                    }
                    #[cfg(unix)]
                    RemoteOp::ShutdownAndReopen => {
                        for held in &retained {
                            held.verify_intact();
                        }
                        cache.shutdown().await.unwrap();
                        if let (Some(dir), Some(disk_blocks)) = (dir.as_ref(), scenario.disk_blocks)
                        {
                            // Release all clones of `RemoteCache` held by `RemoteFile`s so
                            // `flock` on `remote.cache` releases synchronously before reopen.
                            files.clear();
                            superseded.clear();
                            drop(cache);
                            cache = Self::open_disk_cache(
                                scenario,
                                Arc::clone(&source_dyn),
                                dir.path(),
                                disk_blocks,
                            )
                            .expect("reopening RemoteCache on disk + log files succeeds");
                            source.check_retired(&cache).await;
                            files = active_specs
                                .iter()
                                .map(|spec| {
                                    (
                                        cache.open(
                                            spec.path.clone(),
                                            spec.version.clone(),
                                            spec.content.size(),
                                        ),
                                        spec.content,
                                    )
                                })
                                .collect();
                        }
                    }
                    RemoteOp::ReleasePins => {
                        for held in &retained {
                            held.verify_intact();
                        }
                        retained.clear();
                    }
                }
                Self::verify_known_sizes(&cache, &source, &files, &superseded).await;
            }
            for (old, content) in superseded {
                if old.size() > 0 {
                    let bytes = old.read(0..1, None).await.unwrap();
                    assert_eq!(bytes.as_ref(), content.bytes(0..1));
                    PageAlignment::assert_offset(&bytes, 0, "superseded handle");
                }
            }
            for held in &retained {
                held.verify_intact();
            }
            retained.clear();
            #[cfg(feature = "__fuzz")]
            Self::assert_at_rest(&cache);
        });
        drop(dir);
    }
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
    let mut saw_shutdown_reopen = false;
    #[cfg(unix)]
    let mut saw_memory_only = false;
    #[cfg(unix)]
    let mut saw_disk_backed = false;
    for seed in [
        // Low 32 bits of an arbtest seed encode the entropy buffer length (512 bytes).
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
            RemoteHarness::run(&scenario);
            completed += 1;
            Ok(())
        })
        .seed(seed)
        .run();
    }
    assert_eq!(completed, 6);
    assert!(
        saw_admit_committed && saw_cancel_read,
        "deterministic RemoteCache seeds must exercise AdmitCommitted and CancelRead"
    );
    #[cfg(unix)]
    assert!(
        saw_memory_only && saw_disk_backed && saw_shutdown_reopen,
        "deterministic RemoteCache seeds must exercise memory-only, disk-backed, and ShutdownAndReopen"
    );
}
