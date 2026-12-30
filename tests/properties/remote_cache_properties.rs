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
use t4::policy::FetchRuns;
use t4::policy::FixedPlacementPolicy;
use t4::policy::IoEvent;
use t4::policy::LocatedRead;
use t4::policy::MemoryVictim;
use t4::policy::PlacementPolicy;
use t4::policy::RaceStragglers;
use t4::policy::ReadIntent;
use t4::policy::ReadPlan;
use t4::policy::ReadPolicy;
use t4::policy::Tier;
use t4::policy::TierSizes;
use t4::policy::VictimAction;
use t4_models::BLOCK_SIZE;
use t4_models::ByteRange;
use t4_models::ByteScript;
use t4_models::FileSize;
use t4_models::ObjectContent;
use t4_models::PAGE_SIZE;
use t4_models::PageAlignment;
use t4_models::TestGate;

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
    version: Option<String>,
    content: RemoteContent,
}

#[derive(Clone, Debug)]
enum RemotePolicyMode {
    Clock,
    SpilloverScripted { script: Vec<u8>, spill: SpillMode },
}

#[derive(Clone, Copy, Debug)]
enum AdmitTarget {
    ImmutableAlpha,
    ImmutableBeta,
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
        let memory_blocks = u.int_in_range(1u64..=2)?;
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

        // Include same path with both `None` (immutable) and `Some(etag)` versions to verify
        // distinct keys never collide and versioned slots can upgrade to `Some("v3")`.
        let templates = [
            ("alpha", None),
            ("alpha", Some("v1")),
            ("alpha", Some("v2")),
            ("beta", None),
            ("beta", Some("v1")),
            ("alpha", Some("")),
            ("dir/\0part.parquet", None),
            ("dir/\0part.parquet", Some("")),
        ];
        let mut handles = Vec::with_capacity(templates.len());
        for (idx, (path, version)) in templates.into_iter().enumerate() {
            let size = FileSize::arbitrary_within(u, 3)?.bytes();
            handles.push(RemoteHandleSpec {
                path: path.to_owned(),
                version: version.map(str::to_owned),
                content: RemoteContent::new((idx as u64) + 1, size),
            });
        }
        for len in 1023..=1025 {
            for (path, version) in [
                ("p".repeat(len), None),
                ("p".repeat(len), Some(String::new())),
                ("long-version".to_owned(), Some("v".repeat(len))),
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
                    let target = match u.choose_index(4)? {
                        0 => AdmitTarget::ImmutableAlpha,
                        1 => AdmitTarget::ImmutableBeta,
                        2 => AdmitTarget::VersionV3Alpha {
                            slot: u.int_in_range(1usize..=2)?,
                        },
                        _ => AdmitTarget::VersionV3Beta,
                    };
                    RemoteOp::AdmitCommitted {
                        target,
                        shape: match target {
                            AdmitTarget::ImmutableAlpha | AdmitTarget::ImmutableBeta => {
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
    retired: bool,
}

struct VersionedRemoteSource {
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
                    (spec.path.clone(), spec.version.clone()),
                    RemoteVersion {
                        content: spec.content,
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

    fn register(&self, path: String, version: Option<String>, content: RemoteContent) {
        let mut entries = self.entries.lock().unwrap();
        if version.is_some() {
            for ((key, tag), entry) in entries.iter_mut() {
                if *key == path && tag.is_some() {
                    entry.retired = true;
                }
            }
        }
        entries.insert(
            (path, version),
            RemoteVersion {
                content,
                retired: false,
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
                version: version.clone(),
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

    #[cfg(unix)]
    fn get_count(&self) -> usize {
        self.get_count.load(Ordering::Relaxed)
    }

    #[cfg(unix)]
    async fn check_retired(&self, cache: &RemoteCache) {
        for spec in self.retired() {
            let old = cache.open(spec.path, spec.version, spec.content.size());
            let before = self.get_count();
            let bytes = old.read(0..1, None).await.unwrap();
            assert_eq!(bytes.as_ref(), spec.content.bytes(0..1));
            assert!(
                self.get_count() > before,
                "replayed a retired block for {}",
                old.path()
            );
        }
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
                if range.start == 0 {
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

struct RemoteHarness;

impl RemoteHarness {
    fn make_base_builder(
        scenario: &RemoteScenario,
        source: Arc<dyn RemoteStorage>,
    ) -> t4::RemoteCacheBuilder {
        let mut builder = RemoteCache::builder(source)
            .with_memory_capacity(scenario.memory_blocks * BLOCK_SIZE)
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
    fn assert_at_rest(cache: &RemoteCache) {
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
            for op in &scenario.ops {
                match op {
                    RemoteOp::Read {
                        handle,
                        range,
                        intent,
                        retain_pin,
                    } => {
                        let (file, content) = &files[*handle];
                        let expected = ByteRange::Bounded(range.clone()).resolve(content.size());
                        let actual = file.read(range.clone(), *intent).await;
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
                            AdmitTarget::ImmutableAlpha => {
                                (0usize, "alpha".to_owned(), None, active_specs[0].content)
                            }
                            AdmitTarget::ImmutableBeta => {
                                (3usize, "beta".to_owned(), None, active_specs[3].content)
                            }
                            AdmitTarget::VersionV3Alpha { slot } => (
                                slot,
                                "alpha".to_owned(),
                                Some("v3".to_owned()),
                                scenario.alpha_v3_content,
                            ),
                            AdmitTarget::VersionV3Beta => (
                                4usize,
                                "beta".to_owned(),
                                Some("v3".to_owned()),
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
                            PieceShape::Empty => (
                                Some("empty".into()),
                                RemoteContent::new(0, 0),
                                vec![Bytes::new()],
                            ),
                            PieceShape::MetadataOnlyOverflow => (
                                Some("overflow".into()),
                                RemoteContent::Overflow,
                                RemoteContent::overflow_pieces().collect(),
                            ),
                        };
                        source.register(path.clone(), version.clone(), content);
                        superseded.push(files[slot].clone());
                        let admitted = cache
                            .admit_committed(path.clone(), version.clone(), chunk_pieces)
                            .await;
                        assert_eq!(admitted.path(), path);
                        assert_eq!(admitted.version(), version.as_deref());
                        assert_eq!(admitted.size(), content.size());
                        if version.is_some() {
                            for (old, _) in files.iter().chain(&superseded) {
                                if old.path() == path
                                    && old.version().is_some()
                                    && old.version() != version.as_deref()
                                    && old.size() > 0
                                {
                                    assert!(old.try_read_memory(0..1).is_none());
                                }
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
fn immutable_cache_paths_survive_version_replacement_in_both_directions() {
    block_on(async {
        for path in ["alpha", "dir/\0part.parquet", &"p".repeat(1023)] {
            let source = VersionedRemoteSource::new(&[], vec![]);
            let cache = RemoteCache::builder(source)
                .with_memory_capacity(4 * BLOCK_SIZE)
                .build()
                .unwrap();
            let immutable = cache
                .admit_committed(path, None, [Bytes::from_static(b"I")])
                .await;
            for version in ["", "v3"] {
                let versioned = cache
                    .admit_committed(path, Some(version.into()), [Bytes::from_static(b"V")])
                    .await;
                assert_eq!(immutable.try_read_memory(0..1).unwrap().as_ref(), b"I");
                cache
                    .admit_committed(path, None, [Bytes::from_static(b"I")])
                    .await;
                assert_eq!(versioned.try_read_memory(0..1).unwrap().as_ref(), b"V");
                let metadata = cache
                    .admit_committed(
                        path,
                        Some("overflow".into()),
                        RemoteContent::overflow_pieces(),
                    )
                    .await;
                assert!(metadata.try_read_memory(0..1).is_none());
                assert!(versioned.try_read_memory(0..1).is_none());
                assert_eq!(immutable.try_read_memory(0..1).unwrap().as_ref(), b"I");
            }
        }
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
            source.register(path.into(), Some("v1".into()), old);
        }
        let alpha = |cache: &RemoteCache| cache.open("alpha", Some("v1".into()), old.size());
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
                let version = Some("v2".to_owned());
                source.register(path.into(), version.clone(), new);
                let bytes = Bytes::from(new.bytes(0..new.size()));
                cache.admit_committed(path, version, [bytes]).await;
            }
            assert_eq!(source.retired().len(), 2);
            let beta = cache.open("beta", Some("v1".into()), old.size());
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
        assert_eq!(pending[0].version.as_deref(), Some("v1"));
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
        source.register(
            "alpha".into(),
            Some(String::new()),
            RemoteContent::new(42, 17),
        );
        let old = |cache: &RemoteCache| cache.open("alpha", Some(String::new()), 17);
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
            let new = cache
                .admit_committed("alpha", Some("v3".into()), pieces)
                .await;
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

#[derive(Default)]
struct PeerWakeSignal {
    woken: Mutex<bool>,
    ready: std::sync::Condvar,
}

impl std::task::Wake for PeerWakeSignal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.woken.lock().unwrap() = true;
        self.ready.notify_all();
    }
}

impl PeerWakeSignal {
    fn clear(&self) {
        *self.woken.lock().unwrap() = false;
    }

    fn wait(&self, timeout: Duration) -> bool {
        let guard = self.woken.lock().unwrap();
        let (mut guard, _) = self
            .ready
            .wait_timeout_while(guard, timeout, |woken| !*woken)
            .unwrap();
        std::mem::replace(&mut *guard, false)
    }
}

#[derive(Default)]
struct VirtualClock {
    now: Duration,
    alarms: BTreeMap<Duration, Vec<std::sync::Weak<TestGate>>>,
}

impl VirtualClock {
    const MAX_TICKS: usize = 1024;

    fn sleep(&mut self, delay: Duration) -> futures_util::future::BoxFuture<'static, ()> {
        let gate = Arc::new(TestGate::default());
        self.alarms
            .entry(self.now + delay)
            .or_default()
            .push(Arc::downgrade(&gate));
        Box::pin(async move { gate.wait().await })
    }

    fn advance(&mut self) -> bool {
        while let Some((at, alarms)) = self.alarms.pop_first() {
            let mut fired = false;
            for alarm in alarms.into_iter().filter_map(|alarm| alarm.upgrade()) {
                alarm.open();
                fired = true;
            }
            if fired {
                self.now = at;
                return true;
            }
        }
        false
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum StallTarget {
    FirstGet,
    MergedSecondGet,
    LateRacerError,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum PeerPolicy {
    FetchRuns,
    CustomLateRace,
    RaceStragglers,
}

struct PeerReads {
    mode: PeerPolicy,
    stragglers: RaceStragglers,
    delays: Arc<Mutex<Vec<Duration>>>,
}

impl ReadPolicy for PeerReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let plan = match self.mode {
            PeerPolicy::FetchRuns => FetchRuns::default().plan(read),
            PeerPolicy::RaceStragglers => self.stragglers.plan(read),
            PeerPolicy::CustomLateRace => {
                let plan = FetchRuns::default().plan(read);
                ReadPlan::new(
                    plan.gets()
                        .iter()
                        .map(|get| {
                            let delay = if get.blocks().start % 2 == 0 {
                                500
                            } else {
                                1500
                            };
                            get.clone().with_late_race(Duration::from_millis(delay))
                        })
                        .collect(),
                )
            }
        };
        for get in plan.gets() {
            if let Some(delay) = get.late_race() {
                if self.mode == PeerPolicy::RaceStragglers {
                    let blocks = get.blocks();
                    let len =
                        read.block_bytes(blocks.end - 1).end - read.block_bytes(blocks.start).start;
                    assert_eq!(delay, self.stragglers.trigger_for(len));
                }
                self.delays.lock().unwrap().push(delay);
            }
        }
        plan
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        #[cfg(feature = "simulation")]
        if matches!(
            event.io(),
            t4::policy::Io::Get {
                path: b"sample",
                ..
            }
        ) {
            // Fill the quantile window with one reproducible transfer sample.
            for _ in 0..RaceStragglers::HEARD {
                self.stragglers.on_io(event);
            }
            return;
        }
        self.stragglers.on_io(event);
    }
}

struct StalledSource {
    #[cfg(feature = "simulation")]
    sim: t4::sim::Simulation,
    content: ObjectContent,
    target: StallTarget,
    first_gate: Arc<TestGate>,
    partial: bool,
    clock: Arc<Mutex<VirtualClock>>,
    calls: Mutex<Vec<(Range<u64>, Duration)>>,
    extra: Arc<TestGate>,
    finish: Arc<TestGate>,
}

#[async_trait]
impl RemoteStorage for StalledSource {
    async fn get(
        &self,
        _path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        use futures_util::StreamExt;
        #[cfg(feature = "simulation")]
        if _path == "sample" {
            let sim = self.sim.clone();
            sim.advance_time(Duration::from_millis(10));
            return Ok(Box::pin(stream::once(async move {
                sim.advance_time(Duration::from_millis(100));
                Ok(Bytes::from(vec![0; BLOCK_SIZE as usize]))
            })));
        }
        let index = {
            let mut calls = self.calls.lock().unwrap();
            calls.push((range.clone(), self.clock.lock().unwrap().now));
            calls.len() - 1
        };
        let mut bytes = Bytes::from(self.content.bytes(range.clone()));
        if index == 0 {
            let gate = Arc::clone(&self.first_gate);
            let n = if self.partial {
                bytes.len().min(PAGE_SIZE as usize) / 2
            } else {
                0
            };
            let head = bytes.split_to(n);
            return Ok(Box::pin(
                stream::iter((!head.is_empty()).then_some(Ok(head))).chain(stream::once(
                    async move {
                        gate.wait().await;
                        Ok(bytes)
                    },
                )),
            ));
        }
        if self.target != StallTarget::FirstGet && range.start >= 2 * BLOCK_SIZE {
            if index == 1 {
                assert_eq!(range, 2 * BLOCK_SIZE..self.content.size());
                let head = bytes.split_to(PAGE_SIZE as usize);
                let next = bytes.split_to(17);
                let extra = Arc::clone(&self.extra);
                let finish = Arc::clone(&self.finish);
                return Ok(Box::pin(
                    stream::iter([Ok(head)])
                        .chain(stream::once(async move {
                            extra.wait().await;
                            Ok(next)
                        }))
                        .chain(stream::once(async move {
                            finish.wait().await;
                            Ok(bytes)
                        })),
                ));
            }
            self.extra.open();
            if range.start == 2 * BLOCK_SIZE + PAGE_SIZE {
                if self.target == StallTarget::LateRacerError {
                    return Err("late GET failed".into());
                }
                // The original body advances 17 bytes after the racer chooses its offset.
                VersionedRemoteSource::yield_once().await;
            } else {
                assert_eq!(range, 2 * BLOCK_SIZE..3 * BLOCK_SIZE);
                self.finish.open();
            }
        }
        Ok(Box::pin(stream::iter([Ok(bytes)])))
    }
}

#[derive(Clone, Copy, Debug)]
enum StallPlacementMode {
    Clock,
    Memory,
    Disk,
    Discard,
    Bypass,
}

#[derive(Clone, Debug)]
struct StalledPeerScenario {
    memory_blocks: u64,
    #[cfg(unix)]
    disk_blocks: Option<u64>,
    placement: StallPlacementMode,
    file_size: u64,
    stalled_range: Range<u64>,
    peer_ranges: Vec<Range<u64>>,
    stall_after_partial: bool,
    network_cap_blocks: Option<u64>,
    merged_up_to_blocks: u64,
    read_policy: PeerPolicy,
    stall_target: StallTarget,
    resume_stalled: bool,
    immutable: bool,
}

impl StalledPeerScenario {
    fn merge_peers(&mut self, tail: u64) {
        self.network_cap_blocks = Some(2);
        self.merged_up_to_blocks = self.merged_up_to_blocks.max(2);
        self.stalled_range = 0..2 * BLOCK_SIZE;
        self.file_size = 3 * BLOCK_SIZE + tail;
        self.peer_ranges = vec![
            2 * BLOCK_SIZE..3 * BLOCK_SIZE,
            3 * BLOCK_SIZE..self.file_size,
        ];
        if matches!(self.placement, StallPlacementMode::Bypass) {
            self.placement = StallPlacementMode::Discard;
        }
        if self.stall_target == StallTarget::LateRacerError
            && self.read_policy == PeerPolicy::FetchRuns
        {
            self.read_policy = PeerPolicy::CustomLateRace;
        }
    }

    fn bounded_nonempty_range(
        u: &mut Unstructured<'_>,
        file_size: u64,
    ) -> arbitrary::Result<Range<u64>> {
        let start = u.int_in_range(0u64..=(file_size - 1))?;
        let max_len = (file_size - start).min(2 * BLOCK_SIZE);
        let len = u.int_in_range(1u64..=max_len)?;
        Ok(start..(start + len))
    }
}

impl<'a> Arbitrary<'a> for StalledPeerScenario {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let memory_blocks = u.int_in_range(1u64..=2)?;
        let disk_blocks = if u.arbitrary()? {
            Some(u.int_in_range(2u64..=4)?)
        } else {
            None
        };
        #[cfg(not(unix))]
        let _ = disk_blocks;
        let placement = match u.choose_index(5)? {
            0 => StallPlacementMode::Clock,
            1 => StallPlacementMode::Memory,
            2 => StallPlacementMode::Disk,
            3 => StallPlacementMode::Discard,
            _ => StallPlacementMode::Bypass,
        };
        let file_size = FileSize::arbitrary_within(u, 3)?.bytes().max(1);
        let stalled_range = Self::bounded_nonempty_range(u, file_size)?;
        let peer_count = u.int_in_range(1usize..=3)?;
        let mut peer_ranges = Vec::with_capacity(peer_count);
        // Bias first peer into the same first block as `stalled_range` so `InFlight` stall
        // recovery is directly exercised alongside wider ranges.
        let stalled_block_start = (stalled_range.start / BLOCK_SIZE) * BLOCK_SIZE;
        let stalled_block_end = (stalled_block_start + BLOCK_SIZE).min(file_size);
        let p0_start = u.int_in_range(stalled_block_start..=(stalled_block_end - 1))?;
        let p0_end = u.int_in_range((p0_start + 1)..=file_size)?;
        peer_ranges.push(p0_start..p0_end);
        for _ in 1..peer_count {
            peer_ranges.push(Self::bounded_nonempty_range(u, file_size)?);
        }

        let stall_target = *u.choose(&[
            StallTarget::FirstGet,
            StallTarget::FirstGet,
            StallTarget::MergedSecondGet,
            StallTarget::LateRacerError,
        ])?;
        let mut scenario = Self {
            memory_blocks,
            #[cfg(unix)]
            disk_blocks,
            placement,
            file_size,
            stalled_range,
            peer_ranges,
            stall_after_partial: u.arbitrary()?,
            network_cap_blocks: *u.choose(&[None, Some(1), Some(2)])?,
            merged_up_to_blocks: *u.choose(&[0, 2, 4])?,
            read_policy: *u.choose(&[
                PeerPolicy::FetchRuns,
                PeerPolicy::CustomLateRace,
                PeerPolicy::RaceStragglers,
            ])?,
            stall_target,
            resume_stalled: u.arbitrary()?,
            immutable: u.arbitrary()?,
        };
        if stall_target != StallTarget::FirstGet {
            scenario.merge_peers(*u.choose(&[BLOCK_SIZE, BLOCK_SIZE / 2, PAGE_SIZE])?);
        }
        Ok(scenario)
    }
}

struct StalledPeerHarness;

impl StalledPeerHarness {
    #[cfg_attr(
        feature = "simulation",
        expect(
            clippy::cognitive_complexity,
            reason = "The assertions follow one scenario in execution order."
        )
    )]
    fn run(scenario: &StalledPeerScenario) {
        let content = ObjectContent::new(77, scenario.file_size);
        let first_gate = Arc::new(TestGate::default());
        let clock = Arc::new(Mutex::new(VirtualClock::default()));
        let delays = Arc::new(Mutex::new(Vec::new()));
        let merged = scenario.stall_target != StallTarget::FirstGet;
        let source = Arc::new(StalledSource {
            #[cfg(feature = "simulation")]
            sim: t4::sim::Simulation::new(17),
            content,
            target: scenario.stall_target,
            first_gate: Arc::clone(&first_gate),
            partial: scenario.stall_after_partial,
            clock: Arc::clone(&clock),
            calls: Mutex::new(Vec::new()),
            extra: Arc::new(TestGate::default()),
            finish: Arc::new(TestGate::default()),
        });

        let configure = |mut builder: t4::RemoteCacheBuilder| {
            #[cfg(feature = "simulation")]
            if merged {
                builder = builder.with_simulation(&source.sim);
            }
            let timers = Arc::clone(&clock);
            builder = builder
                .with_memory_capacity(scenario.memory_blocks * BLOCK_SIZE)
                .with_direct_io(false)
                .with_read_policy(PeerReads {
                    mode: scenario.read_policy,
                    stragglers: RaceStragglers::default(),
                    delays: Arc::clone(&delays),
                })
                .with_sleep(move |delay| timers.lock().unwrap().sleep(delay))
                .with_waiting_gets_merged(scenario.merged_up_to_blocks * BLOCK_SIZE)
                .with_in_flight_wait_timeout(if merged {
                    Duration::from_secs(2)
                } else {
                    Duration::from_millis(25)
                });
            if let Some(cap) = scenario.network_cap_blocks {
                builder = builder.with_network_rate(cap * BLOCK_SIZE, Duration::from_secs(1));
            }
            match scenario.placement {
                StallPlacementMode::Clock => builder,
                StallPlacementMode::Bypass => builder
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Bypass)),
                StallPlacementMode::Memory => builder
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory)),
                StallPlacementMode::Disk => builder
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk)),
                StallPlacementMode::Discard => builder.with_placement_policy(|sizes| {
                    FixedPlacementPolicy::new(sizes, Admit::Discard)
                }),
            }
        };

        let (_dir, cache) = {
            #[cfg(unix)]
            let built_disk = scenario.disk_blocks.map(|disk_blocks| {
                let dir = tempfile::tempdir().expect("tempdir");
                let builder = configure(RemoteCache::builder(
                    Arc::clone(&source) as Arc<dyn RemoteStorage>
                ))
                .with_disk_file(dir.path().join("stall.cache"), disk_blocks * BLOCK_SIZE);
                (Some(dir), builder.build().unwrap())
            });
            #[cfg(unix)]
            let pair = built_disk.unwrap_or_else(|| {
                let cache = configure(RemoteCache::builder(
                    Arc::clone(&source) as Arc<dyn RemoteStorage>
                ))
                .build()
                .expect("memory-only stalled-peer RemoteCache builds");
                (None, cache)
            });
            #[cfg(not(unix))]
            let pair = (
                None::<tempfile::TempDir>,
                configure(RemoteCache::builder(
                    Arc::clone(&source) as Arc<dyn RemoteStorage>
                ))
                .build()
                .expect("memory-only stalled-peer RemoteCache builds"),
            );
            pair
        };

        #[cfg(feature = "simulation")]
        if merged && scenario.read_policy == PeerPolicy::RaceStragglers {
            let sample = cache.open("sample", Some("v1".into()), BLOCK_SIZE);
            block_on(sample.read(0..BLOCK_SIZE, None)).unwrap();
        }
        let version = (!scenario.immutable).then(|| "v1".to_owned());
        let file = cache.open("stalled-obj", version, scenario.file_size);

        let mut noop_cx = Context::from_waker(Waker::noop());
        let mut stalled_fut = Box::pin(file.read(scenario.stalled_range.clone(), None));
        assert!(
            stalled_fut.as_mut().poll(&mut noop_cx).is_pending(),
            "first reader must stall on gated primary GET"
        );

        delays.lock().unwrap().clear();
        let mut peers = pin!(join_all(
            scenario
                .peer_ranges
                .iter()
                .map(|range| file.read(range.clone(), None))
        ));
        let mut primary = Some(stalled_fut);
        let wake_signal = Arc::new(PeerWakeSignal::default());
        let waker = Waker::from(Arc::clone(&wake_signal));
        let mut cx = Context::from_waker(&waker);
        if merged {
            assert!(peers.as_mut().poll(&mut cx).is_pending());
            assert_eq!(source.calls.lock().unwrap().len(), 1);
            // Release the full permit only after both neighboring peers enter the queue.
            drop(primary.take());
        }
        let mut alarm_ticks = 0usize;
        let peer_results = loop {
            wake_signal.clear();
            if let Poll::Ready(results) = peers.as_mut().poll(&mut cx) {
                break results;
            }
            if clock.lock().unwrap().advance() {
                alarm_ticks += 1;
                assert!(
                    alarm_ticks <= VirtualClock::MAX_TICKS,
                    "stalled peers exceeded the tick limit: {scenario:?}"
                );
            } else {
                assert!(
                    wake_signal.wait(Duration::from_secs(5)),
                    "stalled peers timed out awaiting real I/O wake without live virtual alarms: {scenario:?}"
                );
            }
        };
        if merged {
            let calls = source.calls.lock().unwrap();
            let delays = delays.lock().unwrap();
            if scenario.read_policy != PeerPolicy::FetchRuns {
                assert_eq!(delays.len(), 2);
                let minimum = *delays.iter().min().unwrap();
                assert_eq!(calls[2].0, 2 * BLOCK_SIZE + PAGE_SIZE..scenario.file_size);
                let elapsed = calls[2].1 - calls[1].1;
                assert!(elapsed <= minimum);
                // The host clock subtracts elapsed time before the call to the sleep provider.
                // A simulated clock stays fixed until the driver advances the virtual timer.
                #[cfg(feature = "simulation")]
                assert_eq!(elapsed, minimum);
                if scenario.read_policy == PeerPolicy::CustomLateRace {
                    assert_eq!(minimum, Duration::from_millis(500));
                }
                #[cfg(feature = "simulation")]
                if scenario.read_policy == PeerPolicy::RaceStragglers {
                    let tail = scenario.file_size - 3 * BLOCK_SIZE;
                    assert_eq!(
                        minimum,
                        Duration::from_micros(10_000 + 100_000 * tail / BLOCK_SIZE)
                    );
                }
            }
            if scenario.read_policy == PeerPolicy::FetchRuns
                || scenario.stall_target == StallTarget::LateRacerError
            {
                assert_eq!(calls.last().unwrap().0, 2 * BLOCK_SIZE..3 * BLOCK_SIZE);
            } else {
                assert_eq!(calls.len(), 3, "the late racer must finish both peers");
            }
        }

        for (range, got) in scenario.peer_ranges.iter().zip(peer_results) {
            let bytes = got.expect("peer read must recover");
            assert_eq!(bytes.as_ref(), &content.bytes(range.clone())[..]);
            PageAlignment::assert_offset(&bytes, range.start, "stalled-peer recovery read");
        }

        first_gate.open();
        if let Some(stalled_fut) = primary
            && scenario.resume_stalled
        {
            let primary = block_on(stalled_fut).expect("resumed stalled reader must succeed");
            assert_eq!(
                primary.as_ref(),
                &content.bytes(scenario.stalled_range.clone())[..]
            );
            PageAlignment::assert_offset(
                &primary,
                scenario.stalled_range.start,
                "resumed stalled primary read",
            );
        }

        // Follow-up read verifies the late or dropped stalled reader left cached blocks coherent.
        let verify_range = 0..scenario.file_size.min(BLOCK_SIZE + 513);
        let after = block_on(file.read(verify_range.clone(), None)).unwrap();
        assert_eq!(after.as_ref(), &content.bytes(verify_range)[..]);
        PageAlignment::assert_offset(&after, 0, "post-stall coherence read");
        drop(after);

        #[cfg(feature = "__fuzz")]
        RemoteHarness::assert_at_rest(&cache);
    }
}

#[test]
fn remote_cache_stalled_peer_recovery_matches_reference_model() {
    let mut completed = 0usize;
    arbtest(|u| {
        let scenario: StalledPeerScenario = u.arbitrary()?;
        StalledPeerHarness::run(&scenario);
        completed += 1;
        Ok(())
    })
    .budget_ms(PropertyBudget::ms(200))
    .size_min(64)
    .size_max(512)
    .run();
    assert!(completed > 0, "expected at least one completed scenario");
}

#[test]
fn remote_cache_stalled_peer_deterministic_seeds() {
    let mut completed = 0usize;
    let mut saw_resume = false;
    let mut saw_drop = false;
    let mut saw_tight_cap = false;
    for seed in [
        0x7001_0001_0000_0100u64,
        0x7002_0002_0000_0100u64,
        0x7003_0003_0000_0100u64,
        0x7004_0004_0000_0100u64,
        0x7005_0005_0000_0100u64,
        0x7006_0006_0000_0100u64,
        0x8580_a777_0000_009c,
    ] {
        arbtest(|u| {
            let scenario: StalledPeerScenario = u.arbitrary()?;
            if scenario.stall_target == StallTarget::FirstGet {
                saw_resume |= scenario.resume_stalled;
                saw_drop |= !scenario.resume_stalled;
            }
            saw_tight_cap |= scenario.network_cap_blocks == Some(1);
            StalledPeerHarness::run(&scenario);
            if completed == 0 {
                let mut merged = scenario;
                merged.placement = StallPlacementMode::Discard;
                #[cfg(unix)]
                {
                    merged.disk_blocks = None;
                }
                merged.stall_target = StallTarget::MergedSecondGet;
                merged.merge_peers(BLOCK_SIZE / 2);
                for policy in [
                    PeerPolicy::FetchRuns,
                    PeerPolicy::RaceStragglers,
                    PeerPolicy::CustomLateRace,
                ] {
                    merged.read_policy = policy;
                    StalledPeerHarness::run(&merged);
                }
                merged.stall_target = StallTarget::LateRacerError;
                StalledPeerHarness::run(&merged);
            }
            completed += 1;
            Ok(())
        })
        .seed(seed)
        .run();
    }
    assert_eq!(completed, 7);
    assert!(
        saw_resume && saw_drop && saw_tight_cap,
        "stalled-peer seeds must cover resumed and dropped primary readers and tight network cap"
    );
}
