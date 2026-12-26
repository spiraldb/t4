use std::collections::HashMap;
use std::ops::Range;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use arbtest::arbitrary::{self, Arbitrary, Unstructured};
use arbtest::arbtest;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::join_all;
use futures_util::stream;
use pollster::block_on;
use t4::policy::{
    Admit, BlockKey, BlockRead, BlockWrite, ChunkId, DiskHit, FetchRuns, FixedPlacementPolicy,
    MemoryVictim, PlacementPolicy, ReadIntent, Tier, TierSizes, VictimAction,
};
use t4::{RemoteByteStream, RemoteCache, RemoteFile, RemoteResult, RemoteStorage};
use t4_models::{
    BLOCK_SIZE, ByteRange, ByteScript, FileSize, ObjectContent, PAGE_SIZE, PageAlignment,
};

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

#[derive(Clone, Debug)]
struct RemoteHandleSpec {
    path: String,
    version: Option<String>,
    content: ObjectContent,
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
    policy: RemotePolicyMode,
    handles: Vec<RemoteHandleSpec>,
    alpha_v3_content: ObjectContent,
    beta_v3_content: ObjectContent,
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
        #[cfg(unix)]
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

        // Include same path with both `None` (immutable) and `Some(etag)` versions to verify
        // distinct keys never collide and versioned slots can upgrade to `Some("v3")`.
        let templates: [(&str, Option<&str>); 5] = [
            ("alpha", None),
            ("alpha", Some("v1")),
            ("alpha", Some("v2")),
            ("beta", None),
            ("beta", Some("v1")),
        ];
        let mut handles = Vec::with_capacity(templates.len());
        for (idx, (path, version)) in templates.into_iter().enumerate() {
            let size = FileSize::arbitrary_within(u, 2)?.bytes();
            handles.push(RemoteHandleSpec {
                path: path.to_owned(),
                version: version.map(str::to_owned),
                content: ObjectContent::new((idx as u64) + 1, size),
            });
        }
        let alpha_v3_content = ObjectContent::new(101, FileSize::arbitrary_within(u, 2)?.bytes());
        let beta_v3_content = ObjectContent::new(102, FileSize::arbitrary_within(u, 2)?.bytes());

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
                    range: ByteRange::arbitrary_bounded_within(u, 2)?,
                    intent: Self::arbitrary_intent(u)?,
                    retain_pin: u.arbitrary()?,
                },
                4 | 5 => RemoteOp::TryReadMemory {
                    handle: u.choose_index(handles.len())?,
                    range: ByteRange::arbitrary_bounded_within(u, 2)?,
                    retain_pin: u.arbitrary()?,
                },
                6 => RemoteOp::ConcurrentReads {
                    reads: [
                        (
                            u.choose_index(handles.len())?,
                            ByteRange::arbitrary_bounded_within(u, 2)?,
                        ),
                        (
                            u.choose_index(handles.len())?,
                            ByteRange::arbitrary_bounded_within(u, 2)?,
                        ),
                        (
                            u.choose_index(handles.len())?,
                            ByteRange::arbitrary_bounded_within(u, 2)?,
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
                        pieces: u.int_in_range(1u8..=5)?,
                        split_seed: u.arbitrary()?,
                    }
                }
                9 => RemoteOp::CancelRead {
                    handle: u.choose_index(handles.len())?,
                    range: ByteRange::arbitrary_bounded_within(u, 2)?,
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
            policy,
            handles,
            alpha_v3_content,
            beta_v3_content,
            ops,
        })
    }
}

struct VersionedRemoteSource {
    entries: Mutex<HashMap<(String, Option<String>), ObjectContent>>,
    chunk_script: ByteScript,
}

impl VersionedRemoteSource {
    fn new(handles: &[RemoteHandleSpec], script: Vec<u8>) -> Arc<Self> {
        let entries = handles
            .iter()
            .map(|spec| ((spec.path.clone(), spec.version.clone()), spec.content))
            .collect();
        Arc::new(Self {
            entries: Mutex::new(entries),
            chunk_script: ByteScript::new(script),
        })
    }

    fn register(&self, path: String, version: Option<String>, content: ObjectContent) {
        self.entries
            .lock()
            .unwrap()
            .insert((path, version), content);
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
        let content = self
            .entries
            .lock()
            .unwrap()
            .get(&(path.to_owned(), version.map(str::to_owned)))
            .copied()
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
    content: ObjectContent,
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
        Self::make_base_builder(scenario, source)
            .with_disk_file(dir.join("remote.cache"), disk_blocks * BLOCK_SIZE)
            .with_log_file(dir.join("remote.log"))
            .build()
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
        content: &ObjectContent,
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
        let source_dyn: Arc<dyn RemoteStorage> = source.clone();
        #[cfg(unix)]
        let (dir, mut cache) = Self::build_cache(scenario, Arc::clone(&source_dyn));
        #[cfg(not(unix))]
        let (dir, cache) = Self::build_cache(scenario, Arc::clone(&source_dyn));

        let mut active_specs = scenario.handles.clone();
        let mut files: Vec<(RemoteFile, ObjectContent)> = active_specs
            .iter()
            .map(|spec| {
                (
                    cache.open(spec.path.clone(), spec.version.clone(), spec.content.size()),
                    spec.content,
                )
            })
            .collect();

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
                            let _ = Self::verify_read_outcome(
                                actual,
                                expected,
                                content,
                                range,
                                "RemoteFile concurrent read",
                            );
                        }
                    }
                    RemoteOp::AdmitCommitted {
                        target,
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
                        source.register(path.clone(), version.clone(), content);
                        let full = Bytes::from(content.whole_bytes());
                        let chunk_pieces = Self::split_into_pieces(full, *pieces, *split_seed);
                        let admitted = cache
                            .admit_committed(path.clone(), version.clone(), chunk_pieces)
                            .await;
                        assert_eq!(admitted.path(), path);
                        assert_eq!(admitted.version(), version.as_deref());
                        assert_eq!(admitted.size(), content.size());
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
                            let _ = Self::verify_read_outcome(
                                actual,
                                expected,
                                content,
                                range,
                                "RemoteFile::read (completed before cancel)",
                            );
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
                            drop(cache);
                            cache = Self::open_disk_cache(
                                scenario,
                                Arc::clone(&source_dyn),
                                dir.path(),
                                disk_blocks,
                            )
                            .expect("reopening RemoteCache on disk + log files succeeds");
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
            for held in &retained {
                held.verify_intact();
            }
            retained.clear();
            #[cfg(feature = "__fuzz")]
            Self::assert_at_rest(&cache);
        });
        let _ = dir;
    }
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

struct ManualSleepGate {
    state: Mutex<(bool, Vec<Waker>)>,
}

impl ManualSleepGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((false, Vec::new())),
        })
    }

    fn open(&self) {
        let wakers = {
            let mut state = self.state.lock().unwrap();
            state.0 = true;
            std::mem::take(&mut state.1)
        };
        for waker in wakers {
            waker.wake();
        }
    }

    async fn wait(&self) {
        std::future::poll_fn(|cx| {
            let mut state = self.state.lock().unwrap();
            if state.0 {
                Poll::Ready(())
            } else {
                state.1.push(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

struct PeerWake(std::sync::mpsc::SyncSender<()>);

impl std::task::Wake for PeerWake {
    fn wake(self: Arc<Self>) {
        // A single signal covers all peers and all new timers.
        let _ = self.0.try_send(());
    }
}

#[derive(Default)]
struct ControlledSleeps {
    gates: Arc<Mutex<Vec<Arc<ManualSleepGate>>>>,
}

impl ControlledSleeps {
    fn make_sleep(
        &self,
        expected_timeout: Duration,
        driver: Waker,
    ) -> impl Fn(Duration) -> futures_util::future::BoxFuture<'static, ()> + Send + Sync + 'static
    {
        let gates = Arc::clone(&self.gates);
        move |duration| {
            assert_eq!(
                duration, expected_timeout,
                "unexpected sleep duration requested"
            );
            let gate = ManualSleepGate::new();
            gates.lock().unwrap().push(Arc::clone(&gate));
            driver.wake_by_ref();
            Box::pin(async move {
                gate.wait().await;
            })
        }
    }

    fn open_all(&self) {
        let snapshot = std::mem::take(&mut *self.gates.lock().unwrap());
        for gate in &snapshot {
            gate.open();
        }
    }
}

struct StallFirstRemoteSource {
    content: ObjectContent,
    first_gate: Arc<ManualSleepGate>,
    stall_after_partial: bool,
    gets: Mutex<usize>,
}

impl StallFirstRemoteSource {
    fn new(
        content: ObjectContent,
        first_gate: Arc<ManualSleepGate>,
        stall_after_partial: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            content,
            first_gate,
            stall_after_partial,
            gets: Mutex::new(0),
        })
    }
}

#[async_trait]
impl RemoteStorage for StallFirstRemoteSource {
    async fn get(
        &self,
        _path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        let call_idx = {
            let mut gets = self.gets.lock().unwrap();
            let current = *gets;
            *gets += 1;
            current
        };
        let slice = Bytes::from(self.content.bytes(range));
        if call_idx == 0 {
            let gate = Arc::clone(&self.first_gate);
            if self.stall_after_partial && slice.len() > 64 {
                let cut = (slice.len() / 2).min(PAGE_SIZE as usize);
                let head = slice.slice(..cut);
                let tail = slice.slice(cut..);
                return Ok(Box::pin(stream::unfold(0u8, move |stage| {
                    let gate = Arc::clone(&gate);
                    let head = head.clone();
                    let tail = tail.clone();
                    async move {
                        match stage {
                            0 => Some((Ok(head), 1)),
                            1 => {
                                gate.wait().await;
                                Some((Ok(tail), 2))
                            }
                            _ => None,
                        }
                    }
                })));
            }
            return Ok(Box::pin(stream::unfold(Some(slice), move |pending| {
                let gate = Arc::clone(&gate);
                async move {
                    let bytes = pending?;
                    gate.wait().await;
                    Some((Ok(bytes), None))
                }
            })));
        }
        Ok(Box::pin(stream::iter([Ok(slice)])))
    }
}

#[derive(Clone, Copy, Debug)]
enum StallPlacementMode {
    Clock,
    Memory,
    Disk,
    Discard,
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
    tight_network_cap: bool,
    resume_stalled: bool,
    immutable: bool,
}

impl StalledPeerScenario {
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
        #[cfg(unix)]
        let disk_blocks = if u.arbitrary()? {
            Some(u.int_in_range(2u64..=4)?)
        } else {
            None
        };
        let placement = match u.choose_index(4)? {
            0 => StallPlacementMode::Clock,
            1 => StallPlacementMode::Memory,
            2 => StallPlacementMode::Disk,
            _ => StallPlacementMode::Discard,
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

        Ok(Self {
            memory_blocks,
            #[cfg(unix)]
            disk_blocks,
            placement,
            file_size,
            stalled_range,
            peer_ranges,
            stall_after_partial: u.arbitrary()?,
            tight_network_cap: u.arbitrary()?,
            resume_stalled: u.arbitrary()?,
            immutable: u.arbitrary()?,
        })
    }
}

struct StalledPeerHarness;

impl StalledPeerHarness {
    const MAX_PEER_WAKES: usize = 1024;
    const TIMEOUT: Duration = Duration::from_millis(25);

    fn run(scenario: &StalledPeerScenario) {
        let content = ObjectContent::new(77, scenario.file_size);
        let first_gate = ManualSleepGate::new();
        let (signal, events) = std::sync::mpsc::sync_channel(1);
        let driver = Waker::from(Arc::new(PeerWake(signal)));
        let sleeps = ControlledSleeps::default();
        let source = StallFirstRemoteSource::new(
            content,
            Arc::clone(&first_gate),
            scenario.stall_after_partial,
        );

        let configure = |mut builder: t4::RemoteCacheBuilder| {
            builder = builder
                .with_memory_capacity(scenario.memory_blocks * BLOCK_SIZE)
                .with_direct_io(false)
                .with_read_policy(FetchRuns::default())
                .with_sleep(sleeps.make_sleep(Self::TIMEOUT, driver.clone()))
                .with_in_flight_wait_timeout(Self::TIMEOUT);
            if scenario.tight_network_cap {
                builder = builder.with_network_rate(BLOCK_SIZE, Duration::from_secs(1));
            }
            match scenario.placement {
                StallPlacementMode::Clock => builder,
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
                    source.clone() as Arc<dyn RemoteStorage>
                ))
                .with_disk_file(dir.path().join("stall.cache"), disk_blocks * BLOCK_SIZE);
                (Some(dir), builder.build().unwrap())
            });
            #[cfg(unix)]
            let pair = built_disk.unwrap_or_else(|| {
                let cache = configure(RemoteCache::builder(
                    source.clone() as Arc<dyn RemoteStorage>
                ))
                .build()
                .expect("memory-only stalled-peer RemoteCache builds");
                (None, cache)
            });
            #[cfg(not(unix))]
            let pair = (
                None::<tempfile::TempDir>,
                configure(RemoteCache::builder(
                    source.clone() as Arc<dyn RemoteStorage>
                ))
                .build()
                .expect("memory-only stalled-peer RemoteCache builds"),
            );
            pair
        };

        let version = (!scenario.immutable).then(|| "v1".to_owned());
        let file = cache.open("stalled-obj", version, scenario.file_size);

        let mut cx = Context::from_waker(&driver);
        let mut stalled_fut = Box::pin(file.read(scenario.stalled_range.clone(), None));
        assert!(
            stalled_fut.as_mut().poll(&mut cx).is_pending(),
            "first reader must stall on gated primary GET"
        );

        // Each poll needs a peer wake or a new timer. The wake limit also catches
        // a peer that wakes the driver repeatedly without progress.
        let mut peers = pin!(join_all(
            scenario
                .peer_ranges
                .iter()
                .map(|range| file.read(range.clone(), None))
        ));
        let mut wakes = 0;
        let peer_results = loop {
            if let Poll::Ready(results) = peers.as_mut().poll(&mut cx) {
                break results;
            }
            wakes += 1;
            assert!(
                wakes <= Self::MAX_PEER_WAKES,
                "stalled peers exceeded the wake limit: {scenario:?}"
            );
            assert!(
                events.recv_timeout(Duration::from_secs(5)).is_ok(),
                "stalled peers did not recover: {scenario:?}"
            );
            sleeps.open_all();
        };

        for (range, got) in scenario.peer_ranges.iter().zip(peer_results) {
            let bytes = got.expect("peer read must recover");
            assert_eq!(bytes.as_ref(), &content.bytes(range.clone())[..]);
            PageAlignment::assert_offset(&bytes, range.start, "stalled-peer recovery read");
        }

        if scenario.resume_stalled {
            first_gate.open();
            sleeps.open_all();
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
        } else {
            drop(stalled_fut);
            first_gate.open();
        }

        // Follow-up read verifies the late or dropped stalled reader left cached blocks coherent.
        let verify_range = 0..scenario.file_size.min(BLOCK_SIZE + 513);
        let after = block_on(file.read(verify_range.clone(), None)).unwrap();
        assert_eq!(after.as_ref(), &content.bytes(verify_range.clone())[..]);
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
            saw_resume |= scenario.resume_stalled;
            saw_drop |= !scenario.resume_stalled;
            saw_tight_cap |= scenario.tight_network_cap;
            StalledPeerHarness::run(&scenario);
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
