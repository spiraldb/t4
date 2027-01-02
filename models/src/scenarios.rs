use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use arbitrary::Arbitrary;
use arbitrary::Unstructured;

use crate::BLOCK_SIZE;
use crate::ByteRange;
use crate::FileName;
use crate::FileSize;
use crate::PAGE_SIZE;
use crate::ReadRequest;

/// Policy configuration for placement decisions in generated scenarios.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PolicyChoice {
    Clock,
    Scripted(Vec<u8>),
}

/// Policy configuration for read planning in generated scenarios.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadsChoice {
    Default,
    Racing { stragglers: bool },
    Scripted(Vec<u8>),
}

/// Ordered subset of cache file indices opened by a build; the persistence log sits beside the
/// first index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheFileNames {
    indices: Vec<u64>,
}

impl CacheFileNames {
    pub const COUNT: u64 = 3;

    pub fn new(indices: Vec<u64>) -> Self {
        assert!(!indices.is_empty(), "cache file list must not be empty");
        Self { indices }
    }

    pub fn indices(&self) -> &[u64] {
        &self.indices
    }

    pub fn primary(&self) -> u64 {
        self.indices[0]
    }
}

impl<'a> Arbitrary<'a> for CacheFileNames {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let mut left: Vec<u64> = (0..Self::COUNT).collect();
        let mut indices = Vec::new();
        for _ in 0..u.int_in_range(1..=Self::COUNT)? {
            let picked = u.choose_index(left.len())?;
            indices.push(left.remove(picked));
        }
        Ok(Self { indices })
    }
}

/// Cache sizing and policy configuration shared by fuzz and property harnesses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TierConfig {
    memory_blocks: u64,
    /// `CacheFiles` requires the same whole-block capacity for every disk file.
    disk_blocks: u64,
    disk_files: CacheFileNames,
    memory_only: bool,
    with_log: bool,
    queue_depth: u32,
    use_default_queue_depth: bool,
    zero_copy_min_bytes: usize,
    /// `None` keeps the builder's default of 4 MiB.
    merged_up_to: Option<u64>,
    /// Nonzero only with `PolicyChoice::Clock`: the builder refuses it beside a custom policy.
    bypass_below: u64,
    policy: PolicyChoice,
    reads: ReadsChoice,
    /// Optional small log byte cap triggering online log compaction during short scenarios.
    max_log_bytes: Option<u64>,
    /// At this cap, `PathTable` uses second-chance FIFO. Both indexes share one
    /// `referenced` bit per entry. `KnownFiles` uses strict FIFO.
    max_tracked_paths: Option<usize>,
    /// Number of distinct logical files generated for operations in this scenario.
    active_files: usize,
    /// Optional write-through staging limit in bytes (`None` disables write-through).
    write_through_limit: Option<u64>,
}

impl TierConfig {
    /// A 64 MiB budget for scenarios that enable write-through.
    pub const DEFAULT_WRITE_THROUGH_LIMIT: u64 = 64 << 20;

    /// Zero, the builder's default, comes most often, so that most reads stay eligible for a pin.
    pub const ZERO_COPY_THRESHOLDS: [usize; 8] = [0, 0, 0, 0, 0, 16 << 10, 64 << 10, usize::MAX];

    /// Small log caps that trigger online compaction within short generated scenarios.
    const SMALL_LOG_CAPS: [u64; 5] = [128, 256, 512, 1024, 2048];

    pub fn memory_blocks(&self) -> u64 {
        self.memory_blocks
    }

    pub fn disk_blocks(&self) -> u64 {
        self.disk_blocks
    }

    pub fn disk_files(&self) -> &CacheFileNames {
        &self.disk_files
    }

    pub fn set_disk_files(&mut self, disk_files: CacheFileNames) {
        self.disk_files = disk_files;
    }

    pub fn is_memory_only(&self) -> bool {
        self.memory_only
    }

    pub fn with_log(&self) -> bool {
        self.with_log
    }

    pub fn queue_depth(&self) -> u32 {
        self.queue_depth
    }

    pub fn use_default_queue_depth(&self) -> bool {
        self.use_default_queue_depth
    }

    pub fn zero_copy_min_bytes(&self) -> usize {
        self.zero_copy_min_bytes
    }

    pub fn merged_up_to(&self) -> Option<u64> {
        self.merged_up_to
    }

    pub fn bypass_below(&self) -> u64 {
        self.bypass_below
    }

    pub fn policy(&self) -> &PolicyChoice {
        &self.policy
    }

    pub fn reads(&self) -> &ReadsChoice {
        &self.reads
    }

    pub fn max_log_bytes(&self) -> Option<u64> {
        self.max_log_bytes
    }

    pub fn max_tracked_paths(&self) -> Option<usize> {
        self.max_tracked_paths
    }

    pub fn active_file_count(&self) -> usize {
        self.active_files
    }

    pub fn write_through_limit(&self) -> Option<u64> {
        self.write_through_limit
    }

    /// Generates a tier configuration, optionally allowing memory-only caches.
    pub fn arbitrary_with_mode(
        u: &mut Unstructured<'_>,
        allow_memory_only: bool,
    ) -> arbitrary::Result<Self> {
        // Exercise small pin pools and both sides of the 16-chunk disk batch threshold.
        let memory_blocks = *u.choose(&[1, 2, 15, 16, 17])?;
        let disk_blocks = u.int_in_range(1..=6)?;
        let disk_files = u.arbitrary()?;
        let memory_only = allow_memory_only && u.arbitrary()?;
        // Use spare bits in the queue and write selectors to preserve each corpus script.
        let queue = u.arbitrary::<u8>()?;
        let queue_depth = 1 + u32::from(queue % 8);
        let zero_copy_min_bytes = Self::ZERO_COPY_THRESHOLDS[usize::from((queue >> 3) % 8)];
        let merged_up_to = [None, Some(0), Some(128 << 10), Some(1 << 20)][usize::from(queue >> 6)];
        let policy = if u.arbitrary()? {
            PolicyChoice::Clock
        } else {
            PolicyChoice::Scripted(u.arbitrary()?)
        };
        let reads = if u.arbitrary()? {
            ReadsChoice::Default
        } else {
            ReadsChoice::Scripted(u.arbitrary()?)
        };
        let with_log = !memory_only && u.int_in_range(0..=2)? != 2;
        let max_log_bytes = if with_log && u.arbitrary()? {
            Some(*u.choose(&Self::SMALL_LOG_CAPS)?)
        } else {
            None
        };
        let (max_tracked_paths, active_files) = if u.arbitrary()? {
            let cap = u.int_in_range(1..=3)?;
            (Some(cap), u.int_in_range(3.max(cap + 1)..=5)?)
        } else {
            (None, FileName::DEFAULT_ACTIVE_COUNT)
        };
        let write = u.arbitrary::<u8>()?;
        let reads = match reads {
            ReadsChoice::Default if write & 0x20 != 0 => ReadsChoice::Racing {
                stragglers: write & 0x10 != 0,
            },
            reads => reads,
        };
        let bypass_below = match policy {
            PolicyChoice::Clock => [0, 0, 8 << 10, 64 << 10][usize::from((write >> 2) % 4)],
            PolicyChoice::Scripted(_) => 0,
        };
        let write_through_limit = match write % 4 {
            0 => None,
            1 => Some(PAGE_SIZE),
            2 => Some(BLOCK_SIZE),
            _ => Some(Self::DEFAULT_WRITE_THROUGH_LIMIT),
        };
        Ok(Self {
            memory_blocks,
            disk_blocks,
            disk_files,
            memory_only,
            with_log,
            queue_depth,
            // The high bits select the default independently of all eight small depths.
            use_default_queue_depth: write >> 6 == 1,
            zero_copy_min_bytes,
            merged_up_to,
            bypass_below,
            policy,
            reads,
            max_log_bytes,
            max_tracked_paths,
            active_files,
            write_through_limit,
        })
    }
}

impl<'a> Arbitrary<'a> for TierConfig {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        Self::arbitrary_with_mode(u, false)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadSurface {
    Single,
    Ranges,
    HandleRanges,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListedHintKind {
    Current,
    Stale,
    WrongSize,
    NoETag,
    WeakETag,
}

impl ListedHintKind {
    pub fn stale(self) -> bool {
        self == Self::Stale
    }

    pub fn wrong_size(self) -> bool {
        self == Self::WrongSize
    }

    pub fn weak(self) -> bool {
        self == Self::WeakETag
    }

    pub fn untagged(self) -> bool {
        self == Self::NoETag
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[expect(clippy::enum_variant_names, reason = "retain HTTP condition names")]
pub enum CondKind {
    IfMatchCurrent,
    IfMatchStale,
    IfNoneMatchCurrent,
    IfNoneMatchStale,
}

impl CondKind {
    pub fn stale(self) -> bool {
        matches!(self, Self::IfMatchStale | Self::IfNoneMatchStale)
    }

    pub fn if_match(self) -> bool {
        matches!(self, Self::IfMatchStale | Self::IfMatchCurrent)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RaceObservation {
    GetRanges,
    List,
    Head,
    Get,
    OpenListed,
}

impl RaceObservation {
    pub fn operation(self, file: FileName) -> Op {
        match self {
            Self::List => Op::List {
                delimited: false,
                prefix: false,
            },
            Self::Head => Op::Head { file },
            Self::GetRanges => Op::GetRanges {
                file,
                spans: vec![0..1, 0..1],
            },
            Self::Get => Op::Get(ReadRequest::new(file, ByteRange::Full)),
            Self::OpenListed => Op::OpenListedHint {
                file,
                kind: ListedHintKind::Current,
            },
        }
    }
}

/// Operations executed against a `T4Caching` store and tracked by [`crate::ReferenceStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Put {
        file: FileName,
        size: FileSize,
    },
    PutMultipart {
        file: FileName,
        size: FileSize,
    },
    PutBehind {
        file: FileName,
        size: FileSize,
    },
    Delete {
        file: FileName,
    },
    DeleteBehind {
        file: FileName,
    },
    Copy {
        from: FileName,
        to: FileName,
    },
    Rename {
        from: FileName,
        to: FileName,
    },
    Head {
        file: FileName,
    },
    List {
        delimited: bool,
        prefix: bool,
    },
    OpenListedHint {
        file: FileName,
        kind: ListedHintKind,
    },
    GetRanges {
        file: FileName,
        spans: Vec<std::ops::Range<u64>>,
    },
    ConditionalGet {
        file: FileName,
        range: ByteRange,
        head: bool,
        cond: CondKind,
    },
    RaceWriteAndObserve {
        file: FileName,
        size: FileSize,
        observe: RaceObservation,
        after_commit: bool,
    },
    Get(ReadRequest),
    GetAtOnce([ReadRequest; 3]),
    GiveUp {
        read: ReadRequest,
        surface: ReadSurface,
        polls: u8,
    },
    GiveUpWrite {
        file: FileName,
        size: FileSize,
        multipart: bool,
        polls: u8,
    },
    Restart {
        on: Option<CacheFileNames>,
    },
    Kill {
        on: Option<CacheFileNames>,
    },
}

impl Op {
    /// One restart in three switches to another subset of cache files that a prior build may have
    /// populated.
    fn moved_to(u: &mut Unstructured<'_>) -> arbitrary::Result<Option<CacheFileNames>> {
        Ok(if u.ratio(1u8, 3u8)? {
            Some(u.arbitrary()?)
        } else {
            None
        })
    }

    /// Generates an operation with file sizes and offsets bounded to `max_blocks` whole blocks.
    pub fn arbitrary_within(u: &mut Unstructured<'_>, max_blocks: u64) -> arbitrary::Result<Self> {
        Self::arbitrary_within_files(u, max_blocks, FileName::DEFAULT_ACTIVE_COUNT)
    }

    /// Generates an operation over `0..active_files` with sizes and offsets bounded to `max_blocks`.
    pub fn arbitrary_within_files(
        u: &mut Unstructured<'_>,
        max_blocks: u64,
        active_files: usize,
    ) -> arbitrary::Result<Self> {
        let offset_max = max_blocks + 1;
        let file = |u: &mut Unstructured<'_>| FileName::arbitrary_within(u, active_files);
        Ok(match u.choose_index(25)? {
            0 | 1 => Self::Put {
                file: file(u)?,
                size: FileSize::arbitrary_within(u, max_blocks)?,
            },
            2 => Self::PutMultipart {
                file: file(u)?,
                size: FileSize::arbitrary_within(u, max_blocks)?,
            },
            3 | 4 => Self::PutBehind {
                file: file(u)?,
                size: FileSize::arbitrary_within(u, max_blocks)?,
            },
            5 => Self::Delete { file: file(u)? },
            6 => Self::DeleteBehind { file: file(u)? },
            7 => Self::Copy {
                from: file(u)?,
                to: file(u)?,
            },
            8 => Self::Rename {
                from: file(u)?,
                to: file(u)?,
            },
            9 => Self::Head { file: file(u)? },
            10..=12 => Self::Get(ReadRequest::arbitrary_within_files(
                u,
                offset_max,
                active_files,
            )?),
            13 | 14 => Self::GetAtOnce([
                ReadRequest::arbitrary_within_files(u, offset_max, active_files)?,
                ReadRequest::arbitrary_within_files(u, offset_max, active_files)?,
                ReadRequest::arbitrary_within_files(u, offset_max, active_files)?,
            ]),
            19 => Self::List {
                delimited: u.arbitrary()?,
                prefix: u.arbitrary()?,
            },
            20 => Self::OpenListedHint {
                file: file(u)?,
                kind: *u.choose(&[
                    ListedHintKind::Current,
                    ListedHintKind::Stale,
                    ListedHintKind::WrongSize,
                    ListedHintKind::NoETag,
                    ListedHintKind::WeakETag,
                ])?,
            },
            21 => Self::GetRanges {
                file: file(u)?,
                spans: {
                    let mut spans: Vec<std::ops::Range<u64>> = Vec::new();
                    let gap = *u.choose(&[16 << 10, 64 << 10, BLOCK_SIZE])?;
                    for index in 0..u.int_in_range(0..=4)? {
                        spans.push(match u.int_in_range(0..=4)? {
                            0 if index > 0 => spans[0].clone(),
                            1 => gap..gap + 31,
                            2 => 0..17,
                            _ => ByteRange::arbitrary_bounded_within(u, offset_max)?,
                        });
                    }
                    spans
                },
            },
            22 => Self::ConditionalGet {
                file: file(u)?,
                range: ByteRange::arbitrary_within(u, offset_max)?,
                head: u.arbitrary()?,
                cond: *u.choose(&[
                    CondKind::IfMatchCurrent,
                    CondKind::IfMatchStale,
                    CondKind::IfNoneMatchCurrent,
                    CondKind::IfNoneMatchStale,
                ])?,
            },
            23 | 24 => {
                let file = file(u)?;
                let observe = *u.choose(&[
                    RaceObservation::List,
                    RaceObservation::Head,
                    RaceObservation::Get,
                    RaceObservation::GetRanges,
                    RaceObservation::OpenListed,
                ])?;
                Self::RaceWriteAndObserve {
                    file,
                    size: FileSize::arbitrary_within(u, max_blocks)?,
                    observe,
                    after_commit: u.arbitrary()?,
                }
            }
            16 => {
                let multipart = u.arbitrary()?;
                Self::GiveUpWrite {
                    file: file(u)?,
                    size: FileSize::arbitrary_within(u, max_blocks)?,
                    multipart,
                    polls: if multipart { u.int_in_range(1..=3)? } else { 1 },
                }
            }
            17 => Self::Restart {
                on: Self::moved_to(u)?,
            },
            18 => Self::Kill {
                on: Self::moved_to(u)?,
            },
            _ => Self::GiveUp {
                surface: *u.choose(&[
                    ReadSurface::Single,
                    ReadSurface::Ranges,
                    ReadSurface::HandleRanges,
                ])?,
                read: ReadRequest::arbitrary_within_files(u, offset_max, active_files)?,
                polls: u.int_in_range(1..=4)?,
            },
        })
    }
}

impl<'a> Arbitrary<'a> for Op {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        Self::arbitrary_within(u, 3)
    }
}

/// Complete generated cache-equivalence scenario: tier configuration plus operation sequence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scenario {
    config: TierConfig,
    operations: Vec<Op>,
}

impl Scenario {
    pub const MAX_OPERATIONS: usize = 32;

    pub fn config(&self) -> &TierConfig {
        &self.config
    }

    pub fn operations(&self) -> &[Op] {
        &self.operations
    }

    /// Generates a bounded scenario suitable for fast PR-gated property tests.
    pub fn arbitrary_bounded(
        u: &mut Unstructured<'_>,
        max_blocks: u64,
        max_operations: usize,
        allow_memory_only: bool,
    ) -> arbitrary::Result<Self> {
        let config = TierConfig::arbitrary_with_mode(u, allow_memory_only)?;
        let active_files = config.active_file_count();
        let mut operations = Vec::new();
        while !u.is_empty() && operations.len() < max_operations {
            operations.push(Op::arbitrary_within_files(u, max_blocks, active_files)?);
        }
        Ok(Self { config, operations })
    }
}

impl<'a> Arbitrary<'a> for Scenario {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        Self::arbitrary_bounded(u, 3, Self::MAX_OPERATIONS, false)
    }
}

/// Deterministic cycling byte stream for scripted placement and read policies.
#[derive(Debug)]
pub struct ByteScript {
    bytes: Vec<u8>,
    next: AtomicUsize,
}

impl ByteScript {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            next: AtomicUsize::new(0),
        }
    }

    pub fn next_byte(&self) -> u8 {
        if self.bytes.is_empty() {
            return 0;
        }
        let at = self.next.fetch_add(1, Ordering::Relaxed) % self.bytes.len();
        self.bytes[at]
    }
}
