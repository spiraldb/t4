//! Shared operation generators and reference models for `t4` testing harnesses.
//!
//! This crate is intentionally independent of `t4` and depends only on `arbitrary`, so both
//! fuzz targets (`fuzz/`) and property tests (`tests/properties.rs`) share one oracle and one
//! set of scenario generators.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::num::NonZeroU8;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};

use arbitrary::{Arbitrary, Unstructured};

/// Cache block size in bytes (1 MiB), matching `t4`'s fixed block geometry.
pub const BLOCK_SIZE: u64 = 1 << 20;

/// Page alignment granularity in bytes (4 KiB), matching `t4`'s page-offset invariant.
pub const PAGE_SIZE: u64 = 4096;

/// Verifies `t4`'s 4 KiB page-offset zero-copy pointer alignment contract on non-empty slices.
pub struct PageAlignment;

impl PageAlignment {
    pub fn assert_offset(bytes: &[u8], file_offset: u64, context: &str) {
        if bytes.is_empty() {
            return;
        }
        let ptr_mod = bytes.as_ptr() as u64 % PAGE_SIZE;
        let offset_mod = file_offset % PAGE_SIZE;
        assert_eq!(
            ptr_mod,
            offset_mod,
            "{context}: pointer {:p} (mod 4 KiB = {ptr_mod}) disagrees with file offset {file_offset} (mod 4 KiB = {offset_mod})",
            bytes.as_ptr(),
        );
    }
}

/// Deterministic content identity and byte length for an object version.
///
/// Every byte is a hash of `(id, offset)`, generated a 64-bit word at a time so no two versions
/// agree for long and arbitrary sub-ranges can be materialised without allocating the whole
/// object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ObjectContent {
    id: u64,
    size: u64,
}

impl ObjectContent {
    const WORD_BYTES: usize = size_of::<u64>();
    const ID_MIX: u64 = 0x9E37_79B9_7F4A_7C15;
    const WORD_MIX: u64 = 0xD1B5_4A32_D192_ED03;

    pub fn new(id: u64, size: u64) -> Self {
        Self { id, size }
    }

    pub fn id(self) -> u64 {
        self.id
    }

    pub fn size(self) -> u64 {
        self.size
    }

    /// Computes the deterministic byte at `offset`.
    pub fn byte(self, offset: u64) -> u8 {
        self.word(offset / Self::WORD_BYTES as u64)[(offset % Self::WORD_BYTES as u64) as usize]
    }

    /// Generates the deterministic bytes over `range`.
    pub fn bytes(self, range: Range<u64>) -> Vec<u8> {
        let len = range.end.saturating_sub(range.start) as usize;
        if len == 0 {
            return Vec::new();
        }
        let word = Self::WORD_BYTES as u64;
        let first = range.start / word;
        let skipped = (range.start % word) as usize;
        let mut out = vec![0u8; (skipped + len).next_multiple_of(Self::WORD_BYTES)];
        let (words, _) = out.as_chunks_mut::<{ Self::WORD_BYTES }>();
        for (index, slot) in (first..).zip(words) {
            *slot = self.word(index);
        }
        out.drain(..skipped);
        out.truncate(len);
        out
    }

    /// Generates the full object payload (`0..self.size`).
    pub fn whole_bytes(self) -> Vec<u8> {
        self.bytes(0..self.size)
    }

    fn word(self, word_index: u64) -> [u8; Self::WORD_BYTES] {
        let mixed = (word_index ^ self.id.wrapping_mul(Self::ID_MIX)).wrapping_mul(Self::WORD_MIX);
        mixed.to_le_bytes()
    }
}

/// One of a small set of logical file names so concurrent and sequential operations collide.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FileName {
    index: usize,
}

impl FileName {
    pub const COUNT: usize = 8;
    pub const DEFAULT_ACTIVE_COUNT: usize = 3;

    pub fn new(index: usize) -> Self {
        assert!(index < Self::COUNT, "file index {index} out of bounds");
        Self { index }
    }

    pub fn index(self) -> usize {
        self.index
    }

    pub fn path_str(self) -> String {
        format!("file-{}", self.index)
    }

    pub fn from_path_str(path: &str) -> Option<Self> {
        let index: usize = path.strip_prefix("file-")?.parse().ok()?;
        (index < Self::COUNT).then_some(Self { index })
    }

    /// Generates a file name within `0..active_count`.
    pub fn arbitrary_within(
        u: &mut Unstructured<'_>,
        active_count: usize,
    ) -> arbitrary::Result<Self> {
        assert!(
            (1..=Self::COUNT).contains(&active_count),
            "active file count {active_count} out of bounds"
        );
        Ok(Self {
            index: u.choose_index(active_count)?,
        })
    }
}

impl<'a> Arbitrary<'a> for FileName {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        Self::arbitrary_within(u, Self::COUNT)
    }
}

/// Edge-biased object length covering 0-byte objects, exact block multiples, and page boundaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileSize {
    bytes: u64,
}

impl FileSize {
    pub fn new(bytes: u64) -> Self {
        Self { bytes }
    }

    pub fn bytes(self) -> u64 {
        self.bytes
    }

    /// Generates a file size with at most `max_whole_blocks` whole 1 MiB blocks plus an
    /// edge-biased tail (0, near 0, near 1 MiB, or interior).
    pub fn arbitrary_within(
        u: &mut Unstructured<'_>,
        max_whole_blocks: u64,
    ) -> arbitrary::Result<Self> {
        let blocks: u64 = u.int_in_range(0..=max_whole_blocks)?;
        let tail = match u.int_in_range(0..=3)? {
            0 => 0,
            1 => u.int_in_range(1..=2 * PAGE_SIZE)?,
            2 => u.int_in_range(BLOCK_SIZE - 2 * PAGE_SIZE..=BLOCK_SIZE - 1)?,
            _ => u.int_in_range(1..=BLOCK_SIZE - 1)?,
        };
        Ok(Self {
            bytes: blocks * BLOCK_SIZE + tail,
        })
    }
}

impl<'a> Arbitrary<'a> for FileSize {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        Self::arbitrary_within(u, 3)
    }
}

/// Edge-biased byte offset or length concentrating hits near block and page boundaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Offset {
    bytes: u64,
}

impl Offset {
    pub fn new(bytes: u64) -> Self {
        Self { bytes }
    }

    pub fn bytes(self) -> u64 {
        self.bytes
    }

    /// Generates an offset within `0..=(max_block * BLOCK_SIZE + BLOCK_SIZE - 1)`.
    pub fn arbitrary_within(u: &mut Unstructured<'_>, max_block: u64) -> arbitrary::Result<Self> {
        let block: u64 = u.int_in_range(0..=max_block)?;
        let within = match u.int_in_range(0..=3)? {
            0 => 0,
            1 => u.int_in_range(1..=2 * PAGE_SIZE)?,
            2 => u.int_in_range(BLOCK_SIZE - 2 * PAGE_SIZE..=BLOCK_SIZE - 1)?,
            _ => u.int_in_range(0..=BLOCK_SIZE - 1)?,
        };
        Ok(Self {
            bytes: block * BLOCK_SIZE + within,
        })
    }
}

impl<'a> Arbitrary<'a> for Offset {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        Self::arbitrary_within(u, 4)
    }
}

/// Store-agnostic byte-range specification matching `object_store::GetRange` semantics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ByteRange {
    Full,
    Bounded(Range<u64>),
    Offset(u64),
    Suffix(u64),
}

impl ByteRange {
    /// Resolves this range against an object of `file_size` bytes.
    ///
    /// Returns `None` for invalid or out-of-bounds ranges, matching `object_store::GetRange::as_range`
    /// and `t4::RemoteFile::read` clamping rules.
    pub fn resolve(&self, file_size: u64) -> Option<Range<u64>> {
        match self {
            Self::Full => Some(0..file_size),
            Self::Bounded(range) => {
                if range.end <= range.start || range.start >= file_size {
                    return None;
                }
                if (range.end - range.start) > usize::MAX as u64 {
                    return None;
                }
                Some(range.start..range.end.min(file_size))
            }
            Self::Offset(start) => {
                if *start >= file_size {
                    None
                } else {
                    Some(*start..file_size)
                }
            }
            Self::Suffix(count) => Some(file_size.saturating_sub(*count)..file_size),
        }
    }

    /// Returns whether an unconditional read of this range crosses or starts at/past `file_size`,
    /// forcing `T4Caching` to refresh from the backing store instead of answering from a stale
    /// cached version of length `file_size`.
    pub fn crosses_eof(&self, file_size: u64) -> bool {
        match self {
            Self::Full | Self::Suffix(_) => false,
            Self::Bounded(range) => {
                range.start < range.end && (range.start >= file_size || range.end > file_size)
            }
            Self::Offset(start) => *start >= file_size,
        }
    }

    /// Generates an edge-biased range within `max_block` blocks.
    pub fn arbitrary_within(u: &mut Unstructured<'_>, max_block: u64) -> arbitrary::Result<Self> {
        Ok(match u.int_in_range(0..=3)? {
            0 => Self::Full,
            1 => {
                let start = Offset::arbitrary_within(u, max_block)?.bytes();
                let len = Offset::arbitrary_within(u, max_block)?.bytes();
                Self::Bounded(start..start.saturating_add(len))
            }
            2 => Self::Offset(Offset::arbitrary_within(u, max_block)?.bytes()),
            _ => Self::Suffix(Offset::arbitrary_within(u, max_block)?.bytes()),
        })
    }

    /// Generates a bounded range `start..end` (possibly empty or past EOF) within `max_block` blocks.
    pub fn arbitrary_bounded_within(
        u: &mut Unstructured<'_>,
        max_block: u64,
    ) -> arbitrary::Result<Range<u64>> {
        let start = Offset::arbitrary_within(u, max_block)?.bytes();
        let len = Offset::arbitrary_within(u, max_block)?.bytes();
        Ok(start..start.saturating_add(len))
    }
}

impl<'a> Arbitrary<'a> for ByteRange {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        Self::arbitrary_within(u, 4)
    }
}

/// A read request naming a logical file and byte range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadRequest {
    file: FileName,
    range: ByteRange,
}

impl ReadRequest {
    pub fn new(file: FileName, range: ByteRange) -> Self {
        Self { file, range }
    }

    pub fn file(&self) -> FileName {
        self.file
    }

    pub fn range(&self) -> &ByteRange {
        &self.range
    }

    pub fn arbitrary_within(u: &mut Unstructured<'_>, max_block: u64) -> arbitrary::Result<Self> {
        Self::arbitrary_within_files(u, max_block, FileName::DEFAULT_ACTIVE_COUNT)
    }

    pub fn arbitrary_within_files(
        u: &mut Unstructured<'_>,
        max_block: u64,
        active_files: usize,
    ) -> arbitrary::Result<Self> {
        Ok(Self {
            file: FileName::arbitrary_within(u, active_files)?,
            range: ByteRange::arbitrary_within(u, max_block)?,
        })
    }
}

impl<'a> Arbitrary<'a> for ReadRequest {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        Self::arbitrary_within_files(u, 4, FileName::COUNT)
    }
}

/// Observed or expected result of a read operation.
///
/// Parameterized by the byte buffer `B` (defaulting to `Vec<u8>`) so callers such as fuzz and
/// property harnesses can store zero-copy `Bytes` directly without releasing caller pins early.
#[derive(Clone, PartialEq, Eq)]
pub enum ReadOutcome<B = Vec<u8>> {
    Bytes { range: Range<u64>, bytes: B },
    NotFound,
    InvalidRange,
    Precondition,
    Other,
}

impl ReadOutcome<Vec<u8>> {
    /// Convenience constructor for a missing-object outcome with the default buffer type.
    pub const fn not_found() -> Self {
        Self::NotFound
    }

    /// Convenience constructor for an invalid-range outcome with the default buffer type.
    pub const fn invalid_range() -> Self {
        Self::InvalidRange
    }

    /// Convenience constructor for a precondition-failure outcome with the default buffer type.
    pub const fn precondition() -> Self {
        Self::Precondition
    }

    /// Computes the exact expected outcome when reading `range` from `content`.
    pub fn of(content: Option<ObjectContent>, range: &ByteRange) -> Self {
        let Some(content) = content else {
            return Self::NotFound;
        };
        let Some(resolved) = range.resolve(content.size()) else {
            return Self::InvalidRange;
        };
        Self::Bytes {
            bytes: content.bytes(resolved.clone()),
            range: resolved,
        }
    }
}

impl<B: AsRef<[u8]>> ReadOutcome<B> {
    /// Checks whether this outcome matches reading `range` from `content` without allocating
    /// expected bytes when the range or success/failure status already disagrees.
    pub fn matches(&self, content: Option<ObjectContent>, range: &ByteRange) -> bool {
        let Some(content) = content else {
            return matches!(self, Self::NotFound);
        };
        match (self, range.resolve(content.size())) {
            (Self::InvalidRange, None) => true,
            (
                Self::Bytes {
                    range: actual_range,
                    bytes,
                },
                Some(expected_range),
            ) => *actual_range == expected_range && bytes.as_ref() == content.bytes(expected_range),
            _ => false,
        }
    }
}

impl<B: AsRef<[u8]>> fmt::Debug for ReadOutcome<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bytes { range, bytes } => {
                let slice = bytes.as_ref();
                f.debug_struct("Bytes")
                    .field("range", range)
                    .field("len", &slice.len())
                    .field("head", &&slice[..slice.len().min(16)])
                    .finish()
            }
            Self::NotFound => f.write_str("NotFound"),
            Self::InvalidRange => f.write_str("InvalidRange"),
            Self::Precondition => f.write_str("Precondition"),
            Self::Other => f.write_str("Other"),
        }
    }
}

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
    /// Cache file 0's capacity in blocks; file `n` is `n` blocks larger so smaller files leave
    /// tail capacity unused.
    disk_blocks: u64,
    disk_files: CacheFileNames,
    memory_only: bool,
    queue_depth: u32,
    policy: PolicyChoice,
    reads: ReadsChoice,
    /// Optional small log byte cap triggering online log compaction during short scenarios.
    max_log_bytes: Option<u64>,
    /// Optional tracked-path cap triggering FIFO eviction in `PathTable` and `KnownFiles`.
    max_tracked_paths: Option<usize>,
    /// Number of distinct logical files generated for operations in this scenario.
    active_files: usize,
    /// Optional write-through staging limit in bytes (`None` disables write-through).
    write_through_limit: Option<u64>,
}

impl TierConfig {
    /// Default write-through staging budget matching `T4CachingBuilder::DEFAULT_WRITE_THROUGH_LIMIT`.
    pub const DEFAULT_WRITE_THROUGH_LIMIT: u64 = 64 << 20;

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

    pub fn queue_depth(&self) -> u32 {
        self.queue_depth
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
        let memory_blocks = u.int_in_range(1..=4)?;
        let disk_blocks = u.int_in_range(1..=6)?;
        let disk_files = u.arbitrary()?;
        let memory_only = allow_memory_only && u.arbitrary()?;
        let queue_depth = u.int_in_range(1..=8)?;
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
        let max_log_bytes = if u.arbitrary()? {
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
        let write_through_limit = match u.int_in_range(0u8..=3)? {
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
            queue_depth,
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

/// Operations executed against a `T4Caching` store and tracked by [`ReferenceStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Put { file: FileName, size: FileSize },
    PutMultipart { file: FileName, size: FileSize },
    PutBehind { file: FileName, size: FileSize },
    Delete { file: FileName },
    DeleteBehind { file: FileName },
    Copy { from: FileName, to: FileName },
    Rename { from: FileName, to: FileName },
    Head { file: FileName },
    Get(ReadRequest),
    GetAtOnce([ReadRequest; 3]),
    GiveUp { read: ReadRequest, polls: u8 },
    Restart { on: Option<CacheFileNames> },
    Kill { on: Option<CacheFileNames> },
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
        Ok(match u.choose_index(19)? {
            0 | 1 => Self::Put {
                file: FileName::arbitrary_within(u, active_files)?,
                size: FileSize::arbitrary_within(u, max_blocks)?,
            },
            2 => Self::PutMultipart {
                file: FileName::arbitrary_within(u, active_files)?,
                size: FileSize::arbitrary_within(u, max_blocks)?,
            },
            3 | 4 => Self::PutBehind {
                file: FileName::arbitrary_within(u, active_files)?,
                size: FileSize::arbitrary_within(u, max_blocks)?,
            },
            5 => Self::Delete {
                file: FileName::arbitrary_within(u, active_files)?,
            },
            6 => Self::DeleteBehind {
                file: FileName::arbitrary_within(u, active_files)?,
            },
            7 => Self::Copy {
                from: FileName::arbitrary_within(u, active_files)?,
                to: FileName::arbitrary_within(u, active_files)?,
            },
            8 => Self::Rename {
                from: FileName::arbitrary_within(u, active_files)?,
                to: FileName::arbitrary_within(u, active_files)?,
            },
            9 => Self::Head {
                file: FileName::arbitrary_within(u, active_files)?,
            },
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
            17 => Self::Restart {
                on: Self::moved_to(u)?,
            },
            18 => Self::Kill {
                on: Self::moved_to(u)?,
            },
            _ => Self::GiveUp {
                read: ReadRequest::arbitrary_within_files(u, offset_max, active_files)?,
                polls: u.int_in_range(1..=4)?,
            },
        })
    }
}

impl<'a> Arbitrary<'a> for Op {
    /// Reads two times in five, as they fill, evict and promote.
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

/// A superseded object version (and its optional ETag) overwritten behind the cache's back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StaleVersion {
    content: ObjectContent,
    e_tag: Option<String>,
}

impl StaleVersion {
    pub fn content(&self) -> ObjectContent {
        self.content
    }

    pub fn e_tag(&self) -> Option<&str> {
        self.e_tag.as_deref()
    }
}

/// Version history for a single logical file inside [`ReferenceStore`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileState {
    current: Option<ObjectContent>,
    current_etag: Option<String>,
    /// Whether `current` may have been observed and cached by `KnownFiles` in the active cache
    /// instance. Only observed versions become `stale` when overwritten behind the cache's back.
    observed_by_cache: bool,
    /// Versions (with their optional ETags) overwritten behind the cache's back since the cache
    /// last forgot this path or witnessed a newer version: an un-invalidated `KnownFiles` entry
    /// may still serve them.
    stale: Vec<StaleVersion>,
    /// Every `(e_tag, size)` ever bound on this logical file.
    known_versions: HashSet<(String, u64)>,
    /// Versions `(e_tag, size)` retired by a local adapter mutation (`put`, `delete`, `copy`,
    /// `rename`) since the last cache restart and not subsequently re-established in the store.
    locally_retired: HashSet<(String, u64)>,
}

impl FileState {
    pub fn current(&self) -> Option<ObjectContent> {
        self.current
    }

    pub fn current_etag(&self) -> Option<&str> {
        self.current_etag.as_deref()
    }

    pub fn is_observed_by_cache(&self) -> bool {
        self.observed_by_cache
    }

    pub fn is_locally_retired(&self, e_tag: &str, size: u64) -> bool {
        self.locally_retired.contains(&(e_tag.to_owned(), size))
    }

    pub fn stale(&self) -> &[StaleVersion] {
        &self.stale
    }

    fn forget_cached(&mut self) {
        self.stale.clear();
        self.observed_by_cache = false;
    }

    fn retire_local(&mut self) {
        self.forget_cached();
        self.locally_retired
            .extend(self.known_versions.iter().cloned());
    }

    pub fn stale_etags(&self) -> impl Iterator<Item = &str> + '_ {
        self.stale.iter().filter_map(StaleVersion::e_tag)
    }

    /// All versions (including `None` if currently deleted) that a path-based read through
    /// `T4Caching` is permitted to observe.
    pub fn readable(&self) -> impl Iterator<Item = Option<ObjectContent>> + '_ {
        std::iter::once(self.current).chain(self.stale.iter().map(|v| Some(v.content)))
    }

    /// All versions (including `None` if currently deleted) that an unconditional path-based read
    /// of `range` through `T4Caching` is permitted to observe.
    ///
    /// Stale versions whose length is crossed or exceeded by `range` are excluded because
    /// unconditional reads refresh from the backing store instead of returning a stale clamped
    /// prefix or stale out-of-bounds error.
    pub fn readable_for<'a>(
        &'a self,
        range: &'a ByteRange,
    ) -> impl Iterator<Item = Option<ObjectContent>> + 'a {
        std::iter::once(self.current).chain(
            self.stale
                .iter()
                .filter(|v| !range.crosses_eof(v.content.size()))
                .map(|v| Some(v.content)),
        )
    }

    /// All ETags that a newly opened handle on this file is permitted to carry.
    pub fn readable_etags(&self) -> impl Iterator<Item = &str> + '_ {
        self.current_etag
            .as_deref()
            .into_iter()
            .chain(self.stale_etags())
    }
}

/// Pure-Rust versioned object-store oracle tracking adapter writes, external writes, restarts,
/// ETag bindings, and pinned handle coherence.
#[derive(Clone, Debug, Default)]
pub struct ReferenceStore {
    files: [FileState; FileName::COUNT],
    next_content_id: u64,
    /// Every committed version ever observed in the backing store, keyed by `(path, e_tag)`.
    versions: HashMap<(String, String), ObjectContent>,
}

impl ReferenceStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Allocates a fresh unique [`ObjectContent`] with the given size.
    pub fn next_content(&mut self, size: FileSize) -> ObjectContent {
        self.next_content_id += 1;
        ObjectContent::new(self.next_content_id, size.bytes())
    }

    pub fn file(&self, file: FileName) -> &FileState {
        &self.files[file.index()]
    }

    pub fn files(&self) -> impl Iterator<Item = (FileName, &FileState)> {
        self.files
            .iter()
            .enumerate()
            .map(|(index, state)| (FileName::new(index), state))
    }

    /// Records a write performed through `T4Caching`: invalidates all stale versions and ETags
    /// for `file` and marks prior versions as locally retired until re-established.
    pub fn write_through(&mut self, file: FileName, content: Option<ObjectContent>) {
        let state = &mut self.files[file.index()];
        state.retire_local();
        state.current = content;
        state.current_etag = None;
    }

    /// Records a write performed directly against the backing store behind `T4Caching`'s back:
    /// an already-observed version remains readable until the cache forgets the path, witnesses
    /// a newer version, or restarts, whereas an unobserved version was never cached in `KnownFiles`.
    pub fn write_behind(&mut self, file: FileName, content: Option<ObjectContent>) {
        let state = &mut self.files[file.index()];
        let was_observed = std::mem::replace(&mut state.observed_by_cache, false);
        let overwritten = std::mem::replace(&mut state.current, content);
        let overwritten_etag = state.current_etag.take();
        if was_observed && let Some(content) = overwritten {
            state.stale.push(StaleVersion {
                content,
                e_tag: overwritten_etag,
            });
        }
    }

    /// Marks `file`'s current version (if any) as potentially observed in `KnownFiles` (for
    /// example after a partial/cancelled read or an ambiguous `get_range`).
    pub fn mark_observed(&mut self, file: FileName) {
        let state = &mut self.files[file.index()];
        if state.current.is_some() {
            state.observed_by_cache = true;
        }
    }

    /// Records that a path-based operation (`get`, `head`, `open`, or `open_listed`) witnessed
    /// `observed_etag` for `file` with no concurrent outside write in flight.
    ///
    /// Retires stale versions strictly older than `observed_etag` for subsequent path-based reads
    /// and newly opened handles while keeping committed `(path, e_tag)` bindings intact so
    /// previously opened pinned handles remain valid under [`Self::allows_pinned_read`].
    pub fn observe_refresh(&mut self, file: FileName, observed_etag: &str) {
        let state = &mut self.files[file.index()];
        if state.current_etag.as_deref() == Some(observed_etag) {
            state.stale.clear();
            state.observed_by_cache = true;
        } else if let Some(pos) = state
            .stale
            .iter()
            .rposition(|version| version.e_tag() == Some(observed_etag))
        {
            state.stale.drain(..pos);
        }
    }

    /// Records that a path-based operation witnessed `NotFound` when `file` is absent from the
    /// backing store, retiring superseded stale versions for subsequent path-based reads while
    /// keeping previously opened pinned handles checkable.
    pub fn observe_not_found(&mut self, file: FileName) {
        let state = &mut self.files[file.index()];
        if state.current.is_none() {
            state.stale.clear();
            state.observed_by_cache = false;
        }
    }

    /// Retires stale versions when a path-based read without returned metadata (such as
    /// `get_range`) either returns bytes that unambiguously witness `current` or fails with
    /// `InvalidRange` on a range crossing every stale version's EOF.
    pub fn observe_unambiguous_path_read<B: AsRef<[u8]>>(
        &mut self,
        request: &ReadRequest,
        outcome: &ReadOutcome<B>,
    ) {
        let state = &mut self.files[request.file().index()];
        let Some(current) = state.current else {
            return;
        };
        state.observed_by_cache = true;
        match outcome {
            ReadOutcome::Bytes { .. } => {
                if outcome.matches(Some(current), request.range())
                    && !state.stale.iter().any(|stale| {
                        !request.range().crosses_eof(stale.content.size())
                            && outcome.matches(Some(stale.content), request.range())
                    })
                {
                    state.stale.clear();
                }
            }
            ReadOutcome::InvalidRange
                if outcome.matches(Some(current), request.range())
                    && state
                        .stale
                        .iter()
                        .all(|stale| request.range().crosses_eof(stale.content.size())) =>
            {
                state.stale.clear();
            }
            _ => {}
        }
    }

    fn forget_local(&mut self, file: FileName) {
        self.files[file.index()].forget_cached();
    }

    /// Applies an adapter `copy(from, to)` and reports whether `succeeded` matches the model.
    ///
    /// Regardless of whether `from` existed, `T4Caching` forgets `to`. When `from` existed, `to`
    /// receives a fresh ETag in the backing store even if its [`ObjectContent`] is unchanged.
    pub fn apply_copy(&mut self, from: FileName, to: FileName, succeeded: bool) -> bool {
        let source = self.file(from).current();
        let expected_ok = source.is_some();
        if let Some(content) = source {
            self.write_through(to, Some(content));
        } else {
            self.forget_local(to);
        }
        succeeded == expected_ok
    }

    /// Applies an adapter `rename(from, to)` and reports whether `succeeded` matches the model.
    ///
    /// Models copy-then-delete semantics where `T4Caching` forgets both `from` and `to`.
    pub fn apply_rename(&mut self, from: FileName, to: FileName, succeeded: bool) -> bool {
        let source = self.file(from).current();
        let expected_ok = source.is_some();
        if let Some(content) = source {
            self.write_through(to, Some(content));
            self.write_through(from, None);
        } else {
            self.forget_local(to);
            self.forget_local(from);
        }
        succeeded == expected_ok
    }

    /// Records a cache restart or rebuild: clears stale versions, cache observations, and local
    /// retirements for every path because a fresh `KnownFiles` starts empty.
    pub fn restart(&mut self) {
        for state in &mut self.files {
            state.stale.clear();
            state.observed_by_cache = false;
            state.locally_retired.clear();
        }
    }

    /// Associates the backing store's `e_tag` with `file`'s currently committed version.
    ///
    /// If `(e_tag, size)` was previously retired by a local mutation and is now re-established in
    /// the backing store, clears its local retirement entry.
    pub fn bind_current_etag(&mut self, file: FileName, e_tag: impl Into<String>) {
        let e_tag = e_tag.into();
        if let Some(content) = self.files[file.index()].current {
            self.versions
                .insert((file.path_str(), e_tag.clone()), content);
            let state = &mut self.files[file.index()];
            state.known_versions.insert((e_tag.clone(), content.size()));
            state
                .locally_retired
                .remove(&(e_tag.clone(), content.size()));
            state.current_etag = Some(e_tag);
        }
    }

    /// Explicitly records a `(path, e_tag) -> content` version binding (useful for arbitrary paths
    /// or `RemoteCache` tests).
    pub fn record_version(
        &mut self,
        path: impl Into<String>,
        e_tag: impl Into<String>,
        content: ObjectContent,
    ) {
        self.versions.insert((path.into(), e_tag.into()), content);
    }

    /// Looks up the [`ObjectContent`] committed under `(path, e_tag)`.
    pub fn version(&self, path: &str, e_tag: &str) -> Option<ObjectContent> {
        self.versions
            .get(&(path.to_owned(), e_tag.to_owned()))
            .copied()
    }

    /// Computes expected bytes for a persisted `(path, e_tag, size, range)` tuple, used by
    /// `T4Caching::check_what_a_kill_keeps`.
    pub fn expected_version_bytes(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
    ) -> Option<Vec<u8>> {
        let path = std::str::from_utf8(path).ok()?;
        if let Some(file) = FileName::from_path_str(path)
            && self.file(file).is_locally_retired(e_tag, size)
        {
            return None;
        }
        let content = self.version(path, e_tag)?;
        (content.size() == size).then(|| content.bytes(range))
    }

    /// Returns whether `size` is a valid `head` answer for `file`.
    pub fn allows_head_size(&self, file: FileName, size: Option<u64>) -> bool {
        self.file(file)
            .readable()
            .any(|content| content.map(ObjectContent::size) == size)
    }

    /// Returns whether `outcome` is an allowed answer for a path-based read (`get` / `get_opts` /
    /// `get_range`) of `request`.
    pub fn allows_path_read<B: AsRef<[u8]>>(
        &self,
        request: &ReadRequest,
        outcome: &ReadOutcome<B>,
    ) -> bool {
        self.file(request.file())
            .readable_for(request.range())
            .any(|content| outcome.matches(content, request.range()))
    }

    /// Returns whether `e_tag` is a permitted version for a newly opened handle on `file` (via
    /// `open` or `open_listed`).
    pub fn allows_opened_etag(&self, file: FileName, e_tag: &str) -> bool {
        self.version(&file.path_str(), e_tag).is_some()
            && self
                .file(file)
                .readable_etags()
                .any(|allowed| allowed == e_tag)
    }

    /// Returns whether `outcome` is an allowed answer for a read through a `FileHandle` pinned to
    /// `(file, e_tag)`.
    ///
    /// A pinned handle may never return bytes from a different version. Out-of-bounds or inverted
    /// ranges fail with `InvalidRange` against the pinned version's size. When `e_tag` was retired
    /// by a local adapter mutation and not re-established in the backing store, cached hits are
    /// rejected and the read must fail with `Precondition` or `NotFound`. When `e_tag` is still
    /// current in the backing store, valid ranges must match that version's bytes; after an
    /// external overwrite or delete, valid ranges may either return the pinned version's cached
    /// bytes or fail with `Precondition` / `NotFound`.
    pub fn allows_pinned_read<B: AsRef<[u8]>>(
        &self,
        file: FileName,
        e_tag: &str,
        range: &ByteRange,
        outcome: &ReadOutcome<B>,
    ) -> bool {
        let Some(pinned) = self.version(&file.path_str(), e_tag) else {
            return false;
        };
        if range.resolve(pinned.size()).is_none() {
            return matches!(outcome, ReadOutcome::InvalidRange);
        }
        let state = self.file(file);
        if state.is_locally_retired(e_tag, pinned.size()) {
            return matches!(outcome, ReadOutcome::Precondition | ReadOutcome::NotFound);
        }
        if outcome.matches(Some(pinned), range) {
            return true;
        }
        let still_current = state.current_etag() == Some(e_tag)
            && state.current().map(ObjectContent::size) == Some(pinned.size());
        !still_current && matches!(outcome, ReadOutcome::Precondition | ReadOutcome::NotFound)
    }

    /// Returns whether `bytes` is an allowed result of `FileHandle::try_read_memory` on a handle
    /// pinned to `(file, e_tag)`.
    ///
    /// `None` is always allowed (miss, evicted, locally retired, or invalid range); `Some(bytes)`
    /// is rejected if `(e_tag, size)` was locally retired and not re-established, and otherwise
    /// must match the clamped non-empty range of the pinned version.
    pub fn allows_pinned_memory_hit(
        &self,
        file: FileName,
        e_tag: &str,
        range: Range<u64>,
        bytes: Option<&[u8]>,
    ) -> bool {
        let Some(actual) = bytes else {
            return true;
        };
        let Some(pinned) = self.version(&file.path_str(), e_tag) else {
            return false;
        };
        if self.file(file).is_locally_retired(e_tag, pinned.size()) {
            return false;
        }
        let Some(resolved) = ByteRange::Bounded(range).resolve(pinned.size()) else {
            return false;
        };
        !resolved.is_empty() && actual == pinned.bytes(resolved)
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

/// Store-agnostic representation of `t4::policy::BlockSource` for read-plan oracle verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelBlockSource {
    Memory,
    Disk,
    Remote,
    InFlight { requests: u32 },
}

/// Store-agnostic representation of `t4::policy::PlannedGet`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelPlannedGet {
    blocks: Range<u32>,
    race: NonZeroU8,
}

impl ModelPlannedGet {
    pub fn new(blocks: Range<u32>, race: NonZeroU8) -> Self {
        Self { blocks, race }
    }

    pub fn once(blocks: Range<u32>) -> Self {
        Self::new(blocks, NonZeroU8::MIN)
    }

    pub fn blocks(&self) -> Range<u32> {
        self.blocks.clone()
    }

    pub fn race(&self) -> NonZeroU8 {
        self.race
    }
}

/// Independent per-block bitmap oracle for `LocatedRead::accepts`.
///
/// Unlike `t4`'s sorted-interval `partition_point` check, this oracle directly marks a per-block
/// bitmap across `0..file_blocks`, checking bounds, non-emptiness, disjointness, in-flight race
/// counts, and complete remote-block coverage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadPlanOracle {
    file_size: u64,
    first_block: u32,
    sources: Vec<ModelBlockSource>,
}

impl ReadPlanOracle {
    pub fn new(file_size: u64, first_block: u32, sources: Vec<ModelBlockSource>) -> Self {
        Self {
            file_size,
            first_block,
            sources,
        }
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn first_block(&self) -> u32 {
        self.first_block
    }

    pub fn sources(&self) -> &[ModelBlockSource] {
        &self.sources
    }

    pub fn file_blocks(&self) -> u32 {
        u32::try_from(self.file_size.div_ceil(BLOCK_SIZE))
            .expect("model file block count fits in u32")
    }

    /// Byte range of `block` within a file of `self.file_size` bytes.
    pub fn block_bytes(&self, block: u32) -> Range<u64> {
        let start = u64::from(block) * BLOCK_SIZE;
        start.min(self.file_size)..(start + BLOCK_SIZE).min(self.file_size)
    }

    /// Evaluates whether `gets` is an acceptable read plan using a per-block bitmap.
    pub fn accepts_bitmap(&self, gets: &[ModelPlannedGet]) -> bool {
        let total_blocks = self.file_blocks();
        let mut covered = vec![false; total_blocks as usize];

        for get in gets {
            let range = get.blocks();
            if range.start >= range.end || range.end > total_blocks {
                return false;
            }
            for block in range {
                let slot = &mut covered[block as usize];
                if *slot {
                    return false;
                }
                *slot = true;
                if let Some(ModelBlockSource::InFlight { requests }) = self.source(block)
                    && u32::from(get.race().get()) <= requests
                {
                    return false;
                }
            }
        }

        for (offset, &source) in self.sources.iter().enumerate() {
            if source == ModelBlockSource::Remote {
                let block = self.first_block + offset as u32;
                if !covered.get(block as usize).copied().unwrap_or(false) {
                    return false;
                }
            }
        }

        true
    }

    /// Generates a diverse candidate plan (valid minimal, valid widened/merged/reordered,
    /// valid in-flight race, or targeted invalid mutations) for testing `accepts`.
    pub fn arbitrary_candidate_plan(
        &self,
        u: &mut Unstructured<'_>,
    ) -> arbitrary::Result<Vec<ModelPlannedGet>> {
        let total = self.file_blocks();
        let kind = u.choose_index(8)?;
        match kind {
            // Minimal exact remote runs (valid, optionally shuffled and with random race >= 1).
            0 => {
                let mut gets = self.minimal_remote_runs(u)?;
                Self::shuffle(u, &mut gets)?;
                Ok(gets)
            }
            // Valid widened / merged plan over Memory/Disk hits and outer file blocks.
            1 => self.valid_widened_plan(u),
            // Valid or invalid plan that explicitly covers an InFlight block with chosen racer count.
            2 => {
                let mut gets = self.minimal_remote_runs(u)?;
                if let Some((index, requests)) = self.first_in_flight() {
                    let block = self.first_block + index as u32;
                    let race_u8 = match u.choose_index(3)? {
                        0 => u8::try_from(requests).unwrap_or(u8::MAX).max(1),
                        1 => u8::try_from(requests.saturating_add(1))
                            .unwrap_or(u8::MAX)
                            .max(1),
                        _ => u.int_in_range(1..=4)?,
                    };
                    gets.push(ModelPlannedGet::new(
                        block..block + 1,
                        NonZeroU8::new(race_u8).expect("non-zero"),
                    ));
                }
                Self::shuffle(u, &mut gets)?;
                Ok(gets)
            }
            // Invalid mutation: drop one remote GET (missing remote block).
            3 => {
                let mut gets = self.minimal_remote_runs(u)?;
                if !gets.is_empty() {
                    let drop_at = u.choose_index(gets.len())?;
                    gets.remove(drop_at);
                }
                Ok(gets)
            }
            // Invalid mutation: add an overlapping GET.
            4 => {
                let mut gets = self.minimal_remote_runs(u)?;
                if total > 0 {
                    let start = u.int_in_range(0..=total - 1)?;
                    let end = u.int_in_range(start + 1..=total)?;
                    gets.push(ModelPlannedGet::once(start..end));
                }
                Ok(gets)
            }
            // Invalid mutation: add an out-of-bounds GET (including huge u32::MAX end).
            5 => {
                let mut gets = self.minimal_remote_runs(u)?;
                let oob = if u.arbitrary()? {
                    total..total.saturating_add(1)
                } else {
                    total.saturating_sub(1)..u32::MAX
                };
                gets.push(ModelPlannedGet::once(oob));
                Ok(gets)
            }
            // Invalid mutation: add an empty or inverted GET.
            6 => {
                let mut gets = self.minimal_remote_runs(u)?;
                let at = u.int_in_range(0..=total)?;
                let empty = if u.arbitrary()? {
                    at..at
                } else {
                    at.saturating_add(1)..at
                };
                gets.push(ModelPlannedGet::once(empty));
                Ok(gets)
            }
            // Arbitrary unstructured GET list.
            _ => {
                let count = u.int_in_range(0..=5)?;
                let upper = total.saturating_add(2);
                let mut gets = Vec::with_capacity(count);
                for _ in 0..count {
                    let start = u.int_in_range(0..=upper)?;
                    let end = u.int_in_range(0..=upper)?;
                    let race = NonZeroU8::new(u.int_in_range(1..=4)?).expect("1..=4");
                    gets.push(ModelPlannedGet::new(start..end, race));
                }
                Ok(gets)
            }
        }
    }

    fn source(&self, block: u32) -> Option<ModelBlockSource> {
        let offset = block.checked_sub(self.first_block)?;
        self.sources.get(offset as usize).copied()
    }

    fn first_in_flight(&self) -> Option<(usize, u32)> {
        self.sources
            .iter()
            .enumerate()
            .find_map(|(idx, &src)| match src {
                ModelBlockSource::InFlight { requests } => Some((idx, requests)),
                _ => None,
            })
    }

    fn minimal_remote_runs(
        &self,
        u: &mut Unstructured<'_>,
    ) -> arbitrary::Result<Vec<ModelPlannedGet>> {
        let mut gets = Vec::new();
        let mut idx = 0usize;
        while idx < self.sources.len() {
            if self.sources[idx] != ModelBlockSource::Remote {
                idx += 1;
                continue;
            }
            let start = self.first_block + idx as u32;
            while idx < self.sources.len() && self.sources[idx] == ModelBlockSource::Remote {
                idx += 1;
            }
            let end = self.first_block + idx as u32;
            let race = NonZeroU8::new(u.int_in_range(1..=3)?).expect("1..=3");
            gets.push(ModelPlannedGet::new(start..end, race));
        }
        Ok(gets)
    }

    fn valid_widened_plan(
        &self,
        u: &mut Unstructured<'_>,
    ) -> arbitrary::Result<Vec<ModelPlannedGet>> {
        let total = self.file_blocks();
        if total == 0 {
            return Ok(Vec::new());
        }
        // Build contiguous runs of blocks that may be fetched without violating in-flight races,
        // optionally merging across Memory/Disk/unasked blocks.
        let mut gets = Vec::new();
        let mut block = 0u32;
        while block < total {
            let must_cover = self.source(block) == Some(ModelBlockSource::Remote);
            let is_in_flight =
                matches!(self.source(block), Some(ModelBlockSource::InFlight { .. }));
            if is_in_flight {
                block += 1;
                continue;
            }
            let include = must_cover || u.ratio(1u8, 3u8)?;
            if !include {
                block += 1;
                continue;
            }
            let start = block;
            block += 1;
            while block < total {
                if matches!(self.source(block), Some(ModelBlockSource::InFlight { .. })) {
                    break;
                }
                let next_remote = self.source(block) == Some(ModelBlockSource::Remote);
                if next_remote || u.arbitrary()? {
                    block += 1;
                } else {
                    break;
                }
            }
            let race = NonZeroU8::new(u.int_in_range(1..=2)?).expect("1..=2");
            gets.push(ModelPlannedGet::new(start..block, race));
        }
        Self::shuffle(u, &mut gets)?;
        Ok(gets)
    }

    fn shuffle<T>(u: &mut Unstructured<'_>, items: &mut [T]) -> arbitrary::Result<()> {
        for i in (1..items.len()).rev() {
            let j = u.choose_index(i + 1)?;
            items.swap(i, j);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_content_bytes_matches_byte_by_byte_slicing() {
        let content = ObjectContent::new(42, 257);
        let whole = content.whole_bytes();
        assert_eq!(whole.len(), 257);
        for (offset, &byte) in whole.iter().enumerate() {
            assert_eq!(byte, content.byte(offset as u64), "offset {offset}");
        }
        for start in [0u64, 1, 7, 8, 9, 15, 16, 63, 64, 250, 257] {
            for end in [start, (start + 1).min(257), (start + 19).min(257), 257] {
                assert_eq!(
                    content.bytes(start..end),
                    &whole[start as usize..end as usize],
                    "{start}..{end}"
                );
            }
        }
        assert_ne!(ObjectContent::new(43, 257).whole_bytes(), whole);
    }

    #[test]
    fn byte_range_resolve_matches_object_store_semantics() {
        // 0-byte object
        assert_eq!(ByteRange::Full.resolve(0), Some(0..0));
        assert_eq!(ByteRange::Bounded(0..0).resolve(0), None);
        assert_eq!(ByteRange::Bounded(0..1).resolve(0), None);
        assert_eq!(ByteRange::Offset(0).resolve(0), None);
        assert_eq!(ByteRange::Suffix(0).resolve(0), Some(0..0));
        assert_eq!(ByteRange::Suffix(10).resolve(0), Some(0..0));

        // Non-empty object
        assert_eq!(ByteRange::Full.resolve(100), Some(0..100));
        assert_eq!(ByteRange::Bounded(10..50).resolve(100), Some(10..50));
        assert_eq!(ByteRange::Bounded(10..150).resolve(100), Some(10..100));
        assert_eq!(ByteRange::Bounded(100..150).resolve(100), None);
        assert_eq!(ByteRange::Bounded(50..50).resolve(100), None);
        assert_eq!(
            ByteRange::Bounded(Range { start: 60, end: 50 }).resolve(100),
            None
        );
        assert_eq!(ByteRange::Offset(99).resolve(100), Some(99..100));
        assert_eq!(ByteRange::Offset(100).resolve(100), None);
        assert_eq!(ByteRange::Suffix(0).resolve(100), Some(100..100));
        assert_eq!(ByteRange::Suffix(25).resolve(100), Some(75..100));
        assert_eq!(ByteRange::Suffix(500).resolve(100), Some(0..100));
    }

    #[test]
    fn reference_store_distinguishes_adapter_writes_from_external_writes() {
        let mut store = ReferenceStore::new();
        let f0 = FileName::new(0);
        let req = ReadRequest::new(f0, ByteRange::Full);

        // Initially missing: only NotFound is allowed (never InvalidRange, Precondition, or Other).
        assert!(store.allows_path_read(&req, &ReadOutcome::not_found()));
        assert!(!store.allows_path_read(&req, &ReadOutcome::invalid_range()));
        assert!(!store.allows_path_read(&req, &ReadOutcome::<Vec<u8>>::Other));
        assert!(store.allows_head_size(f0, None));

        // Adapter write v0 overwritten behind the cache's back BEFORE any cache observation:
        // v0 was never cached in KnownFiles, so v0 must NOT enter `stale`!
        let v0 = store.next_content(FileSize::new(48));
        store.write_through(f0, Some(v0));
        store.bind_current_etag(f0, "e0");
        let out_v0 = ReadOutcome::of(Some(v0), &ByteRange::Full);

        let v1 = store.next_content(FileSize::new(64));
        store.write_behind(f0, Some(v1));
        store.bind_current_etag(f0, "e1");
        let out_v1 = ReadOutcome::of(Some(v1), &ByteRange::Full);
        assert!(
            !store.allows_path_read(&req, &out_v0),
            "unobserved v0 must not satisfy a subsequent path read"
        );
        assert!(store.allows_path_read(&req, &out_v1));
        assert!(!store.allows_path_read(&req, &ReadOutcome::not_found()));

        // Once the cache observes v1, external write v2 behind cache's back leaves BOTH v1 (stale)
        // and v2 (current) allowed.
        store.observe_refresh(f0, "e1");
        let v2 = store.next_content(FileSize::new(128));
        store.write_behind(f0, Some(v2));
        store.bind_current_etag(f0, "e2");
        let out_v2 = ReadOutcome::of(Some(v2), &ByteRange::Full);
        assert!(store.allows_path_read(&req, &out_v1));
        assert!(store.allows_path_read(&req, &out_v2));
        assert!(!store.allows_path_read(&req, &ReadOutcome::not_found()));
        assert!(store.allows_head_size(f0, Some(64)));
        assert!(store.allows_head_size(f0, Some(128)));

        // Observe v2, then external delete: v2 (stale) and NotFound (current None) are allowed.
        store.observe_refresh(f0, "e2");
        store.write_behind(f0, None);
        assert!(store.allows_path_read(&req, &out_v2));
        assert!(store.allows_path_read(&req, &ReadOutcome::not_found()));

        // Restart clears all stale versions and resets observation: only NotFound remains allowed.
        store.restart();
        assert!(!store.allows_path_read(&req, &out_v1));
        assert!(!store.allows_path_read(&req, &out_v2));
        assert!(store.allows_path_read(&req, &ReadOutcome::not_found()));

        // Adapter write v3 followed by adapter delete clears stale immediately.
        let v3 = store.next_content(FileSize::new(32));
        store.write_through(f0, Some(v3));
        store.bind_current_etag(f0, "e3");
        let out_v3 = ReadOutcome::of(Some(v3), &ByteRange::Full);
        assert!(store.allows_path_read(&req, &out_v3));
        store.write_through(f0, None);
        assert!(!store.allows_path_read(&req, &out_v3));
        assert!(store.allows_path_read(&req, &ReadOutcome::not_found()));
    }

    #[test]
    fn kill_replay_rejects_retired_bytes_even_when_history_matches() {
        let mut store = ReferenceStore::new();
        let file = FileName::new(0);
        let content = store.next_content(FileSize::new(64));
        store.write_through(file, Some(content));
        store.bind_current_etag(file, "e1");
        store.write_through(file, None);
        assert_eq!(store.version("file-0", "e1"), Some(content));
        assert_eq!(
            store.expected_version_bytes(b"file-0", "e1", 64, 0..64),
            None
        );
    }

    #[test]
    fn reference_store_enforces_pinned_handle_version_coherence() {
        let mut store = ReferenceStore::new();
        let f0 = FileName::new(0);
        let range = ByteRange::Bounded(4..20);

        let v1 = store.next_content(FileSize::new(64));
        store.write_through(f0, Some(v1));
        store.bind_current_etag(f0, "e1");
        store.observe_refresh(f0, "e1");

        let out_v1 = ReadOutcome::of(Some(v1), &range);
        assert!(store.allows_opened_etag(f0, "e1"));
        assert!(store.allows_pinned_read(f0, "e1", &range, &out_v1));
        // While e1 is still current, a pinned handle must NOT fail on a valid range.
        assert!(!store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::precondition()));
        assert!(!store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::not_found()));
        assert!(store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v1.bytes(4..20))));
        assert!(store.allows_pinned_memory_hit(f0, "e1", 4..20, None));
        assert!(!store.allows_pinned_memory_hit(f0, "e1", 100..120, Some(&[])));

        // Overwrite behind cache's back with v2: handle pinned to e1 may serve cached v1 OR fail
        // with Precondition/NotFound (never Other or v2).
        let v2 = store.next_content(FileSize::new(64));
        store.write_behind(f0, Some(v2));
        store.bind_current_etag(f0, "e2");
        let out_v2 = ReadOutcome::of(Some(v2), &range);

        assert!(store.allows_pinned_read(f0, "e1", &range, &out_v1));
        assert!(store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::precondition()));
        assert!(!store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::<Vec<u8>>::Other));
        assert!(!store.allows_pinned_read(f0, "e1", &range, &out_v2));
        assert!(!store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v2.bytes(4..20))));

        // Handle pinned to e2 must serve v2 exactly.
        assert!(store.allows_pinned_read(f0, "e2", &range, &out_v2));
        assert!(!store.allows_pinned_read(f0, "e2", &range, &out_v1));
        assert!(!store.allows_pinned_read(f0, "e2", &range, &ReadOutcome::precondition()));

        // Local adapter delete retires BOTH e1 and e2: stale hits must be rejected unless
        // that exact `(e_tag, size)` is later re-established in the backing store.
        store.write_through(f0, None);
        assert!(!store.allows_pinned_read(f0, "e1", &range, &out_v1));
        assert!(!store.allows_pinned_read(f0, "e2", &range, &out_v2));
        assert!(store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::not_found()));
        assert!(store.allows_pinned_read(f0, "e2", &range, &ReadOutcome::precondition()));
        assert!(!store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v1.bytes(4..20))));
        assert!(!store.allows_pinned_memory_hit(f0, "e2", 4..20, Some(&v2.bytes(4..20))));

        // Re-establishing `(e1, 64)` in the backing store un-retires `(e1, 64)` while keeping e2 retired.
        store.write_behind(f0, Some(v1));
        store.bind_current_etag(f0, "e1");
        assert!(store.allows_pinned_read(f0, "e1", &range, &out_v1));
        assert!(store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v1.bytes(4..20))));
        assert!(!store.allows_pinned_read(f0, "e2", &range, &out_v2));

        // Only the re-established version can survive a kill.
        assert_eq!(
            store.expected_version_bytes(b"file-0", "e1", 64, 4..20),
            Some(v1.bytes(4..20))
        );
        assert_eq!(
            store.expected_version_bytes(b"file-0", "e2", 64, 4..20),
            None
        );
        assert_eq!(
            store.expected_version_bytes(b"file-0", "e1", 99, 4..20),
            None
        );
    }

    #[test]
    fn reference_store_copy_and_rename_transitions() {
        let mut store = ReferenceStore::new();
        let f0 = FileName::new(0);
        let f1 = FileName::new(1);

        // Copy from missing source fails and clears target stale state.
        let v_old = store.next_content(FileSize::new(10));
        store.write_through(f1, Some(v_old));
        store.bind_current_etag(f1, "old");
        store.observe_refresh(f1, "old");
        let v_new = store.next_content(FileSize::new(20));
        store.write_behind(f1, Some(v_new));
        assert!(!store.file(f1).stale().is_empty());
        assert!(store.apply_copy(f0, f1, false));
        assert_eq!(store.file(f1).current(), Some(v_new));
        assert!(store.file(f1).stale().is_empty());

        // Rename existing f1 -> f0 moves content and clears f1.
        assert!(store.apply_rename(f1, f0, true));
        assert_eq!(store.file(f0).current(), Some(v_new));
        assert_eq!(store.file(f1).current(), None);

        // Self-rename on existing f0 models copy-then-delete leaving f0 deleted.
        assert!(store.apply_rename(f0, f0, true));
        assert_eq!(store.file(f0).current(), None);
    }

    #[test]
    fn reference_store_tracks_permitted_etags_across_repeated_copy() {
        let mut store = ReferenceStore::new();
        let src = FileName::new(0);
        let dst = FileName::new(1);
        let range = ByteRange::Bounded(0..16);

        let content = store.next_content(FileSize::new(64));
        store.write_through(src, Some(content));
        store.bind_current_etag(src, "src-e1");

        // First copy(src, dst) binds dst's first ETag to `content`.
        assert!(store.apply_copy(src, dst, true));
        store.bind_current_etag(dst, "dst-e1");
        store.observe_refresh(dst, "dst-e1");
        assert!(store.allows_opened_etag(dst, "dst-e1"));
        assert!(!store.allows_pinned_read(
            dst,
            "dst-e1",
            &range,
            &ReadOutcome::<Vec<u8>>::Precondition
        ));

        // Second copy(src, dst) is a local adapter mutation producing a fresh ETag for the same
        // ObjectContent, retiring `dst-e1` locally so stale pinned hits on `dst-e1` are rejected.
        assert!(store.apply_copy(src, dst, true));
        store.bind_current_etag(dst, "dst-e2");
        store.observe_refresh(dst, "dst-e2");
        assert!(!store.allows_opened_etag(dst, "dst-e1"));
        assert!(store.allows_opened_etag(dst, "dst-e2"));

        let expected_bytes = content.bytes(0..16);
        let borrowed_outcome = ReadOutcome::Bytes {
            range: 0..16,
            bytes: expected_bytes.as_slice(),
        };
        assert!(!store.allows_pinned_read(dst, "dst-e1", &range, &borrowed_outcome));
        assert!(store.allows_pinned_read(
            dst,
            "dst-e1",
            &range,
            &ReadOutcome::<&[u8]>::Precondition
        ));
        assert!(store.allows_pinned_read(dst, "dst-e2", &range, &borrowed_outcome));
        assert!(!store.allows_pinned_read(
            dst,
            "dst-e2",
            &range,
            &ReadOutcome::<&[u8]>::Precondition
        ));

        // External overwrite behind cache's back with the same content keeps observed `dst-e2` in
        // `stale_etags` (and permits pinned hits on `dst-e2`) until restart.
        store.write_behind(dst, Some(content));
        store.bind_current_etag(dst, "dst-e3");
        assert!(!store.allows_opened_etag(dst, "dst-e1"));
        assert!(store.allows_opened_etag(dst, "dst-e2"));
        assert!(store.allows_opened_etag(dst, "dst-e3"));
        assert!(store.allows_pinned_read(dst, "dst-e2", &range, &borrowed_outcome));

        store.restart();
        assert!(!store.allows_opened_etag(dst, "dst-e2"));
        assert!(store.allows_opened_etag(dst, "dst-e3"));
    }

    #[test]
    fn reference_store_retires_superseded_versions_after_witnessed_refresh() {
        let mut store = ReferenceStore::new();
        let f0 = FileName::new(0);
        let full = ReadRequest::new(f0, ByteRange::Full);
        let range = ByteRange::Bounded(4..20);

        // Adapter write V1 (observed) -> external writes V2 (observed) and V3.
        let v1 = store.next_content(FileSize::new(64));
        store.write_through(f0, Some(v1));
        store.bind_current_etag(f0, "e1");
        store.observe_refresh(f0, "e1");

        let v2 = store.next_content(FileSize::new(96));
        store.write_behind(f0, Some(v2));
        store.bind_current_etag(f0, "e2");
        store.mark_observed(f0);

        let v3 = store.next_content(FileSize::new(128));
        store.write_behind(f0, Some(v3));
        store.bind_current_etag(f0, "e3");

        let out_v1 = ReadOutcome::of(Some(v1), &ByteRange::Full);
        let out_v2 = ReadOutcome::of(Some(v2), &ByteRange::Full);
        let out_v3 = ReadOutcome::of(Some(v3), &ByteRange::Full);

        // Before any refresh, all three versions are permitted for path reads.
        assert!(store.allows_path_read(&full, &out_v1));
        assert!(store.allows_path_read(&full, &out_v2));
        assert!(store.allows_path_read(&full, &out_v3));

        // Witnessing intermediate e2 retires strictly older e1 while preserving e2 and e3.
        store.observe_refresh(f0, "e2");
        assert!(!store.allows_path_read(&full, &out_v1));
        assert!(!store.allows_head_size(f0, Some(64)));
        assert!(!store.allows_opened_etag(f0, "e1"));
        assert!(store.allows_path_read(&full, &out_v2));
        assert!(store.allows_path_read(&full, &out_v3));
        assert!(store.allows_opened_etag(f0, "e2"));
        assert!(store.allows_opened_etag(f0, "e3"));

        // Witnessing current e3 retires e2 as well; only e3 remains readable on path reads.
        store.observe_refresh(f0, "e3");
        assert!(store.file(f0).stale().is_empty());
        assert!(!store.allows_path_read(&full, &out_v1));
        assert!(!store.allows_path_read(&full, &out_v2));
        assert!(!store.allows_head_size(f0, Some(96)));
        assert!(!store.allows_opened_etag(f0, "e2"));
        assert!(store.allows_path_read(&full, &out_v3));
        assert!(store.allows_head_size(f0, Some(128)));
        assert!(store.allows_opened_etag(f0, "e3"));

        // Previously opened pinned V1 handle remains valid for cached V1 bytes or Precondition, never V3.
        let pin_v1 = ReadOutcome::of(Some(v1), &range);
        let pin_v3 = ReadOutcome::of(Some(v3), &range);
        assert!(store.allows_pinned_read(f0, "e1", &range, &pin_v1));
        assert!(store.allows_pinned_read(f0, "e1", &range, &ReadOutcome::precondition()));
        assert!(!store.allows_pinned_read(f0, "e1", &range, &pin_v3));
        assert!(store.allows_pinned_memory_hit(f0, "e1", 4..20, Some(&v1.bytes(4..20))));
        assert_eq!(
            store.expected_version_bytes(b"file-0", "e1", 64, 4..20),
            Some(v1.bytes(4..20))
        );

        // External overwrite with identical content is NOT retired by ambiguous read bytes,
        // whereas distinct bytes retire stale versions unambiguously.
        store.write_behind(f0, Some(v3));
        store.bind_current_etag(f0, "e4");
        assert!(!store.file(f0).stale().is_empty());
        store.observe_unambiguous_path_read(&full, &out_v3);
        assert!(!store.file(f0).stale().is_empty());

        let v5 = store.next_content(FileSize::new(160));
        store.write_behind(f0, Some(v5));
        store.bind_current_etag(f0, "e5");
        let out_v5 = ReadOutcome::of(Some(v5), &ByteRange::Full);
        store.observe_unambiguous_path_read(&full, &out_v5);
        assert!(store.file(f0).stale().is_empty());
        assert!(!store.allows_path_read(&full, &out_v3));
        assert!(store.allows_path_read(&full, &out_v5));

        // External delete followed by NotFound retires V5 for path reads while keeping pinned V5.
        store.write_behind(f0, None);
        assert!(store.allows_path_read(&full, &out_v5));
        store.observe_not_found(f0);
        assert!(store.file(f0).stale().is_empty());
        assert!(!store.allows_path_read(&full, &out_v5));
        assert!(!store.allows_head_size(f0, Some(160)));
        assert!(!store.allows_opened_etag(f0, "e5"));
        assert!(store.allows_path_read(&full, &ReadOutcome::not_found()));
        assert!(store.allows_pinned_read(f0, "e5", &range, &ReadOutcome::of(Some(v5), &range)));
        assert!(store.allows_pinned_read(f0, "e5", &range, &ReadOutcome::not_found()));
    }

    #[test]
    fn reference_store_forbids_stale_clamping_or_oob_after_external_growth() {
        let mut store = ReferenceStore::new();
        let f0 = FileName::new(0);

        // Adapter writes v1 (100 bytes), observed by cache, then external writer grows to v2 (500 bytes).
        let v1 = store.next_content(FileSize::new(100));
        store.write_through(f0, Some(v1));
        store.bind_current_etag(f0, "e1");
        store.observe_refresh(f0, "e1");

        let v2 = store.next_content(FileSize::new(500));
        store.write_behind(f0, Some(v2));
        store.bind_current_etag(f0, "e2");

        // Crossing v1's EOF (10..200): must refresh, so stale clamped v1[10..100] is forbidden.
        let crossing = ByteRange::Bounded(10..200);
        let req_crossing = ReadRequest::new(f0, crossing.clone());
        let stale_clamped = ReadOutcome::of(Some(v1), &crossing);
        let fresh_crossing = ReadOutcome::of(Some(v2), &crossing);
        assert!(!store.allows_path_read(&req_crossing, &stale_clamped));
        assert!(!store.allows_path_read(&req_crossing, &ReadOutcome::invalid_range()));
        assert!(store.allows_path_read(&req_crossing, &fresh_crossing));

        // Exceeding both v1 and v2 (10..600): clamps to current v2[10..500], never stale v1[10..100].
        let past_both = ByteRange::Bounded(10..600);
        let req_past_both = ReadRequest::new(f0, past_both.clone());
        assert!(!store.allows_path_read(&req_past_both, &ReadOutcome::of(Some(v1), &past_both)));
        assert!(store.allows_path_read(&req_past_both, &ReadOutcome::of(Some(v2), &past_both)));

        // Starting at/past v1's EOF (100..200, Offset(100)): stale out-of-bounds InvalidRange is forbidden.
        for range in [ByteRange::Bounded(100..200), ByteRange::Offset(100)] {
            let req = ReadRequest::new(f0, range.clone());
            assert!(!store.allows_path_read(&req, &ReadOutcome::invalid_range()));
            assert!(store.allows_path_read(&req, &ReadOutcome::of(Some(v2), &range)));
        }

        // In-bounds reads against v1 (Bounded(10..80), Bounded(0..100), Offset(50), Full, Suffix)
        // do not cross v1's EOF and may still serve either v1 or v2.
        for range in [
            ByteRange::Bounded(10..80),
            ByteRange::Bounded(0..100),
            ByteRange::Offset(50),
            ByteRange::Full,
            ByteRange::Suffix(50),
            ByteRange::Suffix(500),
        ] {
            let req = ReadRequest::new(f0, range.clone());
            assert!(store.allows_path_read(&req, &ReadOutcome::of(Some(v1), &range)));
            assert!(store.allows_path_read(&req, &ReadOutcome::of(Some(v2), &range)));
        }

        // Empty/inverted ranges fail with InvalidRange against current (never NotFound or Other).
        for range in [
            ByteRange::Bounded(50..50),
            ByteRange::Bounded(Range {
                start: 200,
                end: 150,
            }),
        ] {
            let req = ReadRequest::new(f0, range);
            assert!(store.allows_path_read(&req, &ReadOutcome::invalid_range()));
            assert!(!store.allows_path_read(&req, &ReadOutcome::not_found()));
            assert!(!store.allows_path_read(&req, &ReadOutcome::<Vec<u8>>::Other));
        }

        // Pinned FileHandle / If-Match("e1") reads still clamp to v1's 100-byte length (or Precondition)
        // and fail with InvalidRange on ranges starting past v1's 100-byte EOF.
        assert!(store.allows_pinned_read(f0, "e1", &crossing, &stale_clamped));
        assert!(store.allows_pinned_read(f0, "e1", &crossing, &ReadOutcome::precondition()));
        assert!(!store.allows_pinned_read(f0, "e1", &crossing, &fresh_crossing));
        assert!(store.allows_pinned_memory_hit(f0, "e1", 10..200, Some(&v1.bytes(10..100))));
        assert!(!store.allows_pinned_memory_hit(f0, "e1", 10..200, Some(&v2.bytes(10..200))));
        assert!(store.allows_pinned_read(
            f0,
            "e1",
            &ByteRange::Bounded(100..200),
            &ReadOutcome::invalid_range()
        ));
        assert!(!store.allows_pinned_read(
            f0,
            "e1",
            &ByteRange::Bounded(100..200),
            &ReadOutcome::precondition()
        ));
        assert!(!store.allows_pinned_read(
            f0,
            "e1",
            &ByteRange::Bounded(100..200),
            &ReadOutcome::of(Some(v2), &ByteRange::Bounded(100..200))
        ));

        // Observe v2, then external delete (100 -> 500 -> None): crossing 100 forbids stale
        // v1[10..100] while still allowing stale v2[10..200] and NotFound; crossing 500 allows only NotFound.
        store.mark_observed(f0);
        store.write_behind(f0, None);
        assert!(!store.allows_path_read(&req_crossing, &stale_clamped));
        assert!(store.allows_path_read(&req_crossing, &fresh_crossing));
        assert!(store.allows_path_read(&req_crossing, &ReadOutcome::not_found()));
        assert!(!store.allows_path_read(&req_past_both, &ReadOutcome::of(Some(v1), &past_both)));
        assert!(!store.allows_path_read(&req_past_both, &ReadOutcome::of(Some(v2), &past_both)));
        assert!(store.allows_path_read(&req_past_both, &ReadOutcome::not_found()));

        // Crossing-EOF read on a same-content external overwrite still forces a refresh and
        // therefore unambiguously retires the stale version — both for Bytes and InvalidRange!
        let mut same = ReferenceStore::new();
        let c1 = same.next_content(FileSize::new(100));
        same.write_through(f0, Some(c1));
        same.bind_current_etag(f0, "s1");
        same.observe_refresh(f0, "s1");
        same.write_behind(f0, Some(c1));
        same.bind_current_etag(f0, "s2");
        assert!(!same.file(f0).stale().is_empty());
        let crossing_same = ReadRequest::new(f0, ByteRange::Bounded(10..200));
        same.observe_unambiguous_path_read(&crossing_same, &ReadOutcome::of(Some(c1), &crossing));
        assert!(same.file(f0).stale().is_empty());

        same.write_behind(f0, Some(c1));
        same.bind_current_etag(f0, "s3");
        assert!(!same.file(f0).stale().is_empty());
        let oob_same = ReadRequest::new(f0, ByteRange::Bounded(150..200));
        same.observe_unambiguous_path_read(&oob_same, &ReadOutcome::invalid_range());
        assert!(same.file(f0).stale().is_empty());
    }

    #[test]
    fn read_plan_oracle_bitmap_matches_all_acceptance_rules() {
        use ModelBlockSource::{Disk, InFlight, Memory, Remote};

        // 0-byte file accepts only empty plan.
        let zero = ReadPlanOracle::new(0, 0, vec![]);
        assert_eq!(zero.file_blocks(), 0);
        assert!(zero.accepts_bitmap(&[]));
        assert!(!zero.accepts_bitmap(&[ModelPlannedGet::once(0..1)]));
        assert!(!zero.accepts_bitmap(&[ModelPlannedGet::once(0..0)]));

        // Multi-block file with short final block (10.5 MiB -> 11 blocks).
        let oracle = ReadPlanOracle::new(
            10 * BLOCK_SIZE + BLOCK_SIZE / 2,
            4,
            vec![Remote, Memory, Disk, Remote],
        );
        assert_eq!(oracle.file_blocks(), 11);
        assert!(
            oracle.accepts_bitmap(&[ModelPlannedGet::once(4..5), ModelPlannedGet::once(7..8),])
        );
        assert!(oracle.accepts_bitmap(&[ModelPlannedGet::once(4..8)]));
        assert!(
            oracle.accepts_bitmap(&[ModelPlannedGet::once(0..6), ModelPlannedGet::once(6..11),])
        );
        assert!(
            oracle.accepts_bitmap(&[ModelPlannedGet::once(7..8), ModelPlannedGet::once(4..5),])
        );
        assert!(!oracle.accepts_bitmap(&[ModelPlannedGet::once(4..5)]));
        assert!(
            !oracle.accepts_bitmap(&[ModelPlannedGet::once(4..7), ModelPlannedGet::once(6..8),])
        );
        assert!(
            !oracle.accepts_bitmap(&[ModelPlannedGet::once(4..5), ModelPlannedGet::once(7..12),])
        );
        assert!(!oracle.accepts_bitmap(&[
            ModelPlannedGet::once(4..5),
            ModelPlannedGet::once(7..u32::MAX),
        ]));
        assert!(!oracle.accepts_bitmap(&[
            ModelPlannedGet::once(4..5),
            ModelPlannedGet::once(5..5),
            ModelPlannedGet::once(7..8),
        ]));
        assert!(!oracle.accepts_bitmap(&[
            ModelPlannedGet::once(4..5),
            ModelPlannedGet::once(Range { start: 6, end: 5 }),
            ModelPlannedGet::once(7..8),
        ]));

        // InFlight racing rules.
        let in_flight = ReadPlanOracle::new(
            3 * BLOCK_SIZE,
            0,
            vec![Remote, InFlight { requests: 2 }, Remote],
        );
        let race = |n| NonZeroU8::new(n).unwrap();
        assert!(
            in_flight.accepts_bitmap(&[ModelPlannedGet::once(0..1), ModelPlannedGet::once(2..3),])
        );
        assert!(!in_flight.accepts_bitmap(&[ModelPlannedGet::new(0..3, race(1))]));
        assert!(!in_flight.accepts_bitmap(&[ModelPlannedGet::new(0..3, race(2))]));
        assert!(in_flight.accepts_bitmap(&[ModelPlannedGet::new(0..3, race(3))]));
        assert!(in_flight.accepts_bitmap(&[
            ModelPlannedGet::once(0..1),
            ModelPlannedGet::new(1..2, race(3)),
            ModelPlannedGet::once(2..3),
        ]));
    }

    #[test]
    fn byte_script_cycles_and_handles_empty() {
        let empty = ByteScript::new(Vec::new());
        assert_eq!(empty.next_byte(), 0);
        assert_eq!(empty.next_byte(), 0);

        let script = ByteScript::new(vec![7, 13, 29]);
        assert_eq!(script.next_byte(), 7);
        assert_eq!(script.next_byte(), 13);
        assert_eq!(script.next_byte(), 29);
        assert_eq!(script.next_byte(), 7);
    }

    #[test]
    fn tier_config_covers_compaction_bounded_paths_and_write_through() {
        let mut saw_small_log = false;
        let mut saw_default_log = false;
        let mut saw_bounded_paths = false;
        let mut saw_unbounded_paths = false;
        let mut saw_write_through = false;
        let mut saw_no_write_through = false;

        for seed in 0u64..128 {
            let mut entropy = Vec::with_capacity(64);
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
            for _ in 0..8 {
                state = state
                    .wrapping_mul(0xD1B5_4A32_D192_ED03)
                    .wrapping_add(0x94D0_49BB_1331_11EB);
                entropy.extend_from_slice(&state.to_le_bytes());
            }
            let mut u = Unstructured::new(&entropy);
            let config = TierConfig::arbitrary_with_mode(&mut u, true).unwrap();
            if let Some(cap) = config.max_log_bytes() {
                assert!(cap > 0 && cap <= 2048);
                saw_small_log = true;
            } else {
                saw_default_log = true;
            }
            if let Some(cap) = config.max_tracked_paths() {
                assert!((1..=3).contains(&cap));
                assert!((3..=5).contains(&config.active_file_count()));
                assert!(config.active_file_count() > cap);
                saw_bounded_paths = true;
            } else {
                assert_eq!(config.active_file_count(), FileName::DEFAULT_ACTIVE_COUNT);
                saw_unbounded_paths = true;
            }
            if config.write_through_limit().is_some() {
                saw_write_through = true;
            } else {
                saw_no_write_through = true;
            }
        }

        assert!(saw_small_log && saw_default_log);
        assert!(saw_bounded_paths && saw_unbounded_paths);
        assert!(saw_write_through && saw_no_write_through);
        assert_eq!(FileName::from_path_str("file-0"), Some(FileName::new(0)));
        assert_eq!(FileName::from_path_str("file-7"), Some(FileName::new(7)));
        assert_eq!(FileName::from_path_str("file-8"), None);
        assert_eq!(FileName::from_path_str("other"), None);
    }
}
