#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
use std::fmt;
use std::ops::Range;

use arbitrary::Arbitrary;
use arbitrary::Unstructured;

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
    reuse_size: bool,
    alternate: bool,
}

impl FileSize {
    pub fn new(bytes: u64) -> Self {
        Self {
            bytes,
            reuse_size: false,
            alternate: false,
        }
    }

    /// Two payloads per length let a later commit restore an earlier content tag.
    pub fn content(self, current: Option<ObjectContent>) -> ObjectContent {
        let size = current
            .filter(|_| self.reuse_size)
            .map_or(self.bytes, ObjectContent::size);
        ObjectContent::new(u64::from(self.alternate) | (size << 1), size)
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
        // The tail selector consumes only its low two bits. Keep the corpus layout.
        let selector = u.arbitrary::<u8>()?;
        let tail = match selector % 4 {
            0 => 0,
            1 => u.int_in_range(1..=2 * PAGE_SIZE)?,
            2 => u.int_in_range(BLOCK_SIZE - 2 * PAGE_SIZE..=BLOCK_SIZE - 1)?,
            _ => u.int_in_range(1..=BLOCK_SIZE - 1)?,
        };
        Ok(Self {
            bytes: blocks * BLOCK_SIZE + tail,
            reuse_size: selector & 4 != 0,
            alternate: selector & 8 != 0,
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

    /// An unconditional read must refresh the cached size if the range crosses EOF.
    /// A suffix on an empty object always requires a refresh, even for zero bytes.
    pub fn crosses_eof(&self, file_size: u64) -> bool {
        match self {
            Self::Full => false,
            Self::Bounded(range) => {
                range.start < range.end && (range.start >= file_size || range.end > file_size)
            }
            Self::Offset(start) => *start >= file_size,
            Self::Suffix(count) => *count > file_size || file_size == 0,
        }
    }

    /// Generates an edge-biased range within `max_block` blocks.
    pub fn arbitrary_within(u: &mut Unstructured<'_>, max_block: u64) -> arbitrary::Result<Self> {
        Ok(match u.int_in_range(0..=3)? {
            0 => Self::Full,
            1 => Self::Bounded(Self::arbitrary_bounded_within(u, max_block)?),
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
        Ok(if u.ratio(1, 16)? {
            start + 1..start
        } else {
            start..start.saturating_add(len)
        })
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
