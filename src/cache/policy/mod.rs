//! Defines policies that a caller can replace: [`PlacementPolicy`] (where blocks live) and
//! [`ReadPolicy`] (how the cache serves reads). Tiers are exclusive: a block lives in one tier at
//! a time.

mod clock;
#[cfg(any(test, feature = "__internal"))]
mod fixed_placement;
mod read;
mod stragglers;

use std::num::NonZeroU32;
use std::ops::Range;

pub use clock::ClockPolicy;
#[cfg(any(test, feature = "__internal"))]
pub use fixed_placement::FixedPlacementPolicy;
pub use read::BlockSource;
pub use read::FetchRuns;
pub use read::Io;
pub use read::IoEvent;
pub use read::IoPhase;
pub use read::LocatedRead;
pub use read::PlannedGet;
pub use read::ReadIntent;
pub use read::ReadPlan;
pub use read::ReadPolicy;
pub use stragglers::RaceStragglers;

pub use super::BlockKey;
pub use super::ChunkId;
#[cfg(feature = "unstable-placement-policy")]
pub use super::FileVersionId;

/// The cache frees each picked victim or returns it through [`Self::on_admit`].
/// A policy can forget a chunk as soon as it picks that chunk.
/// If a picked chunk holds no block when eviction runs, the cache skips it.
pub trait PlacementPolicy: Send + Sync {
    /// On the hit path: keep it cheap.
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>);

    /// Decides whether a disk hit stays on disk or requests promotion into memory in one I/O.
    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit;

    /// Returns `true` if a cold miss for `read` and `intent` bypasses block caching.
    ///
    /// The cache supplies a nonempty range with `read.start < read.end <= file_size`.
    /// Warm hits and matching concurrent fills still use the cache.
    /// If the persistence log still records an evicted version, the cache restores it as a warm
    /// hit before it bypasses.
    /// That restoration inserts the path entry back and can evict another tracked path.
    ///
    /// When a read bypasses, the cache fetches `read` directly and does not widen to 1 MiB.
    /// A bypassed cold read allocates no new path version, stages no provisional entry, and admits
    /// no blocks.
    /// It preserves pinned version or `If-Match` validation and 4 KiB page-offset alignment.
    ///
    /// The default returns `false` so [`Self::on_remote_read`] decides for each block.
    fn bypasses_cold_read(&self, read: Range<u64>, intent: Option<ReadIntent>) -> bool {
        let _ = (read, intent);
        false
    }

    /// Decides how to admit a remote block, including widened blocks past the read
    /// ([`BlockRead::asked`]).
    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit;

    /// Selects the tier for a write-through block.
    /// On a disk-only cache, the default [`Admit::Memory`] stores nothing unless
    /// [`Self::spill_to_disk_when_memory_full`] returns `true`.
    /// For direct disk admission, a policy must return [`Admit::Disk`] as [`ClockPolicy`] does.
    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        let _ = write;
        Admit::Memory
    }

    /// Records that the cache stored `block` in `chunk` on `tier`.
    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey);

    /// Selects up to `count` memory chunks to evict and whether each victim moves to disk or drops.
    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim>;

    /// Selects up to `count` disk chunks to evict.
    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId>;

    /// Whether a block admitted to memory falls back to disk when memory is still full after
    /// eviction. Defaults to `false`, so custom policies that keep memory isolated or drop
    /// victims never write to disk unexpectedly.
    fn spill_to_disk_when_memory_full(&self) -> bool {
        false
    }

    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    #[doc(hidden)]
    fn occupied_chunks_at_rest(&self, _tier: Tier) -> Option<Vec<ChunkId>> {
        None
    }
}

/// Every chunk a policy hears of or picks is below its tier's count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TierSizes {
    memory_chunks: u32,
    disk_chunks: Option<NonZeroU32>,
}

impl TierSizes {
    pub(in crate::cache) fn new(memory_chunks: u32, disk_chunks: Option<NonZeroU32>) -> Self {
        Self {
            memory_chunks,
            disk_chunks,
        }
    }

    /// Returns the number of 1 MiB memory chunks, or zero for a disk-only cache.
    ///
    /// At zero, [`Admit::Memory`] stores nothing unless
    /// [`PlacementPolicy::spill_to_disk_when_memory_full`] returns `true`.
    /// For direct disk admission, custom policies must return [`Admit::Disk`] from
    /// [`PlacementPolicy::on_remote_read`] and [`PlacementPolicy::on_write`].
    /// [`ClockPolicy`] uses this rule.
    #[cfg_attr(
        not(any(test, feature = "unstable-placement-policy")),
        allow(dead_code)
    )]
    pub fn memory_chunks(&self) -> u32 {
        self.memory_chunks
    }

    /// Returns the number of 1 MiB disk chunks, or `None` for a memory-only cache.
    #[cfg_attr(
        not(any(test, feature = "unstable-placement-policy")),
        allow(dead_code)
    )]
    pub fn disk_chunks(&self) -> Option<NonZeroU32> {
        self.disk_chunks
    }
}

/// Describes one block of a read for [`PlacementPolicy`].
#[derive(Clone, Debug)]
pub struct BlockRead<'a> {
    block: BlockKey,
    file_size: u64,
    read: Range<u64>,
    path: &'a [u8],
    intent: Option<ReadIntent>,
    asked: bool,
}

impl<'a> BlockRead<'a> {
    pub(in crate::cache) fn new(
        block: BlockKey,
        file_size: u64,
        read: Range<u64>,
        path: &'a [u8],
        intent: Option<ReadIntent>,
        asked: bool,
    ) -> Self {
        debug_assert!(read.start <= read.end && read.end <= file_size);
        Self {
            block,
            file_size,
            read,
            path,
            intent,
            asked,
        }
    }

    /// Returns the caller's read intent, if supplied.
    pub fn intent(&self) -> Option<ReadIntent> {
        self.intent
    }

    /// Returns `false` for a block that a GET widens past the caller's requested bytes.
    pub fn asked(&self) -> bool {
        self.asked
    }

    /// Returns the block key for this block.
    pub fn block(&self) -> BlockKey {
        self.block
    }

    /// Returns the total file size in bytes.
    #[cfg_attr(
        not(any(test, feature = "unstable-placement-policy")),
        allow(dead_code)
    )]
    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Returns the caller's requested byte range, clamped to the file.
    pub fn read(&self) -> Range<u64> {
        self.read.clone()
    }

    /// Returns the object path bytes.
    #[cfg_attr(
        not(any(test, feature = "unstable-placement-policy")),
        allow(dead_code)
    )]
    pub fn path(&self) -> &'a [u8] {
        crate::cache::CachePath::logical_path(self.path)
    }
}

/// Describes one block of a write-through object for [`PlacementPolicy::on_write`].
#[derive(Clone, Debug)]
#[cfg_attr(
    not(any(test, feature = "unstable-placement-policy")),
    allow(dead_code)
)]
pub struct BlockWrite<'a> {
    block: BlockKey,
    file_size: u64,
    path: &'a [u8],
}

impl<'a> BlockWrite<'a> {
    pub(in crate::cache) fn new(block: BlockKey, file_size: u64, path: &'a [u8]) -> Self {
        Self {
            block,
            file_size,
            path,
        }
    }

    /// Returns the block key for this block.
    #[cfg_attr(
        not(any(test, feature = "unstable-placement-policy")),
        allow(dead_code)
    )]
    pub fn block(&self) -> BlockKey {
        self.block
    }

    /// Returns the total file size in bytes.
    #[cfg_attr(
        not(any(test, feature = "unstable-placement-policy")),
        allow(dead_code)
    )]
    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Returns the object path bytes.
    #[cfg_attr(
        not(any(test, feature = "unstable-placement-policy")),
        allow(dead_code)
    )]
    pub fn path(&self) -> &'a [u8] {
        crate::cache::CachePath::logical_path(self.path)
    }
}

/// Identifies a cache storage tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tier {
    /// Selects the in-memory chunk pool.
    Memory,
    /// Selects the local disk chunk tier.
    Disk,
}

#[cfg(any(
    all(test, feature = "shuttle"),
    feature = "__fuzz",
    feature = "simulation"
))]
impl Tier {
    pub(in crate::cache) const fn name(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Disk => "disk",
        }
    }
}

/// Selects the action for [`PlacementPolicy::on_disk_hit`] when a read hits a disk block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskHit {
    /// Reads the block from disk and does not promote it to memory.
    Stay,
    /// Requests promotion from disk to memory as part of the read.
    /// If memory allocation fails, the cache serves the block from disk.
    Promote,
}

/// Selects the placement action for [`PlacementPolicy::on_remote_read`] and
/// [`PlacementPolicy::on_write`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admit {
    /// Requests admission into the memory tier.
    /// If memory allocation fails or [`TierSizes::memory_chunks`] returns zero, the cache
    /// stores nothing unless [`PlacementPolicy::spill_to_disk_when_memory_full`] returns `true`.
    /// With that option, the cache tries disk admission.
    Memory,
    /// Requests admission into the disk tier and claims an in-flight block slot on reads and
    /// write-through.
    /// Without a disk tier, the cache passes the bytes to waiting readers and stores nothing.
    /// It does the same when disk space or log capacity is unavailable.
    Disk,
    /// Caches no bytes.
    /// On remote reads, the cache fetches whole blocks and shares one in-flight fetch across
    /// concurrent readers.
    /// Write-through skips admission.
    Discard,
    /// Caches no bytes and skips in-flight block claims.
    /// On remote reads, asked blocks fetch only the requested byte range.
    /// If a read plan adds a bypassed block to another GET, the cache discards its bytes.
    /// If all blocks bypass the cache, the read creates no path entry.
    /// Write-through skips admission.
    Bypass,
}

/// Pairs a memory chunk chosen for eviction with the action to take on it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryVictim {
    chunk: ChunkId,
    action: VictimAction,
}

impl MemoryVictim {
    /// Creates a memory eviction decision for `chunk` with `action`.
    pub fn new(chunk: ChunkId, action: VictimAction) -> Self {
        Self { chunk, action }
    }

    /// Returns the memory chunk to evict.
    pub fn chunk(&self) -> ChunkId {
        self.chunk
    }

    /// Returns whether to demote the chunk to disk or drop it.
    pub fn action(&self) -> VictimAction {
        self.action
    }
}

/// Selects the disposition of a memory chunk chosen by [`PlacementPolicy::pick_memory_victims`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VictimAction {
    /// Requests demotion to the disk tier.
    /// A full disk-writer queue can keep the victim in memory.
    /// The cache can discard the victim if no disk tier exists or disk admission fails.
    ToDisk,
    /// Discards the victim and does not write it to disk.
    Drop,
}
