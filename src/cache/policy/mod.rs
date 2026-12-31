//! Policies a user may replace: [`PlacementPolicy`] (where blocks live) and [`ReadPolicy`]
//! (how a read is served). Tiers are exclusive: a block is in one tier at a time.

mod clock;
mod fixed_placement;
mod read;
mod stragglers;

use std::num::NonZeroU32;
use std::ops::Range;

pub use clock::ClockPolicy;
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
pub use super::FileVersionId;

/// Every victim picked, the cache frees or gives back with [`Self::on_admit`], so a policy may
/// forget a chunk when it picks it. A picked chunk may hold no block by then; the cache skips it.
pub trait PlacementPolicy: Send + Sync {
    /// On the hit path: keep it cheap.
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>);

    /// Asked before the read, so a move reads the chunk straight into memory in one I/O.
    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit;

    /// Returns `true` if the entire cold read bypasses admission without per-block state.
    /// The cache supplies a nonempty range with `read.start < read.end <= file_size`.
    ///
    /// The default returns `false` so [`Self::on_remote_read`] decides for each block.
    fn bypasses_cold_read(&self, read: Range<u64>, intent: Option<ReadIntent>) -> bool {
        let _ = (read, intent);
        false
    }

    /// Also asked of blocks a GET fetches past the read ([`BlockRead::asked`]).
    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit;

    /// Where a newly written block goes when write-through admission caches it.
    /// Defaults to [`Admit::Memory`] so recent writes stay hot in RAM.
    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        let _ = write;
        Admit::Memory
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey);

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim>;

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
    memory_chunks: NonZeroU32,
    disk_chunks: Option<NonZeroU32>,
}

impl TierSizes {
    pub(in crate::cache) fn new(
        memory_chunks: NonZeroU32,
        disk_chunks: Option<NonZeroU32>,
    ) -> Self {
        Self {
            memory_chunks,
            disk_chunks,
        }
    }

    pub fn memory_chunks(&self) -> NonZeroU32 {
        self.memory_chunks
    }

    /// The number of disk chunks, or `None` for a memory-only cache.
    pub fn disk_chunks(&self) -> Option<NonZeroU32> {
        self.disk_chunks
    }
}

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
        Self {
            block,
            file_size,
            read,
            path: crate::cache::CachePath::logical_path(path),
            intent,
            asked,
        }
    }

    pub fn intent(&self) -> Option<ReadIntent> {
        self.intent
    }

    /// False for a block a GET fetches past the read's bytes, widened.
    pub fn asked(&self) -> bool {
        self.asked
    }

    pub fn block(&self) -> BlockKey {
        self.block
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn read(&self) -> Range<u64> {
        self.read.clone()
    }

    pub fn path(&self) -> &'a [u8] {
        self.path
    }
}

/// Context passed to [`PlacementPolicy::on_write`] for each block of a write-through object.
#[derive(Clone, Debug)]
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
            path: crate::cache::CachePath::logical_path(path),
        }
    }

    pub fn block(&self) -> BlockKey {
        self.block
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn path(&self) -> &'a [u8] {
        self.path
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tier {
    Memory,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskHit {
    Stay,
    Promote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admit {
    Memory,
    /// If the cache has no disk tier, use [`Admit::Discard`].
    Disk,
    /// Fetch whole blocks (sharing one in-flight fetch across concurrent reads), caching none.
    Discard,
    /// For asked blocks, fetch only the requested bytes without widening to whole blocks or
    /// claiming in-flight block slots, caching nothing. For blocks a [`ReadPolicy`] widened into
    /// another GET, drop their bytes without claiming an in-flight slot or caching them.
    Bypass,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryVictim {
    chunk: ChunkId,
    action: VictimAction,
}

impl MemoryVictim {
    pub fn new(chunk: ChunkId, action: VictimAction) -> Self {
        Self { chunk, action }
    }

    pub fn chunk(&self) -> ChunkId {
        self.chunk
    }

    pub fn action(&self) -> VictimAction {
        self.action
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VictimAction {
    /// Without a disk tier, drop the victim.
    ToDisk,
    Drop,
}
