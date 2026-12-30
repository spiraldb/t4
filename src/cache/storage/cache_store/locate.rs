use std::num::NonZeroU8;
use std::ops::Range;

use bytes::Bytes;

use super::ObjectCache;
use super::ReadPlan;
use super::Tiers;
use super::partial_read::BlockFate;
use super::partial_read::FetchBlockPlan;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::BlockKey;
use crate::cache::policy::Admit;
use crate::cache::policy::BlockRead;
use crate::cache::policy::ReadIntent;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::disk::DiskChunkReader;
use crate::cache::storage::in_flight::BlockFetch;
use crate::cache::storage::in_flight::FetchClaim;
use crate::cache::storage::in_flight::InFlight;
use crate::cache::storage::index::FileVersion;
use crate::cache::storage::index::Location;
use crate::cache::storage::index::PathTable;
use crate::cache::storage::index::PlannedBlock;
use crate::cache::storage::index::VersionHint;
use crate::cache::storage::memory::MemoryChunkReader;
use crate::io::sync::Arc;

impl ObjectCache {
    /// Synchronously serves `range` if every block it touches is resident in memory (or empty):
    /// single-block hits return zero-copy bytes when the caller-pin budget allows; multi-block
    /// hits assemble into a page-aligned `ReadOutput`, skipping round planning and future boxing.
    #[inline]
    pub(in crate::cache) fn try_read_resident_block(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
        hint: Option<&VersionHint>,
    ) -> Option<Bytes> {
        let e_tag = PathTable::cacheable(path, Some(e_tag), size).ok()?;
        let version = self.tiers.paths.find_with_hint(path, e_tag, size, hint)?;
        self.tiers
            .try_read_memory_blocks(version, path, range, intent)
    }

    /// Synchronously serves `range` if every block it touches is resident in memory.
    /// Single-block hits return zero-copy bytes when the caller-pin budget allows; multi-block
    /// hits assemble into a page-aligned `ReadOutput`. Starts no disk or network I/O and mutates
    /// neither the path table nor the log.
    #[inline]
    pub(in crate::cache) fn try_read_memory(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        hint: Option<&VersionHint>,
    ) -> Option<Bytes> {
        self.try_read_resident_block(path, e_tag, size, range, None, hint)
    }
}

impl Tiers {
    #[inline]
    fn try_read_memory_blocks(
        &self,
        version: FileVersion,
        path: &[u8],
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        let end = range.end.min(version.size());
        let start = range.start.min(end);
        if start == end {
            return Some(Bytes::new());
        }
        let block_index = start / BLOCK_SIZE_U64;
        if (end - 1) / BLOCK_SIZE_U64 != block_index {
            return self.try_read_multi_memory_blocks(version, path, range, block_index, intent);
        }
        self.try_read_single_memory_block(version, path, range, start..end, block_index, intent)
    }

    #[cold]
    fn try_read_multi_memory_blocks(
        &self,
        version: FileVersion,
        path: &[u8],
        range: Range<u64>,
        first_block: u64,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        let first_index = u32::try_from(first_block).ok()?;
        let first_key = BlockKey::new(version.id(), first_index);
        if !matches!(self.blocks.get(first_key), Some(Location::Memory(_))) {
            return None;
        }
        let plan = ReadPlan::new(&self.blocks, version, range.clone());
        let bytes = plan.bytes();
        let blocks = plan.into_blocks();
        if !blocks
            .iter()
            .all(|block| matches!(block.location(), Some(Location::Memory(_))))
        {
            return None;
        }
        let mut output = ReadOutput::new(bytes).ok()?;
        for block in &blocks {
            let reader = self.hold_memory(block.key(), block.location())?;
            let context = BlockRead::new(
                block.key(),
                version.size(),
                range.clone(),
                path,
                intent,
                true,
            );
            self.placement.on_memory_hit(reader.chunk(), &context);
            let wanted = block.window().bytes();
            let at = block.object_range().start + u64::from(wanted.start);
            output.copy_in(
                at,
                &reader.bytes()[wanted.start as usize..wanted.end as usize],
            );
        }
        output.into_bytes()
    }

    #[inline]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The slice lies within one cache block."
    )]
    fn try_read_single_memory_block(
        &self,
        version: FileVersion,
        path: &[u8],
        range: Range<u64>,
        clamped: Range<u64>,
        block_index: u64,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        let block_index = u32::try_from(block_index).ok()?;
        let key = BlockKey::new(version.id(), block_index);
        let reader = self.hold_memory(key, self.blocks.get(key))?;
        let context = BlockRead::new(key, version.size(), range, path, intent, true);
        self.placement.on_memory_hit(reader.chunk(), &context);
        let block_start = u64::from(block_index) * BLOCK_SIZE_U64;
        let offset = (clamped.start - block_start) as usize;
        let len = (clamped.end - clamped.start) as usize;
        let slice = offset..offset + len;
        match reader.try_into_bytes(slice.clone()) {
            Ok(bytes) => Some(bytes),
            Err(reader) => Self::copy_pinned_memory_block(reader, clamped, slice),
        }
    }

    #[cold]
    fn copy_pinned_memory_block(
        reader: MemoryChunkReader<'_>,
        clamped: Range<u64>,
        slice: Range<usize>,
    ) -> Option<Bytes> {
        ReadOutput::copy_slice(clamped, &reader.bytes()[slice]).ok()
    }

    pub(super) fn locate(
        &self,
        in_flight: &Arc<InFlight>,
        block: &PlannedBlock,
        context: &BlockRead<'_>,
    ) -> Located<'_> {
        let key = block.key();
        let mut location = block.location();
        loop {
            match self.hold(key, location) {
                HeldBlock::Memory(reader) => return Located::Memory(reader),
                HeldBlock::Disk(reader) => return Located::Disk(reader),
                HeldBlock::Remote => {}
            }
            if let Some(fetch) = in_flight.get(key) {
                return Located::in_flight(fetch);
            }
            let admit = self.placement.on_remote_read(context);
            if admit == Admit::Bypass {
                match self.blocks.get(key) {
                    Some(cached) if Some(cached) != location => {
                        location = Some(cached);
                        continue;
                    }
                    _ => return Located::Bypass,
                }
            }
            let claim = match in_flight.claim(key, admit) {
                Ok(claim) => claim,
                Err(fetch) => return Located::in_flight(fetch),
            };
            // A fetch may have cached the block since `hold` found it remote;
            // the stale entry `hold` gave up on doesn't count.
            match self.blocks.get(key) {
                Some(cached) if Some(cached) != location => {
                    claim.ended(Some(cached));
                    location = Some(cached);
                }
                _ => {
                    return Located::Remote {
                        admit,
                        claim: Some(claim),
                    };
                }
            }
        }
    }

    pub(super) fn widened_block(
        &self,
        in_flight: &Arc<InFlight>,
        context: &BlockRead<'_>,
        race: NonZeroU8,
    ) -> FetchBlockPlan {
        let key = context.block();
        if self.blocks.get(key).is_some() || in_flight.get(key).is_some() {
            return FetchBlockPlan::dropped();
        }
        let admit = self.placement.on_remote_read(context);
        if admit == Admit::Bypass {
            return FetchBlockPlan::dropped();
        }
        match in_flight.claim(key, admit) {
            Err(_) => FetchBlockPlan::dropped(),
            Ok(mut claim) => match self.blocks.get(key) {
                Some(cached) => {
                    claim.ended(Some(cached));
                    FetchBlockPlan::dropped()
                }
                None => {
                    claim.fetched_by(race);
                    FetchBlockPlan::new(BlockFate::Widened(admit), Some(claim))
                }
            },
        }
    }

    /// Retries while the index changes: an entry may name a chunk eviction closed or reused.
    pub(super) fn hold(&self, key: BlockKey, mut location: Option<Location>) -> HeldBlock<'_> {
        loop {
            let held = match location {
                Some(Location::Memory(chunk)) => {
                    self.memory.read(chunk, key).map(HeldBlock::Memory)
                }
                Some(Location::Disk(chunk)) => self
                    .disk()
                    .files
                    .read_chunk_handle(chunk, key)
                    .map(HeldBlock::Disk),
                None => return HeldBlock::Remote,
            };
            if let Some(held) = held {
                return held;
            }
            let again = self.blocks.get(key);
            if again == location {
                return HeldBlock::Remote;
            }
            location = again;
        }
    }

    fn hold_memory(
        &self,
        key: BlockKey,
        mut location: Option<Location>,
    ) -> Option<MemoryChunkReader<'_>> {
        loop {
            let Some(Location::Memory(chunk)) = location else {
                return None;
            };
            if let Some(reader) = self.memory.read(chunk, key) {
                return Some(reader);
            }
            let again = self.blocks.get(key);
            if again == location {
                return None;
            }
            location = again;
        }
    }
}

pub(super) enum HeldBlock<'cache> {
    Memory(MemoryChunkReader<'cache>),
    Disk(DiskChunkReader<'cache>),
    Remote,
}

pub(super) enum Located<'c> {
    Memory(MemoryChunkReader<'c>),
    Disk(DiskChunkReader<'c>),
    /// Fetched and bound for disk, its write not yet done.
    Landed(Bytes),
    InFlight(Arc<BlockFetch>),
    Remote {
        admit: Admit,
        claim: Option<FetchClaim>,
    },
    /// Cold miss fetched exact-range without claiming an in-flight block slot or caching.
    Bypass,
}

impl Located<'_> {
    fn in_flight(fetch: Arc<BlockFetch>) -> Self {
        match fetch.landed() {
            Some(bytes) => Self::Landed(bytes),
            None => Self::InFlight(fetch),
        }
    }
}
