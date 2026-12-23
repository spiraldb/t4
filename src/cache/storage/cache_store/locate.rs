use std::num::NonZeroU8;
use std::ops::Range;

use bytes::Bytes;

use crate::cache::policy::{Admit, BlockRead, ReadIntent};
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::disk::DiskChunkReader;
use crate::cache::storage::in_flight::{BlockFetch, FetchClaim};
use crate::cache::storage::index::{FileVersion, Location, PathTable, PlannedBlock};
use crate::cache::storage::memory::MemoryChunkReader;
use crate::cache::{BLOCK_SIZE_U64, BlockKey};
use crate::io::sync::Arc;

use super::partial_read::{BlockFate, FetchBlockPlan};
use super::{CacheableFile, ObjectCache};

impl ObjectCache {
    /// Fast path for a read already resident in a single memory chunk (or empty):
    /// skips round planning, future boxing, and output allocation/copying.
    #[inline]
    pub(in crate::cache) fn try_read_resident_block(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        range: Range<u64>,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        let e_tag = PathTable::cacheable(path, Some(e_tag), size).ok()?;
        let version = self.tiers.paths.find(path, e_tag, size)?;
        let end = range.end.min(version.size());
        let start = range.start.min(end);
        if start == end {
            return Some(Bytes::new());
        }
        let block_index = start / BLOCK_SIZE_U64;
        if (end - 1) / BLOCK_SIZE_U64 != block_index {
            return None;
        }
        self.try_read_single_memory_block(version, path, range, start..end, block_index, intent)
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
    ) -> Option<Bytes> {
        let e_tag = PathTable::cacheable(path, Some(e_tag), size).ok()?;
        let version = self.tiers.paths.find(path, e_tag, size)?;
        let end = range.end.min(version.size());
        let start = range.start.min(end);
        if start == end {
            return Some(Bytes::new());
        }
        let block_index = start / BLOCK_SIZE_U64;
        if (end - 1) / BLOCK_SIZE_U64 == block_index {
            return self.try_read_single_memory_block(
                version,
                path,
                range,
                start..end,
                block_index,
                None,
            );
        }
        self.try_read_multi_memory_blocks(version, path, range)
    }

    #[cold]
    fn try_read_multi_memory_blocks(
        &self,
        version: FileVersion,
        path: &[u8],
        range: Range<u64>,
    ) -> Option<Bytes> {
        let plan = self.tiers.blocks.plan_read(version, range.clone());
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
            let context =
                BlockRead::new(block.key(), version.size(), range.clone(), path, None, true);
            self.tiers.placement.on_memory_hit(reader.chunk(), &context);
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
        let reader = self.hold_memory(key, self.tiers.blocks.get(key))?;
        let context = BlockRead::new(key, version.size(), range, path, intent, true);
        self.tiers.placement.on_memory_hit(reader.chunk(), &context);
        let block_start = u64::from(block_index) * BLOCK_SIZE_U64;
        let offset = (clamped.start - block_start) as usize;
        let len = (clamped.end - clamped.start) as usize;
        let slice = offset..offset + len;
        match reader.try_into_bytes(&self.tiers.memory, slice.clone()) {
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
        let start = clamped.start;
        let mut output = ReadOutput::new(clamped).ok()?;
        output.copy_in(start, &reader.bytes()[slice]);
        output.into_bytes()
    }

    pub(super) fn locate(&self, block: &PlannedBlock, context: &BlockRead<'_>) -> Located<'_> {
        let key = block.key();
        let mut location = block.location();
        loop {
            match self.hold(key, location) {
                HeldBlock::Memory(reader) => return Located::Memory(reader),
                HeldBlock::Disk(reader) => return Located::Disk(reader),
                HeldBlock::Remote => {}
            }
            if let Some(fetch) = self.in_flight.get(key) {
                return Located::in_flight(fetch);
            }
            let admit = self.tiers.placement.on_remote_read(context);
            if admit == Admit::Bypass {
                match self.tiers.blocks.get(key) {
                    Some(cached) if Some(cached) != location => {
                        location = Some(cached);
                        continue;
                    }
                    _ => return Located::Bypass,
                }
            }
            let claim = match self.in_flight.claim(key, admit) {
                Ok(claim) => claim,
                Err(fetch) => return Located::in_flight(fetch),
            };
            // A fetch may have cached the block since `hold` found it remote;
            // the stale entry `hold` gave up on doesn't count.
            match self.tiers.blocks.get(key) {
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
        file: &CacheableFile<'_>,
        range: &Range<u64>,
        intent: Option<ReadIntent>,
        index: u32,
        race: NonZeroU8,
    ) -> FetchBlockPlan {
        let key = BlockKey::new(file.version.id(), index);
        if self.tiers.blocks.get(key).is_some() || self.in_flight.get(key).is_some() {
            return FetchBlockPlan::dropped();
        }
        let context = BlockRead::new(
            key,
            file.version.size(),
            range.clone(),
            file.path,
            intent,
            false,
        );
        let admit = self.tiers.placement.on_remote_read(&context);
        if admit == Admit::Bypass {
            return FetchBlockPlan::dropped();
        }
        match self.in_flight.claim(key, admit) {
            Err(_) => FetchBlockPlan::dropped(),
            Ok(mut claim) => match self.tiers.blocks.get(key) {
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
                    self.tiers.memory.read(chunk, key).map(HeldBlock::Memory)
                }
                Some(Location::Disk(chunk)) => self
                    .tiers
                    .disk()
                    .files
                    .chunks()
                    .read(chunk, key)
                    .map(HeldBlock::Disk),
                None => return HeldBlock::Remote,
            };
            if let Some(held) = held {
                return held;
            }
            let again = self.tiers.blocks.get(key);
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
            if let Some(reader) = self.tiers.memory.read(chunk, key) {
                return Some(reader);
            }
            let again = self.tiers.blocks.get(key);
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
