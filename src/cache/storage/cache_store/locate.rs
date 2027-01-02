use std::num::NonZeroU8;
use std::ops::Range;

use bytes::Bytes;

use super::ObjectCache;
use super::PartialRead;
use super::ReadSpans;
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
    pub(in crate::cache) fn with_zero_copy_min_bytes(mut self, min_bytes: usize) -> Self {
        self.zero_copy_min_bytes = min_bytes;
        self.tiers.memory.set_zero_copy_min_bytes(min_bytes);
        self
    }

    /// Serves resident blocks without a read round or a boxed future.
    /// Single-block hits can use zero-copy output if the size threshold and pin budget permit it.
    /// Multi-block hits use a page-aligned `ReadOutput`.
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
        let clamped = version.clamp_range(range);
        if clamped.is_empty() {
            return Some(Bytes::new());
        }
        let first = clamped.start / BLOCK_SIZE_U64;
        if (clamped.end - 1) / BLOCK_SIZE_U64 == first {
            return self
                .tiers
                .try_read_single_memory_block(version, path, clamped, first, intent);
        }
        // Avoid a large plan when the first block already misses.
        let key = BlockKey::new(version.id(), u32::try_from(first).ok()?);
        if !matches!(self.tiers.blocks.get(key), Some(Location::Memory(_))) {
            return None;
        }
        self.try_read_pinned(version, path, ReadSpans::Single(clamped), intent)?
            .into_bytes()
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(in crate::cache) fn try_read_resident_ranges(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        ranges: &[Range<u64>],
        intent: Option<ReadIntent>,
        hint: Option<&VersionHint>,
    ) -> Option<Vec<Bytes>> {
        if let [range] = ranges {
            return self
                .try_read_resident_block(path, e_tag, size, range.clone(), intent, hint)
                .map(|bytes| vec![bytes]);
        }
        let e_tag = PathTable::cacheable(path, Some(e_tag), size).ok()?;
        let version = self.tiers.paths.find_with_hint(path, e_tag, size, hint)?;
        self.try_read_pinned(version, path, ReadSpans::new(size, ranges), intent)?
            .into_ranges()
    }

    #[cold]
    fn try_read_pinned(
        &self,
        version: FileVersion,
        path: &[u8],
        ranges: ReadSpans,
        intent: Option<ReadIntent>,
    ) -> Option<PartialRead> {
        let size = version.size();
        let summary = ranges.summary();
        let (mut read, blocks) = self.plan_ranges(version, ranges);
        if !blocks
            .iter()
            .all(|block| matches!(block.location(), Some(Location::Memory(_))))
        {
            return None;
        }
        // Pin the complete batch before the first callback. Eviction can invalidate a scan.
        let mut readers = Vec::with_capacity(blocks.len());
        for block in &blocks {
            readers.push(self.tiers.hold_memory(block.key(), block.location())?);
        }
        for (block, reader) in blocks.iter().zip(readers) {
            let context = BlockRead::new(block.key(), size, summary.clone(), path, intent, true);
            self.tiers.placement.on_memory_hit(reader.chunk(), &context);
            read.place_memory_hit(block, reader).ok()?;
        }
        Some(read)
    }

    /// Synchronously serves `range` if every block it touches is resident in memory.
    /// This starts no disk or network I/O and changes neither the path table nor the log.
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
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The slice lies within one cache block."
    )]
    fn try_read_single_memory_block(
        &self,
        version: FileVersion,
        path: &[u8],
        clamped: Range<u64>,
        block_index: u64,
        intent: Option<ReadIntent>,
    ) -> Option<Bytes> {
        let block_index = u32::try_from(block_index).ok()?;
        let key = BlockKey::new(version.id(), block_index);
        let reader = self.hold_memory(key, self.blocks.get(key))?;
        let context = BlockRead::new(key, version.size(), clamped.clone(), path, intent, true);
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
