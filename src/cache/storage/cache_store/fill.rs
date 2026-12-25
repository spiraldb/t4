use std::num::{NonZeroU8, NonZeroU32};
use std::ops::Range;
use std::time::Duration;

use bytes::{Buf, Bytes};

use crate::cache::policy::{Admit, Tier};
use crate::cache::read_output::{OutputFill, ReadOutput};
use crate::cache::storage::in_flight::FetchClaim;
use crate::cache::storage::index::{FileVersion, Location};
use crate::cache::storage::memory::LentMemoryChunk;
use crate::cache::{BLOCK_SIZE_U64, BlockKey, FileVersionId};
use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::io::sync::Arc;

use super::disk_writer::LandedBlock;
use super::partial_read::{BlockFate, FetchBlockPlan, PartialRead, PlannedFetch};
use super::{ObjectCache, ProvisionalRead};

impl ObjectCache {
    pub(in crate::cache) fn receive(
        &self,
        read: &mut PartialRead,
        fetch: Range<u64>,
    ) -> Result<FetchedBlocks<'_>> {
        let at = read
            .fetches
            .iter()
            .position(|planned| planned.bytes == fetch)
            .expect("a fetch is one the read planned, taken once");
        let PlannedFetch {
            race,
            late,
            first,
            blocks: planned,
            ..
        } = read.fetches.remove(at);
        let blocks = if planned.len() == 1 {
            let FetchBlockPlan { fate, claim } =
                planned.into_iter().next().expect("single planned block");
            let (landing, output) = Self::plan_landing(read, first, fate)?;
            FetchedBlockSlots::Single([FetchedBlock {
                landing,
                output,
                claim,
            }])
        } else {
            let mut blocks = Vec::with_capacity(planned.len());
            for (index, FetchBlockPlan { fate, claim }) in (first..).zip(planned) {
                let (landing, output) = Self::plan_landing(read, index, fate)?;
                blocks.push(FetchedBlock {
                    landing,
                    output,
                    claim,
                });
            }
            FetchedBlockSlots::Many(blocks)
        };
        Ok(FetchedBlocks {
            cache: self,
            lease: self.tiers.paths.activate(read.version),
            provisional: read.provisional.clone(),
            range: fetch,
            race,
            late,
            received: 0,
            first,
            blocks,
        })
    }

    fn plan_landing(
        read: &mut PartialRead,
        index: u32,
        fate: BlockFate,
    ) -> Result<(Landing<'static>, Option<FetchedOutput>)> {
        let (landing, output) = match fate {
            BlockFate::Asked(admit) => (
                Landing::Due(admit),
                read.lend_for_block(read.version.block_range(index))?,
            ),
            BlockFate::Widened(admit) => (Landing::Due(admit), None),
            BlockFate::Bypass => (
                Landing::Nowhere,
                read.lend_for_block(read.version.block_range(index))?,
            ),
            BlockFate::Dropped => (Landing::Nowhere, None),
        };
        Ok((landing, output))
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::cache) async fn take_fetched(
        &self,
        read: &mut PartialRead,
        fetch: Range<u64>,
        fetched: &[u8],
    ) -> Result<()> {
        let mut blocks = self.receive(read, fetch)?;
        blocks.land(fetched).await?;
        blocks.finish().await
    }

    /// A block bound for disk lands in pages of its own, outside the memory tier: every fetch
    /// in flight lands its blocks however small the tier. A memory-admitted block whose tier is
    /// still full after eviction falls back to disk when the placement policy allows spillover
    /// and disk can take a block; whenever neither tier can cache a non-`Bypass` block, its bytes
    /// are passed directly to all concurrent `InFlight` waiters via `Landing::Passing`.
    fn landing(&self, key: BlockKey, admit: Admit, len: usize) -> Landing<'_> {
        if self.tiers.blocks.get(key).is_some() {
            return Landing::Nowhere;
        }
        let admit = match admit {
            Admit::Disk if self.tiers.disk.is_none() => Admit::Discard,
            other => other,
        };
        match admit {
            Admit::Memory => {
                let actual_len = u32::try_from(len)
                    .ok()
                    .and_then(NonZeroU32::new)
                    .expect("a block is a chunk's bytes or fewer, one or more");
                match self.tiers.allocate_memory() {
                    Some(writer) => {
                        let (chunk, lent) = writer.lend_for_read(&self.tiers.memory, actual_len);
                        Landing::Memory { chunk, lent }
                    }
                    None if self.tiers.placement.spill_to_disk_when_memory_full() => {
                        self.disk_landing_or_passing(len)
                    }
                    None => Landing::Passing(Passing::new(len)),
                }
            }
            Admit::Disk => self.disk_landing_or_passing(len),
            Admit::Discard => Landing::Passing(Passing::new(len)),
            Admit::Bypass => Landing::Nowhere,
        }
    }

    fn disk_landing_or_passing(&self, len: usize) -> Landing<'_> {
        if self.tiers.takes_disk_block()
            && let Ok(pages) = ReadOutput::new_zeroed_padding(0..len as u64)
        {
            return Landing::Disk(pages);
        }
        Landing::Passing(Passing::new(len))
    }

    /// Ends its fetch once written; reads find it meanwhile, and the queue's room paces the
    /// fetch.
    async fn write_landed(
        &self,
        key: BlockKey,
        pages: ReadOutput,
        claim: Option<FetchClaim>,
        version: FileVersion,
    ) {
        let Some(landed) = LandedBlock::new(key, pages, claim) else {
            return;
        };
        let landed = landed.with_lease(self.tiers.paths.activate(version));
        if let Err(landed) = self.tiers.disk().pending.enqueue_landed(landed).await {
            self.tiers.leave_uncached(landed);
        }
    }

    fn cache_landed(
        &self,
        key: BlockKey,
        landing: Landing<'_>,
        provisional: Option<&ProvisionalRead>,
    ) {
        match landing {
            Landing::Memory { chunk, lent } => {
                // Published before the index names it: a read that finds the entry finds it open.
                let reader = lent.publish(chunk, key);
                let location = Location::Memory(reader.chunk());
                if self.tiers.blocks.insert_if_absent(key, location) {
                    // If retirement ran before insertion, its scan missed this block.
                    // A later retirement sees the index entry and removes it itself.
                    if provisional.is_some_and(|lease| {
                        self.tiers
                            .paths
                            .find(&lease.path, &lease.e_tag, lease.version.size())
                            != Some(lease.version)
                    }) {
                        self.tiers.evict_memory_reader(reader);
                    } else if self.tiers.confirm_chunk_published(key, location) {
                        self.tiers
                            .placement
                            .on_admit(Tier::Memory, reader.chunk(), key);
                    }
                } else {
                    // Another fetch cached it first; the chunk goes back when `reader` drops.
                    reader.unpublish();
                }
            }
            Landing::Due(_) | Landing::Disk(_) | Landing::Passing(_) | Landing::Nowhere => {}
        }
    }
}

pub(in crate::cache) struct FetchedBlocks<'c> {
    cache: &'c ObjectCache,
    lease: super::ActiveVersion,
    provisional: Option<Arc<ProvisionalRead>>,
    /// Whole blocks from a block's start, or exact requested bytes for a bypass fetch.
    range: Range<u64>,
    race: NonZeroU8,
    late: Option<Duration>,
    received: u64,
    first: u32,
    blocks: FetchedBlockSlots<'c>,
}

enum FetchedBlockSlots<'c> {
    Single([FetchedBlock<'c>; 1]),
    Many(Vec<FetchedBlock<'c>>),
}

impl<'c> std::ops::Index<usize> for FetchedBlockSlots<'c> {
    type Output = FetchedBlock<'c>;

    #[inline]
    fn index(&self, index: usize) -> &Self::Output {
        match self {
            Self::Single(one) => &one[index],
            Self::Many(many) => &many[index],
        }
    }
}

impl std::ops::IndexMut<usize> for FetchedBlockSlots<'_> {
    #[inline]
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        match self {
            Self::Single(one) => &mut one[index],
            Self::Many(many) => &mut many[index],
        }
    }
}

struct FetchedBlock<'c> {
    landing: Landing<'c>,
    output: Option<FetchedOutput>,
    claim: Option<FetchClaim>,
}

impl FetchedBlocks<'_> {
    pub(in crate::cache) fn range(&self) -> Range<u64> {
        self.range.clone()
    }

    pub(in crate::cache) fn file(&self) -> FileVersionId {
        self.lease.version().id()
    }

    pub(in crate::cache) fn race(&self) -> NonZeroU8 {
        self.race
    }

    pub(in crate::cache) fn late_race(&self) -> Option<Duration> {
        self.late
    }

    pub(in crate::cache) fn remaining_bytes(&self) -> u64 {
        (self.range.end - self.range.start).saturating_sub(self.received)
    }

    pub(in crate::cache) async fn land(&mut self, mut piece: impl Buf) -> Result<()> {
        if piece.remaining() as u64 > self.remaining_bytes() {
            return Err(Self::wrong_length(&self.range, "more"));
        }
        while piece.has_remaining() {
            let at = self.range.start + self.received;
            let block_number = at / BLOCK_SIZE_U64;
            let index = PartialRead::offset(block_number - u64::from(self.first));
            let within = PartialRead::offset(at % BLOCK_SIZE_U64);
            if within == 0 {
                self.decide_landing(index);
            }
            let block_end = ((block_number + 1) * BLOCK_SIZE_U64).min(self.range.end);
            let taken = piece.chunk().len().min(PartialRead::offset(block_end - at));
            let block = &mut self.blocks[index];
            if let Some(output) = &mut block.output {
                output.copy_in(at, &piece.chunk()[..taken]);
            }
            block.landing.take(within, &mut piece, taken);
            self.received += taken as u64;
            if at + taken as u64 == block_end {
                self.settle(index).await;
            }
        }
        Ok(())
    }

    /// Every block is cached as its last byte lands; a fetch that brought fewer bytes than it
    /// holds leaves its unfinished blocks uncached.
    pub(in crate::cache) async fn finish(self) -> Result<()> {
        if self.remaining_bytes() != 0 {
            return Err(Self::wrong_length(&self.range, "fewer"));
        }
        Ok(())
    }

    /// Caches a block whose bytes are all in, so that it may go to disk while the fetch goes on.
    async fn settle(&mut self, index: usize) {
        // Commit any provisional PathTable entry right before publishing the first settled block
        // (after piece-length validation and full block receipt).
        if let Some(provisional) = self.provisional.as_ref() {
            provisional.commit();
        }
        let key = self.key(index);
        let block = &mut self.blocks[index];
        // Released before caching: the read may take its bytes already.
        if let Some(output) = block.output.take() {
            output.finish();
        }
        let claim = block.claim.take();
        match std::mem::replace(&mut block.landing, Landing::Nowhere) {
            Landing::Passing(passing) => {
                if let Some(claim) = claim {
                    claim.passed(passing.into_pieces());
                }
            }
            Landing::Disk(pages) => {
                self.cache
                    .write_landed(key, pages, claim, self.lease.version())
                    .await
            }
            landing => {
                self.cache
                    .cache_landed(key, landing, self.provisional.as_deref());
                // Ends with wherever a tier holds the block, even if another fetch put it there.
                if let Some(claim) = claim {
                    claim.ended(self.cache.tiers.blocks.get(key));
                }
            }
        }
    }

    fn decide_landing(&mut self, index: usize) {
        if let Landing::Due(admit) = self.blocks[index].landing {
            let key = self.key(index);
            let landing = self.cache.landing(key, admit, self.block_len(index));
            self.blocks[index].landing = landing;
        }
    }

    fn key(&self, index: usize) -> BlockKey {
        let number = self.first + u32::try_from(index).expect("a fetch's blocks fit a u32");
        BlockKey::new(self.file(), number)
    }

    fn block_len(&self, index: usize) -> usize {
        let start = index as u64 * BLOCK_SIZE_U64;
        PartialRead::offset((self.range.end - self.range.start - start).min(BLOCK_SIZE_U64))
    }

    fn wrong_length(range: &Range<u64>, more_or_fewer: &str) -> Error {
        Error::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("the fetch of {range:?} brought {more_or_fewer} bytes than it holds"),
        ))
    }
}

impl<'c> FetchedBlocks<'c> {
    pub(super) fn for_single_write(
        cache: &'c ObjectCache,
        version: FileVersion,
        admit: Admit,
        claim: FetchClaim,
    ) -> Self {
        Self {
            cache,
            lease: cache.tiers.paths.activate(version),
            provisional: None,
            range: 0..version.size(),
            race: NonZeroU8::MIN,
            late: None,
            received: 0,
            first: 0,
            blocks: FetchedBlockSlots::Single([FetchedBlock {
                landing: Landing::Due(admit),
                output: None,
                claim: Some(claim),
            }]),
        }
    }

    pub(super) fn for_write(
        cache: &'c ObjectCache,
        version: FileVersion,
        first: u32,
        range: Range<u64>,
        blocks: Vec<Option<(Admit, FetchClaim)>>,
    ) -> Self {
        let blocks = blocks
            .into_iter()
            .map(|scheduled| match scheduled {
                Some((admit, claim)) => FetchedBlock {
                    landing: Landing::Due(admit),
                    output: None,
                    claim: Some(claim),
                },
                None => FetchedBlock {
                    landing: Landing::Nowhere,
                    output: None,
                    claim: None,
                },
            })
            .collect();
        Self {
            cache,
            lease: cache.tiers.paths.activate(version),
            provisional: None,
            range,
            race: NonZeroU8::MIN,
            late: None,
            received: 0,
            first,
            blocks: FetchedBlockSlots::Many(blocks),
        }
    }
}

pub(super) struct FetchedOutput {
    pages: AlignedBuf,
    fill: OutputFill,
    start: u64,
}

impl FetchedOutput {
    pub(super) fn new(pages: AlignedBuf, fill: OutputFill, start: u64) -> Self {
        Self { pages, fill, start }
    }

    pub(super) fn fill_from(mut self, block: Range<u64>, pieces: &[Bytes]) {
        let mut at = block.start;
        for piece in pieces {
            self.copy_in(at, piece);
            at += piece.len() as u64;
        }
        assert_eq!(at, block.end, "the pieces cover the whole block");
        self.finish();
    }

    fn copy_in(&mut self, at: u64, bytes: &[u8]) {
        let end = self.start + self.pages.len() as u64;
        let overlap = at.max(self.start)..(at + bytes.len() as u64).min(end);
        if overlap.is_empty() {
            return;
        }
        let from = PartialRead::offset(overlap.start - at);
        let len = PartialRead::offset(overlap.end - overlap.start);
        self.fill
            .copy_in(&mut self.pages, overlap.start, &bytes[from..from + len]);
    }

    fn finish(self) {
        self.fill.finish();
    }
}

enum Landing<'c> {
    Due(Admit),
    Memory {
        chunk: AlignedBuf,
        lent: LentMemoryChunk<'c>,
    },
    Disk(ReadOutput),
    /// Waiters can request bytes outside the first read's output.
    Passing(Passing),
    Nowhere,
}

impl Landing<'_> {
    fn take(&mut self, at: usize, piece: &mut impl Buf, len: usize) {
        match self {
            Self::Memory { chunk, .. } => chunk.copy_in(at, &piece.chunk()[..len]),
            Self::Disk(pages) => pages.copy_in(at as u64, &piece.chunk()[..len]),
            Self::Passing(passing) => {
                passing.take(piece, len);
                return;
            }
            Self::Due(_) | Self::Nowhere => {}
        }
        piece.advance(len);
    }
}

/// A discarded block's bytes, kept only until the block settles and waiters copy them.
/// Holds zero-copy `Bytes` slices while piece count stays bounded, and coalesces once
/// into a contiguous buffer if a stream fragments into too many tiny chunks.
enum Passing {
    Pieces {
        pieces: Vec<Bytes>,
        block_len: usize,
    },
    Coalesced(Vec<u8>),
}

impl Passing {
    const MAX_PIECES: usize = 256;

    fn new(block_len: usize) -> Self {
        Self::Pieces {
            pieces: Vec::new(),
            block_len,
        }
    }

    fn take(&mut self, piece: &mut impl Buf, len: usize) {
        match self {
            Self::Pieces { pieces, .. } if pieces.len() < Self::MAX_PIECES => {
                // Bytes splits without copying. A borrowed shared-memory span must be
                // copied because the client can reuse it before a waiter reads it.
                pieces.push(piece.copy_to_bytes(len));
            }
            Self::Pieces { pieces, block_len } => {
                let mut bytes = Vec::with_capacity(*block_len);
                for existing in pieces.drain(..) {
                    bytes.extend_from_slice(&existing);
                }
                bytes.extend_from_slice(&piece.chunk()[..len]);
                piece.advance(len);
                *self = Self::Coalesced(bytes);
            }
            Self::Coalesced(bytes) => {
                bytes.extend_from_slice(&piece.chunk()[..len]);
                piece.advance(len);
            }
        }
    }

    fn into_pieces(self) -> Vec<Bytes> {
        match self {
            Self::Pieces { pieces, .. } => pieces,
            Self::Coalesced(bytes) => vec![Bytes::from(bytes)],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passing_retains_up_to_limit_and_coalesces_beyond_it() {
        let mut at_limit = Passing::new(Passing::MAX_PIECES);
        for i in 0..Passing::MAX_PIECES {
            let mut slice = Bytes::from(vec![i as u8]);
            at_limit.take(&mut slice, 1);
        }
        let retained = at_limit.into_pieces();
        assert_eq!(retained.len(), Passing::MAX_PIECES);

        let over_count = Passing::MAX_PIECES + 1;
        let mut over_limit = Passing::new(over_count);
        for i in 0..over_count {
            let mut slice = Bytes::from(vec![(i % 251) as u8]);
            over_limit.take(&mut slice, 1);
        }
        let coalesced = over_limit.into_pieces();
        assert_eq!(coalesced.len(), 1);
        let expected: Vec<u8> = (0..over_count).map(|i| (i % 251) as u8).collect();
        assert_eq!(coalesced[0].as_ref(), expected.as_slice());
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn concurrent_eviction_during_cache_landed_leaves_no_stale_index_entry() {
        use crate::cache::ChunkId;
        use crate::cache::policy::{
            BlockRead, DiskHit, FetchRuns, MemoryVictim, PlacementPolicy, VictimAction,
        };
        use crate::io::sync::{Arc, thread};

        struct AlwaysPickChunkZero;

        impl PlacementPolicy for AlwaysPickChunkZero {
            fn on_memory_hit(&self, _: ChunkId, _: &BlockRead<'_>) {}
            fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
                DiskHit::Stay
            }
            fn on_remote_read(&self, _: &BlockRead<'_>) -> Admit {
                Admit::Memory
            }
            fn on_admit(&self, _: Tier, _: ChunkId, _: BlockKey) {}
            fn pick_memory_victims(&self, _: usize) -> Vec<MemoryVictim> {
                vec![MemoryVictim::new(ChunkId::new(0), VictimAction::Drop)]
            }
            fn pick_disk_victims(&self, _: usize) -> Vec<ChunkId> {
                Vec::new()
            }
        }

        const SIZE: u64 = 64;
        crate::io::test_schedule::TestSchedule::iterations(128, move || {
            let cache = Arc::new(
                ObjectCache::new(NonZeroU32::MIN, None, Arc::new(AlwaysPickChunkZero)).unwrap(),
            );
            let a = cache.resolve(b"evict-race-a", Some("v1"), SIZE).unwrap();
            let b = cache.resolve(b"evict-race-b", Some("v1"), SIZE).unwrap();
            let data_a = vec![0x11u8; SIZE as usize];
            let data_b = vec![0x22u8; SIZE as usize];

            let fill_once = |cache: &ObjectCache,
                             file: &super::super::CacheableFile<'_>,
                             bytes: &[u8]|
             -> (Vec<u8>, usize) {
                let mut read = shuttle::future::block_on(cache.read(
                    file,
                    0..SIZE,
                    None,
                    &FetchRuns::default(),
                ))
                .unwrap();
                let fetches = read.fetches().to_vec();
                for fetch in &fetches {
                    let slice = &bytes[fetch.start as usize..fetch.end as usize];
                    shuttle::future::block_on(cache.take_fetched(&mut read, fetch.clone(), slice))
                        .unwrap();
                }
                (read.into_bytes().unwrap().to_vec(), fetches.len())
            };

            let (c1, d1) = (Arc::clone(&cache), data_a.clone());
            let t1 = thread::spawn(move || fill_once(&c1, &a, &d1));
            let (c2, d2) = (Arc::clone(&cache), data_b.clone());
            let t2 = thread::spawn(move || fill_once(&c2, &b, &d2));
            assert_eq!(t1.join().unwrap().0, data_a);
            assert_eq!(t2.join().unwrap().0, data_b);
            cache.check_at_rest().unwrap();

            // Subsequent reads of `a` must admit cleanly instead of permanently missing behind a
            // stale closed `ChunkId(0)` index entry.
            let (out1, _) = fill_once(&cache, &a, &data_a);
            assert_eq!(out1, data_a);
            let (out2, fetches2) = fill_once(&cache, &a, &data_a);
            assert_eq!(out2, data_a);
            assert_eq!(fetches2, 0, "second read of `a` must hit in memory");
            cache.check_at_rest().unwrap();
        });
    }
}
