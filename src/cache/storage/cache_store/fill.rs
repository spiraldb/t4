use std::num::NonZeroU8;
use std::num::NonZeroU32;
use std::ops::Range;
use std::time::Duration;

use bytes::Buf;
use bytes::Bytes;

use super::ObjectCache;
use super::ProvisionalRead;
use super::Tiers;
use super::disk_writer::LandedBlock;
use super::partial_read::BlockFate;
use super::partial_read::FetchedOutput;
use super::partial_read::PartialRead;
use super::partial_read::PreparedFetch;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::BlockKey;
use crate::cache::FileVersionId;
use crate::cache::policy::Admit;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::in_flight::FetchClaim;
use crate::cache::storage::index::FileVersion;
use crate::cache::storage::memory::FillingMemoryChunk;
use crate::cache::storage::memory::MemoryChunkReader;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::sync::Arc;

impl ObjectCache {
    #[cfg(all(test, any(unix, feature = "shuttle")))]
    pub(super) fn receive(
        &self,
        read: &mut PartialRead,
        fetch: Range<u64>,
    ) -> Result<FetchedBlocks<'_>> {
        Ok(FetchedBlocks::for_read(
            &self.tiers,
            read.prepare_fetch(fetch)?,
        ))
    }

    pub(in crate::cache) fn prepare_fetches(
        &self,
        read: &mut PartialRead,
    ) -> Result<Vec<FetchedBlocks<'_>>> {
        FetchedBlocks::prepare_fetches(&self.tiers, read)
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
}

impl Tiers {
    /// A block bound for disk lands in pages of its own, outside the memory tier: every fetch
    /// in flight lands its blocks however small the tier. A memory-admitted block whose tier is
    /// still full after eviction falls back to disk when the placement policy allows spillover
    /// and disk can take a block; whenever neither tier can cache a non-`Bypass` block, its bytes
    /// are passed directly to all concurrent `InFlight` waiters via `Landing::Passing`.
    #[expect(clippy::expect_used, reason = "A nonempty block fits one chunk.")]
    fn landing(&self, key: BlockKey, admit: Admit, len: usize) -> Landing<'_> {
        if self.blocks.get(key).is_some() {
            // A racing fill can lose its chunk before this fetch ends.
            return Landing::Passing(Passing::new(len));
        }
        let admit = match admit {
            Admit::Disk if self.disk.is_none() => Admit::Discard,
            other => other,
        };
        match admit {
            Admit::Memory => {
                let actual_len = u32::try_from(len)
                    .ok()
                    .and_then(NonZeroU32::new)
                    .expect("a block is a chunk's bytes or fewer, one or more");
                match self.allocate_memory() {
                    Some(writer) => Landing::Memory(writer.prepare_fill(actual_len)),
                    None if self.placement.spill_to_disk_when_memory_full() => {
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

    pub(super) fn settle_memory_claim(
        &self,
        key: BlockKey,
        reader: &MemoryChunkReader<'_>,
        block_len: usize,
        mut claim: FetchClaim,
    ) {
        if !claim.finish_if_unshared() {
            match self.published_location(key, Some(reader)) {
                Some(location) => claim.ended(Some(location)),
                None => claim.pass_if_shared(&reader.bytes()[..block_len]),
            }
        }
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The fixed page and block sizes fit the destination type."
    )]
    fn disk_landing_or_passing(&self, len: usize) -> Landing<'_> {
        let write_len = (len as u64).next_multiple_of(crate::PAGE_SIZE_U64) as u32;
        if self.takes_disk_block(write_len)
            && let Ok(pages) = ReadOutput::new_zeroed_padding(0..len as u64)
        {
            return Landing::Disk(pages);
        }
        Landing::Passing(Passing::new(len))
    }

    /// Ends its fetch once written; reads find it meanwhile, and the queue's room paces the
    /// fetch.
    async fn write_landed(&self, key: BlockKey, pages: ReadOutput, claim: Option<FetchClaim>) {
        let Some(landed) = LandedBlock::new(key, pages, claim) else {
            return;
        };
        self.enqueue_landed(landed).await;
    }
}

pub(in crate::cache) struct FetchedBlocks<'c> {
    tiers: &'c Tiers,
    version: FileVersion,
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
        self.version.id()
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

    pub(in crate::cache) fn abort_oversized(&self, merged: bool) {
        let first_end = (u64::from(self.first) + 1) * BLOCK_SIZE_U64;
        if merged || (first_end < self.range.end && self.range.start + self.received >= first_end) {
            let path = self.provisional.as_ref().map(|lease| lease.path());
            self.tiers.retire_oversized_fetch(self.version.id(), path);
        }
    }

    pub(in crate::cache) async fn land(&mut self, mut piece: impl Buf) -> Result<()> {
        if piece.remaining() as u64 > self.remaining_bytes() {
            self.abort_oversized(false);
            return Err(Self::wrong_length(&self.range, "more"));
        }
        while piece.has_remaining() {
            let at = self.range.start + self.received;
            let block_number = at / BLOCK_SIZE_U64;
            let index = Self::offset(block_number - u64::from(self.first));
            let within = Self::offset(at % BLOCK_SIZE_U64);
            if within == 0 {
                self.decide_landing(index);
            }
            let block_end = ((block_number + 1) * BLOCK_SIZE_U64).min(self.range.end);
            let taken = piece.chunk().len().min(Self::offset(block_end - at));
            let block = &mut self.blocks[index];
            if let Some(output) = &mut block.output {
                output.copy_in(at, &piece.chunk()[..taken]);
            }
            block.landing.take(within, &mut piece, taken);
            self.received += taken as u64;
            if at + taken as u64 == block_end && block_end < self.range.end {
                self.settle(index).await;
            }
        }
        Ok(())
    }

    /// A short response preserves complete prefix blocks. Only EOF validates the final block.
    pub(in crate::cache) async fn finish(mut self) -> Result<()> {
        if self.remaining_bytes() != 0 {
            return Err(Self::wrong_length(&self.range, "fewer"));
        }
        if !self.range.is_empty() {
            let last = (self.range.end - 1) / BLOCK_SIZE_U64;
            self.settle(Self::offset(last - u64::from(self.first)))
                .await;
        }
        Ok(())
    }

    /// Caches a block whose bytes are all in, so that it may go to disk while the fetch goes on.
    async fn settle(&mut self, index: usize) {
        let key = self.key(index);
        let block = &mut self.blocks[index];
        let landing = std::mem::replace(&mut block.landing, Landing::Nowhere);
        // A widened GET can start with a dropped block. Keep the lease for the first
        // block that goes to a tier or passes to waiters.
        if matches!(
            landing,
            Landing::Memory(_) | Landing::Disk(_) | Landing::Passing(_)
        ) && let Some(provisional) = self.provisional.take()
        {
            provisional.commit();
        }
        // Released before caching: the read may take its bytes already.
        if let Some(output) = block.output.take() {
            output.finish();
        }
        let claim = block.claim.take();
        match landing {
            Landing::Passing(passing) => {
                if let Some(mut claim) = claim
                    && !claim.finish_if_unshared()
                {
                    claim.passed(passing.into_pieces());
                }
            }
            Landing::Disk(pages) => self.tiers.write_landed(key, pages, claim).await,
            Landing::Memory(chunk) => {
                let reader = chunk.publish(key);
                self.tiers.publish_memory(&reader, None);
                if let Some(claim) = claim {
                    self.tiers
                        .settle_memory_claim(key, &reader, self.block_len(index), claim);
                }
            }
            Landing::Due(_) | Landing::Nowhere => {
                if let Some(mut claim) = claim
                    && !claim.finish_if_unshared()
                {
                    claim.ended(None);
                }
            }
        }
    }

    fn decide_landing(&mut self, index: usize) {
        if let Landing::Due(admit) = self.blocks[index].landing {
            let key = self.key(index);
            let landing = self.tiers.landing(key, admit, self.block_len(index));
            self.blocks[index].landing = landing;
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The block count for one fetch fits u32."
    )]
    fn key(&self, index: usize) -> BlockKey {
        let number = self.first + u32::try_from(index).expect("a fetch's blocks fit a u32");
        BlockKey::new(self.version.id(), number)
    }

    #[expect(clippy::expect_used, reason = "The fetch fits in memory.")]
    fn offset(within_fetch: u64) -> usize {
        usize::try_from(within_fetch).expect("a fetch's bytes fit in memory")
    }

    fn block_len(&self, index: usize) -> usize {
        let start = index as u64 * BLOCK_SIZE_U64;
        Self::offset((self.range.end - self.range.start - start).min(BLOCK_SIZE_U64))
    }

    fn wrong_length(range: &Range<u64>, more_or_fewer: &str) -> Error {
        Error::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("the fetch of {range:?} brought {more_or_fewer} bytes than it holds"),
        ))
    }
}

impl<'c> FetchedBlocks<'c> {
    fn prepare_fetches(tiers: &'c Tiers, read: &mut PartialRead) -> Result<Vec<Self>> {
        Ok(read
            .prepare_fetches()?
            .into_iter()
            .map(|prepared| Self::for_read(tiers, prepared))
            .collect())
    }

    #[expect(clippy::expect_used, reason = "The plan contains exactly one block.")]
    fn for_read(tiers: &'c Tiers, prepared: PreparedFetch) -> Self {
        let single = prepared.blocks.len() == 1;
        let mut blocks = prepared.blocks.into_iter().map(|(fate, output, claim)| {
            let landing = match fate {
                BlockFate::Asked(admit) | BlockFate::Widened(admit) => Landing::Due(admit),
                BlockFate::Bypass | BlockFate::Dropped => Landing::Nowhere,
            };
            FetchedBlock {
                landing,
                output,
                claim,
            }
        });
        let blocks = if single {
            FetchedBlockSlots::Single([blocks.next().expect("single planned block")])
        } else {
            FetchedBlockSlots::Many(blocks.collect())
        };
        Self {
            tiers,
            version: prepared.version,
            provisional: prepared.provisional,
            range: prepared.bytes,
            race: prepared.race,
            late: prepared.late,
            received: 0,
            first: prepared.first,
            blocks,
        }
    }

    pub(super) fn for_single_write(
        tiers: &'c Tiers,
        version: FileVersion,
        admit: Admit,
        claim: FetchClaim,
    ) -> Self {
        Self {
            tiers,
            version,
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
        tiers: &'c Tiers,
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
            tiers,
            version,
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

enum Landing<'c> {
    Due(Admit),
    Memory(FillingMemoryChunk<'c>),
    Disk(ReadOutput),
    /// Waiters can request bytes outside the first read's output.
    Passing(Passing),
    Nowhere,
}

impl Landing<'_> {
    fn take(&mut self, at: usize, piece: &mut impl Buf, len: usize) {
        match self {
            Self::Memory(chunk) => chunk.copy_in(at, &piece.chunk()[..len]),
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
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod tests {
    use super::*;
    #[cfg(feature = "shuttle")]
    use crate::cache::policy::FetchRuns;
    #[cfg(feature = "shuttle")]
    use crate::io::test_schedule::TestSchedule;
    #[cfg(feature = "shuttle")]
    use crate::io::time::Clock;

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

    #[cfg(all(feature = "shuttle", any(unix, feature = "object-store")))]
    #[test]
    fn retired_memory_miss_serves_all_waiters_from_one_fetch() {
        use futures_util::FutureExt;
        use shuttle::future::block_on;

        use super::super::test_policy::TestPolicy;
        use crate::cache::storage::index::PathRetirement;

        TestSchedule::once(|| {
            for forget_all in [false, true] {
                let cache =
                    ObjectCache::new(NonZeroU32::MIN, None, Arc::new(TestPolicy::new())).unwrap();
                let reads = FetchRuns::default();
                let file = cache.resolve(b"cold", Some("v1"), 8).unwrap();
                let mut owner = block_on(cache.read(&file, 2..4, None, &reads)).unwrap();
                let fetches = owner.fetches();
                assert_eq!(fetches, std::slice::from_ref(&(0..8)));
                let mut fetched = cache.receive(&mut owner, 0..8).unwrap();
                block_on(fetched.land(&b"abcd"[..])).unwrap();
                assert!(matches!(fetched.blocks[0].landing, Landing::Memory(_)));

                // Both readers join. For path retirement neither registers a waker.
                let (mut first, first_work) =
                    cache.start_planned_read(&file, 0..2, None, &reads).unwrap();
                let mut waiting = Box::pin(first_work.finish(&mut first, None));
                let (mut late, work) = cache.start_planned_read(&file, 4..8, None, &reads).unwrap();
                if forget_all {
                    assert!(waiting.as_mut().now_or_never().is_none());
                    cache.forget_all_paths();
                } else {
                    cache.forget_path(b"cold", PathRetirement::All);
                }
                block_on(fetched.land(&b"efgh"[..])).unwrap();
                block_on(fetched.finish()).unwrap();
                assert_eq!(owner.into_bytes().unwrap(), &b"cd"[..]);
                assert_eq!(
                    cache.tiers.blocks.get(BlockKey::new(file.version.id(), 0)),
                    None
                );
                assert!(block_on(waiting).unwrap().is_empty());
                assert!(block_on(work.finish(&mut late, None)).unwrap().is_empty());
                assert_eq!(
                    fetches.len() + first.fetches().len() + late.fetches().len(),
                    1
                );
                assert_eq!(first.into_bytes().unwrap(), &b"ab"[..]);
                assert_eq!(late.into_bytes().unwrap(), &b"efgh"[..]);
                cache.check_at_rest().unwrap();
            }
        });
    }

    #[cfg(feature = "shuttle")]
    fn one_chunk_cache(
        on_admit: impl Fn(crate::cache::ChunkId) + Send + Sync + 'static,
    ) -> ObjectCache {
        use crate::cache::ChunkId;
        use crate::cache::policy::BlockRead;
        use crate::cache::policy::DiskHit;
        use crate::cache::policy::MemoryVictim;
        use crate::cache::policy::PlacementPolicy;
        use crate::cache::policy::Tier;
        use crate::cache::policy::VictimAction;

        struct AlwaysPickChunkZero<F>(F);

        impl<F: Fn(ChunkId) + Send + Sync> PlacementPolicy for AlwaysPickChunkZero<F> {
            fn on_memory_hit(&self, _: ChunkId, _: &BlockRead<'_>) {}
            fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
                DiskHit::Stay
            }
            fn on_remote_read(&self, _: &BlockRead<'_>) -> Admit {
                Admit::Memory
            }
            fn on_admit(&self, _: Tier, chunk: ChunkId, _: BlockKey) {
                (self.0)(chunk);
            }
            fn pick_memory_victims(&self, _: usize) -> Vec<MemoryVictim> {
                vec![MemoryVictim::new(ChunkId::new(0), VictimAction::Drop)]
            }
            fn pick_disk_victims(&self, _: usize) -> Vec<ChunkId> {
                Vec::new()
            }
        }

        ObjectCache::new(
            NonZeroU32::MIN,
            None,
            Arc::new(AlwaysPickChunkZero(on_admit)),
        )
        .unwrap()
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn single_block_write_releases_the_claim_and_chunk_on_admission_panic() {
        use std::panic::AssertUnwindSafe;
        use std::panic::catch_unwind;

        use futures_util::FutureExt;

        TestSchedule::once(|| {
            let cache = one_chunk_cache(|_| panic!("policy rejected the block"));
            let pieces = [Bytes::from_static(b"abc")];
            let result = catch_unwind(AssertUnwindSafe(|| {
                let _ = cache
                    .admit_written(b"panic", "v1", 3, &pieces)
                    .now_or_never();
            }));
            assert_eq!(
                result.unwrap_err().downcast_ref::<&str>(),
                Some(&"policy rejected the block")
            );
            assert!(cache.in_flight.is_empty());
            assert_eq!(cache.tiers.memory.free_count(), 1);
            assert!(cache.check_at_rest().unwrap().is_empty());
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn memory_settlement_wakes_waiters_with_the_location_or_evicted_bytes() {
        use shuttle::future::block_on;

        use crate::cache::storage::in_flight::FetchEnd;
        use crate::cache::storage::index::Location;
        use crate::io::sync::thread;

        TestSchedule::check(|| {
            for evict in [false, true] {
                let cache = one_chunk_cache(|_| {});
                let file = cache.resolve(b"key", Some("v"), 3).unwrap();
                let key = BlockKey::new(file.version().id(), 0);
                let claim = cache.in_flight.claim(key, Admit::Memory).unwrap();
                let flights = Arc::clone(&cache.in_flight);
                let fetch = flights.get(key).unwrap();
                let waiter = thread::spawn(move || {
                    block_on(flights.wait_batch(vec![(key, fetch)], None, None, &Clock::default()))
                });
                let mut fill = cache
                    .tiers
                    .allocate_memory()
                    .unwrap()
                    .prepare_fill(NonZeroU32::new(3).unwrap());
                fill.copy_in(0, b"abc");
                let reader = fill.publish(key);
                cache.tiers.publish_memory(&reader, None);
                let expected = if evict {
                    assert!(cache.tiers.evict_from_memory(reader.chunk()));
                    FetchEnd::Passed(Bytes::from_static(b"abc"))
                } else {
                    FetchEnd::Cached(Location::Memory(reader.chunk()))
                };
                cache.tiers.settle_memory_claim(key, &reader, 3, claim);
                assert_eq!(waiter.join().unwrap(), vec![(key, expected)]);
                assert!(cache.in_flight.is_empty());
            }
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn eviction_on_admission_preserves_the_block_for_waiters() {
        use shuttle::future::block_on;

        use crate::cache::storage::index::Location;

        TestSchedule::once(|| {
            for still_indexed in [false, true] {
                let cache = Arc::<ObjectCache>::new_cyclic(|weak| {
                    let cache = std::sync::Weak::clone(weak);
                    one_chunk_cache(move |chunk| {
                        let cache = cache.upgrade().unwrap();
                        if still_indexed {
                            // Stop eviction between the close and the index removal.
                            let pin = cache.tiers.memory.pin_for_eviction(chunk).unwrap();
                            assert!(pin.unpublish());
                        } else {
                            assert!(cache.tiers.evict_from_memory(chunk));
                        }
                    })
                });
                let reads = FetchRuns::default();
                let file = cache.resolve(b"evict", Some("v1"), 8).unwrap();
                let mut owner = block_on(cache.read(&file, 0..2, None, &reads)).unwrap();
                let fetches = owner.fetches();
                let (mut waiter, work) =
                    cache.start_planned_read(&file, 4..8, None, &reads).unwrap();
                block_on(cache.take_fetched(&mut owner, 0..8, b"abcdefgh")).unwrap();
                if still_indexed {
                    let key = BlockKey::new(file.version.id(), 0);
                    let location = Location::Memory(crate::cache::ChunkId::new(0));
                    assert_eq!(cache.tiers.blocks.get(key), Some(location));
                    cache.tiers.blocks.remove_if(key, location);
                }
                assert!(block_on(work.finish(&mut waiter, None)).unwrap().is_empty());
                assert_eq!(fetches.len() + waiter.fetches().len(), 1);
                assert_eq!(waiter.into_bytes().unwrap(), &b"efgh"[..]);
                cache.check_at_rest().unwrap();
            }
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn concurrent_eviction_during_cache_landed_leaves_no_stale_index_entry() {
        use crate::io::sync::thread;

        const SIZE: u64 = 64;
        TestSchedule::iterations(128, move || {
            let cache = Arc::new(one_chunk_cache(|_| {}));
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
