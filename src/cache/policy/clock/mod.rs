use std::num::NonZeroU32;
use std::ops::Range;

use super::Admit;
use super::BlockRead;
use super::BlockWrite;
use super::DiskHit;
use super::MemoryVictim;
use super::PlacementPolicy;
use super::ReadIntent;
use super::Tier;
use super::VictimAction;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::AtomicUsize;
use crate::io::sync::atomic::Ordering;

/// Maintains a CLOCK eviction ring for each tier.
/// [`ReadIntent::Bypass`] hits leave reference bits unchanged and keep disk blocks on disk.
/// For other reads with both tiers, a second disk hit since the last CLOCK sweep requests promotion to memory.
/// With only a disk tier, reads and writes go directly to disk.
/// If memory allocation fails, the cache serves the block from disk.
/// A first hit on an unreferenced disk block returns [`DiskHit::Stay`] and leaves memory
/// untouched.
pub struct ClockPolicy {
    memory: Clock,
    disk: Option<Clock>,
    bypass_below: u64,
}

impl ClockPolicy {
    /// With no disk tier, eviction drops memory blocks.
    pub fn new(memory_chunks: u32, disk_chunks: impl Into<Option<NonZeroU32>>) -> Self {
        Self {
            memory: Clock::new(memory_chunks),
            disk: disk_chunks.into().map(|chunks| Clock::new(chunks.get())),
            bypass_below: 0,
        }
    }

    /// Sets the threshold for [`PlacementPolicy::bypasses_cold_read`].
    /// Zero disables the size rule. [`ReadIntent::Bypass`] and [`ReadIntent::Warm`] ignore the threshold.
    #[must_use]
    pub fn with_bypass_below(mut self, bytes: u64) -> Self {
        self.bypass_below = bytes;
        self
    }

    fn admission(&self) -> Admit {
        if self.memory.chunk_count == 0 {
            Admit::Disk
        } else {
            Admit::Memory
        }
    }

    #[expect(clippy::expect_used, reason = "The disk tier owns every disk chunk.")]
    fn clock(&self, tier: Tier) -> &Clock {
        match tier {
            Tier::Memory => &self.memory,
            Tier::Disk => self
                .disk
                .as_ref()
                .expect("a disk chunk belongs to a disk tier"),
        }
    }
}

impl PlacementPolicy for ClockPolicy {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        if read.intent() != Some(ReadIntent::Bypass) {
            self.memory.mark_referenced(chunk);
        }
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        if read.intent() == Some(ReadIntent::Bypass) {
            return DiskHit::Stay;
        }
        if self.clock(Tier::Disk).mark_referenced(chunk) && self.memory.chunk_count != 0 {
            DiskHit::Promote
        } else {
            DiskHit::Stay
        }
    }

    /// For nonempty reads, [`ReadIntent::Bypass`] always bypasses the cache on a cold miss.
    /// Other reads bypass only below the threshold, except that [`ReadIntent::Warm`] never bypasses.
    fn bypasses_cold_read(&self, read: Range<u64>, intent: Option<ReadIntent>) -> bool {
        read.start < read.end
            && (intent == Some(ReadIntent::Bypass)
                || (intent != Some(ReadIntent::Warm) && read.end - read.start < self.bypass_below))
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        if read.intent() == Some(ReadIntent::Bypass)
            || (read.asked() && self.bypasses_cold_read(read.read(), read.intent()))
        {
            Admit::Bypass
        } else {
            self.admission()
        }
    }

    /// The cold bypass threshold does not apply to writes.
    fn on_write(&self, _write: &BlockWrite<'_>) -> Admit {
        self.admission()
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, _block: BlockKey) {
        self.clock(tier).admit(chunk);
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        let action = if self.disk.is_some() {
            VictimAction::ToDisk
        } else {
            VictimAction::Drop
        };
        self.memory
            .pick(count)
            .into_iter()
            .map(|chunk| MemoryVictim::new(chunk, action))
            .collect()
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.disk
            .as_ref()
            .map_or_else(Vec::new, |disk| disk.pick(count))
    }

    fn spill_to_disk_when_memory_full(&self) -> bool {
        self.disk.is_some()
    }

    #[cfg(any(test, feature = "__verify"))]
    fn occupied_chunks_at_rest(&self, tier: Tier) -> Option<Vec<ChunkId>> {
        match tier {
            Tier::Memory => Some(self.memory.occupied_chunks_at_rest()),
            Tier::Disk => Some(
                self.disk
                    .as_ref()
                    .map_or_else(Vec::new, Clock::occupied_chunks_at_rest),
            ),
        }
    }
}

/// `admit` publishes `occupied` with `Release` and `sweep` claims it with `Acquire`, ordering a
/// chunk's publication before its victim check on weak memory; `hand` and `referenced` stay `Relaxed`.
struct Clock {
    words: Box<[ClockWord]>,
    /// Bit/chunk index in `0..chunk_count`, advanced by the exact number of chunks inspected so
    /// picking `count` victims clears second-chance bits only on chunks the hand actually visits.
    hand: AtomicUsize,
    chunk_count: u32,
}

impl Clock {
    const WORD_BITS: u32 = u64::BITS;
    const MAX_HAND_CAS_RETRIES: usize = 8;

    fn new(chunk_count: u32) -> Self {
        let word_count = chunk_count.div_ceil(Self::WORD_BITS);
        Self {
            words: (0..word_count).map(|_| ClockWord::default()).collect(),
            hand: AtomicUsize::new(0),
            chunk_count,
        }
    }

    fn mark_referenced(&self, chunk: ChunkId) -> bool {
        let (word, bit) = self.bit_of(chunk);
        // A load first spares a hot chunk's cache line a write per hit.
        if word.referenced.load(Ordering::Relaxed) & bit != 0 {
            return true;
        }
        // A hit since the load may have marked it: then this one is the second.
        word.referenced.fetch_or(bit, Ordering::Relaxed) & bit != 0
    }

    /// Admitted unreferenced, so a scan's blocks go before those read again.
    fn admit(&self, chunk: ChunkId) {
        let (word, bit) = self.bit_of(chunk);
        // A hit on the chunk's last block gives the new one no second chance.
        word.referenced.fetch_and(!bit, Ordering::Relaxed);
        word.occupied.fetch_or(bit, Ordering::Release);
    }

    /// Two rotations (`2 * chunk_count` bits): the first clears second chances on visited chunks,
    /// the second takes chunks not hit again.
    fn pick(&self, count: usize) -> Vec<ChunkId> {
        if count == 0 {
            return Vec::new();
        }
        let tier_chunks = self.chunk_count as usize;
        let mut victims = Vec::with_capacity(count.min(tier_chunks));
        let mut remaining_budget = 2usize.saturating_mul(tier_chunks);

        while victims.len() < count && remaining_budget > 0 {
            let needed = count - victims.len();
            let claimed = self.claim_slice(remaining_budget, needed);
            let attempted = (claimed.attempt_end - claimed.start_bit) as usize;
            let inspected = self.sweep(
                claimed.word_index,
                claimed.start_bit,
                claimed.attempt_end,
                count,
                &mut victims,
            );
            remaining_budget = remaining_budget.saturating_sub(inspected.max(1));

            let final_pos = (claimed.pos + inspected) % tier_chunks;
            if !claimed.cas_claimed {
                self.hand.store(final_pos, Ordering::Relaxed);
            } else if inspected < attempted {
                let _ = self.hand.compare_exchange(
                    claimed.next_pos,
                    final_pos,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
                break;
            }
        }
        victims
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The tier limits chunk indices and counts to u32."
    )]
    fn claim_slice(&self, remaining_budget: usize, needed: usize) -> ClaimedSlice {
        let tier_chunks = self.chunk_count as usize;
        let mut pos = self.hand.load(Ordering::Relaxed) % tier_chunks;

        for attempt in 0..=Self::MAX_HAND_CAS_RETRIES {
            let chunk_pos = pos as u32;
            let word_index = (chunk_pos / Self::WORD_BITS) as usize;
            let start_bit = chunk_pos % Self::WORD_BITS;
            let word_limit =
                (self.chunk_count - word_index as u32 * Self::WORD_BITS).min(Self::WORD_BITS);
            let budget_in_word =
                (word_limit - start_bit).min(remaining_budget.min(Self::WORD_BITS as usize) as u32);
            let max_end = start_bit + budget_in_word;
            let slice_mask = Self::range_mask(start_bit, max_end);

            let word = &self.words[word_index];
            let occupied = word.occupied.load(Ordering::Relaxed) & slice_mask;
            let referenced = word.referenced.load(Ordering::Relaxed) & slice_mask;
            let unreferenced = occupied & !referenced;
            let attempt_end = if (unreferenced.count_ones() as usize) >= needed {
                Self::nth_set_bit(unreferenced, needed) + 1
            } else {
                max_end
            };

            let attempt_bits = (attempt_end - start_bit) as usize;
            let next_pos = (pos + attempt_bits) % tier_chunks;
            if attempt == Self::MAX_HAND_CAS_RETRIES {
                return ClaimedSlice {
                    pos,
                    next_pos,
                    word_index,
                    start_bit,
                    attempt_end,
                    cas_claimed: false,
                };
            }
            match self
                .hand
                .compare_exchange(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => {
                    return ClaimedSlice {
                        pos,
                        next_pos,
                        word_index,
                        start_bit,
                        attempt_end,
                        cas_claimed: true,
                    };
                }
                Err(actual) => pos = actual % tier_chunks,
            }
        }
        unreachable!("loop returns at MAX_HAND_CAS_RETRIES")
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The tier limits chunk indices and counts to u32."
    )]
    fn sweep(
        &self,
        word_index: usize,
        start_bit: u32,
        attempt_end: u32,
        count: usize,
        victims: &mut Vec<ChunkId>,
    ) -> usize {
        let word = &self.words[word_index];
        let attempt_mask = Self::range_mask(start_bit, attempt_end);
        let mut occupied = word.occupied.load(Ordering::Acquire) & attempt_mask;
        let first_chunk = word_index as u32 * Self::WORD_BITS;

        while occupied != 0 {
            let offset = occupied.trailing_zeros();
            occupied &= occupied - 1;
            // A victim can end the sweep early. Preserve every later second chance.
            let bit = 1u64 << offset;
            if word.referenced.fetch_and(!bit, Ordering::Relaxed) & bit != 0 {
                continue;
            }
            // Another pick may have claimed it: it's ours only if this call cleared the bit.
            if word.occupied.fetch_and(!bit, Ordering::Acquire) & bit != 0 {
                // The bits past `chunk_count` are never set, so this fits a `u32`.
                victims.push(ChunkId::new(first_chunk + offset));
                if victims.len() == count {
                    return (offset + 1 - start_bit) as usize;
                }
            }
        }
        (attempt_end - start_bit) as usize
    }

    const fn range_mask(start_bit: u32, end_bit: u32) -> u64 {
        debug_assert!(start_bit < end_bit && end_bit <= Self::WORD_BITS);
        let width = end_bit - start_bit;
        let low_mask = if width == Self::WORD_BITS {
            u64::MAX
        } else {
            (1u64 << width) - 1
        };
        low_mask << start_bit
    }

    fn nth_set_bit(mut mask: u64, n: usize) -> u32 {
        debug_assert!(n >= 1 && (mask.count_ones() as usize) >= n);
        for _ in 1..n {
            mask &= mask - 1;
        }
        mask.trailing_zeros()
    }

    fn bit_of(&self, chunk: ChunkId) -> (&ClockWord, u64) {
        assert!(
            chunk.index() < self.chunk_count,
            "{chunk:?} is past the tier's {} chunks",
            self.chunk_count
        );
        let index = chunk.index();
        let word = &self.words[(index / Self::WORD_BITS) as usize];
        (word, 1 << (index % Self::WORD_BITS))
    }

    #[cfg(any(test, feature = "__verify"))]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The tier limits chunk indices and counts to u32."
    )]
    fn occupied_chunks_at_rest(&self) -> Vec<ChunkId> {
        let mut chunks = Vec::new();
        for (word_index, word) in self.words.iter().enumerate() {
            let first_chunk = word_index as u32 * Self::WORD_BITS;
            let valid_bits = (self.chunk_count - first_chunk).min(Self::WORD_BITS);
            let valid_mask = Self::range_mask(0, valid_bits);
            let occupied = word.occupied.load(Ordering::Relaxed);
            let referenced = word.referenced.load(Ordering::Relaxed);
            assert_eq!(
                occupied & !valid_mask,
                0,
                "Clock occupied word {word_index} has padding bits >= {} set: {occupied:#x}",
                self.chunk_count,
            );
            assert_eq!(
                referenced & !valid_mask,
                0,
                "Clock referenced word {word_index} has padding bits >= {} set: {referenced:#x}",
                self.chunk_count,
            );
            let mut bits = occupied;
            while bits != 0 {
                let offset = bits.trailing_zeros();
                bits &= bits - 1;
                chunks.push(ChunkId::new(first_chunk + offset));
            }
        }
        chunks
    }
}

struct ClaimedSlice {
    pos: usize,
    next_pos: usize,
    word_index: usize,
    start_bit: u32,
    attempt_end: u32,
    cas_claimed: bool,
}

/// Aligned to its size so an admit or sweep touches both words in one cache line.
#[derive(Default)]
#[repr(align(16))]
struct ClockWord {
    referenced: AtomicU64,
    occupied: AtomicU64,
}

#[cfg(not(any(all(loom, test), all(feature = "shuttle", any(test, t4_simulated)))))]
const _: () = assert!(size_of::<ClockWord>() == 16 && align_of::<ClockWord>() == 16);

#[cfg(test)]
#[cfg(feature = "shuttle")]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    not(any(feature = "shuttle", loom)),
    expect(
        clippy::cast_possible_truncation,
        reason = "The test fixtures use bounded ranges and low bytes for data patterns."
    )
)]
mod tests {
    use super::*;
    use crate::cache::FileVersionId;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::atomic::AtomicBool;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::atomic::fence;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;

    fn policy(chunk_count: u32) -> ClockPolicy {
        let chunk_count = NonZeroU32::new(chunk_count).unwrap();
        ClockPolicy::new(chunk_count.get(), chunk_count)
    }

    #[test]
    fn disk_only_clock_never_promotes() {
        TestSchedule::once(|| {
            let policy = ClockPolicy::new(0, NonZeroU32::MIN);
            assert_eq!(policy.on_remote_read(&read()), Admit::Disk);
            assert_eq!(
                policy.on_write(&BlockWrite::new(block(), 1, b"a")),
                Admit::Disk
            );
            assert!(policy.pick_memory_victims(1).is_empty());
            admit(&policy, Tier::Disk, [0]);
            for _ in 0..2 {
                assert_eq!(policy.on_disk_hit(ChunkId::new(0), &read()), DiskHit::Stay);
            }
            assert_eq!(policy.pick_disk_victims(1), [ChunkId::new(0)]);
        });
    }

    fn block() -> BlockKey {
        BlockKey::new(FileVersionId::new(1), 0)
    }

    fn read() -> BlockRead<'static> {
        BlockRead::new(block(), 1, 0..1, b"a", None, true)
    }

    fn admit(policy: &ClockPolicy, tier: Tier, chunks: impl IntoIterator<Item = u32>) {
        for chunk in chunks {
            policy.on_admit(tier, ChunkId::new(chunk), block());
        }
    }

    fn hit(policy: &ClockPolicy, chunk: u32) {
        policy.on_memory_hit(ChunkId::new(chunk), &read());
    }

    fn disk_hit(policy: &ClockPolicy, chunk: u32) -> DiskHit {
        policy.on_disk_hit(ChunkId::new(chunk), &read())
    }

    fn pick(policy: &ClockPolicy, count: usize) -> Vec<u32> {
        let mut chunks: Vec<_> = policy
            .pick_memory_victims(count)
            .into_iter()
            .map(|victim| {
                assert_eq!(victim.action(), VictimAction::ToDisk);
                victim.chunk().index()
            })
            .collect();
        chunks.sort_unstable();
        chunks
    }

    #[test]
    fn a_fetched_block_goes_to_memory_and_picks_take_admitted_chunks_only() {
        TestSchedule::once(|| {
            let policy = policy(200);
            assert_eq!(policy.on_remote_read(&read()), Admit::Memory);
            admit(&policy, Tier::Memory, [3, 64, 130, 199]);
            assert_eq!(pick(&policy, 10), [3, 64, 130, 199]);
            assert!(policy.pick_disk_victims(10).is_empty(), "nothing on disk");
        });
    }

    #[test]
    fn a_chunk_is_picked_once_and_some_picks_find_fewer_than_asked() {
        TestSchedule::once(|| {
            let policy = policy(10);
            admit(&policy, Tier::Memory, 0..10);
            assert_eq!(pick(&policy, 4), [0, 1, 2, 3]);
            assert_eq!(pick(&policy, 4), [4, 5, 6, 7]);
            assert_eq!(pick(&policy, 4), [8, 9]);
            assert!(pick(&policy, 4).is_empty());
            assert!(pick(&policy, 0).is_empty());
        });
    }

    #[test]
    fn pick_reserves_the_requested_count_up_to_the_tier_size() {
        TestSchedule::once(|| {
            let policy = policy(11);
            let clock = policy.clock(Tier::Disk);
            admit(&policy, Tier::Disk, [2, 9]);

            let none = clock.pick(0);
            assert!(none.is_empty());
            assert_eq!(none.capacity(), 0);

            let batch = clock.pick(8);
            assert_eq!(batch, [ChunkId::new(2), ChunkId::new(9)]);
            assert_eq!(batch.capacity(), 8);

            admit(&policy, Tier::Disk, 0..11);
            let all = clock.pick(usize::MAX);
            assert_eq!(all, (0..11).map(ChunkId::new).collect::<Vec<_>>());
            assert_eq!(all.capacity(), 11);
        });
    }

    #[test]
    fn a_victim_admitted_again_is_picked_again_unreferenced() {
        TestSchedule::once(|| {
            let policy = policy(2);
            admit(&policy, Tier::Memory, [0, 1]);
            assert_eq!(pick(&policy, 2), [0, 1]);
            assert!(pick(&policy, 2).is_empty());
            // A read of the block chunk 1 held, racing its eviction.
            hit(&policy, 1);
            admit(&policy, Tier::Memory, [0, 1]);
            hit(&policy, 0);
            assert_eq!(pick(&policy, 1), [1], "the admit cleared the stale hit");
            assert_eq!(pick(&policy, 1), [0]);
        });
    }

    #[test]
    fn a_chunk_hit_since_the_hand_passed_survives_one_sweep() {
        TestSchedule::once(|| {
            // One word: every pick sweeps it.
            let policy = policy(64);
            admit(&policy, Tier::Memory, 0..4);
            hit(&policy, 0);
            assert_eq!(pick(&policy, 3), [1, 2, 3]);
            assert_eq!(pick(&policy, 1), [0]);
        });
    }

    #[test]
    fn a_chunk_hit_before_every_pick_goes_last() {
        TestSchedule::once(|| {
            // Two words: a pick sweeps the other between its two passes of chunk 0's word.
            let policy = policy(100);
            admit(&policy, Tier::Memory, 0..100);
            let mut others = Vec::new();
            for _ in 1..100 {
                hit(&policy, 0);
                others.extend(pick(&policy, 1));
            }
            others.sort_unstable();
            assert_eq!(others, (1..100).collect::<Vec<_>>());
            // Alone, it goes on the second rotation, hit or not.
            hit(&policy, 0);
            assert_eq!(pick(&policy, 1), [0]);
        });
    }

    #[test]
    fn a_tier_of_a_partial_word_picks_its_chunks_only() {
        TestSchedule::once(|| {
            let policy = policy(70);
            assert_eq!(policy.occupied_chunks_at_rest(Tier::Memory), Some(vec![]));
            assert_eq!(policy.occupied_chunks_at_rest(Tier::Disk), Some(vec![]));
            admit(&policy, Tier::Memory, 0..70);
            assert_eq!(
                policy.occupied_chunks_at_rest(Tier::Memory),
                Some((0..70).map(ChunkId::new).collect())
            );
            assert_eq!(pick(&policy, 100), (0..70).collect::<Vec<_>>());
            assert_eq!(policy.occupied_chunks_at_rest(Tier::Memory), Some(vec![]));
        });
    }

    #[test]
    #[should_panic(expected = "past the tier's 70 chunks")]
    fn a_chunk_past_the_tier_panics() {
        admit(&policy(70), Tier::Memory, [70]);
    }

    #[test]
    fn a_disk_block_moves_to_memory_on_its_second_hit() {
        TestSchedule::once(|| {
            let policy = policy(2);
            admit(&policy, Tier::Disk, [0, 1]);
            assert_eq!(disk_hit(&policy, 0), DiskHit::Stay);
            assert_eq!(disk_hit(&policy, 0), DiskHit::Promote);
            // The hand's pass clears the hits: the next is a first again.
            assert_eq!(policy.pick_disk_victims(1), [ChunkId::new(1)]);
            assert_eq!(disk_hit(&policy, 0), DiskHit::Stay);
            admit(&policy, Tier::Disk, [0]);
            assert_eq!(disk_hit(&policy, 0), DiskHit::Stay);
            assert_eq!(disk_hit(&policy, 0), DiskHit::Promote);
            assert!(pick(&policy, 2).is_empty(), "memory holds none");
        });
    }

    #[test]
    fn bypass_skips_admission_and_preserves_second_chances() {
        TestSchedule::once(|| {
            let policy = policy(2);
            let intent = Some(ReadIntent::Bypass);
            let size = 4 << 20;
            assert!(policy.bypasses_cold_read(7..size, intent));
            for end in [7, 6] {
                assert!(!policy.bypasses_cold_read(7..end, intent));
            }
            let read = |asked| BlockRead::new(block(), size, 7..size, b"a", intent, asked);
            for asked in [false, true] {
                assert_eq!(policy.on_remote_read(&read(asked)), Admit::Bypass);
            }

            for tier in [Tier::Memory, Tier::Disk] {
                admit(&policy, tier, [0, 1]);
            }
            hit(&policy, 1);
            assert_eq!(disk_hit(&policy, 1), DiskHit::Stay);
            for index in [0, 0, 1] {
                let chunk = ChunkId::new(index);
                policy.on_memory_hit(chunk, &read(true));
                assert_eq!(policy.on_disk_hit(chunk, &read(true)), DiskHit::Stay);
            }
            for tier in [Tier::Memory, Tier::Disk] {
                assert_eq!(
                    policy.clock(tier).words[0]
                        .referenced
                        .load(Ordering::Relaxed),
                    0b10
                );
            }
        });
    }

    #[test]
    fn bypass_below_bypasses_small_cold_reads_only() {
        TestSchedule::once(|| {
            let default_policy = policy(4);
            let small = BlockRead::new(block(), 1024 * 1024, 100..500, b"a", None, true);
            assert_eq!(default_policy.on_remote_read(&small), Admit::Memory);

            let threshold = 64 * 1024;
            let tuned = policy(4).with_bypass_below(threshold);
            assert_eq!(tuned.on_remote_read(&small), Admit::Bypass);
            for end in [100, 99] {
                assert!(!tuned.bypasses_cold_read(100..end, None));
            }

            let latency = BlockRead::new(
                block(),
                1024 * 1024,
                100..500,
                b"a",
                Some(ReadIntent::Latency),
                true,
            );
            assert_eq!(tuned.on_remote_read(&latency), Admit::Bypass);

            let warm = BlockRead::new(
                block(),
                1024 * 1024,
                100..500,
                b"a",
                Some(ReadIntent::Warm),
                true,
            );
            assert_eq!(tuned.on_remote_read(&warm), Admit::Memory);

            let widened = BlockRead::new(block(), 1024 * 1024, 100..500, b"a", None, false);
            assert_eq!(tuned.on_remote_read(&widened), Admit::Memory);

            let at_threshold = BlockRead::new(block(), 1024 * 1024, 0..threshold, b"a", None, true);
            assert_eq!(tuned.on_remote_read(&at_threshold), Admit::Memory);

            let write = BlockWrite::new(block(), 512, b"a");
            assert_eq!(default_policy.on_write(&write), Admit::Memory);
            assert_eq!(tuned.on_write(&write), Admit::Memory);
        });
    }

    #[test]
    fn memory_only_clock_drops_victims_and_disables_disk_spillover() {
        TestSchedule::once(|| {
            let policy = ClockPolicy::new(4, None);
            assert!(!policy.spill_to_disk_when_memory_full());
            assert!(policy.pick_disk_victims(4).is_empty());

            admit(&policy, Tier::Memory, [0, 1, 2]);
            hit(&policy, 0);

            let first = policy.pick_memory_victims(2);
            assert_eq!(first.len(), 2);
            assert!(
                first
                    .iter()
                    .all(|victim| victim.action() == VictimAction::Drop)
            );
            let mut first_chunks: Vec<_> = first.iter().map(|v| v.chunk().index()).collect();
            first_chunks.sort_unstable();
            assert_eq!(first_chunks, [1, 2]);

            let second = policy.pick_memory_victims(2);
            assert_eq!(second.len(), 1);
            assert_eq!(second[0].chunk(), ChunkId::new(0));
            assert_eq!(second[0].action(), VictimAction::Drop);
            assert!(policy.pick_memory_victims(2).is_empty());
        });
    }

    #[cfg(not(any(feature = "shuttle", loom)))]
    #[test]
    fn arbtest_single_picker_matches_a_scalar_clock() {
        #[derive(Clone, Copy)]
        struct Slot {
            occupied: bool,
            referenced: bool,
        }

        struct ScalarClock {
            slots: Vec<Slot>,
            hand: usize,
        }

        impl ScalarClock {
            fn pick(&mut self, count: usize) -> Vec<ChunkId> {
                let mut victims = Vec::new();
                for _ in 0..2 * self.slots.len() {
                    if victims.len() == count {
                        break;
                    }
                    let index = self.hand;
                    self.hand = (index + 1) % self.slots.len();
                    let slot = &mut self.slots[index];
                    if slot.occupied && !std::mem::take(&mut slot.referenced) {
                        slot.occupied = false;
                        victims.push(ChunkId::new(index as u32));
                    }
                }
                victims
            }

            fn check(&self, clock: &Clock) {
                assert_eq!(clock.hand.load(Ordering::Relaxed), self.hand);
                for (slots, word) in self.slots.chunks(64).zip(&clock.words) {
                    let mut occupied = 0;
                    let mut referenced = 0;
                    for (bit, slot) in slots.iter().enumerate() {
                        occupied |= u64::from(slot.occupied) << bit;
                        referenced |= u64::from(slot.referenced) << bit;
                    }
                    assert_eq!(word.occupied.load(Ordering::Relaxed), occupied);
                    assert_eq!(word.referenced.load(Ordering::Relaxed), referenced);
                }
            }
        }

        arbtest::arbtest(|u| {
            let hits = u.arbitrary::<[bool; 129]>()?;
            let steps = u.arbitrary::<[(u8, u8); 128]>()?;
            let fresh = Slot {
                occupied: true,
                referenced: false,
            };
            for capacity in [1, 2, 63, 64, 65, 127, 128, 129] {
                let policy = policy(capacity as u32);
                let mut model = ScalarClock {
                    slots: vec![fresh; capacity],
                    hand: 0,
                };
                admit(&policy, Tier::Disk, 0..capacity as u32);
                for (index, slot) in model.slots.iter_mut().enumerate() {
                    if hits[index] {
                        assert_eq!(disk_hit(&policy, index as u32), DiskHit::Stay);
                        slot.referenced = true;
                    }
                }
                model.check(policy.clock(Tier::Disk));
                for (operation, argument) in steps {
                    let argument = usize::from(argument);
                    let index = argument % capacity;
                    match operation % 8 {
                        op @ 0..=2 => {
                            let count = if op == 0 {
                                argument % (capacity + 2)
                            } else {
                                1
                            };
                            assert_eq!(policy.pick_disk_victims(count), model.pick(count));
                        }
                        5 if model.slots[index].occupied => {
                            let bypass = BlockRead::new(
                                block(),
                                1,
                                0..1,
                                b"a",
                                Some(ReadIntent::Bypass),
                                true,
                            );
                            assert_eq!(
                                policy.on_disk_hit(ChunkId::new(index as u32), &bypass),
                                DiskHit::Stay
                            );
                        }
                        3 | 4 if model.slots[index].occupied => {
                            let slot = &mut model.slots[index];
                            let expected = if slot.referenced {
                                DiskHit::Promote
                            } else {
                                DiskHit::Stay
                            };
                            assert_eq!(disk_hit(&policy, index as u32), expected);
                            slot.referenced = true;
                        }
                        _ => {
                            admit(&policy, Tier::Disk, [index as u32]);
                            model.slots[index] = fresh;
                        }
                    }
                    model.check(policy.clock(Tier::Disk));
                }
            }
            Ok(())
        })
        .size_min(512)
        .budget_ms(200)
        .run();
    }

    #[test]
    fn pick_one_preserves_second_chances_of_unvisited_chunks_in_same_word() {
        TestSchedule::once(|| {
            let policy = policy(64);
            admit(&policy, Tier::Memory, 0..64);
            admit(&policy, Tier::Disk, 0..64);
            for chunk in (0..64).filter(|&c| c != 5) {
                hit(&policy, chunk);
                assert_eq!(disk_hit(&policy, chunk), DiskHit::Stay);
            }

            // Picking 1 victim visits bits 0..=5 (clearing second-chance bits on 0..5 and taking
            // unreferenced chunk 5), leaving bits 6..64 untouched with their second chances intact.
            assert_eq!(pick(&policy, 1), [5]);
            assert_eq!(policy.pick_disk_victims(1), [ChunkId::new(5)]);

            // Disk chunks 6..64 still promote on their next hit, while visited chunks 0..5 need two.
            for chunk in 6..64 {
                assert_eq!(
                    disk_hit(&policy, chunk),
                    DiskHit::Promote,
                    "unvisited disk chunk {chunk} lost its first-hit bit prematurely"
                );
            }
            for chunk in 0..5 {
                assert_eq!(
                    disk_hit(&policy, chunk),
                    DiskHit::Stay,
                    "visited disk chunk {chunk} should have had its second-chance bit cleared"
                );
            }

            // Memory hand now sits at chunk 6: picking 5 victims skips referenced 6..64 and takes
            // 0..5 (whose second-chance bits were cleared when the hand passed them), without
            // evicting any of 6..64.
            assert_eq!(pick(&policy, 5), [0, 1, 2, 3, 4]);
        });
    }

    #[test]
    fn sweep_leaves_unvisited_references_intact_and_never_restores_stale_bits() {
        TestSchedule::once(|| {
            let policy = policy(64);
            admit(&policy, Tier::Disk, 0..64);
            for chunk in 0..64 {
                assert_eq!(disk_hit(&policy, chunk), DiskHit::Stay);
            }

            // Picker 1 claims the whole 64-bit word while all 64 chunks are referenced.
            let disk = policy.clock(Tier::Disk);
            let claimed = disk.claim_slice(64, 1);
            assert_eq!((claimed.start_bit, claimed.attempt_end), (0, 64));

            // Before Picker 1 runs `sweep`, Picker 2 evicts and cold-admits chunk 0, chunks
            // 1..=5 are evicted and chunk 5 is freshly cold-admitted (`referenced == false`), and
            // a reader hits unvisited chunk 10 (`referenced == true`).
            assert_eq!(policy.pick_disk_victims(6).len(), 6);
            admit(&policy, Tier::Disk, [0, 5]);
            assert_eq!(disk_hit(&policy, 10), DiskHit::Stay);

            // Picker 1 now executes `sweep(0, 0, 64, 1)`: it finds chunk 0 unreferenced at offset 0
            // and stops after visiting bit 0 alone. It must NOT mark newly cold-admitted chunk 5
            // as referenced, and unvisited chunk 10 must keep its existing referenced bit.
            let mut victims = Vec::new();
            let inspected = disk.sweep(
                claimed.word_index,
                claimed.start_bit,
                claimed.attempt_end,
                1,
                &mut victims,
            );
            assert_eq!(inspected, 1);
            assert_eq!(victims, [ChunkId::new(0)]);
            assert_eq!(
                disk_hit(&policy, 5),
                DiskHit::Stay,
                "cold-admitted chunk 5 must not inherit a restored stale reference bit"
            );
            assert_eq!(
                disk_hit(&policy, 10),
                DiskHit::Promote,
                "unvisited chunk 10 must retain its first-hit reference bit"
            );
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn concurrent_pickers_never_hold_one_chunk_at_once() {
        TestSchedule::check(|| {
            const CHUNKS: u32 = 64;
            let policy = policy(CHUNKS);
            let held: Vec<_> = (0..CHUNKS).map(|_| AtomicBool::new(false)).collect();
            admit(&policy, Tier::Memory, 0..CHUNKS / 2);
            thread::scope(|scope| {
                scope.spawn(|| admit(&policy, Tier::Memory, CHUNKS / 2..CHUNKS));
                scope.spawn(|| {
                    for _ in 0..3 {
                        (0..CHUNKS).for_each(|chunk| hit(&policy, chunk));
                    }
                });
                for _ in 0..4 {
                    scope.spawn(|| {
                        for _ in 0..3 {
                            let victims = pick(&policy, 2);
                            // Relaxed policy atomics: these fences, paired via the admit and the
                            // next claim, order one picker's flags before the next one's.
                            fence(Ordering::Acquire);
                            for &chunk in &victims {
                                let taken = held[chunk as usize].swap(true, Ordering::Relaxed);
                                assert!(!taken, "two pickers hold chunk {chunk}");
                            }
                            for &chunk in &victims {
                                held[chunk as usize].store(false, Ordering::Relaxed);
                            }
                            fence(Ordering::Release);
                            admit(&policy, Tier::Memory, victims);
                        }
                    });
                }
            });
            // Alone, two rotations take every chunk: each was given back.
            let every_chunk: Vec<_> = (0..CHUNKS).collect();
            assert_eq!(pick(&policy, CHUNKS as usize), every_chunk);
        });
    }
}
