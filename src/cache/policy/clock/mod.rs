use std::num::NonZeroU32;

use super::{
    Admit, BlockRead, BlockWrite, DiskHit, MemoryVictim, PlacementPolicy, ReadIntent, Tier,
    VictimAction,
};
use crate::cache::{BlockKey, ChunkId};
use crate::io::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// A CLOCK for each tier. A disk block moves to memory on its second hit since the hand last
/// passed it, so one read of a cold block pushes nothing out of memory.
pub struct ClockPolicy {
    memory: Clock,
    disk: Option<Clock>,
    bypass_below: u64,
}

impl ClockPolicy {
    /// With no disk tier, eviction drops memory blocks.
    pub fn new(memory_chunks: NonZeroU32, disk_chunks: impl Into<Option<NonZeroU32>>) -> Self {
        Self {
            memory: Clock::new(memory_chunks),
            disk: disk_chunks.into().map(Clock::new),
            bypass_below: 0,
        }
    }

    /// Cold misses for reads strictly smaller than `bytes` (other than [`ReadIntent::Warm`])
    /// bypass the block cache with an exact-range GET instead of widening to 1 MiB.
    ///
    /// Defaults to `0` (disabled: every cold miss returns [`Admit::Memory`], fetching whole 1 MiB
    /// blocks and spilling to disk if available).
    #[must_use]
    pub fn with_bypass_below(mut self, bytes: u64) -> Self {
        self.bypass_below = bytes;
        self
    }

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
    fn on_memory_hit(&self, chunk: ChunkId, _read: &BlockRead<'_>) {
        self.memory.mark_referenced(chunk);
    }

    fn on_disk_hit(&self, chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
        if self.clock(Tier::Disk).mark_referenced(chunk) {
            DiskHit::Promote
        } else {
            DiskHit::Stay
        }
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        if read.asked()
            && read.intent() != Some(ReadIntent::Warm)
            && read.read().end - read.read().start < self.bypass_below
        {
            Admit::Bypass
        } else {
            Admit::Memory
        }
    }

    /// Admits writes into memory so recent writes stay hot, spilling to disk under pressure
    /// when a disk tier is present (unaffected by [`Self::with_bypass_below`]).
    fn on_write(&self, _write: &BlockWrite<'_>) -> Admit {
        Admit::Memory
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
}

/// Every atomic is relaxed: the cache checks each victim against its chunk table, so these
/// words hand no memory over, and per-word RMW order keeps their bits whole.
struct Clock {
    words: Box<[ClockWord]>,
    /// Concurrent picks take different words, unless they sweep more than a rotation between them.
    hand: AtomicUsize,
    chunk_count: u32,
}

impl Clock {
    const WORD_BITS: u32 = u64::BITS;

    fn new(chunk_count: NonZeroU32) -> Self {
        let word_count = chunk_count.get().div_ceil(Self::WORD_BITS);
        Self {
            words: (0..word_count).map(|_| ClockWord::default()).collect(),
            hand: AtomicUsize::new(0),
            chunk_count: chunk_count.get(),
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
        word.occupied.fetch_or(bit, Ordering::Relaxed);
    }

    /// Two rotations: the first clears second chances, the second takes chunks not hit again.
    fn pick(&self, count: usize) -> Vec<ChunkId> {
        let mut victims = Vec::new();
        for _ in 0..2 * self.words.len() {
            if victims.len() == count {
                break;
            }
            let word_index = self.hand.fetch_add(1, Ordering::Relaxed) % self.words.len();
            self.sweep(word_index, count, &mut victims);
        }
        victims
    }

    fn sweep(&self, word_index: usize, count: usize, victims: &mut Vec<ChunkId>) {
        let word = &self.words[word_index];
        let referenced = word.referenced.swap(0, Ordering::Relaxed);
        let mut candidates = word.occupied.load(Ordering::Relaxed) & !referenced;
        while candidates != 0 && victims.len() < count {
            let offset = candidates.trailing_zeros();
            candidates &= candidates - 1;
            let bit = 1 << offset;
            // Another pick may have claimed it: it's ours only if this call cleared the bit.
            if word.occupied.fetch_and(!bit, Ordering::Relaxed) & bit != 0 {
                // The bits past `chunk_count` are never set, so this fits a `u32`.
                let first_chunk = word_index as u32 * Self::WORD_BITS;
                victims.push(ChunkId::new(first_chunk + offset));
            }
        }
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
}

/// Aligned to its size so an admit or sweep touches both words in one cache line.
#[derive(Default)]
#[repr(align(16))]
struct ClockWord {
    referenced: AtomicU64,
    occupied: AtomicU64,
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::FileVersionId;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::atomic::{AtomicBool, fence};

    fn policy(chunk_count: u32) -> ClockPolicy {
        let chunk_count = NonZeroU32::new(chunk_count).unwrap();
        ClockPolicy::new(chunk_count, chunk_count)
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
        crate::io::test_schedule::TestSchedule::once(|| {
            let policy = policy(200);
            assert_eq!(policy.on_remote_read(&read()), Admit::Memory);
            admit(&policy, Tier::Memory, [3, 64, 130, 199]);
            assert_eq!(pick(&policy, 10), [3, 64, 130, 199]);
            assert!(policy.pick_disk_victims(10).is_empty(), "nothing on disk");
        });
    }

    #[test]
    fn a_chunk_is_picked_once_and_some_picks_find_fewer_than_asked() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
    fn a_victim_admitted_again_is_picked_again_unreferenced() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::once(|| {
            let policy = policy(70);
            admit(&policy, Tier::Memory, 0..70);
            assert_eq!(pick(&policy, 100), (0..70).collect::<Vec<_>>());
        });
    }

    #[test]
    #[should_panic(expected = "past the tier's 70 chunks")]
    fn a_chunk_past_the_tier_panics() {
        admit(&policy(70), Tier::Memory, [70]);
    }

    #[test]
    fn a_disk_block_moves_to_memory_on_its_second_hit() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
    fn bypass_below_bypasses_small_cold_reads_only() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let default_policy = policy(4);
            let small = BlockRead::new(block(), 1024 * 1024, 100..500, b"a", None, true);
            assert_eq!(default_policy.on_remote_read(&small), Admit::Memory);

            let threshold = 64 * 1024;
            let tuned = policy(4).with_bypass_below(threshold);
            assert_eq!(tuned.on_remote_read(&small), Admit::Bypass);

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
        crate::io::test_schedule::TestSchedule::once(|| {
            let policy = ClockPolicy::new(NonZeroU32::new(4).unwrap(), None);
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

    #[cfg(feature = "shuttle")]
    #[test]
    fn concurrent_pickers_never_hold_one_chunk_at_once() {
        crate::io::test_schedule::TestSchedule::check(|| {
            const CHUNKS: u32 = 64;
            let policy = policy(CHUNKS);
            let held: Vec<_> = (0..CHUNKS).map(|_| AtomicBool::new(false)).collect();
            admit(&policy, Tier::Memory, 0..CHUNKS / 2);
            crate::io::sync::thread::scope(|scope| {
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
