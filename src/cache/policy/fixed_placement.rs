use std::ops::Range;

use super::Admit;
use super::BlockKey;
use super::BlockRead;
use super::BlockWrite;
use super::ChunkId;
use super::ClockPolicy;
use super::DiskHit;
use super::MemoryVictim;
use super::PlacementPolicy;
use super::ReadIntent;
use super::Tier;
use super::TierSizes;

/// Places every fetched block according to one [`Admit`] value and never promotes disk hits to
/// memory.
///
/// When configured with [`Admit::Bypass`], [`PlacementPolicy::bypasses_cold_read`] returns
/// `true` so cold misses skip provisional path staging and leave tracked paths untouched.
pub struct FixedPlacementPolicy {
    clock: ClockPolicy,
    admit: Admit,
}

impl FixedPlacementPolicy {
    /// Creates a placement policy for `sizes` that applies `admit` to every remote read and write.
    pub fn new(sizes: TierSizes, admit: Admit) -> Self {
        Self {
            clock: ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks()),
            admit,
        }
    }
}

impl PlacementPolicy for FixedPlacementPolicy {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.clock.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        // The CLOCK marks the chunk referenced; its answer is ignored.
        self.clock.on_disk_hit(chunk, read);
        DiskHit::Stay
    }

    /// Returns `true` when this policy uses [`Admit::Bypass`].
    fn bypasses_cold_read(&self, _read: Range<u64>, _intent: Option<ReadIntent>) -> bool {
        self.admit == Admit::Bypass
    }

    fn on_remote_read(&self, _read: &BlockRead<'_>) -> Admit {
        self.admit
    }

    fn on_write(&self, _write: &BlockWrite<'_>) -> Admit {
        self.admit
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        self.clock.on_admit(tier, chunk, block);
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.clock.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.clock.pick_disk_victims(count)
    }

    fn spill_to_disk_when_memory_full(&self) -> bool {
        // Single-tier benchmarks must not silently spill memory admissions to disk.
        false
    }

    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    fn occupied_chunks_at_rest(&self, tier: Tier) -> Option<Vec<ChunkId>> {
        self.clock.occupied_chunks_at_rest(tier)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::*;
    use crate::cache::FileVersionId;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn on_write_matches_configured_admit() {
        TestSchedule::once(|| {
            let sizes = TierSizes::new(NonZeroU32::new(4).unwrap(), NonZeroU32::new(4));
            let write = BlockWrite::new(
                BlockKey::new(FileVersionId::new(1), 0),
                4096,
                b"\xffdir/file.parquet",
            );
            assert_eq!(write.path(), b"dir/file.parquet");
            assert_eq!(write.file_size(), 4096);
            assert_eq!(write.block().index(), 0);
            for admit in [Admit::Memory, Admit::Disk, Admit::Discard, Admit::Bypass] {
                let policy = FixedPlacementPolicy::new(sizes, admit);
                assert_eq!(policy.on_write(&write), admit);
                policy.on_admit(Tier::Disk, ChunkId::new(2), write.block());
                assert_eq!(
                    policy.occupied_chunks_at_rest(Tier::Disk),
                    Some(vec![ChunkId::new(2)])
                );
                assert_eq!(policy.occupied_chunks_at_rest(Tier::Memory), Some(vec![]));
            }
        });
    }
}
