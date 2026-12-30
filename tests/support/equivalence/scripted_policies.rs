use std::collections::BTreeSet;
use std::num::NonZeroU8;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use t4::policy::Admit;
use t4::policy::BlockKey;
use t4::policy::BlockRead;
use t4::policy::BlockSource;
use t4::policy::BlockWrite;
use t4::policy::ChunkId;
use t4::policy::DiskHit;
use t4::policy::IoEvent;
use t4::policy::LocatedRead;
use t4::policy::MemoryVictim;
use t4::policy::PlacementPolicy;
use t4::policy::PlannedGet;
use t4::policy::ReadPlan;
use t4::policy::ReadPolicy;
use t4::policy::Tier;
use t4::policy::TierSizes;
use t4::policy::VictimAction;
use t4_models::ByteScript;

pub(super) struct ScriptedPolicy {
    sizes: TierSizes,
    script: ByteScript,
    pickable: Arc<PickableChunks>,
}

#[derive(Default)]
pub(super) struct PickableChunks {
    memory: Mutex<BTreeSet<u32>>,
    disk: Mutex<BTreeSet<u32>>,
}

impl PickableChunks {
    pub(super) fn of(&self, tier: Tier) -> MutexGuard<'_, BTreeSet<u32>> {
        match tier {
            Tier::Memory => self.memory.lock().unwrap(),
            Tier::Disk => self.disk.lock().unwrap(),
        }
    }
}

impl ScriptedPolicy {
    pub(super) fn new(sizes: TierSizes, script: Vec<u8>, pickable: Arc<PickableChunks>) -> Self {
        Self {
            sizes,
            script: ByteScript::new(script),
            pickable,
        }
    }

    fn next_byte(&self) -> u8 {
        self.script.next_byte()
    }

    fn chunk_count(&self, tier: Tier) -> u32 {
        match tier {
            Tier::Memory => self.sizes.memory_chunks().get(),
            Tier::Disk => self.sizes.disk_chunks().map_or(0, |n| n.get()),
        }
    }

    fn heard(&self, tier: Tier, chunk: ChunkId) {
        assert!(
            chunk.index() < self.chunk_count(tier),
            "the cache named {chunk:?}, past the {tier:?} tier's {} chunks",
            self.chunk_count(tier)
        );
    }

    fn pick(&self, tier: Tier, count: usize) -> Vec<ChunkId> {
        let tier_chunks = self.chunk_count(tier);
        if tier_chunks == 0 || count == 0 {
            return Vec::new();
        }
        let mut admitted = self.pickable.of(tier);
        let wanted = match self.next_byte() {
            0..32 => 0,
            byte => usize::from(byte)
                .checked_rem(count)
                .map_or(0, |extra| 1 + extra),
        };
        (0..wanted)
            .map(|_| {
                let byte = self.next_byte();
                if byte < 0xC0 && !admitted.is_empty() {
                    let picked = *admitted
                        .iter()
                        .nth(usize::from(byte) % admitted.len())
                        .unwrap();
                    admitted.remove(&picked);
                    ChunkId::new(picked)
                } else {
                    ChunkId::new(u32::from(byte) % tier_chunks)
                }
            })
            .collect()
    }

    fn next_admit(&self) -> Admit {
        match self.next_byte() % 4 {
            0 => Admit::Memory,
            1 => Admit::Disk,
            2 => Admit::Discard,
            _ => Admit::Bypass,
        }
    }
}

impl PlacementPolicy for ScriptedPolicy {
    fn on_memory_hit(&self, chunk: ChunkId, _read: &BlockRead<'_>) {
        self.heard(Tier::Memory, chunk);
    }

    fn on_disk_hit(&self, chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
        self.heard(Tier::Disk, chunk);
        if self.next_byte().is_multiple_of(2) {
            DiskHit::Stay
        } else {
            DiskHit::Promote
        }
    }

    fn on_remote_read(&self, _read: &BlockRead<'_>) -> Admit {
        self.next_admit()
    }

    fn on_write(&self, _write: &BlockWrite<'_>) -> Admit {
        self.next_admit()
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, _block: BlockKey) {
        self.heard(tier, chunk);
        self.pickable.of(tier).insert(chunk.index());
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.pick(Tier::Memory, count)
            .into_iter()
            .map(|chunk| {
                let action = if self.next_byte().is_multiple_of(2) {
                    VictimAction::ToDisk
                } else {
                    VictimAction::Drop
                };
                MemoryVictim::new(chunk, action)
            })
            .collect()
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.pick(Tier::Disk, count)
    }

    fn spill_to_disk_when_memory_full(&self) -> bool {
        self.sizes.disk_chunks().is_some() && self.next_byte().is_multiple_of(2)
    }
}

/// Many of its plans are ones the cache must refuse: `LocatedRead::accepts` is under test.
pub(super) struct ScriptedReads {
    script: ByteScript,
}

impl ScriptedReads {
    pub(super) fn new(script: Vec<u8>) -> Self {
        Self {
            script: ByteScript::new(script),
        }
    }
}

impl ReadPolicy for ScriptedReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let blocks = read.blocks();
        let choice = self.script.next_byte();
        if choice.is_multiple_of(2) {
            let race = NonZeroU8::new(1 + self.script.next_byte() % 3).unwrap();
            let mut runs: Vec<_> = read.remote_runs().collect();
            if choice & 2 == 0 && !runs.is_empty() {
                // Bridge hits and bypasses only when the race beats every in-flight request.
                let wide = blocks.start.saturating_sub(1)..(blocks.end + 1).min(read.file_blocks());
                if wide.clone().all(|block| {
                    !matches!(read.source(block),
                    Some(BlockSource::InFlight { requests }) if requests >= u32::from(race.get()))
                }) {
                    runs = vec![wide];
                }
            }
            if choice & 8 != 0
                && let Some(last) = runs.last_mut()
                && last.len() > 1
            {
                let end = last.end;
                last.end -= 1;
                runs.push(end - 1..end);
            }
            if choice & 4 != 0 {
                runs.reverse();
            }
            return ReadPlan::new(
                runs.into_iter()
                    .map(|run| PlannedGet::new(run, race))
                    .collect(),
            );
        }
        let starts = blocks.len() as u32 + 2;
        let gets = (0..self.script.next_byte() % 4)
            .map(|_| {
                let start =
                    blocks.start.saturating_sub(1) + u32::from(self.script.next_byte()) % starts;
                let end = start + u32::from(self.script.next_byte()) % 4;
                let race = NonZeroU8::new(self.script.next_byte() % 3 + 1).expect("1 to 3");
                PlannedGet::new(start..end, race)
            })
            .collect();
        ReadPlan::new(gets)
    }

    fn on_io(&self, _event: &IoEvent<'_>) {}
}
