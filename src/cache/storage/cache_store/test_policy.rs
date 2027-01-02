use std::collections::VecDeque;
use std::num::NonZeroU8;

use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::policy::Admit;
use crate::cache::policy::BlockRead;
use crate::cache::policy::BlockSource;
use crate::cache::policy::DiskHit;
use crate::cache::policy::IoEvent;
use crate::cache::policy::LocatedRead;
use crate::cache::policy::MemoryVictim;
use crate::cache::policy::PlacementPolicy;
use crate::cache::policy::PlannedGet;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::ReadPolicy;
use crate::cache::policy::Tier;
use crate::cache::policy::VictimAction;
use crate::io::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Heard {
    MemoryHit(ChunkId),
    DiskHit(ChunkId),
    Remote(BlockKey),
    Widened(BlockKey),
    Admit(Tier, ChunkId, BlockKey),
}

pub(super) struct TestPolicy {
    admit: Mutex<Admit>,
    disk_hit: Mutex<DiskHit>,
    victim_action: Mutex<VictimAction>,
    memory: Mutex<VecDeque<ChunkId>>,
    disk: Mutex<VecDeque<ChunkId>>,
    heard: Mutex<Vec<Heard>>,
}

impl TestPolicy {
    pub(super) fn new() -> Self {
        Self {
            admit: Mutex::new(Admit::Memory),
            disk_hit: Mutex::new(DiskHit::Stay),
            victim_action: Mutex::new(VictimAction::ToDisk),
            memory: Mutex::new(VecDeque::new()),
            disk: Mutex::new(VecDeque::new()),
            heard: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn set_admit(&self, admit: Admit) {
        *self.admit.lock().unwrap() = admit;
    }

    pub(super) fn set_disk_hit(&self, disk_hit: DiskHit) {
        *self.disk_hit.lock().unwrap() = disk_hit;
    }

    pub(super) fn set_victim_action(&self, action: VictimAction) {
        *self.victim_action.lock().unwrap() = action;
    }

    pub(super) fn heard(&self) -> Vec<Heard> {
        self.heard.lock().unwrap().clone()
    }

    pub(super) fn widened_indices(&self) -> Vec<u32> {
        self.heard
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                Heard::Widened(key) => Some(key.index()),
                _ => None,
            })
            .collect()
    }

    pub(super) fn queued(&self, tier: Tier) -> Vec<ChunkId> {
        self.queue(tier).lock().unwrap().iter().copied().collect()
    }

    fn queue(&self, tier: Tier) -> &Mutex<VecDeque<ChunkId>> {
        match tier {
            Tier::Memory => &self.memory,
            Tier::Disk => &self.disk,
        }
    }

    fn hear(&self, heard: Heard) {
        self.heard.lock().unwrap().push(heard);
    }

    fn pop(&self, tier: Tier, count: usize) -> Vec<ChunkId> {
        let mut queue = self.queue(tier).lock().unwrap();
        let count = count.min(queue.len());
        queue.drain(..count).collect()
    }
}

impl PlacementPolicy for TestPolicy {
    fn on_memory_hit(&self, chunk: ChunkId, _read: &BlockRead<'_>) {
        self.hear(Heard::MemoryHit(chunk));
    }

    fn on_disk_hit(&self, chunk: ChunkId, _read: &BlockRead<'_>) -> DiskHit {
        self.hear(Heard::DiskHit(chunk));
        *self.disk_hit.lock().unwrap()
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.hear(if read.asked() {
            Heard::Remote(read.block())
        } else {
            Heard::Widened(read.block())
        });
        *self.admit.lock().unwrap()
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        self.hear(Heard::Admit(tier, chunk, block));
        let mut queue = self.queue(tier).lock().unwrap();
        queue.retain(|&old| old != chunk);
        queue.push_back(chunk);
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        let action = *self.victim_action.lock().unwrap();
        self.pop(Tier::Memory, count)
            .into_iter()
            .map(|chunk| MemoryVictim::new(chunk, action))
            .collect()
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        self.pop(Tier::Disk, count)
    }

    fn occupied_chunks_at_rest(&self, tier: Tier) -> Option<Vec<ChunkId>> {
        // Use the same FIFO for victim selection and occupancy checking; direct evictions can
        // leave a stale superset candidate until that chunk's next admission.
        Some(self.queued(tier))
    }
}

pub(super) struct RacesInFlight;

impl ReadPolicy for RacesInFlight {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let mut gets: Vec<_> = read.remote_runs().map(PlannedGet::once).collect();
        for block in read.blocks() {
            if let Some(BlockSource::InFlight { requests }) = read.source(block) {
                let race = u8::try_from(requests + 1).unwrap();
                gets.push(PlannedGet::new(
                    block..block + 1,
                    NonZeroU8::new(race).unwrap(),
                ));
            }
        }
        ReadPlan::new(gets)
    }

    fn on_io(&self, _event: &IoEvent<'_>) {}
}
