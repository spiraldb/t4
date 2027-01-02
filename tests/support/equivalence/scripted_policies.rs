use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroU8;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::atomic::fence;

use bytes::Bytes;
use t4::__internal::policy::Admit;
use t4::__internal::policy::BlockKey;
use t4::__internal::policy::BlockRead;
use t4::__internal::policy::BlockSource;
use t4::__internal::policy::BlockWrite;
use t4::__internal::policy::ChunkId;
use t4::__internal::policy::DiskHit;
use t4::__internal::policy::FileVersionId;
use t4::__internal::policy::IoEvent;
use t4::__internal::policy::LocatedRead;
use t4::__internal::policy::MemoryVictim;
use t4::__internal::policy::PlacementPolicy;
use t4::__internal::policy::PlannedGet;
use t4::__internal::policy::ReadPlan;
use t4::__internal::policy::ReadPolicy;
use t4::__internal::policy::Tier;
use t4::__internal::policy::TierSizes;
use t4::__internal::policy::VictimAction;
use t4::CacheStats;
use t4_models::BLOCK_SIZE;
use t4_models::ByteScript;

#[derive(Clone, Copy, Debug)]
#[allow(
    dead_code,
    reason = "The fuzz crate only uses scripted spill decisions."
)]
pub(crate) enum SpillMode {
    Never,
    WhenDiskAvailable,
    Scripted,
}

#[derive(Debug, Default)]
pub(crate) struct CacheCounters {
    gets: AtomicU64,
    bytes: AtomicU64,
    last_evicted: AtomicU64,
}

impl CacheCounters {
    pub(crate) fn start_get(&self) {
        self.gets.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn receive(&self, piece: &Bytes) {
        self.bytes.fetch_add(piece.len() as u64, Ordering::Relaxed);
    }

    pub(crate) fn check(
        &self,
        snapshot: impl FnOnce() -> CacheStats,
        policy: Option<&PickableChunks>,
    ) {
        let stats = self.check_evictions(snapshot, policy);
        assert_eq!(
            stats.remote_gets(),
            self.gets.load(Ordering::Relaxed),
            "{stats:?}"
        );
        assert_eq!(
            stats.remote_bytes_read(),
            self.bytes.load(Ordering::Relaxed),
            "{stats:?}"
        );
    }

    pub(super) fn check_evictions(
        &self,
        snapshot: impl FnOnce() -> CacheStats,
        policy: Option<&PickableChunks>,
    ) -> CacheStats {
        match policy {
            Some(policy) => policy.check_evictions(snapshot, &self.last_evicted),
            None => {
                let stats = snapshot();
                let evicted = stats.evicted_blocks();
                assert!(
                    evicted >= self.last_evicted.swap(evicted, Ordering::Relaxed),
                    "{stats:?}"
                );
                stats
            }
        }
    }
}

pub(crate) struct ScriptedPolicy {
    spill: SpillMode,
    sizes: TierSizes,
    script: ByteScript,
    pickable: Arc<PickableChunks>,
}

// Retirement ends a version's lifetime. Each ID can leave a full tier at retirement.
// A returned victim repeats its admission, so only distinct block indices count.
#[derive(Default)]
struct VersionAdmissions {
    path: Option<Vec<u8>>,
    retired: bool,
    memory: BTreeSet<u32>,
    disk: BTreeSet<u32>,
    left_memory: BTreeSet<u32>,
    disk_reads: BTreeSet<u32>,
}

impl VersionAdmissions {
    fn observe(&mut self, path: &[u8]) {
        self.path.get_or_insert_with(|| path.to_vec());
    }

    fn live_at(&self, path: &[u8]) -> bool {
        !self.retired && self.path.as_deref() == Some(path)
    }

    fn retire(&mut self) {
        self.retired = true;
    }

    fn is_retired(&self) -> bool {
        self.retired
    }

    fn disk_len(&self) -> usize {
        self.disk.len()
    }

    fn single_pass_admissions(&self) -> u64 {
        assert!(self.disk_reads.is_empty());
        (self.memory.len() + self.disk.len()) as u64
    }

    fn record_disk_hit(&mut self, index: u32) {
        self.disk_reads.insert(index);
    }

    fn record_admit(&mut self, tier: Tier, index: u32) -> bool {
        match tier {
            Tier::Memory => {
                self.memory.insert(index);
                false
            }
            Tier::Disk => {
                // Only a later disk admission proves that the block left memory.
                // A disk read can race this callback and promote the block first.
                if self.memory.contains(&index) && !self.disk_reads.contains(&index) {
                    self.left_memory.insert(index);
                }
                self.disk.insert(index);
                true
            }
        }
    }

    fn minimum_evictions(&self, stats: CacheStats) -> u64 {
        let memory =
            (self.memory.len() as u64).saturating_sub(stats.memory_capacity_bytes() / BLOCK_SIZE);
        // A promotion or failed read can remove a disk block without a counted eviction.
        let unread = self.disk.difference(&self.disk_reads).count() as u64;
        let disk = unread.saturating_sub(stats.disk_capacity_bytes() / BLOCK_SIZE);
        // A known memory departure can also explain one admission beyond capacity.
        memory.max(self.left_memory.len() as u64) + disk
    }
}

#[derive(Default)]
pub(crate) struct PickableChunks {
    versions: Mutex<BTreeMap<FileVersionId, VersionAdmissions>>,
    disk_admitted: std::sync::Condvar,
    kept_reads: AtomicU64,
    live_picks: AtomicU64,
    memory: Mutex<BTreeMap<u32, FileVersionId>>,
    disk: Mutex<BTreeMap<u32, FileVersionId>>,
}

#[allow(dead_code, reason = "Only the remote properties use these probes.")]
impl PickableChunks {
    pub(crate) fn wait_for_disk_blocks(&self, count: usize) {
        let (versions, _) = self
            .disk_admitted
            .wait_timeout_while(
                self.versions.lock().unwrap(),
                std::time::Duration::from_secs(5),
                |versions| !versions.values().any(|v| v.disk_len() >= count),
            )
            .unwrap();
        assert!(
            versions.values().any(|v| v.disk_len() >= count),
            "expected {count} disk admissions"
        );
    }

    pub(crate) fn check_single_pass(&self, stats: CacheStats) {
        let versions = self.versions.lock().unwrap();
        assert_eq!(versions.len(), 1);
        let version = versions.values().next().unwrap();
        let admissions = version.single_pass_admissions();
        let resident = (stats.memory_used_bytes() + stats.disk_used_bytes()) / BLOCK_SIZE;
        assert!(stats.evicted_blocks() > 0, "{stats:?}");
        assert_eq!(stats.evicted_blocks() + resident, admissions, "{stats:?}");
    }

    pub(crate) fn kept_reads(&self) -> u64 {
        self.kept_reads.load(Ordering::Relaxed)
    }
}

impl PickableChunks {
    pub(super) fn check_evictions(
        &self,
        snapshot: impl FnOnce() -> CacheStats,
        last_evicted: &AtomicU64,
    ) -> CacheStats {
        // Sample admissions before the counters and picks after them. Disk writes can still finish.
        let versions = self.versions.lock().unwrap();
        let stats = snapshot();
        let evicted = stats.evicted_blocks();
        assert!(
            evicted >= last_evicted.swap(evicted, Ordering::Relaxed),
            "{stats:?}"
        );
        fence(Ordering::SeqCst);
        let minimum: u64 = versions.values().map(|v| v.minimum_evictions(stats)).sum();
        // A live pick can still return to the policy or retire before it leaves the tier.
        let picks = self.live_picks();
        assert!(
            (minimum..=picks).contains(&evicted),
            "expected {minimum}..={picks} evictions, got {stats:?}"
        );
        stats
    }

    pub(super) fn live_picks(&self) -> u64 {
        self.live_picks.load(Ordering::Acquire)
    }

    pub(super) fn of(&self, tier: Tier) -> MutexGuard<'_, BTreeMap<u32, FileVersionId>> {
        match tier {
            Tier::Memory => self.memory.lock().unwrap(),
            Tier::Disk => self.disk.lock().unwrap(),
        }
    }

    fn observe(&self, block: BlockKey, path: &[u8]) {
        self.versions
            .lock()
            .unwrap()
            .entry(block.file_version())
            .or_default()
            .observe(path);
    }

    fn observe_write(&self, write: &BlockWrite<'_>) {
        // The cache commits the version before it asks where to place its blocks.
        let mut versions = self.versions.lock().unwrap();
        let current = write.block().file_version();
        for (&id, version) in versions.iter_mut() {
            if id != current && version.live_at(write.path()) {
                version.retire();
            }
        }
        versions.entry(current).or_default().observe(write.path());
    }

    pub(super) fn versions_at(&self, path: &[u8]) -> Vec<FileVersionId> {
        self.versions
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(&id, version)| version.live_at(path).then_some(id))
            .collect()
    }

    pub(super) fn retire(&self, ids: &[FileVersionId]) {
        let mut versions = self.versions.lock().unwrap();
        for id in ids {
            versions.get_mut(id).unwrap().retire();
        }
    }

    pub(super) fn pick(
        &self,
        tier: Tier,
        count: usize,
        chunks: u32,
        script: &ByteScript,
    ) -> Vec<ChunkId> {
        let mut admitted = self.of(tier);
        let versions = self.versions.lock().unwrap();
        (0..count)
            .map(|_| {
                let byte = script.next_byte();
                let index = if byte < 0xC0 && !admitted.is_empty() {
                    *admitted
                        .keys()
                        .nth(usize::from(byte) % admitted.len())
                        .unwrap()
                } else {
                    u32::from(byte) % chunks
                };
                // The script can name an empty slot or repeat a stale pick.
                // Only a new admission can make that slot eligible again.
                if let Some(id) = admitted.remove(&index)
                    && !versions[&id].is_retired()
                {
                    self.live_picks.fetch_add(1, Ordering::Release);
                }
                ChunkId::new(index)
            })
            .collect()
    }

    pub(super) fn record_disk_hit(&self, block: BlockKey) {
        self.versions
            .lock()
            .unwrap()
            .entry(block.file_version())
            .or_default()
            .record_disk_hit(block.index());
    }

    pub(super) fn record_kept_read(&self) {
        self.kept_reads.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn record_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        let mut admitted = self.of(tier);
        admitted.insert(chunk.index(), block.file_version());
        let mut versions = self.versions.lock().unwrap();
        let version = versions.entry(block.file_version()).or_default();
        if version.record_admit(tier, block.index()) {
            self.disk_admitted.notify_all();
        }
    }
}

impl ScriptedPolicy {
    pub(crate) fn new(
        sizes: TierSizes,
        script: Vec<u8>,
        pickable: Arc<PickableChunks>,
        spill: SpillMode,
    ) -> Self {
        Self {
            spill,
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
            Tier::Memory => self.sizes.memory_chunks(),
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
        let wanted = match self.next_byte() {
            0..32 => 0,
            byte => usize::from(byte)
                .checked_rem(count)
                .map_or(0, |extra| 1 + extra),
        };
        self.pickable.pick(tier, wanted, tier_chunks, &self.script)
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
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.heard(Tier::Memory, chunk);
        self.pickable.observe(read.block(), read.path());
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.heard(Tier::Disk, chunk);
        self.pickable.observe(read.block(), read.path());
        self.pickable.record_disk_hit(read.block());
        if self.next_byte().is_multiple_of(2) {
            DiskHit::Stay
        } else {
            DiskHit::Promote
        }
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.pickable.observe(read.block(), read.path());
        let admit = self.next_admit();
        if admit != Admit::Bypass {
            self.pickable.record_kept_read();
        }
        admit
    }

    fn on_write(&self, write: &BlockWrite<'_>) -> Admit {
        self.pickable.observe_write(write);
        self.next_admit()
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        self.heard(tier, chunk);
        self.pickable.record_admit(tier, chunk, block);
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        assert_ne!(self.sizes.memory_chunks(), 0);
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
        self.sizes.disk_chunks().is_some()
            && match self.spill {
                SpillMode::Never => false,
                SpillMode::WhenDiskAvailable => true,
                SpillMode::Scripted => self.next_byte().is_multiple_of(2),
            }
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
