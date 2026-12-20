#![no_main]

//! A read may answer a version written over behind the cache's back: the cache may still trust
//! it (`doc/03-cache.md`, decision 11).

use std::collections::BTreeSet;
use std::num::NonZeroU8;
use std::ops::Range;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::future::join_all;
use libfuzzer_sys::fuzz_target;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutPayload};
use pollster::block_on;
use t4::T4Caching;
use t4::policy::{
    Admit, BlockKey, BlockRead, ChunkId, DiskHit, IoEvent, LocatedRead, MemoryVictim,
    PlacementPolicy, PlannedGet, ReadPlan, ReadPolicy, Tier, TierSizes, VictimAction,
};
use t4_models::{
    BLOCK_SIZE, ByteRange, ByteScript, FileName, ObjectContent, Op, PolicyChoice, ReadOutcome,
    ReadRequest, ReadsChoice, ReferenceStore, Scenario, TierConfig,
};
use tempfile::TempDir;

fuzz_target!(|scenario: Scenario| {
    if let Some(mut harness) = Harness::new(&scenario) {
        block_on(harness.run(scenario.operations()));
    }
});

struct StoreAdapter;

impl StoreAdapter {
    fn path(file: FileName) -> Path {
        Path::from(file.path_str())
    }

    fn payload(content: ObjectContent) -> PutPayload {
        PutPayload::from(Bytes::from(content.whole_bytes()))
    }

    fn get_range(range: &ByteRange) -> Option<GetRange> {
        match range {
            ByteRange::Full => None,
            ByteRange::Bounded(bounds) => Some(GetRange::Bounded(bounds.clone())),
            ByteRange::Offset(offset) => Some(GetRange::Offset(*offset)),
            ByteRange::Suffix(suffix) => Some(GetRange::Suffix(*suffix)),
        }
    }

    async fn read(request: &ReadRequest, store: &dyn ObjectStore) -> ReadOutcome<Bytes> {
        let options = GetOptions {
            range: Self::get_range(request.range()),
            ..GetOptions::default()
        };
        let Ok(got) = store.get_opts(&Self::path(request.file()), options).await else {
            return ReadOutcome::Failed;
        };
        let range = got.range.clone();
        match got.bytes().await {
            Ok(bytes) => ReadOutcome::Bytes { range, bytes },
            Err(_) => ReadOutcome::Failed,
        }
    }
}

struct Harness {
    dir: TempDir,
    config: TierConfig,
    store: Arc<InMemory>,
    cache: Option<T4Caching>,
    model: ReferenceStore,
    pickable: Option<Arc<PickableChunks>>,
}

impl Harness {
    const MOST_WAIT: Duration = Duration::from_millis(512);

    /// `None` where io_uring isn't allowed.
    fn new(scenario: &Scenario) -> Option<Self> {
        let mut harness = Self {
            dir: tempfile::tempdir().unwrap(),
            config: scenario.config().clone(),
            store: Arc::new(InMemory::new()),
            cache: None,
            model: ReferenceStore::new(),
            pickable: None,
        };
        match harness.build() {
            Ok(()) => Some(harness),
            Err(t4::Error::Io(error))
                if matches!(error.raw_os_error(), Some(libc::EPERM | libc::ENOSYS)) =>
            {
                None
            }
            Err(error) => panic!("building the cache failed: {error}"),
        }
    }

    /// A build refused for want of threads or io_uring rings, which the kernel retires a while
    /// after the last cache drops, is tried again for about a second: a fork run's workers start
    /// out building caches thousands of times a second.
    fn build(&mut self) -> t4::Result<()> {
        let mut wait = Duration::from_millis(1);
        loop {
            match self.build_once() {
                Err(t4::Error::Io(error))
                    if Self::short_of_resources(&error) && wait <= Self::MOST_WAIT =>
                {
                    std::thread::sleep(wait);
                    wait *= 2;
                }
                built => return built,
            }
        }
    }

    fn short_of_resources(error: &std::io::Error) -> bool {
        matches!(
            error.raw_os_error(),
            Some(libc::EAGAIN | libc::ENOMEM | libc::EMFILE | libc::ENFILE)
        )
    }

    fn build_once(&mut self) -> t4::Result<()> {
        let config = &self.config;
        let builder = config
            .disk_files()
            .indices()
            .iter()
            .fold(
                T4Caching::builder(Arc::clone(&self.store) as Arc<dyn ObjectStore>),
                |builder, &file| {
                    let path = self.dir.path().join(format!("cache{file}"));
                    builder.with_disk_file(path, (config.disk_blocks() + file) * BLOCK_SIZE)
                },
            )
            .with_log_file(
                self.dir
                    .path()
                    .join(format!("cache{}.log", config.disk_files().primary())),
            )
            .with_memory_capacity(config.memory_blocks() * BLOCK_SIZE)
            .with_queue_depth(config.queue_depth())
            // So the cache files can be on tmpfs (`fuzz/README.md`).
            .with_direct_io(false);
        let builder = match config.reads() {
            ReadsChoice::Default => builder,
            ReadsChoice::Scripted(script) => builder.with_read_policy(ScriptedReads {
                script: ByteScript::new(script.clone()),
            }),
        };
        let (builder, pickable) = match config.policy() {
            PolicyChoice::Clock => (builder, None),
            PolicyChoice::Scripted(script) => {
                let script = script.clone();
                let pickable = Arc::new(PickableChunks::default());
                let shared = Arc::clone(&pickable);
                let builder = builder
                    .with_placement_policy(move |sizes| ScriptedPolicy::new(sizes, script, shared));
                (builder, Some(pickable))
            }
        };
        self.cache = Some(builder.build()?);
        self.pickable = pickable;
        Ok(())
    }

    fn cache(&self) -> &T4Caching {
        self.cache
            .as_ref()
            .expect("a cache, but while it is built again")
    }

    async fn run(&mut self, operations: &[Op]) {
        for operation in operations {
            self.apply(operation).await;
            self.check_model().await;
            self.learn_versions().await;
            let in_use = self.at_rest(operation);
            self.check_policy_can_pick(&in_use, operation);
            self.check_what_a_kill_keeps(operation).await;
        }
    }

    /// A read after an operation sees the store as it is then, so this learns every version
    /// the cache can name.
    async fn learn_versions(&mut self) {
        let current_files: Vec<FileName> = self
            .model
            .files()
            .filter_map(|(file, state)| state.current().map(|_| file))
            .collect();
        for file in current_files {
            let meta = self.store.head(&StoreAdapter::path(file)).await.unwrap();
            let e_tag = meta.e_tag.expect("the store gives each version an e-tag");
            self.model.bind_current_etag(file, e_tag);
        }
    }

    /// Each block a build after a kill now would serve from disk is the block's own.
    async fn check_what_a_kill_keeps(&self, after: &Op) {
        let model = &self.model;
        let expected = |path: &[u8], e_tag: &str, size: u64, range: Range<u64>| {
            model
                .expected_version_bytes(path, e_tag, size, range)
                .map(Bytes::from)
        };
        if let Err(error) = self.cache().check_what_a_kill_keeps(&expected).await {
            panic!("after {after:?}, a build after a kill: {error}");
        }
    }

    /// Retries: a read given up on may leave I/O in flight, holding its chunks until it's done.
    fn at_rest(&self, after: &Op) -> Vec<(Tier, ChunkId)> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match self.cache().check_at_rest() {
                Ok(in_use) => return in_use,
                Err(error) if Instant::now() > deadline => {
                    panic!("after {after:?}, the cache is out of step: {error}")
                }
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
    }

    /// The cache gives each victim it doesn't free back to the policy.
    fn check_policy_can_pick(&self, in_use: &[(Tier, ChunkId)], after: &Op) {
        let Some(pickable) = &self.pickable else {
            return;
        };
        for &(tier, chunk) in in_use {
            assert!(
                pickable.of(tier).contains(&chunk.index()),
                "after {after:?}, {chunk:?} in {tier:?} holds a block the policy can't pick"
            );
        }
    }

    async fn apply(&mut self, operation: &Op) {
        match *operation {
            Op::Put { file, size } => {
                let content = self.model.next_content(size);
                self.cache()
                    .put(&StoreAdapter::path(file), StoreAdapter::payload(content))
                    .await
                    .unwrap();
                self.model.write_through(file, Some(content));
            }
            Op::PutMultipart { file, size } => {
                let content = self.model.next_content(size);
                let bytes = Bytes::from(content.whole_bytes());
                let half = bytes.len() / 2;
                let mut upload = self
                    .cache()
                    .put_multipart(&StoreAdapter::path(file))
                    .await
                    .unwrap();
                upload.put_part(bytes.slice(..half).into()).await.unwrap();
                upload.put_part(bytes.slice(half..).into()).await.unwrap();
                upload.complete().await.unwrap();
                self.model.write_through(file, Some(content));
            }
            Op::PutBehind { file, size } => {
                let content = self.model.next_content(size);
                self.store
                    .put(&StoreAdapter::path(file), StoreAdapter::payload(content))
                    .await
                    .unwrap();
                self.model.write_behind(file, Some(content));
            }
            Op::Delete { file } => {
                self.cache()
                    .delete(&StoreAdapter::path(file))
                    .await
                    .unwrap();
                self.model.write_through(file, None);
            }
            Op::DeleteBehind { file } => {
                self.store.delete(&StoreAdapter::path(file)).await.unwrap();
                self.model.write_behind(file, None);
            }
            Op::Copy { from, to } => {
                let copied = self
                    .cache()
                    .copy(&StoreAdapter::path(from), &StoreAdapter::path(to))
                    .await;
                assert!(
                    self.model.apply_copy(from, to, copied.is_ok()),
                    "{copied:?}"
                );
            }
            Op::Rename { from, to } => {
                let renamed = self
                    .cache()
                    .rename(&StoreAdapter::path(from), &StoreAdapter::path(to))
                    .await;
                assert!(
                    self.model.apply_rename(from, to, renamed.is_ok()),
                    "{renamed:?}"
                );
            }
            Op::Head { file } => {
                let size = self
                    .cache()
                    .head(&StoreAdapter::path(file))
                    .await
                    .ok()
                    .map(|meta| meta.size);
                assert!(
                    self.model.allows_head_size(file, size),
                    "{file:?}: head says {size:?}, the model {:?}",
                    self.model.file(file)
                );
            }
            Op::Get(ref read) => {
                let answer = StoreAdapter::read(read, self.cache()).await;
                self.check_answer(read, &answer);
            }
            Op::GiveUp { ref read, polls } => {
                let mut answer = pin!(StoreAdapter::read(read, self.cache()));
                let mut cx = Context::from_waker(Waker::noop());
                for _ in 0..polls {
                    if let Poll::Ready(answer) = answer.as_mut().poll(&mut cx) {
                        self.check_answer(read, &answer);
                        break;
                    }
                }
            }
            Op::Restart { ref on } | Op::Kill { ref on } => {
                if matches!(operation, Op::Kill { .. }) {
                    self.cache().abandon_persistence();
                }
                // Dropped first, so its files' lock is free for the rebuild.
                self.cache = None;
                if let Some(on) = on {
                    self.config.set_disk_files(on.clone());
                }
                self.build().unwrap();
                self.model.restart();
            }
            Op::GetAtOnce(ref reads) => {
                let answers = join_all(
                    reads
                        .iter()
                        .map(|read| StoreAdapter::read(read, self.cache())),
                )
                .await;
                for (read, answer) in reads.iter().zip(&answers) {
                    self.check_answer(read, answer);
                }
            }
        }
    }

    fn check_answer(&self, read: &ReadRequest, answer: &ReadOutcome<Bytes>) {
        assert!(
            self.model.allows_path_read(read, answer),
            "{read:?} answered {answer:?}; the model: {:?}",
            self.model.file(read.file())
        );
    }

    /// The harness's own check, so any other failure is the cache's.
    async fn check_model(&self) {
        for (file, state) in self.model.files() {
            let path = StoreAdapter::path(file);
            let size = self.store.head(&path).await.ok().map(|meta| meta.size);
            assert_eq!(size, state.current().map(ObjectContent::size), "{path}");
        }
    }
}

struct ScriptedPolicy {
    sizes: TierSizes,
    script: ByteScript,
    pickable: Arc<PickableChunks>,
}

#[derive(Default)]
struct PickableChunks {
    memory: Mutex<BTreeSet<u32>>,
    disk: Mutex<BTreeSet<u32>>,
}

impl PickableChunks {
    fn of(&self, tier: Tier) -> MutexGuard<'_, BTreeSet<u32>> {
        match tier {
            Tier::Memory => self.memory.lock().unwrap(),
            Tier::Disk => self.disk.lock().unwrap(),
        }
    }
}

impl ScriptedPolicy {
    fn new(sizes: TierSizes, script: Vec<u8>, pickable: Arc<PickableChunks>) -> Self {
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
                    ChunkId::new(u32::from(byte) % self.chunk_count(tier))
                }
            })
            .collect()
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
        match self.next_byte() % 3 {
            0 => Admit::Memory,
            1 => Admit::Disk,
            _ => Admit::Discard,
        }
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
}

/// Many of its plans are ones the cache must refuse: `LocatedRead::accepts` is under test.
struct ScriptedReads {
    script: ByteScript,
}

impl ReadPolicy for ScriptedReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let blocks = read.blocks();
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
