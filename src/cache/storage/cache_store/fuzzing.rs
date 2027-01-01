#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
#![expect(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "An unexpected result fails the scenario."
)]
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::path::Path;

use arbitrary::Arbitrary;
use arbitrary::Unstructured;

use super::ObjectCache;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::FileVersionId;
use crate::cache::policy::ClockPolicy;
use crate::cache::policy::PlacementPolicy;
use crate::cache::policy::Tier;
use crate::cache::storage::CacheFiles;
use crate::cache::storage::FileVersion;
use crate::cache::storage::cache_file_owner::CacheFileOwner;
use crate::cache::storage::chunks::ChunkTable;
use crate::cache::storage::index::BlockTable;
use crate::cache::storage::index::Location;
use crate::cache::storage::index::PathTable;
use crate::cache::storage::persistence::CommittedLogPrefixes;
use crate::cache::storage::persistence::LogBase;
use crate::cache::storage::persistence::LogMutation;
use crate::cache::storage::persistence::PersistenceLog;
use crate::cache::storage::persistence::VersionOnDisk;
use crate::io::file_system::FileSystem;
use crate::io::io_worker::IoWorker;
use crate::io::sync::Arc;
use crate::sim::Simulation;

#[doc(hidden)]
#[derive(Debug)]
pub struct FuzzedLogBase {
    body: Vec<u8>,
}

#[doc(hidden)]
pub struct FuzzedVersion {
    id: u64,
    size: u64,
    path: Vec<u8>,
    e_tag: String,
    blocks: Vec<(u32, u32)>,
}

impl FuzzedVersion {
    /// `blocks` are (block number, chunk number) pairs.
    pub fn new(id: u64, size: u64, path: Vec<u8>, e_tag: String, blocks: Vec<(u32, u32)>) -> Self {
        Self {
            id,
            size,
            path,
            e_tag,
            blocks,
        }
    }

    fn on_disk(self) -> VersionOnDisk {
        let id = FileVersionId::new(self.id % FileVersionId::LIMIT);
        let version = FileVersion::named(id, self.size).expect("a size a cache holds");
        let blocks = self
            .blocks
            .into_iter()
            .map(|(index, chunk)| (index, ChunkId::new(chunk)))
            .collect();
        VersionOnDisk::new(self.path.into(), self.e_tag.into(), version, blocks)
    }
}

impl FuzzedLogBase {
    const DISK_CHUNKS: NonZeroU32 = NonZeroU32::new(8).unwrap();

    /// `body` follows a valid header.
    pub fn new(body: &[u8]) -> Self {
        Self {
            body: body.to_vec(),
        }
    }

    pub fn of_versions(next_id: u64, versions: Vec<FuzzedVersion>) -> Self {
        let versions = versions.into_iter().map(FuzzedVersion::on_disk).collect();
        Self {
            body: LogBase::new(next_id, versions).fuzzed_body(Self::DISK_CHUNKS.get()),
        }
    }

    pub fn check(&self) {
        if let Some(base) = LogBase::fuzzed(&self.body, Self::DISK_CHUNKS.get()) {
            Self::verify_restored(&base);
        }
    }

    /// Exercise the tables behind the disk tier without an I/O worker or a disk writer.
    /// The log_records target also checks the full ObjectCache restore path.
    fn verify_restored(base: &LogBase) {
        let capacity = NonZeroUsize::new(Self::DISK_CHUNKS.get() as usize).unwrap();
        let paths = PathTable::with_capacity(capacity);
        let blocks = BlockTable::new();
        let chunks = ChunkTable::new(Self::DISK_CHUNKS.get());
        let policy = ClockPolicy::new(NonZeroU32::MIN, Self::DISK_CHUNKS);
        base.restore_paths(&paths);
        paths.check_at_rest().unwrap();
        let mut count = 0;
        for entry in base.versions() {
            let version = entry.version();
            assert_eq!(paths.known_size(entry.path(), None), Some(version.size()));
            for &(index, chunk) in entry.blocks() {
                let key = BlockKey::new(version.id(), index);
                chunks.restore(chunk, key);
                assert!(blocks.install(key, None, Location::Disk(chunk)));
                policy.on_admit(Tier::Disk, chunk, key);
                count += 1;
            }
        }
        let mut owners = chunks.blocks_at_rest().unwrap();
        let occupied = policy.occupied_chunks_at_rest(Tier::Disk).unwrap();
        assert_eq!(occupied.len(), count);
        for chunk in occupied {
            let key = owners[chunk.index() as usize].take().unwrap();
            assert_eq!(blocks.get(key), Some(Location::Disk(chunk)));
        }
        assert!(owners.iter().all(Option::is_none));
        assert_eq!(blocks.entries().len(), count);

        for cap in 1..base.versions().len().min(3) {
            let bounded = PathTable::with_capacity(NonZeroUsize::new(cap).unwrap());
            base.restore_paths(&bounded);
            bounded.check_at_rest().unwrap();
            let overflow = base.versions().len() - cap;
            for (idx, entry) in base.versions().iter().enumerate() {
                let expected = (idx >= overflow).then_some(entry.version().size());
                assert_eq!(bounded.known_size(entry.path(), None), expected);
            }
        }
    }
}

#[doc(hidden)]
#[derive(Debug)]
pub enum FuzzedLogEntry {
    Path {
        id: u64,
        size: u64,
        path: Vec<u8>,
        e_tag: String,
    },
    Add {
        version: u64,
        index: u32,
        chunk: u32,
    },
    Free {
        chunk: u32,
    },
}

#[doc(hidden)]
pub struct FuzzedLogRecords {
    chunks: NonZeroU32,
    source: LogRecordSource,
    mutations: Vec<LogMutation>,
}

impl std::fmt::Debug for FuzzedLogRecords {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FuzzedLogRecords")
            .field("chunks", &self.chunks)
            .field("source", &self.source)
            .field("mutation_count", &self.mutations.len())
            .finish()
    }
}

#[derive(Debug)]
enum LogRecordSource {
    Raw(Vec<u8>),
    AfterHeader(Vec<u8>),
    AfterBase(Vec<u8>),
    Batches {
        base: Option<LogBase>,
        batches: Vec<Vec<FuzzedLogEntry>>,
    },
}

impl FuzzedLogRecords {
    const CHUNK_COUNTS: [u32; 4] = [8, 64, 65, 130];
    /// `MAGIC` (8) + `FORMAT` (4) + `BootId` (16).
    const LOG_HEADER_LEN: usize = 28;

    pub fn raw(bytes: Vec<u8>) -> Self {
        Self {
            chunks: FuzzedLogBase::DISK_CHUNKS,
            source: LogRecordSource::Raw(bytes),
            mutations: Vec::new(),
        }
    }

    pub fn after_header(tail: Vec<u8>) -> Self {
        Self {
            chunks: FuzzedLogBase::DISK_CHUNKS,
            source: LogRecordSource::AfterHeader(tail),
            mutations: Vec::new(),
        }
    }

    pub fn after_base(tail: Vec<u8>) -> Self {
        Self {
            chunks: FuzzedLogBase::DISK_CHUNKS,
            source: LogRecordSource::AfterBase(tail),
            mutations: Vec::new(),
        }
    }

    pub fn of_batches(batches: Vec<Vec<FuzzedLogEntry>>) -> Self {
        Self {
            chunks: FuzzedLogBase::DISK_CHUNKS,
            source: LogRecordSource::Batches {
                base: None,
                batches,
            },
            mutations: Vec::new(),
        }
    }

    pub fn of_base_and_batches(
        next_id: u64,
        versions: Vec<FuzzedVersion>,
        batches: Vec<Vec<FuzzedLogEntry>>,
    ) -> Self {
        let versions = versions.into_iter().map(FuzzedVersion::on_disk).collect();
        Self {
            chunks: FuzzedLogBase::DISK_CHUNKS,
            source: LogRecordSource::Batches {
                base: Some(LogBase::new(next_id, versions)),
                batches,
            },
            mutations: Vec::new(),
        }
    }

    pub fn with_bit_flip(mut self, offset: usize, bit: u8) -> Self {
        self.mutations.push(LogMutation::BitFlip { offset, bit });
        self
    }

    pub fn with_zero_run(mut self, offset: usize, len: usize) -> Self {
        self.mutations.push(LogMutation::ZeroRun { offset, len });
        self
    }

    pub fn with_truncate(mut self, len: usize) -> Self {
        self.mutations.push(LogMutation::Truncate { len });
        self
    }

    pub fn with_trailing_bytes(mut self, bytes: Vec<u8>) -> Self {
        self.mutations.push(LogMutation::AppendRaw(bytes));
        self
    }

    pub fn check(&self) {
        self.check_with(false);
    }

    pub fn check_valid_multi_record(&self) {
        self.check_with(true);
    }

    fn verify_cache_restore(&self, sim: Simulation, base: &LogBase) {
        let file = sim
            .file_system()
            .open_cache_file(Path::new("cache"), false)
            .unwrap();
        let io = IoWorker::new(NonZeroU32::MIN, vec![file]).unwrap();
        let disk = CacheFiles::on(io, NonZeroU32::MIN, self.chunks.get()).unwrap();
        let epoch = sim.core().process_epoch();
        let cache = ObjectCache::open(
            NonZeroU32::MIN,
            Some(disk),
            Arc::new(ClockPolicy::new(NonZeroU32::MIN, self.chunks)),
            None,
            sim.clock(),
            Some((sim, epoch)),
        )
        .unwrap();
        let in_use = cache
            .restore_and_check(base)
            .unwrap_or_else(|error| panic!("{base:?} taken back: {error}"));
        let blocks: usize = base
            .versions()
            .iter()
            .map(|version| version.blocks().len())
            .sum();
        assert_eq!(in_use.len(), blocks, "{base:?} taken back: {in_use:?}");
        assert!(in_use.iter().all(|&(tier, _)| tier == Tier::Disk));
        for version in base.versions() {
            let size = version.version().size();
            assert_eq!(cache.known_size(version.path(), None), Some(size));
        }
    }

    fn check_with(&self, require_valid_multi_record: bool) {
        let sim = Simulation::new(0);
        let file_system = sim.file_system();
        let cache_path = Path::new("cache");
        let log_path = Path::new("cache.log");
        let file = file_system
            .open_cache_file(cache_path, false)
            .expect("a cache file");
        CacheFileOwner::new([1; 16])
            .claim(std::slice::from_ref(&file))
            .expect("claim cache file");
        let log = PersistenceLog::at(
            &file_system,
            log_path,
            std::slice::from_ref(&file),
            self.chunks.get(),
        )
        .expect("open persistence log")
        .expect("stable simulated file identities");

        let log = log.with_max_log_bytes(std::num::NonZeroU64::MIN);
        let (mut bytes, oracle) = match &self.source {
            LogRecordSource::Raw(raw) => (raw.clone(), None),
            LogRecordSource::AfterHeader(tail) => {
                log.rebase(None).expect("rebase empty log");
                let mut header = file_system.read(log_path).expect("read log header");
                header.truncate(Self::LOG_HEADER_LEN);
                header.extend_from_slice(tail);
                (header, None)
            }
            LogRecordSource::AfterBase(tail) => {
                log.rebase(None).expect("rebase empty log");
                let mut raw = file_system.read(log_path).expect("read log base");
                raw.extend_from_slice(tail);
                (raw, None)
            }
            LogRecordSource::Batches { base, batches } => {
                let oracle = StructuredOracle::record(
                    &file_system,
                    log_path,
                    &log,
                    base.as_ref(),
                    batches,
                    self.chunks.get(),
                );
                let bytes = oracle.original_bytes.clone();
                (bytes, Some(oracle))
            }
        };

        if require_valid_multi_record {
            let recorded = oracle.as_ref().expect("structured multi-record oracle");
            let count = recorded.prefixes.valid_appended_records();
            assert!(
                count.is_some_and(|records| records >= 2),
                "expected valid multi-record log before mutation, got {count:?}"
            );
            let mut state = recorded
                .final_state
                .clone()
                .expect("valid multi-record final state");
            state.check_compaction(&log);
            state.check_torn_tail(&log, &file_system, log_path);
        }

        for mutation in &self.mutations {
            mutation.apply(&mut bytes);
        }
        file_system.write(log_path, &bytes).expect("write log");

        let replayed = log.replay();
        if let Some(oracle) = &oracle {
            let single_bit_flip =
                matches!(self.mutations.as_slice(), [LogMutation::BitFlip { .. }]);
            // Raw bytes can append a new valid record. Damage alone must preserve a prefix.
            if let Some(state) = &replayed
                && !self
                    .mutations
                    .iter()
                    .any(|m| matches!(m, LogMutation::AppendRaw(_)))
            {
                assert!(
                    oracle.prefixes.contains_state(state),
                    "replay invented a state"
                );
            }
            oracle.prefixes.verify_replay(
                &oracle.original_bytes,
                &bytes,
                single_bit_flip,
                replayed.as_ref(),
            );
        }
        let Some(base) = replayed else {
            return;
        };
        log.rebase(Some(&base)).expect("rebase replayed base");
        assert_eq!(
            log.replay().as_ref(),
            Some(&base),
            "{base:?} did not round-trip through rebase and replay"
        );
        if !base.versions().is_empty() {
            let state = LogOracle::from_base(Some(&base), self.chunks.get()).unwrap();
            for capacity in 1..=base.versions().len().min(2) {
                let paths = PathTable::with_capacity(NonZeroUsize::new(capacity).unwrap());
                base.restore_paths(&paths);
                let overflow = base.versions().len() - capacity;
                for (idx, entry) in base.versions().iter().enumerate() {
                    assert_eq!(paths.contains_id(entry.version().id()), idx >= overflow);
                }
                state.check_paths(&log, &paths);
            }
        }
        drop((log, file));
        self.verify_cache_restore(sim, &base);
    }
}

#[derive(Clone)]
struct LogOracle {
    next_id: u64,
    chunk_count: u32,
    versions: BTreeMap<u64, (Box<str>, FileVersion)>,
    paths: BTreeMap<Box<[u8]>, u64>,
    chunks: BTreeMap<u32, (u64, u32)>,
}

impl LogOracle {
    fn from_base(base: Option<&LogBase>, chunk_count: u32) -> Option<Self> {
        let empty = LogBase::new(0, Vec::new());
        let base = base.unwrap_or(&empty);
        if base.next_id() > FileVersionId::LIMIT {
            return None;
        }
        let mut versions = BTreeMap::new();
        let mut paths = BTreeMap::new();
        let mut chunks = BTreeMap::new();
        let mut seen_blocks = HashSet::new();
        let mut last_path: Option<&[u8]> = None;
        for entry in base.versions() {
            let id = entry.version().id().get();
            let size = entry.version().size();
            if id >= base.next_id()
                || versions.contains_key(&id)
                || entry.path().len() > PathTable::MAX_PATH_LEN
                || entry.e_tag().len() > PathTable::MAX_ETAG_LEN
                || last_path.is_some_and(|prev| prev >= entry.path())
                || entry.blocks().is_empty()
            {
                return None;
            }
            last_path = Some(entry.path());
            let mut last_index: Option<u32> = None;
            for &(index, chunk) in entry.blocks() {
                if last_index.is_some_and(|prev| prev >= index)
                    || index >= BlockKey::INDEX_LIMIT
                    || u64::from(index) * BLOCK_SIZE_U64 >= size
                    || chunk.index() >= chunk_count
                    || !seen_blocks.insert((id, index))
                    || chunks.insert(chunk.index(), (id, index)).is_some()
                {
                    return None;
                }
                last_index = Some(index);
            }
            let path: Box<[u8]> = entry.path().into();
            paths.insert(path, id);
            versions.insert(id, (entry.e_tag().into(), entry.version()));
        }
        Some(Self {
            next_id: base.next_id(),
            chunk_count,
            versions,
            paths,
            chunks,
        })
    }

    fn apply(&mut self, entry: &FuzzedLogEntry) -> bool {
        match entry {
            FuzzedLogEntry::Path {
                id,
                size,
                path,
                e_tag,
            } => {
                let id = FileVersionId::new(id % FileVersionId::LIMIT);
                let Some(version) = FileVersion::named(id, *size) else {
                    return true;
                };
                let id = version.id().get();
                if path.len() > PathTable::MAX_PATH_LEN
                    || e_tag.len() > PathTable::MAX_ETAG_LEN
                    || self.versions.contains_key(&id)
                {
                    return false;
                }
                self.next_id = self.next_id.max(id + 1);
                let path: Box<[u8]> = path.as_slice().into();
                self.paths.insert(path, id);
                self.versions.insert(id, (e_tag.as_str().into(), version));
                true
            }
            FuzzedLogEntry::Add {
                version,
                index,
                chunk,
            } => {
                let version = version % FileVersionId::LIMIT;
                let index = index % BlockKey::INDEX_LIMIT;
                let Some((_, file_version)) = self.versions.get(&version) else {
                    return false;
                };
                if u64::from(index) * BLOCK_SIZE_U64 >= file_version.size()
                    || *chunk >= self.chunk_count
                    || self.chunks.contains_key(chunk)
                    || self.chunks.values().any(|&pair| pair == (version, index))
                {
                    return false;
                }
                self.chunks.insert(*chunk, (version, index));
                true
            }
            FuzzedLogEntry::Free { chunk } => self.chunks.remove(chunk).is_some(),
        }
    }

    fn check_paths(&self, log: &PersistenceLog, paths: &PathTable) {
        use crate::cache::storage::PathRetirement;
        let changes = log.changes();
        let mut live: Vec<_> = self
            .versions
            .values()
            .map(|(_, version)| version.id())
            .filter(|&id| paths.contains_id(id))
            .collect();
        for (path, id) in &self.paths {
            let (tag, version) = &self.versions[id];
            let size = version.size();
            let wrong_tag = format!("{tag}#");
            assert_eq!(changes.adopt_matching(paths, path, tag, size ^ 1), None);
            assert_eq!(changes.adopt_matching(paths, path, &wrong_tag, size), None);
            let (adopted, evicted) = changes.adopt_matching(paths, path, tag, size).unwrap();
            assert_eq!(adopted, *version);
            if let Some(victim) = evicted {
                assert_eq!(live.len(), paths.capacity().get());
                assert!(!paths.contains_id(victim));
                live.swap_remove(live.iter().position(|&id| id == victim).unwrap());
            }
            if !live.contains(&version.id()) {
                live.push(version.id());
            }
            assert!(live.len() <= paths.capacity().get());
            assert!(live.iter().all(|&id| paths.contains_id(id)));
            assert!(paths.contains_id(version.id()));
            assert_eq!(paths.find(path, tag, size), Some(*version));

            let collect = |scope: PathRetirement<'_>| {
                let mut retired = Vec::new();
                changes.collect_path_with(path, scope, |id| retired.push(id));
                retired
            };
            assert_eq!(collect(PathRetirement::OnlyETag(tag)), [version.id()]);
            assert!(collect(PathRetirement::OnlyETag(&wrong_tag)).is_empty());
            assert!(collect(PathRetirement::ExceptETag(tag)).is_empty());
            assert_eq!(
                collect(PathRetirement::ExceptETag(&wrong_tag)),
                [version.id()]
            );
            assert!(collect(PathRetirement::ExceptVersion { e_tag: tag, size }).is_empty());
            assert_eq!(
                collect(PathRetirement::ExceptVersion {
                    e_tag: tag,
                    size: size ^ 1,
                }),
                [version.id()]
            );
            assert_eq!(
                collect(PathRetirement::ExceptVersion {
                    e_tag: &wrong_tag,
                    size,
                }),
                [version.id()]
            );
            assert_eq!(collect(PathRetirement::All), [version.id()]);
        }
        paths.check_at_rest().unwrap();
    }

    fn check_compaction(&mut self, log: &PersistenceLog) {
        let paths = PathTable::with_capacity(NonZeroUsize::MIN);
        let before = self.snapshot();
        assert_eq!(log.replay().as_ref(), Some(&before));
        before.restore_paths(&paths);
        let bumped_next = (before.next_id() + 5).min(FileVersionId::LIMIT);
        paths.resume_ids_at(bumped_next);
        self.next_id = self.next_id.max(bumped_next);

        // The base size sets a lower bound on the trigger, even with a one-byte cap.
        if !log.compact_if_needed(&paths).unwrap() {
            self.append_path_only(log, b"pad", "x".repeat(1024));
            assert!(log.compact_if_needed(&paths).unwrap());
        }
        let compacted = self.snapshot();
        assert_eq!(log.replay().as_ref(), Some(&compacted));
        assert!(compacted.next_id() >= bumped_next);

        // Verify live `base_paths` published by compaction BEFORE any rebase or new append.
        *self = Self::from_base(Some(&compacted), self.chunk_count).unwrap();
        let probe_paths = PathTable::with_capacity(NonZeroUsize::MIN);
        self.check_paths(log, &probe_paths);

        // Free an occupied chunk (or pick chunk 0 if empty), then overwrite an existing path
        // (or `"extra"`) and attach the freed chunk so `logged_paths` shadows `base_paths` and
        // `LogReplay::into_base` retains the post-compaction version.
        let target_path = self
            .paths
            .keys()
            .next()
            .map_or_else(|| b"extra".to_vec(), |p| p.to_vec());
        let reusable_chunk = if let Some((&chunk, &(id, _))) = self.chunks.first_key_value() {
            let mut changes = log.changes();
            changes.free(FileVersionId::new(id), ChunkId::new(chunk));
            changes.flush().unwrap();
            assert!(self.apply(&FuzzedLogEntry::Free { chunk }));
            chunk
        } else {
            0
        };
        self.append_version_with_block(log, &target_path, "after".into(), reusable_chunk);
        assert_eq!(log.replay(), Some(self.snapshot()));

        // Verify live `logged_paths` shadowing `base_paths` without rebasing.
        let live_paths = PathTable::with_capacity(NonZeroUsize::MIN);
        self.check_paths(log, &live_paths);
    }

    fn check_torn_tail(&mut self, log: &PersistenceLog, fs: &FileSystem, path: &Path) {
        // Keep the file length intact so compaction reaches strict replay. Replace the
        // last record with an incomplete copy of a longer record with a valid header.
        let start = fs.read(path).unwrap().len();
        self.append_path_only(log, b"padding", "p".repeat(PathTable::MAX_ETAG_LEN));
        let prefix = self.snapshot();
        let end = fs.read(path).unwrap().len();
        self.append_path_only(log, b"tail", "t".into());
        let mut bytes = fs.read(path).unwrap();
        let tail = bytes.len() - end;
        assert!(tail < end - start);
        bytes.copy_within(start..start + tail, end);
        fs.write(path, &bytes).unwrap();
        assert_eq!(log.replay(), Some(prefix));
        let paths = PathTable::with_capacity(NonZeroUsize::MIN);
        let error = log.compact_if_needed(&paths).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    fn append_path_only(&mut self, log: &PersistenceLog, path: &[u8], e_tag: String) {
        let id = self.next_id;
        let version = FileVersion::named(FileVersionId::new(id), BLOCK_SIZE_U64).unwrap();
        let mut changes = log.changes();
        changes.path(path, &e_tag, version);
        changes.flush().unwrap();
        assert!(self.apply(&FuzzedLogEntry::Path {
            id,
            size: BLOCK_SIZE_U64,
            path: path.to_vec(),
            e_tag,
        }));
    }

    fn append_version_with_block(
        &mut self,
        log: &PersistenceLog,
        path: &[u8],
        e_tag: String,
        chunk: u32,
    ) {
        let id = self.next_id;
        let size = BLOCK_SIZE_U64 + 17;
        let version = FileVersion::named(FileVersionId::new(id), size).unwrap();
        let mut changes = log.changes();
        changes.path(path, &e_tag, version);
        changes.add(BlockKey::new(version.id(), 0), ChunkId::new(chunk));
        changes.flush().unwrap();
        assert!(self.apply(&FuzzedLogEntry::Path {
            id,
            size,
            path: path.to_vec(),
            e_tag,
        }));
        assert!(self.apply(&FuzzedLogEntry::Add {
            version: id,
            index: 0,
            chunk,
        }));
    }

    fn snapshot(&self) -> LogBase {
        let versions = self
            .paths
            .iter()
            .filter_map(|(path, &id)| {
                let mut blocks: Vec<(u32, ChunkId)> = self
                    .chunks
                    .iter()
                    .filter_map(|(&chunk, &(ver, index))| {
                        (ver == id).then_some((index, ChunkId::new(chunk)))
                    })
                    .collect();
                if blocks.is_empty() {
                    return None;
                }
                blocks.sort_unstable_by_key(|&(index, _)| index);
                let (e_tag, version) = &self.versions[&id];
                Some(VersionOnDisk::new(
                    path.clone(),
                    e_tag.clone(),
                    *version,
                    blocks,
                ))
            })
            .collect();
        LogBase::new(self.next_id, versions)
    }
}

struct StructuredOracle {
    original_bytes: Vec<u8>,
    prefixes: CommittedLogPrefixes,
    final_state: Option<LogOracle>,
}

impl StructuredOracle {
    fn record(
        file_system: &FileSystem,
        log_path: &Path,
        log: &PersistenceLog,
        base: Option<&LogBase>,
        batches: &[Vec<FuzzedLogEntry>],
        chunk_count: u32,
    ) -> Self {
        log.rebase(base).expect("rebase log");
        let base_end = file_system.read(log_path).expect("read log base").len();
        let mut state = LogOracle::from_base(base, chunk_count);
        let mut prefixes =
            CommittedLogPrefixes::new(base_end, state.as_ref().map(LogOracle::snapshot));

        for batch in batches {
            let mut changes = log.changes();
            let mut pending = Vec::new();
            for entry in batch {
                match entry {
                    FuzzedLogEntry::Path {
                        id,
                        size,
                        path,
                        e_tag,
                    } => {
                        let id = FileVersionId::new(id % FileVersionId::LIMIT);
                        let Some(version) = FileVersion::named(id, *size) else {
                            continue;
                        };
                        changes.path(path, e_tag, version);
                        pending.push(FuzzedLogEntry::Path {
                            id: id.get(),
                            size: *size,
                            path: path.clone(),
                            e_tag: e_tag.clone(),
                        });
                    }
                    FuzzedLogEntry::Add {
                        version,
                        index,
                        chunk,
                    } => {
                        let version = FileVersionId::new(version % FileVersionId::LIMIT);
                        let block = BlockKey::new(version, index % BlockKey::INDEX_LIMIT);
                        changes.add(block, ChunkId::new(*chunk));
                        pending.push(FuzzedLogEntry::Add {
                            version: version.get(),
                            index: block.index(),
                            chunk: *chunk,
                        });
                    }
                    FuzzedLogEntry::Free { chunk } => {
                        changes.free_raw(ChunkId::new(*chunk));
                        pending.push(FuzzedLogEntry::Free { chunk: *chunk });
                    }
                }
            }
            if pending.is_empty() {
                continue;
            }
            changes.flush().expect("flush log batch");
            let record_end = file_system.read(log_path).expect("read encoded log").len();
            if let Some(oracle) = &mut state {
                if pending.iter().all(|entry| oracle.apply(entry)) {
                    prefixes.push_valid(record_end, oracle.snapshot());
                } else {
                    prefixes.push_invalid(record_end);
                    state = None;
                }
            } else {
                prefixes.push_invalid(record_end);
            }
        }

        let original_bytes = file_system.read(log_path).expect("read encoded log");
        Self {
            original_bytes,
            prefixes,
            final_state: state,
        }
    }
}

impl<'a> Arbitrary<'a> for FuzzedLogBase {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        if u.arbitrary()? {
            return Ok(Self::new(u.arbitrary()?));
        }
        let next_id = u.int_in_range(0..=6)?;
        let mut versions = (0..u.int_in_range(0..=4)?)
            .map(|_| FuzzedVersion::arbitrary(u))
            .collect::<arbitrary::Result<Vec<_>>>()?;
        if u.arbitrary()? {
            versions.sort_by(|a, b| a.path.cmp(&b.path));
        }
        Ok(Self::of_versions(next_id, versions))
    }
}

impl<'a> Arbitrary<'a> for FuzzedVersion {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let mib = BLOCK_SIZE_U64 as u32;
        let id = u.int_in_range(0..=6)?;
        let size = u64::from(u.int_in_range(0..=4 * mib + 1)?);
        let path = (0..u.int_in_range(0..=2)?)
            .map(|_| u.int_in_range(b'a'..=b'c'))
            .collect::<arbitrary::Result<Vec<_>>>()?;
        let e_tag: String = u.arbitrary()?;
        let mut blocks = (0..u.int_in_range(0..=4)?)
            .map(|_| Ok((u.int_in_range(0..=5)?, u.int_in_range(0..=8)?)))
            .collect::<arbitrary::Result<Vec<_>>>()?;
        if u.arbitrary()? {
            blocks.sort_unstable();
        }
        Ok(Self::new(id, size, path, e_tag, blocks))
    }
}

impl<'a> Arbitrary<'a> for FuzzedLogEntry {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let mib = BLOCK_SIZE_U64 as u32;
        match u.int_in_range(0..=2)? {
            0 => {
                let id = u.int_in_range(0..=8)?;
                let size = u64::from(u.int_in_range(0..=4 * mib + 1)?);
                let path = (0..u.int_in_range(0..=2)?)
                    .map(|_| u.int_in_range(b'a'..=b'c'))
                    .collect::<arbitrary::Result<Vec<_>>>()?;
                let e_tag: String = u.arbitrary()?;
                Ok(Self::Path {
                    id,
                    size,
                    path,
                    e_tag,
                })
            }
            1 => Ok(Self::Add {
                version: u.int_in_range(0..=8)?,
                index: u.int_in_range(0..=5)?,
                chunk: u.int_in_range(0..=8)?,
            }),
            _ => Ok(Self::Free {
                chunk: u.int_in_range(0..=8)?,
            }),
        }
    }
}

impl FuzzedLogRecords {
    pub fn arbitrary_valid_multi_record(u: &mut Unstructured<'_>) -> arbitrary::Result<Self> {
        let chunks = *u.choose(&Self::CHUNK_COUNTS)?;
        let immutable = u.arbitrary::<bool>()?;
        let key = |byte| {
            if immutable {
                vec![0xff, byte]
            } else {
                vec![byte]
            }
        };
        let tag = |id| {
            if immutable {
                String::new()
            } else {
                format!("v{id}")
            }
        };
        let mib = BLOCK_SIZE_U64;
        let mut next_id = u.int_in_range(0..=3)?;
        let mut occupied = vec![None::<(u64, u32)>; chunks as usize];
        let mut versions: Vec<(u64, u32)> = Vec::new();
        let mut base_versions = Vec::new();
        if u.arbitrary()? {
            for path_byte in b'a'..=b'c' {
                if !u.arbitrary()? {
                    continue;
                }
                let id = next_id;
                let blocks_in_file = u.int_in_range(1..=5)?;
                let mut blocks = Vec::new();
                for index in 0..blocks_in_file {
                    if !u.arbitrary()? && (index + 1 < blocks_in_file || !blocks.is_empty()) {
                        continue;
                    }
                    let Some(chunk) = occupied.iter().position(Option::is_none) else {
                        break;
                    };
                    occupied[chunk] = Some((id, index));
                    blocks.push((index, chunk as u32));
                }
                if blocks.is_empty() {
                    break;
                }
                next_id += 1;
                versions.push((id, blocks_in_file));
                base_versions.push(FuzzedVersion::new(
                    id,
                    u64::from(blocks_in_file) * mib - u.int_in_range(0..=mib - 1)?,
                    key(path_byte),
                    tag(id),
                    blocks,
                ));
            }
        }
        // Reserve up to four IDs for RAM versions that first reach disk after compaction.
        let base_next_id = next_id + u.int_in_range(0u64..=4)?;
        let batch_count = u.int_in_range(2..=6)?;
        let mut batches = Vec::with_capacity(batch_count);
        for _ in 0..batch_count {
            let steps = u.int_in_range(1..=5)?;
            let mut batch = Vec::with_capacity(steps);
            for _ in 0..steps {
                let choice = u.int_in_range(0..=2)?;
                let mut pushed = false;
                if choice == 1 && !versions.is_empty() {
                    let free_chunks: Vec<u32> = (0..chunks)
                        .filter(|&c| occupied[c as usize].is_none())
                        .collect();
                    let available_blocks: Vec<(u64, u32)> = versions
                        .iter()
                        .flat_map(|&(ver, max_blocks)| (0..max_blocks).map(move |idx| (ver, idx)))
                        .filter(|&block| !occupied.contains(&Some(block)))
                        .collect();
                    if !free_chunks.is_empty() && !available_blocks.is_empty() {
                        let &(version, index) = u.choose(&available_blocks)?;
                        let chunk = *u.choose(&free_chunks)?;
                        occupied[chunk as usize] = Some((version, index));
                        batch.push(FuzzedLogEntry::Add {
                            version,
                            index,
                            chunk,
                        });
                        pushed = true;
                    }
                } else if choice == 2 {
                    let used_chunks: Vec<u32> = (0..chunks)
                        .filter(|&c| occupied[c as usize].is_some())
                        .collect();
                    if !used_chunks.is_empty() {
                        let chunk = *u.choose(&used_chunks)?;
                        occupied[chunk as usize] = None;
                        batch.push(FuzzedLogEntry::Free { chunk });
                        pushed = true;
                    }
                }
                if !pushed {
                    let id = next_id;
                    next_id += 1;
                    let blocks_in_file = u.int_in_range(1..=4)?;
                    let path = key(u.int_in_range(b'a'..=b'e')?);
                    versions.push((id, blocks_in_file));
                    batch.push(FuzzedLogEntry::Path {
                        id,
                        size: u64::from(blocks_in_file) * mib - u.int_in_range(0..=mib - 1)?,
                        path,
                        e_tag: tag(id),
                    });
                }
            }
            batches.push(batch);
        }
        let records = if base_versions.is_empty() && base_next_id == 0 {
            Self::of_batches(batches)
        } else {
            Self::of_base_and_batches(base_next_id, base_versions, batches)
        };
        let mut records = match u.int_in_range(0..=3)? {
            0 => records,
            1 => records.with_bit_flip(usize::from(u.arbitrary::<u16>()?), u.int_in_range(0..=7)?),
            2 => records.with_zero_run(
                usize::from(u.arbitrary::<u16>()?),
                usize::from(u.int_in_range(1u16..=64)?),
            ),
            _ => records.with_truncate(usize::from(u.arbitrary::<u16>()?)),
        };
        records.chunks = NonZeroU32::new(chunks).unwrap();
        Ok(records)
    }
}

impl<'a> Arbitrary<'a> for FuzzedLogRecords {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let mut records = match u.int_in_range(0..=5)? {
            0 => Self::raw(u.arbitrary()?),
            1 => Self::after_header(u.arbitrary()?),
            2 => Self::after_base(u.arbitrary()?),
            _ => {
                let base = if u.arbitrary()? {
                    let next_id = u.int_in_range(0..=6)?;
                    let mut versions = (0..u.int_in_range(0..=3)?)
                        .map(|_| FuzzedVersion::arbitrary(u))
                        .collect::<arbitrary::Result<Vec<_>>>()?;
                    if u.arbitrary()? {
                        versions.sort_by(|a, b| a.path.cmp(&b.path));
                    }
                    Some((next_id, versions))
                } else {
                    None
                };
                let batches = (0..u.int_in_range(0..=6)?)
                    .map(|_| {
                        let batch_len = if u.ratio(1u8, 8u8)? {
                            u.int_in_range(64..=80)?
                        } else {
                            u.int_in_range(0..=6)?
                        };
                        (0..batch_len)
                            .map(|_| FuzzedLogEntry::arbitrary(u))
                            .collect::<arbitrary::Result<Vec<_>>>()
                    })
                    .collect::<arbitrary::Result<Vec<_>>>()?;
                match base {
                    Some((next_id, versions)) => {
                        Self::of_base_and_batches(next_id, versions, batches)
                    }
                    None => Self::of_batches(batches),
                }
            }
        };
        for _ in 0..u.int_in_range(0..=3)? {
            records = match u.int_in_range(0..=3)? {
                0 => records
                    .with_bit_flip(usize::from(u.arbitrary::<u16>()?), u.int_in_range(0..=7)?),
                1 => records.with_zero_run(
                    usize::from(u.arbitrary::<u16>()?),
                    usize::from(u.int_in_range(1u16..=64)?),
                ),
                2 => records.with_truncate(usize::from(u.arbitrary::<u16>()?)),
                _ => records.with_trailing_bytes(u.arbitrary()?),
            };
        }
        records.chunks = NonZeroU32::new(*u.choose(&Self::CHUNK_COUNTS)?).unwrap();
        Ok(records)
    }
}

#[cfg(test)]
#[cfg(not(feature = "shuttle"))]
mod tests {
    use super::*;

    #[test]
    fn structured_oracle_verifies_full_log_truncations_and_torn_tails() {
        let make_batches = || {
            vec![
                vec![
                    FuzzedLogEntry::Path {
                        id: 0,
                        size: 2 * BLOCK_SIZE_U64,
                        path: b"a".to_vec(),
                        e_tag: "v1".to_owned(),
                    },
                    FuzzedLogEntry::Add {
                        version: 0,
                        index: 0,
                        chunk: 0,
                    },
                    FuzzedLogEntry::Add {
                        version: 0,
                        index: 1,
                        chunk: 1,
                    },
                ],
                vec![FuzzedLogEntry::Free { chunk: 0 }],
            ]
        };

        // Unmutated structured log including a trailing Free.
        FuzzedLogRecords::of_batches(make_batches()).check();

        // Truncations at every byte boundary, trailing short bytes, and 1-bit flips.
        for cut in 0..=256 {
            FuzzedLogRecords::of_batches(make_batches())
                .with_truncate(cut)
                .check();
        }
        FuzzedLogRecords::of_batches(make_batches())
            .with_trailing_bytes(vec![0xFF; 5])
            .check();
        FuzzedLogRecords::of_batches(make_batches())
            .with_bit_flip(10, 3)
            .check();

        // Structured log with a later invalid batch still replays valid prefixes when truncated.
        let mut with_invalid = make_batches();
        with_invalid.push(vec![FuzzedLogEntry::Free { chunk: 0 }]);
        FuzzedLogRecords::of_batches(with_invalid).check();

        // Boundary and oversized ETags in both base versions and appended Path records.
        let max_e_tag = "e".repeat(PathTable::MAX_ETAG_LEN);
        let too_long_e_tag = "e".repeat(PathTable::MAX_ETAG_LEN + 1);
        FuzzedLogRecords::of_base_and_batches(
            1,
            vec![FuzzedVersion::new(
                0,
                BLOCK_SIZE_U64,
                b"a".to_vec(),
                max_e_tag.clone(),
                vec![(0, 0)],
            )],
            vec![vec![FuzzedLogEntry::Path {
                id: 1,
                size: BLOCK_SIZE_U64,
                path: b"b".to_vec(),
                e_tag: too_long_e_tag.clone(),
            }]],
        )
        .check();
        FuzzedLogRecords::of_base_and_batches(
            1,
            vec![FuzzedVersion::new(
                0,
                BLOCK_SIZE_U64,
                b"a".to_vec(),
                too_long_e_tag,
                vec![(0, 0)],
            )],
            vec![vec![FuzzedLogEntry::Path {
                id: 1,
                size: BLOCK_SIZE_U64,
                path: b"b".to_vec(),
                e_tag: max_e_tag,
            }]],
        )
        .check();
    }

    #[test]
    fn structured_oracle_accepts_late_paths_below_base_next_id() {
        let base_versions = vec![FuzzedVersion::new(
            0,
            BLOCK_SIZE_U64,
            b"a".to_vec(),
            "v0".to_owned(),
            vec![(0, 0)],
        )];
        let mut big_batch = Vec::new();
        for id in 1..=70u64 {
            big_batch.push(FuzzedLogEntry::Path {
                id,
                size: BLOCK_SIZE_U64,
                path: format!("ephemeral-{id}").into_bytes(),
                e_tag: format!("e{id}"),
            });
        }
        big_batch.push(FuzzedLogEntry::Path {
            id: 71,
            size: BLOCK_SIZE_U64,
            path: b"a".to_vec(),
            e_tag: "v71".to_owned(),
        });
        big_batch.push(FuzzedLogEntry::Path {
            id: 72,
            size: BLOCK_SIZE_U64,
            path: b"live".to_vec(),
            e_tag: "v72".to_owned(),
        });
        big_batch.push(FuzzedLogEntry::Add {
            version: 72,
            index: 0,
            chunk: 1,
        });
        for id in 73..=80u64 {
            big_batch.push(FuzzedLogEntry::Path {
                id,
                size: BLOCK_SIZE_U64,
                path: format!("tail-{id}").into_bytes(),
                e_tag: format!("e{id}"),
            });
        }
        FuzzedLogRecords::of_base_and_batches(81, base_versions, vec![big_batch]).check();
    }

    #[test]
    fn duplicate_queued_path_replay_matches_oracle() {
        arbtest::arbtest(|u| {
            let records: FuzzedLogRecords = u.arbitrary()?;
            records.check();
            Ok(())
        })
        .seed(0xf459_092d_0000_0028);
    }

    #[test]
    fn arbtest_fuzzed_log_records_driver_replay() {
        arbtest::arbtest(|u| {
            let records: FuzzedLogRecords = u.arbitrary()?;
            records.check();
            Ok(())
        })
        .budget_ms(250);
    }

    #[test]
    fn arbtest_valid_multi_record_log_mutations_replay_committed_prefix() {
        arbtest::arbtest(|u| {
            let records = FuzzedLogRecords::arbitrary_valid_multi_record(u)?;
            records.check_valid_multi_record();
            Ok(())
        })
        .budget_ms(250);
    }

    #[test]
    fn fuzzed_log_base_restores_without_a_directory() {
        for rejected in [
            FuzzedLogBase::new(&[0xFF; 13]),
            FuzzedLogBase::of_versions(
                1,
                vec![FuzzedVersion::new(
                    0,
                    BLOCK_SIZE_U64,
                    b"a".to_vec(),
                    "v0".to_owned(),
                    vec![(0, 99)],
                )],
            ),
        ] {
            assert!(LogBase::fuzzed(&rejected.body, FuzzedLogBase::DISK_CHUNKS.get()).is_none());
            rejected.check();
        }

        // Valid empty and multi-version bases restore and pass the checks at rest.
        for valid in [
            FuzzedLogBase::of_versions(0, Vec::new()),
            FuzzedLogBase::of_versions(
                3,
                vec![
                    FuzzedVersion::new(
                        0,
                        2 * BLOCK_SIZE_U64 + 17,
                        b"a".to_vec(),
                        "v0".to_owned(),
                        vec![(0, 0), (2, 5)],
                    ),
                    FuzzedVersion::new(
                        2,
                        BLOCK_SIZE_U64,
                        b"b".to_vec(),
                        "v2".to_owned(),
                        vec![(0, 7)],
                    ),
                ],
            ),
        ] {
            assert!(LogBase::fuzzed(&valid.body, FuzzedLogBase::DISK_CHUNKS.get()).is_some());
            valid.check();
        }

        arbtest::arbtest(|u| {
            let base: FuzzedLogBase = u.arbitrary()?;
            base.check();
            Ok(())
        })
        .budget_ms(200);
    }
}
