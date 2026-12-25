use std::collections::{BTreeMap, HashSet};
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::Path;

use super::ObjectCache;
use crate::cache::policy::{ClockPolicy, PlacementPolicy, Tier};
use crate::cache::storage::disk::CacheFileOwner;
use crate::cache::storage::index::PathTable;
use crate::cache::storage::persistence::{
    CommittedLogPrefixes, LogBase, LogMutation, PersistenceLog, VersionOnDisk,
};
use crate::cache::storage::{CacheFiles, FileVersion};
use crate::cache::{BLOCK_SIZE_U64, BlockKey, ChunkId, FileVersionId};
use crate::io::file_system::FileSystem;
use crate::io::io_worker::IoWorker;
use crate::io::sync::Arc;

pub struct FuzzedLogBase {
    body: Vec<u8>,
}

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

    /// Parses and round-trips `self` first, allocating a scratch directory via `make_dir` only
    /// when `LogBase::fuzzed` accepts the input.
    pub fn check_in<D: AsRef<Path>>(&self, make_dir: impl FnOnce() -> D) {
        let Some(base) = LogBase::fuzzed(&self.body, Self::DISK_CHUNKS.get()) else {
            return;
        };
        let dir = make_dir();
        Self::verify_restored(dir.as_ref(), &base);
    }

    fn verify_restored(dir: &Path, base: &LogBase) {
        let cache = Self::cache(dir);
        cache.tiers.restore(base);
        let in_use = cache
            .check_at_rest()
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
            assert_eq!(cache.known_size(version.path()), Some(size));
        }
    }

    fn cache(dir: &Path) -> ObjectCache {
        let mut wait = std::time::Duration::from_millis(1);
        loop {
            match Self::try_cache(dir) {
                Ok(cache) => return cache,
                Err(crate::Error::Io(err))
                    if matches!(
                        err.raw_os_error(),
                        Some(libc::EAGAIN | libc::ENOMEM | libc::EMFILE | libc::ENFILE)
                    ) && wait <= std::time::Duration::from_millis(512) =>
                {
                    std::thread::sleep(wait);
                    wait *= 2;
                }
                Err(err) => panic!("building restore verification cache failed: {err}"),
            }
        }
    }

    fn try_cache(dir: &Path) -> crate::Result<ObjectCache> {
        let file = (FileSystem::default()).open_cache_file(&dir.join("cache"), false)?;
        let io = IoWorker::new(NonZeroU32::MIN, vec![file])?;
        let disk = CacheFiles::on(io, NonZeroU32::MIN, Self::DISK_CHUNKS.get())?;
        let placement: Arc<dyn PlacementPolicy> =
            Arc::new(ClockPolicy::new(NonZeroU32::MIN, Self::DISK_CHUNKS));
        ObjectCache::new(NonZeroU32::MIN, disk, placement)
    }
}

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

pub struct FuzzedLogRecords {
    source: LogRecordSource,
    mutations: Vec<LogMutation>,
}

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
    const DISK_CHUNKS: NonZeroU32 = FuzzedLogBase::DISK_CHUNKS;
    /// `MAGIC` (8) + `FORMAT` (4) + `BootId` (16).
    const LOG_HEADER_LEN: usize = 28;

    pub fn raw(bytes: Vec<u8>) -> Self {
        Self {
            source: LogRecordSource::Raw(bytes),
            mutations: Vec::new(),
        }
    }

    pub fn after_header(tail: Vec<u8>) -> Self {
        Self {
            source: LogRecordSource::AfterHeader(tail),
            mutations: Vec::new(),
        }
    }

    pub fn after_base(tail: Vec<u8>) -> Self {
        Self {
            source: LogRecordSource::AfterBase(tail),
            mutations: Vec::new(),
        }
    }

    pub fn of_batches(batches: Vec<Vec<FuzzedLogEntry>>) -> Self {
        Self {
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

    pub fn check(&self, dir: &Path) {
        self.check_with(dir, false);
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    fn check_valid_multi_record(&self, dir: &Path) {
        self.check_with(dir, true);
    }

    fn check_with(&self, dir: &Path, require_valid_multi_record: bool) {
        let file_system = FileSystem::default();
        let cache_path = dir.join("cache");
        let log_path = dir.join("cache.log");
        let file = file_system
            .open_cache_file(&cache_path, false)
            .expect("a cache file");
        CacheFileOwner::new([1; 16])
            .claim(std::slice::from_ref(&file))
            .expect("claim cache file");
        let Some(mut log) = PersistenceLog::at(
            &file_system,
            &log_path,
            std::slice::from_ref(&file),
            Self::DISK_CHUNKS.get(),
        )
        .expect("open persistence log") else {
            return;
        };
        log.set_paths_capacity(StructuredOracle::PATHS_CAPACITY);

        let (mut bytes, oracle) = match &self.source {
            LogRecordSource::Raw(raw) => (raw.clone(), None),
            LogRecordSource::AfterHeader(tail) => {
                log.rebase(None).expect("rebase empty log");
                let mut header = file_system.read(&log_path).expect("read log header");
                header.truncate(Self::LOG_HEADER_LEN);
                header.extend_from_slice(tail);
                (header, None)
            }
            LogRecordSource::AfterBase(tail) => {
                log.rebase(None).expect("rebase empty log");
                let mut raw = file_system.read(&log_path).expect("read log base");
                raw.extend_from_slice(tail);
                (raw, None)
            }
            LogRecordSource::Batches { base, batches } => {
                let oracle = StructuredOracle::record(
                    &file_system,
                    &log_path,
                    &log,
                    base.as_ref(),
                    batches,
                    Self::DISK_CHUNKS.get(),
                );
                let bytes = oracle.original_bytes.clone();
                (bytes, Some(oracle))
            }
        };

        if require_valid_multi_record {
            let count = oracle
                .as_ref()
                .and_then(|recorded| recorded.prefixes.valid_appended_records());
            assert!(
                count.is_some_and(|records| records >= 2),
                "expected valid multi-record log before mutation, got {count:?}"
            );
        }

        for mutation in &self.mutations {
            mutation.apply(&mut bytes);
        }
        file_system.write(&log_path, &bytes).expect("write log");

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
        drop((log, file));
        FuzzedLogBase::verify_restored(dir, &base);
    }
}

struct LogOracle {
    minimum_new_id: u64,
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
            minimum_new_id: base.next_id(),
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
                    || id < self.minimum_new_id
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

#[derive(Clone)]
enum PendingOracleEntry {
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

impl PendingOracleEntry {
    fn into_fuzzed(self) -> FuzzedLogEntry {
        match self {
            Self::Path {
                id,
                size,
                path,
                e_tag,
            } => FuzzedLogEntry::Path {
                id,
                size,
                path,
                e_tag,
            },
            Self::Add {
                version,
                index,
                chunk,
            } => FuzzedLogEntry::Add {
                version,
                index,
                chunk,
            },
            Self::Free { chunk } => FuzzedLogEntry::Free { chunk },
        }
    }
}

struct StructuredOracle {
    original_bytes: Vec<u8>,
    prefixes: CommittedLogPrefixes,
}

impl StructuredOracle {
    const PATHS_CAPACITY: usize = 2;
    const PRUNE_SLACK: usize = 64;

    fn prune_pending(
        pending: &mut Vec<PendingOracleEntry>,
        paths: &PathTable,
        logged_paths: &HashSet<Box<[u8]>>,
        retained_after_prune: &mut usize,
    ) {
        if pending.is_empty() {
            *retained_after_prune = 0;
            return;
        }
        let referenced: HashSet<u64> = pending
            .iter()
            .filter_map(|entry| match entry {
                PendingOracleEntry::Add { version, .. } => Some(*version),
                _ => None,
            })
            .collect();
        let mut keep_flags = vec![false; pending.len()];
        let mut surviving_paths: HashSet<Box<[u8]>> = HashSet::new();
        for (index, entry) in pending.iter().enumerate() {
            match entry {
                PendingOracleEntry::Path {
                    id,
                    size,
                    path,
                    e_tag,
                } => {
                    let version = FileVersion::named(FileVersionId::new(*id), *size)
                        .expect("queued Path entry has valid FileVersion");
                    let live_in_paths = paths.find(path, e_tag, *size) == Some(version);
                    let keeps_entry = referenced.contains(id) || live_in_paths;
                    if keeps_entry {
                        keep_flags[index] = true;
                    }
                    if keeps_entry || logged_paths.contains(path.as_slice()) {
                        surviving_paths.insert(path.as_slice().into());
                    }
                }
                PendingOracleEntry::Add { .. } | PendingOracleEntry::Free { .. } => {
                    keep_flags[index] = true;
                }
            }
        }
        for (index, entry) in pending.iter().enumerate().rev() {
            if let PendingOracleEntry::Path { path, .. } = entry
                && surviving_paths.remove(path.as_slice())
            {
                keep_flags[index] = true;
            }
        }
        let mut iter = keep_flags.into_iter();
        pending.retain(|_| iter.next().unwrap_or(true));
        *retained_after_prune = pending.len();
    }

    fn record(
        file_system: &FileSystem,
        log_path: &Path,
        log: &PersistenceLog,
        base: Option<&LogBase>,
        batches: &[Vec<FuzzedLogEntry>],
        chunk_count: u32,
    ) -> Self {
        log.rebase(base).expect("rebase log");
        let paths = PathTable::with_capacity(
            NonZeroUsize::new(Self::PATHS_CAPACITY).expect("non-zero capacity"),
        );
        let mut logged_paths: HashSet<Box<[u8]>> = HashSet::new();
        if let Some(base) = base {
            for v in base.versions() {
                logged_paths.insert(v.path().into());
            }
        }
        let base_end = file_system.read(log_path).expect("read log base").len();
        let mut state = LogOracle::from_base(base, chunk_count);
        if state.is_some()
            && let Some(base) = base
        {
            paths.restore_versions(base.versions());
        }
        let mut prefixes =
            CommittedLogPrefixes::new(base_end, state.as_ref().map(LogOracle::snapshot));
        let mut retained_after_prune = 0usize;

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
                        changes.record_path(path, e_tag, version, &paths);
                        pending.push(PendingOracleEntry::Path {
                            id: id.get(),
                            size: *size,
                            path: path.clone(),
                            e_tag: e_tag.clone(),
                        });
                        let next_prune = retained_after_prune
                            .saturating_add(retained_after_prune.max(Self::PRUNE_SLACK));
                        if pending.len() >= next_prune {
                            Self::prune_pending(
                                &mut pending,
                                &paths,
                                &logged_paths,
                                &mut retained_after_prune,
                            );
                        }
                    }
                    FuzzedLogEntry::Add {
                        version,
                        index,
                        chunk,
                    } => {
                        let version = FileVersionId::new(version % FileVersionId::LIMIT);
                        let block = BlockKey::new(version, index % BlockKey::INDEX_LIMIT);
                        changes.add(block, ChunkId::new(*chunk));
                        pending.push(PendingOracleEntry::Add {
                            version: version.get(),
                            index: block.index(),
                            chunk: *chunk,
                        });
                    }
                    FuzzedLogEntry::Free { chunk } => {
                        changes.free_raw(ChunkId::new(*chunk));
                        pending.push(PendingOracleEntry::Free { chunk: *chunk });
                    }
                }
            }
            if pending.is_empty() {
                continue;
            }
            changes.flush().expect("flush log batch");
            retained_after_prune = 0;
            for entry in &pending {
                if let PendingOracleEntry::Path { path, .. } = entry {
                    logged_paths.insert(path.as_slice().into());
                }
            }
            let record_end = file_system.read(log_path).expect("read encoded log").len();
            if let Some(oracle) = &mut state {
                let flushed: Vec<FuzzedLogEntry> = pending
                    .into_iter()
                    .map(PendingOracleEntry::into_fuzzed)
                    .collect();
                if flushed.iter().all(|entry| oracle.apply(entry)) {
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
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
impl<'a> arbtest::arbitrary::Arbitrary<'a> for FuzzedLogBase {
    fn arbitrary(u: &mut arbtest::arbitrary::Unstructured<'a>) -> arbtest::arbitrary::Result<Self> {
        if u.arbitrary()? {
            return Ok(Self::new(u.arbitrary()?));
        }
        let next_id = u.int_in_range(0..=6)?;
        let mut versions = (0..u.int_in_range(0..=4)?)
            .map(|_| FuzzedVersion::arbitrary(u))
            .collect::<arbtest::arbitrary::Result<Vec<_>>>()?;
        if u.arbitrary()? {
            versions.sort_by(|a, b| a.path.cmp(&b.path));
        }
        Ok(Self::of_versions(next_id, versions))
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
impl<'a> arbtest::arbitrary::Arbitrary<'a> for FuzzedVersion {
    fn arbitrary(u: &mut arbtest::arbitrary::Unstructured<'a>) -> arbtest::arbitrary::Result<Self> {
        let mib = BLOCK_SIZE_U64 as u32;
        let id = u.int_in_range(0..=6)?;
        let size = u64::from(u.int_in_range(0..=4 * mib + 1)?);
        let path = (0..u.int_in_range(0..=2)?)
            .map(|_| u.int_in_range(b'a'..=b'c'))
            .collect::<arbtest::arbitrary::Result<Vec<_>>>()?;
        let e_tag: String = u.arbitrary()?;
        let mut blocks = (0..u.int_in_range(0..=4)?)
            .map(|_| Ok((u.int_in_range(0..=5)?, u.int_in_range(0..=8)?)))
            .collect::<arbtest::arbitrary::Result<Vec<_>>>()?;
        if u.arbitrary()? {
            blocks.sort_unstable();
        }
        Ok(Self::new(id, size, path, e_tag, blocks))
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
impl<'a> arbtest::arbitrary::Arbitrary<'a> for FuzzedLogEntry {
    fn arbitrary(u: &mut arbtest::arbitrary::Unstructured<'a>) -> arbtest::arbitrary::Result<Self> {
        let mib = BLOCK_SIZE_U64 as u32;
        match u.int_in_range(0..=2)? {
            0 => {
                let id = u.int_in_range(0..=8)?;
                let size = u64::from(u.int_in_range(0..=4 * mib + 1)?);
                let path = (0..u.int_in_range(0..=2)?)
                    .map(|_| u.int_in_range(b'a'..=b'c'))
                    .collect::<arbtest::arbitrary::Result<Vec<_>>>()?;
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
    #[cfg(all(test, not(feature = "shuttle")))]
    fn arbitrary_valid_multi_record(
        u: &mut arbtest::arbitrary::Unstructured<'_>,
    ) -> arbtest::arbitrary::Result<Self> {
        const CHUNKS: u32 = 8;
        let mib = BLOCK_SIZE_U64;
        let mut next_id = u.int_in_range(0..=3)?;
        let mut occupied = [None::<(u64, u32)>; CHUNKS as usize];
        let mut versions: Vec<(u64, u32)> = Vec::new();
        let mut base_versions = Vec::new();
        if u.arbitrary()? {
            for path_byte in b'a'..=b'c' {
                if !u.arbitrary()? {
                    continue;
                }
                let free_chunk = occupied.iter().position(Option::is_none);
                let Some(chunk) = free_chunk else { break };
                let id = next_id;
                next_id += 1;
                occupied[chunk] = Some((id, 0));
                let blocks_in_file = u.int_in_range(1..=3)?;
                versions.push((id, blocks_in_file));
                base_versions.push(FuzzedVersion::new(
                    id,
                    u64::from(blocks_in_file) * mib,
                    vec![path_byte],
                    format!("v{id}"),
                    vec![(0, chunk as u32)],
                ));
            }
        }
        let base_next_id = next_id;
        let batch_count = u.int_in_range(2..=6)?;
        let mut batches = Vec::with_capacity(batch_count);
        for _ in 0..batch_count {
            let steps = u.int_in_range(1..=5)?;
            let mut batch = Vec::with_capacity(steps);
            for _ in 0..steps {
                let choice = u.int_in_range(0..=2)?;
                let mut pushed = false;
                if choice == 1 && !versions.is_empty() {
                    let free_chunks: Vec<u32> = (0..CHUNKS)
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
                    let used_chunks: Vec<u32> = (0..CHUNKS)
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
                    let path = vec![u.int_in_range(b'a'..=b'e')?];
                    versions.push((id, blocks_in_file));
                    batch.push(FuzzedLogEntry::Path {
                        id,
                        size: u64::from(blocks_in_file) * mib,
                        path,
                        e_tag: format!("v{id}"),
                    });
                }
            }
            batches.push(batch);
        }
        let records = if base_versions.is_empty() {
            Self::of_batches(batches)
        } else {
            Self::of_base_and_batches(base_next_id, base_versions, batches)
        };
        let records = match u.int_in_range(0..=3)? {
            0 => records,
            1 => records.with_bit_flip(usize::from(u.arbitrary::<u16>()?), u.int_in_range(0..=7)?),
            2 => records.with_zero_run(
                usize::from(u.arbitrary::<u16>()?),
                usize::from(u.int_in_range(1u16..=64)?),
            ),
            _ => records.with_truncate(usize::from(u.arbitrary::<u16>()?)),
        };
        Ok(records)
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
impl<'a> arbtest::arbitrary::Arbitrary<'a> for FuzzedLogRecords {
    fn arbitrary(u: &mut arbtest::arbitrary::Unstructured<'a>) -> arbtest::arbitrary::Result<Self> {
        let mut records = match u.int_in_range(0..=5)? {
            0 => Self::raw(u.arbitrary()?),
            1 => Self::after_header(u.arbitrary()?),
            2 => Self::after_base(u.arbitrary()?),
            _ => {
                let base = if u.arbitrary()? {
                    let next_id = u.int_in_range(0..=6)?;
                    let mut versions = (0..u.int_in_range(0..=3)?)
                        .map(|_| FuzzedVersion::arbitrary(u))
                        .collect::<arbtest::arbitrary::Result<Vec<_>>>()?;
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
                            .collect::<arbtest::arbitrary::Result<Vec<_>>>()
                    })
                    .collect::<arbtest::arbitrary::Result<Vec<_>>>()?;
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
        Ok(records)
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use super::*;

    #[test]
    fn structured_oracle_verifies_full_log_truncations_and_torn_tails() {
        let dir = tempfile::tempdir().unwrap();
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
        FuzzedLogRecords::of_batches(make_batches()).check(dir.path());

        // Truncations at every byte boundary, trailing short bytes, and 1-bit flips.
        for cut in 0..=256 {
            FuzzedLogRecords::of_batches(make_batches())
                .with_truncate(cut)
                .check(dir.path());
        }
        FuzzedLogRecords::of_batches(make_batches())
            .with_trailing_bytes(vec![0xFF; 5])
            .check(dir.path());
        FuzzedLogRecords::of_batches(make_batches())
            .with_bit_flip(10, 3)
            .check(dir.path());

        // Structured log with a later invalid batch still replays valid prefixes when truncated.
        let mut with_invalid = make_batches();
        with_invalid.push(vec![FuzzedLogEntry::Free { chunk: 0 }]);
        FuzzedLogRecords::of_batches(with_invalid).check(dir.path());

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
        .check(dir.path());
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
        .check(dir.path());
    }

    #[test]
    fn structured_oracle_exercises_record_path_pending_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let base_versions = vec![FuzzedVersion::new(
            0,
            BLOCK_SIZE_U64,
            b"a".to_vec(),
            "v0".to_owned(),
            vec![(0, 0)],
        )];
        let mut big_batch = Vec::new();
        // Queue > 64 unreferenced Path entries plus a superseding Path for base path `a` and one
        // referenced Path `live` so `record_path` triggers `prune_unreferenced_pending`.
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
        FuzzedLogRecords::of_base_and_batches(1, base_versions, vec![big_batch]).check(dir.path());
    }

    #[test]
    fn duplicate_queued_path_pruning_keeps_logged_path_entry_for_surviving_tail() {
        let dir = tempfile::tempdir().unwrap();
        arbtest::arbtest(|u| {
            let records: FuzzedLogRecords = u.arbitrary()?;
            records.check(dir.path());
            Ok(())
        })
        .seed(0xf459_092d_0000_0028);
    }

    #[test]
    fn arbtest_fuzzed_log_records_driver_replay() {
        let dir = tempfile::tempdir().unwrap();
        arbtest::arbtest(|u| {
            let records: FuzzedLogRecords = u.arbitrary()?;
            records.check(dir.path());
            Ok(())
        })
        .budget_ms(250);
    }

    #[test]
    fn arbtest_valid_multi_record_log_mutations_replay_committed_prefix() {
        let dir = tempfile::tempdir().unwrap();
        arbtest::arbtest(|u| {
            let records = FuzzedLogRecords::arbitrary_valid_multi_record(u)?;
            records.check_valid_multi_record(dir.path());
            Ok(())
        })
        .budget_ms(250);
    }

    #[test]
    fn fuzzed_log_base_lazy_tempdir_and_replay() {
        // Rejected raw and out-of-range inputs must skip allocating a scratch directory.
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
            let mut allocated_dir = false;
            rejected.check_in(|| {
                allocated_dir = true;
                tempfile::tempdir().unwrap()
            });
            assert!(!allocated_dir, "rejected LogBase must not allocate tempdir");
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
            let mut allocated_dir = false;
            valid.check_in(|| {
                allocated_dir = true;
                tempfile::tempdir().unwrap()
            });
            assert!(allocated_dir, "valid LogBase must verify restored cache");
        }

        arbtest::arbtest(|u| {
            let base: FuzzedLogBase = u.arbitrary()?;
            base.check_in(|| tempfile::tempdir().unwrap());
            Ok(())
        })
        .budget_ms(200);
    }
}
