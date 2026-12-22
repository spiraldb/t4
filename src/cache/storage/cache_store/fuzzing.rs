use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroU32;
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

    pub fn check(&self, dir: &Path) {
        let Some(base) = LogBase::fuzzed(&self.body, Self::DISK_CHUNKS.get()) else {
            return;
        };
        Self::verify_restored(dir, &base);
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
        let file = (FileSystem::default())
            .open_cache_file(&dir.join("cache"), false)
            .expect("a cache file");
        let io = IoWorker::new(NonZeroU32::MIN, vec![file]).expect("an I/O worker");
        let disk = CacheFiles::on(io, NonZeroU32::MIN, Self::DISK_CHUNKS.get()).expect("a tier");
        let placement: Arc<dyn PlacementPolicy> =
            Arc::new(ClockPolicy::new(NonZeroU32::MIN, Self::DISK_CHUNKS));
        ObjectCache::new(NonZeroU32::MIN, disk, placement).expect("a cache")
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
        let file_system = FileSystem::default();
        let cache_path = dir.join("cache");
        let log_path = dir.join("cache.log");
        let file = file_system
            .open_cache_file(&cache_path, false)
            .expect("a cache file");
        CacheFileOwner::new([1; 16])
            .claim(std::slice::from_ref(&file))
            .expect("claim cache file");
        let Some(log) = PersistenceLog::at(
            &file_system,
            &log_path,
            std::slice::from_ref(&file),
            Self::DISK_CHUNKS.get(),
        )
        .expect("open persistence log") else {
            return;
        };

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

        for mutation in &self.mutations {
            mutation.apply(&mut bytes);
        }
        file_system.write(&log_path, &bytes).expect("write log");

        let replayed = log.replay();
        if let Some(oracle) = &oracle {
            let single_bit_flip =
                matches!(self.mutations.as_slice(), [LogMutation::BitFlip { .. }]);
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
    versions: BTreeMap<u64, VersionOnDisk>,
    paths: BTreeMap<Box<[u8]>, u64>,
    chunks: Vec<Option<BlockKey>>,
    blocks: HashSet<BlockKey>,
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
        let mut chunks = vec![None; chunk_count as usize];
        let mut blocks = HashSet::new();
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
                {
                    return None;
                }
                last_index = Some(index);
                let slot = chunks.get_mut(chunk.index() as usize)?;
                let key = BlockKey::new(entry.version().id(), index);
                if slot.is_some() || !blocks.insert(key) {
                    return None;
                }
                *slot = Some(key);
            }
            paths.insert(entry.path().into(), id);
            versions.insert(
                id,
                VersionOnDisk::new(
                    entry.path().into(),
                    entry.e_tag().into(),
                    entry.version(),
                    Vec::new(),
                ),
            );
        }
        Some(Self {
            minimum_new_id: base.next_id(),
            next_id: base.next_id(),
            versions,
            paths,
            chunks,
            blocks,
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
                self.paths.insert(path.as_slice().into(), id);
                self.versions.insert(
                    id,
                    VersionOnDisk::new(
                        path.as_slice().into(),
                        e_tag.as_str().into(),
                        version,
                        Vec::new(),
                    ),
                );
                true
            }
            FuzzedLogEntry::Add {
                version,
                index,
                chunk,
            } => {
                let version = FileVersionId::new(version % FileVersionId::LIMIT);
                let block = BlockKey::new(version, index % BlockKey::INDEX_LIMIT);
                let Some(entry) = self.versions.get(&block.file_version().get()) else {
                    return false;
                };
                if u64::from(block.index()) * BLOCK_SIZE_U64 >= entry.version().size() {
                    return false;
                }
                let Some(slot) = self.chunks.get_mut(*chunk as usize) else {
                    return false;
                };
                if slot.is_some() || !self.blocks.insert(block) {
                    return false;
                }
                *slot = Some(block);
                true
            }
            FuzzedLogEntry::Free { chunk } => {
                let Some(key) = self.chunks.get_mut(*chunk as usize).and_then(Option::take) else {
                    return false;
                };
                self.blocks.remove(&key);
                true
            }
        }
    }

    fn snapshot(&self) -> LogBase {
        let mut by_version: BTreeMap<u64, Vec<(u32, ChunkId)>> = BTreeMap::new();
        for (chunk, key) in self.chunks.iter().enumerate() {
            if let Some(key) = key {
                by_version
                    .entry(key.file_version().get())
                    .or_default()
                    .push((key.index(), ChunkId::new(chunk as u32)));
            }
        }
        let versions = self
            .paths
            .values()
            .filter_map(|id| {
                let mut blocks = by_version.remove(id)?;
                blocks.sort_unstable_by_key(|&(index, _)| index);
                let entry = &self.versions[id];
                Some(VersionOnDisk::new(
                    entry.path().into(),
                    entry.e_tag().into(),
                    entry.version(),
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
            let mut wrote_any = false;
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
                        wrote_any = true;
                    }
                    FuzzedLogEntry::Add {
                        version,
                        index,
                        chunk,
                    } => {
                        let version = FileVersionId::new(version % FileVersionId::LIMIT);
                        let block = BlockKey::new(version, index % BlockKey::INDEX_LIMIT);
                        changes.add(block, ChunkId::new(*chunk));
                        wrote_any = true;
                    }
                    FuzzedLogEntry::Free { chunk } => {
                        changes.free_raw(ChunkId::new(*chunk));
                        wrote_any = true;
                    }
                }
            }
            if !wrote_any {
                continue;
            }
            changes.flush().expect("flush log batch");
            let record_end = file_system.read(log_path).expect("read encoded log").len();
            if let Some(oracle) = &mut state {
                if batch.iter().all(|entry| oracle.apply(entry)) {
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
    fn arbtest_structured_fuzzed_log_records_match_oracle() {
        let dir = tempfile::tempdir().unwrap();
        arbtest::arbtest(|u| {
            let batches = (0..u.int_in_range(0..=5)?)
                .map(|_| {
                    (0..u.int_in_range(0..=5)?)
                        .map(|_| match u.int_in_range(0..=2)? {
                            0 => Ok(FuzzedLogEntry::Path {
                                id: u.int_in_range(0..=6)?,
                                size: u64::from(u.int_in_range(0u32..=3)?) * BLOCK_SIZE_U64,
                                path: vec![u.int_in_range(b'a'..=b'c')?],
                                e_tag: "e".to_owned(),
                            }),
                            1 => Ok(FuzzedLogEntry::Add {
                                version: u.int_in_range(0..=6)?,
                                index: u.int_in_range(0..=3)?,
                                chunk: u.int_in_range(0..=8)?,
                            }),
                            _ => Ok(FuzzedLogEntry::Free {
                                chunk: u.int_in_range(0..=8)?,
                            }),
                        })
                        .collect::<arbtest::arbitrary::Result<Vec<_>>>()
                })
                .collect::<arbtest::arbitrary::Result<Vec<_>>>()?;
            let mut records = if u.arbitrary()? {
                let next_id = u.int_in_range(0..=5)?;
                let versions = (0..u.int_in_range(0..=3)?)
                    .map(|_| {
                        let blocks = (0..u.int_in_range(0..=3)?)
                            .map(|_| Ok((u.int_in_range(0..=3)?, u.int_in_range(0..=8)?)))
                            .collect::<arbtest::arbitrary::Result<Vec<_>>>()?;
                        Ok(FuzzedVersion::new(
                            u.int_in_range(0..=5)?,
                            u64::from(u.int_in_range(0u32..=3)?) * BLOCK_SIZE_U64,
                            vec![u.int_in_range(b'a'..=b'c')?],
                            "v".to_owned(),
                            blocks,
                        ))
                    })
                    .collect::<arbtest::arbitrary::Result<Vec<_>>>()?;
                FuzzedLogRecords::of_base_and_batches(next_id, versions, batches)
            } else {
                FuzzedLogRecords::of_batches(batches)
            };
            for _ in 0..u.int_in_range(0..=2)? {
                records = match u.int_in_range(0..=3)? {
                    0 => records
                        .with_bit_flip(usize::from(u.arbitrary::<u16>()?), u.int_in_range(0..=7)?),
                    1 => records.with_zero_run(
                        usize::from(u.arbitrary::<u16>()?),
                        usize::from(u.int_in_range(1u16..=32)?),
                    ),
                    2 => records.with_truncate(usize::from(u.arbitrary::<u16>()?)),
                    _ => records.with_trailing_bytes(u.arbitrary()?),
                };
            }
            records.check(dir.path());
            Ok(())
        });
    }
}
