mod boot_id;

use std::collections::{BTreeMap, HashSet};

pub(super) use boot_id::BootId;

use super::{CacheLayout, LogBase, LogReader, LogWriter, VersionOnDisk};
use crate::cache::storage::index::{FileVersion, PathTable};
use crate::cache::{BLOCK_SIZE_U64, BlockKey, ChunkId, FileVersionId};

pub(super) struct DiskLog;

impl DiskLog {
    const MAGIC: [u8; 8] = *b"t4 log\n\0";
    /// 2: each record carries a 12-byte checksummed header `[len, body_crc32c, header_crc32c]`.
    const FORMAT: u32 = 2;
    pub(super) const RECORD_HEADER_LEN: usize = 12;

    pub(super) fn base(log_base: &LogBase, layout: &CacheLayout, boot: BootId) -> Vec<u8> {
        let mut out = LogWriter::default();
        out.raw(&Self::MAGIC);
        out.u32(Self::FORMAT);
        out.raw(boot.as_bytes());
        let base = log_base.encode(layout);
        out.u64(base.len() as u64);
        out.u32(crc32c::crc32c(&base));
        out.raw(&base);
        out.0
    }

    pub(super) fn record(entries: &[LogEntry]) -> Vec<u8> {
        assert!(
            !entries.is_empty(),
            "a log record carries at least one entry"
        );
        let mut body = LogWriter::default();
        for entry in entries {
            entry.encode(&mut body);
        }
        let len = u32::try_from(body.0.len()).expect("a log record fits in 4 GiB");
        let body_crc = crc32c::crc32c(&body.0);
        let mut header = [0u8; 8];
        header[0..4].copy_from_slice(&len.to_le_bytes());
        header[4..8].copy_from_slice(&body_crc.to_le_bytes());
        let header_crc = crc32c::crc32c(&header);
        let mut out = LogWriter::default();
        out.raw(&header);
        out.u32(header_crc);
        out.raw(&body.0);
        out.0
    }

    /// A log of another boot starts cold: a machine crash may lose a record whose later chunk
    /// write landed.
    pub(super) fn replay(bytes: &[u8], layout: &CacheLayout, boot: BootId) -> Option<LogBase> {
        let mut input = LogReader { bytes };
        if input.take(8)? != Self::MAGIC
            || input.u32()? != Self::FORMAT
            || input.take(16)? != boot.as_bytes()
        {
            return None;
        }
        let base_len = usize::try_from(input.u64()?).ok()?;
        let checksum = input.u32()?;
        let base = input.take(base_len)?;
        if crc32c::crc32c(base) != checksum {
            return None;
        }
        let mut replay = LogReplay::new(LogBase::decode(base, layout)?, layout.chunk_count()?);
        while !input.bytes.is_empty() {
            match Self::take_record(&mut input) {
                NextRecord::Complete(body) => {
                    let mut record = LogReader { bytes: body };
                    while !record.bytes.is_empty() {
                        replay.apply(LogEntry::decode(&mut record)?)?;
                    }
                }
                NextRecord::TornTail => break,
                NextRecord::Corrupt => return None,
            }
        }
        Some(replay.into_base())
    }

    fn take_record<'b>(input: &mut LogReader<'b>) -> NextRecord<'b> {
        let Some(header) = input.take(Self::RECORD_HEADER_LEN) else {
            return NextRecord::TornTail;
        };
        let len = u32::from_le_bytes(header[0..4].try_into().unwrap());
        let body_crc = u32::from_le_bytes(header[4..8].try_into().unwrap());
        let header_crc = u32::from_le_bytes(header[8..12].try_into().unwrap());
        if crc32c::crc32c(&header[0..8]) != header_crc || len == 0 {
            return NextRecord::Corrupt;
        }
        let Some(body) = input.take(len as usize) else {
            return NextRecord::TornTail;
        };
        if crc32c::crc32c(body) != body_crc {
            return NextRecord::Corrupt;
        }
        NextRecord::Complete(body)
    }
}

enum NextRecord<'b> {
    Complete(&'b [u8]),
    TornTail,
    Corrupt,
}

pub(super) enum LogEntry {
    Path(VersionOnDisk),
    Add {
        version: u64,
        index: u32,
        chunk: u32,
    },
    Free(u32),
}

impl LogEntry {
    fn encode(&self, out: &mut LogWriter) {
        match self {
            Self::Path(version) => {
                out.raw(&[0]);
                out.u64(version.version.id().get());
                out.u64(version.version.size());
                out.bytes(&version.path);
                out.bytes(version.e_tag.as_bytes());
            }
            Self::Add {
                version,
                index,
                chunk,
            } => {
                out.raw(&[1]);
                out.u64(*version);
                out.u32(*index);
                out.u32(*chunk);
            }
            Self::Free(chunk) => {
                out.raw(&[2]);
                out.u32(*chunk);
            }
        }
    }

    fn decode(input: &mut LogReader<'_>) -> Option<Self> {
        match input.take(1)?[0] {
            0 => {
                let (id, size) = (input.u64()?, input.u64()?);
                let path = input.bytes()?;
                let e_tag = std::str::from_utf8(input.bytes()?).ok()?;
                if id >= FileVersionId::LIMIT || path.len() > PathTable::MAX_PATH_LEN {
                    return None;
                }
                Some(Self::Path(VersionOnDisk::new(
                    path.into(),
                    e_tag.into(),
                    FileVersion::named(FileVersionId::new(id), size)?,
                    Vec::new(),
                )))
            }
            1 => Some(Self::Add {
                version: input.u64()?,
                index: input.u32()?,
                chunk: input.u32()?,
            }),
            2 => Some(Self::Free(input.u32()?)),
            _ => None,
        }
    }
}

struct LogReplay {
    minimum_new_id: u64,
    next_id: u64,
    versions: BTreeMap<u64, VersionOnDisk>,
    paths: BTreeMap<Box<[u8]>, u64>,
    chunks: Vec<Option<BlockKey>>,
    blocks: HashSet<BlockKey>,
}

impl LogReplay {
    fn new(base: LogBase, chunks: u32) -> Self {
        let mut replay = Self {
            minimum_new_id: base.next_id,
            next_id: base.next_id,
            versions: BTreeMap::new(),
            paths: BTreeMap::new(),
            chunks: vec![None; chunks as usize],
            blocks: HashSet::new(),
        };
        for mut version in base.versions {
            for (index, chunk) in version.blocks.drain(..) {
                let key = BlockKey::new(version.version.id(), index);
                replay.chunks[chunk.index() as usize] = Some(key);
                replay.blocks.insert(key);
            }
            replay
                .paths
                .insert(version.path.clone(), version.version.id().get());
            replay.versions.insert(version.version.id().get(), version);
        }
        replay
    }

    fn apply(&mut self, entry: LogEntry) -> Option<()> {
        match entry {
            LogEntry::Path(version) => {
                let id = version.version.id().get();
                if id < self.minimum_new_id || self.versions.contains_key(&id) {
                    return None;
                }
                self.next_id = self.next_id.max(id + 1);
                self.paths.insert(version.path.clone(), id);
                self.versions.insert(id, version);
            }
            LogEntry::Add {
                version,
                index,
                chunk,
            } => {
                let version = self.versions.get(&version)?.version;
                if index >= BlockKey::INDEX_LIMIT
                    || u64::from(index) * BLOCK_SIZE_U64 >= version.size()
                {
                    return None;
                }
                let held = self.chunks.get_mut(chunk as usize)?;
                let key = BlockKey::new(version.id(), index);
                if held.is_some() || !self.blocks.insert(key) {
                    return None;
                }
                *held = Some(key);
            }
            LogEntry::Free(chunk) => {
                let key = self.chunks.get_mut(chunk as usize)?.take()?;
                self.blocks.remove(&key);
            }
        }
        Some(())
    }

    fn into_base(mut self) -> LogBase {
        for (chunk, key) in self.chunks.into_iter().enumerate() {
            if let Some(key) = key {
                self.versions
                    .get_mut(&key.file_version().get())
                    .unwrap()
                    .blocks
                    .push((key.index(), ChunkId::new(chunk as u32)));
            }
        }
        let versions = self
            .paths
            .into_values()
            .filter_map(|id| {
                let mut version = self.versions.remove(&id).unwrap();
                version.blocks.sort_unstable_by_key(|&(index, _)| index);
                (!version.blocks.is_empty()).then_some(version)
            })
            .collect();
        LogBase::new(self.next_id, versions)
    }
}

#[cfg(all(unix, test, not(feature = "shuttle")))]
mod tests;
