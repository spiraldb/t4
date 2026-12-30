mod boot_id;

use std::collections::BTreeMap;
use std::collections::HashSet;

pub(super) use boot_id::BootId;
#[cfg(verus_only)]
use vstd::prelude::*;

use super::CacheLayout;
use super::LogBase;
use super::LogReader;
use super::LogWriter;
use super::VersionOnDisk;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::FileVersionId;
use crate::cache::storage::index::FileVersion;
use crate::cache::storage::index::PathTable;

pub(super) struct DiskLog;

impl DiskLog {
    const MAGIC: [u8; 8] = *b"t4 log\n\0";
    /// 2: each record carries a 12-byte checksummed header `[len, body_crc32c, header_crc32c]`.
    const FORMAT: u32 = 2;
    pub(super) const RECORD_HEADER_LEN: usize = 12;

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The log format limits counts and lengths to u32."
    )]
    pub(super) fn base(log_base: &LogBase, layout: &CacheLayout, boot: BootId) -> Vec<u8> {
        let versions_len: usize = log_base
            .versions
            .iter()
            .map(|v| 8 + 8 + 4 + v.path.len() + 4 + v.e_tag.len() + 4 + 8 * v.blocks.len())
            .sum();
        // The frame, base header and layout include at least one file stamp.
        let mut out = LogWriter(Vec::with_capacity(40 + 16 + 8 + 44 + 16 + versions_len));
        out.raw(&Self::MAGIC);
        out.u32(Self::FORMAT);
        out.raw(boot.as_bytes());
        let frame = out.0.len();
        out.raw(&[0; 12]);
        let start = out.0.len();
        LogBase::encode_header(layout, &mut out);
        // Account for extra file stamps before the first variable-size entry.
        out.0.reserve_exact(16 + versions_len);
        out.u64(log_base.next_id);
        out.u64(log_base.versions.len() as u64);
        for version in &log_base.versions {
            LogEntry::encode_path(version, &mut out);
            out.u32(version.blocks.len() as u32);
            for &(index, chunk) in &version.blocks {
                out.u32(index);
                out.u32(chunk.index());
            }
        }
        // The standalone base encoder also serves as the format oracle in tests.
        if cfg!(test) {
            assert_eq!(&out.0[start..], log_base.encode(layout));
        }
        let len = (out.0.len() - start) as u64;
        let checksum = crc32c::crc32c(&out.0[start..]);
        out.0[frame..frame + 8].copy_from_slice(&len.to_le_bytes());
        out.0[frame + 8..start].copy_from_slice(&checksum.to_le_bytes());
        out.0
    }

    pub(super) fn record(entries: &[LogEntry]) -> Vec<u8> {
        Self::record_with_len(entries, entries.iter().map(LogEntry::encoded_len).sum())
    }

    #[expect(clippy::expect_used, reason = "The record size limit fits u32.")]
    pub(super) fn record_with_len(entries: &[LogEntry], body_len: usize) -> Vec<u8> {
        assert!(
            !entries.is_empty(),
            "a log record carries at least one entry"
        );
        let len = u32::try_from(body_len).expect("a log record fits in 4 GiB");
        let mut out = LogWriter(Vec::with_capacity(Self::RECORD_HEADER_LEN + body_len));
        out.u32(len);
        out.raw(&[0; 8]);
        for entry in entries {
            entry.encode(&mut out);
        }
        let (header, body) = out.0.split_at_mut(Self::RECORD_HEADER_LEN);
        assert_eq!(body.len(), body_len);
        header[4..8].copy_from_slice(&crc32c::crc32c(body).to_le_bytes());
        let header_crc = crc32c::crc32c(&header[..8]);
        header[8..].copy_from_slice(&header_crc.to_le_bytes());
        out.0
    }

    /// A log of another boot starts cold: a machine crash may lose a record whose later chunk
    /// write landed.
    pub(super) fn replay(bytes: &[u8], layout: &CacheLayout, boot: BootId) -> Option<LogBase> {
        Self::replay_records(bytes, layout, boot, true)
    }

    /// Strict replay for live online compaction: every appended record must be complete, with no
    /// torn tail permitted.
    pub(super) fn replay_complete(
        bytes: &[u8],
        layout: &CacheLayout,
        boot: BootId,
    ) -> Option<LogBase> {
        Self::replay_records(bytes, layout, boot, false)
    }

    fn replay_records(
        bytes: &[u8],
        layout: &CacheLayout,
        boot: BootId,
        allow_torn_tail: bool,
    ) -> Option<LogBase> {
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
        let base = LogBase::decode(base, layout)?;
        // Decode checks unique IDs and chunks, strict path and block order, and file bounds.
        // FileVersion::MAX_SIZE also bounds each in-file index below BlockKey::INDEX_LIMIT.
        if input.bytes.is_empty() {
            return Some(base);
        }
        let mut replay = LogReplay::new(base, layout.chunk_count()?)?;
        while !input.bytes.is_empty() {
            match Self::take_record(&mut input) {
                NextRecord::Complete(body) => {
                    let mut record = LogReader { bytes: body };
                    while !record.bytes.is_empty() {
                        replay.apply(LogEntry::decode(&mut record)?)?;
                    }
                }
                NextRecord::TornTail if allow_torn_tail => break,
                NextRecord::TornTail | NextRecord::Corrupt => return None,
            }
        }
        Some(replay.into_base())
    }

    #[expect(
        clippy::unwrap_used,
        reason = "Each header field occupies exactly four bytes."
    )]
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
    pub(super) fn encoded_len(&self) -> usize {
        match self {
            Self::Path(version) => 1usize
                .saturating_add(8 + 8 + 4)
                .saturating_add(version.path.len())
                .saturating_add(4)
                .saturating_add(version.e_tag.len()),
            Self::Add { .. } => 1 + 8 + 4 + 4,
            Self::Free(_) => 1 + 4,
        }
    }

    fn encode_path(version: &VersionOnDisk, out: &mut LogWriter) {
        out.u64(version.version.id().get());
        out.u64(version.version.size());
        out.bytes(&version.path);
        out.bytes(version.e_tag.as_bytes());
    }

    fn encode(&self, out: &mut LogWriter) {
        match self {
            Self::Path(version) => {
                out.raw(&[0]);
                Self::encode_path(version, out);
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
                if id >= FileVersionId::LIMIT
                    || path.len() > PathTable::MAX_PATH_LEN
                    || e_tag.len() > PathTable::MAX_ETAG_LEN
                {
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

/// The replay's version-ID monotonicity, chunk ownership table, and occupied-block set,
/// verified end-to-end by Verus across `HashSet<u64>` and `Vec<Option<BlockKey>>`.
#[cfg_attr(verus_only, verus_verify)]
struct ReplayChunks {
    minimum_new_id: u64,
    next_id: u64,
    chunk_count: u32,
    chunks: Vec<Option<BlockKey>>,
    blocks: HashSet<u64>,
}

#[cfg_attr(verus_only, verus_verify)]
impl ReplayChunks {
    #[cfg(verus_only)]
    verus_impl! {
        spec fn chunks_wf(
            chunks: Seq<Option<BlockKey>>,
            blocks: Set<u64>,
            next_id: u64,
        ) -> bool {
            forall|c: int|
                #![trigger chunks[c]]
                0 <= c < chunks.len() ==> match chunks[c] {
                    Some(key) => {
                        &&& key@.0.get() < next_id
                        &&& key@.1 < BlockKey::INDEX_LIMIT
                        &&& blocks.contains(key.packed())
                    }
                    None => true,
                }
        }

        spec fn seq_unique_blocks(chunks: Seq<Option<BlockKey>>) -> bool {
            forall|c1: int, c2: int|
                #![trigger chunks[c1], chunks[c2]]
                0 <= c1 < chunks.len()
                    && 0 <= c2 < chunks.len()
                    && c1 != c2
                    && chunks[c1] is Some
                    && chunks[c2] is Some
                    ==> chunks[c1] != chunks[c2]
        }

        spec fn wf(self) -> bool {
            &&& self.minimum_new_id <= self.next_id <= FileVersionId::LIMIT
            &&& self.chunks@.len() == self.chunk_count as int
            &&& Self::chunks_wf(self.chunks@, self.blocks@, self.next_id)
            &&& Self::seq_unique_blocks(self.chunks@)
        }

        spec fn block_absent(self, key: BlockKey) -> bool {
            forall|c: int|
                #![trigger self.chunks@[c]]
                0 <= c < self.chunks@.len() ==> self.chunks@[c] != Some(key)
        }

        spec fn inserted_block(
            self,
            post: &Self,
            version: FileVersion,
            index: u32,
            chunk: u32,
            id_limit: u64,
            key: BlockKey,
        ) -> bool {
            &&& post.wf()
            &&& post.minimum_new_id == self.minimum_new_id
            &&& post.next_id == self.next_id
            &&& post.chunk_count == self.chunk_count
            &&& version.id().get() < id_limit
            &&& index < BlockKey::INDEX_LIMIT
            &&& index * BLOCK_SIZE_U64 < version.size()
            &&& chunk < self.chunk_count
            &&& self.chunks@[chunk as int] is None
            &&& self.block_absent(key)
            &&& !self.blocks@.contains(key.packed())
            &&& key@ == (version.id(), index)
            &&& post.chunks@ == self.chunks@.update(chunk as int, Some(key))
            &&& post.blocks@ == self.blocks@.insert(key.packed())
        }

        spec fn unchanged(self, post: &Self) -> bool {
            &&& post.wf()
            &&& post.minimum_new_id == self.minimum_new_id
            &&& post.next_id == self.next_id
            &&& post.chunk_count == self.chunk_count
            &&& post.chunks@ == self.chunks@
            &&& post.blocks@ == self.blocks@
        }
    }

    #[cfg_attr(verus_only, verus_spec(state =>
        ensures
            minimum_new_id > FileVersionId::LIMIT ==> state is None,
            minimum_new_id <= FileVersionId::LIMIT ==> match state {
                Some(state) => {
                    &&& state.wf()
                    &&& state.minimum_new_id == minimum_new_id
                    &&& state.next_id == minimum_new_id
                    &&& state.chunk_count == chunk_count
                    &&& state.blocks@ == Set::<u64>::empty()
                    &&& forall|c: int|
                        #![trigger state.chunks@[c]]
                        0 <= c < chunk_count ==> state.chunks@[c] is None
                }
                None => false,
            },
    ))]
    fn new(minimum_new_id: u64, chunk_count: u32) -> Option<Self> {
        if minimum_new_id > FileVersionId::LIMIT {
            return None;
        }
        Some(Self {
            minimum_new_id,
            next_id: minimum_new_id,
            chunk_count,
            chunks: vec![None; chunk_count as usize],
            blocks: HashSet::new(),
        })
    }

    #[cfg_attr(verus_only, verus_spec(inserted =>
        requires
            old(self).wf(),
            id_limit <= old(self).next_id,
        ensures
            match inserted {
                Some(key) => old(self)
                    .inserted_block(final(self), version, index, chunk, id_limit, key),
                None => old(self).unchanged(final(self)),
            },
    ))]
    fn insert_block(
        &mut self,
        version: FileVersion,
        index: u32,
        chunk: u32,
        id_limit: u64,
    ) -> Option<BlockKey> {
        if version.id().get() >= id_limit
            || index >= BlockKey::INDEX_LIMIT
            || u64::from(index) * BLOCK_SIZE_U64 >= version.size()
            || chunk >= self.chunk_count
        {
            return None;
        }
        let slot = chunk as usize;
        if self.chunks[slot].is_some() {
            return None;
        }
        let key = BlockKey::new(version.id(), index);
        if !self.blocks.insert(key.packed()) {
            #[cfg(verus_only)]
            proof! {
                assert(self.blocks@ =~= old(self).blocks@);
            }
            return None;
        }
        #[cfg(verus_only)]
        proof! {
            assert forall|c: int|
                #![trigger old(self).chunks@[c]]
                0 <= c < old(self).chunks@.len() implies old(self).chunks@[c] != Some(key) by {
                if let Some(other) = old(self).chunks@[c] {
                    BlockKey::lemma_packed_injective(other, key);
                }
            };
        }
        self.chunks[slot] = Some(key);
        Some(key)
    }

    #[cfg_attr(verus_only, verus_spec(restored =>
        requires
            old(self).wf(),
        ensures
            match restored {
                Some(key) => old(self).inserted_block(
                    final(self), version, index, chunk@, old(self).minimum_new_id, key,
                ),
                None => old(self).unchanged(final(self)),
            },
    ))]
    fn restore_base_block(
        &mut self,
        version: FileVersion,
        index: u32,
        chunk: ChunkId,
    ) -> Option<BlockKey> {
        self.insert_block(version, index, chunk.index(), self.minimum_new_id)
    }

    #[cfg_attr(verus_only, verus_spec(
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            final(self).minimum_new_id == old(self).minimum_new_id,
            final(self).chunk_count == old(self).chunk_count,
            final(self).chunks@ == old(self).chunks@,
            final(self).blocks@ == old(self).blocks@,
            old(self).next_id <= final(self).next_id <= FileVersionId::LIMIT,
            version.id().get() < final(self).next_id,
    ))]
    fn apply_path(&mut self, version: FileVersion) {
        // A RAM version can reach disk for the first time after a newer base.
        let id = version.id().get();
        let candidate = id + 1;
        if candidate > self.next_id {
            self.next_id = candidate;
        }
    }

    #[cfg_attr(verus_only, verus_spec(added =>
        requires
            old(self).wf(),
        ensures
            match added {
                Some(key) => old(self)
                    .inserted_block(final(self), version, index, chunk, old(self).next_id, key),
                None => old(self).unchanged(final(self)),
            },
    ))]
    fn apply_add(&mut self, version: FileVersion, index: u32, chunk: u32) -> Option<BlockKey> {
        self.insert_block(version, index, chunk, self.next_id)
    }

    #[cfg_attr(verus_only, verus_spec(freed =>
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            final(self).minimum_new_id == old(self).minimum_new_id,
            final(self).next_id == old(self).next_id,
            final(self).chunk_count == old(self).chunk_count,
            match freed {
                Some(key) => {
                    &&& chunk < old(self).chunk_count
                    &&& old(self).chunks@[chunk as int] == Some(key)
                    &&& final(self).chunks@ == old(self).chunks@.update(chunk as int, None)
                    &&& final(self).blocks@ == old(self).blocks@.remove(key.packed())
                    &&& final(self).block_absent(key)
                }
                None => {
                    &&& final(self).chunks@ == old(self).chunks@
                    &&& final(self).blocks@ == old(self).blocks@
                    &&& (chunk >= old(self).chunk_count
                        || old(self).chunks@[chunk as int] is None)
                }
            },
    ))]
    fn apply_free(&mut self, chunk: u32) -> Option<BlockKey> {
        if chunk >= self.chunk_count {
            return None;
        }
        let slot = chunk as usize;
        let key = self.chunks[slot]?;
        let packed = key.packed();
        self.chunks[slot] = None;
        self.blocks.remove(&packed);
        #[cfg(verus_only)]
        proof! {
            assert forall|c: int|
                #![trigger self.chunks@[c]]
                0 <= c < self.chunks@.len() implies {
                    &&& self.chunks@[c] != Some(key)
                    &&& match self.chunks@[c] {
                        Some(other) => {
                            &&& other@.0.get() < self.next_id
                            &&& other@.1 < BlockKey::INDEX_LIMIT
                            &&& self.blocks@.contains(other.packed())
                        }
                        None => true,
                    }
                } by {
                if c != slot as int {
                    if let Some(other) = old(self).chunks@[c] {
                        assert(old(self).chunks@[slot as int] == Some(key));
                        assert(other != key);
                        BlockKey::lemma_packed_injective(other, key);
                    }
                }
            };
        }
        Some(key)
    }

    #[cfg_attr(verus_only, verus_spec(parts =>
        requires
            self.wf(),
        ensures
            parts.0 == self.next_id,
            parts.0 <= FileVersionId::LIMIT,
            parts.1@ == self.chunks@,
            parts.1@.len() == self.chunk_count as int,
            Self::seq_unique_blocks(parts.1@),
    ))]
    fn into_parts(self) -> (u64, Vec<Option<BlockKey>>) {
        (self.next_id, self.chunks)
    }
}

struct LogReplay {
    chunks: ReplayChunks,
    versions: BTreeMap<u64, VersionOnDisk>,
    paths: BTreeMap<Box<[u8]>, u64>,
}

impl LogReplay {
    fn new(base: LogBase, chunks: u32) -> Option<Self> {
        let mut replay = Self {
            chunks: ReplayChunks::new(base.next_id, chunks)?,
            versions: BTreeMap::new(),
            paths: BTreeMap::new(),
        };
        for mut version in base.versions {
            for (index, chunk) in version.blocks.drain(..) {
                replay
                    .chunks
                    .restore_base_block(version.version, index, chunk)?;
            }
            let id = version.version.id().get();
            replay.paths.insert(version.path.clone(), id);
            replay.versions.insert(id, version);
        }
        Some(replay)
    }

    fn apply(&mut self, entry: LogEntry) -> Option<()> {
        match entry {
            LogEntry::Path(version) => {
                let id = version.version.id().get();
                if self.versions.contains_key(&id) {
                    return None;
                }
                self.chunks.apply_path(version.version);
                self.paths.insert(version.path.clone(), id);
                self.versions.insert(id, version);
            }
            LogEntry::Add {
                version,
                index,
                chunk,
            } => {
                let version = self.versions.get(&version)?.version;
                self.chunks.apply_add(version, index, chunk)?;
            }
            LogEntry::Free(chunk) => {
                self.chunks.apply_free(chunk)?;
            }
        }
        Some(())
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::unwrap_used,
        reason = "The chunk table uses u32 indices and references live versions."
    )]
    fn into_base(mut self) -> LogBase {
        let (next_id, chunks) = self.chunks.into_parts();
        for (chunk, key) in chunks.into_iter().enumerate() {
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
        LogBase::new(next_id, versions)
    }
}

#[cfg(test)]
#[cfg(all(unix, not(feature = "shuttle")))]
mod tests;
