use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::cache::storage::disk::CacheFileOwner;
use crate::cache::storage::persistence::{CommittedLogPrefixes, PersistenceLog};
use crate::io::file_system::FileSystem;

struct LogFixture {
    _directory: tempfile::TempDir,
    file: PersistenceLog,
    boot: BootId,
}

impl LogFixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cache");
        let file_system = FileSystem::default();
        let opened = file_system.open_cache_file(&path, false).unwrap();
        CacheFileOwner::new([7; 16])
            .claim(std::slice::from_ref(&opened))
            .unwrap();
        Self {
            file: PersistenceLog::at(&file_system, &path.with_extension("log"), &[opened], 4)
                .unwrap()
                .unwrap(),
            boot: BootId::current(&file_system).unwrap(),
            _directory: directory,
        }
    }

    fn base(&self) -> Vec<u8> {
        DiskLog::base(&Self::sample_base(), self.file.layout(), self.boot)
    }

    fn sample_base() -> LogBase {
        LogBase::new(
            3,
            vec![VersionOnDisk::new(
                b"a".as_slice().into(),
                "v1".into(),
                FileVersion::named(FileVersionId::new(1), 2 * BLOCK_SIZE_U64).unwrap(),
                vec![(0, ChunkId::new(0))],
            )],
        )
    }

    fn path(id: u64, path: &[u8]) -> LogEntry {
        LogEntry::Path(VersionOnDisk::new(
            path.into(),
            "v2".into(),
            FileVersion::named(FileVersionId::new(id), BLOCK_SIZE_U64).unwrap(),
            Vec::new(),
        ))
    }

    fn add(version: u64, index: u32, chunk: u32) -> LogEntry {
        LogEntry::Add {
            version,
            index,
            chunk,
        }
    }

    fn replay(&self, bytes: &[u8]) -> Option<LogBase> {
        DiskLog::replay(bytes, self.file.layout(), self.boot)
    }

    fn with_entries(&self, entries: &[LogEntry]) -> Vec<u8> {
        let mut bytes = self.base();
        bytes.extend(DiskLog::record(entries));
        bytes
    }

    fn raw_record(body: &[u8]) -> Vec<u8> {
        let mut header = [0u8; 8];
        header[0..4].copy_from_slice(&(body.len() as u32).to_le_bytes());
        header[4..8].copy_from_slice(&crc32c::crc32c(body).to_le_bytes());
        let mut out = LogWriter::default();
        out.raw(&header);
        out.u32(crc32c::crc32c(&header));
        out.raw(body);
        out.0
    }
}

#[test]
fn replay_applies_paths_adds_and_frees_in_order() {
    let fixture = LogFixture::new();
    assert_eq!(
        fixture.replay(&fixture.base()),
        Some(LogFixture::sample_base())
    );
    let bytes = fixture.with_entries(&[
        LogEntry::Free(0),
        LogFixture::path(7, b"b"),
        LogFixture::add(7, 0, 0),
        LogFixture::add(1, 1, 2),
    ]);
    let replayed = fixture.replay(&bytes).unwrap();
    assert_eq!(replayed.next_id(), 8);
    assert_eq!(replayed.versions()[0].blocks(), &[(1, ChunkId::new(2))]);
    assert_eq!(replayed.versions()[1].path(), b"b");
    assert_eq!(replayed.versions()[1].blocks(), &[(0, ChunkId::new(0))]);
    assert_eq!(
        LogBase::decode(
            &replayed.encode(fixture.file.layout()),
            fixture.file.layout()
        ),
        Some(replayed)
    );
}

#[test]
fn a_last_record_cut_short_in_its_header_or_body_replays_the_prefix() {
    let fixture = LogFixture::new();
    let prefix = fixture.with_entries(&[LogFixture::add(1, 1, 2)]);
    let expected = fixture.replay(&prefix);
    assert_ne!(expected, Some(LogFixture::sample_base()));
    let record = DiskLog::record(&[LogEntry::Free(0), LogFixture::add(1, 0, 1)]);
    for cut in 0..record.len() {
        let bytes = [&prefix[..], &record[..cut]].concat();
        assert_eq!(fixture.replay(&bytes), expected, "cut {cut}");
    }
}

#[test]
fn a_complete_record_with_a_bad_crc_starts_cold_in_the_middle_or_at_the_end() {
    let fixture = LogFixture::new();
    let prefix = fixture.with_entries(&[LogFixture::add(1, 1, 2)]);
    let record = DiskLog::record(&[LogEntry::Free(0), LogFixture::add(1, 0, 1)]);
    let following = DiskLog::record(&[LogEntry::Free(2)]);
    for at in 0..record.len() {
        let mut corrupt = record.clone();
        corrupt[at] ^= 1;
        let last = [&prefix[..], &corrupt].concat();
        assert_eq!(fixture.replay(&last), None, "last record, byte {at}");
        let middle = [&last[..], &following].concat();
        assert_eq!(fixture.replay(&middle), None, "middle record, byte {at}");
    }
}

#[test]
fn zero_length_record_and_zeroed_region_start_cold() {
    let fixture = LogFixture::new();
    let prefix = fixture.with_entries(&[LogFixture::add(1, 1, 2)]);
    let following = DiskLog::record(&[LogEntry::Free(0)]);
    let zero_len_valid_header = LogFixture::raw_record(&[]);
    assert_eq!(
        fixture.replay(&[&prefix[..], &zero_len_valid_header].concat()),
        None,
        "zero-length record at end"
    );
    assert_eq!(
        fixture.replay(&[&prefix[..], &zero_len_valid_header, &following].concat()),
        None,
        "zero-length record in middle"
    );
    for zeros in [vec![0u8; DiskLog::RECORD_HEADER_LEN], vec![0u8; 32]] {
        assert_eq!(
            fixture.replay(&[&prefix[..], &zeros].concat()),
            None,
            "zeroed tail of {} bytes",
            zeros.len()
        );
        assert_eq!(
            fixture.replay(&[&prefix[..], &zeros, &following].concat()),
            None,
            "zeroed gap of {} bytes before Free",
            zeros.len()
        );
    }
}

#[test]
fn high_bit_flip_in_record_length_before_free_starts_cold() {
    let fixture = LogFixture::new();
    let base = fixture.base();
    let first = DiskLog::record(&[LogFixture::add(1, 1, 2)]);
    let free = DiskLog::record(&[LogEntry::Free(0)]);
    for byte in 0..4 {
        for bit in 0..8 {
            let mut corrupt = first.clone();
            corrupt[byte] ^= 1u8 << bit;
            let len = u32::from_le_bytes(corrupt[0..4].try_into().unwrap()) as usize;
            let bytes = [&base[..], &corrupt, &free].concat();
            if byte == 3 && bit == 7 {
                assert!(
                    len > bytes.len() - base.len() - DiskLog::RECORD_HEADER_LEN,
                    "high-bit flip makes len exceed remaining log bytes"
                );
            }
            assert_eq!(
                fixture.replay(&bytes),
                None,
                "len byte {byte} bit {bit} flip must start cold instead of dropping Free"
            );
        }
    }
}

#[test]
fn a_log_of_another_boot_starts_cold() {
    let fixture = LogFixture::new();
    let mut other_boot = fixture.base();
    assert_eq!(fixture.replay(&other_boot), Some(LogFixture::sample_base()));
    other_boot[12] ^= 1;
    assert_eq!(fixture.replay(&other_boot), None);
}

#[test]
fn replay_rejects_impossible_ownership_and_reused_version_ids() {
    let fixture = LogFixture::new();
    let impossible = [
        vec![LogFixture::add(1, 1, 0)],
        vec![LogFixture::add(1, 0, 1)],
        vec![LogFixture::add(2, 0, 1)],
        vec![LogFixture::add(1, 2, 1)],
        vec![LogFixture::add(1, BlockKey::INDEX_LIMIT, 1)],
        vec![LogFixture::add(1, 1, 4)],
        vec![LogFixture::add(u64::MAX, 0, 1)],
        vec![LogEntry::Free(1)],
        vec![LogEntry::Free(4)],
        vec![LogEntry::Free(0), LogEntry::Free(0)],
        vec![LogFixture::path(1, b"b")],
        vec![LogFixture::path(2, b"b")],
        vec![LogFixture::path(3, b"b"), LogFixture::path(3, b"c")],
        vec![LogFixture::path(
            3,
            &vec![b'p'; PathTable::MAX_PATH_LEN + 1],
        )],
        vec![LogEntry::Path(VersionOnDisk::new(
            b"b".as_slice().into(),
            "e".repeat(PathTable::MAX_ETAG_LEN + 1).into(),
            FileVersion::named(FileVersionId::new(3), BLOCK_SIZE_U64).unwrap(),
            Vec::new(),
        ))],
    ];
    for entries in impossible {
        assert_eq!(fixture.replay(&fixture.with_entries(&entries)), None);
    }
    let largest = fixture.with_entries(&[LogFixture::path(FileVersionId::LIMIT - 1, b"b")]);
    assert_eq!(
        fixture.replay(&largest).unwrap().next_id(),
        FileVersionId::LIMIT
    );
}

#[test]
fn each_path_field_and_every_entry_tag_is_checked() {
    let fixture = LogFixture::new();
    let path_record = DiskLog::record(&[LogFixture::path(3, b"b")]);
    let body = &path_record[DiskLog::RECORD_HEADER_LEN..];
    for cut in 1..body.len() {
        let bytes = [&fixture.base()[..], &LogFixture::raw_record(&body[..cut])].concat();
        assert_eq!(fixture.replay(&bytes), None, "path cut {cut}");
    }
    for (offset, replacement) in [
        (1, FileVersionId::LIMIT.to_le_bytes()),
        (9, (FileVersion::MAX_SIZE + 1).to_le_bytes()),
    ] {
        let mut malformed = body.to_vec();
        malformed[offset..offset + 8].copy_from_slice(&replacement);
        let bytes = [&fixture.base()[..], &LogFixture::raw_record(&malformed)].concat();
        assert_eq!(fixture.replay(&bytes), None);
    }
    let mut invalid_utf8 = body.to_vec();
    *invalid_utf8.last_mut().unwrap() = 255;
    for malformed in [vec![255], vec![1], vec![2], invalid_utf8] {
        let bytes = [&fixture.base()[..], &LogFixture::raw_record(&malformed)].concat();
        assert_eq!(fixture.replay(&bytes), None);
    }
}

#[test]
fn a_bad_header_or_base_starts_cold() {
    let fixture = LogFixture::new();
    let bytes = fixture.base();
    for cut in 0..bytes.len() {
        assert_eq!(fixture.replay(&bytes[..cut]), None);
    }
    for at in (0..12).chain(28..bytes.len()) {
        let mut corrupt = bytes.clone();
        corrupt[at] ^= 1;
        assert_eq!(fixture.replay(&corrupt), None, "byte {at}");
    }
    let mut wrong_layout = bytes;
    // Keep the base CRC valid: the base's decoder must reject the wrong block size.
    wrong_layout[40 + 12] ^= 1;
    let checksum = crc32c::crc32c(&wrong_layout[40..]);
    wrong_layout[36..40].copy_from_slice(&checksum.to_le_bytes());
    assert_eq!(fixture.replay(&wrong_layout), None);
}

#[test]
fn paths_can_arrive_out_of_id_order_but_ids_never_repeat() {
    let fixture = LogFixture::new();
    let bytes = fixture.with_entries(&[
        LogFixture::path(8, b"a"),
        LogFixture::path(7, b"a"),
        LogFixture::add(7, 0, 1),
        LogFixture::add(8, 0, 2),
    ]);
    let replayed = fixture.replay(&bytes).unwrap();
    assert_eq!(replayed.next_id(), 9);
    assert_eq!(replayed.versions().len(), 1);
    assert_eq!(replayed.versions()[0].version().id().get(), 7);
    assert_eq!(replayed.versions()[0].blocks(), &[(0, ChunkId::new(1))]);
}

/// Naive independent transition oracle for `DiskLog::replay` (`LogBase`).
///
/// Tracks the latest version ID assigned to each path, each chunk's `(version_id, block_index)`
/// owner, and the `next_id` high-water mark directly without calling production `DiskLog::replay`.
struct ReferenceReplayModel {
    next_id: u64,
    versions: BTreeMap<u64, (Box<str>, FileVersion)>,
    latest_path: BTreeMap<Box<[u8]>, u64>,
    chunks: BTreeMap<u32, (u64, u32)>,
}

impl ReferenceReplayModel {
    fn from_base(base: &LogBase) -> Self {
        let mut versions = BTreeMap::new();
        let mut latest_path = BTreeMap::new();
        let mut chunks = BTreeMap::new();
        for entry in base.versions() {
            let id = entry.version().id().get();
            let path: Box<[u8]> = entry.path().into();
            versions.insert(id, (entry.e_tag().into(), entry.version()));
            latest_path.insert(path, id);
            for &(index, chunk) in entry.blocks() {
                chunks.insert(chunk.index(), (id, index));
            }
        }
        Self {
            next_id: base.next_id(),
            versions,
            latest_path,
            chunks,
        }
    }

    fn apply(&mut self, entry: &LogEntry) {
        match entry {
            LogEntry::Path(version) => {
                let id = version.version().id().get();
                self.next_id = self.next_id.max(id + 1);
                let path: Box<[u8]> = version.path().into();
                self.versions
                    .insert(id, (version.e_tag().into(), version.version()));
                self.latest_path.insert(path, id);
            }
            LogEntry::Add {
                version,
                index,
                chunk,
            } => {
                self.chunks.insert(*chunk, (*version, *index));
            }
            LogEntry::Free(chunk) => {
                self.chunks.remove(chunk);
            }
        }
    }

    fn expected_base(&self) -> LogBase {
        let versions = self
            .latest_path
            .iter()
            .filter_map(|(path, &latest_id)| {
                let mut blocks: Vec<(u32, ChunkId)> = self
                    .chunks
                    .iter()
                    .filter_map(|(&chunk, &(ver, block))| {
                        (ver == latest_id).then_some((block, ChunkId::new(chunk)))
                    })
                    .collect();
                if blocks.is_empty() {
                    return None;
                }
                blocks.sort_unstable_by_key(|&(block, _)| block);
                let (e_tag, file_version) = &self.versions[&latest_id];
                Some(VersionOnDisk::new(
                    path.clone(),
                    e_tag.clone(),
                    *file_version,
                    blocks,
                ))
            })
            .collect();
        LogBase::new(self.next_id, versions)
    }
}

struct GeneratedLog {
    bytes: Vec<u8>,
    prefixes: CommittedLogPrefixes,
}

impl GeneratedLog {
    const CHUNKS: usize = 4;

    fn pick_unused_id(
        minimum_new_id: u64,
        high_water: u64,
        used_ids: &BTreeSet<u64>,
        u: &mut arbtest::arbitrary::Unstructured<'_>,
    ) -> arbtest::arbitrary::Result<u64> {
        let window_end = high_water.saturating_add(3);
        let unused: Vec<u64> = (minimum_new_id..=window_end)
            .filter(|id| !used_ids.contains(id))
            .collect();
        Ok(unused[u.choose_index(unused.len())?])
    }

    fn generate(
        fixture: &LogFixture,
        u: &mut arbtest::arbitrary::Unstructured<'_>,
    ) -> arbtest::arbitrary::Result<Self> {
        let sample = LogFixture::sample_base();
        let minimum_new_id = sample.next_id();
        let mut model = ReferenceReplayModel::from_base(&sample);
        let mut bytes = fixture.base();
        assert_eq!(
            fixture.replay(&bytes).as_ref(),
            Some(&model.expected_base())
        );
        let mut prefixes = CommittedLogPrefixes::new(bytes.len(), Some(model.expected_base()));

        let mut used_ids: BTreeSet<u64> = BTreeSet::from([1]);
        let mut versions: Vec<(u64, u32)> = vec![(1, 2)];
        let mut chunks: [Option<(u64, u32)>; Self::CHUNKS] = [Some((1, 0)), None, None, None];
        let paths: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];

        let record_count = u.int_in_range(1..=6)?;
        for _ in 0..record_count {
            let entry_count = u.int_in_range(1..=5)?;
            let mut entries = Vec::with_capacity(entry_count);
            for _ in 0..entry_count {
                let entry = match u.int_in_range(0..=2)? {
                    0 => {
                        let id = Self::pick_unused_id(minimum_new_id, model.next_id, &used_ids, u)?;
                        used_ids.insert(id);
                        let blocks = u.int_in_range(1..=3)?;
                        let path = paths[u.int_in_range(0..=paths.len() - 1)?];
                        versions.push((id, blocks));
                        LogEntry::Path(VersionOnDisk::new(
                            path.into(),
                            format!("e{id}").into(),
                            FileVersion::named(
                                FileVersionId::new(id),
                                u64::from(blocks) * BLOCK_SIZE_U64,
                            )
                            .unwrap(),
                            Vec::new(),
                        ))
                    }
                    1 => {
                        let free_chunks: Vec<usize> = chunks
                            .iter()
                            .enumerate()
                            .filter_map(|(i, slot)| slot.is_none().then_some(i))
                            .collect();
                        let candidates: Vec<(u64, u32)> = versions
                            .iter()
                            .flat_map(|&(ver, count)| (0..count).map(move |idx| (ver, idx)))
                            .filter(|pair| !chunks.contains(&Some(*pair)))
                            .collect();
                        if !free_chunks.is_empty() && !candidates.is_empty() {
                            let chunk = free_chunks[u.int_in_range(0..=free_chunks.len() - 1)?];
                            let (version, index) =
                                candidates[u.int_in_range(0..=candidates.len() - 1)?];
                            chunks[chunk] = Some((version, index));
                            LogEntry::Add {
                                version,
                                index,
                                chunk: chunk as u32,
                            }
                        } else {
                            let id =
                                Self::pick_unused_id(minimum_new_id, model.next_id, &used_ids, u)?;
                            used_ids.insert(id);
                            versions.push((id, 1));
                            LogFixture::path(id, b"fallback")
                        }
                    }
                    _ => {
                        let occupied: Vec<usize> = chunks
                            .iter()
                            .enumerate()
                            .filter_map(|(i, slot)| slot.is_some().then_some(i))
                            .collect();
                        if !occupied.is_empty() {
                            let chunk = occupied[u.int_in_range(0..=occupied.len() - 1)?];
                            chunks[chunk] = None;
                            LogEntry::Free(chunk as u32)
                        } else {
                            let id =
                                Self::pick_unused_id(minimum_new_id, model.next_id, &used_ids, u)?;
                            used_ids.insert(id);
                            versions.push((id, 1));
                            LogFixture::path(id, b"fallback")
                        }
                    }
                };
                model.apply(&entry);
                entries.push(entry);
            }
            bytes.extend(DiskLog::record(&entries));
            let expected = model.expected_base();
            let replayed = fixture
                .replay(&bytes)
                .expect("generated valid multi-record log must replay");
            assert_eq!(
                replayed, expected,
                "DiskLog::replay disagreed with independent ReferenceReplayModel"
            );
            assert_eq!(
                LogBase::decode(
                    &replayed.encode(fixture.file.layout()),
                    fixture.file.layout()
                )
                .as_ref(),
                Some(&expected),
                "compacted LogBase round-trip disagreed with ReferenceReplayModel"
            );
            prefixes.push_valid(bytes.len(), expected);
        }

        Ok(Self { bytes, prefixes })
    }

    fn verify_replay(&self, mutated: &[u8], single_bit_flip: bool, replayed: Option<&LogBase>) {
        if let Some(state) = replayed {
            assert!(
                self.prefixes.contains_state(state),
                "mutated log replayed a state that was never a committed prefix"
            );
        }
        self.prefixes
            .verify_replay(&self.bytes, mutated, single_bit_flip, replayed);
    }
}

#[test]
fn arbtest_multi_record_log_mutations_replay_valid_prefix_or_cold() {
    let fixture = LogFixture::new();
    arbtest::arbtest(|u| {
        let log = GeneratedLog::generate(&fixture, u)?;

        // 1. Arbitrary tail truncation replays the exact last committed prefix (or None before base).
        let cut = u.int_in_range(0..=log.bytes.len())?;
        log.verify_replay(
            &log.bytes[..cut],
            false,
            fixture.replay(&log.bytes[..cut]).as_ref(),
        );

        // 2. Any 1-bit flip in an untruncated log must start cold.
        let mut flipped = log.bytes.clone();
        let offset = u.int_in_range(0..=log.bytes.len() - 1)?;
        let bit = u.int_in_range(0..=7)?;
        flipped[offset] ^= 1u8 << bit;
        log.verify_replay(&flipped, true, fixture.replay(&flipped).as_ref());

        // 3. Zeroing any non-empty slice either starts cold or preserves a valid prefix state.
        let start = u.int_in_range(0..=log.bytes.len() - 1)?;
        let len = u.int_in_range(1..=log.bytes.len() - start)?;
        let mut zeroed = log.bytes.clone();
        zeroed[start..start + len].fill(0);
        log.verify_replay(&zeroed, false, fixture.replay(&zeroed).as_ref());

        // 4. Combining truncation with a bit flip or zeroed slice never fabricates a non-prefix state.
        let mut combined = log.bytes[..cut].to_vec();
        if !combined.is_empty() {
            if u.arbitrary()? {
                let offset = usize::from(u.arbitrary::<u16>()?) % combined.len();
                let bit = u.int_in_range(0..=7)?;
                combined[offset] ^= 1u8 << bit;
            } else {
                let offset = usize::from(u.arbitrary::<u16>()?) % combined.len();
                let len = usize::from(u.int_in_range(1u16..=64)?);
                let end = offset.saturating_add(len).min(combined.len());
                combined[offset..end].fill(0);
            }
        }
        log.verify_replay(&combined, false, fixture.replay(&combined).as_ref());

        Ok(())
    });
}
