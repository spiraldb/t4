#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use super::*;
use crate::cache::storage::cache_file_owner::CacheFileOwner;
use crate::cache::storage::persistence::PersistenceLog;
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
fn miri_base_and_record_round_trip_in_memory() {
    // The layout contains one file stamp for four chunks.
    let mut stamp = LogWriter::default();
    stamp.u32(4);
    stamp.u32(1);
    stamp.raw(&[0; 44]);
    let layout = CacheLayout::decode(&mut LogReader { bytes: &stamp.0 }).unwrap();
    let base = LogFixture::sample_base();
    let bytes = base.encode(&layout);
    for cut in 0..bytes.len() {
        assert_eq!(LogBase::decode(&bytes[..cut], &layout), None, "cut {cut}");
    }
    let decoded = LogBase::decode(&bytes, &layout).unwrap();
    assert_eq!(decoded, base);

    let record = DiskLog::record(&[
        LogEntry::Free(0),
        LogFixture::path(7, b"b"),
        LogFixture::add(7, 0, 0),
    ]);
    let mut input = LogReader { bytes: &record };
    let NextRecord::Complete(bytes) = DiskLog::take_record(&mut input) else {
        panic!("The decoder rejected a complete record.");
    };
    assert!(input.bytes.is_empty());
    let mut body = LogReader { bytes };
    let mut replay = LogReplay::new(decoded, layout.chunk_count().unwrap()).unwrap();
    while !body.bytes.is_empty() {
        replay.apply(LogEntry::decode(&mut body).unwrap()).unwrap();
    }
    let replayed = replay.into_base();
    assert_eq!(replayed.next_id(), 8);
    assert_eq!(replayed.versions().len(), 1);
    assert_eq!(replayed.versions()[0].path(), b"b");
    assert_eq!(replayed.versions()[0].blocks(), &[(0, ChunkId::new(0))]);
}

#[test]
fn miri_record_distinguishes_torn_tails_from_corruption() {
    let mut record = DiskLog::record(&[LogEntry::Free(0), LogFixture::add(1, 0, 1)]);
    for cut in 0..record.len() {
        let mut input = LogReader {
            bytes: &record[..cut],
        };
        assert!(
            matches!(DiskLog::take_record(&mut input), NextRecord::TornTail),
            "cut {cut}"
        );
        record[cut] ^= 1;
        let mut input = LogReader { bytes: &record };
        assert!(
            matches!(DiskLog::take_record(&mut input), NextRecord::Corrupt),
            "byte {cut}"
        );
        record[cut] ^= 1;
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
        vec![LogFixture::path(2, b"b"), LogFixture::path(2, b"c")],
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
    let late = fixture.with_entries(&[LogFixture::path(2, b"b"), LogFixture::add(2, 0, 1)]);
    let replayed = fixture.replay(&late).unwrap();
    assert_eq!(replayed.next_id(), 3);
    assert_eq!(replayed.versions()[1].version().id().get(), 2);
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
