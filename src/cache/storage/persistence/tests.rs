use std::path::Path;

use super::*;
use crate::cache::storage::disk::CacheFileOwner;
use crate::io::file_system::{FileSystem, OpenFile};

const MIB: u64 = 1 << 20;

/// Claimed by one build, as a cache's files are before its log names them.
fn opened(dir: &Path, names: &[&str]) -> Vec<OpenFile> {
    let file_system = FileSystem::default();
    let files: Vec<_> = names
        .iter()
        .map(|name| file_system.open_cache_file(&dir.join(name), false).unwrap())
        .collect();
    CacheFileOwner::new([7; 16]).claim(&files).unwrap();
    files
}

fn on_disk(path: &[u8], id: u64, size: u64, blocks: &[(u32, u32)]) -> VersionOnDisk {
    VersionOnDisk::new(
        path.into(),
        format!("e{id}").into(),
        FileVersion::named(FileVersionId::new(id), size).unwrap(),
        blocks
            .iter()
            .map(|&(index, chunk)| (index, ChunkId::new(chunk)))
            .collect(),
    )
}

fn sample_base() -> LogBase {
    LogBase::new(
        9,
        vec![
            on_disk(b"digest/a.vortex", 3, 2 * MIB, &[(0, 5), (1, 0)]),
            on_disk(b"digest/b", 8, 3 * MIB + 7, &[(3, 2)]),
        ],
    )
}

#[test]
fn a_log_is_replayed_and_rebased_on_each_build() {
    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let path = dir.path().join("elsewhere.log");
    let place = PersistenceLog::at(&FileSystem::default(), &path, &files, 4)
        .unwrap()
        .unwrap();
    assert_eq!(place.path(), path);

    place.seed(&sample_base()).unwrap();
    let kept = place.replay();
    assert_eq!(kept, Some(sample_base()));
    place.rebase(kept.as_ref()).unwrap();
    assert_eq!(place.replay(), Some(sample_base()), "rebased");
}

#[test]
fn a_log_keeps_nothing_once_another_build_claims_one_of_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let log_path = dir.path().join("log");
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let log = |files: &[OpenFile]| {
        PersistenceLog::at(&FileSystem::default(), &log_path, files, 4)
            .unwrap()
            .unwrap()
    };
    log(&files).seed(&sample_base()).unwrap();
    assert_eq!(log(&files).replay(), Some(sample_base()));

    // A build of `cache1` alone, which then writes its chunks.
    CacheFileOwner::new([8; 16]).claim(&files[1..]).unwrap();
    assert_eq!(log(&files).replay(), None);
}

#[test]
fn a_log_of_other_cache_files_keeps_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let log_path = dir.path().join("log");
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let keep = |files: &[OpenFile]| {
        let place = PersistenceLog::at(&FileSystem::default(), &log_path, files, 4)
            .unwrap()
            .unwrap();
        place.seed(&sample_base()).unwrap();
    };
    let reordered = opened(dir.path(), &["cache1", "cache0"]);
    let others = [
        PersistenceLog::at(&FileSystem::default(), &log_path, &files, 5),
        PersistenceLog::at(&FileSystem::default(), &log_path, &files[..1], 4),
        PersistenceLog::at(&FileSystem::default(), &log_path, &reordered, 4),
    ];
    for other in others {
        keep(&files);
        assert_eq!(other.unwrap().unwrap().replay(), None);
    }

    // The first file made again, at the same path: another file.
    keep(&files);
    drop((files, reordered));
    std::fs::remove_file(dir.path().join("cache0")).unwrap();
    let remade = opened(dir.path(), &["cache0", "cache1"]);
    let other = PersistenceLog::at(&FileSystem::default(), &log_path, &remade, 4)
        .unwrap()
        .unwrap();
    assert_eq!(other.replay(), None);
}

#[test]
fn bytes_no_cache_could_have_kept_are_no_base() {
    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let place = PersistenceLog::at(&FileSystem::default(), &dir.path().join("log"), &files, 4)
        .unwrap()
        .unwrap();
    let layout = place.layout();
    let whole = sample_base().encode(layout);
    assert_eq!(LogBase::decode(&whole, layout), Some(sample_base()));
    for cut in 0..whole.len() {
        assert_eq!(LogBase::decode(&whole[..cut], layout), None);
    }
    let longer = [&whole[..], &[0]].concat();
    assert_eq!(LogBase::decode(&longer, layout), None);

    let a = |id, blocks: &[(u32, u32)]| on_disk(b"a", id, 2 * MIB, blocks);
    let b = |id, blocks: &[(u32, u32)]| on_disk(b"b", id, 2 * MIB, blocks);
    let long_path = vec![b'p'; PathTable::MAX_PATH_LEN + 1];
    let long_e_tag = VersionOnDisk::new(
        b"a".as_slice().into(),
        "e".repeat(PathTable::MAX_ETAG_LEN + 1).into(),
        FileVersion::named(FileVersionId::new(1), MIB).unwrap(),
        vec![(0, ChunkId::new(0))],
    );
    let impossible = [
        ("an id not below the next", vec![a(9, &[(0, 0)])]),
        ("an id twice", vec![a(1, &[(0, 0)]), b(1, &[(0, 1)])]),
        ("paths out of order", vec![b(1, &[(0, 0)]), a(2, &[(0, 1)])]),
        ("a path twice", vec![a(1, &[(0, 0)]), a(2, &[(0, 1)])]),
        (
            "a path too long",
            vec![on_disk(&long_path, 1, MIB, &[(0, 0)])],
        ),
        ("an e_tag too long", vec![long_e_tag]),
        ("a chunk twice", vec![a(1, &[(0, 3)]), b(2, &[(0, 3)])]),
        ("a chunk past the tier", vec![a(1, &[(0, 8)])]),
        ("a block past the file", vec![a(1, &[(2, 0)])]),
        ("blocks out of order", vec![a(1, &[(1, 0), (0, 1)])]),
        ("a version with no block", vec![a(1, &[])]),
    ];
    for (what, versions) in impossible {
        let bytes = LogBase {
            next_id: 9,
            versions,
        }
        .encode(layout);
        assert_eq!(LogBase::decode(&bytes, layout), None, "{what}");
    }

    std::fs::write(place.path(), b"no log").unwrap();
    assert_eq!(place.replay(), None);
}

#[test]
fn a_log_only_grows_until_its_next_build_rebases_it() {
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let log = PersistenceLog::at(&FileSystem::default(), &dir.path().join("log"), &files, 4)
        .unwrap()
        .unwrap();
    log.seed(&sample_base()).unwrap();
    let kept = log.replay();
    assert_eq!(kept, Some(sample_base()));
    log.rebase(kept.as_ref()).unwrap();
    let base = std::fs::read(log.path()).unwrap();
    let inode = std::fs::metadata(log.path()).unwrap().ino();
    let version = FileVersion::named(FileVersionId::new(9), MIB).unwrap();
    {
        let mut changes = log.changes();
        changes.path(b"digest/c", "e-9", version);
        changes.flush().unwrap();
        changes.add(
            crate::cache::BlockKey::new(version.id(), 0),
            ChunkId::new(1),
        );
        changes.free(FileVersionId::new(3), ChunkId::new(5));
        changes.flush().unwrap();
    }
    log.finish_and_seal().unwrap();
    let appended = std::fs::read(log.path()).unwrap();
    assert!(appended.starts_with(&base));
    assert_eq!(std::fs::metadata(log.path()).unwrap().ino(), inode);
    let replayed = log.replay().unwrap();
    assert_eq!(replayed.next_id(), 10);
    assert_eq!(replayed.versions()[0].blocks(), &[(1, ChunkId::new(0))]);
    assert_eq!(replayed.versions()[2].blocks(), &[(0, ChunkId::new(1))]);
    log.rebase(Some(&replayed)).unwrap();
    assert_eq!(log.replay(), Some(replayed));
    assert!(std::fs::metadata(log.path()).unwrap().len() < appended.len() as u64);
    assert_ne!(std::fs::metadata(log.path()).unwrap().ino(), inode);
}

#[test]
fn with_no_boot_id_no_log_is_kept_and_an_old_one_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let log_path = dir.path().join("log");
    let log = PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
        .unwrap()
        .unwrap();
    log.seed(&sample_base()).unwrap();
    let path = log.path().to_owned();
    drop(log);
    assert!(path.exists());
    assert!(
        PersistenceLog::at_in_boot(&FileSystem::default(), &log_path, &files, 4, None)
            .unwrap()
            .is_none()
    );
    assert!(
        !path.exists(),
        "a later cache would trust it, though chunks change meanwhile"
    );
}

#[test]
fn online_compaction_triggers_at_max_of_cap_and_base_and_retires_memory_only_paths() {
    use std::num::NonZeroU64;
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let log_path = dir.path().join("log");
    let mut log = PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
        .unwrap()
        .unwrap();
    // Tiny cap below base_bytes: threshold must clamp to base_bytes for amortized O(1).
    log.set_max_log_bytes(NonZeroU64::new(1).unwrap());
    log.rebase(Some(&sample_base())).unwrap();
    let base_len = std::fs::metadata(&log_path).unwrap().len();
    let inode_before = std::fs::metadata(&log_path).unwrap().ino();

    let paths = PathTable::new();
    paths.resume_ids_at(sample_base().next_id());
    paths.restore_versions(sample_base().versions());

    // Add a memory-only version (0 disk blocks): small record below base_bytes does not compact.
    let (mem_only, _) = paths.name(b"digest/mem_only", "em", MIB);
    {
        let mut changes = log.changes();
        changes.path(b"digest/mem_only", "em", mem_only);
        changes.flush().unwrap();
    }
    assert!(log.knows_version(mem_only.id()));
    assert!(!log.compact_if_needed(&paths).unwrap());
    assert_eq!(std::fs::metadata(&log_path).unwrap().ino(), inode_before);

    // Append enough churn to cross base_bytes, then leave a pending Add for a disk version.
    let mut last_disk_version = None;
    for step in 0..16u64 {
        let name = format!("digest/churn-{step:02}-padding-for-record-size");
        let (version, _) = paths.name(name.as_bytes(), "ec", MIB);
        let freed_version = last_disk_version.map_or(FileVersionId::new(8), FileVersion::id);
        let mut changes = log.changes();
        changes.path(name.as_bytes(), "ec", version);
        changes.free(freed_version, ChunkId::new(2));
        changes.add(
            crate::cache::BlockKey::new(version.id(), 0),
            ChunkId::new(2),
        );
        changes.flush().unwrap();
        last_disk_version = Some(version);
    }
    let len_before_compact = std::fs::metadata(&log_path).unwrap().len();
    assert!(len_before_compact >= 2 * base_len);

    assert!(log.compact_if_needed(&paths).unwrap());
    let len_after_compact = std::fs::metadata(&log_path).unwrap().len();
    assert!(len_after_compact < len_before_compact);
    assert_ne!(std::fs::metadata(&log_path).unwrap().ino(), inode_before);

    // Memory-only version was omitted from the compacted base and retired from PathTable.
    assert!(!log.knows_version(mem_only.id()));
    assert_eq!(paths.find(b"digest/mem_only", "em", MIB), None);

    // Disk-resident version remains known and in PathTable; next_id >= paths.next_id().
    let last = last_disk_version.unwrap();
    assert!(log.knows_version(last.id()));
    let replayed = log.replay().unwrap();
    assert!(replayed.next_id() >= paths.next_id());
    assert!(
        replayed
            .versions()
            .iter()
            .any(|v| v.version().id() == last.id())
    );
    assert!(
        !log.compact_if_needed(&paths).unwrap(),
        "appended_bytes reset"
    );
}

#[test]
fn online_compaction_failure_invalidates_the_log() {
    use std::num::NonZeroU64;

    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let log_path = dir.path().join("log");
    let mut log = PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
        .unwrap()
        .unwrap();
    log.set_max_log_bytes(NonZeroU64::new(1).unwrap());
    log.rebase(Some(&sample_base())).unwrap();

    let paths = PathTable::new();
    paths.resume_ids_at(sample_base().next_id());
    paths.restore_versions(sample_base().versions());
    for step in 0..16u64 {
        let name = format!("digest/fail-churn-{step:02}-padding");
        let (version, _) = paths.name(name.as_bytes(), "ef", MIB);
        let mut changes = log.changes();
        changes.path(name.as_bytes(), "ef", version);
        changes.flush().unwrap();
    }
    assert!(log.replay().is_some());
    let tmp_dir = dir.path().join("log.tmp");
    std::fs::create_dir(&tmp_dir).unwrap();

    assert!(log.compact_if_needed(&paths).is_err());
    assert!(log.replay().is_none());
    assert!(
        CacheFileOwner::of(&files[0]).unwrap().is_some(),
        "ordinary I/O errors must preserve cache file owner stamps"
    );
    assert!(
        log.compact_if_needed(&paths).is_err(),
        "failure stays latched"
    );
    let mut changes = log.changes();
    changes.free(FileVersionId::new(3), ChunkId::new(0));
    assert!(changes.flush().is_err(), "no append past failed compaction");
    drop(changes);

    // Replacing a path 10,000 times after permanent failure must retain zero pending entries or IDs.
    for step in 0..10_000u64 {
        let tag = format!("post-fail-{step}");
        let (version, _) = paths.name(b"digest/after-fail", &tag, MIB);
        let mut changes = log.changes();
        changes.path(b"digest/after-fail", &tag, version);
        changes.add(
            crate::cache::BlockKey::new(version.id(), 0),
            ChunkId::new(0),
        );
        changes.free(version.id(), ChunkId::new(0));
    }
    assert_eq!(log.pending_metadata_counts(), (0, 0));
}

#[test]
fn online_compaction_rejects_and_truncates_incomplete_log_file() {
    use std::num::NonZeroU64;

    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let log_path = dir.path().join("log");
    let mut log = PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
        .unwrap()
        .unwrap();
    log.set_max_log_bytes(NonZeroU64::new(1).unwrap());
    log.rebase(Some(&sample_base())).unwrap();

    let paths = PathTable::new();
    paths.resume_ids_at(sample_base().next_id());
    paths.restore_versions(sample_base().versions());
    for step in 0..16u64 {
        let name = format!("digest/truncated-log-churn-{step:02}-padding");
        let (version, _) = paths.name(name.as_bytes(), "et", MIB);
        let mut changes = log.changes();
        changes.path(name.as_bytes(), "et", version);
        changes.flush().unwrap();
    }
    // Shorten the log file by 3 bytes (creating a torn tail record that startup replay would
    // otherwise tolerate) and verify live compaction truncates the open log descriptor to zero
    // bytes without unlinking by pathname.
    let full_len = std::fs::metadata(&log_path).unwrap().len();
    let shortened = std::fs::OpenOptions::new()
        .write(true)
        .open(&log_path)
        .unwrap();
    shortened.set_len(full_len - 3).unwrap();
    drop(shortened);

    let err = log.compact_if_needed(&paths).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        std::fs::metadata(&log_path).unwrap().len(),
        0,
        "incomplete log descriptor must be truncated to zero bytes"
    );
    assert_eq!(
        CacheFileOwner::of(&files[0]).unwrap(),
        None,
        "damaged log must also clear leading cache file owners for cold recovery"
    );
    assert_eq!(log.replay(), None);
}

#[test]
fn online_compaction_rejects_sparse_extended_log_before_allocation() {
    use std::num::NonZeroU64;

    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["cache0", "cache1"]);
    let log_path = dir.path().join("log");
    let mut log = PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
        .unwrap()
        .unwrap();
    log.set_max_log_bytes(NonZeroU64::new(1).unwrap());
    log.rebase(Some(&sample_base())).unwrap();

    let paths = PathTable::new();
    paths.resume_ids_at(sample_base().next_id());
    for step in 0..16u64 {
        let name = format!("digest/sparse-extended-churn-{step:02}-padding");
        let (version, _) = paths.name(name.as_bytes(), "es", MIB);
        let mut changes = log.changes();
        changes.path(name.as_bytes(), "es", version);
        changes.flush().unwrap();
    }

    // Externally extend the log to a 1 GiB sparse file; compaction must reject the descriptor
    // size mismatch before reading or allocating a 1 GiB buffer.
    let extended = std::fs::OpenOptions::new()
        .write(true)
        .open(&log_path)
        .unwrap();
    extended.set_len(1 << 30).unwrap();
    drop(extended);

    let err = log.compact_if_needed(&paths).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(std::fs::metadata(&log_path).unwrap().len(), 0);
    assert_eq!(log.replay(), None);
}

#[test]
fn online_compaction_resolves_relative_path_and_preserves_replaced_unrelated_file() {
    use std::num::NonZeroU64;

    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["cache0", "cache1"]);

    // 1. Relative path passed at open is anchored to `current_dir()`.
    let relative = Path::new("target/test-relative-t4.log");
    let rel_log = PersistenceLog::at(&FileSystem::default(), relative, &files, 4)
        .unwrap()
        .unwrap();
    assert!(rel_log.path().is_absolute());
    assert!(rel_log.path().ends_with(relative));

    // 2. Replacement before compaction starts: invalidates the open log descriptor without
    // deleting or modifying the unrelated replacement file.
    let log_path = dir.path().join("log");
    let mut log = PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
        .unwrap()
        .unwrap();
    log.set_max_log_bytes(NonZeroU64::new(1).unwrap());
    log.rebase(Some(&sample_base())).unwrap();

    let paths = PathTable::new();
    paths.resume_ids_at(sample_base().next_id());
    for step in 0..16u64 {
        let name = format!("digest/replaced-path-churn-{step:02}-padding");
        let (version, _) = paths.name(name.as_bytes(), "er", MIB);
        let mut changes = log.changes();
        changes.path(name.as_bytes(), "er", version);
        changes.flush().unwrap();
    }

    let other_path = dir.path().join("unrelated");
    std::fs::write(&other_path, b"unrelated-important-file").unwrap();
    std::fs::rename(&other_path, &log_path).unwrap();

    let err = log.compact_if_needed(&paths).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        std::fs::read(&log_path).unwrap(),
        b"unrelated-important-file",
        "compaction cleanup must never delete an unrelated file at the log pathname"
    );
    assert!(
        PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
            .unwrap()
            .is_none(),
        "detected log replacement must clear cache-file owner stamps for cold restart"
    );

    // 3. Replacement during compaction (after initial identity check & replay, before rename):
    // pre-rename target identity recheck aborts publication, cleans up `<log>.tmp`, clears
    // cache-file owner stamps, and leaves the replacement file intact.
    let mid_files = opened(dir.path(), &["mid_cache0", "mid_cache1"]);
    let mid_log_path = dir.path().join("mid-log");
    let mut mid_tmp = mid_log_path.as_os_str().to_owned();
    mid_tmp.push(".tmp");
    let mid_tmp_path = std::path::PathBuf::from(mid_tmp);
    let mut mid_log = PersistenceLog::at(&FileSystem::default(), &mid_log_path, &mid_files, 4)
        .unwrap()
        .unwrap();
    mid_log.set_max_log_bytes(NonZeroU64::new(1).unwrap());
    mid_log.rebase(Some(&sample_base())).unwrap();

    let mid_paths = PathTable::new();
    mid_paths.resume_ids_at(sample_base().next_id());
    for step in 0..16u64 {
        let name = format!("digest/mid-replay-replace-{step:02}-padding");
        let (version, _) = mid_paths.name(name.as_bytes(), "em", MIB);
        let mut changes = mid_log.changes();
        changes.path(name.as_bytes(), "em", version);
        changes.flush().unwrap();
    }

    let err = mid_log
        .compact_if_needed_with_hooks(
            &mid_paths,
            || {
                let rep = dir.path().join("mid-unrelated");
                std::fs::write(&rep, b"replaced-during-replay").unwrap();
                std::fs::rename(&rep, &mid_log_path).unwrap();
            },
            || {},
        )
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(!mid_tmp_path.exists(), "<log>.tmp must be cleaned up");
    assert_eq!(
        std::fs::read(&mid_log_path).unwrap(),
        b"replaced-during-replay",
        "replacement during replay must not be overwritten by rename"
    );
    assert!(
        PersistenceLog::at(&FileSystem::default(), &mid_log_path, &mid_files, 4)
            .unwrap()
            .is_none(),
        "mid-replay replacement must clear cache-file owner stamps for cold restart"
    );

    // 4. Replacement immediately after `rename`: retaining `<log>.tmp`'s open append descriptor
    // across `rename` prevents subsequent appends from ever writing into the replacement file.
    let post_files = opened(dir.path(), &["post_cache0", "post_cache1"]);
    let post_log_path = dir.path().join("post-log");
    let mut post_log = PersistenceLog::at(&FileSystem::default(), &post_log_path, &post_files, 4)
        .unwrap()
        .unwrap();
    post_log.set_max_log_bytes(NonZeroU64::new(1).unwrap());
    post_log.rebase(Some(&sample_base())).unwrap();

    let post_paths = PathTable::new();
    post_paths.resume_ids_at(sample_base().next_id());
    for step in 0..16u64 {
        let name = format!("digest/post-rename-replace-{step:02}-padding");
        let (version, _) = post_paths.name(name.as_bytes(), "ep", MIB);
        let mut changes = post_log.changes();
        changes.path(name.as_bytes(), "ep", version);
        changes.flush().unwrap();
    }

    assert!(
        post_log
            .compact_if_needed_with_hooks(
                &post_paths,
                || {},
                || {
                    let rep = dir.path().join("post-unrelated");
                    std::fs::write(&rep, b"replaced-after-rename").unwrap();
                    std::fs::rename(&rep, &post_log_path).unwrap();
                },
            )
            .unwrap()
    );

    for step in 0..16u64 {
        let name = format!("digest/after-post-rename-{step:02}-padding");
        let (version, _) = post_paths.name(name.as_bytes(), "ep2", MIB);
        let mut changes = post_log.changes();
        changes.path(name.as_bytes(), "ep2", version);
        changes.flush().unwrap();
    }
    assert_eq!(
        std::fs::read(&post_log_path).unwrap(),
        b"replaced-after-rename",
        "retained base descriptor must never append into a post-rename replacement file"
    );

    let next_err = post_log.compact_if_needed(&post_paths).unwrap_err();
    assert_eq!(next_err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        std::fs::read(&post_log_path).unwrap(),
        b"replaced-after-rename"
    );
}

#[test]
fn write_pending_splits_entries_across_multiple_records_within_body_cap() {
    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["split0", "split1"]);
    let log_path = dir.path().join("split.log");
    let log = PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
        .unwrap()
        .unwrap();
    log.rebase(None).unwrap();
    let base_len = std::fs::metadata(&log_path).unwrap().len() as usize;

    let paths = PathTable::new();
    for step in 0..12u32 {
        let name = format!("split/batch/entry-{step:02}-with-padding-bytes.parquet");
        let (version, _) = paths.name(name.as_bytes(), "etag-v1", MIB);
        let mut changes = log.changes();
        changes.path(name.as_bytes(), "etag-v1", version);
        if step < 4 {
            changes.add(
                crate::cache::BlockKey::new(version.id(), 0),
                ChunkId::new(step),
            );
        }
    }

    // Cap = 140 bytes: each ~80-byte `Path` entry (+ optional 17-byte `Add`) fits in <= 140 bytes,
    // while two `Path` entries (~160 bytes) cannot share a single record.
    let cap = 140usize;
    log.flush_pending_chunked(cap).unwrap();
    let raw = std::fs::read(&log_path).unwrap();
    let mut cursor = &raw[base_len..];
    let mut record_count = 0usize;
    while !cursor.is_empty() {
        assert!(cursor.len() >= 12, "complete 12-byte record header");
        let body_len = u32::from_le_bytes(cursor[0..4].try_into().unwrap()) as usize;
        assert!(
            body_len > 0 && body_len <= cap,
            "record {record_count} body_len={body_len} exceeded cap={cap}"
        );
        cursor = &cursor[12 + body_len..];
        record_count += 1;
    }
    assert_eq!(
        record_count, 12,
        "two ~80-byte Path entries exceed 140-byte cap"
    );
    let replayed = log.replay().expect("multi-record flush replays cleanly");
    assert_eq!(replayed.versions().len(), 4);
    assert_eq!(replayed.next_id(), 12);

    // An individual entry whose encoded size exceeds `cap` is rejected before encoding.
    let oversized_etag = "e".repeat(cap);
    let (v_big, _) = paths.name(b"oversized-entry", &oversized_etag, MIB);
    log.changes()
        .path(b"oversized-entry", &oversized_etag, v_big);
    let err = log.flush_pending_chunked(cap).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
fn slow_writer_prunes_unreferenced_pending_versions_while_preserving_logged_replacements() {
    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["slow0", "slow1"]);
    let log_path = dir.path().join("slow.log");
    let mut log = PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
        .unwrap()
        .unwrap();
    log.set_paths_capacity(4);
    let base = sample_base();
    log.rebase(Some(&base)).unwrap();

    let paths = PathTable::with_capacity(std::num::NonZeroUsize::new(4).unwrap());
    paths.resume_ids_at(base.next_id());
    paths.restore_versions(base.versions());
    let replaced_path = base.versions()[0].path().to_vec();

    // Replace a logged base path without adding disk chunks, then churn 400 evicted paths while
    // `DiskWriter` makes zero progress (no flush or compaction).
    let (v_replaced, named) = paths.name(&replaced_path, "etag-replaced", MIB);
    assert!(named);
    log.changes()
        .record_path(&replaced_path, "etag-replaced", v_replaced, &paths);

    for step in 0..400u32 {
        let churn = format!("slow-writer/churn-{step:04}.parquet");
        let (v, named) = paths.name(churn.as_bytes(), "v1", MIB);
        assert!(named);
        log.changes().record_path(churn.as_bytes(), "v1", v, &paths);
        let (pending_len, known_len) = log.pending_metadata_counts();
        assert!(
            pending_len < 132 && known_len < 140,
            "step={step}: pending={pending_len}, known={known_len}"
        );
    }

    // Flushing and replaying must still retire `replaced_path`'s pre-replacement base chunks.
    log.changes().flush().unwrap();
    let replayed = log.replay().expect("pruned pending log replays cleanly");
    assert!(
        replayed
            .versions()
            .iter()
            .all(|v| v.path() != replaced_path.as_slice()),
        "replacement Path entry for logged base path must survive pending pruning"
    );
}

#[test]
fn pending_metadata_pruning_scales_with_retained_entries_and_bounds_scans() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Warm restart with 255 persisted versions + capacity 256 + 512 discarded paths:
    // pruning threshold must advance past the 256 retained live entries so 512 reads perform at
    // most 2 pruning scans (amortized O(1) work per miss) and request zero compactions.
    {
        let files = opened(dir.path(), &["warm_cache"]);
        let mut log = PersistenceLog::at(
            &FileSystem::default(),
            &dir.path().join("warm.log"),
            &files,
            256,
        )
        .unwrap()
        .unwrap();
        log.set_paths_capacity(256);
        let base = LogBase::new(
            255,
            (0..255)
                .map(|i| on_disk(format!("base-{i:03}").as_bytes(), i, MIB, &[(0, i as u32)]))
                .collect(),
        );
        log.rebase(Some(&base)).unwrap();
        let paths = PathTable::with_capacity(std::num::NonZeroUsize::new(256).unwrap());
        paths.resume_ids_at(base.next_id());
        paths.restore_versions(base.versions());
        for i in 0..512u32 {
            let p = format!("discard-{i:03}");
            let (v, _) = paths.name(p.as_bytes(), "tag", MIB);
            log.changes().record_path(p.as_bytes(), "tag", v, &paths);
        }
        assert_eq!(log.pending_prune_scans(), 2);
        assert_eq!(log.pending_metadata_counts(), (256, 511));
        assert!(!log.compact_if_needed(&paths).unwrap());
        assert_eq!(log.replay().unwrap(), base);
    }

    // 2. Replacing 256 persisted base paths under a tiny PathTable capacity (2) + 128 discards:
    // retained replacement entries must expand `next_prune_len` geometrically instead of scanning
    // on every subsequent `record_path`.
    {
        let files = opened(dir.path(), &["replace_cache"]);
        let mut log = PersistenceLog::at(
            &FileSystem::default(),
            &dir.path().join("replace.log"),
            &files,
            512,
        )
        .unwrap()
        .unwrap();
        log.set_paths_capacity(2);
        let base = LogBase::new(
            512,
            (0..512)
                .map(|i| on_disk(format!("base-{i:03}").as_bytes(), i, MIB, &[(0, i as u32)]))
                .collect(),
        );
        log.rebase(Some(&base)).unwrap();
        let paths = PathTable::with_capacity(std::num::NonZeroUsize::new(2).unwrap());
        paths.resume_ids_at(base.next_id());
        paths.restore_versions(base.versions());
        for i in 0..256u32 {
            let p = format!("base-{i:03}");
            let (v, _) = paths.name(p.as_bytes(), "new", MIB);
            log.changes().record_path(p.as_bytes(), "new", v, &paths);
        }
        for i in 0..128u32 {
            let p = format!("discard-{i:03}");
            let (v, _) = paths.name(p.as_bytes(), "tag", MIB);
            log.changes().record_path(p.as_bytes(), "tag", v, &paths);
        }
        assert!(
            log.pending_prune_scans() <= 4,
            "expected <= 4 scans across 384 record_path calls, got {}",
            log.pending_prune_scans()
        );
        log.changes().flush_for_batch(&paths, &[]).unwrap();
        assert_eq!(log.replay().unwrap().versions().len(), 256);

        let mut ids = Vec::new();
        for i in 0..4u32 {
            let p = format!("disk-{i:03}");
            let (v, _) = paths.name(p.as_bytes(), "tag", MIB);
            log.changes().record_path(p.as_bytes(), "tag", v, &paths);
            ids.push(v.id().get());
        }
        for i in 0..4u64 {
            log.changes()
                .free(FileVersionId::new(i), ChunkId::new(i as u32));
        }
        log.changes().flush_for_batch(&paths, &ids).unwrap();
        for (i, id) in ids.iter().enumerate() {
            assert!(log.knows_version(FileVersionId::new(*id)));
            log.changes().add(
                crate::cache::BlockKey::new(FileVersionId::new(*id), 0),
                ChunkId::new(i as u32),
            );
        }
        log.finish_and_seal().unwrap();
        assert_eq!(log.replay().unwrap().versions().len(), 260);
    }
}

#[test]
fn large_multiblock_base_preserves_byte_amortization_while_bounding_flushed_versions() {
    use std::num::NonZeroU64;

    let dir = tempfile::tempdir().unwrap();

    // 1. One persisted version owning 65,536 blocks (~524 KiB base) + capacity 2:
    // 198 single-block replacements (~8 KiB appended) must NOT trigger premature base rewrites.
    {
        let files = opened(dir.path(), &["large_base_cache"]);
        let file = dir.path().join("large_base.log");
        let n = 65_536u32;
        let mut log = PersistenceLog::at(&FileSystem::default(), &file, &files, n + 1)
            .unwrap()
            .unwrap();
        log.set_paths_capacity(2);
        let blocks: Vec<(u32, u32)> = (0..n).map(|i| (i, i)).collect();
        let base = LogBase::new(1, vec![on_disk(b"large", 0, u64::from(n) * MIB, &blocks)]);
        log.rebase(Some(&base)).unwrap();
        let paths = PathTable::with_capacity(std::num::NonZeroUsize::new(2).unwrap());
        paths.resume_ids_at(1);
        paths.restore_versions(base.versions());
        let mut old = None;
        for i in 1..=198u32 {
            let tag = format!("{i:03}");
            let (v, _) = paths.name(b"x", &tag, MIB);
            let mut changes = log.changes();
            changes.record_path(b"x", &tag, v, &paths);
            if let Some(id) = old {
                changes.free(id, ChunkId::new(n));
            }
            changes.flush_for_batch(&paths, &[v.id().get()]).unwrap();
            changes.add(crate::cache::BlockKey::new(v.id(), 0), ChunkId::new(n));
            old = Some(v.id());
            drop(changes);
            assert!(
                !log.compact_if_needed(&paths).unwrap(),
                "replacement {i} must not rewrite 524 KiB base after ~8 KiB of appends"
            );
        }
    }

    // 2. Small base + huge `max_log_bytes` (1 GiB) + capacity 2: flushed version bound still
    // compacts logged versions once `flushed_versions` crosses the base-proportional threshold.
    {
        let files = opened(dir.path(), &["huge_cap_cache"]);
        let file = dir.path().join("huge_cap.log");
        let mut log = PersistenceLog::at(&FileSystem::default(), &file, &files, 4)
            .unwrap()
            .unwrap();
        log.set_max_log_bytes(NonZeroU64::new(1 << 30).unwrap());
        log.set_paths_capacity(2);
        log.rebase(None).unwrap();
        let paths = PathTable::with_capacity(std::num::NonZeroUsize::new(2).unwrap());
        let mut old = None;
        let mut compacted_at = None;
        for i in 1..=96u32 {
            let tag = format!("{i:03}");
            let (v, _) = paths.name(b"x", &tag, MIB);
            let mut changes = log.changes();
            changes.record_path(b"x", &tag, v, &paths);
            if let Some(id) = old {
                changes.free(id, ChunkId::new(0));
            }
            changes.flush_for_batch(&paths, &[v.id().get()]).unwrap();
            changes.add(crate::cache::BlockKey::new(v.id(), 0), ChunkId::new(0));
            old = Some(v.id());
            drop(changes);
            if log.compact_if_needed(&paths).unwrap() {
                compacted_at = Some(i);
                break;
            }
        }
        assert!(
            compacted_at.is_some(),
            "flushed version bound must compact even when max_log_bytes is 1 GiB"
        );
        assert_eq!(log.pending_metadata_counts(), (0, 1));
    }
}

#[test]
fn logged_paths_bound_triggers_compaction_on_large_base_with_small_paths_capacity() {
    use std::num::NonZeroU64;

    let dir = tempfile::tempdir().unwrap();
    let n = 65_536u32;
    let files = opened(dir.path(), &["logged_paths_bound_cache"]);
    let file = dir.path().join("logged_paths_bound.log");
    let mut log = PersistenceLog::at(&FileSystem::default(), &file, &files, n + 1)
        .unwrap()
        .unwrap();
    log.set_max_log_bytes(NonZeroU64::new(1 << 30).unwrap());
    log.set_paths_capacity(4);
    let blocks: Vec<(u32, u32)> = (0..n).map(|i| (i, i)).collect();
    let base = LogBase::new(1, vec![on_disk(b"large", 0, u64::from(n) * MIB, &blocks)]);
    log.rebase(Some(&base)).unwrap();

    let paths = PathTable::with_capacity(std::num::NonZeroUsize::new(4).unwrap());
    paths.resume_ids_at(1);
    paths.restore_versions(base.versions());

    // Churn distinct paths (not the same path): `logged_paths` must trigger compaction once it
    // exceeds `base_path_count + max(2 * paths_capacity, base_path_count, 64)` (65 here, so at 66)
    // rather than scaling to `base_bytes / 24` (>21k).
    let mut old = None;
    let mut compacted_at = None;
    for i in 1..=100u32 {
        let name = format!("distinct-{i:04}");
        let (v, _) = paths.name(name.as_bytes(), "v1", MIB);
        let mut changes = log.changes();
        changes.record_path(name.as_bytes(), "v1", v, &paths);
        if let Some(id) = old {
            changes.free(id, ChunkId::new(n));
        }
        changes.flush_for_batch(&paths, &[v.id().get()]).unwrap();
        changes.add(crate::cache::BlockKey::new(v.id(), 0), ChunkId::new(n));
        old = Some(v.id());
        drop(changes);
        if log.compact_if_needed(&paths).unwrap() {
            compacted_at = Some(i);
            break;
        }
    }
    assert_eq!(
        compacted_at,
        Some(66),
        "logged_paths bound must trigger compaction past base_path_count + max(2 * paths_capacity, base_path_count, 64)"
    );
    assert_eq!(log.pending_metadata_counts(), (0, 2));
}

#[test]
fn large_multi_path_base_with_small_paths_capacity_amortizes_path_compaction() {
    use std::num::NonZeroU64;

    let dir = tempfile::tempdir().unwrap();
    let base_count = 512u32;
    let files = opened(dir.path(), &["large_multipath_base_cache"]);
    let file = dir.path().join("large_multipath_base.log");
    let mut log = PersistenceLog::at(&FileSystem::default(), &file, &files, base_count + 1)
        .unwrap()
        .unwrap();
    log.set_max_log_bytes(NonZeroU64::new(1 << 30).unwrap());
    log.set_paths_capacity(4);

    let base_versions: Vec<VersionOnDisk> = (0..base_count)
        .map(|i| {
            let name = format!("base-{i:04}");
            on_disk(name.as_bytes(), u64::from(i), MIB, &[(0, i)])
        })
        .collect();
    let base = LogBase::new(u64::from(base_count), base_versions);
    log.rebase(Some(&base)).unwrap();

    let paths = PathTable::with_capacity(std::num::NonZeroUsize::new(4).unwrap());
    paths.resume_ids_at(u64::from(base_count));
    paths.restore_versions(base.versions());

    // Appending 640 distinct new paths over a 512-path base with `paths_capacity == 4` must
    // amortize base rewrites (at most 1 compaction, not 10+ full-base rewrites every 64 paths).
    let mut old = None;
    let mut compactions_in_640 = 0usize;
    let mut first_compacted_at = None;
    for i in 1..=1_100u32 {
        let name = format!("churn-{i:04}");
        let (v, _) = paths.name(name.as_bytes(), "v1", MIB);
        let mut changes = log.changes();
        changes.record_path(name.as_bytes(), "v1", v, &paths);
        if let Some(id) = old {
            changes.free(id, ChunkId::new(base_count));
        }
        changes.flush_for_batch(&paths, &[v.id().get()]).unwrap();
        changes.add(
            crate::cache::BlockKey::new(v.id(), 0),
            ChunkId::new(base_count),
        );
        old = Some(v.id());
        drop(changes);
        if log.compact_if_needed(&paths).unwrap() {
            if i <= 640 {
                compactions_in_640 += 1;
            }
            if first_compacted_at.is_none() {
                first_compacted_at = Some(i);
            }
        }
    }
    assert!(
        compactions_in_640 <= 1,
        "expected O(1) amortized compaction over 640 new paths on a 512-path base, got {compactions_in_640}"
    );
    assert_eq!(
        first_compacted_at,
        Some(base_count * 2 + 1),
        "logged_paths must still trigger compaction once it exceeds 2 * base_path_count"
    );
}

#[cfg(all(debug_assertions, not(feature = "__fuzz")))]
#[test]
#[should_panic(expected = "LogBase versions must be strictly ascending by path")]
fn log_base_new_debug_asserts_strictly_ascending_paths() {
    let _ = LogBase::new(
        3,
        vec![
            on_disk(b"digest/b", 1, MIB, &[(0, 0)]),
            on_disk(b"digest/a", 2, MIB, &[(0, 1)]),
        ],
    );
}

#[test]
fn mark_failed_releases_pending_metadata_and_latches_failure() {
    let dir = tempfile::tempdir().unwrap();
    let files = opened(dir.path(), &["fail0", "fail1"]);
    let log_path = dir.path().join("mark_failed.log");
    let log = PersistenceLog::at(&FileSystem::default(), &log_path, &files, 4)
        .unwrap()
        .unwrap();
    log.rebase(Some(&sample_base())).unwrap();
    assert!(log.replay().is_some());

    let paths = PathTable::new();
    paths.resume_ids_at(sample_base().next_id());
    let (pending_v, _) = paths.name(b"digest/unflushed", "v1", MIB);
    log.changes()
        .record_path(b"digest/unflushed", "v1", pending_v, &paths);
    assert!(log.pending_metadata_counts().0 > 0);

    log.mark_failed();
    assert_eq!(log.pending_metadata_counts(), (0, 0));
    assert!(!log.knows_version(FileVersionId::new(3)));
    assert!(log.replay().is_none());

    let (after_v, _) = paths.name(b"digest/after", "v1", MIB);
    log.changes()
        .record_path(b"digest/after", "v1", after_v, &paths);
    assert_eq!(log.pending_metadata_counts(), (0, 0));
    assert!(log.finish_and_seal().is_err());
    assert!(log.replay().is_none());
}

#[test]
fn warm_rebase_invalidates_an_offline_hard_link_before_chunk_reuse() {
    use crate::policy::{Admit, FixedPlacementPolicy};
    use crate::{RemoteByteStream, RemoteCache, RemoteResult, RemoteStorage};
    use bytes::Bytes;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct Source(AtomicUsize);

    #[async_trait::async_trait]
    impl RemoteStorage for Source {
        async fn get(
            &self,
            path: &str,
            _: Option<&str>,
            range: std::ops::Range<u64>,
        ) -> RemoteResult<RemoteByteStream> {
            self.0.fetch_add(1, Ordering::Relaxed);
            let bytes = Bytes::from(vec![path.as_bytes()[0]; (range.end - range.start) as usize]);
            Ok(Box::pin(futures_util::stream::iter([Ok(bytes)])))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("original.log");
    let alternate = dir.path().join("alternate.log");
    let source = Arc::new(Source(AtomicUsize::new(0)));
    let build = |log: &Path| {
        RemoteCache::builder(source.clone())
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("cache"), MIB)
            .with_direct_io(false)
            .with_log_file(log)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };
    let read = |cache: &RemoteCache, path: &str, gets| {
        let file = cache.open(path, Some("v1".into()), MIB);
        let bytes = pollster::block_on(file.read(0..MIB, None)).unwrap();
        assert_eq!(bytes.len(), MIB as usize);
        assert!(
            bytes.iter().all(|&byte| byte == path.as_bytes()[0]),
            "wrong bytes for {path}"
        );
        assert_eq!(source.0.swap(0, Ordering::Relaxed), gets);
    };
    {
        let cache = build(&original);
        read(&cache, "A", 1);
        pollster::block_on(cache.shutdown()).unwrap();
    }
    {
        let cache = build(&original);
        read(&cache, "A", 0);
        pollster::block_on(cache.shutdown()).unwrap();
    }
    std::fs::hard_link(&original, &alternate).unwrap();
    {
        let cache = build(&alternate);
        read(&cache, "A", 0);
        read(&cache, "B", 1);
        pollster::block_on(cache.shutdown()).unwrap();
    }
    assert_eq!(
        std::fs::read(dir.path().join("cache")).unwrap()[crate::PAGE_SIZE],
        b'B'
    );
    let cache = build(&original);
    read(&cache, "A", 1);
    pollster::block_on(cache.shutdown()).unwrap();
    drop(cache);

    // Simulating a kill after `owner.claim` before `<log>.tmp` renames over `<log>`:
    // the next build must detect the owner mismatch and start cold cleanly.
    let cache_file = FileSystem::default()
        .open_cache_file(&dir.path().join("cache"), false)
        .unwrap();
    crate::cache::storage::disk::CacheFileOwner::fresh(&FileSystem::default())
        .unwrap()
        .claim(&[cache_file])
        .unwrap();
    let cache = build(&original);
    read(&cache, "A", 1);
}
