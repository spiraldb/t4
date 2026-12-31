use super::*;

#[test]
fn replay_stops_before_a_foreground_retirement_after_the_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let fs = FileSystem::default();
    let files = [fs
        .open_cache_file(&dir.path().join("cache"), false)
        .unwrap()];
    CacheFileOwner::new([7; 16]).claim(&files).unwrap();
    let log = PersistenceLog::at(&fs, &dir.path().join("log"), &files, 1)
        .unwrap()
        .unwrap()
        .with_max_log_bytes(NonZeroU64::MIN);
    log.rebase(None).unwrap();
    let paths = PathTable::new();
    let tag = "x".repeat(512);
    let (version, _) = paths.name(b"a", &tag, 64);
    let chunk = ChunkId::new(0);
    let mut changes = log.changes();
    changes.path(b"a", &tag, version);
    changes.add(BlockKey::new(version.id(), 0), chunk);
    changes.flush().unwrap();
    drop(changes);

    let mut attempt = log.begin_compaction(&paths).unwrap().unwrap();
    let mut changes = log.changes();
    changes.free(version.id(), chunk);
    changes.retire_versions(&paths, &[version.id()]).unwrap();
    drop(changes);
    assert!(attempt.reader.size().unwrap() > attempt.expected);
    assert!(log.replay().unwrap().versions().is_empty());
    let prefix = log.replay_prefix(&mut attempt).unwrap();
    assert_eq!(prefix.versions().len(), 1);
    assert_eq!(prefix.versions()[0].blocks(), &[(0, chunk)]);
}

#[test]
fn scoped_retirement_tracks_base_and_pending_versions() {
    use crate::cache::storage::PathRetirement;

    let dir = tempfile::tempdir().unwrap();
    let fs = FileSystem::default();
    let files = [fs
        .open_cache_file(&dir.path().join("cache"), false)
        .unwrap()];
    CacheFileOwner::new([7; 16]).claim(&files).unwrap();
    let log = PersistenceLog::at(&fs, &dir.path().join("log"), &files, 4)
        .unwrap()
        .unwrap();
    let base = FileVersion::named(FileVersionId::new(0), 64).unwrap();
    let chunk = ChunkId::new(0);
    log.rebase(Some(&LogBase::new(
        1,
        vec![VersionOnDisk::new(
            b"a".as_slice().into(),
            "one".into(),
            base,
            vec![(0, chunk)],
        )],
    )))
    .unwrap();
    let mut changes = log.changes();
    let mut retired = Vec::new();
    let collect = |changes: &LogChanges<'_>, scope, retired: &mut Vec<FileVersionId>| {
        changes.collect_path_with(b"a", scope, |id| {
            if !retired.contains(&id) {
                retired.push(id);
            }
        });
    };
    collect(
        &changes,
        PathRetirement::ExceptVersion {
            e_tag: "one",
            size: 64,
        },
        &mut retired,
    );
    assert!(retired.is_empty());
    collect(
        &changes,
        PathRetirement::ExceptVersion {
            e_tag: "one",
            size: 65,
        },
        &mut retired,
    );
    let paths = PathTable::new();
    assert_eq!(retired, [base.id()]);
    changes.free(base.id(), chunk);
    assert!(!changes.retire_versions(&paths, &retired).unwrap());
    assert!(!changes.accepts_version(base.id()));

    // The first pending Path has an Add. The second only masks the first on replay.
    let next = FileVersion::named(FileVersionId::new(1), 64).unwrap();
    let last = FileVersion::named(FileVersionId::new(2), 64).unwrap();
    changes.path(b"a", "two", next);
    changes.add(BlockKey::new(next.id(), 0), chunk);
    retired.clear();
    collect(&changes, PathRetirement::OnlyETag("one"), &mut retired);
    assert!(retired.is_empty());
    collect(&changes, PathRetirement::OnlyETag("two"), &mut retired);
    assert_eq!(retired, [next.id()]);
    changes.free(next.id(), chunk);
    assert!(!changes.retire_versions(&paths, &retired).unwrap());
    changes.path(b"a", "three", last);
    retired.clear();
    collect(&changes, PathRetirement::All, &mut retired);
    assert_eq!(retired, [last.id()]);
    assert!(!changes.retire_versions(&paths, &retired).unwrap());
    changes.flush().unwrap();
    retired.clear();
    collect(&changes, PathRetirement::All, &mut retired);
    assert!(retired.is_empty());
    assert!(!changes.accepts_version(next.id()));
    assert!(!changes.accepts_version(last.id()));
    drop(changes);
    assert_eq!(log.replay(), Some(LogBase::new(3, Vec::new())));
}

#[test]
fn a_failed_append_never_appends_past_the_doubtful_record() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("log");
    let file_system = FileSystem::default();
    file_system.write(&path, &[]).unwrap();
    let empty = LogBase::new(0, Vec::new());
    let mut append =
        LogAppend::from_base(file_system.open_existing(&path, false).unwrap(), 0, &empty);
    append.pending.push(LogEntry::Free(0));
    assert!(append.write_pending(&[]).is_err());
    append.file = file_system.write_and_open_read_append(&path, &[]).unwrap();
    assert!(append.write_pending(&[]).is_err());
    assert!(file_system.read(&path).unwrap().is_empty());
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "Older Clippy versions count the assertions in this scenario."
)]
fn base_paths_binary_search_in_place_without_draining_into_logged_paths() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("log");
    let file_system = FileSystem::default();
    let file = file_system.write_and_open_read_append(&path, &[]).unwrap();

    let empty_paths = BasePaths::from_base(&LogBase::new(0, Vec::new()));
    assert_eq!(empty_paths.len(), 0);
    assert!(!empty_paths.contains(b""));
    assert!(!empty_paths.contains(b"base/a"));

    let v0 = FileVersion::named(FileVersionId::new(0), 64).unwrap();
    let v1 = FileVersion::named(FileVersionId::new(1), 64).unwrap();
    let v2 = FileVersion::named(FileVersionId::new(2), 64).unwrap();
    // `BasePaths::from_base` packs `LogBase`'s sorted-unique paths directly in one linear pass.
    let base = LogBase::new(
        3,
        vec![
            VersionOnDisk::new(b"base/a".as_slice().into(), "ea".into(), v0, Vec::new()),
            VersionOnDisk::new(b"base/m".as_slice().into(), "em".into(), v1, Vec::new()),
            VersionOnDisk::new(b"base/z".as_slice().into(), "ez".into(), v2, Vec::new()),
        ],
    );
    let mut append = LogAppend::from_base(file, 0, &base);
    assert_eq!(append.base_paths.len(), 3);
    assert_eq!(append.registered_versions, 3);
    assert!(append.logged_paths.is_empty());
    assert!(append.base_paths.contains(b"base/a"));
    assert!(append.base_paths.contains(b"base/m"));
    assert!(append.base_paths.contains(b"base/z"));
    assert!(!append.base_paths.contains(b""));
    assert!(!append.base_paths.contains(b"base/"));
    assert!(!append.base_paths.contains(b"base/b"));
    assert!(!append.base_paths.contains(b"base/n"));
    assert!(!append.base_paths.contains(b"base/zz"));

    let v3 = FileVersion::named(FileVersionId::new(3), 64).unwrap();
    append.queue_path(b"base/m", "e3", v3);
    assert_eq!(append.logged_paths.len(), 1);
    assert!(append.logged_paths.contains_key(b"base/m".as_slice()));
    assert_eq!(append.pending.len(), 1);

    // `seal` drops unflushed `pending` entries while retaining persisted path metadata so
    // post-shutdown retirements can distinguish persisted paths (`MC-39`) from uncached reads.
    append.queue_path(b"extra", "e3", v3);
    append.seal();
    assert!(append.state == AppendState::Sealed);
    assert!(append.pending.is_empty());
    assert!(!append.has_pending_frees);
    assert!(!append.known_versions.is_empty());
    assert_eq!(append.base_paths.len(), 3);
    assert_eq!(append.logged_paths.len(), 2);

    let mut failed =
        LogAppend::from_base(file_system.open_existing(&path, false).unwrap(), 0, &base);
    let cache_path = directory.path().join("fallback_owner.dat");
    let cache_file = file_system.open_cache_file(&cache_path, false).unwrap();
    CacheFileOwner::new([0x55; 16])
        .claim(std::slice::from_ref(&cache_file))
        .unwrap();
    assert!(CacheFileOwner::of(&cache_file).unwrap().is_some());
    failed.queue_path(b"extra", "e3", v3);
    // `failed.file` was opened read-only (`writable = false`), so `set_size(0)` fails and
    // `mark_failed` falls back to clearing the leading cache-file owner stamp.
    failed.mark_failed(std::slice::from_ref(&cache_file));
    assert!(CacheFileOwner::of(&cache_file).unwrap().is_none());
    assert!(
        failed.state == AppendState::Failed
            && failed.registered_versions == 0
            && failed.known_versions.is_empty()
            && failed.base_paths.bytes.is_empty()
            && failed.logged_paths.is_empty()
    );
}

#[test]
fn at_with_owners_reuses_supplied_owners_without_rereading_leading_page() {
    let dir = tempfile::tempdir().unwrap();
    let fs = FileSystem::default();
    let cache_path = dir.path().join("cache.dat");
    let log_path = dir.path().join("cache.log");
    let file = fs.open_cache_file(&cache_path, false).unwrap();
    let owner = CacheFileOwner::new([0x2A; 16]);

    // An unclaimed file has no leading owner page on disk, so `PersistenceLog::at` returns
    // `None`, while `at_with_owners` succeeds directly from the supplied owner without
    // re-reading page 0.
    assert!(
        PersistenceLog::at(&fs, &log_path, std::slice::from_ref(&file), 4)
            .unwrap()
            .is_none()
    );
    let supplied = PersistenceLog::at_with_owners(
        &fs,
        &log_path,
        std::slice::from_ref(&file),
        std::slice::from_ref(&owner),
        4,
    )
    .unwrap()
    .expect("at_with_owners uses caller-provided owners");

    // Once claimed on disk, `at` and `at_with_owners` produce identical layouts.
    owner.claim(std::slice::from_ref(&file)).unwrap();
    let from_disk = PersistenceLog::at(&fs, &log_path, std::slice::from_ref(&file), 4)
        .unwrap()
        .expect("claimed file opens via PersistenceLog::at");
    assert_eq!(supplied.layout(), from_disk.layout());
}

enum Retirement {
    Forget,
    Fresh,
    Promoted,
}

impl Retirement {
    fn check_compaction(self) {
        use crate::cache::storage::PathRetirement;

        let dir = tempfile::tempdir().unwrap();
        let fs = FileSystem::default();
        let files = [fs
            .open_cache_file(&dir.path().join("cache"), false)
            .unwrap()];
        CacheFileOwner::new([7; 16]).claim(&files).unwrap();
        let log = PersistenceLog::at(&fs, &dir.path().join("log"), &files, 4)
            .unwrap()
            .unwrap()
            .with_max_log_bytes(NonZeroU64::MIN);
        let paths = PathTable::new();
        let (old, _) = paths.name(b"a", "old", 64);
        log.rebase(Some(&LogBase::new(
            paths.next_id(),
            vec![VersionOnDisk::new(
                b"a".as_slice().into(),
                "old".into(),
                old,
                vec![(0, ChunkId::new(0))],
            )],
        )))
        .unwrap();
        let staged =
            matches!(self, Self::Promoted).then(|| paths.stage_read(b"a", "new", 64).unwrap().0);
        // A later ID with a live block forces the promoted ID below the replay high-water mark.
        let tag = "x".repeat(512);
        let (other, _) = paths.name(b"b", &tag, 64);
        let mut changes = log.changes();
        changes.path(b"b", &tag, other);
        changes.add(BlockKey::new(other.id(), 0), ChunkId::new(1));
        changes.flush().unwrap();
        assert!(
            changes
                .append
                .as_ref()
                .unwrap()
                .needs_compaction(1, paths.capacity().get())
        );
        let (new, retired) = match self {
            Self::Forget => (None, paths.forget(b"a", PathRetirement::All)),
            Self::Fresh | Self::Promoted => {
                let (version, retired) = if let Some(staged) = staged {
                    let (committed, retired) = paths.commit_provisional(b"a", "new", staged);
                    assert!(committed);
                    assert!(staged.id() < other.id());
                    (staged, retired)
                } else {
                    let (fresh, retired) = paths.name(b"a", "new", 64);
                    assert!(fresh.id() > other.id());
                    (fresh, retired)
                };
                (Some(version), retired)
            }
        };
        assert_eq!(retired.as_slice(), &[old.id()]);
        changes.free(old.id(), ChunkId::new(0));
        assert!(changes.retire_versions(&paths, retired.as_slice()).unwrap());
        let append = changes.append.as_ref().unwrap();
        assert!(!append.has_pending_frees);
        assert!(!append.logged_paths.is_empty());
        drop(changes);
        assert!(log.compact_if_needed(&paths).unwrap());
        let mut changes = log.changes();
        assert_eq!(paths.find(b"a", "new", 64), new);
        assert!(changes.accepts_version(other.id()));
        if let Some(version) = new {
            changes.path(b"a", "new", version);
            assert!(changes.accepts_version(version.id()));
            changes.add(BlockKey::new(version.id(), 0), ChunkId::new(0));
            changes.flush().unwrap();
        }
        drop(changes);
        let bytes = fs.read(log.path()).unwrap();
        let replayed = DiskLog::replay_complete(&bytes, &log.layout, log.boot).unwrap();
        let mut versions = replayed.versions().iter();
        if let Some(version) = new {
            let restored = versions.next().unwrap();
            assert_eq!(restored.version(), version);
            assert_eq!(restored.blocks(), &[(0, ChunkId::new(0))]);
        }
        let restored = versions.next().unwrap();
        assert_eq!(restored.version(), other);
        assert_eq!(restored.blocks(), &[(0, ChunkId::new(1))]);
        assert!(versions.next().is_none());
    }
}

#[test]
fn retirement_requests_compaction_after_flush() {
    for mode in [Retirement::Forget, Retirement::Fresh, Retirement::Promoted] {
        mode.check_compaction();
    }
}

#[test]
fn retiring_unlogged_post_shutdown_version_keeps_sealed_log_intact() {
    use crate::cache::storage::PathRetirement;

    let dir = tempfile::tempdir().unwrap();
    let fs = FileSystem::default();
    let files = [fs
        .open_cache_file(&dir.path().join("cache"), false)
        .unwrap()];
    CacheFileOwner::new([0x5E; 16]).claim(&files).unwrap();
    let log = PersistenceLog::at(&fs, &dir.path().join("log"), &files, 4)
        .unwrap()
        .unwrap();
    let paths = PathTable::new();
    let persisted = FileVersion::named(FileVersionId::new(0), 64).unwrap();
    let base = LogBase::new(
        1,
        vec![VersionOnDisk::new(
            b"persisted".as_slice().into(),
            "v1".into(),
            persisted,
            vec![(0, ChunkId::new(0))],
        )],
    );
    log.rebase(Some(&base)).unwrap();
    base.restore_paths(&paths);
    log.finish_and_seal().unwrap();

    // Stage a post-shutdown RAM-only provisional version that was never logged, then retire it:
    // `<log>` must remain sealed and replayable.
    let (ram_only, staged) = paths.stage_read(b"ram-only", "v1", 64).unwrap();
    assert!(staged && ram_only.id().get() == 1);
    let mut changes = log.changes();
    assert!(changes.retains_version(persisted.id()));
    assert!(!changes.ensure_path(&paths, persisted.id()));
    let mut retired = paths.forget(b"ram-only", PathRetirement::All);
    changes.collect_path_with(b"ram-only", PathRetirement::All, |id| {
        retired.push_unique(id);
    });
    assert_eq!(retired.as_slice(), &[ram_only.id()]);
    assert!(changes.retire_versions(&paths, retired.as_slice()).is_ok());
    drop(changes);
    assert_eq!(
        log.replay()
            .expect("sealed log stays intact")
            .versions()
            .len(),
        1
    );

    // Retiring a version that WAS persisted in the sealed log invalidates `<log>`.
    let mut changes = log.changes();
    let mut retired = paths.forget(b"persisted", PathRetirement::All);
    changes.collect_path_with(b"persisted", PathRetirement::All, |id| {
        retired.push_unique(id);
    });
    assert!(!changes.retire_versions(&paths, retired.as_slice()).is_ok());
    drop(changes);
    assert!(log.replay().is_none());
}
