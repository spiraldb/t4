use std::collections::HashSet;

use super::*;
use crate::cache::BLOCK_SIZE_U64;
#[cfg(feature = "shuttle")]
use crate::io::sync::Barrier;
#[cfg(feature = "shuttle")]
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

#[test]
fn identity_bytes_round_trip_at_the_inline_limit() {
    let tag = "é";
    for len in [
        2,
        IdentityBytes::CAPACITY,
        IdentityBytes::CAPACITY + 1,
        1024,
    ] {
        let path = vec![0xff; len - tag.len()];
        let entry = FileEntry::new(FileVersionId::new(7), &path, tag, 42);
        assert_eq!(
            matches!(entry.bytes, IdentityBytes::Inline { .. }),
            len <= IdentityBytes::CAPACITY
        );
        assert_eq!(entry.path(), path);
        assert_eq!(entry.e_tag(), tag);
        assert!(entry.is_version(tag, 42));
    }
}

#[test]
fn only_matching_reads_and_writes_earn_a_second_chance() {
    TestSchedule::once(|| {
        let table = PathTable::with_capacity(NonZeroUsize::new(2).unwrap());
        let [version_a, version_b] =
            [0, 1].map(|id| FileVersion::named(FileVersionId::new(id), 64).unwrap());
        table.restore_versions(
            2,
            [(b"a".as_slice(), "v1", version_a), (b"b", "v1", version_b)].into_iter(),
        );
        #[cfg(any(unix, feature = "object-store"))]
        assert_eq!(table.known_size(b"a", None), Some(64));
        assert_eq!(table.find(b"a", "v2", 64), None);
        assert_eq!(table.find(b"a", "v1", 65), None);
        assert!(!table.has_evicted());
        let (version_c, retired) = table.name(b"c", "v1", 64);
        assert!(table.has_evicted());
        assert_eq!(retired.evicted(), Some(version_a.id()));
        assert_eq!(table.eviction_pass(), 0);
        let hint = table.write_hint(version_c);
        let entry = table.version_meta(version_c.id()).unwrap();
        assert!(entry.referenced.load(Ordering::Relaxed));
        assert_eq!(hint.load_unpacked().unwrap().2, 0);
        assert_eq!(
            table.find_with_hint(b"c", "v1", 64, Some(&hint)),
            Some(version_c)
        );
        let generation = entry.fifo_gen;
        assert_eq!(table.find(b"b", "v1", 64), Some(version_b));
        let (version_d, retired) = table.name(b"d", "v1", 64);
        assert_eq!(retired.evicted(), Some(version_b.id()));
        assert_eq!(table.write_hint(version_d).load_unpacked().unwrap().2, 1);
        assert_eq!(table.eviction_pass(), 1);
        assert!(!entry.referenced.load(Ordering::Relaxed));
        assert_eq!(
            table.version_meta(version_c.id()).unwrap().fifo_gen,
            generation
        );
        assert_eq!(
            table.find_with_hint(b"c", "v1", 64, Some(&hint)),
            Some(version_c)
        );
        assert!(entry.referenced.load(Ordering::Relaxed));
        assert_eq!(hint.load_unpacked().unwrap().2, 1);
    });
}

#[test]
fn adoption_gives_a_persisted_version_a_second_chance() {
    TestSchedule::once(|| {
        let table = PathTable::with_capacity(NonZeroUsize::new(2).unwrap());
        let a = FileVersion::named(FileVersionId::new(0), 64).unwrap();
        table.resume_ids_at(1);
        assert_eq!(table.adopt(b"a", "v1", a), Some((a, None)));
        let (b, _) = table.stage_read(b"b", "v1", 64).unwrap();
        assert!(table.commit_provisional(b"b", "v1", b).0);
        let (_, retired) = table.name(b"c", "v1", 64);
        assert_eq!(retired.evicted(), Some(b.id()));
        assert!(table.contains_id(a.id()));
    });
}

#[test]
fn hint_tracks_fifo_eviction_and_readmission() {
    TestSchedule::once(|| {
        let table = PathTable::with_capacity(NonZeroUsize::MIN);
        let hint = VersionHint::new();
        let lookup = || table.find_with_hint(b"p", "a", 1, Some(&hint));
        let first = id_of(&table, "p", "a", 1);
        assert_eq!(lookup().unwrap().id(), first);
        assert_eq!(hint.get(), Some(first));
        id_of(&table, "q", "a", 1);
        assert!(table.version_meta(first).is_none());
        assert!(lookup().is_none());
        assert_eq!(hint.get(), None);
        let second = id_of(&table, "p", "a", 1);
        assert_ne!(first, second);
        assert_eq!(lookup().unwrap().id(), second);
        id_of(&table, "p", "b", 1);
        let third = id_of(&table, "p", "a", 1);
        assert_ne!(second, third);
        assert_eq!(lookup().unwrap().id(), third);
        assert_eq!(hint.get(), Some(third));
        table.forget(b"p", PathRetirement::OnlyETag("a"));
        assert!(lookup().is_none());
        table.check_at_rest().unwrap();
    });
}

#[cfg(all(feature = "shuttle", feature = "object-store"))]
#[test]
fn shared_hint_races_replacement_forget_and_fifo_eviction() {
    TestSchedule::check(|| {
        let table = PathTable::with_capacity(NonZeroUsize::MIN);
        let first = id_of(&table, "p", "a", 1);
        let hint = VersionHint::touched(first, table.eviction_pass());
        let lookup = || table.find_with_hint(b"p", "a", 1, Some(&hint));
        thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    for _ in 0..3 {
                        if let Some(version) = lookup() {
                            assert!(matches!(version.id().get(), 0 | 2));
                        }
                    }
                });
            }
            let ticket = table.begin_write_admission(b"p");
            table.replace_for_write(b"p", "b", 1, ticket).unwrap();
            table.forget(b"p", PathRetirement::All);
            assert_eq!(id_of(&table, "p", "a", 1).get(), 2);
            id_of(&table, "q", "a", 1);
        });
        assert!(lookup().is_none());
        assert_eq!(hint.get(), None);
        table.check_at_rest().unwrap();
    });
}

fn id_of(table: &PathTable, path: &str, e_tag: &str, size: u64) -> FileVersionId {
    table
        .resolve(path.as_bytes(), Some(e_tag), size)
        .unwrap()
        .id()
}

#[test]
fn blocks_are_whole_but_the_last() {
    TestSchedule::once(|| {
        let block = BLOCK_SIZE_U64;
        let version = PathTable::new()
            .resolve(b"p", Some("v1"), 2 * block + 10)
            .unwrap();
        assert_eq!(version.block_range(0), 0..block);
        assert_eq!(version.block_range(1), block..2 * block);
        assert_eq!(version.block_range(2), 2 * block..2 * block + 10);
    });
}

#[test]
#[should_panic(expected = "past the file's end")]
fn no_block_lies_past_the_end() {
    TestSchedule::check(|| {
        let version = PathTable::new()
            .resolve(b"p", Some("v1"), BLOCK_SIZE_U64)
            .unwrap();
        version.block_range(1);
    });
}

#[test]
fn the_same_version_resolves_to_the_same_id() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let file = table.resolve(b"a/b.parquet", Some("v1"), 100).unwrap();
        assert_eq!(file.size(), 100);
        assert_eq!(id_of(&table, "a/b.parquet", "v1", 100), file.id());
        assert_ne!(id_of(&table, "a/c.parquet", "v1", 100), file.id());
    });
}

#[test]
fn a_new_version_takes_a_fresh_id_and_the_path() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let v1 = id_of(&table, "p", "v1", 100);
        let v2 = id_of(&table, "p", "v2", 100);
        assert_ne!(v1, v2);
        assert_eq!(id_of(&table, "p", "v2", 100), v2);
        // The path holds one version: going back to the first is new again.
        let v1_again = id_of(&table, "p", "v1", 100);
        assert_ne!(v1_again, v1);
        assert_ne!(v1_again, v2);
        assert_ne!(id_of(&table, "p", "v1", 101), v1_again);
    });
}

#[test]
fn objects_the_cache_cannot_hold_are_refused() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        assert_eq!(
            table.resolve(b"p", None, 100),
            Err(UncacheableObject::NoETag)
        );
        let longest = vec![b'x'; PathTable::MAX_PATH_LEN];
        assert!(table.resolve(&longest, Some("v1"), 100).is_ok());
        let too_long = vec![b'x'; PathTable::MAX_PATH_LEN + 1];
        assert_eq!(
            table.resolve(&too_long, Some("v1"), 100),
            Err(UncacheableObject::PathTooLong)
        );
        let longest_e_tag = "e".repeat(PathTable::MAX_ETAG_LEN);
        assert!(table.resolve(b"p", Some(&longest_e_tag), 100).is_ok());
        let too_long_e_tag = "e".repeat(PathTable::MAX_ETAG_LEN + 1);
        assert_eq!(
            table.resolve(b"p", Some(&too_long_e_tag), 100),
            Err(UncacheableObject::ETagTooLong)
        );
        assert!(
            table
                .resolve(b"p", Some("v1"), FileVersion::MAX_SIZE)
                .is_ok()
        );
        assert_eq!(
            table.resolve(b"p", Some("v1"), FileVersion::MAX_SIZE + 1),
            Err(UncacheableObject::TooLarge)
        );
    });
}

#[test]
fn fresh_ids_never_repeat() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let mut seen = HashSet::new();
        for round in 0..50 {
            for path in ["a", "b", "c"] {
                let id = id_of(&table, path, &format!("v{round}"), 10);
                assert!(seen.insert(id), "{id:?} handed out twice");
            }
        }
    });
}

#[test]
fn bounded_path_table_evicts_fifo_and_caps_restore() {
    TestSchedule::once(|| {
        let table = PathTable::with_capacity(NonZeroUsize::new(2).unwrap());
        let id_a = id_of(&table, "a", "v1", 100);
        let id_b = id_of(&table, "b", "v1", 100);
        assert_eq!(table.len(), 2);

        // Resolving a 3rd path evicts `a` FIFO.
        let id_c = id_of(&table, "c", "v1", 100);
        assert_eq!(table.len(), 2);
        assert_eq!(table.find(b"a", "v1", 100), None);
        assert_eq!(table.find(b"b", "v1", 100).map(FileVersion::id), Some(id_b));
        assert_eq!(table.find(b"c", "v1", 100).map(FileVersion::id), Some(id_c));

        // Re-resolving evicted `a` allocates a fresh monotonic FileVersionId.
        let id_a_again = id_of(&table, "a", "v1", 100);
        assert!(id_a_again > id_c && id_a_again > id_a);
        assert_eq!(table.len(), 2);

        // Restoring more versions than capacity enforces the cap as well.
        let restored = PathTable::with_capacity(NonZeroUsize::new(2).unwrap());
        let versions: Vec<_> = (0..5u64)
            .map(|i| {
                let name = format!("restored-{i}");
                let v = FileVersion::named(FileVersionId::new(i), 64).unwrap();
                (name, v)
            })
            .collect();
        restored.restore_versions(
            10,
            versions.iter().map(|(name, v)| (name.as_bytes(), "e", *v)),
        );
        assert!(restored.has_evicted());
        assert_eq!(restored.len(), 2);
        assert_eq!(restored.find(b"restored-0", "e", 64), None);
        assert_eq!(restored.find(b"restored-2", "e", 64), None);
        assert!(restored.find(b"restored-3", "e", 64).is_some());
        assert!(restored.find(b"restored-4", "e", 64).is_some());
    });
}

#[test]
#[expect(
    clippy::cognitive_complexity,
    reason = "The assertions follow one scenario in execution order."
)]
fn provisional_stage_preserves_committed_coalesces_misses_and_honors_forget() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let v2 = table.resolve(b"a", Some("v2"), 200).unwrap();

        // Staging stale `v1` does not displace committed `v2` or `known_size`, and releasing
        // it leaves `v2` untouched.
        let (v1_a, is_prov_a) = table.stage_read(b"a", "v1", 100).unwrap();
        let (v1_b, is_prov_b) = table.stage_read(b"a", "v1", 100).unwrap();
        assert!(is_prov_a && is_prov_b);
        assert_eq!(
            v1_a.id(),
            v1_b.id(),
            "concurrent misses share provisional id"
        );
        assert_ne!(v1_a.id(), v2.id());
        assert_eq!(table.find(b"a", "v2", 200), Some(v2));
        assert_eq!(
            table.join_provisional(b"a", "v2", 200, true),
            Some((v2, false))
        );
        #[cfg(any(unix, feature = "object-store"))]
        assert_eq!(table.known_size(b"a", None), Some(200));

        table.release_provisional(b"a", "v1", v1_a);
        table.release_provisional(b"a", "v1", v1_b);
        assert!(!table.commit_provisional(b"a", "v1", v1_a).0);
        assert_eq!(table.find(b"a", "v2", 200), Some(v2));

        // Staging genuinely new `v3` and committing replaces `v2` and retires older staged
        // competitors (`older.id() < v3.id()`) while preserving newer concurrent cold reads
        // (`newer.id() > v3.id()`) so causal overwrites still advance when `newer` settles.
        let (older, _) = table.stage_read(b"a", "older", 150).unwrap();
        let (v3_pre, is_prov) = table.stage_read(b"a", "v3_pre", 250).unwrap();
        assert!(is_prov);
        let (v3, is_prov) = table.stage_read(b"a", "v3", 300).unwrap();
        assert!(is_prov);
        let (committed, retired) = table.commit_provisional(b"a", "v3_pre", v3_pre);
        assert!(committed);
        assert_eq!(retired.as_slice(), &[v2.id(), older.id()]);
        assert!(!table.commit_provisional(b"a", "older", older).0);
        let (committed, retired) = table.commit_provisional(b"a", "v3", v3);
        assert!(committed);
        assert_eq!(retired.as_slice(), &[v3_pre.id()]);
        assert!(!table.commit_provisional(b"a", "v3", v3).0);
        assert_eq!(table.find(b"a", "v3", 300), Some(v3));
        #[cfg(any(unix, feature = "object-store"))]
        assert_eq!(table.known_size(b"a", None), Some(300));

        // `forget` with `only_e_tag` preserves non-matching versions; `None` retires committed
        // and invalidates in-flight provisional entries so late commits are ignored.
        assert!(
            table
                .forget(b"a", PathRetirement::OnlyETag("v2"))
                .as_slice()
                .is_empty()
        );
        assert_eq!(table.find(b"a", "v3", 300), Some(v3));
        assert!(
            table
                .forget(b"a", PathRetirement::ExceptETag("v3"))
                .as_slice()
                .is_empty()
        );
        assert_eq!(table.find(b"a", "v3", 300), Some(v3));
        assert!(
            table
                .forget(
                    b"a",
                    PathRetirement::ExceptVersion {
                        e_tag: "v3",
                        size: 300,
                    },
                )
                .as_slice()
                .is_empty()
        );
        assert_eq!(table.find(b"a", "v3", 300), Some(v3));
        let (v4, is_prov) = table.stage_read(b"a", "v4", 400).unwrap();
        assert!(is_prov);
        let retired = table.forget(b"a", PathRetirement::ExceptETag("v2"));
        assert!(retired.as_slice().contains(&v3.id()) && retired.as_slice().contains(&v4.id()));
        assert_eq!(table.find(b"a", "v3", 300), None);
        assert!(!table.commit_provisional(b"a", "v4", v4).0);
        assert_eq!(table.find(b"a", "v4", 400), None);

        // `ExceptVersion` retires an entry whose `e_tag` matches when its `size` differs.
        let v5 = table.resolve(b"a", Some("v5"), 500).unwrap();
        assert_eq!(
            table
                .forget(
                    b"a",
                    PathRetirement::ExceptVersion {
                        e_tag: "v5",
                        size: 501,
                    },
                )
                .as_slice(),
            &[v5.id()]
        );
        assert_eq!(table.find(b"a", "v5", 500), None);
        assert_ne!(table.resolve(b"a", Some("v5"), 500).unwrap(), v5);

        let v_b = table.resolve(b"b", Some("v1"), 64).unwrap();
        let (p_b, is_prov) = table.stage_read(b"b", "v2", 128).unwrap();
        assert!(is_prov);
        let cleared = table.clear();
        assert!(cleared.contains(&v_b.id()) && cleared.contains(&p_b.id()));
        assert_eq!(table.find(b"b", "v1", 64), None);
        assert!(!table.commit_provisional(b"b", "v2", p_b).0);

        // Committing or naming a newer version retires earlier staged provisional reads so a
        // late-settling older read cannot regress the published mapping (even after eviction).
        let (early_v1, is_prov) = table.stage_read(b"d", "v1", 100).unwrap();
        assert!(is_prov);
        let (newer_v2, is_prov) = table.stage_read(b"d", "v2", 200).unwrap();
        assert!(is_prov && newer_v2.id() > early_v1.id());
        assert!(table.commit_provisional(b"d", "v2", newer_v2).0);
        assert!(!table.commit_provisional(b"d", "v1", early_v1).0);
        assert_eq!(table.find(b"d", "v2", 200), Some(newer_v2));
        assert_eq!(table.find(b"d", "v1", 100), None);

        let (early_e1, is_prov) = table.stage_read(b"e", "v1", 100).unwrap();
        assert!(is_prov);
        let (named_e2, retired_e) = table.name(b"e", "v2", 200);
        assert!(named_e2.id() > early_e1.id());
        assert_eq!(retired_e.as_slice(), &[early_e1.id()]);
        assert!(!table.commit_provisional(b"e", "v1", early_e1).0);
        assert_eq!(table.find(b"e", "v2", 200), Some(named_e2));
        assert_eq!(
            table.forget(b"e", PathRetirement::All).as_slice(),
            &[named_e2.id()]
        );
        assert_eq!(table.find(b"e", "v2", 200), None);
    });
}

#[test]
fn a_bypass_finds_the_last_staged_path_after_a_write_publishes_it() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let (version, _) = table.stage_read(b"a", "v1", 8).unwrap();
        let had_provisional = table.has_provisional();
        assert_eq!(table.find(b"a", "v1", 8), None);
        assert_eq!(table.name(b"a", "v1", 8).0, version);
        assert!(!table.has_provisional());
        assert_eq!(
            table.join_provisional(b"a", "v1", 8, had_provisional),
            Some((version, false))
        );
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn empty_provisional_lookup_skips_the_mutex_after_release() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let (version, _) = table.stage_read(b"a", "v1", 8).unwrap();
        assert_eq!(
            table.join_provisional(b"a", "v1", 8, false),
            Some((version, true))
        );
        assert_eq!(table.join_provisional(b"a", "v1", 9, true), None);
        table.release_provisional(b"a", "v1", version);
        assert_eq!(table.provisional_paths.load(Ordering::Acquire), 1);
        table.release_provisional(b"a", "v1", version);
        let _guard = table.lock_provisional();
        assert_eq!(table.join_provisional(b"a", "v1", 8, false), None);
    });
}

#[test]
fn provisional_capacity_limits() {
    TestSchedule::once(|| {
        // 1. ProvisionalVersions caps distinct paths at max(2 * max_tracked_paths, 4096) and
        // per-path distinct versions at 64.
        let table = PathTable::with_capacity(NonZeroUsize::new(8).unwrap());
        for v in 0..ProvisionalVersions::MAX_VERSIONS_PER_PATH {
            assert!(table.stage_read(b"same-path", &format!("e{v}"), 64).is_ok());
        }
        assert_eq!(
            table.stage_read(b"same-path", "overflow-ver", 64),
            Err(UncacheableObject::ProvisionalTableFull)
        );
        for i in 1..ProvisionalVersions::MIN_CAP {
            let p = format!("prov/{i}");
            assert!(table.stage_read(p.as_bytes(), "e", 64).is_ok());
        }
        assert_eq!(
            table.stage_read(b"prov/overflow-path", "e", 64),
            Err(UncacheableObject::ProvisionalTableFull)
        );
    });
}

#[test]
fn at_rest_rejects_missing_path_kinds() {
    TestSchedule::once(|| {
        for path in [b"p".as_slice(), b"\xffp"] {
            let table = PathTable::new();
            let flag = table.kind_flag(CachePath::is_immutable(path));
            let (pending, _) = table.stage_read(path, "", 1).unwrap();
            flag.store(false, Ordering::Relaxed);
            assert!(table.check_at_rest().is_err());
            assert!(table.commit_provisional(path, "", pending).0);
            assert!(table.check_at_rest().is_err());
            table.clear();
            table.check_at_rest().unwrap();
            #[cfg(feature = "object-store")]
            {
                table.begin_write_admission(path);
                flag.store(false, Ordering::Relaxed);
                assert!(table.check_at_rest().is_err());
                table.cancel_write_admission(path);
            }
        }
    });
}

struct AdmissionPair {
    fast: PathTable,
    reference: PathTable,
}

impl AdmissionPair {
    fn compare<T: std::fmt::Debug + PartialEq>(&self, operation: impl Fn(&PathTable) -> T) -> T {
        let actual = operation(&self.fast);
        assert_eq!(actual, operation(&self.reference));
        actual
    }

    fn check_state(&self) {
        self.compare(|table| {
            table.check_at_rest().unwrap();
            let mut versions = Vec::new();
            table
                .paths
                .for_each_slot(|_, entry| versions.push((entry.id, 0)));
            let staged = table.lock_provisional();
            for slot in staged.entries.values().flatten() {
                versions.push((slot.entry.id, slot.refs));
            }
            versions.sort_unstable();
            (table.next_id(), table.eviction_pass(), versions)
        });
    }

    fn run(&self, paths: &[&[u8]], steps: &[[u8; 3]]) {
        let mut reads = Vec::new();
        #[cfg(feature = "object-store")]
        let mut tickets = Vec::new();
        let retired = |ids: RetiredVersions| (ids.as_slice().to_vec(), ids.evicted());
        self.check_state();
        for &[action, selector, meta] in steps {
            let index = usize::from(selector);
            let path = paths[index % paths.len()];
            let tag = ["", "a", "b"][usize::from(meta) % 3];
            let size = [0, 1, 64, FileVersion::MAX_SIZE][usize::from(meta >> 6)];
            match action % 16 {
                0..=2 => {
                    if let Ok((version, true)) = self.compare(|t| t.stage_read(path, tag, size)) {
                        reads.push((path, tag, version));
                    }
                }
                3 | 4 if !reads.is_empty() => {
                    let (key, tag, version) = reads.swap_remove(index % reads.len());
                    if action % 16 == 3 {
                        self.compare(|t| {
                            let (committed, ids) = t.commit_provisional(key, tag, version);
                            (committed, retired(ids))
                        });
                    } else {
                        self.compare(|t| t.release_provisional(key, tag, version));
                    }
                }
                #[cfg(feature = "object-store")]
                5 => tickets.push((path, self.compare(|t| t.begin_write_admission(path)))),
                #[cfg(feature = "object-store")]
                6 | 7 if !tickets.is_empty() => {
                    let (key, ticket) = tickets.swap_remove(index % tickets.len());
                    if action % 16 == 6 {
                        self.compare(|t| {
                            t.replace_for_write(key, tag, size, ticket)
                                .map(|(version, ids)| (version, retired(ids)))
                        });
                    } else {
                        self.compare(|t| t.cancel_write_admission(key));
                    }
                }
                8 | 9 => {
                    let scope = match (meta >> 3) % 4 {
                        0 => PathRetirement::All,
                        1 => PathRetirement::OnlyETag(tag),
                        2 => PathRetirement::ExceptETag(tag),
                        _ => PathRetirement::ExceptVersion { e_tag: tag, size },
                    };
                    self.compare(|t| retired(t.forget(path, scope)));
                }
                10 => {
                    self.compare(|t| {
                        let mut ids = t.clear();
                        ids.sort_unstable();
                        ids
                    });
                }
                11 if meta < 64 => {
                    self.compare(|t| {
                        t.resume_ids_at(t.next_id().max(FileVersionId::LIMIT - u64::from(meta % 4)))
                    });
                }
                _ => {
                    let (result, _) = self.compare(|t| {
                        // None also models a stale negative peek before the first opposite stage.
                        let prepared = if action < 128 {
                            t.opposite_key_if_seen(path)
                        } else {
                            None
                        };
                        let (version, ids, _) = t.admit_committed(path, tag, size, prepared);
                        (version, retired(ids))
                    });
                    if let Err(error) = result {
                        assert_eq!(error, UncacheableObject::VersionIdsExhausted);
                    }
                }
            }
            self.check_state();
        }
    }
}

#[test]
fn admission_matches_unconditional_opposite_retirement() {
    if TestSchedule::concurrent_only() {
        return;
    }
    arbtest::arbtest(|u| {
        let capacity = NonZeroUsize::new(u.int_in_range(1..=3)?).unwrap();
        let paths: [&[u8]; 7] = [
            b"",
            b"\xff",
            b"a",
            b"\xffa",
            b"b",
            b"\xffb",
            &[b'x'; PathTable::MAX_PATH_LEN],
        ];
        let start = u.int_in_range(0..=paths.len() - 1)?;
        let count = u.int_in_range(0..=paths.len() - start)?;
        let steps = u.bytes(u.len().clamp(3, 192))?.as_chunks::<3>().0.to_vec();
        TestSchedule::once(move || {
            let pair = AdmissionPair {
                fast: PathTable::with_capacity(capacity),
                reference: PathTable::with_capacity(capacity),
            };
            pair.reference.has_tagged.store(true, Ordering::Relaxed);
            pair.reference.has_immutable.store(true, Ordering::Relaxed);
            pair.compare(|t| {
                t.restore_versions(
                    count as u64,
                    paths[start..start + count]
                        .iter()
                        .enumerate()
                        .map(|(i, path)| {
                            (
                                *path,
                                "",
                                FileVersion::named(FileVersionId::new(i as u64), 1).unwrap(),
                            )
                        }),
                );
            });
            pair.run(&paths, &steps);
        });
        Ok(())
    });
}

#[test]
fn admission_reuses_adopted_id_and_retires_matching_stage() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let logged = FileVersion::named(FileVersionId::new(0), 64).unwrap();
        table.resume_ids_at(1);
        let (pending, _) = table.stage_read(b"p", "v", 64).unwrap();
        assert_eq!(table.adopt(b"p", "v", logged), Some((logged, None)));
        let (hit, retired, opposite) = table.admit_committed(b"p", "v", 64, None);
        assert_eq!(hit, Ok(logged));
        assert_eq!(retired.as_slice(), &[pending.id()]);
        assert!(opposite.is_none());
        assert_eq!(table.next_id(), 2);
        let (new, retired, opposite) = table.admit_committed(b"\xffp", "", 64, None);
        assert_eq!(new.unwrap().id(), FileVersionId::new(2));
        assert_eq!(retired.as_slice(), &[logged.id()]);
        assert_eq!(opposite.as_deref(), Some(b"p".as_slice()));
    });
}

#[test]
fn admission_checks_the_opposite_key_even_after_replay_overflow() {
    TestSchedule::once(|| {
        let table = PathTable::with_capacity(NonZeroUsize::MIN);
        let versions = [b"p".as_slice(), b"\xffa", b"\xffq"];
        table.restore_versions(
            3,
            versions.into_iter().enumerate().map(|(i, path)| {
                (
                    path,
                    "",
                    FileVersion::named(FileVersionId::new(i as u64), 64).unwrap(),
                )
            }),
        );
        let (admitted, retired, opposite) = table.admit_committed(b"\xffp", "", 64, None);
        assert_eq!(admitted.unwrap().id(), FileVersionId::new(3));
        assert!(retired.as_slice().is_empty());
        assert_eq!(opposite.as_deref(), Some(b"p".as_slice()));
    });
}

#[cfg(feature = "object-store")]
#[test]
fn first_immutable_admission_fences_an_outstanding_tagged_ticket() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let ticket = table.begin_write_admission(b"p");
        table.admit_committed(b"\xffp", "", 64, None).0.unwrap();
        assert!(table.replace_for_write(b"p", "v", 64, ticket).is_none());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn first_opposite_commits_keep_only_the_later_version() {
    TestSchedule::check(|| {
        let table = PathTable::new();
        thread::scope(|scope| {
            let writer = scope.spawn(|| table.name(b"\xffp", "", 64).0);
            let (tagged, _) = table.name(b"p", "v", 64);
            let immutable = writer.join().unwrap();
            assert_eq!(table.contains_id(tagged.id()), tagged.id() > immutable.id());
            assert_eq!(
                table.contains_id(immutable.id()),
                immutable.id() > tagged.id()
            );
        });
        table.check_at_rest().unwrap();
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn first_opposite_stage_and_commit_share_the_admission_lock() {
    TestSchedule::check(|| {
        let table = PathTable::new();
        thread::scope(|scope| {
            let reader = scope.spawn(|| table.stage_read(b"\xffp", "", 64).unwrap().0);
            let prepared = table.opposite_key_if_seen(b"p");
            let (tagged, _, _) = table.admit_committed(b"p", "v", 64, prepared);
            let staged = reader.join().unwrap();
            assert_eq!(
                table.commit_provisional(b"\xffp", "", staged).0,
                staged.id() > tagged.unwrap().id()
            );
        });
        table.check_at_rest().unwrap();
    });
}

#[cfg(all(feature = "shuttle", feature = "object-store"))]
#[test]
fn first_immutable_commit_fences_only_an_earlier_tagged_ticket() {
    TestSchedule::check(|| {
        let table = PathTable::new();
        thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let before = table.next_id();
                let ticket = table.begin_write_admission(b"p");
                (before, ticket, table.next_id())
            });
            let prepared = table.opposite_key_if_seen(b"\xffp");
            let (immutable, _, opposite) = table.admit_committed(b"\xffp", "", 64, prepared);
            let id = immutable.unwrap().id().get();
            let (before, ticket, after) = writer.join().unwrap();
            let published = table.replace_for_write(b"p", "v", 64, ticket).is_some();
            // Only the immutable commit allocates an ID during the race.
            if after == id {
                assert!(!published);
            } else if before > id {
                assert!(published);
            }
            assert_eq!(published, opposite.is_none());
        });
        table.check_at_rest().unwrap();
    });
}

#[test]
fn tagged_admission_promotes_and_reuses_the_last_id() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let old = id_of(&table, "p", "v1", 64);
        let (other, _) = table.stage_read(b"p", "v2", 32).unwrap();
        let prepared = table.opposite_key_if_seen(b"p");
        assert!(prepared.is_none());
        let (immutable, _) = table.stage_read(b"\xffp", "", 64).unwrap();
        table.resume_ids_at(FileVersionId::LIMIT - 1);
        let (pending, _) = table.stage_read(b"p", "v2", 64).unwrap();
        let (promoted, retired, other_key) = table.admit_committed(b"p", "v2", 64, prepared);
        assert_eq!(other_key.as_deref(), Some(b"\xffp".as_slice()));
        assert_eq!(promoted, Ok(pending));
        assert_eq!(retired.as_slice(), &[immutable.id(), other.id(), old]);
        assert!(!table.commit_provisional(b"p", "v2", other).0);
        assert!(!table.commit_provisional(b"\xffp", "", immutable).0);
        assert!(!table.commit_provisional(b"p", "v2", pending).0);
        let prepared = table.opposite_key_if_seen(b"p").unwrap();
        let allocation = prepared.as_ptr();
        let (hit, retired, other_key) = table.admit_committed(b"p", "v2", 64, Some(prepared));
        assert_eq!(other_key.unwrap().as_ptr(), allocation);
        assert_eq!(hit, Ok(pending));
        assert!(retired.as_slice().is_empty());
        assert_eq!(table.find(b"p", "v2", 64), Some(pending));
        assert_eq!(table.next_id(), FileVersionId::LIMIT);
        table.check_at_rest().unwrap();
    });
}

#[test]
fn committed_replacement_retires_matching_reads_even_at_id_exhaustion() {
    TestSchedule::once(|| {
        let table = PathTable::new();
        let original = table.resolve(b"\xffp", Some("v1"), 64).unwrap().id();
        let (pending, _) = table.stage_read(b"\xffp", "v2", 64).unwrap();
        let (new, retired, _) = table.admit_committed(b"\xffp", "v2", 64, None);
        let new = new.unwrap();
        assert!(new.id() > pending.id());
        assert_eq!(retired.as_slice(), &[pending.id(), original]);
        assert!(!table.commit_provisional(b"\xffp", "v2", pending).0);

        let (other, _) = table.stage_read(b"\xffp", "v3", 64).unwrap();
        table.resume_ids_at(FileVersionId::LIMIT);
        let (result, retired, _) = table.admit_committed(b"\xffp", "v2", 64, None);
        assert_eq!(result, Err(UncacheableObject::VersionIdsExhausted));
        assert_eq!(retired.as_slice(), &[other.id(), new.id()]);
        assert!(table.find(b"\xffp", "v2", 64).is_none());
        assert!(!table.commit_provisional(b"\xffp", "v3", other).0);
        table.check_at_rest().unwrap();
    });
}

#[test]
fn mint_id_degrades_gracefully_at_max_file_version_id_without_panicking() {
    TestSchedule::once(|| {
        let max_id = FileVersionId::LIMIT - 1;
        let table = PathTable::new();
        table.resume_ids_at(max_id);

        // Minting at `MAX` (`2^40 - 1`) succeeds once and advances `next_id` to `LIMIT`.
        let (last, staged) = table.stage_read(b"last", "v1", 64).unwrap();
        assert!(staged && last.id().get() == max_id);
        assert!(table.commit_provisional(b"last", "v1", last).0);
        assert_eq!(table.next_id(), FileVersionId::LIMIT);

        // Existing committed hits continue working without minting a new ID.
        assert_eq!(table.stage_read(b"last", "v1", 64), Ok((last, false)));
        // Subsequent misses and overwrites bypass cleanly without panicking or leaving stale
        // versions behind.
        assert_eq!(
            table.stage_read(b"overflow", "v1", 64),
            Err(UncacheableObject::VersionIdsExhausted)
        );
        let (exhausted, retired, _) = table.admit_committed(b"last", "v2", 64, None);
        assert_eq!(exhausted, Err(UncacheableObject::VersionIdsExhausted));
        assert_eq!(retired.as_slice(), &[last.id()]);
        assert_eq!(table.find(b"last", "v1", 64), None);
        assert_eq!(table.next_id(), FileVersionId::LIMIT);

        #[cfg(feature = "object-store")]
        {
            let ticket = table.begin_write_admission(b"put-exhausted");
            let (ver, put_retired) = table
                .replace_for_write(b"put-exhausted", "v1", 64, ticket)
                .unwrap();
            assert!(ver.is_none() && put_retired.as_slice().is_empty());
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn bounded_concurrent_path_resolutions_and_evictions_under_small_cap() {
    TestSchedule::check(|| {
        const THREADS: usize = 4;
        let table = PathTable::with_capacity(NonZeroUsize::new(2).unwrap());
        let barrier = Barrier::new(THREADS);
        let ids: Vec<Vec<FileVersionId>> = thread::scope(|scope| {
            let workers: Vec<_> = (0..THREADS)
                .map(|worker| {
                    let (table, barrier) = (&table, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        (0..4)
                            .map(|step| {
                                let path = format!("p-{}", (worker + step) % 5);
                                let tag = format!("v{}", step % 2);
                                id_of(table, &path, &tag, 64)
                            })
                            .collect()
                    })
                })
                .collect();
            workers.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert!(table.len() <= 2);
        let max_seen = ids.iter().flatten().copied().max().unwrap();
        assert!(max_seen.get() < table.next_id());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn concurrent_resolutions_of_one_version_share_one_id() {
    TestSchedule::check(|| {
        const THREADS: usize = 8;
        let table = PathTable::new();
        for round in 0..2 {
            let path = format!("objects/{round}");
            let barrier = Barrier::new(THREADS);
            let ids: Vec<FileVersionId> = thread::scope(|scope| {
                let resolvers: Vec<_> = (0..THREADS)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            id_of(&table, &path, "v1", 10)
                        })
                    })
                    .collect();
                resolvers
                    .into_iter()
                    .map(|resolver| resolver.join().unwrap())
                    .collect()
            });
            assert!(ids.iter().all(|id| *id == ids[0]), "{ids:?}");
            assert_eq!(id_of(&table, &path, "v1", 10), ids[0]);
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn concurrent_resolutions_of_two_versions_never_share_an_id() {
    TestSchedule::check(|| {
        const THREADS: usize = 8;
        let table = PathTable::new();
        for round in 0..2 {
            let path = format!("objects/{round}");
            let barrier = Barrier::new(THREADS);
            let resolved: Vec<(&str, FileVersionId)> = thread::scope(|scope| {
                let resolvers: Vec<_> = (0..THREADS)
                    .map(|thread| {
                        let e_tag = if thread % 2 == 0 { "v1" } else { "v2" };
                        let (table, path, barrier) = (&table, &path, &barrier);
                        scope.spawn(move || {
                            barrier.wait();
                            (e_tag, id_of(table, path, e_tag, 10))
                        })
                    })
                    .collect();
                resolvers
                    .into_iter()
                    .map(|resolver| resolver.join().unwrap())
                    .collect()
            });
            for (e_tag, id) in &resolved {
                for (other_e_tag, other_id) in &resolved {
                    assert!(e_tag == other_e_tag || id != other_id, "{resolved:?}");
                }
            }
        }
    });
}

#[test]
fn retired_versions_deduplicates_across_inline_to_heap_spill() {
    TestSchedule::once(|| {
        let mut retired = RetiredVersions::default();
        for raw in [10u64, 20, 10, 30, 20, 40, 30] {
            retired.push_unique(FileVersionId::new(raw));
        }
        assert_eq!(
            retired.as_slice(),
            &[
                FileVersionId::new(10),
                FileVersionId::new(20),
                FileVersionId::new(30),
                FileVersionId::new(40),
            ]
        );
    });
}
