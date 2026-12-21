use std::collections::HashSet;
use std::num::NonZeroUsize;

pub(super) use super::file_version::FileVersion;
use crate::cache::FileVersionId;
use crate::cache::bounded_path_map::BoundedPathMap;
use crate::cache::storage::persistence::VersionOnDisk;
use crate::io::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache) enum UncacheableObject {
    PathTooLong,
    /// Nothing would tell a new version from the cached one.
    NoETag,
    TooLarge,
}

#[cfg(feature = "object-store")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::cache) enum ForgetCondition {
    /// Retire any cached version at `path`.
    Any,
    /// Retire `path` only if its cached `e_tag` equals this literal ETag.
    IfETag(Box<str>),
    /// Retire `path` only if its cached `e_tag` satisfies an `object_store` `If-Match` header
    /// (`"*"` wildcard or comma-separated ETag list).
    IfMatch(Box<str>),
    /// Retire `path` only if its cached `(e_tag, size)` differs from this version.
    UnlessVersion { e_tag: Box<str>, size: u64 },
}

#[cfg(feature = "object-store")]
impl ForgetCondition {
    pub(in crate::cache) fn if_match_matches(condition: &str, e_tag: Option<&str>) -> bool {
        condition == "*"
            || e_tag.is_some_and(|tag| condition.split(',').map(str::trim).any(|item| item == tag))
    }

    pub(in crate::cache) fn matches(&self, e_tag: &str, size: u64) -> bool {
        match self {
            Self::Any => true,
            Self::IfETag(expected) => e_tag == &**expected,
            Self::IfMatch(condition) => Self::if_match_matches(condition, Some(e_tag)),
            Self::UnlessVersion {
                e_tag: keep_tag,
                size: keep_size,
            } => e_tag != &**keep_tag || size != *keep_size,
        }
    }
}

struct FileEntry {
    id: FileVersionId,
    e_tag: Box<str>,
    size: u64,
}

impl FileEntry {
    /// Size too: a store that kept an e_tag across a size change would serve wrong bytes.
    fn is_version(&self, e_tag: &str, size: u64) -> bool {
        &*self.e_tag == e_tag && self.size == size
    }
}

/// Boxed keys: bbtree keeps their bytes out of its nodes, so long paths change no node size.
pub(in crate::cache) struct PathTable {
    paths: BoundedPathMap<FileEntry>,
    next_id: AtomicU64,
    #[cfg(feature = "object-store")]
    population_epoch: AtomicU64,
}

impl PathTable {
    /// Object stores' limit.
    pub(in crate::cache) const MAX_PATH_LEN: usize = 1024;
    /// Minimum default tracked path capacity (`65_536`).
    pub(in crate::cache) const DEFAULT_MIN_CAPACITY: usize = 65_536;

    #[cfg(test)]
    pub(in crate::cache) fn new() -> Self {
        Self::with_capacity(
            NonZeroUsize::new(Self::DEFAULT_MIN_CAPACITY).expect("default path capacity > 0"),
        )
    }

    pub(in crate::cache) fn with_capacity(max_paths: NonZeroUsize) -> Self {
        Self {
            paths: BoundedPathMap::new(max_paths),
            next_id: AtomicU64::new(0),
            #[cfg(feature = "object-store")]
            population_epoch: AtomicU64::new(0),
        }
    }

    pub(in crate::cache) fn capacity(&self) -> NonZeroUsize {
        self.paths.capacity()
    }

    #[cfg(test)]
    pub(in crate::cache) fn len(&self) -> usize {
        self.paths.len()
    }

    /// The version `path` holds at `e_tag` and `size`, if the cache knows it.
    pub(in crate::cache) fn find(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        let id = self
            .paths
            .read(path, |entry| {
                entry.is_version(e_tag, size).then_some(entry.id)
            })
            .flatten()?;
        FileVersion::named(id, size)
    }

    /// Names a new version of `path`; returns `(version, created, superseded)` where `created` is
    /// true if this call named it and `superseded` is true if it replaced an older version of
    /// `path` in `PathTable`. A replaced or evicted version leaves its blocks behind, for eviction
    /// to reclaim.
    pub(in crate::cache) fn name_version(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> (FileVersion, bool, bool) {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        let (id, created, superseded) = self.paths.get_or_replace_with(
            path,
            |stored| {
                stored
                    .is_version(e_tag, size)
                    .then_some((stored.id, false, false))
            },
            |replaced| {
                let id = self.take_fresh_id();
                let entry = FileEntry {
                    id,
                    e_tag: e_tag.into(),
                    size,
                };
                (entry, (id, true, replaced))
            },
        );
        #[cfg(feature = "object-store")]
        if created {
            self.population_epoch.fetch_add(1, Ordering::AcqRel);
        }
        let version =
            FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE");
        (version, created, superseded)
    }

    #[cfg(test)]
    pub(in crate::cache) fn name(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> (FileVersion, bool) {
        let (version, created, _) = self.name_version(path, e_tag, size);
        (version, created)
    }

    /// As the cache resolves a path, less its log (`Tiers::resolve`).
    #[cfg(test)]
    pub(in crate::cache) fn resolve(
        &self,
        path: &[u8],
        e_tag: Option<&str>,
        size: u64,
    ) -> Result<FileVersion, UncacheableObject> {
        let e_tag = Self::cacheable(path, e_tag, size)?;
        Ok(match self.find(path, e_tag, size) {
            Some(version) => version,
            None => self.name(path, e_tag, size).0,
        })
    }

    #[cfg(any(unix, feature = "object-store"))]
    pub(in crate::cache) fn known_size(&self, path: &[u8]) -> Option<u64> {
        self.paths.read(path, |entry| entry.size)
    }

    /// True when `path` is present in `PathTable` and does not match `condition`, proving the
    /// cache already holds a surviving version so neither `PathTable` nor `<log>` needs a
    /// tombstone.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn holds_surviving_version(
        &self,
        path: &[u8],
        condition: &ForgetCondition,
    ) -> bool {
        if path.len() > Self::MAX_PATH_LEN {
            return true;
        }
        self.paths
            .read(path, |entry| !condition.matches(&entry.e_tag, entry.size))
            .unwrap_or(false)
    }

    /// Removes `path` from the path index if present and matching `condition`.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn forget_matching(
        &self,
        path: &[u8],
        condition: &ForgetCondition,
    ) -> bool {
        if path.len() > Self::MAX_PATH_LEN {
            return false;
        }
        self.paths
            .remove_if(path, |entry| condition.matches(&entry.e_tag, entry.size))
            .is_some()
    }

    /// Allocates a fresh zero-size version id for a persistence-log path tombstone.
    pub(in crate::cache) fn next_tombstone_version(&self) -> FileVersion {
        FileVersion::named(self.take_fresh_id(), 0).expect("zero size fits FileVersion")
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn population_epoch(&self) -> u64 {
        self.population_epoch.load(Ordering::Acquire)
    }

    pub(in crate::cache) fn has_evicted(&self) -> bool {
        self.paths.has_evicted()
    }

    pub(in crate::cache) fn next_id(&self) -> u64 {
        self.next_id.load(Ordering::Relaxed)
    }

    /// Batch-restores persisted versions as the cache opens, before any read resolves a path.
    pub(in crate::cache::storage) fn restore_versions(&self, versions: &[VersionOnDisk]) {
        self.paths.restore_unique(versions.iter().map(|on_disk| {
            let version = on_disk.version();
            let entry = FileEntry {
                id: version.id(),
                e_tag: on_disk.e_tag().into(),
                size: version.size(),
            };
            (on_disk.path(), entry)
        }));
    }

    pub(in crate::cache) fn resume_ids_at(&self, next_id: u64) {
        assert!(self.next_id() <= next_id, "ids only grow");
        self.next_id.store(next_id, Ordering::Relaxed);
    }

    /// Retires every path whose current version id is absent from `keep`.
    pub(in crate::cache) fn retain_versions(&self, keep: &HashSet<u64>) {
        self.paths.retain(|_, entry| keep.contains(&entry.id.get()));
    }

    /// `Relaxed` hands out each id once: every change to `next_id` is a read-modify-write.
    fn take_fresh_id(&self) -> FileVersionId {
        let mut id = self.next_id.load(Ordering::Relaxed);
        loop {
            // Not `fetch_add`, which would go on past the ids a `FileVersionId`
            // holds: `FileVersionId::new` refuses them, so `id + 1` never overflows.
            let fresh = FileVersionId::new(id);
            match self.next_id.compare_exchange_weak(
                id,
                id + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return fresh,
                Err(current) => id = current,
            }
        }
    }

    /// Checked where a path comes in, before `find` and `name`.
    pub(in crate::cache) fn cacheable<'e>(
        path: &[u8],
        e_tag: Option<&'e str>,
        size: u64,
    ) -> Result<&'e str, UncacheableObject> {
        if path.len() > Self::MAX_PATH_LEN {
            return Err(UncacheableObject::PathTooLong);
        }
        if size > FileVersion::MAX_SIZE {
            return Err(UncacheableObject::TooLarge);
        }
        e_tag.ok_or(UncacheableObject::NoETag)
    }
}

// State tests run in both modes; concurrent resolutions use the seeded runner.
#[cfg(test)]
mod tests {
    #[cfg(feature = "shuttle")]
    use crate::io::sync::Barrier;
    use std::collections::HashSet;

    use super::*;
    use crate::cache::BLOCK_SIZE_U64;

    fn id_of(table: &PathTable, path: &str, e_tag: &str, size: u64) -> FileVersionId {
        table
            .resolve(path.as_bytes(), Some(e_tag), size)
            .unwrap()
            .id()
    }

    #[test]
    fn blocks_are_whole_but_the_last() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::check(|| {
            let version = PathTable::new()
                .resolve(b"p", Some("v1"), BLOCK_SIZE_U64)
                .unwrap();
            version.block_range(1);
        });
    }

    #[test]
    fn the_same_version_resolves_to_the_same_id() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = PathTable::new();
            let file = table.resolve(b"a/b.parquet", Some("v1"), 100).unwrap();
            assert_eq!(file.size(), 100);
            assert_eq!(id_of(&table, "a/b.parquet", "v1", 100), file.id());
            assert_ne!(id_of(&table, "a/c.parquet", "v1", 100), file.id());
        });
    }

    #[test]
    fn a_new_version_takes_a_fresh_id_and_the_path() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::once(|| {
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
    fn retain_versions_retires_unlisted_paths_and_next_resolve_takes_fresh_id() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = PathTable::new();
            let keep_a = id_of(&table, "a", "v1", 100);
            let drop_b = id_of(&table, "b", "v1", 100);
            let keep_c = id_of(&table, "c", "v1", 100);
            let next_before = table.next_id();

            let keep = HashSet::from([keep_a.get(), keep_c.get()]);
            table.retain_versions(&keep);

            assert_eq!(
                table.find(b"a", "v1", 100).map(FileVersion::id),
                Some(keep_a)
            );
            assert_eq!(table.find(b"b", "v1", 100), None);
            assert_eq!(
                table.find(b"c", "v1", 100).map(FileVersion::id),
                Some(keep_c)
            );

            let fresh_b = id_of(&table, "b", "v1", 100);
            assert_ne!(fresh_b, drop_b);
            assert!(fresh_b.get() >= next_before);
        });
    }

    #[test]
    fn fresh_ids_never_repeat() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::once(|| {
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
            restored.resume_ids_at(10);
            let versions: Vec<VersionOnDisk> = (0..5u64)
                .map(|i| {
                    let name = format!("restored-{i}");
                    let v = FileVersion::named(FileVersionId::new(i), 64).unwrap();
                    VersionOnDisk::new(name.into_bytes().into(), "e".into(), v, Vec::new())
                })
                .collect();
            restored.restore_versions(&versions);
            assert_eq!(restored.len(), 2);
            assert_eq!(restored.find(b"restored-0", "e", 64), None);
            assert_eq!(restored.find(b"restored-2", "e", 64), None);
            assert!(restored.find(b"restored-3", "e", 64).is_some());
            assert!(restored.find(b"restored-4", "e", 64).is_some());
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn bounded_concurrent_path_resolutions_and_evictions_under_small_cap() {
        crate::io::test_schedule::TestSchedule::check(|| {
            const THREADS: usize = 4;
            let table = PathTable::with_capacity(NonZeroUsize::new(2).unwrap());
            let barrier = Barrier::new(THREADS);
            let ids: Vec<Vec<FileVersionId>> = crate::io::sync::thread::scope(|scope| {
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
        crate::io::test_schedule::TestSchedule::check(|| {
            const THREADS: usize = 8;
            let table = PathTable::new();
            for round in 0..2 {
                let path = format!("objects/{round}");
                let barrier = Barrier::new(THREADS);
                let ids: Vec<FileVersionId> = crate::io::sync::thread::scope(|scope| {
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
        crate::io::test_schedule::TestSchedule::check(|| {
            const THREADS: usize = 8;
            let table = PathTable::new();
            for round in 0..2 {
                let path = format!("objects/{round}");
                let barrier = Barrier::new(THREADS);
                let resolved: Vec<(&str, FileVersionId)> =
                    crate::io::sync::thread::scope(|scope| {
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
}
