use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::PoisonError;

pub(super) use super::file_version::FileVersion;
use crate::cache::FileVersionId;
use crate::cache::bounded_path_map::BoundedPathMap;
use crate::cache::storage::persistence::VersionOnDisk;
use crate::io::sync::atomic::{AtomicU64, Ordering};
use crate::io::sync::{Mutex, MutexGuard};

#[cfg(any(test, feature = "object-store"))]
#[derive(Clone, Copy, Debug)]
pub(in crate::cache) enum PathRetirement<'a> {
    All,
    OnlyETag(&'a str),
    ExceptETag(&'a str),
    ExceptVersion { e_tag: &'a str, size: u64 },
    BeforeVersionId(u64),
}

#[cfg(any(test, feature = "object-store"))]
impl PathRetirement<'_> {
    fn matches(self, entry: &FileEntry) -> bool {
        match self {
            Self::All => true,
            Self::OnlyETag(e_tag) => &*entry.e_tag == e_tag,
            Self::ExceptETag(e_tag) => &*entry.e_tag != e_tag,
            Self::ExceptVersion { e_tag, size } => !entry.is_version(e_tag, size),
            Self::BeforeVersionId(before_id) => entry.id.get() < before_id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache) enum UncacheableObject {
    PathTooLong,
    ETagTooLong,
    /// Nothing would tell a new version from the cached one.
    NoETag,
    TooLarge,
}

struct FileEntry {
    id: FileVersionId,
    e_tag: Box<str>,
    size: u64,
}

impl FileEntry {
    /// Size too: a store that kept an e_tag across a size change would serve wrong bytes.
    #[inline]
    fn is_version(&self, e_tag: &str, size: u64) -> bool {
        &*self.e_tag == e_tag && self.size == size
    }
}

struct ProvisionalEntry {
    entry: FileEntry,
    refs: usize,
}

/// Active in-flight cold misses that have not yet landed remote bytes.
#[derive(Default)]
struct ProvisionalVersions(HashMap<Box<[u8]>, Vec<ProvisionalEntry>>);

impl ProvisionalVersions {
    fn stage(
        &mut self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        next_id: impl FnOnce() -> FileVersionId,
    ) -> FileVersionId {
        let entries = self.0.entry(path.into()).or_default();
        if let Some(staged) = entries.iter_mut().find(|e| e.entry.is_version(e_tag, size)) {
            staged.refs += 1;
            return staged.entry.id;
        }
        let id = next_id();
        entries.push(ProvisionalEntry {
            entry: FileEntry {
                id,
                e_tag: e_tag.into(),
                size,
            },
            refs: 1,
        });
        id
    }

    fn take(&mut self, path: &[u8], matches: impl Fn(&FileEntry) -> bool) -> Option<FileEntry> {
        if self.0.is_empty() {
            return None;
        }
        let entries = self.0.get_mut(path)?;
        let idx = entries.iter().position(|e| matches(&e.entry))?;
        let entry = entries.swap_remove(idx).entry;
        if entries.is_empty() {
            self.0.remove(path);
        }
        Some(entry)
    }

    fn release(&mut self, path: &[u8], e_tag: &str, version: FileVersion) {
        if self.0.is_empty() {
            return;
        }
        let Some(entries) = self.0.get_mut(path) else {
            return;
        };
        if let Some(idx) = entries
            .iter()
            .position(|e| e.entry.id == version.id() && e.entry.is_version(e_tag, version.size()))
        {
            entries[idx].refs -= 1;
            if entries[idx].refs == 0 {
                entries.swap_remove(idx);
            }
        }
        if entries.is_empty() {
            self.0.remove(path);
        }
    }

    fn retain_from(&mut self, minimum_new_id: u64) {
        if self.0.is_empty() {
            return;
        }
        self.0.retain(|_, entries| {
            entries.retain(|staged| staged.entry.id.get() >= minimum_new_id);
            !entries.is_empty()
        });
    }

    fn retire_before(&mut self, path: &[u8], newer_id: FileVersionId) {
        if self.0.is_empty() {
            return;
        }
        if let Some(entries) = self.0.get_mut(path) {
            entries.retain(|staged| staged.entry.id >= newer_id);
            if entries.is_empty() {
                self.0.remove(path);
            }
        }
    }

    #[cfg(any(test, feature = "object-store"))]
    fn forget(&mut self, path: &[u8], scope: PathRetirement<'_>) {
        if self.0.is_empty() {
            return;
        }
        if matches!(scope, PathRetirement::All) {
            self.0.remove(path);
            return;
        }
        if let Some(entries) = self.0.get_mut(path) {
            entries.retain(|staged| !scope.matches(&staged.entry));
            if entries.is_empty() {
                self.0.remove(path);
            }
        }
    }

    #[cfg(any(test, feature = "object-store"))]
    fn clear(&mut self) {
        self.0.clear();
    }
}

/// Boxed keys: bbtree keeps their bytes out of its nodes, so long paths change no node size.
///
/// Lock order: `PersistenceLog::changes` -> `provisional` -> `BoundedPathMap::eviction`.
pub(in crate::cache) struct PathTable {
    paths: BoundedPathMap<FileEntry>,
    provisional: Mutex<ProvisionalVersions>,
    next_id: AtomicU64,
}

impl PathTable {
    /// Object stores' limit.
    pub(in crate::cache) const MAX_PATH_LEN: usize = 1024;
    pub(in crate::cache) const MAX_ETAG_LEN: usize = 1024;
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
            provisional: Mutex::new(ProvisionalVersions::default()),
            next_id: AtomicU64::new(0),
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

    /// Names a new version of `path`; true if this call named it. A replaced or evicted version
    /// leaves its blocks behind, for eviction to reclaim.
    pub(in crate::cache) fn name(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> (FileVersion, bool) {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        let mut provisional = self.lock_provisional();
        let reused = provisional.take(path, |e| e.is_version(e_tag, size));
        let (id, created) = self.publish_locked(path, e_tag, size, reused);
        provisional.retire_before(path, id);
        drop(provisional);
        let version =
            FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE");
        (version, created)
    }

    /// Allocates a fresh `FileVersionId` for a newly completed write, replacing any existing
    /// `paths` entry in place (preserving its FIFO slot without `remove` + re-insert) and retiring
    /// all in-flight provisional entries for `path`.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn replace_for_write(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> FileVersion {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        let mut provisional = self.lock_provisional();
        provisional.forget(path, PathRetirement::All);
        let id = self.take_fresh_id();
        let previous = self.paths.insert(
            path,
            FileEntry {
                id,
                e_tag: e_tag.into(),
                size,
            },
        );
        drop(provisional);
        drop(previous);
        FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE")
    }

    /// Resolves a read without replacing an existing committed version in `paths`: if `(e_tag,
    /// size)` is not yet committed, stages a shared provisional `FileVersionId` (returning
    /// `(version, true)`) so concurrent cold misses on the same version coalesce in `InFlight`
    /// while failed `Precondition` reads leave any live committed version untouched.
    pub(in crate::cache) fn stage_read(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> (FileVersion, bool) {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        if let Some(version) = self.find(path, e_tag, size) {
            return (version, false);
        }
        let mut provisional = self.lock_provisional();
        if let Some(version) = self.find(path, e_tag, size) {
            return (version, false);
        }
        let id = provisional.stage(path, e_tag, size, || self.take_fresh_id());
        drop(provisional);
        let version =
            FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE");
        (version, true)
    }

    /// Promotes a staged provisional version into `paths` once remote bytes land, returning `true`
    /// if this call committed it (so the caller should log `LogEntry::Path` under the log lock).
    /// Returns `false` if the provisional entry was already committed, superseded by a newer
    /// published version, invalidated by `forget`, or retired by online compaction.
    pub(in crate::cache) fn commit_provisional(
        &self,
        path: &[u8],
        e_tag: &str,
        version: FileVersion,
    ) -> bool {
        let mut provisional = self.lock_provisional();
        let Some(taken) = provisional.take(path, |e| {
            e.id == version.id() && e.is_version(e_tag, version.size())
        }) else {
            return false;
        };
        let committed = self.paths.get_or_replace_with(
            path,
            |stored| {
                (stored.is_version(e_tag, version.size()) || stored.id > version.id())
                    .then_some(false)
            },
            || (taken, true),
        );
        if committed {
            provisional.retire_before(path, version.id());
        }
        drop(provisional);
        committed
    }

    fn publish_locked(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        entry: Option<FileEntry>,
    ) -> (FileVersionId, bool) {
        self.paths.get_or_replace_with(
            path,
            |stored| stored.is_version(e_tag, size).then_some((stored.id, false)),
            || {
                let entry = entry.unwrap_or_else(|| FileEntry {
                    id: self.take_fresh_id(),
                    e_tag: e_tag.into(),
                    size,
                });
                let id = entry.id;
                (entry, (id, true))
            },
        )
    }

    /// Drops a staged provisional handle that ended without committing (e.g. `412 Precondition` or
    /// cancellation).
    pub(in crate::cache) fn release_provisional(
        &self,
        path: &[u8],
        e_tag: &str,
        version: FileVersion,
    ) {
        self.lock_provisional().release(path, e_tag, version);
    }

    /// Retires matching committed and in-flight provisional entries for `path`.
    #[cfg(any(test, feature = "object-store"))]
    pub(in crate::cache) fn forget(&self, path: &[u8], scope: PathRetirement<'_>) {
        let mut provisional = self.lock_provisional();
        let removed = match scope {
            PathRetirement::All => self.paths.remove(path),
            _ => self.paths.remove_if(path, |entry| scope.matches(entry)),
        };
        provisional.forget(path, scope);
        drop(provisional);
        drop(removed);
    }

    /// Retires every committed and provisional path mapping.
    #[cfg(any(test, feature = "object-store"))]
    pub(in crate::cache) fn clear(&self) {
        let mut provisional = self.lock_provisional();
        self.paths.retain(|_, _| false);
        provisional.clear();
    }

    fn lock_provisional(&self) -> MutexGuard<'_, ProvisionalVersions> {
        self.provisional
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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

    pub(in crate::cache) fn next_id(&self) -> u64 {
        self.next_id.load(Ordering::Acquire)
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
        self.next_id.store(next_id, Ordering::Release);
    }

    /// Retires every committed path whose current version id is absent from `keep`, and drops
    /// any staged provisional entry with `id < minimum_new_id` so a stalled pre-compaction cold
    /// read can never commit or log a `Path` entry below the compacted base's `next_id`.
    pub(in crate::cache) fn retain_versions(&self, keep: &HashSet<u64>, minimum_new_id: u64) {
        let mut provisional = self.lock_provisional();
        self.paths.retain(|_, entry| keep.contains(&entry.id.get()));
        provisional.retain_from(minimum_new_id);
        drop(provisional);
    }

    /// `AcqRel` pairs with `next_id`'s `Acquire` load so compaction always observes every id
    /// allocated before it computes `compacted.next_id`.
    fn take_fresh_id(&self) -> FileVersionId {
        let mut id = self.next_id.load(Ordering::Acquire);
        loop {
            // Not `fetch_add`, which would go on past the ids a `FileVersionId`
            // holds: `FileVersionId::new` refuses them, so `id + 1` never overflows.
            let fresh = FileVersionId::new(id);
            match self.next_id.compare_exchange_weak(
                id,
                id + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return fresh,
                Err(current) => id = current,
            }
        }
    }

    /// Checked where a path comes in, before `find` and `name`.
    #[inline]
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
        let e_tag = e_tag.ok_or(UncacheableObject::NoETag)?;
        if e_tag.len() > Self::MAX_ETAG_LEN {
            return Err(UncacheableObject::ETagTooLong);
        }
        Ok(e_tag)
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
    fn retain_versions_retires_unlisted_paths_and_next_resolve_takes_fresh_id() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = PathTable::new();
            let keep_a = id_of(&table, "a", "v1", 100);
            let drop_b = id_of(&table, "b", "v1", 100);
            let keep_c = id_of(&table, "c", "v1", 100);
            let next_before = table.next_id();

            let keep = HashSet::from([keep_a.get(), keep_c.get()]);
            let (stalled, is_prov) = table.stage_read(b"stalled", "v1", 64);
            assert!(is_prov);
            let min_new_id = table.next_id();
            assert!(stalled.id().get() < min_new_id);
            table.retain_versions(&keep, min_new_id);

            assert!(
                !table.commit_provisional(b"stalled", "v1", stalled),
                "provisional id below compacted next_id must be retired by retain_versions"
            );
            assert_eq!(table.find(b"stalled", "v1", 64), None);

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

    #[test]
    fn provisional_stage_preserves_committed_coalesces_misses_and_honors_forget() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let table = PathTable::new();
            let v2 = table.resolve(b"a", Some("v2"), 200).unwrap();

            // Staging stale `v1` does not displace committed `v2` or `known_size`, and releasing
            // it leaves `v2` untouched.
            let (v1_a, is_prov_a) = table.stage_read(b"a", "v1", 100);
            let (v1_b, is_prov_b) = table.stage_read(b"a", "v1", 100);
            assert!(is_prov_a && is_prov_b);
            assert_eq!(
                v1_a.id(),
                v1_b.id(),
                "concurrent misses share provisional id"
            );
            assert_ne!(v1_a.id(), v2.id());
            assert_eq!(table.find(b"a", "v2", 200), Some(v2));
            #[cfg(any(unix, feature = "object-store"))]
            assert_eq!(table.known_size(b"a"), Some(200));

            table.release_provisional(b"a", "v1", v1_a);
            table.release_provisional(b"a", "v1", v1_b);
            assert!(!table.commit_provisional(b"a", "v1", v1_a));
            assert_eq!(table.find(b"a", "v2", 200), Some(v2));

            // Staging genuinely new `v3` and committing replaces `v2` once bytes land.
            let (v3, is_prov) = table.stage_read(b"a", "v3", 300);
            assert!(is_prov);
            assert!(table.commit_provisional(b"a", "v3", v3));
            assert!(!table.commit_provisional(b"a", "v3", v3));
            assert_eq!(table.find(b"a", "v3", 300), Some(v3));
            #[cfg(any(unix, feature = "object-store"))]
            assert_eq!(table.known_size(b"a"), Some(300));

            // `forget` with `only_e_tag` preserves non-matching versions; `None` retires committed
            // and invalidates in-flight provisional entries so late commits are ignored.
            table.forget(b"a", PathRetirement::OnlyETag("v2"));
            assert_eq!(table.find(b"a", "v3", 300), Some(v3));
            table.forget(b"a", PathRetirement::ExceptETag("v3"));
            assert_eq!(table.find(b"a", "v3", 300), Some(v3));
            table.forget(
                b"a",
                PathRetirement::ExceptVersion {
                    e_tag: "v3",
                    size: 300,
                },
            );
            assert_eq!(table.find(b"a", "v3", 300), Some(v3));
            let (v4, is_prov) = table.stage_read(b"a", "v4", 400);
            assert!(is_prov);
            table.forget(b"a", PathRetirement::ExceptETag("v2"));
            assert_eq!(table.find(b"a", "v3", 300), None);
            assert!(!table.commit_provisional(b"a", "v4", v4));
            assert_eq!(table.find(b"a", "v4", 400), None);

            // `ExceptVersion` retires an entry whose `e_tag` matches when its `size` differs.
            let v5 = table.resolve(b"a", Some("v5"), 500).unwrap();
            table.forget(
                b"a",
                PathRetirement::ExceptVersion {
                    e_tag: "v5",
                    size: 501,
                },
            );
            assert_eq!(table.find(b"a", "v5", 500), None);
            assert_ne!(table.resolve(b"a", Some("v5"), 500).unwrap(), v5);

            let _ = table.resolve(b"b", Some("v1"), 64).unwrap();
            let (p_b, is_prov) = table.stage_read(b"b", "v2", 128);
            assert!(is_prov);
            table.clear();
            assert_eq!(table.find(b"b", "v1", 64), None);
            assert!(!table.commit_provisional(b"b", "v2", p_b));

            // `BeforeVersionId` retires committed and provisional entries with `id < cutoff`
            // while preserving versions allocated at or after `cutoff`.
            let old_c = table.resolve(b"c", Some("old"), 64).unwrap();
            let (old_prov, is_prov) = table.stage_read(b"c", "old-prov", 64);
            assert!(is_prov);
            let cutoff = table.next_id();
            let (new_prov, is_prov) = table.stage_read(b"c", "new-prov", 128);
            assert!(is_prov);
            assert!(old_c.id().get() < cutoff && old_prov.id().get() < cutoff);
            assert!(new_prov.id().get() >= cutoff);
            table.forget(b"c", PathRetirement::BeforeVersionId(cutoff));
            assert_eq!(table.find(b"c", "old", 64), None);
            assert!(!table.commit_provisional(b"c", "old-prov", old_prov));
            assert!(table.commit_provisional(b"c", "new-prov", new_prov));
            assert_eq!(table.find(b"c", "new-prov", 128), Some(new_prov));
            // Calling again with the same cutoff keeps the newer committed version.
            table.forget(b"c", PathRetirement::BeforeVersionId(cutoff));
            assert_eq!(table.find(b"c", "new-prov", 128), Some(new_prov));
            table.forget(b"c", PathRetirement::All);
            assert_eq!(table.find(b"c", "new-prov", 128), None);

            // Committing or naming a newer version retires earlier staged provisional reads so a
            // late-settling older read cannot regress the published mapping (even after eviction).
            let (early_v1, is_prov) = table.stage_read(b"d", "v1", 100);
            assert!(is_prov);
            let (newer_v2, is_prov) = table.stage_read(b"d", "v2", 200);
            assert!(is_prov && newer_v2.id() > early_v1.id());
            assert!(table.commit_provisional(b"d", "v2", newer_v2));
            assert!(!table.commit_provisional(b"d", "v1", early_v1));
            assert_eq!(table.find(b"d", "v2", 200), Some(newer_v2));
            assert_eq!(table.find(b"d", "v1", 100), None);

            let (early_e1, is_prov) = table.stage_read(b"e", "v1", 100);
            assert!(is_prov);
            let (named_e2, created) = table.name(b"e", "v2", 200);
            assert!(created && named_e2.id() > early_e1.id());
            assert!(!table.commit_provisional(b"e", "v1", early_e1));
            assert_eq!(table.find(b"e", "v2", 200), Some(named_e2));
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
