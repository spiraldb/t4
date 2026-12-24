use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicBool as StdAtomicBool, Ordering as StdOrdering};

use super::blocks::BlockTable;
pub(super) use super::file_version::FileVersion;
use crate::cache::FileVersionId;
use crate::cache::bounded_path_map::BoundedPathMap;
use crate::cache::storage::persistence::VersionOnDisk;
use crate::io::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use crate::io::sync::{Arc, Mutex, MutexGuard};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache::storage) enum WriteNaming {
    Existing,
    PromotedProvisional,
    Fresh,
}

impl WriteNaming {
    #[inline]
    pub(in crate::cache::storage) fn published_now(self) -> bool {
        !matches!(self, Self::Existing)
    }

    #[inline]
    pub(in crate::cache::storage) fn has_fresh_id(self) -> bool {
        matches!(self, Self::Fresh)
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::cache) enum PathRetirement<'a> {
    #[cfg(any(unix, test, feature = "object-store"))]
    All,
    #[cfg(any(unix, test, feature = "object-store"))]
    OnlyETag(&'a str),
    #[cfg(any(unix, test, feature = "object-store"))]
    ExceptETag(&'a str),
    ExceptVersion {
        e_tag: &'a str,
        size: u64,
    },
}

impl PathRetirement<'_> {
    fn matches(self, entry: &FileEntry) -> bool {
        self.matches_meta(&entry.e_tag, entry.size)
    }

    pub(in crate::cache::storage) fn matches_meta(self, tag: &str, bytes: u64) -> bool {
        match self {
            #[cfg(any(unix, test, feature = "object-store"))]
            Self::All => true,
            #[cfg(any(unix, test, feature = "object-store"))]
            Self::OnlyETag(e_tag) => tag == e_tag,
            #[cfg(any(unix, test, feature = "object-store"))]
            Self::ExceptETag(e_tag) => tag != e_tag,
            Self::ExceptVersion { e_tag, size } => tag != e_tag || bytes != size,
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
    ProvisionalTableFull,
}

/// Inline buffer for `FileVersionId`s retired during single-path overwrites so common 0–2 version
/// retirements allocate nothing on the heap.
pub(in crate::cache::storage) struct RetiredVersions {
    inline: [FileVersionId; 2],
    inline_len: u8,
    spill: Vec<FileVersionId>,
}

impl Default for RetiredVersions {
    fn default() -> Self {
        Self {
            inline: [FileVersionId::new(0); 2],
            inline_len: 0,
            spill: Vec::new(),
        }
    }
}

impl RetiredVersions {
    fn push(&mut self, id: FileVersionId) {
        if !self.spill.is_empty() {
            self.spill.push(id);
            return;
        }
        let len = self.inline_len as usize;
        if len < self.inline.len() {
            self.inline[len] = id;
            self.inline_len += 1;
        } else {
            self.spill.reserve(4);
            self.spill.extend_from_slice(&self.inline);
            self.spill.push(id);
        }
    }

    pub(in crate::cache::storage) fn push_unique(&mut self, id: FileVersionId) {
        if !self.as_slice().contains(&id) {
            self.push(id);
        }
    }

    pub(in crate::cache::storage) fn as_slice(&self) -> &[FileVersionId] {
        if self.spill.is_empty() {
            &self.inline[..self.inline_len as usize]
        } else {
            self.spill.as_slice()
        }
    }
}

struct FileEntry {
    id: FileVersionId,
    e_tag: Box<str>,
    size: u64,
    /// True only for entries with zero disk blocks that online log compaction preserved because
    /// they still held resident blocks in `BlockTable`. Uses `std::sync::atomic::AtomicBool`
    /// because closures inspecting `FileEntry` run inside `bbtree`'s `std` node spinlocks, where
    /// a `shuttle::sync` yield point would preempt while holding the spinlock.
    ram_only_compacted: StdAtomicBool,
}

impl FileEntry {
    fn new(id: FileVersionId, e_tag: Box<str>, size: u64) -> Self {
        Self {
            id,
            e_tag,
            size,
            ram_only_compacted: StdAtomicBool::new(false),
        }
    }

    #[inline]
    fn is_ram_only_compacted(&self) -> bool {
        self.ram_only_compacted.load(StdOrdering::Acquire)
    }

    #[inline]
    fn mark_ram_only_compacted(&self) {
        self.ram_only_compacted.store(true, StdOrdering::Release);
    }

    /// Size too: a store that kept an e_tag across a size change would serve wrong bytes.
    #[inline]
    fn is_version(&self, e_tag: &str, size: u64) -> bool {
        &*self.e_tag == e_tag && self.size == size
    }

    #[inline]
    fn is_live(&self, live_id: Option<FileVersionId>) -> bool {
        !self.is_ram_only_compacted() || live_id == Some(self.id)
    }
}

struct ProvisionalEntry {
    entry: FileEntry,
    refs: usize,
}

#[cfg(feature = "object-store")]
struct AdmissionTrack {
    active: usize,
    latest_ticket: u64,
}

#[cfg(feature = "object-store")]
impl AdmissionTrack {
    fn cancel(&mut self) -> bool {
        self.active -= 1;
        self.active == 0
    }

    fn complete(
        &mut self,
        ticket: u64,
        last_clear_all: u64,
        next_ticket: &mut u64,
    ) -> (bool, bool) {
        let current = last_clear_all < ticket && self.latest_ticket == ticket;
        self.active -= 1;
        let empty = self.active == 0;
        if !empty && !current {
            *next_ticket += 1;
            self.latest_ticket = *next_ticket;
        }
        (current, empty)
    }

    fn note_mutation(&mut self, next_ticket: &mut u64) {
        *next_ticket += 1;
        self.latest_ticket = *next_ticket;
    }
}

/// Monotonic write-admission ticket tracker fencing in-flight write-through admissions against
/// concurrent or subsequent path mutations and full-table clears. Keeps a reusable single-path
/// slot so uncontended writes perform zero heap allocations or hash probes.
#[cfg(feature = "object-store")]
#[derive(Default)]
pub(in crate::cache) struct AdmissionTickets {
    next_ticket: u64,
    last_clear_all: u64,
    single_key: Vec<u8>,
    single_track: Option<AdmissionTrack>,
    spill: HashMap<Box<[u8]>, AdmissionTrack>,
}

#[cfg(feature = "object-store")]
impl AdmissionTickets {
    const MAX_RETAINED_KEY_CAP: usize = 1024;

    pub(in crate::cache) fn begin(&mut self, path: &[u8]) -> u64 {
        self.next_ticket += 1;
        let ticket = self.next_ticket;
        if self.spill.is_empty() {
            match &mut self.single_track {
                None => {
                    self.single_key.clear();
                    self.single_key.extend_from_slice(path);
                    self.single_track = Some(AdmissionTrack {
                        active: 1,
                        latest_ticket: ticket,
                    });
                    return ticket;
                }
                Some(track) if self.single_key.as_slice() == path => {
                    track.active += 1;
                    track.latest_ticket = ticket;
                    return ticket;
                }
                Some(_) => {
                    let prev = self.single_track.take().expect("checked Some");
                    self.spill.insert(self.single_key.as_slice().into(), prev);
                    self.trim_single_key();
                }
            }
        }
        if let Some(track) = self.spill.get_mut(path) {
            track.active += 1;
            track.latest_ticket = ticket;
        } else {
            self.spill.insert(
                path.into(),
                AdmissionTrack {
                    active: 1,
                    latest_ticket: ticket,
                },
            );
        }
        ticket
    }

    pub(in crate::cache) fn cancel(&mut self, path: &[u8]) {
        if let Some(track) = &mut self.single_track
            && self.single_key.as_slice() == path
        {
            if track.cancel() {
                self.single_track = None;
                self.trim_single_key();
            }
            return;
        }
        if let Some(track) = self.spill.get_mut(path)
            && track.cancel()
        {
            self.spill.remove(path);
        }
    }

    pub(in crate::cache) fn complete(&mut self, path: &[u8], ticket: u64) -> bool {
        if let Some(track) = &mut self.single_track
            && self.single_key.as_slice() == path
        {
            let (current, empty) =
                track.complete(ticket, self.last_clear_all, &mut self.next_ticket);
            if empty {
                self.single_track = None;
                self.trim_single_key();
            }
            return current;
        }
        let Some(track) = self.spill.get_mut(path) else {
            return false;
        };
        let (current, empty) = track.complete(ticket, self.last_clear_all, &mut self.next_ticket);
        if empty {
            self.spill.remove(path);
        }
        current
    }

    pub(in crate::cache) fn note_mutation(&mut self, path: &[u8]) {
        if let Some(track) = &mut self.single_track
            && self.single_key.as_slice() == path
        {
            track.note_mutation(&mut self.next_ticket);
            return;
        }
        if !self.spill.is_empty()
            && let Some(track) = self.spill.get_mut(path)
        {
            track.note_mutation(&mut self.next_ticket);
        }
    }

    pub(in crate::cache) fn note_clear_all(&mut self) {
        self.next_ticket += 1;
        self.last_clear_all = self.next_ticket;
    }

    fn trim_single_key(&mut self) {
        self.single_key.clear();
        if self.single_key.capacity() > Self::MAX_RETAINED_KEY_CAP {
            self.single_key = Vec::new();
        }
    }
}

/// Active in-flight cold misses and owner write-through tickets.
struct ProvisionalVersions {
    entries: HashMap<Box<[u8]>, Vec<ProvisionalEntry>>,
    max_paths: usize,
    #[cfg(feature = "object-store")]
    admissions: AdmissionTickets,
}

impl ProvisionalVersions {
    const MIN_CAP: usize = 4096;
    const MAX_VERSIONS_PER_PATH: usize = 64;

    fn with_capacity(max_tracked_paths: usize) -> Self {
        Self {
            entries: HashMap::new(),
            max_paths: max_tracked_paths.saturating_mul(2).max(Self::MIN_CAP),
            #[cfg(feature = "object-store")]
            admissions: AdmissionTickets::default(),
        }
    }

    #[cfg(feature = "object-store")]
    fn begin_admission(&mut self, path: &[u8]) -> u64 {
        self.admissions.begin(path)
    }

    #[cfg(feature = "object-store")]
    fn cancel_admission(&mut self, path: &[u8]) {
        self.admissions.cancel(path);
    }

    #[cfg(feature = "object-store")]
    fn complete_admission(&mut self, path: &[u8], ticket: u64) -> bool {
        self.admissions.complete(path, ticket)
    }

    #[cfg_attr(not(feature = "object-store"), allow(unused_variables))]
    fn note_mutation(&mut self, path: &[u8]) {
        #[cfg(feature = "object-store")]
        self.admissions.note_mutation(path);
    }

    #[cfg(any(unix, test, feature = "object-store"))]
    fn note_clear_all(&mut self) {
        #[cfg(feature = "object-store")]
        self.admissions.note_clear_all();
    }

    fn update_path<R>(
        &mut self,
        path: &[u8],
        f: impl FnOnce(&mut Vec<ProvisionalEntry>) -> R,
    ) -> Option<R> {
        if self.entries.is_empty() {
            return None;
        }
        let list = self.entries.get_mut(path)?;
        let out = f(list);
        if list.is_empty() {
            self.entries.remove(path);
        }
        Some(out)
    }

    fn stage(
        &mut self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        next_id: impl FnOnce() -> FileVersionId,
    ) -> Option<FileVersionId> {
        if let Some(entries) = self.entries.get_mut(path) {
            if let Some(staged) = entries.iter_mut().find(|e| e.entry.is_version(e_tag, size)) {
                staged.refs += 1;
                return Some(staged.entry.id);
            }
            if entries.len() >= Self::MAX_VERSIONS_PER_PATH {
                return None;
            }
            let id = next_id();
            entries.push(ProvisionalEntry {
                entry: FileEntry::new(id, e_tag.into(), size),
                refs: 1,
            });
            return Some(id);
        }
        if self.entries.len() >= self.max_paths {
            return None;
        }
        let id = next_id();
        self.entries.insert(
            path.into(),
            vec![ProvisionalEntry {
                entry: FileEntry::new(id, e_tag.into(), size),
                refs: 1,
            }],
        );
        Some(id)
    }

    fn take(&mut self, path: &[u8], matches: impl Fn(&FileEntry) -> bool) -> Option<FileEntry> {
        self.update_path(path, |entries| {
            let idx = entries.iter().position(|e| matches(&e.entry))?;
            Some(entries.swap_remove(idx).entry)
        })
        .flatten()
    }

    fn release(&mut self, path: &[u8], e_tag: &str, version: FileVersion) {
        self.update_path(path, |entries| {
            if let Some(idx) = entries.iter().position(|e| {
                e.entry.id == version.id() && e.entry.is_version(e_tag, version.size())
            }) {
                entries[idx].refs -= 1;
                if entries[idx].refs == 0 {
                    entries.swap_remove(idx);
                }
            }
        });
    }

    fn retain_from(&mut self, minimum_new_id: u64) {
        if self.entries.is_empty() {
            return;
        }
        self.entries.retain(|_, entries| {
            entries.retain(|staged| staged.entry.id.get() >= minimum_new_id);
            !entries.is_empty()
        });
    }

    fn retire_before(&mut self, path: &[u8], newer_id: FileVersionId) {
        self.update_path(path, |entries| {
            entries.retain(|staged| staged.entry.id >= newer_id);
        });
    }

    fn forget_with(
        &mut self,
        path: &[u8],
        scope: PathRetirement<'_>,
        mut on_retired: impl FnMut(FileVersionId),
    ) {
        self.note_mutation(path);
        if self.entries.is_empty() {
            return;
        }
        #[cfg(any(unix, test, feature = "object-store"))]
        if matches!(scope, PathRetirement::All) {
            if let Some(entries) = self.entries.remove(path) {
                for staged in entries {
                    on_retired(staged.entry.id);
                }
            }
            return;
        }
        self.update_path(path, |entries| {
            entries.retain(|staged| {
                let drop_it = scope.matches(&staged.entry);
                if drop_it {
                    on_retired(staged.entry.id);
                }
                !drop_it
            });
        });
    }

    #[cfg(any(unix, test, feature = "object-store"))]
    fn clear(&mut self, retired: &mut Vec<FileVersionId>) {
        self.note_clear_all();
        for (_, entries) in self.entries.drain() {
            retired.extend(entries.into_iter().map(|staged| staged.entry.id));
        }
    }
}

/// Boxed keys: bbtree keeps their bytes out of its nodes, so long paths change no node size.
///
/// Lock order: `PersistenceLog::changes` -> `provisional` -> `BoundedPathMap::eviction`.
pub(in crate::cache) struct PathTable {
    paths: BoundedPathMap<FileEntry>,
    provisional: Mutex<ProvisionalVersions>,
    blocks: Option<Arc<BlockTable>>,
    has_compacted_ram_entries: AtomicBool,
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

    #[cfg(any(test, feature = "__fuzz"))]
    pub(in crate::cache) fn with_capacity(max_paths: NonZeroUsize) -> Self {
        Self::build(max_paths, None)
    }

    pub(in crate::cache) fn with_blocks(max_paths: NonZeroUsize, blocks: Arc<BlockTable>) -> Self {
        Self::build(max_paths, Some(blocks))
    }

    fn build(max_paths: NonZeroUsize, blocks: Option<Arc<BlockTable>>) -> Self {
        Self {
            paths: BoundedPathMap::new(max_paths),
            provisional: Mutex::new(ProvisionalVersions::with_capacity(max_paths.get())),
            blocks,
            has_compacted_ram_entries: AtomicBool::new(false),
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

    #[inline]
    fn is_entry_live(&self, id: FileVersionId, ram_only_compacted: bool) -> bool {
        !ram_only_compacted
            || self
                .blocks
                .as_ref()
                .is_none_or(|blocks| blocks.has_version(id))
    }

    #[inline]
    fn live_stored_id(&self, path: &[u8]) -> Option<FileVersionId> {
        if !self.has_compacted_ram_entries.load(Ordering::Acquire) {
            return None;
        }
        let (id, ram_only) = self
            .paths
            .read(path, |entry| (entry.id, entry.is_ram_only_compacted()))?;
        self.is_entry_live(id, ram_only).then_some(id)
    }

    /// The version `path` holds at `e_tag` and `size`, if the cache knows it.
    pub(in crate::cache) fn find(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        let (id, ram_only) = self
            .paths
            .read(path, |entry| {
                entry
                    .is_version(e_tag, size)
                    .then(|| (entry.id, entry.is_ram_only_compacted()))
            })
            .flatten()?;
        if !self.is_entry_live(id, ram_only) {
            return None;
        }
        FileVersion::named(id, size)
    }

    /// Names `path` at `(e_tag, size)` for a committed write, coalescing with any matching
    /// in-flight provisional read while returning superseded committed and provisional
    /// `FileVersionId`s so their blocks and disk log entries can be retired immediately.
    pub(in crate::cache::storage) fn name_for_write(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> (FileVersion, WriteNaming, RetiredVersions) {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        let mut retired = RetiredVersions::default();
        let mut provisional = self.lock_provisional();
        let reused = provisional.take(path, |e| e.is_version(e_tag, size));
        let reused_id = reused.as_ref().map(|e| e.id);
        let mut replaced = None;
        let live_id = self.live_stored_id(path);
        let (id, naming) = self.paths.get_or_replace_with(
            path,
            |stored| {
                if stored.is_version(e_tag, size) && stored.is_live(live_id) {
                    Some((stored.id, WriteNaming::Existing))
                } else {
                    replaced = Some(stored.id);
                    None
                }
            },
            || {
                let (entry, naming) = match reused {
                    Some(entry) => (entry, WriteNaming::PromotedProvisional),
                    None => (
                        FileEntry::new(self.take_fresh_id(), e_tag.into(), size),
                        WriteNaming::Fresh,
                    ),
                };
                let id = entry.id;
                (entry, (id, naming))
            },
        );
        if naming.published_now() {
            if let Some(old_id) = replaced {
                retired.push(old_id);
            }
        } else if let Some(unused_id) = reused_id {
            retired.push(unused_id);
        }
        provisional.forget_with(path, PathRetirement::ExceptVersion { e_tag, size }, |id| {
            retired.push(id);
        });
        drop(provisional);
        let version =
            FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE");
        (version, naming, retired)
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn begin_write_admission(&self, path: &[u8]) -> u64 {
        self.lock_provisional().begin_admission(path)
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn cancel_write_admission(&self, path: &[u8]) {
        self.lock_provisional().cancel_admission(path);
    }

    /// Allocates a fresh `FileVersionId` for a newly completed write when `ticket` is still
    /// current under `provisional`, replacing any existing `paths` entry in place and retiring
    /// all in-flight provisional entries for `path`.
    #[cfg(feature = "object-store")]
    pub(in crate::cache::storage) fn replace_for_write(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        ticket: Option<u64>,
    ) -> Option<(FileVersion, RetiredVersions)> {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        let mut retired = RetiredVersions::default();
        let mut provisional = self.lock_provisional();
        if let Some(ticket) = ticket
            && !provisional.complete_admission(path, ticket)
        {
            return None;
        }
        provisional.forget_with(path, PathRetirement::All, |id| retired.push(id));
        let id = self.take_fresh_id();
        let previous = self
            .paths
            .insert(path, FileEntry::new(id, e_tag.into(), size));
        drop(provisional);
        if let Some(previous) = previous {
            retired.push(previous.id);
        }
        let version =
            FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE");
        Some((version, retired))
    }

    /// Resolves a read without replacing an existing committed version in `paths`: if `(e_tag,
    /// size)` is not yet committed, stages a shared provisional `FileVersionId` (returning
    /// `Ok((version, true))`) so concurrent cold misses on the same version coalesce in `InFlight`
    /// while failed `Precondition` reads leave any live committed version untouched.
    pub(in crate::cache) fn stage_read(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Result<(FileVersion, bool), UncacheableObject> {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        if let Some(version) = self.find(path, e_tag, size) {
            return Ok((version, false));
        }
        let mut provisional = self.lock_provisional();
        if let Some(version) = self.find(path, e_tag, size) {
            return Ok((version, false));
        }
        let id = provisional
            .stage(path, e_tag, size, || self.take_fresh_id())
            .ok_or(UncacheableObject::ProvisionalTableFull)?;
        drop(provisional);
        let version =
            FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE");
        Ok((version, true))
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
        let live_id = self.live_stored_id(path);
        let committed = self.paths.get_or_replace_with(
            path,
            |stored| {
                ((stored.is_version(e_tag, version.size()) && stored.is_live(live_id))
                    || stored.id > version.id())
                .then_some(false)
            },
            || (taken, true),
        );
        if committed {
            provisional.note_mutation(path);
            provisional.retire_before(path, version.id());
        }
        drop(provisional);
        committed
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

    /// Retires matching committed and in-flight provisional entries for `path`, returning their
    /// `FileVersionId`s so callers can reclaim any cached blocks and log disk chunk frees.
    #[cfg(any(unix, test, feature = "object-store"))]
    pub(in crate::cache) fn forget(
        &self,
        path: &[u8],
        scope: PathRetirement<'_>,
    ) -> Vec<FileVersionId> {
        let mut retired = Vec::new();
        let mut provisional = self.lock_provisional();
        let removed = match scope {
            PathRetirement::All => self.paths.remove(path),
            _ => self.paths.remove_if(path, |entry| scope.matches(entry)),
        };
        provisional.forget_with(path, scope, |id| retired.push(id));
        drop(provisional);
        if let Some(removed) = removed {
            retired.push(removed.id);
        }
        retired
    }

    /// Retires every committed and provisional path mapping, returning all retired `FileVersionId`s.
    #[cfg(any(unix, test, feature = "object-store"))]
    pub(in crate::cache) fn clear(&self) -> Vec<FileVersionId> {
        let mut retired = Vec::new();
        let mut provisional = self.lock_provisional();
        self.paths.retain(|_, entry| {
            retired.push(entry.id);
            false
        });
        provisional.clear(&mut retired);
        drop(provisional);
        retired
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

    #[cfg(test)]
    pub(in crate::cache) fn name(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> (FileVersion, bool) {
        let (version, naming, _) = self.name_for_write(path, e_tag, size);
        (version, naming.published_now())
    }

    #[cfg(any(unix, feature = "object-store"))]
    pub(in crate::cache) fn known_size(&self, path: &[u8]) -> Option<u64> {
        let (id, size, ram_only) = self.paths.read(path, |entry| {
            (entry.id, entry.size, entry.is_ram_only_compacted())
        })?;
        self.is_entry_live(id, ram_only).then_some(size)
    }

    pub(in crate::cache) fn next_id(&self) -> u64 {
        self.next_id.load(Ordering::Acquire)
    }

    /// Batch-restores persisted versions as the cache opens, before any read resolves a path.
    pub(in crate::cache::storage) fn restore_versions(&self, versions: &[VersionOnDisk]) {
        self.paths.restore_unique(versions.iter().map(|on_disk| {
            let version = on_disk.version();
            let entry = FileEntry::new(version.id(), on_disk.e_tag().into(), version.size());
            (on_disk.path(), entry)
        }));
    }

    pub(in crate::cache) fn resume_ids_at(&self, next_id: u64) {
        assert!(self.next_id() <= next_id, "ids only grow");
        self.next_id.store(next_id, Ordering::Release);
    }

    /// Retires every committed path whose current version id is neither in `keep` nor backed by
    /// live blocks in `BlockTable` (preserving hot RAM-resident files across online compaction),
    /// and drops any staged provisional entry with `id < minimum_new_id` so a stalled
    /// pre-compaction cold read can never commit or log a `Path` entry below `minimum_new_id`.
    pub(in crate::cache) fn retain_versions<S: std::hash::BuildHasher>(
        &self,
        keep: &HashSet<u64, S>,
        minimum_new_id: u64,
    ) {
        self.lock_provisional().retain_from(minimum_new_id);
        let live_in_blocks: HashSet<u64> = if let Some(blocks) = self.blocks.as_deref() {
            let mut candidates = Vec::new();
            self.paths.for_each_value(|entry| {
                let raw = entry.id.get();
                if raw < minimum_new_id && !keep.contains(&raw) {
                    candidates.push(entry.id);
                }
            });
            candidates
                .into_iter()
                .filter(|&id| blocks.has_version(id))
                .map(FileVersionId::get)
                .collect()
        } else {
            HashSet::new()
        };
        if !live_in_blocks.is_empty() {
            self.has_compacted_ram_entries
                .store(true, Ordering::Release);
        }
        self.paths.retain(|_, entry| {
            let raw = entry.id.get();
            if raw >= minimum_new_id || keep.contains(&raw) {
                return true;
            }
            if live_in_blocks.contains(&raw) {
                entry.mark_ram_only_compacted();
                return true;
            }
            false
        });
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
            let (stalled, is_prov) = table.stage_read(b"stalled", "v1", 64).unwrap();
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
            #[cfg(any(unix, feature = "object-store"))]
            assert_eq!(table.known_size(b"a"), Some(200));

            table.release_provisional(b"a", "v1", v1_a);
            table.release_provisional(b"a", "v1", v1_b);
            assert!(!table.commit_provisional(b"a", "v1", v1_a));
            assert_eq!(table.find(b"a", "v2", 200), Some(v2));

            // Staging genuinely new `v3` and committing replaces `v2` once bytes land.
            let (v3, is_prov) = table.stage_read(b"a", "v3", 300).unwrap();
            assert!(is_prov);
            assert!(table.commit_provisional(b"a", "v3", v3));
            assert!(!table.commit_provisional(b"a", "v3", v3));
            assert_eq!(table.find(b"a", "v3", 300), Some(v3));
            #[cfg(any(unix, feature = "object-store"))]
            assert_eq!(table.known_size(b"a"), Some(300));

            // `forget` with `only_e_tag` preserves non-matching versions; `None` retires committed
            // and invalidates in-flight provisional entries so late commits are ignored.
            assert!(
                table
                    .forget(b"a", PathRetirement::OnlyETag("v2"))
                    .is_empty()
            );
            assert_eq!(table.find(b"a", "v3", 300), Some(v3));
            assert!(
                table
                    .forget(b"a", PathRetirement::ExceptETag("v3"))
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
                    .is_empty()
            );
            assert_eq!(table.find(b"a", "v3", 300), Some(v3));
            let (v4, is_prov) = table.stage_read(b"a", "v4", 400).unwrap();
            assert!(is_prov);
            let retired = table.forget(b"a", PathRetirement::ExceptETag("v2"));
            assert!(retired.contains(&v3.id()) && retired.contains(&v4.id()));
            assert_eq!(table.find(b"a", "v3", 300), None);
            assert!(!table.commit_provisional(b"a", "v4", v4));
            assert_eq!(table.find(b"a", "v4", 400), None);

            // `ExceptVersion` retires an entry whose `e_tag` matches when its `size` differs.
            let v5 = table.resolve(b"a", Some("v5"), 500).unwrap();
            assert_eq!(
                table.forget(
                    b"a",
                    PathRetirement::ExceptVersion {
                        e_tag: "v5",
                        size: 501,
                    },
                ),
                vec![v5.id()]
            );
            assert_eq!(table.find(b"a", "v5", 500), None);
            assert_ne!(table.resolve(b"a", Some("v5"), 500).unwrap(), v5);

            let v_b = table.resolve(b"b", Some("v1"), 64).unwrap();
            let (p_b, is_prov) = table.stage_read(b"b", "v2", 128).unwrap();
            assert!(is_prov);
            let cleared = table.clear();
            assert!(cleared.contains(&v_b.id()) && cleared.contains(&p_b.id()));
            assert_eq!(table.find(b"b", "v1", 64), None);
            assert!(!table.commit_provisional(b"b", "v2", p_b));

            // Committing or naming a newer version retires earlier staged provisional reads so a
            // late-settling older read cannot regress the published mapping (even after eviction).
            let (early_v1, is_prov) = table.stage_read(b"d", "v1", 100).unwrap();
            assert!(is_prov);
            let (newer_v2, is_prov) = table.stage_read(b"d", "v2", 200).unwrap();
            assert!(is_prov && newer_v2.id() > early_v1.id());
            assert!(table.commit_provisional(b"d", "v2", newer_v2));
            assert!(!table.commit_provisional(b"d", "v1", early_v1));
            assert_eq!(table.find(b"d", "v2", 200), Some(newer_v2));
            assert_eq!(table.find(b"d", "v1", 100), None);

            let (early_e1, is_prov) = table.stage_read(b"e", "v1", 100).unwrap();
            assert!(is_prov);
            let (named_e2, naming, retired_e) = table.name_for_write(b"e", "v2", 200);
            assert!(naming.has_fresh_id() && named_e2.id() > early_e1.id());
            assert_eq!(retired_e.as_slice(), &[early_e1.id()]);
            assert!(!table.commit_provisional(b"e", "v1", early_e1));
            assert_eq!(table.find(b"e", "v2", 200), Some(named_e2));
            assert_eq!(table.forget(b"e", PathRetirement::All), vec![named_e2.id()]);
            assert_eq!(table.find(b"e", "v2", 200), None);
        });
    }

    #[test]
    fn provisional_cap_and_compaction_block_liveness() {
        use super::super::blocks::Location;
        use crate::cache::{BlockKey, ChunkId};

        crate::io::test_schedule::TestSchedule::once(|| {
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

            // 2. PathTable::with_blocks retains pre-compaction RAM-backed versions across
            // `retain_versions` until their blocks leave `BlockTable`.
            let blocks = Arc::new(BlockTable::new());
            let linked = PathTable::with_blocks(NonZeroUsize::new(8).unwrap(), Arc::clone(&blocks));
            let ram_v = linked.resolve(b"ram-hot", Some("v1"), 128).unwrap();
            let _ = linked.resolve(b"ram-evicted", Some("v1"), 128).unwrap();
            blocks.insert(
                BlockKey::new(ram_v.id(), 0),
                Location::Memory(ChunkId::new(0)),
            );
            let min_new = linked.next_id();
            linked.retain_versions(&HashSet::new(), min_new);

            assert_eq!(linked.find(b"ram-hot", "v1", 128), Some(ram_v));
            assert_eq!(linked.find(b"ram-evicted", "v1", 128), None);

            // Once `ram-hot`'s block is evicted from `BlockTable`, `find` treats it as cold and
            // `resolve` assigns a fresh `FileVersionId >= min_new`.
            blocks.remove_version(ram_v.id());
            assert_eq!(linked.find(b"ram-hot", "v1", 128), None);
            let fresh_v = linked.resolve(b"ram-hot", Some("v1"), 128).unwrap();
            assert!(fresh_v.id().get() >= min_new);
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

    #[cfg(feature = "object-store")]
    #[test]
    fn admission_tickets_match_reference_hashmap_across_spill_and_retired_versions_dedup_spill() {
        #[derive(Default)]
        struct RefTickets {
            next: u64,
            last_clear: u64,
            map: HashMap<Box<[u8]>, (usize, u64)>,
        }

        impl RefTickets {
            fn begin(&mut self, p: &[u8]) -> u64 {
                self.next += 1;
                let t = self.next;
                match self.map.get_mut(p) {
                    Some((active, latest)) => {
                        *active += 1;
                        *latest = t;
                    }
                    None => {
                        self.map.insert(p.into(), (1, t));
                    }
                }
                t
            }

            fn cancel(&mut self, p: &[u8]) {
                if let Some((active, _)) = self.map.get_mut(p) {
                    *active -= 1;
                    if *active == 0 {
                        self.map.remove(p);
                    }
                }
            }

            fn complete(&mut self, p: &[u8], t: u64) -> bool {
                let mut ok = false;
                if let Some((active, latest)) = self.map.get_mut(p) {
                    ok = self.last_clear < t && *latest == t;
                    *active -= 1;
                    if *active == 0 {
                        self.map.remove(p);
                    } else if !ok {
                        self.next += 1;
                        *latest = self.next;
                    }
                }
                ok
            }

            fn note_mutation(&mut self, p: &[u8]) {
                if let Some((_, latest)) = self.map.get_mut(p) {
                    self.next += 1;
                    *latest = self.next;
                }
            }

            fn note_clear_all(&mut self) {
                self.next += 1;
                self.last_clear = self.next;
            }
        }

        crate::io::test_schedule::TestSchedule::once(|| {
            let paths: Vec<Vec<u8>> = [
                b"a".as_slice(),
                b"b",
                b"c",
                &vec![b'x'; AdmissionTickets::MAX_RETAINED_KEY_CAP + 64],
            ]
            .into_iter()
            .map(<[u8]>::to_vec)
            .collect();

            let mut sut = AdmissionTickets::default();
            let mut oracle = RefTickets::default();
            let mut live: Vec<(usize, u64)> = Vec::new();
            let mut state = 0xD1FF_A0B1_5EED_1234u64;
            let mut next_u64 = || {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state
            };

            for _ in 0..600 {
                match next_u64() % 5 {
                    0 | 1 if live.len() < 16 => {
                        let idx = (next_u64() as usize) % paths.len();
                        let t_sut = sut.begin(&paths[idx]);
                        let t_ref = oracle.begin(&paths[idx]);
                        assert_eq!(t_sut, t_ref);
                        live.push((idx, t_sut));
                    }
                    2 if !live.is_empty() => {
                        let pick = (next_u64() as usize) % live.len();
                        let (idx, _) = live.swap_remove(pick);
                        sut.cancel(&paths[idx]);
                        oracle.cancel(&paths[idx]);
                    }
                    3 if !live.is_empty() => {
                        let pick = (next_u64() as usize) % live.len();
                        let (idx, t) = live.swap_remove(pick);
                        assert_eq!(
                            sut.complete(&paths[idx], t),
                            oracle.complete(&paths[idx], t)
                        );
                    }
                    4 => {
                        if next_u64() % 4 == 0 {
                            sut.note_clear_all();
                            oracle.note_clear_all();
                        } else {
                            let idx = (next_u64() as usize) % paths.len();
                            sut.note_mutation(&paths[idx]);
                            oracle.note_mutation(&paths[idx]);
                        }
                    }
                    _ => {
                        let idx = (next_u64() as usize) % paths.len();
                        let t = sut.begin(&paths[idx]);
                        assert_eq!(t, oracle.begin(&paths[idx]));
                        live.push((idx, t));
                    }
                }
                assert!(!(sut.single_track.is_some() && !sut.spill.is_empty()));
            }
            for (idx, t) in live {
                assert_eq!(
                    sut.complete(&paths[idx], t),
                    oracle.complete(&paths[idx], t)
                );
            }
            assert!(sut.single_track.is_none() && sut.spill.is_empty());
            assert!(sut.single_key.capacity() <= AdmissionTickets::MAX_RETAINED_KEY_CAP);

            // Also verify `RetiredVersions` inline (<= 2) -> heap spill (>= 3) + `push_unique`.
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
}
