use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, PoisonError};

use super::file_version::FileVersion;
use crate::cache::bounded_path_map::{BoundedPathMap, SlotIndex};
#[cfg(feature = "object-store")]
use crate::cache::storage::write_admission::AdmissionTickets;
use crate::cache::{FileVersionId, InsertOrAbort};
use crate::io::sync::atomic::{AtomicU64, Ordering};
use crate::io::sync::{Mutex, MutexGuard};
use bbtree::BBTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache::storage) enum WriteNaming {
    Existing,
    PromotedProvisional,
    Fresh,
}

impl WriteNaming {
    #[cfg(test)]
    pub(in crate::cache::storage) fn published_now(self) -> bool {
        !matches!(self, Self::Existing)
    }

    #[inline]
    pub(in crate::cache::storage) fn has_fresh_id(self) -> bool {
        matches!(self, Self::Fresh)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::cache) enum PathRetirementScope<S> {
    All,
    #[cfg(any(unix, test, feature = "object-store"))]
    OnlyETag(S),
    #[cfg(any(unix, test, feature = "object-store"))]
    ExceptETag(S),
    ExceptVersion {
        e_tag: S,
        size: u64,
    },
}

pub(in crate::cache) type PathRetirement<'a> = PathRetirementScope<&'a str>;

impl<S: AsRef<str>> PathRetirementScope<S> {
    #[cfg(unix)]
    pub(in crate::cache) fn as_ref(&self) -> PathRetirement<'_> {
        match self {
            Self::All => PathRetirementScope::All,
            Self::OnlyETag(e_tag) => PathRetirementScope::OnlyETag(e_tag.as_ref()),
            Self::ExceptETag(e_tag) => PathRetirementScope::ExceptETag(e_tag.as_ref()),
            Self::ExceptVersion { e_tag, size } => PathRetirementScope::ExceptVersion {
                e_tag: e_tag.as_ref(),
                size: *size,
            },
        }
    }

    #[cfg(unix)]
    pub(in crate::cache) fn within_bounds(&self) -> bool {
        match self {
            Self::All => true,
            Self::OnlyETag(e_tag) | Self::ExceptETag(e_tag) | Self::ExceptVersion { e_tag, .. } => {
                e_tag.as_ref().len() <= PathTable::MAX_ETAG_LEN
            }
        }
    }

    fn matches(&self, entry: &FileEntry) -> bool {
        self.matches_meta(entry.e_tag(), entry.size)
    }

    pub(in crate::cache) fn matches_meta(&self, tag: &str, bytes: u64) -> bool {
        match self {
            Self::All => true,
            #[cfg(any(unix, test, feature = "object-store"))]
            Self::OnlyETag(e_tag) => tag == e_tag.as_ref(),
            #[cfg(any(unix, test, feature = "object-store"))]
            Self::ExceptETag(e_tag) => tag != e_tag.as_ref(),
            Self::ExceptVersion { e_tag, size } => tag != e_tag.as_ref() || bytes != *size,
        }
    }
}

#[cfg(all(unix, feature = "object-store"))]
impl PathRetirementScope<Box<str>> {
    pub(in crate::cache) fn from_retirement(scope: PathRetirement<'_>) -> Option<Self> {
        if !scope.within_bounds() {
            return (!matches!(scope, PathRetirementScope::OnlyETag(_))).then_some(Self::All);
        }
        Some(match scope {
            PathRetirementScope::All => Self::All,
            PathRetirementScope::OnlyETag(e_tag) => Self::OnlyETag(e_tag.into()),
            PathRetirementScope::ExceptETag(e_tag) => Self::ExceptETag(e_tag.into()),
            PathRetirementScope::ExceptVersion { e_tag, size } => Self::ExceptVersion {
                e_tag: e_tag.into(),
                size,
            },
        })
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
    VersionIdsExhausted,
}

/// Inline buffer for `FileVersionId`s retired during single-path overwrites so common 0–2 version
/// retirements allocate nothing on the heap.
pub(in crate::cache::storage) struct RetiredVersions {
    inline: [FileVersionId; 2],
    inline_len: u8,
    evicted: Option<FileVersionId>,
    spill: Vec<FileVersionId>,
}

impl Default for RetiredVersions {
    fn default() -> Self {
        Self {
            inline: [FileVersionId::new(0); 2],
            inline_len: 0,
            evicted: None,
            spill: Vec::new(),
        }
    }
}

impl RetiredVersions {
    fn record_eviction(&mut self, entry: Option<FileEntry>) {
        if let Some(entry) = entry {
            debug_assert!(self.evicted.is_none());
            self.evicted = Some(entry.id);
        }
    }

    pub(in crate::cache::storage) fn evicted(&self) -> Option<FileVersionId> {
        self.evicted
    }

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

/// One immutable (cache, path, ETag, size) owns each hint. IDs never repeat in a cache.
/// Packs `(id + 1)` in the low 41 bits (`0` = empty, `1..=(1 << 40)`) and the last-touched
/// 23-bit eviction-pass tag in bits `41..64` so hot hits load one 8-byte atomic.
#[derive(Debug)]
pub(in crate::cache) struct VersionHint(AtomicU64);

impl Clone for VersionHint {
    fn clone(&self) -> Self {
        Self(AtomicU64::new(self.0.load(Ordering::Relaxed)))
    }
}

impl VersionHint {
    const PASS_SHIFT: u32 = 41;
    const ID_MASK: u64 = (1u64 << Self::PASS_SHIFT) - 1;
    const UNTOUCHED_BITS: u64 = (BoundedPathMap::<FileEntry, (), LiveVersionIds>::UNTOUCHED_PASS_TAG
        as u64)
        << Self::PASS_SHIFT;

    pub(in crate::cache) fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    #[inline]
    fn load_unpacked(&self) -> Option<(u64, FileVersionId, u32)> {
        let raw = self.0.load(Ordering::Relaxed);
        let id = (raw & Self::ID_MASK).checked_sub(1)?;
        Some((
            raw,
            FileVersionId::new(id),
            (raw >> Self::PASS_SHIFT) as u32,
        ))
    }

    #[cfg(test)]
    pub(in crate::cache) fn get(&self) -> Option<FileVersionId> {
        self.load_unpacked().map(|(_, id, _)| id)
    }

    /// The version must belong to the same cache, path, ETag, and size as this hint.
    pub(in crate::cache) fn store(&self, version: FileVersion) {
        self.set(version.id());
    }

    fn set(&self, id: FileVersionId) {
        self.0
            .store(Self::UNTOUCHED_BITS | (id.get() + 1), Ordering::Relaxed);
    }

    #[inline]
    fn record_touch(&self, expected_raw: u64, id: FileVersionId, pass_tag: u32) {
        let next = ((pass_tag as u64) << Self::PASS_SHIFT) | (id.get() + 1);
        let _ = self
            .0
            .compare_exchange(expected_raw, next, Ordering::Relaxed, Ordering::Relaxed);
    }

    fn refresh(&self, previous: Option<FileVersionId>, found: Option<FileVersion>) {
        match found {
            Some(version) => self.store(version),
            None if previous.is_some() => self.clear(),
            None => {}
        }
    }

    fn clear(&self) {
        self.0.store(0, Ordering::Relaxed);
    }
}

/// The map retires the old ID before it replaces a path. A reader that misses
/// the ID checks the path under its latch. No hint can name a new ID before
/// the path map publishes it.
type LiveVersionIds = BBTreeMap<u64, FileEntry>;

impl SlotIndex<FileEntry> for LiveVersionIds {
    fn on_insert(&self, entry: &FileEntry) {
        self.insert(entry.id.get(), entry.clone()).or_abort();
    }

    fn on_remove(&self, entry: &FileEntry) {
        self.remove(&entry.id.get());
    }

    fn on_read(&self, entry: &FileEntry) {
        entry.touch();
    }

    fn take_reference(&self, entry: &FileEntry) -> bool {
        // Each index records hits in its own leaf. Consume both bits per pass.
        let hinted = self.read(&entry.id.get(), |_, by_id| by_id.take_reference());
        entry.take_reference() | hinted.unwrap_or(false)
    }
}

/// Both leaves hold the ID and size inline. Only the path and tag share an allocation.
#[derive(Debug)]
pub(in crate::cache::storage) struct FileEntry {
    id: FileVersionId,
    size: u64,
    bytes: Arc<[u8]>,
    path_len: u16,
    // Shuttle atomics can yield under the tree latch. This bit only guides eviction.
    referenced: AtomicBool,
}

impl Clone for FileEntry {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            size: self.size,
            bytes: Arc::clone(&self.bytes),
            path_len: self.path_len,
            referenced: AtomicBool::new(false),
        }
    }
}

impl FileEntry {
    fn new(id: FileVersionId, path: &[u8], e_tag: &str, size: u64) -> Self {
        let tag = e_tag.as_bytes();
        let mut buf = Arc::<[u8]>::new_uninit_slice(path.len() + tag.len());
        let slots = Arc::get_mut(&mut buf).expect("unique allocation");
        for (dst, &src) in slots[..path.len()].iter_mut().zip(path) {
            dst.write(src);
        }
        for (dst, &src) in slots[path.len()..].iter_mut().zip(tag) {
            dst.write(src);
        }
        // SAFETY: Every element in `0..(path.len() + tag.len())` was initialized above.
        let bytes = unsafe { buf.assume_init() };
        Self {
            id,
            size,
            bytes,
            path_len: u16::try_from(path.len()).expect("cacheable path"),
            referenced: AtomicBool::new(false),
        }
    }

    #[inline]
    fn touch(&self) {
        if !self.referenced.load(Ordering::Relaxed) {
            self.referenced.store(true, Ordering::Relaxed);
        }
    }

    fn take_reference(&self) -> bool {
        self.referenced.swap(false, Ordering::Relaxed)
    }

    fn path(&self) -> &[u8] {
        &self.bytes[..self.path_len as usize]
    }

    fn e_tag(&self) -> &str {
        std::str::from_utf8(&self.bytes[self.path_len as usize..]).expect("tag from str")
    }

    #[inline]
    fn is_version(&self, e_tag: &str, size: u64) -> bool {
        self.size == size && &self.bytes[self.path_len as usize..] == e_tag.as_bytes()
    }

    pub(in crate::cache::storage) fn metadata(&self) -> (&[u8], &str, FileVersion) {
        (
            self.path(),
            self.e_tag(),
            FileVersion::named(self.id, self.size).expect("cacheable size"),
        )
    }
}

struct ProvisionalEntry {
    entry: FileEntry,
    refs: usize,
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

    #[cfg(all(test, feature = "object-store"))]
    fn write_admission_tracks(&self) -> usize {
        self.admissions.track_count()
    }

    #[cfg(feature = "object-store")]
    fn begin_write(&mut self, path: &[u8]) -> u64 {
        self.admissions.begin(path)
    }

    #[cfg(feature = "object-store")]
    fn cancel_write(&mut self, path: &[u8]) {
        self.admissions.cancel(path);
    }

    #[cfg(feature = "object-store")]
    fn complete_write(&mut self, path: &[u8], ticket: u64) -> Option<RetiredVersions> {
        if !self.admissions.complete(path, ticket) {
            return None;
        }
        let mut retired = RetiredVersions::default();
        self.forget_with(path, PathRetirement::All, |id| retired.push(id));
        Some(retired)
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
        mint_id: impl FnOnce() -> Option<FileVersionId>,
    ) -> Result<FileVersionId, UncacheableObject> {
        if let Some(entries) = self.entries.get_mut(path) {
            if let Some(staged) = entries.iter_mut().find(|e| e.entry.is_version(e_tag, size)) {
                staged.refs += 1;
                return Ok(staged.entry.id);
            }
            if entries.len() >= Self::MAX_VERSIONS_PER_PATH {
                return Err(UncacheableObject::ProvisionalTableFull);
            }
            let id = mint_id().ok_or(UncacheableObject::VersionIdsExhausted)?;
            entries.push(ProvisionalEntry {
                entry: FileEntry::new(id, path, e_tag, size),
                refs: 1,
            });
            return Ok(id);
        }
        if self.entries.len() >= self.max_paths {
            return Err(UncacheableObject::ProvisionalTableFull);
        }
        let id = mint_id().ok_or(UncacheableObject::VersionIdsExhausted)?;
        self.entries.insert(
            path.into(),
            vec![ProvisionalEntry {
                entry: FileEntry::new(id, path, e_tag, size),
                refs: 1,
            }],
        );
        Ok(id)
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

    fn retire_matching(
        &mut self,
        path: &[u8],
        mut matches: impl FnMut(&FileEntry) -> bool,
        mut on_retired: impl FnMut(FileVersionId),
    ) {
        self.note_mutation(path);
        self.update_path(path, |entries| {
            entries.retain(|staged| {
                let drop_it = matches(&staged.entry);
                if drop_it {
                    on_retired(staged.entry.id);
                }
                !drop_it
            });
        });
    }

    fn forget_with(
        &mut self,
        path: &[u8],
        scope: PathRetirement<'_>,
        on_retired: impl FnMut(FileVersionId),
    ) {
        self.retire_matching(path, |entry| scope.matches(entry), on_retired);
    }

    fn retire_before(
        &mut self,
        path: &[u8],
        newer_id: FileVersionId,
        on_retired: impl FnMut(FileVersionId),
    ) {
        self.retire_matching(path, |entry| entry.id < newer_id, on_retired);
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
    paths: BoundedPathMap<FileEntry, (), LiveVersionIds>,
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

    pub(in crate::cache::storage) fn with_capacity(max_paths: NonZeroUsize) -> Self {
        Self {
            paths: BoundedPathMap::with_index(max_paths, LiveVersionIds::new()),
            provisional: Mutex::new(ProvisionalVersions::with_capacity(max_paths.get())),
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

    pub(in crate::cache::storage) fn contains_id(&self, id: FileVersionId) -> bool {
        self.paths.contains_id(id.get())
    }

    pub(in crate::cache::storage) fn version_meta(&self, id: FileVersionId) -> Option<FileEntry> {
        self.paths.get_by_id(id.get())
    }

    /// The log lock protects the persisted identity until both indexes publish it.
    pub(in crate::cache::storage) fn adopt(
        &self,
        path: &[u8],
        e_tag: &str,
        version: FileVersion,
    ) -> Option<FileVersion> {
        let _provisional = self.lock_provisional();
        self.paths
            .get_or_replace_with(
                path,
                |existing| {
                    Some(
                        existing
                            .is_version(e_tag, version.size())
                            .then_some(version),
                    )
                },
                || {
                    (
                        FileEntry::new(version.id(), path, e_tag, version.size()),
                        Some(version),
                    )
                },
            )
            .0
    }

    #[inline]
    pub(in crate::cache::storage) fn find_with_hint(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        hint: Option<&VersionHint>,
    ) -> Option<FileVersion> {
        let Some(hint) = hint else {
            return self.find(path, e_tag, size);
        };
        let unpacked = hint.load_unpacked();
        if let Some((raw, id, seen_pass)) = unpacked {
            crate::io::sync::cooperative_yield();
            let pass_tag = self.paths.pass_tag();
            if seen_pass == pass_tag {
                if self.contains_id(id) {
                    return FileVersion::named(id, size);
                }
            } else if self.paths.touch_id(id.get()) {
                hint.record_touch(raw, id, pass_tag);
                return FileVersion::named(id, size);
            }
        }
        let found = self.find(path, e_tag, size);
        hint.refresh(unpacked.map(|(_, id, _)| id), found);
        found
    }

    #[cfg(any(test, feature = "__fuzz"))]
    pub(in crate::cache::storage) fn check_at_rest(&self) -> Result<(), String> {
        let mut expected = Vec::new();
        self.paths
            .for_each_value(|entry| expected.push((entry.id.get(), entry.clone())));
        expected.sort_unstable_by_key(|(id, _)| *id);
        let actual = self.paths.id_entries();
        fn metadata((key, entry): &(u64, FileEntry)) -> (u64, (&[u8], &str, FileVersion)) {
            (*key, entry.metadata())
        }
        if !expected
            .iter()
            .map(metadata)
            .eq(actual.iter().map(metadata))
        {
            return Err(format!(
                "path IDs {expected:?} differ from live IDs {actual:?}"
            ));
        }
        Ok(())
    }

    /// The version `path` holds at `e_tag` and `size`, if the cache knows it.
    pub(in crate::cache::storage) fn find(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        let id = self.paths.read(path, |entry| {
            entry.is_version(e_tag, size).then_some(entry.id)
        })??;
        FileVersion::named(id, size)
    }

    /// Names `path` at `(e_tag, size)` for a committed write, coalescing with any matching
    /// in-flight provisional read while returning superseded committed and provisional
    /// `FileVersionId`s so their blocks and disk log entries can be retired immediately
    /// (including when `FileVersionId`s are exhausted).
    pub(in crate::cache::storage) fn name_for_write(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> (
        Result<(FileVersion, WriteNaming), UncacheableObject>,
        RetiredVersions,
    ) {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        let mut provisional = self.lock_provisional();
        let mut retired = RetiredVersions::default();
        let reused = provisional.take(path, |e| e.is_version(e_tag, size));
        provisional.forget_with(path, PathRetirement::ExceptVersion { e_tag, size }, |id| {
            retired.push(id);
        });
        if let Some(version) = self.find(path, e_tag, size) {
            if let Some(unused) = reused {
                retired.push(unused.id);
            }
            return (Ok((version, WriteNaming::Existing)), retired);
        }
        let (entry, naming) = match reused {
            Some(entry) => (entry, WriteNaming::PromotedProvisional),
            None => match self.mint_id() {
                Some(id) => (FileEntry::new(id, path, e_tag, size), WriteNaming::Fresh),
                None => {
                    if let Some(previous) = self.paths.remove(path) {
                        retired.push(previous.id);
                    }
                    return (Err(UncacheableObject::VersionIdsExhausted), retired);
                }
            },
        };
        let id = entry.id;
        let (previous, evicted) = self.paths.insert_with_eviction(path, entry);
        retired.record_eviction(evicted);
        if let Some(previous) = previous {
            retired.push(previous.id);
        }
        drop(provisional);
        let version =
            FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE");
        (Ok((version, naming)), retired)
    }

    #[cfg(all(test, feature = "object-store"))]
    pub(in crate::cache::storage) fn write_admission_tracks(&self) -> usize {
        self.lock_provisional().write_admission_tracks()
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache::storage) fn begin_write_admission(&self, path: &[u8]) -> u64 {
        self.lock_provisional().begin_write(path)
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache::storage) fn cancel_write_admission(&self, path: &[u8]) {
        self.lock_provisional().cancel_write(path);
    }

    /// Allocates a fresh `FileVersionId` for a newly completed write when `ticket` is still
    /// current under `provisional`, replacing any existing `paths` entry in place and retiring
    /// all in-flight provisional entries for `path`. Returns `Some((None, retired))` if
    /// `FileVersionId`s are exhausted so stale versions of `path` still retire cleanly.
    #[cfg(feature = "object-store")]
    pub(in crate::cache::storage) fn replace_for_write(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        ticket: u64,
    ) -> Option<(Option<FileVersion>, RetiredVersions)> {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        let mut provisional = self.lock_provisional();
        let mut retired = provisional.complete_write(path, ticket)?;
        let (version, previous) = match self.mint_id() {
            Some(id) => {
                let (prev, evicted) = self
                    .paths
                    .insert_with_eviction(path, FileEntry::new(id, path, e_tag, size));
                retired.record_eviction(evicted);
                let ver = FileVersion::named(id, size)
                    .expect("size checked against FileVersion::MAX_SIZE");
                (Some(ver), prev)
            }
            None => (None, self.paths.remove(path)),
        };
        drop(provisional);
        if let Some(previous) = previous {
            retired.push(previous.id);
        }
        Some((version, retired))
    }

    /// Resolves a read without replacing an existing committed version in `paths`: if `(e_tag,
    /// size)` is not yet committed, stages a shared provisional `FileVersionId` (returning
    /// `Ok((version, true))`) so concurrent cold misses on the same version coalesce in `InFlight`
    /// while failed `Precondition` reads leave any live committed version untouched.
    pub(in crate::cache::storage) fn stage_read(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Result<(FileVersion, bool), UncacheableObject> {
        assert!(
            size <= FileVersion::MAX_SIZE,
            "size {size} exceeds FileVersion::MAX_SIZE; check PathTable::cacheable first"
        );
        let mut provisional = self.lock_provisional();
        if let Some(version) = self.find(path, e_tag, size) {
            return Ok((version, false));
        }
        let id = provisional.stage(path, e_tag, size, || self.mint_id())?;
        drop(provisional);
        let version =
            FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE");
        Ok((version, true))
    }

    /// The first successful fetch publishes its version and retires older competitors.
    pub(in crate::cache::storage) fn commit_provisional(
        &self,
        path: &[u8],
        e_tag: &str,
        version: FileVersion,
    ) -> (bool, RetiredVersions) {
        let mut retired = RetiredVersions::default();
        let mut provisional = self.lock_provisional();
        let Some(taken) = provisional.take(path, |e| {
            e.id == version.id() && e.is_version(e_tag, version.size())
        }) else {
            return (false, retired);
        };
        let (committed, evicted) = self.paths.get_or_replace_with(
            path,
            |stored| {
                if stored.is_version(e_tag, version.size()) || stored.id > version.id() {
                    return Some(false);
                }
                retired.push(stored.id);
                None
            },
            || (taken, true),
        );
        retired.record_eviction(evicted);
        if committed {
            provisional.retire_before(path, version.id(), |id| retired.push(id));
        }
        (committed, retired)
    }

    /// Drops a staged provisional handle that ended without committing (e.g. `412 Precondition` or
    /// cancellation).
    pub(in crate::cache::storage) fn release_provisional(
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
    pub(in crate::cache::storage) fn forget(
        &self,
        path: &[u8],
        scope: PathRetirement<'_>,
    ) -> RetiredVersions {
        let mut retired = RetiredVersions::default();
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
    pub(in crate::cache::storage) fn clear(&self) -> Vec<FileVersionId> {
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

    /// Resolves a test path without a persistence log.
    #[cfg(test)]
    pub(in crate::cache::storage) fn resolve(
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
    pub(in crate::cache::storage) fn name(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> (FileVersion, bool) {
        let (outcome, _) = self.name_for_write(path, e_tag, size);
        let (version, naming) = outcome.unwrap();
        (version, naming.published_now())
    }

    #[cfg(any(unix, feature = "object-store"))]
    pub(in crate::cache::storage) fn known_size(&self, path: &[u8]) -> Option<u64> {
        self.paths.peek(path, |entry| entry.size)
    }

    pub(in crate::cache::storage) fn next_id(&self) -> u64 {
        self.next_id.load(Ordering::Acquire)
    }

    /// Batch-restores persisted versions as the cache opens, before any read resolves a path.
    pub(in crate::cache::storage) fn restore_versions<'a>(
        &self,
        next_id: u64,
        versions: impl ExactSizeIterator<Item = (&'a [u8], &'a str, FileVersion)>,
    ) {
        self.resume_ids_at(next_id);
        self.paths
            .restore_unique(versions.map(|(path, e_tag, version)| {
                (
                    path,
                    FileEntry::new(version.id(), path, e_tag, version.size()),
                )
            }));
    }

    pub(in crate::cache::storage) fn resume_ids_at(&self, next_id: u64) {
        assert!(self.next_id() <= next_id, "ids only grow");
        self.next_id.store(next_id, Ordering::Release);
    }

    /// `AcqRel` pairs with `next_id`'s `Acquire` load so compaction always observes every id
    /// allocated before it computes `compacted.next_id`. Returns `None` once all `2^40`
    /// `FileVersionId`s (`0..FileVersionId::LIMIT`) have been minted so callers degrade to a
    /// cache bypass instead of panicking or advancing `next_id` past `FileVersionId::LIMIT`.
    fn mint_id(&self) -> Option<FileVersionId> {
        let mut id = self.next_id.load(Ordering::Acquire);
        loop {
            if id >= FileVersionId::LIMIT {
                return None;
            }
            match self.next_id.compare_exchange_weak(
                id,
                id + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(FileVersionId::new(id)),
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

    #[test]
    fn hint_tracks_fifo_eviction_and_readmission() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::check(|| {
            let table = PathTable::with_capacity(NonZeroUsize::MIN);
            let hint = VersionHint::new();
            let first = id_of(&table, "p", "a", 1);
            hint.set(first);
            let lookup = || table.find_with_hint(b"p", "a", 1, Some(&hint));
            crate::io::sync::thread::scope(|scope| {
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
            assert_eq!(table.known_size(b"a"), Some(300));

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
            let (outcome_e2, retired_e) = table.name_for_write(b"e", "v2", 200);
            let (named_e2, naming) = outcome_e2.unwrap();
            assert!(naming.has_fresh_id() && named_e2.id() > early_e1.id());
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
    fn provisional_capacity_limits() {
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
        });
    }

    #[test]
    fn mint_id_degrades_gracefully_at_max_file_version_id_without_panicking() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
            let (hit, retired) = table.name_for_write(b"last", "v1", 64);
            assert_eq!(hit, Ok((last, WriteNaming::Existing)));
            assert!(retired.as_slice().is_empty());

            // Subsequent misses and overwrites bypass cleanly without panicking or leaving stale
            // versions behind.
            assert_eq!(
                table.stage_read(b"overflow", "v1", 64),
                Err(UncacheableObject::VersionIdsExhausted)
            );
            let (exhausted, retired) = table.name_for_write(b"last", "v2", 64);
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

    #[test]
    fn retired_versions_deduplicates_across_inline_to_heap_spill() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
