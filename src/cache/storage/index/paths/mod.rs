use std::borrow::Cow;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64 as StdAtomicU64;

use bbtree::BBTreeMap;

use super::file_version::FileVersion;
use crate::cache::CachePath;
use crate::cache::FileVersionId;
use crate::cache::InsertOrAbort;
use crate::cache::bounded_path_map::BoundedPathMap;
use crate::cache::bounded_path_map::Mutation;
#[cfg(target_pointer_width = "64")]
use crate::cache::bounded_path_map::Slot as PathSlot;
use crate::cache::bounded_path_map::SlotIndex;
#[cfg(feature = "object-store")]
use crate::cache::storage::write_admission::AdmissionTickets;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::AtomicUsize;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::cooperative_yield;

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

#[cfg(unix)]
impl<S: AsRef<str>> PathRetirementScope<S> {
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

    pub(in crate::cache) fn within_bounds(&self) -> bool {
        match self {
            Self::All => true,
            Self::OnlyETag(e_tag) | Self::ExceptETag(e_tag) | Self::ExceptVersion { e_tag, .. } => {
                e_tag.as_ref().len() <= PathTable::MAX_ETAG_LEN
            }
        }
    }
}

impl PathRetirement<'_> {
    fn matches(&self, entry: &FileEntry) -> bool {
        self.matches_meta(entry.e_tag(), entry.size)
    }

    pub(in crate::cache) fn matches_meta(&self, tag: &str, bytes: u64) -> bool {
        match self {
            Self::All => true,
            #[cfg(any(unix, test, feature = "object-store"))]
            Self::OnlyETag(e_tag) => tag == *e_tag,
            #[cfg(any(unix, test, feature = "object-store"))]
            Self::ExceptETag(e_tag) => tag != *e_tag,
            Self::ExceptVersion { e_tag, size } => tag != *e_tag || bytes != *size,
        }
    }
}

#[cfg(unix)]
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

type CommittedAdmission<'a> = (
    Result<(FileVersion, bool), UncacheableObject>,
    RetiredVersions,
    Option<Cow<'a, [u8]>>,
);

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
    fn record<R>(&mut self, mutation: Mutation<Arc<FileEntry>, R>) -> Option<R> {
        match mutation {
            Mutation::Reused(result) => return Some(result),
            Mutation::Inserted => {}
            Mutation::Replaced(entry) => self.push(entry.id),
            Mutation::Evicted(entry) => self.evicted = Some(entry.id),
        }
        None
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

#[cfg(not(any(all(loom, test), all(feature = "shuttle", any(test, t4_simulated)))))]
const _: () = assert!(size_of::<VersionHint>() == 8);

impl Clone for VersionHint {
    fn clone(&self) -> Self {
        Self(AtomicU64::new(self.0.load(Ordering::Relaxed)))
    }
}

impl VersionHint {
    const PASS_SHIFT: u32 = 41;
    const ID_MASK: u64 = (1u64 << Self::PASS_SHIFT) - 1;

    #[inline]
    fn pass_tag(pass: u64) -> u32 {
        (pass & (u64::MAX >> Self::PASS_SHIFT)) as u32
    }

    fn touched(id: FileVersionId, pass: u64) -> Self {
        Self(AtomicU64::new(Self::packed(id, Self::pass_tag(pass))))
    }

    fn packed(id: FileVersionId, tag: u32) -> u64 {
        ((tag as u64) << Self::PASS_SHIFT) | (id.get() + 1)
    }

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

    #[inline]
    fn record_touch(&self, expected_raw: u64, id: FileVersionId, pass_tag: u32) {
        let next = Self::packed(id, pass_tag);
        let _ = self
            .0
            .compare_exchange(expected_raw, next, Ordering::Relaxed, Ordering::Relaxed);
    }

    fn refresh(&self, previous: Option<FileVersionId>, found: Option<FileVersion>, tag: u32) {
        if found.is_some() || previous.is_some() {
            let next = found.map_or(0, |version| Self::packed(version.id(), tag));
            self.0.store(next, Ordering::Relaxed);
        }
    }
}

/// The map retires the old ID before it replaces a path. A reader that misses
/// the ID checks the path under its latch. No hint can name a new ID before
/// the path map publishes it.
struct LiveVersionIds {
    entries: BBTreeMap<u64, Arc<FileEntry>>,
    eviction_pass: StdAtomicU64,
    // The eviction callback runs under a tree latch. Shuttle must not yield here.
    has_evicted: AtomicBool,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<Arc<FileEntry>>() == 8);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<PathSlot<Arc<FileEntry>, LiveVersionIds>>() == 16);

impl SlotIndex<Arc<FileEntry>> for LiveVersionIds {
    type Header = u64;
    const SECOND_CHANCE: bool = true;

    #[expect(
        clippy::expect_used,
        reason = "The entry has a single owner until publication."
    )]
    fn on_insert(&self, entry: &mut Arc<FileEntry>, fifo_gen: u64, _: u64) -> u64 {
        // The entry leaves the provisional table before either index shares it.
        Arc::get_mut(entry).expect("unpublished entry").fifo_gen = fifo_gen;
        self.entries
            .insert(entry.id.get(), Arc::clone(entry))
            .or_abort();
        entry.size
    }

    fn fifo_gen(_: &u64, entry: &Arc<FileEntry>) -> u64 {
        entry.fifo_gen
    }

    fn on_remove(&self, entry: &Arc<FileEntry>) {
        self.entries.remove(&entry.id.get());
    }

    fn take_reference(entry: &Arc<FileEntry>) -> bool {
        entry.take_reference()
    }

    fn record_evicted(&self, _: &u64, _: &Arc<FileEntry>, cleared_references: bool) {
        self.has_evicted.store(true, Ordering::Release);
        if cleared_references {
            self.eviction_pass.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[derive(Debug)]
enum IdentityBytes {
    Inline {
        bytes: [u8; Self::CAPACITY],
        len: u8,
    },
    Heap(Box<[u8]>),
}

impl IdentityBytes {
    const CAPACITY: usize = 22;

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The inline capacity fits u8 and cacheable paths fit u16."
    )]
    fn new(path: &[u8], tag: &[u8]) -> Self {
        let len = path.len() + tag.len();
        if len > Self::CAPACITY {
            return Self::Heap([path, tag].concat().into_boxed_slice());
        }
        let mut bytes = [0; Self::CAPACITY];
        bytes[..path.len()].copy_from_slice(path);
        bytes[path.len()..len].copy_from_slice(tag);
        Self::Inline {
            bytes,
            len: len as u8,
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { bytes, len } => &bytes[..*len as usize],
            Self::Heap(bytes) => bytes,
        }
    }
}

/// Both indexes share the identity. Only the eviction queue needs its generation.
#[derive(Debug)]
pub(in crate::cache::storage) struct FileEntry {
    id: FileVersionId,
    size: u64,
    fifo_gen: u64,
    bytes: IdentityBytes,
    path_len: u16,
    // Shuttle atomics can yield under the tree latch. This bit only guides eviction.
    referenced: AtomicBool,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<FileEntry>() == 56);

impl FileEntry {
    #[expect(
        clippy::expect_used,
        reason = "The inline capacity fits u8 and cacheable paths fit u16."
    )]
    fn new(id: FileVersionId, path: &[u8], e_tag: &str, size: u64) -> Arc<Self> {
        Arc::new(Self {
            id,
            size,
            fifo_gen: 0,
            bytes: IdentityBytes::new(path, e_tag.as_bytes()),
            path_len: u16::try_from(path.len()).expect("cacheable path"),
            referenced: AtomicBool::new(false),
        })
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
        &self.bytes.as_slice()[..self.path_len as usize]
    }

    #[expect(
        clippy::expect_used,
        reason = "The entry stores the bytes of a UTF-8 tag."
    )]
    fn e_tag(&self) -> &str {
        std::str::from_utf8(&self.bytes.as_slice()[self.path_len as usize..]).expect("tag from str")
    }

    #[inline]
    fn is_version(&self, e_tag: &str, size: u64) -> bool {
        self.size == size && self.matches_tag(e_tag)
    }

    #[inline]
    fn matches_tag(&self, e_tag: &str) -> bool {
        &self.bytes.as_slice()[self.path_len as usize..] == e_tag.as_bytes()
    }

    #[expect(
        clippy::expect_used,
        reason = "The cache checked the size at insertion."
    )]
    pub(in crate::cache::storage) fn metadata(&self) -> (&[u8], &str, FileVersion) {
        (
            self.path(),
            self.e_tag(),
            FileVersion::named(self.id, self.size).expect("cacheable size"),
        )
    }
}

struct ProvisionalEntry {
    entry: Arc<FileEntry>,
    refs: usize,
}

/// Active in-flight cold misses and owner write-through tickets.
struct ProvisionalVersions {
    entries: HashMap<Box<[u8]>, Vec<ProvisionalEntry>>,
    max_paths: usize,
    // AdmissionTickets hides its keys. Remember every ticket kind, even after it closes.
    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    ticket_kinds: [bool; 2],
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
            #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
            ticket_kinds: [false; 2],
            #[cfg(feature = "object-store")]
            admissions: AdmissionTickets::default(),
        }
    }

    fn path_count(&self) -> usize {
        self.entries.len()
    }

    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[cfg(all(test, feature = "object-store"))]
    fn write_admission_tracks(&self) -> usize {
        self.admissions.track_count()
    }

    #[cfg(feature = "object-store")]
    fn begin_write(&mut self, path: &[u8]) -> u64 {
        #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
        {
            self.ticket_kinds[usize::from(CachePath::is_immutable(path))] = true;
        }
        self.admissions.begin(path)
    }

    #[cfg(feature = "object-store")]
    fn cancel_write(&mut self, path: &[u8]) {
        self.admissions.cancel(path);
    }

    #[cfg(feature = "object-store")]
    fn complete_write(&mut self, path: &[u8], ticket: u64) -> bool {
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

    fn join(&mut self, path: &[u8], e_tag: &str, size: u64) -> Option<FileVersion> {
        let staged = self
            .entries
            .get_mut(path)?
            .iter_mut()
            .find(|e| e.entry.is_version(e_tag, size))?;
        let version = FileVersion::named(staged.entry.id, size)?;
        staged.refs += 1;
        Some(version)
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
        if self.path_count() >= self.max_paths {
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

    fn take(
        &mut self,
        path: &[u8],
        matches: impl Fn(&FileEntry) -> bool,
    ) -> Option<Arc<FileEntry>> {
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

/// A commit takes the entry before it publishes the path. Keep the count
/// nonzero until the path is visible so a bypass cannot miss both tables.
struct ProvisionalGuard<'a> {
    guard: MutexGuard<'a, ProvisionalVersions>,
    provisional_paths: &'a AtomicUsize,
    initial_len: usize,
}

impl Deref for ProvisionalGuard<'_> {
    type Target = ProvisionalVersions;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl DerefMut for ProvisionalGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

impl Drop for ProvisionalGuard<'_> {
    fn drop(&mut self) {
        let len = self.guard.path_count();
        if len != self.initial_len {
            self.provisional_paths.store(len, Ordering::Release);
        }
    }
}

/// Boxed keys: bbtree keeps their bytes out of its nodes, so long paths change no node size.
///
/// Lock order: `PersistenceLog::changes` -> `provisional` -> `BoundedPathMap::eviction`.
pub(in crate::cache) struct PathTable {
    paths: BoundedPathMap<Arc<FileEntry>, LiveVersionIds>,
    provisional: Mutex<ProvisionalVersions>,
    provisional_paths: AtomicUsize,
    next_id: AtomicU64,
    // These flags survive eviction and clear. The log can still name an absent key.
    has_tagged: AtomicBool,
    has_immutable: AtomicBool,
}

impl PathTable {
    /// Object stores' limit.
    pub(in crate::cache) const MAX_PATH_LEN: usize = CachePath::MAX_LEN;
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
            paths: BoundedPathMap::with_index(
                max_paths,
                LiveVersionIds {
                    entries: BBTreeMap::new(),
                    eviction_pass: Default::default(),
                    has_evicted: AtomicBool::new(false),
                },
            ),
            provisional: Mutex::new(ProvisionalVersions::with_capacity(max_paths.get())),
            provisional_paths: AtomicUsize::new(0),
            next_id: AtomicU64::new(0),
            has_tagged: AtomicBool::new(false),
            has_immutable: AtomicBool::new(false),
        }
    }

    pub(in crate::cache) fn capacity(&self) -> NonZeroUsize {
        self.paths.capacity()
    }

    pub(in crate::cache) fn len(&self) -> usize {
        self.paths.len()
    }

    pub(in crate::cache::storage) fn contains_id(&self, id: FileVersionId) -> bool {
        self.paths.index().entries.contains_key(&id.get())
    }

    pub(in crate::cache::storage) fn version_meta(
        &self,
        id: FileVersionId,
    ) -> Option<Arc<FileEntry>> {
        self.paths
            .index()
            .entries
            .read(&id.get(), |_, entry| Arc::clone(entry))
    }

    /// A joined read can still hold a provisional lease. Revoke only this ID,
    /// even if a new write already reused the same path and tag.
    pub(in crate::cache::storage) fn forget_version(
        &self,
        id: FileVersionId,
        provisional_path: Option<&[u8]>,
    ) {
        let mut staged = self.lock_provisional();
        if let Some(path) = provisional_path {
            staged.take(path, |entry| entry.id == id);
        }
        if let Some(entry) = self.version_meta(id) {
            self.paths
                .remove_if(entry.path(), |current| current.id == id);
        }
    }

    /// The log lock protects the persisted identity until both indexes publish it.
    pub(in crate::cache::storage) fn adopt(
        &self,
        path: &[u8],
        e_tag: &str,
        version: FileVersion,
    ) -> Option<(FileVersion, Option<FileVersionId>)> {
        let _provisional = self.lock_provisional();
        self.note_kind(path);
        match self.paths.mutate(
            path,
            |size, entry| Some(Self::match_version(*size, entry, e_tag, version.size())),
            |_| {
                let entry = FileEntry::new(version.id(), path, e_tag, version.size());
                entry.touch();
                entry
            },
        ) {
            Mutation::Reused(found) => found.map(|current| (current, None)),
            Mutation::Inserted => Some((version, None)),
            Mutation::Evicted(old) => Some((version, Some(old.id))),
            Mutation::Replaced(_) => unreachable!("adoption preserves an existing path"),
        }
    }

    #[inline]
    fn eviction_pass(&self) -> u64 {
        self.paths.index().eviction_pass.load(Ordering::Relaxed)
    }

    /// The caller still holds the changes lock from the write.
    pub(in crate::cache::storage) fn write_hint(&self, version: FileVersion) -> VersionHint {
        VersionHint::touched(version.id(), self.eviction_pass())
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
        // Sample before the touch. A concurrent sweep can only make the stamp stale.
        let pass_tag = VersionHint::pass_tag(self.eviction_pass());
        if let Some((raw, id, seen_pass)) = unpacked {
            cooperative_yield();
            if seen_pass == pass_tag {
                if self.contains_id(id) {
                    return FileVersion::named(id, size);
                }
            } else if self
                .paths
                .index()
                .entries
                .read(&id.get(), |_, entry| entry.touch())
                .is_some()
            {
                hint.record_touch(raw, id, pass_tag);
                return FileVersion::named(id, size);
            }
        }
        let found = self.find(path, e_tag, size);
        hint.refresh(unpacked.map(|(_, id, _)| id), found, pass_tag);
        found
    }

    /// A read that its caller dropped can still hold its staged version in a fetch or a session.
    #[cfg(any(
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    pub(in crate::cache::storage) fn has_provisional_reads(&self) -> bool {
        !self.lock_provisional().is_empty()
    }

    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    pub(in crate::cache::storage) fn check_at_rest(&self) -> Result<usize, String> {
        let provisional = self.lock_provisional();
        if provisional.path_count() != self.provisional_paths.load(Ordering::Acquire) {
            return Err("provisional path count differs from the staged paths".into());
        }
        let mut expected = Vec::new();
        self.paths.for_each_slot(|size, entry| {
            expected.push((entry.id.get(), *size, Arc::clone(entry)));
        });
        for immutable in [false, true] {
            if self.kind_flag(immutable).load(Ordering::Acquire) {
                continue;
            }
            let kind_matches = |path: &[u8]| CachePath::is_immutable(path) == immutable;
            if provisional.ticket_kinds[usize::from(immutable)]
                || provisional.entries.keys().any(|path| kind_matches(path))
                || expected
                    .iter()
                    .any(|(_, _, entry)| kind_matches(entry.path()))
            {
                let kind = if immutable { "immutable" } else { "tagged" };
                return Err(format!("the table lacks the flag for {kind} keys"));
            }
        }
        drop(provisional);
        expected.sort_unstable_by_key(|(id, ..)| *id);
        let mut actual = Vec::new();
        self.paths.index().entries.scan::<u64, ()>(.., |id, entry| {
            actual.push((*id, Arc::clone(entry)));
            std::ops::ControlFlow::Continue(())
        });
        let same = expected.len() == actual.len()
            && expected
                .iter()
                .zip(&actual)
                .all(|((k1, size, a), (k2, b))| k1 == k2 && *size == b.size && Arc::ptr_eq(a, b));
        if !same {
            return Err(format!(
                "path IDs {expected:?} differ from live IDs {actual:?}"
            ));
        }
        Ok(expected.len())
    }

    /// Only capacity eviction or replay overflow can leave a live path solely in the log.
    pub(in crate::cache::storage) fn has_evicted(&self) -> bool {
        self.paths.index().has_evicted.load(Ordering::Acquire)
    }

    pub(in crate::cache::storage) fn has_provisional(&self) -> bool {
        self.provisional_paths.load(Ordering::Acquire) != 0
    }

    /// A bypass can lease an existing fill but cannot stage a new version.
    pub(in crate::cache::storage) fn join_provisional(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
        had_provisional: bool,
    ) -> Option<(FileVersion, bool)> {
        if !had_provisional && !self.has_provisional() {
            return None;
        }
        let mut provisional = self.lock_provisional();
        // The fill can commit before this read acquires the lock.
        if let Some(version) = self.find(path, e_tag, size) {
            return Some((version, false));
        }
        provisional
            .join(path, e_tag, size)
            .map(|version| (version, true))
    }

    /// The version `path` holds at `e_tag` and `size`, if the cache knows it.
    pub(in crate::cache::storage) fn find(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        self.paths.peek(path, |stored_size, entry| {
            Self::match_version(*stored_size, entry, e_tag, size)
        })?
    }

    #[inline]
    fn match_version(
        stored_size: u64,
        entry: &Arc<FileEntry>,
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        if stored_size != size || !entry.matches_tag(e_tag) {
            return None;
        }
        entry.touch();
        FileVersion::named(entry.id, size)
    }

    #[cfg(all(test, feature = "object-store"))]
    pub(in crate::cache::storage) fn write_admission_tracks(&self) -> usize {
        self.lock_provisional().write_admission_tracks()
    }

    #[cfg(feature = "object-store")]
    pub(in crate::cache::storage) fn begin_write_admission(&self, path: &[u8]) -> u64 {
        let mut provisional = self.lock_provisional();
        // An opposite write must fence the ticket even before it names a version.
        self.note_kind(path);
        provisional.begin_write(path)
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
        let mut provisional = self.lock_provisional();
        if !provisional.complete_write(path, ticket) {
            return None;
        }
        let mut retired = RetiredVersions::default();
        let version = self.publish_locked(&mut provisional, path, e_tag, size, false, &mut retired);
        Some((version.map(|(version, _)| version), retired))
    }

    fn kind_flag(&self, immutable: bool) -> &AtomicBool {
        if immutable {
            &self.has_immutable
        } else {
            &self.has_tagged
        }
    }

    fn note_kind(&self, path: &[u8]) {
        let seen = self.kind_flag(CachePath::is_immutable(path));
        if !seen.load(Ordering::Relaxed) {
            seen.store(true, Ordering::Release);
        }
    }

    pub(in crate::cache::storage) fn opposite_key_if_seen<'a>(
        &self,
        path: &'a [u8],
    ) -> Option<Cow<'a, [u8]>> {
        if self
            .kind_flag(!CachePath::is_immutable(path))
            .load(Ordering::Acquire)
        {
            CachePath::opposite_key(path)
        } else {
            None
        }
    }

    /// Only a tagged write can reuse a committed or staged identity.
    /// The caller uses the same opposite key for retirement in the log.
    pub(in crate::cache::storage) fn admit_committed<'a>(
        &self,
        path: &'a [u8],
        e_tag: &str,
        size: u64,
        prepared: Option<Cow<'a, [u8]>>,
    ) -> CommittedAdmission<'a> {
        let mut provisional = self.lock_provisional();
        let mut retired = RetiredVersions::default();
        // The first opposite key can appear after the caller checks outside the lock.
        let other = prepared.or_else(|| self.opposite_key_if_seen(path));
        let tagged = !CachePath::is_immutable(path);
        if let Some(key) = other.as_deref() {
            self.forget_locked(&mut provisional, key, PathRetirement::All, &mut retired);
        }
        let version =
            self.publish_locked(&mut provisional, path, e_tag, size, tagged, &mut retired);
        (
            version.ok_or(UncacheableObject::VersionIdsExhausted),
            retired,
            other,
        )
    }

    /// Only a newly allocated ID has no previous block claims.
    #[expect(
        clippy::expect_used,
        reason = "The provisional lock excludes other ID allocations."
    )]
    fn publish_locked(
        &self,
        provisional: &mut ProvisionalVersions,
        path: &[u8],
        e_tag: &str,
        size: u64,
        reuse_matching: bool,
        retired: &mut RetiredVersions,
    ) -> Option<(FileVersion, bool)> {
        assert!(size <= FileVersion::MAX_SIZE);
        self.note_kind(path);
        let mut staged = if reuse_matching {
            provisional.forget_with(path, PathRetirement::ExceptVersion { e_tag, size }, |id| {
                retired.push(id)
            });
            provisional.take(path, |entry| entry.is_version(e_tag, size))
        } else {
            provisional.forget_with(path, PathRetirement::All, |id| retired.push(id));
            None
        };
        let reuse = |stored_size: &u64, entry: &Arc<FileEntry>| {
            if reuse_matching {
                Self::match_version(*stored_size, entry, e_tag, size)
            } else {
                None
            }
        };
        // The map requires an infallible constructor. At exhaustion only a hit can survive.
        if staged.is_none() && self.next_id() >= FileVersionId::LIMIT {
            let mut hit = None;
            if let Some(previous) = self.paths.remove_if(path, |entry| {
                hit = reuse(&entry.size, entry);
                hit.is_none()
            }) {
                retired.push(previous.id);
            }
            return hit.map(|version| (version, false));
        }
        let fresh_version = staged.is_none();
        let mut published = None;
        let hit = retired.record(self.paths.mutate(path, reuse, |_| {
            let entry = staged.take().unwrap_or_else(|| {
                FileEntry::new(self.mint_id().expect("available ID"), path, e_tag, size)
            });
            entry.touch();
            published = FileVersion::named(entry.id, size).map(|version| (version, fresh_version));
            entry
        }));
        // Log adoption can restore a committed ID beside an older pending read.
        if let Some(unused) = staged {
            retired.push(unused.id);
        }
        hit.map(|version| (version, false)).or(published)
    }

    /// Resolves a read without replacing an existing committed version in `paths`: if `(e_tag,
    /// size)` is not yet committed, stages a shared provisional `FileVersionId` (returning
    /// `Ok((version, true))`) so concurrent cold misses on the same version coalesce in `InFlight`
    /// while failed `Precondition` reads leave any live committed version untouched.
    #[expect(
        clippy::expect_used,
        reason = "The caller checked the file size limit."
    )]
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
        self.note_kind(path);
        let id = provisional.stage(path, e_tag, size, || self.mint_id())?;
        drop(provisional);
        let version =
            FileVersion::named(id, size).expect("size checked against FileVersion::MAX_SIZE");
        Ok((version, true))
    }

    /// The first admitted block that settles publishes its version and retires older competitors.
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
        let committed = retired
            .record(self.paths.mutate(
                path,
                |size, stored| {
                    (Self::match_version(*size, stored, e_tag, version.size()).is_some()
                        || stored.id > version.id())
                    .then_some(())
                },
                |_| taken,
            ))
            .is_none();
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

    /// An uncached write invalidates both keys before any new read can stage a version.
    pub(in crate::cache::storage) fn forget_committed(
        &self,
        path: &[u8],
        other: Option<&[u8]>,
    ) -> RetiredVersions {
        let mut retired = RetiredVersions::default();
        let mut provisional = self.lock_provisional();
        for key in other.into_iter().chain([path]) {
            self.forget_locked(&mut provisional, key, PathRetirement::All, &mut retired);
        }
        retired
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
        self.forget_locked(&mut self.lock_provisional(), path, scope, &mut retired);
        retired
    }

    fn forget_locked(
        &self,
        provisional: &mut ProvisionalVersions,
        path: &[u8],
        scope: PathRetirement<'_>,
        retired: &mut RetiredVersions,
    ) {
        let removed = match scope {
            PathRetirement::All => self.paths.remove(path),
            _ => self.paths.remove_if(path, |entry| scope.matches(entry)),
        };
        provisional.forget_with(path, scope, |id| retired.push(id));
        if let Some(removed) = removed {
            retired.push(removed.id);
        }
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

    fn lock_provisional(&self) -> ProvisionalGuard<'_> {
        let guard = self
            .provisional
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ProvisionalGuard {
            initial_len: guard.path_count(),
            guard,
            provisional_paths: &self.provisional_paths,
        }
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
        let (version, staged) = self.stage_read(path, e_tag, size)?;
        if staged {
            self.commit_provisional(path, e_tag, version);
        }
        Ok(version)
    }

    #[cfg(test)]
    pub(in crate::cache::storage) fn name(
        &self,
        path: &[u8],
        e_tag: &str,
        size: u64,
    ) -> (FileVersion, RetiredVersions) {
        let (version, retired, _) =
            self.admit_committed(path, e_tag, size, self.opposite_key_if_seen(path));
        (version.unwrap().0, retired)
    }

    pub(in crate::cache::storage) fn known_size(
        &self,
        path: &[u8],
        e_tag: Option<&str>,
    ) -> Option<u64> {
        self.paths
            .peek(path, |size, entry| {
                e_tag
                    .is_none_or(|tag| entry.matches_tag(tag))
                    .then_some(*size)
            })
            .flatten()
    }

    pub(in crate::cache::storage) fn next_id(&self) -> u64 {
        self.next_id.load(Ordering::Acquire)
    }

    /// Batch-restores persisted versions as the cache opens, before any read resolves a path.
    pub(in crate::cache::storage) fn restore_versions<'a>(
        &self,
        next_id: u64,
        versions: impl ExactSizeIterator<Item = (&'a [u8], &'a str, FileVersion)> + Clone,
    ) {
        let _provisional = self.lock_provisional();
        self.resume_ids_at(next_id);
        if versions.len() > self.capacity().get() {
            self.paths
                .index()
                .has_evicted
                .store(true, Ordering::Release);
        }
        // Observe even the overflow prefix that restore_unique skips in release builds.
        for (path, ..) in versions.clone() {
            self.note_kind(path);
        }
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
mod tests;
