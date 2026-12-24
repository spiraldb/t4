use std::collections::HashMap;
use std::fmt;
use std::mem::discriminant;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{OnceLock, PoisonError, Weak};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{BoxStream, Stream, StreamExt};
use object_store::path::Path;
use object_store::{Attributes, GetOptions, GetResult, GetResultPayload, ObjectMeta, PutResult};
#[cfg(verus_only)]
use vstd::prelude::*;

use super::write_staging::StagedWrite;
use crate::cache::bounded_path_map::ObservedPathMap;
use crate::cache::cache_stores::CacheStore;
use crate::cache::storage::{AdmissionTickets, FileVersion, PathRetirement};
use crate::io::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use crate::io::sync::{Arc, Mutex, MutexGuard};

/// What one answer of the store told of a file.
#[derive(Debug)]
pub(super) struct KnownFile {
    meta: ObjectMeta,
    /// `None` from a listing, which doesn't tell them.
    attributes: Option<Attributes>,
    /// What a GET for this one's readers told, if more or other than this. Not a `KnownFile`: each
    /// would hold the next, and the first reader's handle all of them.
    later: OnceLock<(ObjectMeta, Attributes)>,
    /// Non-zero monotonic observation generation while this version is currently the live
    /// `Verified` entry in `KnownFiles::metas` (cleared to `0` on replacement, removal, or FIFO
    /// eviction), enabling shared-read-only L1 checks without `BBTreeMap` leaf-latch contention.
    verified_obs: AtomicU64,
}

impl KnownFile {
    pub(super) fn told_by(location: &Path, answer: &GetResult) -> Self {
        let location = location.clone();
        Self {
            meta: ObjectMeta {
                location,
                ..answer.meta.clone()
            },
            attributes: Some(answer.attributes.clone()),
            later: OnceLock::new(),
            verified_obs: AtomicU64::new(0),
        }
    }

    #[inline]
    pub(super) fn meta(&self) -> &ObjectMeta {
        &self.meta
    }

    #[inline]
    pub(super) fn attributes(&self) -> Option<&Attributes> {
        self.attributes.as_ref()
    }

    #[inline]
    pub(super) fn is_live_verified(&self) -> bool {
        self.verified_obs.load(Ordering::Acquire) != 0 && self.meta.e_tag.is_some()
    }

    fn live_observation(&self) -> u64 {
        self.verified_obs.load(Ordering::Acquire)
    }

    fn meta_matches_answer(meta: &ObjectMeta, location: &Path, answer: &GetResult) -> bool {
        meta.location == *location
            && meta.last_modified == answer.meta.last_modified
            && meta.size == answer.meta.size
            && meta.e_tag == answer.meta.e_tag
            && meta.version == answer.meta.version
    }

    fn tells_as_much(&self, told: &Self) -> bool {
        self.meta == told.meta && (told.attributes.is_none() || self.attributes == told.attributes)
    }

    pub(super) fn tells_as_much_as_answer(&self, location: &Path, answer: &GetResult) -> bool {
        Self::meta_matches_answer(&self.meta, location, answer)
            && self.attributes.as_ref() == Some(&answer.attributes)
    }

    fn already_captured_answer(&self, answer: &GetResult) -> bool {
        if self.tells_as_much_as_answer(&self.meta.location, answer) {
            return true;
        }
        self.later.get().is_some_and(|(meta, attrs)| {
            Self::meta_matches_answer(meta, &self.meta.location, answer)
                && attrs == &answer.attributes
        })
    }

    pub(super) fn record_later_answer(&self, answer: &GetResult) {
        if self.later.get().is_none() && !self.tells_as_much_as_answer(&self.meta.location, answer)
        {
            let meta = ObjectMeta {
                location: self.meta.location.clone(),
                ..answer.meta.clone()
            };
            let _ = self.later.set((meta, answer.attributes.clone()));
        }
    }

    /// False without an e_tag: nothing tells then.
    pub(super) fn has_bytes_of(&self, meta: &ObjectMeta) -> bool {
        meta.e_tag.is_some() && self.meta.e_tag == meta.e_tag && self.meta.size == meta.size
    }

    pub(super) fn answer_has_bytes_of(answer: &GetResult, meta: &ObjectMeta) -> bool {
        meta.e_tag.is_some() && answer.meta.e_tag == meta.e_tag && answer.meta.size == meta.size
    }
}

impl From<ObjectMeta> for KnownFile {
    fn from(meta: ObjectMeta) -> Self {
        Self {
            meta,
            attributes: None,
            later: OnceLock::new(),
            verified_obs: AtomicU64::new(0),
        }
    }
}

enum KnownEntry {
    /// Store-verified metadata (`HEAD`, `LIST`, or `GET` response).
    Verified {
        file: Arc<KnownFile>,
        /// An earlier matching `open_listed` or former `Verified` file whose `verified_obs`
        /// stays live across refreshes with the same `(e_tag, size)`.
        listed: Option<Arc<KnownFile>>,
        /// Set on insertion or access; cleared during periodic FIFO sweep before eviction.
        live: bool,
    },
    /// Caller-supplied metadata from `open_listed`: satisfies HEAD-free `If-Match` reads on
    /// unwritten paths while requiring `HEAD` for ordinary `open`, `head`, and unconditional
    /// `get_opts`.
    Listed(Arc<KnownFile>),
}

impl KnownEntry {
    fn live_files(&self) -> Option<(Arc<KnownFile>, Option<Arc<KnownFile>>)> {
        match self {
            Self::Verified { file, listed, .. } => Some((Arc::clone(file), listed.clone())),
            Self::Listed(_) => None,
        }
    }

    fn set_live_observation(&self, observed_gen: u64) {
        if let Self::Verified { file, listed, .. } = self {
            file.verified_obs.store(observed_gen, Ordering::Release);
            if let Some(listed) = listed {
                listed.verified_obs.store(observed_gen, Ordering::Release);
            }
        }
    }

    fn tells_nothing_new(&self, matches: impl FnOnce(&KnownFile) -> bool) -> bool {
        matches!(self, Self::Verified { file, .. } if matches(file))
    }

    /// Clears `verified_obs` once on any file not carried forward into the replacement entry.
    fn clear_displaced(&mut self, retained: Option<*const KnownFile>) {
        if let Self::Verified { file, listed, live } = self
            && std::mem::replace(live, false)
        {
            if Some(Arc::as_ptr(file)) != retained {
                file.verified_obs.store(0, Ordering::Release);
            }
            if let Some(listed) = listed
                && Some(Arc::as_ptr(listed)) != retained
            {
                listed.verified_obs.store(0, Ordering::Release);
            }
        }
    }

    fn file(&self) -> &Arc<KnownFile> {
        match self {
            Self::Verified { file, .. } | Self::Listed(file) => file,
        }
    }

    fn e_tag(&self) -> Option<&str> {
        self.file().meta.e_tag.as_deref()
    }
}

impl Drop for KnownEntry {
    fn drop(&mut self) {
        self.clear_displaced(None);
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy)]
enum BeforeSlot {
    Probed(Option<u64>),
    Listing,
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy)]
pub(super) struct KnownBeforeSnapshot {
    slot: BeforeSlot,
    epoch: u64,
    observation: u64,
}

#[cfg_attr(verus_only, verus_verify)]
impl KnownBeforeSnapshot {
    #[cfg_attr(verus_only, verus_spec(b =>
        ensures b.slot == BeforeSlot::Listing, b.epoch == epoch, b.observation == observation,
    ))]
    fn capture_before_listing(epoch: u64, observation: u64) -> Self {
        Self {
            slot: BeforeSlot::Listing,
            epoch,
            observation,
        }
    }

    #[cfg_attr(verus_only, verus_spec(b =>
        ensures b.slot == BeforeSlot::Probed(slot), b.epoch == self.epoch,
            b.observation == self.observation,
    ))]
    fn capture_before_probe(self, slot: Option<u64>) -> Self {
        Self {
            slot: BeforeSlot::Probed(slot),
            ..self
        }
    }
}

#[cfg_attr(verus_only, verus_verify)]
#[derive(Clone, Copy)]
enum SlotKind {
    Absent,
    Listed,
    Verified,
}

#[cfg_attr(verus_only, verus_verify)]
enum MetasMutation {
    Remove,
    BumpCompatibleObservation { verified: bool },
}

#[cfg_attr(verus_only, verus_verify)]
impl MetasMutation {
    // A cold probe can replace a caller's hint. A compatible store error gives that
    // hint new evidence, so the epoch must fence cold probes too.
    #[cfg_attr(verus_only, verus_spec(advance =>
        ensures advance == self.changes_epoch(),
    ))]
    fn advances_epoch(&self) -> bool {
        !matches!(self, Self::BumpCompatibleObservation { verified: true })
    }

    #[cfg(verus_only)]
    verus_impl! {
        spec fn changes_epoch(&self) -> bool {
            *self != (Self::BumpCompatibleObservation { verified: true })
        }
    }
}

/// One path under the writes lock. The map assigns fresh observations and records
/// the largest observation that FIFO eviction removes.
#[cfg_attr(verus_only, verus_verify)]
struct ObservationFence {
    kind: SlotKind,
    slot_obs: u64,
    epoch: u64,
    current_obs: u64,
    max_evicted_obs: u64,
}

#[cfg_attr(verus_only, verus_verify)]
impl ObservationFence {
    #[cfg_attr(verus_only, verus_spec(keep =>
        ensures keep == self.keeps(*before),
    ))]
    fn decides_to_keep(&self, before: &KnownBeforeSnapshot) -> bool {
        match before.slot {
            BeforeSlot::Probed(Some(obs)) => {
                !matches!(self.kind, SlotKind::Absent) && self.slot_obs == obs
            }
            // A store LIST can refresh an older verified entry. A newer observation wins.
            BeforeSlot::Listing if !matches!(self.kind, SlotKind::Absent) => {
                self.slot_obs <= before.observation
            }
            BeforeSlot::Probed(None) | BeforeSlot::Listing => {
                !matches!(self.kind, SlotKind::Verified)
                    && self.epoch == before.epoch
                    && self.max_evicted_obs <= before.observation
            }
        }
    }

    #[cfg(verus_only)]
    verus_impl! {
        spec fn wf(self) -> bool {
            &&& self.max_evicted_obs <= self.current_obs
            &&& self.slot_obs <= self.current_obs
            &&& (self.kind == SlotKind::Absent <==> self.slot_obs == 0)
        }

        spec fn keeps(self, b: KnownBeforeSnapshot) -> bool {
            let cold = self.epoch == b.epoch && self.max_evicted_obs <= b.observation;
            match b.slot {
                BeforeSlot::Probed(Some(obs)) => self.kind != SlotKind::Absent && self.slot_obs == obs,
                BeforeSlot::Probed(None) => self.kind != SlotKind::Verified && cold,
                BeforeSlot::Listing => if self.kind == SlotKind::Absent { cold }
                    else { self.slot_obs <= b.observation },
            }
        }

        // Only successful installations change the slot. A rejected or duplicate
        // answer leaves it unchanged. Other paths can also advance the global counters.
        spec fn fresh_slot(self, n: Self) -> bool {
            n.slot_obs == n.current_obs && n.current_obs > self.current_obs
        }

        spec fn apply_remember(self, n: Self) -> bool {
            n.kind == SlotKind::Verified && self.fresh_slot(n)
        }

        spec fn apply_remember_listed(self, n: Self) -> bool {
            self.kind != SlotKind::Verified && n.kind == SlotKind::Listed
                && self.fresh_slot(n)
        }

        spec fn apply_bump_compatible(self, n: Self) -> bool {
            let action = MetasMutation::BumpCompatibleObservation {
                verified: self.kind == SlotKind::Verified,
            };
            &&& self.kind != SlotKind::Absent
            &&& n.kind == self.kind
            &&& self.fresh_slot(n)
            &&& (action.changes_epoch() ==> n.epoch > self.epoch)
        }

        spec fn apply_remove(self, n: Self) -> bool {
            &&& n.kind == SlotKind::Absent && n.slot_obs == 0
            &&& (MetasMutation::Remove.changes_epoch() ==> n.epoch > self.epoch)
        }

        spec fn apply_fifo_evict(self, n: Self) -> bool {
            &&& self.kind != SlotKind::Absent
            &&& n.kind == SlotKind::Absent && n.slot_obs == 0
            &&& n.max_evicted_obs >= self.slot_obs
        }

        spec fn contradicts(self, n: Self) -> bool {
            self.apply_remember(n) || self.apply_remove(n) || self.apply_bump_compatible(n)
        }

        // The map publishes the new generation after each insert or bump.
        // As with the map's FIFO identity, generations must not wrap.
        spec fn step(self, n: Self) -> bool {
            &&& n.epoch >= self.epoch
            &&& n.current_obs >= self.current_obs
            &&& n.max_evicted_obs >= self.max_evicted_obs
            &&& n.max_evicted_obs <= self.current_obs
            &&& self.contradicts(n) || self.apply_remember_listed(n) || self.apply_fifo_evict(n)
                || (self.kind == n.kind && self.slot_obs == n.slot_obs)
        }

        spec fn past(self, b: KnownBeforeSnapshot) -> bool {
            &&& b.epoch <= self.epoch
            &&& b.observation <= self.current_obs
            &&& match b.slot {
                BeforeSlot::Probed(Some(obs)) => obs <= self.current_obs,
                BeforeSlot::Probed(None) => self.kind == SlotKind::Verified ==> self.slot_obs > b.observation,
                BeforeSlot::Listing => true,
            }
        }

        // The two global loads can precede the path lookup.
        proof fn lemma_capture(self, b: KnownBeforeSnapshot)
            requires
                self.wf(), b.epoch <= self.epoch, b.observation <= self.current_obs,
                b.slot == BeforeSlot::Listing || b.slot == BeforeSlot::Probed(
                    if self.kind == SlotKind::Absent { None } else { Some(self.slot_obs) }
                ),
            ensures
                self.past(b),
                b.epoch == self.epoch && b.observation == self.current_obs ==> self.keeps(b),
        {}

        // The induction step covers an arbitrary outstanding request, including a LIST.
        proof fn lemma_fence(self, n: Self, b: KnownBeforeSnapshot)
            requires self.wf(), self.past(b), self.step(n),
            ensures
                n.wf(), n.past(b),
                self.contradicts(n) || !self.keeps(b) ==> !n.keeps(b),
        {}
    }
}

/// Lock order invariant: whenever `writes` is held alongside `PersistenceLog`, `PathTable`, or
/// `metas`, `writes` is always acquired first (`writes` -> `PersistenceLog::append` ->
/// `PathTable::provisional` -> `BoundedPathMap::eviction` -> `BBTreeMap` leaf latch).
pub(super) struct KnownFiles {
    metas: ObservedPathMap<KnownEntry>,
    cache_store: Weak<dyn CacheStore>,
    writes: Mutex<AdmissionTickets>,
    /// Number of active `WriteAdmissionGuard`s in flight, modified strictly under `writes`; `0`
    /// lets duplicate metadata answers take the lock-free fast path without missing ticket
    /// revocations.
    active_admissions: AtomicUsize,
    /// A write, removal, or compatible error on a caller hint advances this counter
    /// under `writes`. Cold probes share the counter across all paths.
    epoch: AtomicU64,
}

impl KnownFiles {
    pub(super) fn new(capacity: NonZeroUsize, cache_store: Weak<dyn CacheStore>) -> Self {
        Self {
            metas: ObservedPathMap::new_observed(capacity),
            cache_store,
            writes: Mutex::new(AdmissionTickets::default()),
            active_admissions: AtomicUsize::new(0),
            epoch: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    fn with_capacity(capacity: NonZeroUsize) -> Self {
        Self::new(
            capacity,
            Weak::<crate::cache::cache_stores::InProcessCacheStore>::new(),
        )
    }

    pub(super) fn get(&self, location: &Path) -> Option<Arc<KnownFile>> {
        self.metas
            .read(Self::key(location), |entry| match entry {
                KnownEntry::Verified { file, .. } => Some(Arc::clone(file)),
                KnownEntry::Listed(_) => None,
            })
            .flatten()
    }

    /// `file`, or what the store has told of the same bytes since.
    pub(super) fn refreshed(&self, file: &Arc<KnownFile>) -> Arc<KnownFile> {
        if let Some((meta, attributes)) = file.later.get() {
            return Arc::new(KnownFile {
                meta: meta.clone(),
                attributes: Some(attributes.clone()),
                later: OnceLock::new(),
                verified_obs: AtomicU64::new(0),
            });
        }
        if file.attributes.is_some() {
            return Arc::clone(file);
        }
        self.get(&file.meta.location)
            .filter(|known| known.has_bytes_of(&file.meta))
            .unwrap_or_else(|| Arc::clone(file))
    }

    /// Whether a reader pinned to `meta` may consult `CacheStore`: if `KnownFiles` holds a
    /// `Verified` entry for `meta.location`, it must match `meta` (preventing stale handles from
    /// touching `CacheStore` once a newer version is known).
    pub(super) fn can_read_cache(&self, meta: &ObjectMeta) -> bool {
        self.metas
            .read(Self::key(&meta.location), |entry| match entry {
                KnownEntry::Verified { file, .. } => Some(file.has_bytes_of(meta)),
                KnownEntry::Listed(_) => None,
            })
            .flatten()
            .unwrap_or(true)
    }

    pub(super) fn get_if_match(
        &self,
        location: &Path,
        expected_e_tag: &str,
    ) -> Option<(Arc<KnownFile>, bool)> {
        let key = Self::key(location);
        self.metas
            .read(key, |entry| {
                if entry.e_tag() != Some(expected_e_tag) {
                    return None;
                }
                match entry {
                    KnownEntry::Verified { file, .. } => Some((Arc::clone(file), false)),
                    KnownEntry::Listed(file) => Some((Arc::clone(file), true)),
                }
            })
            .flatten()
    }

    /// To take before a request about `location` is sent. Without the lock, which all readers of a
    /// file would wait for: an epoch or observation read too early only keeps less.
    pub(super) fn before(&self, location: &Path) -> KnownBeforeSnapshot {
        self.before_listing()
            .capture_before_probe(self.metas.observation_of(Self::key(location)))
    }

    pub(super) fn before_for_file(&self, file: &KnownFile) -> KnownBeforeSnapshot {
        let before = self.before_listing();
        let live_obs = file.live_observation();
        let kept_observation = if live_obs != 0 {
            Some(live_obs)
        } else {
            self.metas.observation_of(Self::key(&file.meta.location))
        };
        before.capture_before_probe(kept_observation)
    }

    pub(super) fn before_listing(&self) -> KnownBeforeSnapshot {
        KnownBeforeSnapshot::capture_before_listing(
            self.epoch.load(Ordering::Acquire),
            self.metas.current_observation(),
        )
    }

    pub(super) fn remember_answer_for_file(
        &self,
        file: &KnownFile,
        answer: &GetResult,
        before: &KnownBeforeSnapshot,
    ) {
        if self.active_admissions.load(Ordering::Acquire) == 0
            && file.is_live_verified()
            && file.already_captured_answer(answer)
        {
            return;
        }
        self.remember_answer(&file.meta.location, answer, before);
    }

    pub(super) fn remember_answer(
        &self,
        location: &Path,
        answer: &GetResult,
        before: &KnownBeforeSnapshot,
    ) {
        let key = Self::key(location);
        if self.active_admissions.load(Ordering::Acquire) == 0
            && self.metas.read(key, |entry| {
                entry.tells_nothing_new(|file| file.tells_as_much_as_answer(location, answer))
            }) == Some(true)
        {
            return;
        }
        let told = Arc::new(KnownFile::told_by(location, answer));
        self.remember_slow(&told, before);
    }

    /// A store answer can replace an unchanged slot or an unverified caller hint.
    /// The observation fence rejects late answers after a contradiction or eviction.
    pub(super) fn remember(&self, told: &Arc<KnownFile>, before: &KnownBeforeSnapshot) {
        let key = Self::key(&told.meta.location);
        if self.active_admissions.load(Ordering::Acquire) == 0
            && self.metas.read(key, |entry| {
                entry.tells_nothing_new(|file| file.tells_as_much(told))
            }) == Some(true)
        {
            return;
        }
        self.remember_slow(told, before);
    }

    fn remember_slow(&self, told: &Arc<KnownFile>, before: &KnownBeforeSnapshot) {
        let key = Self::key(&told.meta.location);
        let mut writes = self.lock_writes();
        writes.note_mutation(key);
        let mut installed_file = None;
        let mut promoted_listed = None;
        let current = self.metas.read_with_observation(key, |obs, entry| {
            let kind = match entry {
                KnownEntry::Verified { file, listed, .. } => {
                    let candidate = listed.as_ref().unwrap_or(file);
                    if told.has_bytes_of(&candidate.meta) {
                        promoted_listed = Some(Arc::clone(candidate));
                    }
                    SlotKind::Verified
                }
                KnownEntry::Listed(listed) => {
                    if listed.tells_as_much(told) {
                        installed_file = Some(Arc::clone(listed));
                    } else if told.has_bytes_of(&listed.meta) {
                        promoted_listed = Some(Arc::clone(listed));
                    }
                    SlotKind::Listed
                }
            };
            (
                obs,
                kind,
                entry.tells_nothing_new(|file| file.tells_as_much(told)),
            )
        });
        let (slot_obs, kind, duplicate) = current.unwrap_or((0, SlotKind::Absent, false));
        if duplicate {
            return;
        }
        let fence = ObservationFence {
            kind,
            slot_obs,
            epoch: self.epoch.load(Ordering::Acquire),
            current_obs: self.metas.current_observation(),
            max_evicted_obs: self.metas.max_evicted_observation(),
        };
        debug_assert!(fence.slot_obs <= fence.current_obs);
        if !fence.decides_to_keep(before) {
            return;
        }
        let scope = told
            .meta
            .e_tag
            .as_deref()
            .map_or(PathRetirement::All, |e_tag| PathRetirement::ExceptVersion {
                e_tag,
                size: told.meta.size,
            });
        self.retire_cache_paths(Some((key, scope)));
        let entry = KnownEntry::Verified {
            file: installed_file.unwrap_or_else(|| Arc::clone(told)),
            listed: promoted_listed,
            live: true,
        };
        let previous = self.change_meta(&writes, key, Some(entry));
        drop(writes);
        drop(previous);
    }

    /// Clear the live bit under the write lock. The caller can drop the entry after unlock.
    fn change_meta(
        &self,
        _writes: &AdmissionTickets,
        key: &[u8],
        entry: Option<KnownEntry>,
    ) -> Option<KnownEntry> {
        let retained_listed = match &entry {
            Some(KnownEntry::Verified { listed, .. }) => listed.as_ref().map(Arc::as_ptr),
            Some(KnownEntry::Listed(listed)) => Some(Arc::as_ptr(listed)),
            None => None,
        };
        let mut previous = match entry {
            Some(entry) => self.metas.insert_observed(key, |obs| {
                entry.set_live_observation(obs);
                entry
            }),
            None => self.metas.remove(key),
        };
        if let Some(entry) = &mut previous {
            entry.clear_displaced(retained_listed);
        }
        previous
    }

    pub(super) fn remember_listed(&self, file: Arc<KnownFile>) -> Arc<KnownFile> {
        let writes = self.lock_writes();
        let key = Self::key(&file.meta.location);
        let kept = self.metas.read(key, |entry| match entry {
            KnownEntry::Verified { file: kept, .. } => Some(Arc::clone(kept)),
            // Opened before: a GET may have told its attributes.
            KnownEntry::Listed(kept) if kept.meta == file.meta => Some(Arc::clone(kept)),
            KnownEntry::Listed(_) => None,
        });
        if let Some(kept) = kept.flatten() {
            drop(writes);
            drop(file);
            return kept;
        }
        let previous = self.change_meta(&writes, key, Some(KnownEntry::Listed(Arc::clone(&file))));
        drop(writes);
        drop(previous);
        file
    }

    pub(super) fn begin_write_admission<'a>(
        &'a self,
        location: &'a Path,
    ) -> WriteAdmissionGuard<'a> {
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        let ticket = writes.begin(key);
        let cache_ticket = self
            .cache_store
            .upgrade()
            .and_then(|store| store.begin_write_admission(key).map(|ct| (store, ct)));
        self.active_admissions.fetch_add(1, Ordering::AcqRel);
        drop(writes);
        WriteAdmissionGuard {
            known: self,
            key,
            ticket,
            cache_ticket,
            active: true,
        }
    }

    fn finish_write_admission(
        &self,
        location: &Path,
        cache_store: &Arc<dyn CacheStore>,
        ticket: u64,
        cache_ticket: Option<u64>,
        e_tag: &str,
        size: u64,
    ) -> Option<FileVersion> {
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        let ticket_current = writes.complete(key, ticket);
        let removed = self.change_meta(&writes, key, None);
        let version = match (ticket_current, cache_ticket) {
            (true, Some(ct)) => cache_store.begin_admit_written(key, e_tag, size, Some(ct)),
            (false, Some(_)) => {
                cache_store.cancel_write_admission(key);
                None
            }
            (true, None) if self.cache_store.upgrade().is_none() => {
                cache_store.begin_admit_written(key, e_tag, size, None)
            }
            _ => None,
        };
        if version.is_none() {
            self.retire_cache_paths(Some((key, PathRetirement::All)));
        }
        self.epoch.fetch_add(1, Ordering::Release);
        self.active_admissions.fetch_sub(1, Ordering::Release);
        drop(writes);
        drop(removed);
        version
    }

    fn apply_path_invalidation(
        &self,
        writes: &mut AdmissionTickets,
        key: &[u8],
        metas_action: MetasMutation,
        retirement: Option<PathRetirement<'_>>,
    ) -> Option<KnownEntry> {
        writes.note_mutation(key);
        let removed = match metas_action {
            MetasMutation::Remove => self.change_meta(writes, key, None),
            MetasMutation::BumpCompatibleObservation { .. } => {
                if let Some((obs, Some((file, listed)))) =
                    self.metas.bump_observation(key, KnownEntry::live_files)
                {
                    file.verified_obs.store(obs, Ordering::Release);
                    if let Some(listed) = listed {
                        listed.verified_obs.store(obs, Ordering::Release);
                    }
                }
                None
            }
        };
        if metas_action.advances_epoch() {
            self.epoch.fetch_add(1, Ordering::Release);
        }
        if let Some(scope) = retirement {
            self.retire_cache_paths(Some((key, scope)));
        }
        removed
    }

    fn forget_write(&self, location: &Path, retirement: Option<PathRetirement<'_>>) {
        let mut writes = self.lock_writes();
        let removed = self.apply_path_invalidation(
            &mut writes,
            Self::key(location),
            MetasMutation::Remove,
            retirement,
        );
        drop(writes);
        drop(removed);
    }

    fn forget_in_flight<'p>(&self, clear_all: bool, paths: impl IntoIterator<Item = &'p Path>) {
        let mut writes = self.lock_writes();
        if clear_all {
            writes.note_clear_all();
            self.metas.retain(|_, _| false);
            self.retire_cache_paths(None);
            self.epoch.fetch_add(1, Ordering::Release);
            drop(writes);
        } else {
            let mut removed = Vec::new();
            for path in paths {
                if let Some(entry) = self.apply_path_invalidation(
                    &mut writes,
                    Self::key(path),
                    MetasMutation::Remove,
                    Some(PathRetirement::All),
                ) {
                    removed.push(entry);
                }
            }
            drop(writes);
            drop(removed);
        }
    }

    /// A delete or a missing object invalidates every version of the path.
    pub(super) fn forget_path(&self, location: &Path) {
        self.forget_write(location, Some(PathRetirement::All));
    }

    pub(super) fn single_etag(raw: Option<&str>) -> Option<&str> {
        raw.map(str::trim)
            .filter(|tag| *tag != "*" && !tag.contains(','))
    }

    /// Forgets an entry that shows to be of another version than the store's: of it, a read under
    /// `conditions` wouldn't have failed with `error`. Even when `KnownFiles` already holds a
    /// compatible `Verified` version, advances its observation generation so older in-flight
    /// `HEAD`/`GET` responses cannot install a contradicted version, and retires any rejected
    /// `If-Match` ETag from `PathTable`. Returns `true` if a cache retirement was issued.
    pub(super) fn forget_on_error(
        &self,
        location: &Path,
        conditions: &GetOptions,
        error: &object_store::Error,
    ) -> bool {
        use object_store::Error::{NotFound, NotModified, Precondition};
        if !matches!(
            error,
            NotFound { .. } | NotModified { .. } | Precondition { .. }
        ) {
            return false;
        }
        if matches!(error, NotFound { .. }) {
            self.forget_path(location);
            return true;
        }
        let single_if_match = (conditions.if_unmodified_since.is_none()
            && conditions.if_none_match.is_none()
            && conditions.if_modified_since.is_none())
        .then(|| Self::single_etag(conditions.if_match.as_deref()))
        .flatten();
        let single_if_none_match = (conditions.if_unmodified_since.is_none()
            && conditions.if_match.is_none()
            && conditions.if_modified_since.is_none())
        .then(|| Self::single_etag(conditions.if_none_match.as_deref()))
        .flatten();
        let retirement = match error {
            Precondition { .. } => {
                Some(single_if_match.map_or(PathRetirement::All, PathRetirement::OnlyETag))
            }
            NotModified { .. } => {
                if let Some(matching_tag) = single_if_none_match {
                    Some(PathRetirement::ExceptETag(matching_tag))
                } else if conditions.if_none_match.is_some() {
                    Some(PathRetirement::All)
                } else {
                    None
                }
            }
            _ => Some(PathRetirement::All),
        };
        let key = Self::key(location);
        let mut writes = self.lock_writes();
        let kept_state = self.metas.read(key, |entry| {
            let failed = conditions.check_preconditions(&entry.file().meta).err();
            let stale = failed.map(|failed| discriminant(&failed)) != Some(discriminant(error));
            let is_verified = matches!(entry, KnownEntry::Verified { .. });
            (stale, is_verified, entry.file().meta.e_tag.clone())
        });
        let (metas_action, scope) = match kept_state.as_ref() {
            Some((false, is_verified, entry_tag)) => {
                let except_kept = || {
                    entry_tag
                        .as_deref()
                        .map_or(PathRetirement::All, PathRetirement::ExceptETag)
                };
                let scope = if *is_verified {
                    Some(except_kept())
                } else {
                    retirement
                };
                (
                    MetasMutation::BumpCompatibleObservation {
                        verified: *is_verified,
                    },
                    scope,
                )
            }
            Some((true, _, _)) | None => (
                MetasMutation::Remove,
                Some(retirement.unwrap_or(PathRetirement::All)),
            ),
        };
        let retired = scope.is_some();
        let removed = self.apply_path_invalidation(&mut writes, key, metas_action, scope);
        drop(writes);
        drop(removed);
        retired
    }

    pub(super) fn observe_answer_stream(
        self: &Arc<Self>,
        location: &Path,
        conditions: GetOptions,
        mut answer: GetResult,
    ) -> GetResult {
        if conditions.version.is_none()
            && let GetResultPayload::Stream(stream) = answer.payload
        {
            answer.payload = GetResultPayload::Stream(self.observe_byte_stream(
                location.clone(),
                conditions,
                stream,
            ));
        }
        answer
    }

    pub(super) fn observe_file_stream<'a>(
        &'a self,
        file: &'a KnownFile,
        stream: BoxStream<'static, object_store::Result<Bytes>>,
    ) -> ObservedFileStream<'a> {
        ObservedFileStream {
            stream,
            known: self,
            file,
            syncing: None,
        }
    }

    pub(super) fn observe_byte_stream(
        self: &Arc<Self>,
        location: Path,
        conditions: GetOptions,
        stream: BoxStream<'static, object_store::Result<Bytes>>,
    ) -> BoxStream<'static, object_store::Result<Bytes>> {
        if conditions.version.is_some() {
            return stream;
        }
        let known = Arc::clone(self);
        stream
            .then(move |item| {
                let known = Arc::clone(&known);
                let location = location.clone();
                let conditions = conditions.clone();
                async move {
                    if let Err(ref error) = item
                        && known.forget_on_error(&location, &conditions, error)
                    {
                        known.sync_forgets().await;
                    }
                    item
                }
            })
            .boxed()
    }

    /// A missing path means that every path must retire.
    fn retire_cache_paths(&self, path: Option<(&[u8], PathRetirement<'_>)>) {
        let Some(store) = self.cache_store.upgrade() else {
            return;
        };
        match path {
            Some((key, scope)) => store.forget_path(key, scope),
            None => store.forget_all_paths(),
        }
    }

    pub(super) fn remembering(
        self: &Arc<Self>,
        before: KnownBeforeSnapshot,
        listed: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let known = Arc::clone(self);
        listed
            .inspect(move |listed| {
                if let Ok(meta) = listed {
                    known.remember(&Arc::new(KnownFile::from(meta.clone())), &before);
                }
            })
            .boxed()
    }

    pub(super) async fn sync_forgets(&self) {
        if let Some(store) = self.cache_store.upgrade() {
            store.sync_forgets().await;
        }
    }

    fn lock_writes(&self) -> MutexGuard<'_, AdmissionTickets> {
        self.writes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(all(unix, test))]
    pub(super) fn len(&self) -> usize {
        self.metas.len()
    }

    #[cfg(all(unix, test))]
    pub(super) fn queue_len(&self) -> usize {
        self.metas.queue_len()
    }

    #[cfg(all(unix, test))]
    pub(super) fn capacity(&self) -> usize {
        self.metas.capacity().get()
    }

    fn key(location: &Path) -> &[u8] {
        location.as_ref().as_bytes()
    }
}

impl fmt::Debug for KnownFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KnownFiles").finish_non_exhaustive()
    }
}

/// Retires contradicted `KnownFiles` / `PathTable` entries when a streaming body yields an error,
/// borrowing `&KnownFiles` and `&KnownFile` so concurrent readers neither allocate nor dirty
/// shared `Arc` reference-count cache lines on the `Ok` path.
pub(super) struct ObservedFileStream<'a> {
    stream: BoxStream<'static, object_store::Result<Bytes>>,
    known: &'a KnownFiles,
    file: &'a KnownFile,
    syncing: Option<BoxFuture<'a, object_store::Error>>,
}

impl Stream for ObservedFileStream<'_> {
    type Item = object_store::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if let Some(syncing) = &mut this.syncing {
            return syncing.as_mut().poll(cx).map(|error| {
                this.syncing = None;
                Some(Err(error))
            });
        }
        match this.stream.as_mut().poll_next(cx) {
            Poll::Ready(Some(Err(error))) => {
                let meta = this.file.meta();
                let conditions = GetOptions::new().with_if_match(meta.e_tag.clone());
                if this
                    .known
                    .forget_on_error(&meta.location, &conditions, &error)
                {
                    let known = this.known;
                    let mut fut = Box::pin(async move {
                        known.sync_forgets().await;
                        error
                    });
                    if let Poll::Ready(error) = fut.as_mut().poll(cx) {
                        return Poll::Ready(Some(Err(error)));
                    }
                    this.syncing = Some(fut);
                    return Poll::Pending;
                }
                Poll::Ready(Some(Err(error)))
            }
            other => other,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

/// Forgets on drop, not on success: a write given up on may have landed all the same.
pub(super) struct ForgetOnDrop<'a, const N: usize> {
    known: &'a KnownFiles,
    paths: [&'a Path; N],
    retirement: Option<PathRetirement<'a>>,
    disarmed: bool,
}

impl<'a, const N: usize> ForgetOnDrop<'a, N> {
    pub(super) fn new(known: &'a KnownFiles, paths: [&'a Path; N]) -> Self {
        Self {
            known,
            paths,
            retirement: Some(PathRetirement::All),
            disarmed: false,
        }
    }

    pub(super) fn keep_path_table(&mut self) {
        self.retirement = None;
    }

    pub(super) fn retire_only_etag(&mut self, e_tag: &'a str) {
        self.retirement = Some(PathRetirement::OnlyETag(e_tag));
    }

    pub(super) async fn complete_mutation(
        mut self,
        result: object_store::Result<()>,
    ) -> object_store::Result<()> {
        if matches!(&result, Err(object_store::Error::AlreadyExists { .. })) {
            self.keep_path_table();
            drop(self);
        } else {
            let known = self.known;
            drop(self);
            known.sync_forgets().await;
        }
        result
    }
}

impl<'a> ForgetOnDrop<'a, 1> {
    /// Invalidates `KnownFiles` synchronously before awaiting `admit_written_version` so
    /// cancellation mid-admission can never leave stale metadata behind, while failed writes fall
    /// back to `Drop` invalidation.
    pub(super) async fn complete_staged_write(
        mut self,
        result: object_store::Result<PutResult>,
        staged: Option<StagedWrite>,
        cache_store: Option<Arc<dyn CacheStore>>,
        mut admission: Option<WriteAdmissionGuard<'_>>,
    ) -> object_store::Result<PutResult> {
        if let (Ok(put_result), Some(staged), Some(cache_store), Some(admission)) = (
            &result,
            staged.as_ref(),
            cache_store.as_ref(),
            admission.as_mut(),
        ) && let Some(e_tag) = put_result.e_tag.as_deref()
        {
            self.disarmed = true;
            let (ticket, cache_ticket) = admission.disarm();
            let location = self.paths[0];
            let version = self.known.finish_write_admission(
                location,
                cache_store,
                ticket,
                cache_ticket,
                e_tag,
                staged.total_bytes(),
            );
            drop(self);
            let put_result = result?;
            if let Some(version) = version {
                cache_store
                    .admit_written_version(location.as_ref().as_bytes(), version, staged.pieces())
                    .await;
            }
            return Ok(put_result);
        }
        let known = self.known;
        let should_sync = self.retirement.is_some();
        drop(self);
        if should_sync {
            known.sync_forgets().await;
        }
        result
    }
}

impl<const N: usize> Drop for ForgetOnDrop<'_, N> {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        for path in self.paths {
            self.known.forget_write(path, self.retirement);
        }
    }
}

/// Fences a write-through admission against concurrent or subsequent local or shared-client
/// mutations on the same path (or a global `clear_all`), publishing the `FileVersion` in
/// `PathTable` atomically only while both the `KnownFiles` and `PathTable` tickets remain current.
pub(super) struct WriteAdmissionGuard<'a> {
    known: &'a KnownFiles,
    key: &'a [u8],
    ticket: u64,
    cache_ticket: Option<(Arc<dyn CacheStore>, u64)>,
    active: bool,
}

impl WriteAdmissionGuard<'_> {
    fn disarm(&mut self) -> (u64, Option<u64>) {
        debug_assert!(self.active, "WriteAdmissionGuard disarmed twice");
        self.active = false;
        (self.ticket, self.cache_ticket.take().map(|(_, ct)| ct))
    }
}

impl Drop for WriteAdmissionGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Some((store, _)) = self.cache_ticket.take() {
            store.cancel_write_admission(self.key);
        }
        let mut writes = self.known.lock_writes();
        self.known.active_admissions.fetch_sub(1, Ordering::AcqRel);
        writes.cancel(self.key);
    }
}

/// Bounds in-flight `delete_stream` path tracking while forgetting paths on start, completion,
/// mid-stream error, or early stream drop.
///
/// Lock order: `state` -> `KnownFiles::writes` -> `PersistenceLog::append` ->
/// `PathTable::provisional` -> `BoundedPathMap::eviction`.
pub(super) struct InFlightDeletes {
    known: Arc<KnownFiles>,
    state: Mutex<InFlightDeleteState>,
}

#[derive(Default)]
struct InFlightDeleteState {
    paths: HashMap<Path, usize>,
    pending: usize,
    input_errors: usize,
    overflowed: bool,
}

impl InFlightDeletes {
    /// Above `object_store` S3 `delete_stream`'s `20 * 1,000 = 20,000`-key buffered lookahead so
    /// bulk S3 deletes do not trip `overflowed = true`.
    const MAX_IN_FLIGHT: usize = 32_768;

    fn new(known: &Arc<KnownFiles>) -> Self {
        Self {
            known: Arc::clone(known),
            state: Mutex::new(InFlightDeleteState::default()),
        }
    }

    pub(super) fn wrap_stream(
        known: &Arc<KnownFiles>,
        locations: BoxStream<'static, object_store::Result<Path>>,
        run_delete: impl FnOnce(
            BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let in_flight = Arc::new(Self::new(known));
        let taken = Arc::clone(&in_flight);
        let locations = locations
            .inspect(move |location| match location {
                Ok(path) => taken.started(path),
                Err(_) => taken.failed_input(),
            })
            .boxed();
        let output = DeleteOutputGuard(in_flight);
        run_delete(locations)
            .then(move |item| {
                match &item {
                    Ok(path) => output.0.completed(path),
                    Err(_) => output.0.failed_output(),
                }
                let known = Arc::clone(&output.0.known);
                async move {
                    known.sync_forgets().await;
                    item
                }
            })
            .boxed()
    }

    fn started(&self, path: &Path) {
        let mut state = self.lock_state();
        state.pending += 1;
        if !state.overflowed {
            if let Some(count) = state.paths.get_mut(path) {
                *count += 1;
            } else if state.paths.len() < Self::MAX_IN_FLIGHT {
                state.paths.insert(path.clone(), 1);
            } else {
                state.paths.clear();
                state.paths.shrink_to_fit();
                state.overflowed = true;
            }
        }
        self.known.forget_path(path);
    }

    fn completed(&self, path: &Path) {
        let mut state = self.lock_state();
        if let Some(count) = state.paths.get_mut(path) {
            if *count > 1 {
                *count -= 1;
            } else {
                state.paths.remove(path);
            }
        }
        state.finish_item();
        self.known.forget_path(path);
    }

    fn failed_input(&self) {
        let mut state = self.lock_state();
        state.input_errors += 1;
        self.forget_pending(&state);
    }

    fn failed_output(&self) {
        let mut state = self.lock_state();
        self.forget_pending(&state);
        // The store can forward an input error without a corresponding start.
        if state.input_errors > 0 {
            state.input_errors -= 1;
        } else {
            state.finish_item();
        }
    }

    fn forget_pending(&self, state: &InFlightDeleteState) {
        if state.pending != 0 {
            self.known
                .forget_in_flight(state.overflowed, state.paths.keys());
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, InFlightDeleteState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl InFlightDeleteState {
    fn finish_item(&mut self) {
        self.pending = self.pending.saturating_sub(1);
        if self.pending == 0 {
            self.overflowed = false;
            self.paths.clear();
            if self.paths.capacity() > 64 {
                self.paths.shrink_to_fit();
            }
        }
    }
}

impl Drop for InFlightDeletes {
    fn drop(&mut self) {
        self.forget_pending(&self.lock_state());
    }
}

/// Invalidates outstanding in-flight deletes as soon as the caller drops the output stream, even
/// if the inner store retains the input stream on a background task.
struct DeleteOutputGuard(Arc<InFlightDeletes>);

impl Drop for DeleteOutputGuard {
    fn drop(&mut self) {
        self.0.forget_pending(&self.0.lock_state());
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    fn verified(path: &str) -> Arc<KnownFile> {
        Arc::new(KnownFile::from(ObjectMeta {
            location: Path::from(path),
            size: 16,
            e_tag: Some("v1".to_owned()),
            last_modified: std::time::UNIX_EPOCH.into(),
            version: None,
        }))
    }

    #[test]
    fn cold_probe_can_replace_a_caller_hint_without_a_store_contradiction() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let known = KnownFiles::with_capacity(NonZeroUsize::MIN);
            let answer = verified("cold");
            let path = &answer.meta.location;
            let before = known.before(path);
            let mut hint = answer.meta.clone();
            hint.e_tag = Some("caller".into());
            known.remember_listed(Arc::new(KnownFile::from(hint)));
            known.remember(&answer, &before);
            assert_eq!(known.get(path).unwrap().meta, answer.meta);
        });
    }

    #[test]
    fn in_flight_deletes_bound_memory_and_clear_only_on_overflowed_error_or_drop() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(8).unwrap()));
            let deletes = InFlightDeletes::new(&known);

            // An input error while an earlier valid delete is pending must not poison later clean
            // overflows once that pending delete completes.
            let pre = Path::from("pre");
            deletes.started(&pre);
            deletes.failed_input();
            deletes.failed_output();
            assert_eq!(deletes.lock_state().pending, 1);
            deletes.completed(&pre);
            deletes.started(&pre);
            deletes.failed_output();
            assert_eq!(deletes.lock_state().pending, 0);

            let keep = Path::from("keep");
            known.remember(&verified("keep"), &known.before(&keep));
            let burst = InFlightDeletes::MAX_IN_FLIGHT + 8;
            for i in 0..burst {
                deletes.started(&Path::from(format!("ok/{i}")));
            }
            assert!(deletes.lock_state().paths.is_empty(), "bounded on overflow");
            for i in 0..burst {
                deletes.completed(&Path::from(format!("ok/{i}")));
            }
            drop(deletes);
            assert!(known.get(&keep).is_some(), "clean overflow keeps unrelated");

            let failing = InFlightDeletes::new(&known);
            for i in 0..burst {
                failing.started(&Path::from(format!("err/{i}")));
            }
            let stale_before = known.before(&keep);
            failing.failed_output();
            assert!(known.get(&keep).is_none(), "overflowed error clears metas");
            known.remember(&verified("keep"), &stale_before);
            assert!(
                known.get(&keep).is_none(),
                "cold HEAD started before overflowed error must not install stale entry"
            );
        });
    }

    #[test]
    fn promoted_listed_retains_live_fast_path_across_compatible_refresh_and_oversized_etag_cancels_ticket()
     {
        use std::num::NonZeroU32;
        use std::time::Duration;

        use crate::cache::cache_stores::{InProcessCacheStore, TierSettings};
        use crate::io::file_system::FileSystem;

        crate::io::test_schedule::TestSchedule::once(|| {
            let mut tiers = TierSettings::new(
                FileSystem::default(),
                NonZeroU32::new(2).unwrap(),
                Vec::new(),
                None,
                NonZeroU32::MIN,
                false,
                None,
            );
            let store: Arc<dyn CacheStore> =
                Arc::new(InProcessCacheStore::open(&mut tiers).unwrap());
            let known = KnownFiles::new(NonZeroUsize::new(8).unwrap(), Arc::downgrade(&store));

            // 1. `CR-D-68`: `open_listed` handle promoted to `Verified`, then refreshed by a
            //    listing/GET carrying the same `(e_tag, size)` with a newer `last_modified` must
            //    retain `is_live_verified()` after `remember_slow` drops the displaced entry.
            let path = Path::from("cr-d-68");
            let listed = Arc::new(KnownFile::from(ObjectMeta {
                location: path.clone(),
                size: 512,
                e_tag: Some("same-etag".into()),
                last_modified: std::time::UNIX_EPOCH.into(),
                version: None,
            }));
            let handle_file = known.remember_listed(Arc::clone(&listed));
            assert!(!handle_file.is_live_verified());

            let initial_verified = Arc::new(KnownFile::from(ObjectMeta {
                location: path.clone(),
                size: 512,
                e_tag: Some("same-etag".into()),
                last_modified: std::time::UNIX_EPOCH.into(),
                version: None,
            }));
            let before1 = known.before(&path);
            known.remember(&initial_verified, &before1);
            assert!(
                handle_file.is_live_verified(),
                "listed handle must promote onto live L1 fast path"
            );

            let refreshed_verified = Arc::new(KnownFile::from(ObjectMeta {
                location: path.clone(),
                size: 512,
                e_tag: Some("same-etag".into()),
                last_modified: (std::time::UNIX_EPOCH + Duration::from_secs(60)).into(),
                version: None,
            }));
            let before2 = known.before_listing();
            known.remember(&refreshed_verified, &before2);
            assert!(
                handle_file.is_live_verified(),
                "compatible metadata refresh must not clear promoted listed handle's live marker"
            );

            // 2. Oversized returned ETag during `finish_write_admission` must cancel the cache's
            //    `ProvisionalVersions` ticket rather than leaking an active track across paths.
            let oversized_etag = "x".repeat(crate::cache::storage::PathTable::MAX_ETAG_LEN + 1);
            for idx in 0..3 {
                let p = Path::from(format!("oversized-{idx}"));
                let mut guard = known.begin_write_admission(&p);
                let (ticket, cache_ticket) = guard.disarm();
                assert!(
                    known
                        .finish_write_admission(
                            &p,
                            &store,
                            ticket,
                            cache_ticket,
                            &oversized_etag,
                            64,
                        )
                        .is_none()
                );
            }
            let valid_path = Path::from("valid-after-oversized");
            let mut guard = known.begin_write_admission(&valid_path);
            let (ticket, cache_ticket) = guard.disarm();
            assert!(
                known
                    .finish_write_admission(&valid_path, &store, ticket, cache_ticket, "ok-v1", 64)
                    .is_some()
            );
            assert_eq!(known.active_admissions.load(Ordering::Acquire), 0);
        });
    }

    #[test]
    fn open_listed_retains_live_verified_across_get_opts_attributes_upgrade() {
        use futures_util::stream;
        use object_store::{Attribute, AttributeValue, Extensions};

        crate::io::test_schedule::TestSchedule::once(|| {
            let known = KnownFiles::with_capacity(NonZeroUsize::new(8).unwrap());

            for listed_first in [false, true] {
                let path = Path::from(if listed_first {
                    "listed-before-list"
                } else {
                    "list-before-open-listed"
                });
                let meta = ObjectMeta {
                    location: path.clone(),
                    size: 256,
                    e_tag: Some("etag-v1".into()),
                    last_modified: std::time::UNIX_EPOCH.into(),
                    version: None,
                };

                let before_handle = listed_first
                    .then(|| known.remember_listed(Arc::new(KnownFile::from(meta.clone()))));
                if let Some(handle) = &before_handle {
                    assert!(!handle.is_live_verified());
                }

                // Store `list` installs `Verified` metadata without `Attributes`.
                let before_list = known.before_listing();
                known.remember(&Arc::new(KnownFile::from(meta.clone())), &before_list);

                // `open_listed` after `list` receives the live `Verified` entry.
                let after_handle = known.remember_listed(Arc::new(KnownFile::from(meta.clone())));
                assert!(after_handle.is_live_verified());
                if let Some(handle) = &before_handle {
                    assert!(handle.is_live_verified());
                }

                // Another caller's `get_opts` / `HEAD` upgrades the entry with `Attributes`.
                let mut attributes = Attributes::new();
                attributes.insert(
                    Attribute::ContentType,
                    AttributeValue::from("application/octet-stream"),
                );
                let answer = GetResult {
                    payload: GetResultPayload::Stream(Box::pin(stream::empty())),
                    meta: meta.clone(),
                    range: 0..meta.size,
                    attributes: attributes.clone(),
                    extensions: Extensions::default(),
                };
                let before_get = known.before(&path);
                known.remember_answer(&path, &answer, &before_get);

                assert_eq!(known.get(&path).unwrap().attributes(), Some(&attributes));
                assert!(
                    after_handle.is_live_verified(),
                    "open_listed handle must retain live verified_obs across Attributes upgrade (listed_first={listed_first})"
                );
                if let Some(handle) = &before_handle {
                    assert!(
                        handle.is_live_verified(),
                        "pre-list open_listed handle must retain live verified_obs across Attributes upgrade"
                    );
                }

                // Invalidation still clears `verified_obs` on both the upgraded entry and `listed`.
                known.forget_path(&path);
                assert!(!after_handle.is_live_verified());
                if let Some(handle) = &before_handle {
                    assert!(!handle.is_live_verified());
                }
            }
        });
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_unit_tests {
    use super::*;

    #[test]
    fn listed_if_match_read_concurrent_with_forget_write_never_deadlocks() {
        shuttle::check_dfs(
            || {
                let files = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(1).unwrap()));
                let meta = |path: &str| {
                    Arc::new(KnownFile::from(ObjectMeta {
                        location: Path::from(path),
                        size: 42,
                        e_tag: Some("t".to_string()),
                        last_modified: std::time::UNIX_EPOCH.into(),
                        version: None,
                    }))
                };
                files.remember_listed(meta("a"));
                files.remember_listed(meta("b"));
                files.remember_listed(meta("a"));
                let reader = Arc::clone(&files);
                let job = shuttle::thread::spawn(move || {
                    let _ = reader.get_if_match(&Path::from("a"), "t");
                });
                files.forget_path(&Path::from("a"));
                job.join().unwrap();
            },
            None,
        );
    }

    #[test]
    fn duplicate_verified_remember_never_skips_ticket_revocation_during_admission_close() {
        use std::num::NonZeroU32;

        use crate::cache::cache_stores::{InProcessCacheStore, TierSettings};
        use crate::io::file_system::FileSystem;

        shuttle::check_dfs(
            || {
                let mut tiers = TierSettings::new(
                    FileSystem::default(),
                    NonZeroU32::new(2).unwrap(),
                    Vec::new(),
                    None,
                    NonZeroU32::MIN,
                    false,
                    None,
                );
                let store: Arc<dyn CacheStore> =
                    Arc::new(InProcessCacheStore::open(&mut tiers).unwrap());
                let known = Arc::new(KnownFiles::new(
                    NonZeroUsize::new(4).unwrap(),
                    Arc::downgrade(&store),
                ));
                let path = Path::from("mc29-dfs");
                let v1 = Arc::new(KnownFile::from(ObjectMeta {
                    location: path.clone(),
                    size: 64,
                    e_tag: Some("v1".into()),
                    last_modified: std::time::UNIX_EPOCH.into(),
                    version: None,
                }));
                let before_init = known.before(&path);
                known.remember(&v1, &before_init);

                // Start write admission for `v2`, then race `finish_write_admission(v2)` against
                // a reader completing `remember(v1)` (matching the existing `Verified(v1)` entry).
                let mut guard = known.begin_write_admission(&path);
                let (ticket, cache_ticket) = guard.disarm();

                let reader_known = Arc::clone(&known);
                let reader_v1 = Arc::clone(&v1);
                let reader_path = path.clone();
                let reader = shuttle::thread::spawn(move || {
                    if reader_known.active_admissions.load(Ordering::Acquire) == 0 {
                        assert!(
                            !reader_v1.is_live_verified(),
                            "zero admissions must imply retirement of v1"
                        );
                    }
                    let before = reader_known.before(&reader_path);
                    reader_known.remember(&reader_v1, &before);
                });

                let writer_known = Arc::clone(&known);
                let writer_store = Arc::clone(&store);
                let writer_path = path.clone();
                let writer = shuttle::thread::spawn(move || {
                    writer_known.finish_write_admission(
                        &writer_path,
                        &writer_store,
                        ticket,
                        cache_ticket,
                        "v2",
                        128,
                    )
                });

                reader.join().unwrap();
                let admitted = writer.join().unwrap();
                // If `reader` ran after `finish_write_admission`, `KnownFiles` either dropped
                // `reader` (started before `finish_write_admission`) or installed `Verified(v1)`
                // and retired `v2` from `PathTable`. If `reader` ran `remember` before
                // `finish_write_admission` locked `writes`, `admitted` MUST be `None`!
                if known.get(&path).is_some() {
                    assert!(
                        admitted.is_none()
                            || store
                                .local_cache()
                                .unwrap()
                                .known_size(path.as_ref().as_bytes())
                                != Some(128),
                        "Verified(v1) in KnownFiles must never coexist with unretired v2 in PathTable"
                    );
                }
            },
            None,
        );
    }
}
