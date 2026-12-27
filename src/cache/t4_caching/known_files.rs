use std::collections::HashMap;
use std::fmt;
use std::hash::{DefaultHasher, Hasher};
use std::mem::discriminant;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{PoisonError, Weak};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream, Stream, StreamExt};
use object_store::path::Path;
use object_store::{Attributes, GetOptions, GetResult, GetResultPayload, ObjectMeta, PutResult};
#[cfg(verus_only)]
use vstd::prelude::*;

use super::write_staging::StagedWrite;
use crate::cache::bounded_path_map::ObservedPathMap;
use crate::cache::cache_stores::CacheStore;
use crate::cache::storage::{
    AdmissionGate, AdmissionTickets, FileVersion, PathRetirement, VersionHint,
};
use crate::io::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use crate::io::sync::{Arc, Mutex, MutexGuard};

/// An immutable snapshot from a caller or the store.
#[derive(Debug)]
pub(super) struct KnownFile {
    meta: ObjectMeta,
    /// LIST responses omit attributes.
    attributes: Option<Attributes>,
    /// Snapshots can read the generation. Only the slot owns its lease.
    observation: Arc<AtomicU64>,
    version_hint: VersionHint,
    /// A caller hint that conflicts with a verified slot never owns its lease; clears once a
    /// store response verifies or rejects the hint so later supersession bypasses block widening.
    detached_hint: AtomicBool,
}

impl KnownFile {
    pub(super) fn version_hint(&self) -> &VersionHint {
        &self.version_hint
    }

    fn snapshot(
        location: &Path,
        meta: &ObjectMeta,
        attributes: Option<&Attributes>,
        compatible: Option<&Self>,
    ) -> Arc<Self> {
        Arc::new(Self {
            meta: ObjectMeta {
                location: location.clone(),
                ..meta.clone()
            },
            attributes: attributes.cloned(),
            observation: compatible
                .map(|file| Arc::clone(&file.observation))
                .unwrap_or_default(),
            detached_hint: AtomicBool::new(false),
            version_hint: compatible
                .map_or_else(VersionHint::new, |file| file.version_hint.clone()),
        })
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
        self.live_observation() != 0 && self.meta.e_tag.is_some()
    }

    pub(super) fn is_detached_hint(&self) -> bool {
        self.detached_hint.load(Ordering::Acquire)
    }

    pub(super) fn clear_detached_hint(&self) {
        self.detached_hint.store(false, Ordering::Release);
    }

    fn live_observation(&self) -> u64 {
        self.observation.load(Ordering::Acquire)
    }

    /// Only LIST omits attributes. An absent version in that response adds no evidence.
    fn covers(&self, meta: &ObjectMeta, attributes: Option<&Attributes>) -> bool {
        self.meta.last_modified == meta.last_modified
            && self.meta.size == meta.size
            && self.meta.e_tag == meta.e_tag
            && (self.meta.version == meta.version
                || (attributes.is_none() && meta.version.is_none()))
            && (attributes.is_none() || self.attributes.as_ref() == attributes)
    }

    /// Only a tag and a size can identify the same bytes.
    pub(super) fn has_bytes_of(&self, meta: &ObjectMeta) -> bool {
        meta.e_tag.is_some() && self.meta.e_tag == meta.e_tag && self.meta.size == meta.size
    }
}

/// Only compatible replacements share the lease. The last slot revokes all
/// snapshots, even when the map evicts the slot without an explicit removal.
struct SlotLease(Arc<AtomicU64>);

impl SlotLease {
    fn publish(&self, observation: u64) {
        self.0.store(observation, Ordering::Release);
    }
}

impl Drop for SlotLease {
    fn drop(&mut self) {
        self.publish(0);
    }
}

#[derive(Clone)]
enum KnownEntry {
    Verified {
        file: Arc<KnownFile>,
        lease: Arc<SlotLease>,
    },
    /// A caller hint permits conditional reads but cannot satisfy a HEAD.
    Listed(Arc<KnownFile>),
}

impl KnownEntry {
    fn lease(&self) -> Option<Arc<SlotLease>> {
        match self {
            Self::Verified { lease, .. } => Some(Arc::clone(lease)),
            Self::Listed(_) => None,
        }
    }

    fn duplicate(
        &self,
        meta: &ObjectMeta,
        attributes: Option<&Attributes>,
    ) -> Option<Arc<KnownFile>> {
        match self {
            Self::Verified { file, .. } if file.covers(meta, attributes) => Some(Arc::clone(file)),
            _ => None,
        }
    }

    fn listed_hit(&self, meta: &ObjectMeta) -> Option<Arc<KnownFile>> {
        match self {
            Self::Verified { file, .. } if file.has_bytes_of(meta) => Some(Arc::clone(file)),
            Self::Listed(file) if file.meta == *meta => Some(Arc::clone(file)),
            _ => None,
        }
    }

    fn file(&self) -> &KnownFile {
        match self {
            Self::Verified { file, .. } | Self::Listed(file) => file,
        }
    }

    fn e_tag(&self) -> Option<&str> {
        self.file().meta.e_tag.as_deref()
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
    // Only a live verified slot can fence both cold probes and late LIST results.
    // FIFO eviction on another stripe can remove it before the bump.
    #[cfg_attr(verus_only, verus_spec(advance =>
        ensures advance == self.changes_epoch(slot_present),
    ))]
    fn advances_epoch(&self, slot_present: bool) -> bool {
        !slot_present || !matches!(self, Self::BumpCompatibleObservation { verified: true })
    }

    #[cfg(verus_only)]
    verus_impl! {
        spec fn changes_epoch(&self, slot_present: bool) -> bool {
            !slot_present || *self != (Self::BumpCompatibleObservation { verified: true })
        }
    }
}

/// One path under the path's stripe lock. The map assigns fresh observations and records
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
            let slot_present = self.kind != SlotKind::Absent;
            // After eviction, cover the case where the earlier lookup saw a verified slot.
            let action = MetasMutation::BumpCompatibleObservation {
                verified: self.kind != SlotKind::Listed,
            };
            &&& n.kind == self.kind
            &&& (if slot_present { self.fresh_slot(n) } else { n.slot_obs == 0 })
            &&& (action.changes_epoch(slot_present) ==> n.epoch > self.epoch)
        }

        spec fn apply_remove(self, n: Self) -> bool {
            &&& n.kind == SlotKind::Absent && n.slot_obs == 0
            &&& (MetasMutation::Remove.changes_epoch(self.kind != SlotKind::Absent) ==> n.epoch > self.epoch)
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

const EPOCH_STRIPES: usize = 1024;
const READY_BATCH: usize = 1024;

#[derive(Default)]
struct PathStripe {
    writes: AdmissionGate,
    epoch: AtomicU64,
}

/// One LIST captures the epochs once. Each result uses its own path's stripe.
pub(super) struct ListingSnapshot {
    epochs: Box<[u64; EPOCH_STRIPES]>,
    observation: u64,
}

impl ListingSnapshot {
    fn for_path(&self, location: &Path) -> KnownBeforeSnapshot {
        KnownBeforeSnapshot::capture_before_listing(
            self.epochs[KnownFiles::stripe(KnownFiles::key(location))],
            self.observation,
        )
    }
}

/// Each mutation locks one stripe. Only a full clear locks all stripes in index order.
/// The lock order is `PathStripe::writes` -> `PersistenceLog::append` ->
/// `PathTable::provisional` -> `BoundedPathMap::eviction` -> `BBTreeMap` leaf latch.
/// FIFO eviction never takes the lock for the evicted path.
pub(super) struct KnownFiles {
    metas: ObservedPathMap<KnownEntry>,
    cache_store: Weak<dyn CacheStore>,
    stripes: Box<[PathStripe; EPOCH_STRIPES]>,
}

impl KnownFiles {
    pub(super) fn new(capacity: NonZeroUsize, cache_store: Weak<dyn CacheStore>) -> Self {
        Self {
            metas: ObservedPathMap::new_observed(capacity),
            cache_store,
            // Build on the heap because the stripe array exceeds a Shuttle task's stack.
            stripes: (0..EPOCH_STRIPES)
                .map(|_| PathStripe::default())
                .collect::<Vec<_>>()
                .try_into()
                .unwrap_or_else(|_| unreachable!()),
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

    /// Capture the stripe epoch and observation before the path lookup.
    /// An early counter read can only reject more responses.
    pub(super) fn before(&self, location: &Path) -> KnownBeforeSnapshot {
        self.before_path(location)
            .capture_before_probe(self.metas.observation_of(Self::key(location)))
    }

    pub(super) fn before_for_file(&self, file: &KnownFile) -> KnownBeforeSnapshot {
        let before = self.before_path(&file.meta.location);
        let live_obs = file.live_observation();
        let kept_observation = if live_obs != 0 {
            Some(live_obs)
        } else {
            self.metas.observation_of(Self::key(&file.meta.location))
        };
        before.capture_before_probe(kept_observation)
    }

    fn stripe(key: &[u8]) -> usize {
        let mut hash = DefaultHasher::new();
        hash.write(key);
        hash.finish() as usize % EPOCH_STRIPES
    }

    #[cfg(all(unix, test))]
    pub(in crate::cache::t4_caching) fn stripe_of(location: &Path) -> usize {
        Self::stripe(Self::key(location))
    }

    fn stripe_for(&self, key: &[u8]) -> &PathStripe {
        &self.stripes[Self::stripe(key)]
    }

    fn current_observation(&self) -> u64 {
        self.metas.current_observation()
    }

    pub(super) fn before_listing(&self) -> ListingSnapshot {
        ListingSnapshot {
            epochs: Box::new(std::array::from_fn(|i| {
                self.stripes[i].epoch.load(Ordering::Acquire)
            })),
            observation: self.current_observation(),
        }
    }

    fn before_path(&self, location: &Path) -> KnownBeforeSnapshot {
        KnownBeforeSnapshot::capture_before_listing(
            self.stripe_for(Self::key(location))
                .epoch
                .load(Ordering::Acquire),
            self.current_observation(),
        )
    }

    pub(super) fn remember_answer(
        &self,
        location: &Path,
        answer: &GetResult,
        before: &KnownBeforeSnapshot,
    ) -> Arc<KnownFile> {
        self.remember(location, &answer.meta, Some(&answer.attributes), before)
    }

    pub(super) fn remember_list_result(
        &self,
        meta: &ObjectMeta,
        before: &ListingSnapshot,
    ) -> Arc<KnownFile> {
        self.remember_meta(meta, &before.for_path(&meta.location))
    }

    fn remember_meta(&self, meta: &ObjectMeta, before: &KnownBeforeSnapshot) -> Arc<KnownFile> {
        self.remember(&meta.location, meta, None, before)
    }

    /// Return the store answer to its caller even if the fence rejects it.
    fn remember(
        &self,
        location: &Path,
        meta: &ObjectMeta,
        attributes: Option<&Attributes>,
        before: &KnownBeforeSnapshot,
    ) -> Arc<KnownFile> {
        let key = Self::key(location);
        let stripe = self.stripe_for(key);
        if stripe.writes.no_active_admissions()
            && let Some(Some(file)) = self
                .metas
                .read(key, |entry| entry.duplicate(meta, attributes))
        {
            return file;
        }
        let mut writes = stripe.writes.lock();
        writes.note_mutation(key);
        // Copy the slot under the latch. Read its hint only after the latch releases.
        let current = self
            .metas
            .read_with_observation(key, |obs, entry| (obs, entry.clone()));
        let (slot_obs, kind) = match &current {
            Some((obs, entry @ KnownEntry::Verified { .. })) => {
                if let Some(file) = entry.duplicate(meta, attributes) {
                    return file;
                }
                (*obs, SlotKind::Verified)
            }
            Some((obs, KnownEntry::Listed(_))) => (*obs, SlotKind::Listed),
            None => (0, SlotKind::Absent),
        };
        let fence = ObservationFence {
            kind,
            slot_obs,
            epoch: stripe.epoch.load(Ordering::Acquire),
            current_obs: self.current_observation(),
            max_evicted_obs: self.metas.max_evicted_observation(),
        };
        debug_assert!(fence.slot_obs <= fence.current_obs);
        if !fence.decides_to_keep(before) {
            return KnownFile::snapshot(location, meta, attributes, None);
        }
        let compatible = current
            .map(|(_, entry)| entry)
            .filter(|entry| entry.file().has_bytes_of(meta));
        if !matches!(&compatible, Some(KnownEntry::Verified { .. })) {
            let scope = meta.e_tag.as_deref().map_or(PathRetirement::All, |e_tag| {
                PathRetirement::ExceptVersion {
                    e_tag,
                    size: meta.size,
                }
            });
            self.retire_cache_paths(Some((key, scope)));
        }
        let file = KnownFile::snapshot(
            location,
            meta,
            attributes,
            compatible.as_ref().map(KnownEntry::file),
        );
        let lease = match compatible {
            Some(KnownEntry::Verified { lease, .. }) => lease,
            _ => Arc::new(SlotLease(Arc::clone(&file.observation))),
        };
        self.metas.insert_observed(key, |obs| {
            lease.publish(obs);
            KnownEntry::Verified {
                file: Arc::clone(&file),
                lease,
            }
        });
        file
    }

    pub(super) fn remember_listed(&self, meta: ObjectMeta) -> Arc<KnownFile> {
        let key = Self::key(&meta.location);
        if let Some(Some(file)) = self.metas.read(key, |entry| entry.listed_hit(&meta)) {
            return file;
        }
        let _writes = self.stripe_for(key).writes.lock();
        let current = self.metas.read(key, Clone::clone);
        if let Some(file) = current.as_ref().and_then(|entry| entry.listed_hit(&meta)) {
            return file;
        }
        let detached_hint = matches!(current, Some(KnownEntry::Verified { .. }));
        let file = Arc::new(KnownFile {
            meta,
            attributes: None,
            observation: Arc::default(),
            version_hint: VersionHint::new(),
            detached_hint: AtomicBool::new(detached_hint),
        });
        if detached_hint {
            return file;
        }
        self.metas
            .insert_observed(Self::key(&file.meta.location), |_| {
                KnownEntry::Listed(Arc::clone(&file))
            });
        file
    }

    /// Multipart uploads reach this point only when the caller starts completion.
    /// Until then the weak store reference lets the disk owner release its lock.
    pub(super) fn reserve_write<'a>(
        &'a self,
        location: &'a Path,
        staged: Option<StagedWrite>,
    ) -> WriteReservation<'a> {
        let pending = staged
            .and_then(|staged| {
                let store = self.cache_store.upgrade()?;
                let key = Self::key(location);
                let stripe = self.stripe_for(key);
                let mut writes = stripe.writes.lock();
                let cache_ticket = store.local_cache()?.begin_write_admission(key);
                let known_ticket = writes.begin(key);
                stripe.writes.started(&writes);
                Some(PendingWrite::Admit {
                    store,
                    known_ticket,
                    cache_ticket,
                    staged,
                })
            })
            .unwrap_or(PendingWrite::Invalidate);
        WriteReservation {
            known: self,
            location,
            pending: Some(pending),
        }
    }

    fn apply_path_invalidation(
        &self,
        writes: &mut AdmissionTickets,
        key: &[u8],
        metas_action: MetasMutation,
        retirement: Option<PathRetirement<'_>>,
    ) {
        writes.note_mutation(key);
        let slot_present = match metas_action {
            MetasMutation::Remove => self.metas.remove(key).is_some(),
            MetasMutation::BumpCompatibleObservation { .. } => {
                let bumped = self.metas.bump_observation(key, KnownEntry::lease);
                if let Some((obs, Some(lease))) = &bumped {
                    lease.publish(*obs);
                }
                bumped.is_some()
            }
        };
        if metas_action.advances_epoch(slot_present) {
            self.stripe_for(key).epoch.fetch_add(1, Ordering::Release);
        }
        if let Some(scope) = retirement {
            self.retire_cache_paths(Some((key, scope)));
        }
    }

    fn forget_write(&self, location: &Path, retirement: Option<PathRetirement<'_>>) {
        let key = Self::key(location);
        let mut writes = self.stripe_for(key).writes.lock();
        self.apply_path_invalidation(&mut writes, key, MetasMutation::Remove, retirement);
    }

    fn forget_in_flight<'p>(&self, clear_all: bool, paths: impl IntoIterator<Item = &'p Path>) {
        if !clear_all {
            for path in paths {
                self.forget_path(path);
            }
            return;
        }
        let mut guards: Vec<_> = self
            .stripes
            .iter()
            .map(|stripe| stripe.writes.lock())
            .collect();
        for writes in &mut guards {
            writes.note_clear_all();
        }
        self.metas.retain(|_, _| false);
        self.retire_cache_paths(None);
        for stripe in &self.stripes[..] {
            stripe.epoch.fetch_add(1, Ordering::Release);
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
                single_if_match.map_or(PathRetirement::All, PathRetirement::OnlyETag)
            }
            NotModified { .. } => {
                single_if_none_match.map_or(PathRetirement::All, PathRetirement::ExceptETag)
            }
            _ => PathRetirement::All,
        };
        let key = Self::key(location);
        let mut writes = self.stripe_for(key).writes.lock();
        let kept_state = self.metas.read(key, |entry| {
            let failed = conditions.check_preconditions(&entry.file().meta).err();
            let stale = failed.map(|failed| discriminant(&failed)) != Some(discriminant(error));
            let is_verified = matches!(entry, KnownEntry::Verified { .. });
            (stale, is_verified, entry.file().meta.e_tag.clone())
        });
        let (metas_action, scope) = match kept_state.as_ref() {
            Some((false, is_verified, entry_tag)) => {
                // A timestamp alone cannot verify the ETag of a caller hint.
                let scope = if *is_verified {
                    entry_tag
                        .as_deref()
                        .map_or(PathRetirement::All, PathRetirement::ExceptETag)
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
            Some((true, _, _)) | None => (MetasMutation::Remove, retirement),
        };
        self.apply_path_invalidation(&mut writes, key, metas_action, Some(scope));

        true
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
        before: ListingSnapshot,
        listed: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let known = Arc::clone(self);
        listed
            .ready_chunks(READY_BATCH)
            .then(move |batch| {
                let known = Arc::clone(&known);
                let mut remembered_any = false;
                for meta in batch.iter().flatten() {
                    known.remember_list_result(meta, &before);
                    remembered_any = true;
                }
                async move {
                    if remembered_any {
                        known.sync_forgets().await;
                    }
                    stream::iter(batch)
                }
            })
            .flatten()
            .boxed()
    }

    pub(super) async fn sync_forgets(&self) {
        if let Some(store) = self.cache_store.upgrade() {
            store.sync_forgets().await;
        }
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
    pub(super) fn capacity(&self) -> NonZeroUsize {
        self.metas.capacity()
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
        let (low, high) = self.stream.size_hint();
        if self.syncing.is_some() {
            (low.saturating_add(1), high.and_then(|n| n.checked_add(1)))
        } else {
            (low, high)
        }
    }
}

/// Forgets on drop, not on success: a write given up on may have landed all the same.
pub(super) struct ForgetOnDrop<'a, const N: usize> {
    known: &'a KnownFiles,
    paths: [&'a Path; N],
    retirement: Option<PathRetirement<'a>>,
}

impl<'a, const N: usize> ForgetOnDrop<'a, N> {
    pub(super) fn new(known: &'a KnownFiles, paths: [&'a Path; N]) -> Self {
        Self {
            known,
            paths,
            retirement: Some(PathRetirement::All),
        }
    }

    pub(super) async fn complete_mutation(
        mut self,
        result: object_store::Result<()>,
    ) -> object_store::Result<()> {
        if matches!(&result, Err(object_store::Error::AlreadyExists { .. })) {
            self.retirement = None;
            drop(self);
        } else {
            let known = self.known;
            drop(self);
            known.sync_forgets().await;
        }
        result
    }
}

impl<const N: usize> Drop for ForgetOnDrop<'_, N> {
    fn drop(&mut self) {
        for path in self.paths {
            self.known.forget_write(path, self.retirement);
        }
    }
}

/// A remote write can land even if the caller cancels it. Only an owner
/// with staged bytes reserves tickets, but every write invalidates metadata.
pub(super) struct WriteReservation<'a> {
    known: &'a KnownFiles,
    location: &'a Path,
    pending: Option<PendingWrite>,
}

enum PendingWrite {
    Invalidate,
    Admit {
        store: Arc<dyn CacheStore>,
        known_ticket: u64,
        cache_ticket: u64,
        staged: StagedWrite,
    },
}

struct WriteFill {
    store: Arc<dyn CacheStore>,
    version: FileVersion,
    staged: StagedWrite,
}

impl WriteReservation<'_> {
    pub(super) async fn complete(
        mut self,
        result: object_store::Result<PutResult>,
        update_etag: Option<&str>,
    ) -> object_store::Result<PutResult> {
        let retirement = match &result {
            Err(object_store::Error::AlreadyExists { .. }) => None,
            Err(object_store::Error::Precondition { .. }) => {
                Some(update_etag.map_or(PathRetirement::All, PathRetirement::OnlyETag))
            }
            _ => Some(PathRetirement::All),
        };
        let tag = result.as_ref().ok().and_then(|put| put.e_tag.as_deref());
        if let Some(fill) = self.resolve(tag, retirement) {
            fill.store
                .local_cache()
                .expect("only a local owner reserves a write")
                .admit_written_version(
                    KnownFiles::key(self.location),
                    fill.version,
                    fill.staged.pieces(),
                )
                .await;
        } else if retirement.is_some() {
            self.known.sync_forgets().await;
        }
        result
    }

    /// Close both tickets and retire the old metadata before any block I/O.
    fn resolve(
        &mut self,
        tag: Option<&str>,
        retirement: Option<PathRetirement<'_>>,
    ) -> Option<WriteFill> {
        let PendingWrite::Admit {
            store,
            known_ticket,
            cache_ticket,
            staged,
        } = self.pending.take()?
        else {
            self.known.forget_write(self.location, retirement);
            return None;
        };
        let key = KnownFiles::key(self.location);
        let stripe = self.known.stripe_for(key);
        let mut writes = stripe.writes.lock();
        self.known.metas.remove(key);
        // The owner keeps the cache for its lifetime once it reserves a ticket.
        let cache = store
            .local_cache()
            .expect("only a local owner reserves a write");
        let version = if let Some(tag) = tag {
            if writes.complete(key, known_ticket) {
                cache.begin_admit_written(key, tag, staged.total_bytes(), cache_ticket)
            } else {
                cache.cancel_write_admission(key);
                None
            }
        } else {
            writes.cancel(key);
            writes.note_mutation(key);
            cache.cancel_write_admission(key);
            None
        };
        if version.is_none()
            && let Some(scope) = retirement
        {
            store.forget_path(key, scope);
        }
        stripe.epoch.fetch_add(1, Ordering::Release);
        stripe.writes.finished(&writes);
        drop(writes);
        Some(WriteFill {
            store,
            version: version?,
            staged,
        })
    }
}

impl Drop for WriteReservation<'_> {
    fn drop(&mut self) {
        self.resolve(None, Some(PathRetirement::All));
    }
}

/// Bounds in-flight `delete_stream` path tracking while forgetting paths on start, completion,
/// mid-stream error, or early stream drop.
///
/// Lock order: `state` -> `PathStripe::writes` -> `PersistenceLog::append` ->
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
    last_input_failure: Option<u64>,
    batch_started: bool,
    paused_input: Option<std::task::Waker>,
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
        let input = Arc::clone(&in_flight);
        let mut locations = locations;
        let locations = stream::poll_fn(move |cx| {
            if input.pause_input(cx) {
                return Poll::Pending;
            }
            let item = locations.poll_next_unpin(cx);
            if let Poll::Ready(Some(location)) = &item {
                match location {
                    Ok(path) => input.started(path),
                    Err(_) => input.failed_input(),
                }
            }
            item
        });
        let mut results = run_delete(locations.boxed()).fuse();
        let output = DeleteOutputGuard(Arc::clone(&in_flight));
        stream::poll_fn(move |cx| {
            let Some(first) = std::task::ready!(results.poll_next_unpin(cx)) else {
                return Poll::Ready(None);
            };
            // Stop at the last accepted input. Another poll can ask the store for new work.
            let limit = {
                let mut state = in_flight.lock_state();
                state.batch_started = true;
                READY_BATCH.min(state.pending + state.input_errors)
            };
            let mut batch = vec![first];
            while batch.len() < limit {
                let Poll::Ready(Some(item)) = results.poll_next_unpin(cx) else {
                    break;
                };
                batch.push(item);
            }
            Poll::Ready(Some(batch))
        })
        .then(move |batch| {
            output.0.finish_batch(&batch);
            let known = Arc::clone(&output.0.known);
            async move {
                known.sync_forgets().await;
                stream::iter(batch)
            }
        })
        .flatten()
        .boxed()
    }

    // Extra polls for a ready batch must not refill the store's input buffer.
    // A background task can also poll the input. Clone and drop its waker outside the lock.
    fn pause_input(&self, cx: &Context<'_>) -> bool {
        if !self.lock_state().batch_started {
            return false;
        }
        let waker = cx.waker().clone();
        let mut state = self.lock_state();
        if !state.batch_started {
            return false;
        }
        let previous = state.paused_input.replace(waker);
        drop(state);
        drop(previous);
        true
    }

    fn finish_batch(&self, batch: &[object_store::Result<Path>]) {
        let mut errors = 0;
        for item in batch {
            match item {
                Ok(path) => self.completed(path),
                Err(_) => errors += 1,
            }
        }
        if errors > 0 {
            self.failed_outputs(errors);
        }
        let paused = {
            let mut state = self.lock_state();
            state.batch_started = false;
            state.paused_input.take()
        };
        crate::io::waker_relay::WakerRelay::wake_inline(paused);
    }

    fn started(&self, path: &Path) {
        let mut state = self.lock_state();
        state.pending += 1;
        state.last_input_failure = None;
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
        // Sample before the pass so a concurrent insertion forces another pass.
        let observation = self.known.current_observation();
        if state.last_input_failure != Some(observation) {
            self.forget_pending(&state);
            state.last_input_failure = Some(observation);
        }
    }

    fn failed_outputs(&self, errors: usize) {
        let mut state = self.lock_state();
        // Invalidate before the last failure can clear the pending paths.
        self.forget_pending(&state);
        // The store can forward input errors without corresponding starts.
        let forwarded = errors.min(state.input_errors);
        state.input_errors -= forwarded;
        for _ in forwarded..errors {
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

    pub(super) fn verified(path: &str) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(path),
            size: 16,
            e_tag: Some("v1".to_owned()),
            last_modified: std::time::UNIX_EPOCH.into(),
            version: None,
        }
    }

    pub(super) fn test_store() -> Arc<dyn CacheStore> {
        use crate::cache::cache_stores::{InProcessCacheStore, TierSettings};
        use crate::io::file_system::FileSystem;
        use std::num::NonZeroU32;

        let mut tiers = TierSettings::for_test(
            FileSystem::default(),
            NonZeroU32::new(2).unwrap(),
            Vec::new(),
            None,
            NonZeroU32::MIN,
            false,
            None,
        );
        Arc::new(InProcessCacheStore::open(&mut tiers).unwrap())
    }

    pub(super) fn staged(path: &Path) -> Option<StagedWrite> {
        use super::super::write_staging::WriteStagingBudget;
        let budget = WriteStagingBudget::new(128);
        budget.stage_payload(KnownFiles::key(path), &Bytes::from(vec![1; 128]).into())
    }

    #[test]
    fn cold_probe_can_replace_a_caller_hint_without_a_store_contradiction() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let known = KnownFiles::with_capacity(NonZeroUsize::MIN);
            let answer = verified("cold");
            let path = &answer.location;
            let before = known.before(path);
            let mut hint = answer.clone();
            hint.e_tag = Some("caller".into());
            known.remember_listed(hint);
            known.remember_meta(&answer, &before);
            assert_eq!(known.get(path).unwrap().meta, answer);
        });
    }

    #[test]
    fn input_errors_repeat_invalidation_only_after_new_work_or_an_observation() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
            let deletes = InFlightDeletes::new(&known);
            let meta = verified("pending");
            let path = &meta.location;
            let epoch = || known.before(path).epoch;
            deletes.started(path);
            deletes.failed_input();
            let first = epoch();
            for _ in 0..64 {
                deletes.failed_input();
            }
            assert_eq!(epoch(), first);
            known.remember_meta(&meta, &known.before(path));
            deletes.failed_input();
            assert!(known.get(path).is_none());
            assert_eq!(epoch(), first + 1);
            deletes.started(path);
            deletes.failed_input();
            assert_eq!(epoch(), first + 3);
            drop(deletes);
            assert_eq!(epoch(), first + 4);
        });
    }

    #[test]
    fn ready_delete_errors_retire_each_pending_path_once_per_batch() {
        use futures_util::{FutureExt, stream};

        crate::io::test_schedule::TestSchedule::once(|| {
            let known = Arc::new(KnownFiles::with_capacity(NonZeroUsize::new(64).unwrap()));
            let metas: Vec<_> = (0..64).map(|i| verified(&format!("delete/{i}"))).collect();
            let inputs = metas
                .iter()
                .map(|m| Ok(m.location.clone()))
                .collect::<Vec<_>>();
            let mut results =
                InFlightDeletes::wrap_stream(&known, stream::iter(inputs).boxed(), |paths| {
                    let paths = paths.collect::<Vec<_>>().now_or_never().unwrap();
                    for meta in &metas {
                        known.remember_meta(meta, &known.before(&meta.location));
                    }
                    stream::iter(paths.into_iter().enumerate().map(|(i, path)| {
                        if i % 4 == 0 {
                            path
                        } else {
                            Err(object_store::Error::Generic {
                                store: "test",
                                source: "failed".into(),
                            })
                        }
                    }))
                    .boxed()
                });
            let before = known.before_listing();
            let mut expected = before.epochs;
            for meta in &metas {
                assert!(known.get(&meta.location).is_some());
                expected[KnownFiles::stripe(KnownFiles::key(&meta.location))] += 1;
            }
            for i in 0..metas.len() {
                let item = results.next().now_or_never().unwrap().unwrap();
                assert_eq!(item.is_ok(), i % 4 == 0);
            }
            assert!(metas.iter().all(|meta| known.get(&meta.location).is_none()));
            assert_eq!(known.before_listing().epochs, expected);
        });
    }

    #[test]
    fn observed_stream_counts_the_error_until_sync_finishes() {
        use futures_util::{FutureExt, stream};

        crate::io::test_schedule::TestSchedule::once(|| {
            let known = KnownFiles::with_capacity(NonZeroUsize::MIN);
            let file = known.remember_listed(verified("stream"));
            let mut observed =
                known.observe_file_stream(&file, stream::iter([Ok(Bytes::new())]).boxed());
            assert_eq!(observed.size_hint(), (1, Some(1)));
            observed.syncing = Some(Box::pin(std::future::ready(object_store::Error::Generic {
                store: "test",
                source: "failed".into(),
            })));
            assert_eq!(observed.size_hint(), (2, Some(2)));
            assert!(observed.next().now_or_never().unwrap().unwrap().is_err());
            assert_eq!(observed.size_hint(), (1, Some(1)));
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
            deletes.failed_outputs(1);
            assert_eq!(deletes.lock_state().pending, 1);
            deletes.completed(&pre);
            deletes.started(&pre);
            deletes.failed_outputs(1);
            assert_eq!(deletes.lock_state().pending, 0);

            let keep = Path::from("keep");
            known.remember_meta(&verified("keep"), &known.before(&keep));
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
            let stale_list = known.before_listing();
            failing.failed_outputs(1);
            let after_clear = known.before_listing();
            assert!(
                stale_list
                    .epochs
                    .iter()
                    .zip(after_clear.epochs.iter())
                    .all(|(old, new)| old < new)
            );
            assert!(known.get(&keep).is_none(), "overflowed error clears metas");
            known.remember_meta(&verified("keep"), &stale_before);
            assert!(
                known.get(&keep).is_none(),
                "cold HEAD started before overflowed error must not install stale entry"
            );
        });
    }

    #[test]
    fn verification_of_a_listed_hint_retires_old_bytes() {
        #[cfg(not(feature = "shuttle"))]
        use pollster::block_on;
        #[cfg(feature = "shuttle")]
        use shuttle::future::block_on;

        crate::io::test_schedule::TestSchedule::once(|| {
            let store = test_store();
            let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
            let cache = store.local_cache().unwrap();
            let mut meta = verified("a");
            let bytes = Bytes::from(vec![1; meta.size as usize]);
            block_on(cache.admit_written(b"a", "v1", meta.size, std::slice::from_ref(&bytes)));
            let old_bytes = || cache.try_read_memory(b"a", "v1", meta.size, 0..meta.size, None);

            meta.e_tag = Some("v2".into());
            known.remember_listed(meta.clone());
            assert_eq!(old_bytes(), Some(bytes));
            known.remember_meta(&meta, &known.before(&meta.location));
            assert_eq!(old_bytes(), None);
        });
    }

    #[test]
    fn compatible_snapshots_share_one_observation_until_displacement() {
        crate::io::test_schedule::TestSchedule::once(|| {
            for evict in [false, true] {
                let store = test_store();
                let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
                let cache = store.local_cache().unwrap();
                let mut meta = verified("a");
                let path = &meta.location;
                let listed = known.remember_listed(meta.clone());
                assert!(!listed.is_live_verified());
                cache.admit_written_metadata(b"a", "v1", meta.size);
                let _ =
                    cache.try_read_memory(b"a", "v1", meta.size, 0..1, Some(listed.version_hint()));
                let hint = listed.version_hint().get().unwrap();
                let before_refresh = known.before(path);
                let mut snapshots = vec![listed];
                for generation in 1..=3 {
                    meta.last_modified =
                        (std::time::UNIX_EPOCH + std::time::Duration::from_secs(generation)).into();
                    snapshots.push(known.remember_list_result(&meta, &known.before_listing()));
                    let obs = known.metas.observation_of(KnownFiles::key(path)).unwrap();
                    for snapshot in &snapshots {
                        assert_eq!(snapshot.live_observation(), obs);
                        assert_eq!(snapshot.version_hint().get(), Some(hint));
                    }
                }
                // The same bytes do not grant a late answer the current lease.
                let rejected = known.remember_meta(&verified("a"), &before_refresh);
                assert!(!rejected.is_live_verified());

                let error = object_store::Error::Precondition {
                    path: path.to_string(),
                    source: "wrong tag".into(),
                };
                let condition = GetOptions::new().with_if_match(Some("other"));
                let before = snapshots[0].live_observation();
                assert!(known.forget_on_error(path, &condition, &error));
                let bumped = known.metas.observation_of(KnownFiles::key(path)).unwrap();
                assert!(bumped > before);
                assert!(!rejected.is_live_verified());
                assert!(
                    snapshots
                        .iter()
                        .all(|file| file.live_observation() == bumped)
                );

                let mut other = verified(if evict { "b" } else { "a" });
                other.e_tag = Some("v2".into());
                known.remember_list_result(&other, &known.before_listing());
                assert!(snapshots.iter().all(|file| !file.is_live_verified()));
                let reused = known.remember_list_result(&meta, &known.before_listing());
                assert!(reused.is_live_verified());
                assert_eq!(reused.version_hint().get(), None);
                assert!(snapshots.iter().all(|file| !file.is_live_verified()));
            }
        });
    }

    #[test]
    fn cold_probe_before_admitted_write_cannot_install() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let store = test_store();
            let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
            let stale_v1 = verified("write");
            let path = &stale_v1.location;
            let probes = [known.before(path), known.before_listing().for_path(path)];
            let mut reservation = known.reserve_write(path, staged(path));
            let fill = reservation
                .resolve(Some("v2"), Some(PathRetirement::All))
                .unwrap();
            assert_eq!(fill.version.size(), 128);

            for before in probes {
                known.remember_meta(&stale_v1, &before);
                assert!(known.get(path).is_none());
                assert_eq!(store.local_cache().unwrap().known_size(b"write"), Some(128));
            }
        });
    }

    #[test]
    fn cancelled_and_revoked_writes_release_both_tickets() {
        use futures_util::FutureExt;

        crate::io::test_schedule::TestSchedule::once(|| {
            let store = test_store();
            let known = KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store));
            let path = Path::from("write");
            let writes = &known.stripe_for(KnownFiles::key(&path)).writes;
            let reserve = || known.reserve_write(&path, staged(&path));
            let cache = store.local_cache().unwrap();
            let assert_released = || {
                assert!(writes.no_active_admissions());
                assert_eq!(writes.lock().track_count(), 0);
                assert_eq!(cache.write_admission_tracks(), 0);
            };
            let oversized = "x".repeat(crate::cache::storage::PathTable::MAX_ETAG_LEN + 1);
            let all = Some(PathRetirement::All);
            assert!(reserve().resolve(Some(&oversized), all).is_none());
            assert_released();
            drop(reserve());
            assert_released();

            // A failed conditional update retires only the rejected tag.
            for (tag, expected) in [("v1", None), ("v2", Some(16))] {
                let update = reserve();
                cache.admit_written_metadata(b"write", tag, 16);
                let failure = object_store::Error::Precondition {
                    path: path.to_string(),
                    source: "wrong tag".into(),
                };
                let result = update.complete(Err(failure), Some("v1")).now_or_never();
                assert!(matches!(
                    result,
                    Some(Err(object_store::Error::Precondition { .. }))
                ));
                assert_eq!(cache.known_size(b"write"), expected);
                assert_released();
            }

            let mut first = reserve();
            let mut second = reserve();
            // Independent probes detect a missing clear in either ticket table.
            let local = writes.lock().begin(b"local");
            let owner = cache.begin_write_admission(b"owner");
            known.forget_in_flight(true, []);
            assert!(!writes.lock().complete(b"local", local));
            assert!(
                cache
                    .begin_admit_written(b"owner", "stale", 128, owner)
                    .is_none()
            );
            assert!(second.resolve(Some("second"), all).is_none());
            assert!(first.resolve(Some("first"), all).is_none());
            assert_released();
            assert_eq!(cache.known_size(b"write"), None);
            let mut pending = reserve();
            store.forget_all_paths();
            assert!(pending.resolve(Some("revoked-by-owner"), all).is_none());
            assert_released();
            assert!(reserve().resolve(Some("fresh"), all).is_some());
            assert_released();
        });
    }

    #[test]
    fn open_listed_retains_live_verified_across_get_opts_attributes_upgrade() {
        use futures_util::stream;
        use object_store::{Attribute, AttributeValue, Extensions};

        crate::io::test_schedule::TestSchedule::once(|| {
            for listed_first in [false, true] {
                let known = KnownFiles::with_capacity(NonZeroUsize::MIN);
                let meta = verified("a");
                let path = &meta.location;
                let mut handles = Vec::new();
                if listed_first {
                    let hint = known.remember_listed(meta.clone());
                    assert!(!hint.is_live_verified());
                    handles.push(hint);
                }
                known.remember_list_result(&meta, &known.before_listing());
                handles.push(known.remember_listed(meta.clone()));
                assert!(handles.iter().all(|h| h.is_live_verified()));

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
                known.remember_answer(path, &answer, &known.before(path));
                assert_eq!(known.get(path).unwrap().attributes(), Some(&attributes));
                assert!(handles.iter().all(|h| h.is_live_verified()));

                known.forget_path(path);
                assert!(handles.iter().all(|h| !h.is_live_verified()));
            }
        });
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_unit_tests {
    use super::unit_tests::verified;
    use super::*;

    #[test]
    fn active_admissions_only_serialize_hits_on_their_stripe() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let store = unit_tests::test_store();
            let known = KnownFiles::new(NonZeroUsize::new(4).unwrap(), Arc::downgrade(&store));
            let a = Path::from("a");
            let stripe = |path: &Path| known.stripe_for(KnownFiles::key(path));
            let collision = (0..)
                .map(|i| verified(&format!("other/{i}")))
                .find(|m| std::ptr::eq(stripe(&a), stripe(&m.location)))
                .unwrap();
            let b = verified("b");
            let b_gate = &stripe(&b.location).writes;
            let a_gate = &stripe(&a).writes;
            let hint = verified("a");
            let listed_a = known.remember_listed(hint.clone());
            let pending = known.reserve_write(&a, unit_tests::staged(&a));
            {
                let _held = a_gate.lock();
                assert!(Arc::ptr_eq(&listed_a, &known.remember_listed(hint)));
            }
            assert!(!a_gate.no_active_admissions());
            assert!(b_gate.no_active_admissions());
            let listed = known.remember_listed(b.clone());
            {
                // Shuttle reports a deadlock if a warm hit takes this lock.
                let _held = b_gate.lock();
                assert!(Arc::ptr_eq(&listed, &known.remember_listed(b.clone())));
            }
            let before = known.before(&b.location);
            let file = known.remember_meta(&b, &before);
            {
                let _held = b_gate.lock();
                assert!(Arc::ptr_eq(&file, &known.remember_meta(&b, &before)));
                assert!(Arc::ptr_eq(&file, &known.remember_listed(b)));
            }
            let path = &collision.location;
            known.remember_meta(&collision, &known.before(path));
            let key = KnownFiles::key(path);
            let ticket = a_gate.lock().begin(key);
            known.remember_meta(&collision, &known.before(path));
            assert!(!a_gate.lock().complete(key, ticket));
            drop(pending);
            assert!(a_gate.no_active_admissions());
        });
    }

    #[test]
    fn compatible_error_racing_fifo_eviction_keeps_the_fence() {
        crate::io::test_schedule::TestSchedule::iterations(2_000, || {
            let files = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
            let a = verified("a");
            let path = &a.location;
            files.remember_meta(&a, &files.before(path));
            let listing = files.before_listing();
            assert_ne!(KnownFiles::stripe(b"a"), KnownFiles::stripe(b"b"));
            let writer = Arc::clone(&files);
            let eviction = shuttle::thread::spawn(move || {
                let b = verified("b");
                writer.remember_meta(&b, &writer.before(&b.location));
            });
            let condition = GetOptions::new().with_if_match(Some("x"));
            let error = object_store::Error::Precondition {
                path: path.to_string(),
                source: "wrong tag".into(),
            };
            assert!(files.forget_on_error(path, &condition, &error));
            eviction.join().unwrap();

            let mut contradicted_x = a;
            contradicted_x.e_tag = Some("x".into());
            assert!(
                !files
                    .remember_list_result(&contradicted_x, &listing)
                    .is_live_verified()
            );
        });
    }

    #[test]
    fn striped_fifo_eviction_never_revives_a_cold_probe() {
        crate::io::test_schedule::TestSchedule::iterations(64, || {
            let files = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
            let stale = verified("a");
            let path = &stale.location;
            let cold = files.before(path);
            let mut fresh = stale.clone();
            fresh.e_tag = Some("v2".into());
            let installed = files.remember_meta(&fresh, &cold);
            assert!(installed.is_live_verified());
            let other = verified("b");
            assert_ne!(KnownFiles::stripe(b"a"), KnownFiles::stripe(b"b"));
            let reader = Arc::clone(&files);
            let answer = stale.clone();
            let job = shuttle::thread::spawn(move || {
                assert!(!reader.remember_meta(&answer, &cold).is_live_verified());
            });
            files.remember_meta(&other, &files.before(&other.location));
            job.join().unwrap();
            assert!(!installed.is_live_verified());
            assert!(files.get(path).is_none());
            assert!(files.get(&other.location).is_some());
        });
    }

    #[test]
    fn listed_if_match_read_concurrent_with_forget_write_never_deadlocks() {
        shuttle::check_dfs(
            || {
                let files = Arc::new(KnownFiles::with_capacity(NonZeroUsize::MIN));
                for path in ["a", "b", "a"] {
                    files.remember_listed(verified(path));
                }
                let reader = Arc::clone(&files);
                let job = shuttle::thread::spawn(move || {
                    let _ = reader.get_if_match(&Path::from("a"), "v1");
                });
                files.forget_path(&Path::from("a"));
                job.join().unwrap();
            },
            None,
        );
    }

    #[test]
    fn duplicate_verified_remember_never_skips_ticket_revocation_during_admission_close() {
        shuttle::check_dfs(
            || {
                let store = super::unit_tests::test_store();
                let known = Arc::new(KnownFiles::new(
                    NonZeroUsize::new(4).unwrap(),
                    Arc::downgrade(&store),
                ));
                let meta = verified("mc29-dfs");
                let path = meta.location.clone();
                let v1 = known.remember_meta(&meta, &known.before(&path));
                let mut guard = known.reserve_write(&path, super::unit_tests::staged(&path));
                let reader_known = Arc::clone(&known);
                let reader_v1 = Arc::clone(&v1);
                let reader_path = path.clone();
                let reader = shuttle::thread::spawn(move || {
                    if reader_known
                        .stripe_for(KnownFiles::key(&reader_path))
                        .writes
                        .no_active_admissions()
                    {
                        assert!(
                            !reader_v1.is_live_verified(),
                            "zero admissions must imply retirement of v1"
                        );
                    }
                    let before = reader_known.before(&reader_path);
                    reader_known.remember_meta(reader_v1.meta(), &before);
                });

                let admitted = guard.resolve(Some("v2"), Some(PathRetirement::All));
                reader.join().unwrap();
                // A later reader must retire v2. An earlier reader must revoke its tickets.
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
