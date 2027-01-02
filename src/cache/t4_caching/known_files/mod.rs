use std::collections::HashMap;
use std::fmt;
use std::hash::DefaultHasher;
use std::hash::Hasher;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::PoisonError;
use std::sync::Weak;
use std::sync::atomic::AtomicUsize as StdAtomicUsize;
use std::task::Context;
use std::task::Poll;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;
use futures_util::stream::Stream;
use futures_util::stream::StreamExt;
use futures_util::stream::{self};
use object_store::Attributes;
use object_store::Extensions;
use object_store::GetOptions;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::PutResult;
use object_store::path::Path;
#[cfg(verus_only)]
use vstd::prelude::*;

use super::write_staging::StagedWrite;
#[cfg(target_pointer_width = "64")]
use crate::cache::bounded_path_map::ObservationCounters;
use crate::cache::bounded_path_map::Observations;
use crate::cache::bounded_path_map::ObservedPathMap;
#[cfg(target_pointer_width = "64")]
use crate::cache::bounded_path_map::Slot;
use crate::cache::cache_stores::CacheStore;
use crate::cache::network::BodyBounds;
use crate::cache::network::BodyError;
use crate::cache::storage::AdmissionGate;
use crate::cache::storage::AdmissionTickets;
use crate::cache::storage::FileVersion;
use crate::cache::storage::PathRetirement;
use crate::cache::storage::PathTable;
use crate::cache::storage::VersionHint;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;
use crate::io::waker_relay::WakerRelay;

/// RFC 9110 section 8.8.3 permits commas inside a quoted opaque tag.
/// For store compatibility, accept a bare token or spaces and tabs inside quotes.
pub(super) struct EntityTag;

impl EntityTag {
    fn strong(tag: &str) -> bool {
        let (opaque, quoted) = match tag.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            Some(opaque) => (opaque, true),
            None if tag.is_empty() || tag == "*" || tag.starts_with("W/") || tag.contains(',') => {
                return false;
            }
            None => (tag, false),
        };
        opaque.bytes().all(|b| match b {
            b' ' | b'\t' => quoted,
            _ => b > b' ' && b != b'"' && b != 127,
        })
    }

    pub(super) fn matches(condition: &str, response: Option<&str>) -> bool {
        if condition.trim_matches([' ', '\t']) == "*" {
            return true;
        }
        let Some(tag) = response.filter(|tag| Self::strong(tag)) else {
            return false;
        };
        let mut quoted = false;
        condition
            .split(|ch| {
                if ch == '"' {
                    quoted = !quoted;
                }
                ch == ',' && !quoted
            })
            .any(|candidate| candidate.trim_matches([' ', '\t']) == tag)
    }
}

/// Keep the hit flags near the Arc count. Only a store answer can satisfy HEAD.
#[derive(Debug)]
#[repr(C)]
pub(super) struct KnownFile {
    verified: bool,
    /// Classify the tag once. Memory hits need no scan of the tag.
    has_strong_etag: bool,
    /// A caller hint that conflicts with a verified slot bypasses block widening.
    detached_hint: AtomicBool,
    version_hint: VersionHint,
    meta: ObjectMeta,
    /// LIST responses omit attributes.
    attributes: Option<Attributes>,
    slot: Observations,
    lease: Arc<SlotLease>,
}

impl KnownFile {
    #[inline]
    pub(super) fn cache_identity(&self) -> Option<(&str, &VersionHint)> {
        let path = self.meta.location.as_ref().as_bytes();
        let tag = PathTable::cacheable(path, self.strong_etag(), self.meta.size).ok()?;
        Some((tag, &self.version_hint))
    }

    fn snapshot(
        location: &Path,
        meta: &ObjectMeta,
        attributes: Option<&Attributes>,
        compatible: Option<&Self>,
        barrier_gen: u64,
    ) -> Arc<Self> {
        let lease = compatible
            .map(|file| Arc::clone(&file.lease))
            .unwrap_or_default();
        if barrier_gen != 0 {
            lease.barrier_gen.fetch_max(barrier_gen, Ordering::Release);
        }
        Arc::new(Self {
            slot: Observations::default(),
            verified: true,
            lease,
            meta: ObjectMeta {
                location: location.clone(),
                ..meta.clone()
            },
            has_strong_etag: meta.e_tag.as_deref().is_some_and(EntityTag::strong),
            attributes: attributes.cloned(),
            detached_hint: AtomicBool::new(false),
            version_hint: compatible
                .map_or_else(VersionHint::new, |file| file.version_hint.clone()),
        })
    }

    #[inline]
    pub(super) fn needs_retirement_sync(&self, store: &CacheStore) -> bool {
        if matches!(store, CacheStore::InProcess(..)) {
            debug_assert_eq!(self.lease.barrier_gen.load(Ordering::Relaxed), 0);
            return false;
        }
        let generation = self.lease.barrier_gen.load(Ordering::Acquire);
        generation != 0 && store.confirmed_generation() < generation
    }

    #[inline]
    pub(super) async fn sync_retirement(&self, store: &CacheStore) {
        if self.needs_retirement_sync(store) {
            store.sync_forgets().await;
        }
    }

    #[inline]
    pub(super) fn meta(&self) -> &ObjectMeta {
        &self.meta
    }

    #[inline]
    pub(super) fn strong_etag(&self) -> Option<&str> {
        self.meta.e_tag.as_deref().filter(|_| self.has_strong_etag)
    }

    #[inline]
    pub(super) fn attributes(&self) -> Option<&Attributes> {
        self.attributes.as_ref()
    }

    #[inline]
    pub(super) fn is_live_verified(&self) -> bool {
        self.live_observation() != 0 && self.has_strong_etag
    }

    pub(super) fn is_detached_hint(&self) -> bool {
        self.detached_hint.load(Ordering::Acquire)
    }

    pub(super) fn clear_detached_hint(&self) {
        self.detached_hint.store(false, Ordering::Release);
    }

    fn live_observation(&self) -> u64 {
        self.lease.observation.load(Ordering::Acquire)
    }

    /// Only LIST omits attributes. An absent version in that response adds no evidence.
    fn covers(&self, meta: &ObjectMeta, attributes: Option<&Attributes>) -> bool {
        if self.meta.size != meta.size {
            return false;
        }
        if attributes.is_none() && self.has_strong_etag {
            // HTTP Last-Modified omits fractions. Two precise tagged times must agree.
            let cached = self.meta.last_modified;
            let listed = meta.last_modified;
            if cached.timestamp() != listed.timestamp() {
                return false;
            }
            if meta.e_tag.is_none() {
                return self.compatible_version(meta);
            }
            return self.meta.e_tag == meta.e_tag
                && (self.meta.version == meta.version || meta.version.is_none())
                && (cached == listed
                    || cached.timestamp_subsec_nanos() == 0
                    || listed.timestamp_subsec_nanos() == 0);
        }
        self.meta.last_modified == meta.last_modified
            && self.meta.e_tag == meta.e_tag
            && (self.meta.version == meta.version
                || (attributes.is_none() && meta.version.is_none()))
            && (attributes.is_none() || self.attributes.as_ref() == attributes)
    }

    /// A wrapper can rewrite the path. A missing version adds no evidence.
    pub(super) fn matches_untagged(&self, meta: &ObjectMeta) -> bool {
        self.meta.size == meta.size
            && self.meta.last_modified == meta.last_modified
            && self.meta.e_tag == meta.e_tag
            && self.compatible_version(meta)
    }

    fn compatible_version(&self, meta: &ObjectMeta) -> bool {
        self.meta.version.is_none() || meta.version.is_none() || self.meta.version == meta.version
    }

    /// Only a tag and a size can identify the same bytes.
    pub(super) fn has_bytes_of(&self, meta: &ObjectMeta) -> bool {
        self.has_strong_etag && self.meta.e_tag == meta.e_tag && self.meta.size == meta.size
    }
}

/// Compatible snapshots share one observation. Only verified map entries and their
/// temporary writer copies count as owners. Reader handles never delay revocation.
#[derive(Debug, Default)]
struct SlotLease {
    /// The owner must confirm this retirement for every compatible snapshot.
    barrier_gen: AtomicU64,
    observation: AtomicU64,
    // A writer can clone an entry under the leaf latch. This counter must never yield.
    owners: StdAtomicUsize,
}

struct KnownEntry {
    file: Arc<KnownFile>,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<Slot<KnownEntry, ObservationCounters>>() == 8);

impl AsRef<Observations> for KnownEntry {
    fn as_ref(&self) -> &Observations {
        &self.file.slot
    }
}

impl Clone for KnownEntry {
    fn clone(&self) -> Self {
        Self::new(&self.file)
    }
}

impl Drop for KnownEntry {
    fn drop(&mut self) {
        let lease = &self.file.lease;
        if self.file.verified && lease.owners.fetch_sub(1, Ordering::AcqRel) == 1 {
            lease.observation.store(0, Ordering::Release);
        }
    }
}

impl KnownEntry {
    fn new(file: &Arc<KnownFile>) -> Self {
        if file.verified {
            file.lease.owners.fetch_add(1, Ordering::Relaxed);
        }
        Self {
            file: Arc::clone(file),
        }
    }

    fn publish(&self, observation: u64) {
        if self.file.verified {
            self.file
                .lease
                .observation
                .store(observation, Ordering::Release);
        }
    }

    /// A 304 supports the requested tag. A 412 rules out the requested tag.
    fn on_conditional_error(&self, retirement: PathRetirement<'_>) -> bool {
        self.file
            .strong_etag()
            .is_some_and(|tag| !retirement.matches_meta(tag, self.file.meta.size))
    }

    fn duplicate(
        &self,
        meta: &ObjectMeta,
        attributes: Option<&Attributes>,
    ) -> Option<Arc<KnownFile>> {
        (self.file.verified && self.file.covers(meta, attributes)).then(|| Arc::clone(&self.file))
    }

    fn listed_hit(&self, meta: &ObjectMeta) -> Option<Arc<KnownFile>> {
        let hit = if self.file.verified {
            self.file.has_bytes_of(meta)
        } else {
            self.file.meta == *meta
        };
        hit.then(|| Arc::clone(&self.file))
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

#[derive(Eq, PartialEq)]
pub(super) struct HeadGeneration {
    stripe: usize,
    epoch: u64,
    slot: Option<u64>,
    evicted: u64,
}

impl HeadGeneration {
    pub(super) fn stripe(&self) -> usize {
        self.stripe
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl KnownBeforeSnapshot {
    #[cfg_attr(verus_only, verus_spec(b =>
        requires read_slot.requires(()),
        ensures
            b.epoch == epoch, b.observation == observation, call_ensures(read_slot, (), b.slot),
            forall|f: ObservationFence| #[trigger] f.captures(b) ==> f.past(b),
    ))]
    fn capture(epoch: u64, observation: u64, read_slot: impl FnOnce() -> BeforeSlot) -> Self {
        let before = Self {
            slot: read_slot(),
            epoch,
            observation,
        };
        #[cfg(verus_only)]
        proof! {
            assert forall|f: ObservationFence| #[trigger] f.captures(before) implies f.past(before) by {
                f.lemma_capture(before);
            }
        }
        before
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
    #[cfg_attr(verus_only, verifier::when_used_as_spec(changes_epoch))]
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

/// The stripe lock excludes writers to this path. FIFO eviction can still remove the slot.
#[cfg_attr(verus_only, verus_verify)]
struct FenceSample {
    kind: SlotKind,
    slot_obs: u64,
    epoch: u64,
    max_evicted_obs: u64,
}

#[cfg_attr(verus_only, verus_verify)]
impl FenceSample {
    #[cfg_attr(verus_only, verus_spec(sample =>
        requires read_max_evicted.requires(()),
        ensures
            sample.kind == kind, sample.slot_obs == slot_obs, sample.epoch == epoch,
            call_ensures(read_max_evicted, (), sample.max_evicted_obs),
    ))]
    fn capture(
        kind: SlotKind,
        slot_obs: u64,
        epoch: u64,
        read_max_evicted: impl FnOnce() -> u64,
    ) -> Self {
        Self {
            kind,
            slot_obs,
            epoch,
            max_evicted_obs: read_max_evicted(),
        }
    }

    #[cfg_attr(verus_only, verus_spec(keep =>
        ensures
            keep == self.keeps(*before),
            forall|p: ObservationFence, f: ObservationFence|
                p.wf() && p.past(*before) && #[trigger] p.step(f) && self.samples(f) && keep
                    ==> !p.contradicts(f) && p.sample.keeps(*before),
    ))]
    fn decides_to_keep(&self, before: &KnownBeforeSnapshot) -> bool {
        #[cfg(verus_only)]
        proof! {
            assert forall|p: ObservationFence, f: ObservationFence|
                p.wf() && p.past(*before) && #[trigger] p.step(f)
                    && self.samples(f) && self.keeps(*before)
                implies !p.contradicts(f) && p.sample.keeps(*before) by {
                p.lemma_fence(f, *before);
            }
        }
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
        // The eviction maximum can advance between the slot read and the counter read.
        spec fn samples(self, f: ObservationFence) -> bool {
            &&& self.kind == f.sample.kind && self.slot_obs == f.sample.slot_obs
            &&& self.epoch == f.sample.epoch
            &&& self.max_evicted_obs >= f.sample.max_evicted_obs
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
    }
}

#[cfg(verus_only)]
verus! {
    // The eviction lock assigns this generation. The published counter can lag the leaf.
    ghost struct ObservationFence {
        sample: FenceSample,
        current_obs: nat,
    }

    impl ObservationFence {
        spec fn wf(self) -> bool {
            &&& self.sample.max_evicted_obs <= self.current_obs
            &&& self.sample.slot_obs <= self.current_obs
            &&& (self.sample.kind == SlotKind::Absent <==> self.sample.slot_obs == 0)
        }

        // Only successful installations change the slot. A rejected or duplicate
        // answer leaves it unchanged. Other paths can also advance the global counters.
        spec fn fresh_slot(self, n: Self) -> bool {
            n.sample.slot_obs == n.current_obs && n.current_obs > self.current_obs
        }

        spec fn apply_remember(self, n: Self) -> bool {
            n.sample.kind == SlotKind::Verified && self.fresh_slot(n)
        }

        spec fn apply_remember_listed(self, n: Self) -> bool {
            self.sample.kind != SlotKind::Verified && n.sample.kind == SlotKind::Listed
                && self.fresh_slot(n)
        }

        spec fn apply_bump_compatible(self, n: Self) -> bool {
            let slot_present = self.sample.kind != SlotKind::Absent;
            // After eviction, cover the case where the earlier lookup saw a verified slot.
            let action = MetasMutation::BumpCompatibleObservation {
                verified: self.sample.kind != SlotKind::Listed,
            };
            &&& n.sample.kind == self.sample.kind
            &&& (if slot_present { self.fresh_slot(n) } else { n.sample.slot_obs == 0 })
            &&& (action.advances_epoch(slot_present) ==> n.sample.epoch > self.sample.epoch)
        }

        spec fn apply_remove(self, n: Self) -> bool {
            &&& n.sample.kind == SlotKind::Absent && n.sample.slot_obs == 0
            &&& (MetasMutation::Remove.advances_epoch(self.sample.kind != SlotKind::Absent)
                ==> n.sample.epoch > self.sample.epoch)
        }

        spec fn apply_fifo_evict(self, n: Self) -> bool {
            &&& self.sample.kind != SlotKind::Absent
            &&& n.sample.kind == SlotKind::Absent && n.sample.slot_obs == 0
            &&& n.sample.max_evicted_obs >= self.sample.slot_obs
        }

        spec fn contradicts(self, n: Self) -> bool {
            self.apply_remember(n) || self.apply_remove(n) || self.apply_bump_compatible(n)
        }

        // The map publishes the new generation after each insert or bump.
        // As with the map's FIFO identity, generations must not wrap.
        spec fn step(self, n: Self) -> bool {
            &&& n.sample.epoch >= self.sample.epoch
            &&& n.current_obs >= self.current_obs
            &&& n.sample.max_evicted_obs >= self.sample.max_evicted_obs
            &&& n.sample.max_evicted_obs <= self.current_obs
            &&& self.contradicts(n) || self.apply_remember_listed(n) || self.apply_fifo_evict(n)
                || (self.sample.kind == n.sample.kind && self.sample.slot_obs == n.sample.slot_obs)
        }

        spec fn past(self, b: KnownBeforeSnapshot) -> bool {
            &&& b.epoch <= self.sample.epoch
            &&& b.observation <= self.current_obs
            &&& match b.slot {
                BeforeSlot::Probed(Some(obs)) => obs <= self.current_obs,
                BeforeSlot::Probed(None) => self.sample.kind == SlotKind::Verified
                    ==> self.sample.slot_obs > b.observation,
                BeforeSlot::Listing => true,
            }
        }

        // Both counters can precede the slot read. The leaf can precede counter publication.
        spec fn captures(self, b: KnownBeforeSnapshot) -> bool {
            &&& self.wf()
            &&& b.epoch <= self.sample.epoch && b.observation <= self.current_obs
            &&& b.slot == BeforeSlot::Listing || b.slot == BeforeSlot::Probed(
                if self.sample.kind == SlotKind::Absent { None } else { Some(self.sample.slot_obs) }
            )
        }

        proof fn lemma_capture(self, b: KnownBeforeSnapshot)
            requires self.captures(b),
            ensures
                self.past(b),
                b.epoch == self.sample.epoch && b.observation == self.current_obs ==> self.sample.keeps(b),
        {}

        // The induction step covers an arbitrary outstanding request, including a LIST.
        proof fn lemma_fence(self, n: Self, b: KnownBeforeSnapshot)
            requires self.wf(), self.past(b), self.step(n),
            ensures
                n.wf(), n.past(b),
                self.contradicts(n) || !self.sample.keeps(b) ==> !n.sample.keeps(b),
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
        KnownBeforeSnapshot::capture(
            self.epochs[KnownFiles::stripe(KnownFiles::key(location))],
            self.observation,
            || BeforeSlot::Listing,
        )
    }
}

/// Each mutation locks one stripe. Only a full clear locks all stripes in index order.
/// The lock order is `PathStripe::writes` -> `PersistenceLog::append` ->
/// `PathTable::provisional` -> `BoundedPathMap::eviction` -> `BBTreeMap` leaf latch.
/// FIFO eviction never takes the lock for the evicted path.
pub(super) struct KnownFiles {
    metas: ObservedPathMap<KnownEntry>,
    cache_store: Weak<CacheStore>,
    stripes: Box<[PathStripe; EPOCH_STRIPES]>,
}

impl KnownFiles {
    pub(super) fn new(capacity: NonZeroUsize, cache_store: Weak<CacheStore>) -> Self {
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
        Self::new(capacity, Weak::new())
    }

    pub(super) fn get(&self, location: &Path) -> Option<Arc<KnownFile>> {
        self.metas
            .read(Self::key(location), |entry| {
                entry.file.verified.then(|| Arc::clone(&entry.file))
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
            .read(Self::key(&meta.location), |entry| {
                !entry.file.verified || entry.file.has_bytes_of(meta)
            })
            .unwrap_or(true)
    }

    pub(super) fn get_if_match(
        &self,
        location: &Path,
        expected_e_tag: &str,
    ) -> Option<(Arc<KnownFile>, bool)> {
        let expected_e_tag = Self::single_etag(Some(expected_e_tag))?;
        let key = Self::key(location);
        self.metas
            .read(key, |entry| {
                if entry.file.strong_etag() != Some(expected_e_tag) {
                    return None;
                }
                Some((Arc::clone(&entry.file), !entry.file.verified))
            })
            .flatten()
    }

    /// Capture the stripe epoch and observation before the path lookup.
    /// An early counter read can only reject more responses.
    pub(super) fn before(&self, location: &Path) -> KnownBeforeSnapshot {
        self.before_path(Self::stripe_of(location), || {
            self.metas.observation_of(Self::key(location))
        })
    }

    // A compatible conditional error advances the slot observation without a new stripe epoch.
    // If eviction removes that slot, the eviction watermark separates the two cold probes.
    pub(super) fn before_head(&self, location: &Path) -> (KnownBeforeSnapshot, HeadGeneration) {
        let stripe = Self::stripe_of(location);
        loop {
            let before =
                self.before_path(stripe, || self.metas.observation_of(Self::key(location)));
            let BeforeSlot::Probed(slot) = before.slot else {
                unreachable!("HEAD requires a path snapshot")
            };
            // The leaf latch publishes the eviction before a lookup can see an absent slot.
            let evicted = if slot.is_none() {
                self.metas.max_evicted_observation()
            } else {
                0
            };
            if evicted > before.observation {
                continue;
            }
            let generation = HeadGeneration {
                stripe,
                epoch: before.epoch,
                slot,
                evicted,
            };
            return (before, generation);
        }
    }

    pub(super) fn before_for_file(&self, file: &KnownFile) -> KnownBeforeSnapshot {
        self.before_path(Self::stripe_of(&file.meta.location), || {
            let live_obs = file.live_observation();
            if live_obs != 0 {
                Some(live_obs)
            } else {
                self.metas.observation_of(Self::key(&file.meta.location))
            }
        })
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "Only the low hash bits select a stripe."
    )]
    fn stripe(key: &[u8]) -> usize {
        let mut hash = DefaultHasher::new();
        hash.write(key);
        hash.finish() as usize % EPOCH_STRIPES
    }

    pub(super) fn stripe_of(location: &Path) -> usize {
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

    fn before_path(
        &self,
        stripe: usize,
        probe: impl FnOnce() -> Option<u64>,
    ) -> KnownBeforeSnapshot {
        KnownBeforeSnapshot::capture(
            self.stripes[stripe].epoch.load(Ordering::Acquire),
            self.current_observation(),
            || BeforeSlot::Probed(probe()),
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
        // Copy the slot under the latch. Read its hint only after the latch releases.
        let current = self
            .metas
            .read_with_observation(key, |obs, entry| (obs, entry.clone()));
        let (slot_obs, kind) = match &current {
            Some((obs, entry)) if entry.file.verified => (*obs, SlotKind::Verified),
            Some((obs, _)) => (*obs, SlotKind::Listed),
            None => (0, SlotKind::Absent),
        };
        let epoch = stripe.epoch.load(Ordering::Acquire);
        let fence = FenceSample::capture(kind, slot_obs, epoch, || {
            self.metas.max_evicted_observation()
        });
        let keep = fence.decides_to_keep(before);
        if let Some((_, entry)) = &current
            && let Some(file) = entry.duplicate(meta, attributes)
        {
            if meta.e_tag.is_some() {
                writes.note_duplicate_observation(key);
            } else {
                // LIST can preserve the read snapshot without proof of the write's tag.
                writes.note_fenced_observation(key);
            }
            return file;
        }
        if !keep {
            writes.note_fenced_observation(key);
            return KnownFile::snapshot(location, meta, attributes, None, 0);
        }
        writes.note_mutation(key);
        let compatible = current
            .as_ref()
            .map(|(_, entry)| entry.file.as_ref())
            .filter(|file| file.has_bytes_of(meta));
        let barrier_gen = if compatible.is_none_or(|file| !file.verified) {
            self.retire_cache_paths(Some((key, Self::other_versions(meta))))
        } else {
            0
        };
        let file = KnownFile::snapshot(location, meta, attributes, compatible, barrier_gen);
        if let Some((_, previous)) = &current
            && !previous.file.has_strong_etag
            && !file.has_strong_etag
            && previous.file.matches_untagged(meta)
        {
            file.slot.inherit_lineage(&previous.file.slot);
        }
        // Transfer ownership before insertion. Another stripe can evict either entry.
        let entry = KnownEntry::new(&file);
        drop(current);
        self.metas.insert_observed(key, |obs| {
            entry.publish(obs);
            entry
        });
        file
    }

    pub(super) fn remember_listed(&self, meta: ObjectMeta) -> Arc<KnownFile> {
        let key = Self::key(&meta.location);
        if let Some(Some(file)) = self.metas.read(key, |entry| entry.listed_hit(&meta)) {
            return file;
        }
        let _writes = self.stripe_for(key).writes.lock();
        let (hit, detached_hint) = self
            .metas
            .read(key, |entry| (entry.listed_hit(&meta), entry.file.verified))
            .unwrap_or_default();
        if let Some(file) = hit {
            return file;
        }
        let file = Arc::new(KnownFile {
            slot: Observations::default(),
            verified: false,
            has_strong_etag: Self::single_etag(meta.e_tag.as_deref()).is_some(),
            meta,
            attributes: None,
            lease: Arc::default(),
            version_hint: VersionHint::new(),
            detached_hint: AtomicBool::new(detached_hint),
        });
        if detached_hint {
            return file;
        }
        self.metas
            .insert_observed(Self::key(&file.meta.location), |_| KnownEntry::new(&file));
        file
    }

    /// Multipart uploads reach this point only when the caller starts completion.
    /// Until then the weak store reference lets the disk owner release its lock.
    pub(super) fn reserve_write<'a>(
        &'a self,
        location: &'a Path,
        staged: Option<StagedWrite>,
    ) -> WriteReservation<'a> {
        let key = Self::key(location);
        let stripe = self.stripe_for(key);
        let pending = staged
            .and_then(|staged| {
                let store = self.cache_store.upgrade()?;
                let mut writes = stripe.writes.lock();
                let cache_ticket = store.local_cache()?.begin_write_admission(key);
                let previous = self.get(location);
                let known_ticket = writes.begin(key);
                stripe.writes.started(&writes);
                Some(PendingWrite::Admit {
                    previous,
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
            stripe,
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
        let mut bumped = None;
        let slot_present = match metas_action {
            MetasMutation::Remove => self.metas.remove(key).is_some(),
            MetasMutation::BumpCompatibleObservation { .. } => {
                bumped = self.metas.bump_observation(key, Clone::clone);
                bumped.is_some()
            }
        };
        if metas_action.advances_epoch(slot_present) {
            self.stripe_for(key).epoch.fetch_add(1, Ordering::Release);
        }
        let generation = retirement.map_or(0, |scope| self.retire_cache_paths(Some((key, scope))));
        if let Some((obs, entry)) = bumped {
            if generation != 0 {
                entry
                    .file
                    .lease
                    .barrier_gen
                    .fetch_max(generation, Ordering::Release);
            }
            entry.publish(obs);
        }
    }

    fn forget_write(&self, location: &Path, retirement: Option<PathRetirement<'_>>) {
        let key = Self::key(location);
        let mut writes = self.stripe_for(key).writes.lock();
        self.apply_path_invalidation(&mut writes, key, MetasMutation::Remove, retirement);
    }

    pub(super) fn forget_all_paths(&self) {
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

    /// A failed retry only discredits the exact hint that supplied the speculative range.
    pub(super) fn forget_unverified_hint(&self, file: &Arc<KnownFile>) {
        let location = &file.meta().location;
        let key = Self::key(location);
        let mut writes = self.stripe_for(key).writes.lock();
        if let Some(tag) = file.strong_etag()
            && let Some((current, true)) = self.get_if_match(location, tag)
            && Arc::ptr_eq(&current, file)
        {
            self.apply_path_invalidation(&mut writes, key, MetasMutation::Remove, None);
        }
    }

    /// HEAD can replace a LIST snapshot of the same version. An untagged snapshot owns no blocks.
    /// Fence earlier probes even if FIFO eviction left the slot empty or a distinct version won.
    pub(super) fn forget_if_current(&self, file: &Arc<KnownFile>) -> bool {
        let key = Self::key(&file.meta.location);
        let mut writes = self.stripe_for(key).writes.lock();
        let Some(lineage) = file.slot.lineage() else {
            return false;
        };
        let action = match self.metas.read(key, |entry| {
            // Only an explicit version can connect snapshots across a removal.
            let same = entry.file.matches_untagged(&file.meta)
                && (entry.file.slot.lineage() == Some(lineage)
                    || (file.meta.version.is_some()
                        && entry.file.meta.version == file.meta.version));
            (same, entry.file.verified)
        }) {
            Some((false, verified)) => MetasMutation::BumpCompatibleObservation { verified },
            Some((true, _)) | None => MetasMutation::Remove,
        };
        let remove = matches!(action, MetasMutation::Remove);
        self.apply_path_invalidation(&mut writes, key, action, None);
        remove
    }

    pub(super) fn single_etag(raw: Option<&str>) -> Option<&str> {
        raw.filter(|tag| EntityTag::strong(tag))
    }

    fn other_versions(meta: &ObjectMeta) -> PathRetirement<'_> {
        Self::single_etag(meta.e_tag.as_deref()).map_or(PathRetirement::All, |e_tag| {
            PathRetirement::ExceptVersion {
                e_tag,
                size: meta.size,
            }
        })
    }

    /// A malformed response contradicts the pin. A different verified version can remain.
    pub(super) fn forget_rejected_read(&self, pinned: &ObjectMeta) {
        self.invalidate_except(&pinned.location, PathRetirement::All, |entry| {
            entry.file.verified && !entry.file.has_bytes_of(pinned)
        });
    }

    /// Only a single strong condition can narrow retirement to specific tags.
    pub(super) fn forget_on_error(
        &self,
        location: &Path,
        conditions: &GetOptions,
        error: &object_store::Error,
    ) -> bool {
        use object_store::Error::NotFound;
        use object_store::Error::NotModified;
        use object_store::Error::Precondition;

        let retirement = match error {
            Precondition { .. } if conditions.if_none_match.is_none() => {
                Self::single_etag(conditions.if_match.as_deref()).map(PathRetirement::OnlyETag)
            }
            NotModified { .. } if conditions.if_match.is_none() => {
                Self::single_etag(conditions.if_none_match.as_deref())
                    .map(PathRetirement::ExceptETag)
            }
            NotFound { .. } | NotModified { .. } | Precondition { .. } => None,
            _ => return false,
        };
        if let Some(scope) = retirement
            && conditions.if_modified_since.is_none()
            && conditions.if_unmodified_since.is_none()
        {
            self.invalidate_except(location, scope, |entry| entry.on_conditional_error(scope));
        } else {
            self.forget_path(location);
        }
        true
    }

    /// Advance the observation even for a compatible entry to fence earlier probes.
    fn invalidate_except(
        &self,
        location: &Path,
        retirement: PathRetirement<'_>,
        keep: impl FnOnce(&KnownEntry) -> bool,
    ) {
        let key = Self::key(location);
        let mut writes = self.stripe_for(key).writes.lock();
        let compatible = self.metas.read(key, Clone::clone).filter(keep);
        let (action, scope) = match &compatible {
            Some(entry) if entry.file.verified => (
                MetasMutation::BumpCompatibleObservation { verified: true },
                Self::other_versions(&entry.file.meta),
            ),
            Some(_) => (
                MetasMutation::BumpCompatibleObservation { verified: false },
                retirement,
            ),
            None => (MetasMutation::Remove, retirement),
        };
        self.apply_path_invalidation(&mut writes, key, action, Some(scope));
    }

    pub(super) fn observe_answer_stream(
        self: &Arc<Self>,
        location: &Path,
        conditions: GetOptions,
        answer: GetResult,
    ) -> GetResult {
        if conditions.head {
            return answer;
        }
        let source = if conditions.version.is_some() {
            StreamSource::Untracked
        } else {
            StreamSource::Forwarded(Arc::clone(self), location.clone(), conditions)
        };
        Self::checked_answer(answer, source)
    }

    fn checked_answer(mut answer: GetResult, source: StreamSource<'static>) -> GetResult {
        let bounds = BodyBounds::new(&answer.range);
        #[allow(
            unreachable_patterns,
            reason = "A downstream crate can enable object_store's fs feature."
        )]
        let stream = match answer.payload {
            GetResultPayload::Stream(stream) => stream,
            payload => GetResult {
                payload,
                meta: answer.meta.clone(),
                range: answer.range.clone(),
                attributes: Default::default(),
                extensions: Default::default(),
            }
            .into_stream(),
        };
        let observed = ObservedFileStream {
            stream,
            source,
            syncing: None,
        };
        let checked = stream::try_unfold((observed, bounds), |(mut body, mut bounds)| async move {
            let mismatch = |error: BodyError| object_store::Error::Generic {
                store: "t4",
                source: error.to_string().into(),
            };
            let Some(piece) = body.next().await.transpose()? else {
                bounds.finish().map_err(mismatch)?;
                return Ok(None);
            };
            bounds.step(piece.len()).map_err(mismatch)?;
            Ok(Some((piece, (body, bounds))))
        });
        answer.payload = GetResultPayload::Stream(checked.boxed());
        answer
    }

    pub(super) fn observe_file_stream<'a>(
        &'a self,
        file: &'a KnownFile,
        stream: BoxStream<'static, object_store::Result<Bytes>>,
    ) -> ObservedFileStream<'a> {
        ObservedFileStream {
            stream,
            source: StreamSource::Pinned(self, file),
            syncing: None,
        }
    }

    /// A missing path retires all paths. Local retirements complete synchronously.
    fn retire_cache_paths(&self, path: Option<(&[u8], PathRetirement<'_>)>) -> u64 {
        let Some(store) = self.cache_store.upgrade() else {
            return 0;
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

/// A pinned read borrows its handle. A forwarded response owns its request.
enum StreamSource<'a> {
    Untracked,
    Pinned(&'a KnownFiles, &'a KnownFile),
    Forwarded(Arc<KnownFiles>, Path, GetOptions),
}

pub(super) struct ObservedFileStream<'a> {
    stream: BoxStream<'static, object_store::Result<Bytes>>,
    source: StreamSource<'a>,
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
                let pinned;
                let (known, location, conditions) = match &this.source {
                    StreamSource::Pinned(known, file) => {
                        let meta = file.meta();
                        pinned = GetOptions::new().with_if_match(file.strong_etag());
                        (*known, &meta.location, &pinned)
                    }
                    StreamSource::Forwarded(known, path, options) => {
                        (known.as_ref(), path, options)
                    }
                    StreamSource::Untracked => return Poll::Ready(Some(Err(error))),
                };
                if !known.forget_on_error(location, conditions, &error) {
                    return Poll::Ready(Some(Err(error)));
                }
                let Some(store) = known.cache_store.upgrade() else {
                    return Poll::Ready(Some(Err(error)));
                };
                let mut sync = Box::pin(async move {
                    store.sync_forgets().await;
                    error
                });
                if let Poll::Ready(error) = sync.as_mut().poll(cx) {
                    return Poll::Ready(Some(Err(error)));
                }
                this.syncing = Some(sync);
                Poll::Pending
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
    stripe: &'a PathStripe,
    pending: Option<PendingWrite>,
}

enum PendingWrite {
    Invalidate,
    Admit {
        previous: Option<Arc<KnownFile>>,
        store: Arc<CacheStore>,
        known_ticket: u64,
        cache_ticket: u64,
        staged: StagedWrite,
    },
}

struct WriteFill {
    store: Arc<CacheStore>,
    version: FileVersion,
    staged: StagedWrite,
}

impl WriteReservation<'_> {
    #[expect(clippy::expect_used, reason = "Only a local owner reserves a write.")]
    pub(super) async fn complete(
        mut self,
        result: object_store::Result<PutResult>,
        update_etag: Option<&str>,
        origin: &dyn ObjectStore,
        extensions: Extensions,
    ) -> object_store::Result<PutResult> {
        let retirement = match &result {
            Err(object_store::Error::AlreadyExists { .. }) => None,
            Err(object_store::Error::Precondition { .. }) => {
                Some(update_etag.map_or(PathRetirement::All, PathRetirement::OnlyETag))
            }
            _ => Some(PathRetirement::All),
        };
        let tag = result
            .as_ref()
            .ok()
            .and_then(|put| KnownFiles::single_etag(put.e_tag.as_deref()));
        let fill = match self.try_resolve(tag, retirement) {
            Ok(fill) => fill,
            Err((expected, size)) => {
                let options = GetOptions::new()
                    .with_head(true)
                    .with_extensions(extensions);
                let current = origin.get_opts(self.location, options).await;
                let confirmed = current.is_ok_and(|answer| {
                    answer.meta.e_tag.as_deref() == Some(expected) && answer.meta.size == size
                });
                self.resolve(confirmed.then_some(expected), retirement)
            }
        };
        if let Some(fill) = fill {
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

    /// Leave both tickets in the reservation only if HEAD must run outside the lock.
    fn try_resolve<'a>(
        &mut self,
        tag: Option<&'a str>,
        retirement: Option<PathRetirement<'_>>,
    ) -> Result<Option<WriteFill>, (&'a str, u64)> {
        let mut writes = self.stripe.writes.lock();
        if let Some(expected) = tag
            && let Some(size) = self.recheck_size(&mut writes, expected)
        {
            return Err((expected, size));
        }
        Ok(self.resolve_locked(writes, tag, retirement))
    }

    /// A duplicate or fenced answer can predate the commit or follow an external overwrite.
    /// Retire the old slot before HEAD so that a later probe cannot reuse its observation.
    fn recheck_size(&self, writes: &mut AdmissionTickets, tag: &str) -> Option<u64> {
        let PendingWrite::Admit {
            previous,
            staged,
            known_ticket,
            ..
        } = self.pending.as_ref()?
        else {
            return None;
        };
        let key = KnownFiles::key(self.location);
        let observation = writes.begin_recheck(key, *known_ticket)?;
        let size = staged.total_bytes();
        if let Some(file) = previous {
            if self
                .known
                .metas
                .remove_if(key, |entry| Arc::ptr_eq(&entry.file, file))
                .is_some()
            {
                self.stripe.epoch.fetch_add(1, Ordering::Release);
            }
            if observation.is_duplicate()
                && file.strong_etag() == Some(tag)
                && file.meta.size == size
            {
                return None;
            }
        }
        Some(size)
    }

    fn resolve(
        &mut self,
        tag: Option<&str>,
        retirement: Option<PathRetirement<'_>>,
    ) -> Option<WriteFill> {
        self.pending.as_ref()?;
        self.resolve_locked(self.stripe.writes.lock(), tag, retirement)
    }

    /// Close both tickets and retire the old metadata before any block I/O.
    #[expect(
        clippy::expect_used,
        clippy::unwrap_in_result,
        reason = "Only a local owner reserves a write."
    )]
    fn resolve_locked(
        &mut self,
        mut writes: MutexGuard<'_, AdmissionTickets>,
        tag: Option<&str>,
        retirement: Option<PathRetirement<'_>>,
    ) -> Option<WriteFill> {
        let key = KnownFiles::key(self.location);
        let PendingWrite::Admit {
            store,
            known_ticket,
            cache_ticket,
            staged,
            ..
        } = self.pending.take()?
        else {
            self.known
                .apply_path_invalidation(&mut writes, key, MetasMutation::Remove, retirement);
            return None;
        };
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
        self.stripe.epoch.fetch_add(1, Ordering::Release);
        self.stripe.writes.finished(&writes);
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
    had_input_error: bool,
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
                // One bulk error can account for many inputs. Send a final empty
                // batch through the same barrier before the caller sees EOF.
                let mut state = in_flight.lock_state();
                if state.is_drained() && state.paths.is_empty() && !state.overflowed {
                    return Poll::Ready(None);
                }
                in_flight.forget_pending(&state);
                state.pending = 0;
                state.input_errors = 0;
                state.clear_paths();
                return Poll::Ready(Some(Vec::new()));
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
                Err(error) => errors += usize::from(!self.finish_not_found(error)),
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
        WakerRelay::wake_inline(paused);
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
        state.remove_path(path);
        state.finish_items(1);
        self.known.forget_path(path);
    }

    fn finish_not_found(&self, error: &object_store::Error) -> bool {
        let object_store::Error::NotFound { path, .. } = error else {
            return false;
        };
        let Ok(path) = Path::parse(path) else {
            return false;
        };
        let mut state = self.lock_state();
        // A delete error can consume the input error count before the store forwards
        // that input error. Its path remains ambiguous until all results arrive.
        if state.had_input_error || state.overflowed || !state.remove_path(&path) {
            return false;
        }
        state.finish_items(1);
        self.known.forget_path(&path);
        true
    }

    fn failed_input(&self) {
        let mut state = self.lock_state();
        state.input_errors += 1;
        state.had_input_error = true;
        // Sample before the pass so a concurrent insertion forces another pass.
        let observation = self.known.current_observation();
        if state.last_input_failure != Some(observation) {
            self.forget_pending(&state);
            state.last_input_failure = Some(observation);
        }
    }

    fn failed_outputs(&self, errors: usize) {
        let mut state = self.lock_state();
        // An unidentified error can cover a batch. Keep all candidates until the
        // last output or EOF because a read can refill a path between two errors.
        self.forget_pending(&state);
        let forwarded = errors.min(state.input_errors);
        state.input_errors -= forwarded;
        state.finish_items(errors - forwarded);
    }

    fn forget_pending(&self, state: &InFlightDeleteState) {
        if state.overflowed {
            self.known.forget_all_paths();
        } else {
            for path in state.paths.keys() {
                self.known.forget_path(path);
            }
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, InFlightDeleteState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl InFlightDeleteState {
    fn remove_path(&mut self, path: &Path) -> bool {
        let Some(count) = self.paths.get_mut(path) else {
            return false;
        };
        *count -= 1;
        if *count == 0 {
            self.paths.remove(path);
        }
        true
    }

    fn is_drained(&self) -> bool {
        self.pending == 0 && self.input_errors == 0
    }

    fn finish_items(&mut self, count: usize) {
        self.pending = self.pending.saturating_sub(count);
        if self.is_drained() {
            self.clear_paths();
        }
    }

    fn clear_paths(&mut self) {
        self.had_input_error = false;
        self.overflowed = false;
        self.paths.clear();
        if self.paths.capacity() > 64 {
            self.paths.shrink_to_fit();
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
#[cfg(feature = "shuttle")]
mod shuttle_unit_tests;
#[cfg(test)]
mod unit_tests;
