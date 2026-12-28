use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::PoisonError;

use bbtree::BBTreeMap;

use crate::cache::InsertOrAbort;
use crate::io::sync::atomic::{AtomicU64, Ordering};
use crate::io::sync::{Mutex, MutexGuard};

#[derive(Default)]
pub(in crate::cache) struct ObservationCounters {
    current: AtomicU64,
    // Shuttle atomics can yield under the uninstrumented BBTreeMap leaf latch.
    // The latch protects publication, so model the switch after removal instead.
    max_evicted: std::sync::atomic::AtomicU64,
}

pub(in crate::cache) trait SlotObservation: Copy {
    type Counters: Default;
    const SECOND_CHANCE: bool;

    fn from_gen(observed_gen: u64) -> Self;
    fn into_gen(self) -> u64;
    fn record_current(counters: &Self::Counters, observed_gen: u64);
    fn record_evicted(counters: &Self::Counters, evicted_obs: u64);
}

impl SlotObservation for () {
    type Counters = std::sync::atomic::AtomicU64;
    const SECOND_CHANCE: bool = true;

    #[inline]
    fn from_gen(_observed_gen: u64) -> Self {}

    #[inline]
    fn into_gen(self) -> u64 {
        0
    }

    #[inline]
    fn record_current(_counters: &Self::Counters, _observed_gen: u64) {}

    #[inline]
    fn record_evicted(counters: &Self::Counters, _evicted_obs: u64) {
        // Only eviction clears reference bits. A hint can reuse its touch until then.
        counters.fetch_add(1, Ordering::Relaxed);
    }
}

impl SlotObservation for u64 {
    type Counters = ObservationCounters;
    // KnownFiles depends on strict FIFO order for the observation fence.
    const SECOND_CHANCE: bool = false;

    #[inline]
    fn from_gen(observed_gen: u64) -> Self {
        observed_gen
    }

    #[inline]
    fn into_gen(self) -> u64 {
        self
    }

    #[inline]
    fn record_current(counters: &Self::Counters, observed_gen: u64) {
        counters.current.store(observed_gen, Ordering::Release);
    }

    #[inline]
    fn record_evicted(counters: &Self::Counters, evicted_obs: u64) {
        counters
            .max_evicted
            .fetch_max(evicted_obs, Ordering::Release);
    }
}

/// The eviction mutex serializes index updates. Callbacks can run under a leaf latch
/// and must never yield or call back into the path map.
pub(in crate::cache) trait SlotIndex<V> {
    fn on_insert(&self, value: &V);
    fn on_remove(&self, value: &V);
    fn on_read(&self, _value: &V) {}
    fn take_reference(&self, _value: &V) -> bool {
        false
    }
}

impl<V> SlotIndex<V> for () {
    #[inline]
    fn on_insert(&self, _value: &V) {}

    #[inline]
    fn on_remove(&self, _value: &V) {}
}

struct Slot<V, G = ()> {
    fifo_gen: u64,
    observed_gen: G,
    value: V,
}

// Leaf widths for PathTable and ObservedPathMap determine B-tree fanout.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<Slot<std::sync::Arc<()>, ()>>() == 16);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<Slot<std::sync::Arc<()>, u64>>() == 24);

/// Compact FIFO queue storing `(fifo_gen, start, len)` slices into a contiguous byte buffer.
///
/// Keeping `entries` keyed by `Box<[u8]>` preserves `BBTreeMap`'s `Auto` inline-key acceleration
/// for borrowed `&[u8]` lookups on the hot read path, while this buffer avoids a second per-key
/// heap allocation in the eviction queue.
struct EvictionQueue {
    entries: VecDeque<(u64, usize, usize)>,
    bytes: Vec<u8>,
}

impl EvictionQueue {
    const COMPACT_BYTES_FLOOR: usize = 4096;

    fn new() -> Self {
        Self {
            entries: VecDeque::new(),
            bytes: Vec::new(),
        }
    }

    #[cfg(test)]
    fn bytes_len(&self) -> usize {
        self.bytes.len()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes.clear();
    }

    fn reserve(&mut self, additional: usize) {
        self.entries.reserve(additional);
    }

    fn push_back(&mut self, fifo_gen: u64, key: &[u8]) {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(key);
        self.entries.push_back((fifo_gen, start, key.len()));
    }

    fn front(&self) -> (u64, &[u8]) {
        let &(generation, start, len) = self.entries.front().expect("full map");
        (generation, &self.bytes[start..start + len])
    }

    fn rotate_front(&mut self, generation: u64) {
        let (_, start, len) = self.entries.pop_front().expect("queue front");
        let next = self.bytes.len();
        self.bytes.extend_from_within(start..start + len);
        self.entries.push_back((generation, next, len));
    }

    fn pop_front_with<R>(&mut self, visit: impl FnOnce(u64, &[u8]) -> R) -> Option<R> {
        let (fifo_gen, start, len) = self.entries.pop_front()?;
        let out = visit(fifo_gen, &self.bytes[start..start + len]);
        if self.entries.is_empty() {
            self.bytes.clear();
        }
        Some(out)
    }

    fn compact_if_needed(
        &mut self,
        entry_limit: usize,
        mut is_live: impl FnMut(u64, &[u8]) -> bool,
    ) {
        let dead_prefix = self
            .entries
            .front()
            .map_or(self.bytes.len(), |&(_, start, _)| start);
        let too_many_entries = self.entries.len() > entry_limit;
        let too_much_dead_bytes =
            self.bytes.len() > Self::COMPACT_BYTES_FLOOR && dead_prefix >= self.bytes.len() / 2;
        if !too_many_entries {
            if too_much_dead_bytes && dead_prefix > 0 {
                self.bytes.drain(..dead_prefix);
                for (_, start, _) in &mut self.entries {
                    *start -= dead_prefix;
                }
            }
            return;
        }
        let mut next_entries = VecDeque::with_capacity(self.entries.len().min(entry_limit));
        let mut next_bytes = Vec::with_capacity(self.bytes.len().saturating_sub(dead_prefix));
        for (fifo_gen, start, len) in self.entries.drain(..) {
            let key = &self.bytes[start..start + len];
            if is_live(fifo_gen, key) {
                let next_start = next_bytes.len();
                next_bytes.extend_from_slice(key);
                next_entries.push_back((fifo_gen, next_start, len));
            }
        }
        self.entries = next_entries;
        self.bytes = next_bytes;
    }
}

/// Concurrent path-keyed map with lock-free reads over [`BBTreeMap`] and a bounded eviction
/// queue serialized by a single mutex.
///
/// Cold mutations hold the eviction mutex, construct values outside `BBTreeMap` leaf latches, and
/// drop replaced, removed, or evicted values strictly after releasing both leaf latches and the
/// eviction mutex.
pub(in crate::cache) struct BoundedPathMap<V, G: SlotObservation = (), I = ()> {
    index: I,
    entries: BBTreeMap<Box<[u8]>, Slot<V, G>>,
    capacity: NonZeroUsize,
    observations: G::Counters,
    eviction: Mutex<EvictionState>,
}

#[cfg(any(test, feature = "object-store"))]
pub(in crate::cache) type ObservedPathMap<V> = BoundedPathMap<V, u64>;

struct EvictionState {
    queue: EvictionQueue,
    live: usize,
    next_observed_gen: u64,
}

#[cfg(test)]
impl<V> BoundedPathMap<V, ()> {
    pub(in crate::cache) fn new(capacity: NonZeroUsize) -> Self {
        Self::with_index(capacity, ())
    }
}

#[cfg(any(test, feature = "object-store"))]
impl<V> ObservedPathMap<V> {
    pub(in crate::cache) fn new_observed(capacity: NonZeroUsize) -> Self {
        Self::with_index(capacity, ())
    }

    /// Highest observation generation assigned so far (advanced on both new insertions and
    /// in-place replacements).
    #[inline]
    pub(in crate::cache) fn current_observation(&self) -> u64 {
        self.observations.current.load(Ordering::Acquire)
    }

    /// Highest observation generation dropped by capacity eviction so far.
    #[inline]
    pub(in crate::cache) fn max_evicted_observation(&self) -> u64 {
        self.observations.max_evicted.load(Ordering::Acquire)
    }

    /// Lock-free lookup of `key`'s unique monotonic observation generation.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn observation_of(&self, key: &[u8]) -> Option<u64> {
        self.entries.read(key, |_, slot| slot.observed_gen)
    }

    /// Lock-free read path passing both the slot's observation generation and its value.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn read_with_observation<R>(
        &self,
        key: &[u8],
        f: impl FnOnce(u64, &V) -> R,
    ) -> Option<R> {
        self.entries
            .read(key, |_, slot| f(slot.observed_gen, &slot.value))
    }

    /// The constructor receives the new observation under the eviction mutex.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn insert_observed(
        &self,
        key: &[u8],
        make: impl FnOnce(u64) -> V,
    ) -> Option<V> {
        let mut state = self.lock_state();
        let existing_fifo_gen = self.entries.read(key, |_, slot| slot.fifo_gen);
        let (previous, evicted) = self.store_locked_with(&mut state, key, existing_fifo_gen, make);
        drop(state);
        drop(evicted);
        previous
    }

    /// Advances `key`'s monotonic observation generation in place without changing its FIFO
    /// position, returning `(new_obs, extract(&value))` so callers perform any atomic side effects
    /// outside `BBTreeMap` leaf latches.
    #[cfg(any(test, feature = "object-store"))]
    pub(in crate::cache) fn bump_observation<R>(
        &self,
        key: &[u8],
        extract: impl FnOnce(&V) -> R,
    ) -> Option<(u64, R)> {
        let mut state = self.lock_state();
        let next_obs = state.next_observed_gen.wrapping_add(1);
        let extracted = self.entries.update(key, |_, slot| {
            slot.observed_gen = next_obs;
            extract(&slot.value)
        })?;
        state.next_observed_gen = next_obs;
        u64::record_current(&self.observations, next_obs);
        drop(state);
        Some((next_obs, extracted))
    }
}

impl<V: Clone> BoundedPathMap<V, (), BBTreeMap<u64, V>> {
    #[inline]
    pub(in crate::cache) fn contains_id(&self, id: u64) -> bool {
        self.index.contains_key(&id)
    }

    #[inline]
    pub(in crate::cache) fn pass_tag(&self) -> u32 {
        // Reserve `Self::UNTOUCHED_PASS_TAG` (`0x7f_ffff`) so a newly primed hint never matches.
        let tag = (self.observations.load(Ordering::Relaxed) as u32) & Self::UNTOUCHED_PASS_TAG;
        if tag == Self::UNTOUCHED_PASS_TAG {
            0
        } else {
            tag
        }
    }

    pub(in crate::cache) const UNTOUCHED_PASS_TAG: u32 = 0x7f_ffff;

    #[inline]
    pub(in crate::cache) fn touch_id(&self, id: u64) -> bool
    where
        BBTreeMap<u64, V>: SlotIndex<V>,
    {
        self.index
            .read(&id, |_, value| self.index.on_read(value))
            .is_some()
    }

    pub(in crate::cache) fn get_by_id(&self, id: u64) -> Option<V> {
        self.index.read(&id, |_, value| value.clone())
    }

    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    pub(in crate::cache) fn id_entries(&self) -> Vec<(u64, V)> {
        let mut out = Vec::new();
        self.index.scan::<u64, ()>(.., |id, entry| {
            out.push((*id, entry.clone()));
            std::ops::ControlFlow::Continue(())
        });
        out
    }
}

impl<V, G: SlotObservation, I: SlotIndex<V>> BoundedPathMap<V, G, I> {
    pub(in crate::cache) fn with_index(capacity: NonZeroUsize, index: I) -> Self {
        Self {
            index,
            entries: BBTreeMap::new(),
            capacity,
            observations: G::Counters::default(),
            eviction: Mutex::new(EvictionState {
                queue: EvictionQueue::new(),
                live: 0,
                next_observed_gen: 0,
            }),
        }
    }

    pub(in crate::cache) fn capacity(&self) -> NonZeroUsize {
        self.capacity
    }

    /// Lock-free read path using `BBTreeMap::read`'s shared leaf latch.
    #[inline]
    pub(in crate::cache) fn read<R>(&self, key: &[u8], f: impl FnOnce(&V) -> R) -> Option<R> {
        self.entries.read(key, |_, slot| {
            if G::SECOND_CHANCE {
                self.index.on_read(&slot.value);
            }
            f(&slot.value)
        })
    }

    /// Passive read-only lookup that inspects a slot without refreshing second-chance recency.
    #[cfg(any(unix, feature = "object-store"))]
    #[inline]
    pub(in crate::cache) fn peek<R>(&self, key: &[u8], f: impl FnOnce(&V) -> R) -> Option<R> {
        self.entries.read(key, |_, slot| f(&slot.value))
    }

    /// Batch-restores pre-deduplicated `(key, value)` pairs (such as a persisted `LogBase`
    /// snapshot in `PathTable::restore_versions`) into an empty map under a single eviction lock.
    ///
    /// Callers must pass unique keys; in debug builds uniqueness is verified across all input
    /// entries, including any skipped leading overflow prefix. If `entries` exceeds capacity,
    /// older leading entries are skipped and dropped outside locks so only the final `capacity`
    /// entries are inserted in FIFO order.
    pub(in crate::cache) fn restore_unique<'a>(
        &self,
        mut entries: impl ExactSizeIterator<Item = (&'a [u8], V)>,
    ) {
        let overflow = entries.len().saturating_sub(self.capacity.get());
        #[cfg(debug_assertions)]
        let mut seen = std::collections::HashSet::with_capacity(entries.len());
        if overflow > 0 {
            #[cfg(debug_assertions)]
            for (key, value) in entries.by_ref().take(overflow) {
                drop(value);
                assert!(seen.insert(key), "a base names a path once");
            }
            #[cfg(not(debug_assertions))]
            {
                let _ = entries.nth(overflow - 1);
            }
        }
        let kept_count = entries.len();
        let mut state = self.lock_state();
        assert_eq!(state.live, 0, "restore_unique requires an empty map");
        state.queue.clear();
        state.queue.reserve(kept_count);
        for (key, value) in entries {
            #[cfg(debug_assertions)]
            if !seen.insert(key) {
                drop(state);
                drop(value);
                panic!("a base names a path once");
            }
            state.next_observed_gen = state.next_observed_gen.wrapping_add(1);
            let observed_gen = state.next_observed_gen;
            let fifo_gen = observed_gen;
            self.index.on_insert(&value);
            let previous = self
                .entries
                .insert(
                    Box::from(key),
                    Slot {
                        fifo_gen,
                        observed_gen: G::from_gen(observed_gen),
                        value,
                    },
                )
                .or_abort();
            if previous.is_some() {
                drop(state);
                drop(previous);
                panic!("a base names a path once");
            }
            G::record_current(&self.observations, observed_gen);
            state.live += 1;
            state.queue.push_back(fifo_gen, key);
        }
    }

    #[cfg(test)]
    fn insert(&self, key: &[u8], value: V) -> Option<V> {
        self.insert_with_eviction(key, value).0
    }

    /// The result separates a replacement at `key` from a capacity eviction.
    /// A replacement keeps the same queue position.
    pub(in crate::cache) fn insert_with_eviction(
        &self,
        key: &[u8],
        value: V,
    ) -> (Option<V>, Option<V>) {
        let mut state = self.lock_state();
        let existing_fifo_gen = self.entries.read(key, |_, slot| {
            self.index.on_remove(&slot.value);
            slot.fifo_gen
        });
        if existing_fifo_gen.is_some() {
            crate::io::sync::cooperative_yield();
        }
        let (previous, evicted) =
            self.store_locked_with(&mut state, key, existing_fifo_gen, |_| value);
        drop(state);
        (previous, evicted)
    }

    /// Inspects any existing entry at `key` under the eviction mutex; if `reuse` returns
    /// `Some(out)`, returns it without mutating the map. Otherwise constructs `(value, out)`
    /// outside `BBTreeMap` leaf latches and inserts or replaces `key`.
    pub(in crate::cache) fn get_or_replace_with<R>(
        &self,
        key: &[u8],
        reuse: impl FnOnce(&V) -> Option<R>,
        make_value: impl FnOnce() -> (V, R),
    ) -> (R, Option<V>) {
        let mut state = self.lock_state();
        let mut existing_fifo_gen = None;
        if let Some(Some(reused)) = self.entries.read(key, |_, slot| {
            existing_fifo_gen = Some(slot.fifo_gen);
            let result = reuse(&slot.value);
            if result.is_none() {
                self.index.on_remove(&slot.value);
            }
            result
        }) {
            return (reused, None);
        }
        if existing_fifo_gen.is_some() {
            crate::io::sync::cooperative_yield();
        }
        let (value, output) = make_value();
        let (previous, evicted) =
            self.store_locked_with(&mut state, key, existing_fifo_gen, |_| value);
        drop(state);
        drop(previous);
        (output, evicted)
    }

    /// Removes `key` if present, returning any removed value so it drops outside the eviction
    /// mutex.
    pub(in crate::cache) fn remove(&self, key: &[u8]) -> Option<V> {
        self.remove_if(key, |_| true)
    }

    /// Removes `key` if present and `matches` returns true, dropping any removed value outside
    /// leaf latches and the eviction mutex.
    pub(in crate::cache) fn remove_if(
        &self,
        key: &[u8],
        mut matches: impl FnMut(&V) -> bool,
    ) -> Option<V> {
        let mut state = self.lock_state();
        let removed = self
            .entries
            .remove_if(key, |_, slot| {
                if !matches(&slot.value) {
                    return false;
                }
                self.index.on_remove(&slot.value);
                true
            })
            .map(|(_, slot)| {
                state.live -= 1;
                slot.value
            });
        drop(state);
        removed
    }

    /// Scans all currently present values using `BBTreeMap::scan`'s shared leaf latches.
    /// Callers must not perform Shuttle synchronization or blocking operations inside `f`.
    #[cfg(any(test, feature = "__fuzz", feature = "simulation"))]
    pub(in crate::cache) fn for_each_value(&self, mut f: impl FnMut(&V)) {
        self.entries.scan::<Box<[u8]>, ()>(.., |_, slot| {
            f(&slot.value);
            std::ops::ControlFlow::Continue(())
        });
    }

    /// Retains only entries satisfying `keep`, compacting stale FIFO queue entries if needed and
    /// dropping removed values outside the eviction mutex.
    #[cfg(any(unix, test, feature = "object-store"))]
    pub(in crate::cache) fn retain(&self, mut keep: impl FnMut(&[u8], &V) -> bool) {
        let mut removed = Vec::new();
        let mut state = self.lock_state();
        let mut to_remove = Vec::new();
        self.entries.scan::<Box<[u8]>, ()>(.., |key, slot| {
            if !keep(key.as_ref(), &slot.value) {
                self.index.on_remove(&slot.value);
                to_remove.push((key.clone(), slot.fifo_gen));
            }
            std::ops::ControlFlow::Continue(())
        });
        for (key, fifo_gen) in to_remove {
            if let Some((_, slot)) = self
                .entries
                .remove_if(key.as_ref(), |_, slot| slot.fifo_gen == fifo_gen)
            {
                state.live -= 1;
                removed.push(slot.value);
            }
        }
        if state.live == 0 {
            state.queue.clear();
        } else {
            self.compact_queue_if_needed(&mut state);
        }
        drop(state);
        drop(removed);
    }

    #[cfg(test)]
    pub(in crate::cache) fn len(&self) -> usize {
        self.lock_state().live
    }

    #[cfg(test)]
    pub(in crate::cache) fn queue_len(&self) -> usize {
        self.lock_state().queue.len()
    }

    #[cfg(test)]
    pub(in crate::cache) fn queue_bytes_len(&self) -> usize {
        self.lock_state().queue.bytes_len()
    }

    fn store_locked_with(
        &self,
        state: &mut EvictionState,
        key: &[u8],
        existing_fifo_gen: Option<u64>,
        make: impl FnOnce(u64) -> V,
    ) -> (Option<V>, Option<V>) {
        // Each insertion needs at most one victim. A second pass must evict
        // even if concurrent readers touched every slot again.
        let mut evicted = None;
        let mut chances = state.live;
        if existing_fifo_gen.is_none() {
            while state.live >= self.capacity.get() {
                if G::SECOND_CHANCE && chances > 0 {
                    let (generation, oldest) = state.queue.front();
                    let next = state.next_observed_gen.wrapping_add(1);
                    let rotated = self.entries.update(oldest, |_, slot| {
                        if slot.fifo_gen != generation || !self.index.take_reference(&slot.value) {
                            return false;
                        }
                        slot.fifo_gen = next;
                        true
                    });
                    if rotated == Some(true) {
                        chances -= 1;
                        state.next_observed_gen = next;
                        state.queue.rotate_front(next);
                        continue;
                    }
                }
                let Some(removed) = state.queue.pop_front_with(|fifo_gen, oldest| {
                    self.entries
                        .remove_if(oldest, |_, slot| {
                            if slot.fifo_gen != fifo_gen {
                                return false;
                            }
                            // A reader on another stripe must see the fence if it sees a miss.
                            G::record_evicted(&self.observations, slot.observed_gen.into_gen());
                            self.index.on_remove(&slot.value);
                            true
                        })
                        .map(|(_, slot)| slot.value)
                }) else {
                    break;
                };
                if let Some(value) = removed {
                    crate::io::sync::cooperative_yield();
                    state.live -= 1;
                    evicted = Some(value);
                }
            }
        }
        state.next_observed_gen = state.next_observed_gen.wrapping_add(1);
        let observed_gen = state.next_observed_gen;
        let fifo_gen = existing_fifo_gen.unwrap_or(observed_gen);
        let value = make(observed_gen);
        self.index.on_insert(&value);
        crate::io::sync::cooperative_yield();
        let slot = Slot {
            fifo_gen,
            observed_gen: G::from_gen(observed_gen),
            value,
        };
        let previous = if existing_fifo_gen.is_some() {
            self.entries
                .update(key, |_, old| std::mem::replace(old, slot))
        } else {
            self.entries.insert(Box::from(key), slot).or_abort()
        }
        .map(|old| old.value);
        debug_assert_eq!(previous.is_some(), existing_fifo_gen.is_some());
        // Publish `current` after inserting into `entries` so any reader that sees
        // `current_observation >= observed_gen` via Acquire is guaranteed to observe the
        // insertion or replacement in `entries`.
        G::record_current(&self.observations, observed_gen);
        if existing_fifo_gen.is_none() {
            state.live += 1;
            state.queue.push_back(fifo_gen, key);
            self.compact_queue_if_needed(state);
        }
        (previous, evicted)
    }

    fn compact_queue_if_needed(&self, state: &mut EvictionState) {
        let limit = self.capacity.get().saturating_mul(2).max(16);
        state.queue.compact_if_needed(limit, |fifo_gen, key| {
            self.entries.read(key, |_, slot| slot.fifo_gen == fifo_gen) == Some(true)
        });
    }

    fn lock_state(&self) -> MutexGuard<'_, EvictionState> {
        self.eviction.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::sync::Arc;

    #[test]
    fn fifo_eviction_and_in_place_updates_bound_entries_and_queue() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let map = ObservedPathMap::new_observed(NonZeroUsize::new(3).unwrap());
            assert_eq!(map.insert(b"a", 1), None);
            assert_eq!(map.insert(b"b", 2), None);
            assert_eq!(map.insert(b"c", 3), None);
            assert_eq!(map.len(), 3);
            assert_eq!(map.queue_len(), 3);

            // Updating an existing key keeps its FIFO slot without growing the queue.
            for v in 10..50 {
                assert!(map.insert(b"a", v).is_some());
            }
            assert_eq!(map.len(), 3);
            assert_eq!(map.queue_len(), 3);

            // Inserting a 4th distinct key evicts `a` (oldest FIFO slot, observation 43).
            assert_eq!(map.current_observation(), 43);
            assert_eq!(map.max_evicted_observation(), 0);
            assert_eq!(map.insert(b"d", 4), None);
            assert_eq!(map.current_observation(), 44);
            assert_eq!(map.max_evicted_observation(), 43);
            assert_eq!(map.len(), 3);
            assert_eq!(map.read(b"a", |v| *v), None);
            assert_eq!(map.read(b"b", |v| *v), Some(2));
            assert_eq!(map.read(b"c", |v| *v), Some(3));
            assert_eq!(map.read(b"d", |v| *v), Some(4));

            // `remove_if` removes only when the predicate matches and does not advance
            // `max_evicted_observation`.
            assert_eq!(map.remove_if(b"b", |v| *v == 99), None);
            assert_eq!(map.read(b"b", |v| *v), Some(2));
            assert_eq!(map.remove_if(b"b", |v| *v == 2), Some(2));
            assert_eq!(map.read(b"b", |v| *v), None);
            assert_eq!(map.len(), 2);
            assert_eq!(map.max_evicted_observation(), 43);

            // `bump_observation` advances `current_observation` in place without changing FIFO
            // order or growing the eviction queue.
            assert_eq!(map.bump_observation(b"missing", |v| *v), None);
            assert_eq!(map.bump_observation(b"c", |v| *v), Some((45, 3)));
            assert_eq!(map.current_observation(), 45);
            assert_eq!(map.len(), 2);
            assert_eq!(map.insert(b"e", 5), None);
            assert_eq!(map.insert(b"f", 6), None);
            assert_eq!(
                map.read(b"c", |v| *v),
                None,
                "FIFO order preserved across bump_observation"
            );
            assert_eq!(map.max_evicted_observation(), 45);
        });
    }

    #[test]
    fn forget_churn_compacts_stale_queue_entries_and_preserves_reinserted_key() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let map = BoundedPathMap::new(NonZeroUsize::new(4).unwrap());

            // Repeatedly insert and remove the same key: queue stays <= max(16, 2 * cap).
            for step in 0..200u64 {
                map.insert(b"churn", step);
                assert_eq!(map.remove(b"churn"), Some(step));
                assert!(map.queue_len() <= 16, "queue_len={}", map.queue_len());
            }
            assert_eq!(map.len(), 0);

            // Re-inserting `a` after removal gives it a fresh generation so stale queue slots
            // never evict the re-inserted `a` ahead of older `b`.
            let map2 = BoundedPathMap::new(NonZeroUsize::new(2).unwrap());
            map2.insert(b"a", 1);
            assert_eq!(map2.remove(b"a"), Some(1));
            map2.insert(b"b", 2);
            map2.insert(b"a", 3);
            map2.insert(b"c", 4);
            assert_eq!(
                map2.read(b"b", |v| *v),
                None,
                "older `b` evicted before newer `a`"
            );
            assert_eq!(map2.read(b"a", |v| *v), Some(3));
            assert_eq!(map2.read(b"c", |v| *v), Some(4));
        });
    }

    #[test]
    fn values_drop_outside_eviction_mutex_and_leaf_latches() {
        struct ReentrantOnDrop {
            map: Arc<BoundedPathMap<Option<ReentrantOnDrop>>>,
        }

        impl Drop for ReentrantOnDrop {
            fn drop(&mut self) {
                // Re-acquiring the eviction mutex and leaf latch during `Drop` would deadlock if
                // dropped while either is held.
                let _ = self.map.len();
                let _ = self.map.read(b"a", |_| ());
            }
        }

        crate::io::test_schedule::TestSchedule::once(|| {
            let map: Arc<BoundedPathMap<Option<ReentrantOnDrop>>> =
                Arc::new(BoundedPathMap::new(NonZeroUsize::new(1).unwrap()));
            let val = || {
                Some(ReentrantOnDrop {
                    map: Arc::clone(&map),
                })
            };
            map.insert(b"a", val());
            map.insert(b"a", val()); // replaced value drop (insert)
            map.get_or_replace_with(b"a", |_| None, || (val(), ())); // replaced value drop
            map.insert(b"b", val()); // evicted value drop
            map.remove(b"b"); // removed value drop
            map.insert(b"c", val());
            map.retain(|_, _| false); // retained-out value drop
            assert_eq!(map.len(), 0);
        });
    }

    #[test]
    fn restore_unique_keeps_fifo_tail_and_drops_overflow_outside_locks() {
        struct ReentrantOnDrop {
            id: usize,
            map: Arc<BoundedPathMap<ReentrantOnDrop>>,
        }

        impl Drop for ReentrantOnDrop {
            fn drop(&mut self) {
                let _ = self.map.len();
                let _ = self.map.read(b"k4", |_| ());
            }
        }

        crate::io::test_schedule::TestSchedule::once(|| {
            let map: Arc<BoundedPathMap<ReentrantOnDrop>> =
                Arc::new(BoundedPathMap::new(NonZeroUsize::new(2).unwrap()));
            let keys: Vec<Vec<u8>> = (0..5).map(|i| format!("k{i}").into_bytes()).collect();
            let items: Vec<(&[u8], ReentrantOnDrop)> = keys
                .iter()
                .enumerate()
                .map(|(id, key)| {
                    (
                        key.as_slice(),
                        ReentrantOnDrop {
                            id,
                            map: Arc::clone(&map),
                        },
                    )
                })
                .collect();
            map.restore_unique(items.into_iter());
            assert_eq!(map.len(), 2);
            assert_eq!(map.queue_len(), 2);
            assert_eq!(map.read(b"k0", |v| v.id), None);
            assert_eq!(map.read(b"k2", |v| v.id), None);
            assert_eq!(map.read(b"k3", |v| v.id), Some(3));
            assert_eq!(map.read(b"k4", |v| v.id), Some(4));

            // Next insert evicts `k3` (oldest of the kept FIFO tail).
            map.insert(
                b"k5",
                ReentrantOnDrop {
                    id: 5,
                    map: Arc::clone(&map),
                },
            );
            assert_eq!(map.read(b"k3", |v| v.id), None);
            assert_eq!(map.read(b"k4", |v| v.id), Some(4));
            assert_eq!(map.read(b"k5", |v| v.id), Some(5));

            map.retain(|_, _| false);
            assert_eq!(map.len(), 0);
        });
    }

    #[test]
    fn eviction_queue_compacts_dead_key_bytes_under_churn() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let map = BoundedPathMap::new(NonZeroUsize::new(2).unwrap());
            for i in 0..200usize {
                let key = format!("path/{i:060}");
                assert_eq!(map.insert(key.as_bytes(), i), None);
                assert!(
                    map.queue_bytes_len() <= EvictionQueue::COMPACT_BYTES_FLOOR + key.len() * 2,
                    "queue_bytes_len={} grew unbounded at step {i}",
                    map.queue_bytes_len()
                );
            }
            assert_eq!(map.len(), 2);
            assert_eq!(
                map.read(format!("path/{:060}", 198).as_bytes(), |v| *v),
                Some(198)
            );
            assert_eq!(
                map.read(format!("path/{:060}", 199).as_bytes(), |v| *v),
                Some(199)
            );
        });
    }

    #[test]
    fn eviction_queue_compacts_dead_prefix_with_zero_liveness_lookups() {
        let mut queue = EvictionQueue::new();
        let cap = 4usize;
        let entry_limit = cap * 2;
        let mut liveness_calls = 0usize;
        let mut compacted_count = 0usize;

        for i in 0..cap {
            let key = format!("path/{i:060}");
            queue.push_back(i as u64 + 1, key.as_bytes());
        }
        for i in cap..200 {
            let popped = queue.pop_front_with(|generation, key| (generation, key.to_vec()));
            let expected_idx = i - cap;
            assert_eq!(
                popped,
                Some((
                    expected_idx as u64 + 1,
                    format!("path/{expected_idx:060}").into_bytes()
                ))
            );
            let key = format!("path/{i:060}");
            queue.push_back(i as u64 + 1, key.as_bytes());
            let before = queue.bytes_len();
            queue.compact_if_needed(entry_limit, |_, _| {
                liveness_calls += 1;
                true
            });
            if queue.bytes_len() < before {
                compacted_count += 1;
            }
        }

        assert!(
            compacted_count > 0,
            "expected dead-prefix byte slide compaction to trigger under FIFO churn"
        );
        assert_eq!(
            liveness_calls, 0,
            "dead-prefix byte slide must not invoke is_live when entries.len() <= entry_limit"
        );
        assert_eq!(queue.len(), cap);
        for i in (200 - cap)..200 {
            let popped = queue.pop_front_with(|generation, key| (generation, key.to_vec()));
            assert_eq!(
                popped,
                Some((i as u64 + 1, format!("path/{i:060}").into_bytes()))
            );
        }
        assert_eq!(queue.len(), 0);
        assert_eq!(queue.bytes_len(), 0);

        // When entries exceed `entry_limit`, `compact_if_needed` filters stale entries via `is_live`.
        for i in 0..(entry_limit + 2) {
            queue.push_back(i as u64 + 1, format!("stale/{i}").as_bytes());
        }
        queue.compact_if_needed(entry_limit, |generation, _| {
            liveness_calls += 1;
            generation % 2 == 0
        });
        assert_eq!(liveness_calls, entry_limit + 2);
        assert_eq!(queue.len(), (entry_limit + 2) / 2);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "a base names a path once")]
    fn restore_unique_panics_on_duplicate_key_in_overflow() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let map = BoundedPathMap::new(NonZeroUsize::new(2).unwrap());
            let items: Vec<(&[u8], usize)> = vec![(b"dup", 1), (b"k1", 2), (b"dup", 3), (b"k2", 4)];
            map.restore_unique(items.into_iter());
        });
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "a base names a path once")]
    fn restore_unique_panics_on_duplicate_keys_within_overflow() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let map = BoundedPathMap::new(NonZeroUsize::new(2).unwrap());
            let items: Vec<(&[u8], usize)> = vec![(b"dup", 1), (b"dup", 2), (b"k1", 3), (b"k2", 4)];
            map.restore_unique(items.into_iter());
        });
    }
}
