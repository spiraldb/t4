use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::PoisonError;
#[cfg(any(test, feature = "object-store"))]
use std::sync::atomic::AtomicU64 as StdAtomicU64;

use bbtree::BBTreeMap;

use crate::cache::InsertOrAbort;
#[cfg(any(test, feature = "object-store"))]
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
#[cfg(any(test, feature = "object-store"))]
use crate::io::sync::atomic::AtomicU64;
#[cfg(any(test, feature = "object-store"))]
use crate::io::sync::atomic::AtomicUsize;
#[cfg(any(test, feature = "object-store"))]
use crate::io::sync::atomic::Ordering;
use crate::io::sync::cooperative_yield;

/// The eviction mutex serializes index updates. Callbacks under a leaf latch
/// must never yield or call back into the path map.
pub(in crate::cache) trait SlotIndex<V> {
    type Header;
    const SECOND_CHANCE: bool;
    fn on_insert(&self, value: &mut V, fifo_gen: u64, observed_gen: u64) -> Self::Header;
    fn fifo_gen(header: &Self::Header, value: &V) -> u64;
    fn on_remove(&self, _value: &V) {}
    fn take_reference(_value: &V) -> bool {
        false
    }
    fn record_current(&self, _observed_gen: u64) {}
    fn record_evicted(&self, header: &Self::Header, value: &V, cleared_references: bool);
}

#[cfg(any(test, feature = "object-store"))]
#[derive(Default)]
pub(in crate::cache) struct ObservationCounters {
    current: AtomicU64,
    // Shuttle atomics can yield under the uninstrumented BBTreeMap leaf latch.
    max_evicted: StdAtomicU64,
}

#[cfg(any(test, feature = "object-store"))]
#[derive(Debug, Default)]
pub(in crate::cache) struct Observations {
    // The leaf latch orders access. Shared snapshots rule out plain mutable fields.
    fifo_gen: StdAtomicU64,
    observed_gen: StdAtomicU64,
    lineage_gen: StdAtomicU64,
}

#[cfg(feature = "object-store")]
impl Observations {
    pub(in crate::cache) fn inherit_lineage(&self, previous: &Self) {
        if let Some(lineage) = previous.lineage() {
            self.lineage_gen.store(lineage, Ordering::Relaxed);
        }
    }

    pub(in crate::cache) fn lineage(&self) -> Option<u64> {
        (self.observed_gen.load(Ordering::Relaxed) != 0)
            .then(|| self.lineage_gen.load(Ordering::Relaxed))
    }
}

#[cfg(any(test, feature = "object-store"))]
impl<V: AsRef<Observations>> SlotIndex<V> for ObservationCounters {
    type Header = ();
    // The observation fence requires strict FIFO order.
    const SECOND_CHANCE: bool = false;

    fn on_insert(&self, value: &mut V, fifo_gen: u64, observed_gen: u64) {
        let slot = value.as_ref();
        // An in-place metadata upgrade keeps the first observation in its lineage.
        if slot.lineage_gen.load(Ordering::Relaxed) == 0 {
            slot.lineage_gen.store(observed_gen, Ordering::Relaxed);
        }
        slot.fifo_gen.store(fifo_gen, Ordering::Relaxed);
        slot.observed_gen.store(observed_gen, Ordering::Relaxed);
    }

    fn fifo_gen(_: &(), value: &V) -> u64 {
        value.as_ref().fifo_gen.load(Ordering::Relaxed)
    }

    fn record_current(&self, observed_gen: u64) {
        self.current.store(observed_gen, Ordering::Release);
    }

    fn record_evicted(&self, _: &(), value: &V, _: bool) {
        self.max_evicted.fetch_max(
            value.as_ref().observed_gen.load(Ordering::Relaxed),
            Ordering::Release,
        );
    }
}

pub(in crate::cache) struct Slot<V, I: SlotIndex<V>> {
    header: I::Header,
    value: V,
}

#[must_use]
pub(in crate::cache) enum Mutation<V, R> {
    Reused(R),
    Inserted,
    Replaced(V),
    Evicted(V),
}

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

    #[expect(clippy::expect_used, reason = "A full map always has a FIFO entry.")]
    fn front(&self) -> (u64, &[u8]) {
        let &(generation, start, len) = self.entries.front().expect("full map");
        (generation, &self.bytes[start..start + len])
    }

    #[expect(clippy::expect_used, reason = "A full map always has a FIFO entry.")]
    fn rotate_front(&mut self) {
        let (generation, start, len) = self.entries.pop_front().expect("queue front");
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
pub(in crate::cache) struct BoundedPathMap<V, I: SlotIndex<V>> {
    index: I,
    entries: BBTreeMap<Box<[u8]>, Slot<V, I>>,
    capacity: NonZeroUsize,
    #[cfg(any(test, feature = "object-store"))]
    promoted_capacity: Option<Arc<AtomicUsize>>,
    eviction: Mutex<EvictionState>,
}

#[cfg(any(test, feature = "object-store"))]
pub(in crate::cache) type ObservedPathMap<V> = BoundedPathMap<V, ObservationCounters>;

struct EvictionState {
    queue: EvictionQueue,
    live: usize,
    next_observed_gen: u64,
}

#[cfg(any(test, feature = "object-store"))]
impl<V: AsRef<Observations>> ObservedPathMap<V> {
    pub(in crate::cache) fn new_observed(capacity: NonZeroUsize) -> Self {
        Self::with_index(capacity, ObservationCounters::default())
    }

    /// Highest observation generation assigned so far (advanced on both new insertions and
    /// in-place replacements).
    #[inline]
    pub(in crate::cache) fn current_observation(&self) -> u64 {
        self.index.current.load(Ordering::Acquire)
    }

    /// Highest observation generation dropped by capacity eviction so far.
    #[inline]
    pub(in crate::cache) fn max_evicted_observation(&self) -> u64 {
        self.index.max_evicted.load(Ordering::Acquire)
    }

    /// Lock-free lookup of `key`'s unique monotonic observation generation.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn observation_of(&self, key: &[u8]) -> Option<u64> {
        self.read_with_observation(key, |obs, _| obs)
    }

    /// Lock-free read path passing both the slot's observation generation and its value.
    #[cfg(feature = "object-store")]
    pub(in crate::cache) fn read_with_observation<R>(
        &self,
        key: &[u8],
        f: impl FnOnce(u64, &V) -> R,
    ) -> Option<R> {
        self.entries.read(key, |_, slot| {
            f(
                slot.value.as_ref().observed_gen.load(Ordering::Relaxed),
                &slot.value,
            )
        })
    }

    /// The constructor receives the new observation under the eviction mutex.
    pub(in crate::cache) fn insert_observed(
        &self,
        key: &[u8],
        make: impl FnOnce(u64) -> V,
    ) -> Option<V> {
        match self.mutate(key, |_, _| None::<()>, make) {
            Mutation::Replaced(previous) => Some(previous),
            _ => None,
        }
    }

    #[inline]
    pub(in crate::cache) fn read<R>(&self, key: &[u8], f: impl FnOnce(&V) -> R) -> Option<R> {
        self.peek(key, |_, value| f(value))
    }

    /// Advances `key`'s monotonic observation generation in place without changing its FIFO
    /// position, returning `(new_obs, extract(&value))` so callers perform any atomic side effects
    /// outside `BBTreeMap` leaf latches.
    pub(in crate::cache) fn bump_observation<R>(
        &self,
        key: &[u8],
        extract: impl FnOnce(&V) -> R,
    ) -> Option<(u64, R)> {
        let mut state = self.lock_state();
        let next_obs = state.next_observed_gen.wrapping_add(1);
        let extracted = self.entries.update(key, |_, slot| {
            slot.value
                .as_ref()
                .observed_gen
                .store(next_obs, Ordering::Relaxed);
            extract(&slot.value)
        })?;
        state.next_observed_gen = next_obs;
        self.index.current.store(next_obs, Ordering::Release);
        drop(state);
        Some((next_obs, extracted))
    }
}

impl<V, I: SlotIndex<V>> BoundedPathMap<V, I> {
    pub(in crate::cache) fn index(&self) -> &I {
        &self.index
    }

    pub(in crate::cache) fn with_index(capacity: NonZeroUsize, index: I) -> Self {
        Self {
            index,
            entries: BBTreeMap::new(),
            capacity,
            #[cfg(any(test, feature = "object-store"))]
            promoted_capacity: None,
            eviction: Mutex::new(EvictionState {
                queue: EvictionQueue::new(),
                live: 0,
                next_observed_gen: 0,
            }),
        }
    }

    /// The shared client publishes its local limit once at takeover.
    #[cfg(any(test, feature = "object-store"))]
    pub(in crate::cache) fn with_promoted_capacity(
        mut self,
        promoted: Option<Arc<AtomicUsize>>,
    ) -> Self {
        self.promoted_capacity = promoted;
        self
    }

    pub(in crate::cache) fn capacity(&self) -> NonZeroUsize {
        #[cfg(any(test, feature = "object-store"))]
        if let Some(promoted) = &self.promoted_capacity
            && let Some(capacity) = NonZeroUsize::new(promoted.load(Ordering::Acquire))
        {
            return capacity.max(self.capacity);
        }
        self.capacity
    }

    /// A passive lookup leaves the reference bit intact.
    #[inline]
    pub(in crate::cache) fn peek<R>(
        &self,
        key: &[u8],
        f: impl FnOnce(&I::Header, &V) -> R,
    ) -> Option<R> {
        self.entries
            .read(key, |_, slot| f(&slot.header, &slot.value))
    }

    /// Batch-restores pre-deduplicated `(key, value)` pairs (such as a persisted `LogBase`
    /// snapshot in `PathTable::restore_versions`) into an empty map under a single eviction lock.
    ///
    /// Callers must pass unique keys; in debug builds uniqueness is verified across all input
    /// entries, including any skipped leading overflow prefix. If `entries` exceeds capacity,
    /// older leading entries are skipped and dropped outside locks so only the final `capacity`
    /// entries are inserted in FIFO order.
    #[expect(
        clippy::panic,
        reason = "A duplicate path violates the base snapshot invariant."
    )]
    pub(in crate::cache) fn restore_unique<'a>(
        &self,
        mut entries: impl ExactSizeIterator<Item = (&'a [u8], V)>,
    ) {
        let overflow = entries.len().saturating_sub(self.capacity().get());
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
                drop(entries.nth(overflow - 1));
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
            let mut value = value;
            let header = self.index.on_insert(&mut value, fifo_gen, observed_gen);
            let previous = self
                .entries
                .insert(Box::from(key), Slot { header, value })
                .or_abort();
            if previous.is_some() {
                drop(state);
                drop(previous);
                panic!("a base names a path once");
            }
            self.index.record_current(observed_gen);
            state.live += 1;
            state.queue.push_back(fifo_gen, key);
        }
    }

    /// Inspect the old slot under its shared latch. Construct the new value
    /// outside the latch. A replacement keeps the key and its FIFO position.
    #[expect(
        clippy::expect_used,
        reason = "The eviction mutex protects the existing key."
    )]
    pub(in crate::cache) fn mutate<R>(
        &self,
        key: &[u8],
        reuse: impl FnOnce(&I::Header, &V) -> Option<R>,
        make: impl FnOnce(u64) -> V,
    ) -> Mutation<V, R> {
        let mut state = self.lock_state();
        let mut fifo = None;
        if let Some(Some(result)) = self.peek(key, |header, value| {
            let result = reuse(header, value);
            if result.is_none() {
                self.index.on_remove(value);
                fifo = Some(I::fifo_gen(header, value));
            }
            result
        }) {
            return Mutation::Reused(result);
        }
        if fifo.is_some() {
            cooperative_yield();
        }
        let victim = (fifo.is_none() && state.live == self.capacity().get())
            .then(|| self.evict_one_locked(&mut state));
        state.next_observed_gen = state.next_observed_gen.wrapping_add(1);
        let observed_gen = state.next_observed_gen;
        let mut value = make(observed_gen);
        let header = self
            .index
            .on_insert(&mut value, fifo.unwrap_or(observed_gen), observed_gen);
        cooperative_yield();
        let slot = Slot { header, value };
        let outcome = if fifo.is_some() {
            let old = self
                .entries
                .update(key, |_, old| std::mem::replace(old, slot))
                .expect("the eviction mutex protects the existing key");
            Mutation::Replaced(old.value)
        } else {
            let previous = self.entries.insert(Box::from(key), slot).or_abort();
            debug_assert!(previous.is_none());
            state.live += 1;
            state.queue.push_back(observed_gen, key);
            self.compact_queue_if_needed(&mut state);
            victim.map_or(Mutation::Inserted, Mutation::Evicted)
        };
        // Publish the observation only after the leaf contains the new value.
        self.index.record_current(observed_gen);
        drop(state);
        outcome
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
    pub(in crate::cache) fn for_each_slot(&self, mut f: impl FnMut(&I::Header, &V)) {
        self.entries.scan::<Box<[u8]>, ()>(.., |_, slot| {
            f(&slot.header, &slot.value);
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
                to_remove.push((key.clone(), I::fifo_gen(&slot.header, &slot.value)));
            }
            std::ops::ControlFlow::Continue(())
        });
        for (key, fifo_gen) in to_remove {
            if let Some((_, slot)) = self.entries.remove_if(key.as_ref(), |_, slot| {
                I::fifo_gen(&slot.header, &slot.value) == fifo_gen
            }) {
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

    #[expect(clippy::expect_used, reason = "A full map always has a FIFO entry.")]
    fn evict_one_locked(&self, state: &mut EvictionState) -> V {
        // Each live entry gets at most one chance, even if readers touch it again.
        let mut chances = state.live;
        loop {
            if I::SECOND_CHANCE && chances > 0 {
                let (generation, oldest) = state.queue.front();
                let rotate = self.peek(oldest, |header, value| {
                    I::fifo_gen(header, value) == generation && I::take_reference(value)
                });
                if rotate == Some(true) {
                    chances -= 1;
                    state.queue.rotate_front();
                    continue;
                }
            }
            let removed = state
                .queue
                .pop_front_with(|generation, oldest| {
                    self.entries.remove_if(oldest, |_, slot| {
                        if I::fifo_gen(&slot.header, &slot.value) != generation {
                            return false;
                        }
                        // A reader on another stripe must see the fence if it sees a miss.
                        self.index
                            .record_evicted(&slot.header, &slot.value, chances != state.live);
                        self.index.on_remove(&slot.value);
                        true
                    })
                })
                .expect("a full map has a FIFO entry");
            if let Some((_, slot)) = removed {
                cooperative_yield();
                state.live -= 1;
                return slot.value;
            }
        }
    }

    fn compact_queue_if_needed(&self, state: &mut EvictionState) {
        let limit = self.capacity().get().saturating_mul(2).max(16);
        state.queue.compact_if_needed(limit, |fifo_gen, key| {
            self.entries.read(key, |_, slot| {
                I::fifo_gen(&slot.header, &slot.value) == fifo_gen
            }) == Some(true)
        });
    }

    fn lock_state(&self) -> MutexGuard<'_, EvictionState> {
        self.eviction.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::test_schedule::TestSchedule;

    type TestMap<V> = ObservedPathMap<TestEntry<V>>;

    struct TestEntry<V> {
        observations: Observations,
        value: V,
    }

    impl<V> TestEntry<V> {
        fn new(value: V) -> Self {
            Self {
                observations: Observations::default(),
                value,
            }
        }
    }

    impl<V> AsRef<Observations> for TestEntry<V> {
        fn as_ref(&self) -> &Observations {
            &self.observations
        }
    }

    impl<V> ObservedPathMap<TestEntry<V>> {
        fn insert(&self, key: &[u8], value: V) -> Option<V> {
            self.insert_observed(key, |_| TestEntry::new(value))
                .map(|entry| entry.value)
        }
    }

    #[test]
    fn promoted_capacity_defers_eviction_and_preserves_fifo_order() {
        TestSchedule::once(|| {
            let promoted = Arc::new(AtomicUsize::new(0));
            let map = TestMap::new_observed(NonZeroUsize::MIN)
                .with_promoted_capacity(Some(Arc::clone(&promoted)));
            assert_eq!(map.capacity().get(), 1);
            map.insert(b"a", 1);
            promoted.store(3, Ordering::Release);
            assert_eq!(map.capacity().get(), 3);
            map.insert(b"b", 2);
            map.insert(b"c", 3);
            assert_eq!(map.len(), 3);
            assert_eq!(map.max_evicted_observation(), 0);
            map.insert(b"d", 4);
            assert_eq!(map.len(), 3);
            assert_eq!(map.max_evicted_observation(), 1);
            assert_eq!(map.read(b"a", |entry| entry.value), None);
            assert_eq!(map.read(b"b", |entry| entry.value), Some(2));
        });
    }

    #[test]
    fn promotion_cannot_reduce_the_base_capacity() {
        TestSchedule::once(|| {
            let map = TestMap::<u8>::new_observed(NonZeroUsize::new(2).unwrap())
                .with_promoted_capacity(Some(Arc::new(AtomicUsize::new(1))));
            assert_eq!(map.capacity().get(), 2);
        });
    }

    #[test]
    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    fn fifo_eviction_and_in_place_updates_bound_entries_and_queue() {
        TestSchedule::once(|| {
            let map = ObservedPathMap::new_observed(NonZeroUsize::new(3).unwrap());
            assert_eq!(map.insert(b"a", 1), None);
            assert_eq!(map.insert(b"b", 2), None);
            assert_eq!(map.insert(b"c", 3), None);
            assert_eq!(map.len(), 3);
            assert_eq!(map.queue_len(), 3);

            let key_ptr = || {
                map.entries
                    .read(b"a".as_slice(), |key, _| key.as_ptr())
                    .unwrap()
            };
            let original = key_ptr();
            for v in 10..50 {
                assert!(map.insert(b"a", v).is_some());
                assert_eq!(key_ptr(), original);
            }
            let reused = map.mutate(b"a", |_, entry| Some(entry.value), |_| panic!("duplicate"));
            assert!(matches!(reused, Mutation::Reused(49)));
            assert_eq!(map.len(), 3);
            assert_eq!(map.queue_len(), 3);

            // Inserting a 4th distinct key evicts `a` (oldest FIFO slot, observation 43).
            assert_eq!(map.current_observation(), 43);
            assert_eq!(map.max_evicted_observation(), 0);
            assert_eq!(map.insert(b"d", 4), None);
            assert_eq!(map.current_observation(), 44);
            assert_eq!(map.max_evicted_observation(), 43);
            assert_eq!(map.len(), 3);
            assert_eq!(map.read(b"a", |entry| entry.value), None);
            assert_eq!(map.read(b"b", |entry| entry.value), Some(2));
            assert_eq!(map.read(b"c", |entry| entry.value), Some(3));
            assert_eq!(map.read(b"d", |entry| entry.value), Some(4));

            // `remove_if` removes only when the predicate matches and does not advance
            // `max_evicted_observation`.
            assert_eq!(
                map.remove_if(b"b", |entry| entry.value == 99)
                    .map(|entry| entry.value),
                None
            );
            assert_eq!(map.read(b"b", |entry| entry.value), Some(2));
            assert_eq!(
                map.remove_if(b"b", |entry| entry.value == 2)
                    .map(|entry| entry.value),
                Some(2)
            );
            assert_eq!(map.read(b"b", |entry| entry.value), None);
            assert_eq!(map.len(), 2);
            assert_eq!(map.max_evicted_observation(), 43);

            // `bump_observation` advances `current_observation` in place without changing FIFO
            // order or growing the eviction queue.
            assert_eq!(map.bump_observation(b"missing", |entry| entry.value), None);
            assert_eq!(
                map.bump_observation(b"c", |entry| entry.value),
                Some((45, 3))
            );
            assert_eq!(map.current_observation(), 45);
            assert_eq!(map.len(), 2);
            assert_eq!(map.insert(b"e", 5), None);
            assert_eq!(map.insert(b"f", 6), None);
            assert_eq!(
                map.read(b"c", |entry| entry.value),
                None,
                "FIFO order preserved across bump_observation"
            );
            assert_eq!(map.max_evicted_observation(), 45);
        });
    }

    #[test]
    fn forget_churn_compacts_stale_queue_entries_and_preserves_reinserted_key() {
        TestSchedule::once(|| {
            let map = ObservedPathMap::new_observed(NonZeroUsize::new(4).unwrap());

            // Repeatedly insert and remove the same key: queue stays <= max(16, 2 * cap).
            for step in 0..200u64 {
                map.insert(b"churn", step);
                assert_eq!(map.remove(b"churn").map(|entry| entry.value), Some(step));
                assert!(map.queue_len() <= 16, "queue_len={}", map.queue_len());
            }
            assert_eq!(map.len(), 0);

            // Re-inserting `a` after removal gives it a fresh generation so stale queue slots
            // never evict the re-inserted `a` ahead of older `b`.
            let map2 = ObservedPathMap::new_observed(NonZeroUsize::new(2).unwrap());
            map2.insert(b"a", 1);
            assert_eq!(map2.remove(b"a").map(|entry| entry.value), Some(1));
            map2.insert(b"b", 2);
            map2.insert(b"a", 3);
            map2.insert(b"c", 4);
            assert_eq!(
                map2.read(b"b", |entry| entry.value),
                None,
                "older `b` evicted before newer `a`"
            );
            assert_eq!(map2.read(b"a", |entry| entry.value), Some(3));
            assert_eq!(map2.read(b"c", |entry| entry.value), Some(4));
        });
    }

    #[test]
    fn values_drop_outside_eviction_mutex_and_leaf_latches() {
        struct ReentrantOnDrop {
            map: Arc<TestMap<Option<ReentrantOnDrop>>>,
        }

        impl Drop for ReentrantOnDrop {
            fn drop(&mut self) {
                // Re-acquiring the eviction mutex and leaf latch during `Drop` would deadlock if
                // dropped while either is held.
                let _ = self.map.len();
                let _ = self.map.read(b"a", |_| ());
            }
        }

        TestSchedule::once(|| {
            let map: Arc<TestMap<Option<ReentrantOnDrop>>> =
                Arc::new(ObservedPathMap::new_observed(NonZeroUsize::new(1).unwrap()));
            let val = || {
                Some(ReentrantOnDrop {
                    map: Arc::clone(&map),
                })
            };
            map.insert(b"a", val());
            map.insert(b"a", val()); // replaced value drop (insert)
            drop(map.mutate(b"a", |_, _| None::<()>, |_| TestEntry::new(val()))); // replaced value drop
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
            map: Arc<TestMap<ReentrantOnDrop>>,
        }

        impl Drop for ReentrantOnDrop {
            fn drop(&mut self) {
                let _ = self.map.len();
                let _ = self.map.read(b"k4", |_| ());
            }
        }

        TestSchedule::once(|| {
            let map: Arc<TestMap<ReentrantOnDrop>> =
                Arc::new(ObservedPathMap::new_observed(NonZeroUsize::new(2).unwrap()));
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
            map.restore_unique(
                items
                    .into_iter()
                    .map(|(key, value)| (key, TestEntry::new(value))),
            );
            assert_eq!(map.len(), 2);
            assert_eq!(map.queue_len(), 2);
            assert_eq!(map.read(b"k0", |entry| entry.value.id), None);
            assert_eq!(map.read(b"k2", |entry| entry.value.id), None);
            assert_eq!(map.read(b"k3", |entry| entry.value.id), Some(3));
            assert_eq!(map.read(b"k4", |entry| entry.value.id), Some(4));

            // Next insert evicts `k3` (oldest of the kept FIFO tail).
            map.insert(
                b"k5",
                ReentrantOnDrop {
                    id: 5,
                    map: Arc::clone(&map),
                },
            );
            assert_eq!(map.read(b"k3", |entry| entry.value.id), None);
            assert_eq!(map.read(b"k4", |entry| entry.value.id), Some(4));
            assert_eq!(map.read(b"k5", |entry| entry.value.id), Some(5));

            map.retain(|_, _| false);
            assert_eq!(map.len(), 0);
        });
    }

    #[test]
    fn eviction_queue_compacts_dead_key_bytes_under_churn() {
        TestSchedule::once(|| {
            let map = ObservedPathMap::new_observed(NonZeroUsize::new(2).unwrap());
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
                map.read(format!("path/{:060}", 198).as_bytes(), |entry| entry.value),
                Some(198)
            );
            assert_eq!(
                map.read(format!("path/{:060}", 199).as_bytes(), |entry| entry.value),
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
    fn restore_unique_panics_on_duplicate_key_in_overflow() {
        TestSchedule::once_panics("a base names a path once", || {
            let map = ObservedPathMap::new_observed(NonZeroUsize::new(2).unwrap());
            let items: Vec<(&[u8], usize)> = vec![(b"dup", 1), (b"k1", 2), (b"dup", 3), (b"k2", 4)];
            map.restore_unique(
                items
                    .into_iter()
                    .map(|(key, value)| (key, TestEntry::new(value))),
            );
        });
    }

    #[cfg(debug_assertions)]
    #[test]
    fn restore_unique_panics_on_duplicate_keys_within_overflow() {
        TestSchedule::once_panics("a base names a path once", || {
            let map = ObservedPathMap::new_observed(NonZeroUsize::new(2).unwrap());
            let items: Vec<(&[u8], usize)> = vec![(b"dup", 1), (b"dup", 2), (b"k1", 3), (b"k2", 4)];
            map.restore_unique(
                items
                    .into_iter()
                    .map(|(key, value)| (key, TestEntry::new(value))),
            );
        });
    }
}
