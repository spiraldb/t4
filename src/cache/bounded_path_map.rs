use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::PoisonError;

use bbtree::BBTreeMap;

use crate::cache::InsertOrAbort;
use crate::io::sync::atomic::{AtomicBool, Ordering};
use crate::io::sync::{Mutex, MutexGuard};

struct Slot<V> {
    generation: u64,
    value: V,
}

/// Compact FIFO queue storing `(generation, start, len)` slices into a contiguous byte buffer.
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

    fn push_back(&mut self, generation: u64, key: &[u8]) {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(key);
        self.entries.push_back((generation, start, key.len()));
    }

    fn pop_front_with<R>(&mut self, visit: impl FnOnce(u64, &[u8]) -> R) -> Option<R> {
        let (generation, start, len) = self.entries.pop_front()?;
        let out = visit(generation, &self.bytes[start..start + len]);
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
        for (generation, start, len) in self.entries.drain(..) {
            let key = &self.bytes[start..start + len];
            if is_live(generation, key) {
                let next_start = next_bytes.len();
                next_bytes.extend_from_slice(key);
                next_entries.push_back((generation, next_start, len));
            }
        }
        self.entries = next_entries;
        self.bytes = next_bytes;
    }
}

/// Concurrent path-keyed map with lock-free reads over [`BBTreeMap`] and a bounded FIFO eviction
/// queue serialized by a single mutex.
///
/// Cold mutations hold the eviction mutex, construct values outside `BBTreeMap` leaf latches, and
/// drop replaced, removed, or evicted values strictly after releasing both leaf latches and the
/// eviction mutex.
pub(in crate::cache) struct BoundedPathMap<V> {
    entries: BBTreeMap<Box<[u8]>, Slot<V>>,
    capacity: NonZeroUsize,
    evicted_any: AtomicBool,
    eviction: Mutex<EvictionState>,
}

struct EvictionState {
    queue: EvictionQueue,
    live: usize,
    next_generation: u64,
}

impl<V> BoundedPathMap<V> {
    pub(in crate::cache) fn new(capacity: NonZeroUsize) -> Self {
        Self {
            entries: BBTreeMap::new(),
            capacity,
            evicted_any: AtomicBool::new(false),
            eviction: Mutex::new(EvictionState {
                queue: EvictionQueue::new(),
                live: 0,
                next_generation: 0,
            }),
        }
    }

    pub(in crate::cache) fn capacity(&self) -> NonZeroUsize {
        self.capacity
    }

    pub(in crate::cache) fn has_evicted(&self) -> bool {
        self.evicted_any.load(Ordering::Acquire)
    }

    /// Lock-free read path using `BBTreeMap::read`'s shared leaf latch.
    pub(in crate::cache) fn read<R>(&self, key: &[u8], f: impl FnOnce(&V) -> R) -> Option<R> {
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
            self.evicted_any.store(true, Ordering::Release);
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
            state.next_generation = state.next_generation.wrapping_add(1);
            let generation = state.next_generation;
            let previous = self
                .entries
                .insert(Box::from(key), Slot { generation, value })
                .or_abort();
            if previous.is_some() {
                drop(state);
                drop(previous);
                panic!("a base names a path once");
            }
            state.live += 1;
            state.queue.push_back(generation, key);
        }
    }

    /// Inserts or updates `key` in place, evicting the oldest FIFO entries if `key` is absent and
    /// the map is at capacity. Updating an existing key preserves its FIFO slot without pushing a
    /// duplicate queue entry.
    #[cfg(any(test, feature = "object-store"))]
    pub(in crate::cache) fn insert(&self, key: &[u8], value: V) -> Option<V> {
        let mut state = self.lock_state();
        let existing_gen = self.entries.read(key, |_, slot| slot.generation);
        let (previous, evicted) = self.store_locked(&mut state, key, existing_gen, value);
        drop(state);
        drop(evicted);
        previous
    }

    /// Inspects any existing entry at `key` under the eviction mutex; if `reuse` returns
    /// `Some(out)`, returns it without mutating the map. Otherwise constructs `(value, out)`
    /// outside `BBTreeMap` leaf latches and inserts or replaces `key`.
    pub(in crate::cache) fn get_or_replace_with<R>(
        &self,
        key: &[u8],
        reuse: impl FnOnce(&V) -> Option<R>,
        make_value: impl FnOnce(bool) -> (V, R),
    ) -> R {
        let mut state = self.lock_state();
        let mut existing_gen = None;
        if let Some(Some(reused)) = self.entries.read(key, |_, slot| {
            existing_gen = Some(slot.generation);
            reuse(&slot.value)
        }) {
            return reused;
        }
        let (value, output) = make_value(existing_gen.is_some());
        let (previous, evicted) = self.store_locked(&mut state, key, existing_gen, value);
        drop(state);
        drop(previous);
        drop(evicted);
        output
    }

    /// Removes `key` if present and satisfying `predicate`, dropping any removed value outside
    /// the eviction mutex.
    #[cfg(any(test, feature = "object-store"))]
    pub(in crate::cache) fn remove_if(
        &self,
        key: &[u8],
        mut predicate: impl FnMut(&V) -> bool,
    ) -> Option<V> {
        if !self
            .entries
            .read(key, |_, slot| predicate(&slot.value))
            .unwrap_or(false)
        {
            return None;
        }
        let mut state = self.lock_state();
        let removed = self
            .entries
            .remove_if(key, |_, slot| predicate(&slot.value))
            .map(|(_, slot)| {
                state.live -= 1;
                if state.live == 0 {
                    state.queue.clear();
                }
                slot.value
            });
        drop(state);
        removed
    }

    /// Removes `key` if present, returning any removed value so it drops outside the eviction
    /// mutex.
    #[cfg(any(test, feature = "object-store"))]
    pub(in crate::cache) fn remove(&self, key: &[u8]) -> Option<V> {
        self.remove_if(key, |_| true)
    }

    /// Retains only entries satisfying `keep`, compacting stale FIFO queue entries if needed and
    /// dropping removed values outside the eviction mutex.
    pub(in crate::cache) fn retain(&self, mut keep: impl FnMut(&[u8], &V) -> bool) {
        let mut removed = Vec::new();
        let mut state = self.lock_state();
        let mut to_remove = Vec::new();
        self.entries.scan::<Box<[u8]>, ()>(.., |key, slot| {
            if !keep(key.as_ref(), &slot.value) {
                to_remove.push((key.clone(), slot.generation));
            }
            ControlFlow::Continue(())
        });
        for (key, generation) in to_remove {
            if let Some((_, slot)) = self
                .entries
                .remove_if(key.as_ref(), |_, slot| slot.generation == generation)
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

    fn store_locked(
        &self,
        state: &mut EvictionState,
        key: &[u8],
        existing_gen: Option<u64>,
        value: V,
    ) -> (Option<V>, Vec<V>) {
        if let Some(generation) = existing_gen {
            let previous = self
                .entries
                .insert(Box::from(key), Slot { generation, value })
                .or_abort()
                .map(|slot| slot.value);
            debug_assert!(previous.is_some());
            return (previous, Vec::new());
        }
        let mut evicted = Vec::new();
        while state.live >= self.capacity.get() {
            let Some(removed) = state.queue.pop_front_with(|generation, oldest| {
                self.entries
                    .remove_if(oldest, |_, slot| slot.generation == generation)
            }) else {
                break;
            };
            if let Some((_, removed)) = removed {
                state.live -= 1;
                evicted.push(removed.value);
            }
        }
        if !evicted.is_empty() {
            self.evicted_any.store(true, Ordering::Release);
        }
        state.next_generation = state.next_generation.wrapping_add(1);
        let generation = state.next_generation;
        let previous = self
            .entries
            .insert(Box::from(key), Slot { generation, value })
            .or_abort()
            .map(|slot| slot.value);
        debug_assert!(previous.is_none());
        state.live += 1;
        state.queue.push_back(generation, key);
        self.compact_queue_if_needed(state);
        (previous, evicted)
    }

    fn compact_queue_if_needed(&self, state: &mut EvictionState) {
        let limit = self.capacity.get().saturating_mul(2).max(16);
        state.queue.compact_if_needed(limit, |generation, key| {
            self.entries
                .read(key, |_, slot| slot.generation == generation)
                == Some(true)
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
            let map = BoundedPathMap::new(NonZeroUsize::new(3).unwrap());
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

            // Inserting a 4th distinct key evicts `a` (oldest FIFO insertion).
            assert_eq!(map.insert(b"d", 4), None);
            assert_eq!(map.len(), 3);
            assert_eq!(map.read(b"a", |v| *v), None);
            assert_eq!(map.read(b"b", |v| *v), Some(2));
            assert_eq!(map.read(b"c", |v| *v), Some(3));
            assert_eq!(map.read(b"d", |v| *v), Some(4));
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
            map.get_or_replace_with(b"a", |_| None, |_| (val(), ())); // replaced value drop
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
