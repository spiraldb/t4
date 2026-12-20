use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::PoisonError;

use bbtree::BBTreeMap;

use crate::cache::InsertOrAbort;
use crate::io::sync::{Mutex, MutexGuard};

struct Slot<V> {
    generation: u64,
    value: V,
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
    eviction: Mutex<EvictionState>,
}

struct EvictionState {
    queue: VecDeque<(u64, Box<[u8]>)>,
    live: usize,
    next_generation: u64,
}

impl<V> BoundedPathMap<V> {
    pub(in crate::cache) fn new(capacity: NonZeroUsize) -> Self {
        Self {
            entries: BBTreeMap::new(),
            capacity,
            eviction: Mutex::new(EvictionState {
                queue: VecDeque::new(),
                live: 0,
                next_generation: 0,
            }),
        }
    }

    pub(in crate::cache) fn capacity(&self) -> NonZeroUsize {
        self.capacity
    }

    /// Lock-free read path using `BBTreeMap::read`'s shared leaf latch.
    pub(in crate::cache) fn read<R>(&self, key: &[u8], f: impl FnOnce(&V) -> R) -> Option<R> {
        self.entries.read(key, |_, slot| f(&slot.value))
    }

    /// Inserts or updates `key` in place, evicting the oldest FIFO entries if `key` is absent and
    /// the map is at capacity. Updating an existing key preserves its FIFO slot without pushing a
    /// duplicate queue entry.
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
        make_value: impl FnOnce() -> (V, R),
    ) -> R {
        let mut state = self.lock_state();
        let mut existing_gen = None;
        if let Some(Some(reused)) = self.entries.read(key, |_, slot| {
            existing_gen = Some(slot.generation);
            reuse(&slot.value)
        }) {
            return reused;
        }
        let (value, output) = make_value();
        let (previous, evicted) = self.store_locked(&mut state, key, existing_gen, value);
        drop(state);
        drop(previous);
        drop(evicted);
        output
    }

    /// Removes `key` if present, returning any removed value so it drops outside the eviction
    /// mutex.
    #[cfg(any(test, feature = "object-store"))]
    pub(in crate::cache) fn remove(&self, key: &[u8]) -> Option<V> {
        let mut state = self.lock_state();
        let removed = self.entries.remove(key).map(|slot| {
            state.live -= 1;
            slot.value
        });
        drop(state);
        removed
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
        self.compact_queue_if_needed(&mut state);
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
                .insert(key.into(), Slot { generation, value })
                .or_abort()
                .map(|slot| slot.value);
            debug_assert!(previous.is_some());
            return (previous, Vec::new());
        }
        let mut evicted = Vec::new();
        while state.live >= self.capacity.get() {
            let Some((generation, oldest)) = state.queue.pop_front() else {
                break;
            };
            if let Some((_, removed)) = self
                .entries
                .remove_if(oldest.as_ref(), |_, slot| slot.generation == generation)
            {
                state.live -= 1;
                evicted.push(removed.value);
            }
        }
        state.next_generation = state.next_generation.wrapping_add(1);
        let generation = state.next_generation;
        let boxed_key: Box<[u8]> = key.into();
        let previous = self
            .entries
            .insert(boxed_key.clone(), Slot { generation, value })
            .or_abort()
            .map(|slot| slot.value);
        debug_assert!(previous.is_none());
        state.live += 1;
        state.queue.push_back((generation, boxed_key));
        self.compact_queue_if_needed(state);
        (previous, evicted)
    }

    fn compact_queue_if_needed(&self, state: &mut EvictionState) {
        let limit = self.capacity.get().saturating_mul(2).max(16);
        if state.queue.len() > limit {
            state.queue.retain(|(generation, key)| {
                self.entries
                    .read(key.as_ref(), |_, slot| slot.generation == *generation)
                    == Some(true)
            });
        }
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
            map.get_or_replace_with(b"a", |_| None, || (val(), ())); // replaced value drop
            map.insert(b"b", val()); // evicted value drop
            map.remove(b"b"); // removed value drop
            map.insert(b"c", val());
            map.retain(|_, _| false); // retained-out value drop
            assert_eq!(map.len(), 0);
        });
    }
}
