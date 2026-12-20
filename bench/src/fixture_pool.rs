//! Per-thread round-rotating fixture pool for `divan` microbenchmarks.
//!
//! Keeps `count` live fixtures simultaneously so `mimalloc` assigns distinct heap/physical pages
//! (and CMN-700 HN-F slices on Graviton4) across fixtures, rotating away from single-fixture L2
//! cache-capacity cliffs (such as 1 MiB -> 1 MiB copies sitting at Neoverse V2's 2 MiB L2).
//!
//! In `divan` `0.1.21`'s `bench_refs` loop, each thread calls `with_inputs` (`acquire`)
//! `sample_size` times, synchronizes at `sync_threads(true)`, runs the timed loop over the stored
//! `FixtureLease`s, synchronizes at `sync_threads(false)`, and then drops all `sample_size` leases
//! with no post-drop barrier before starting the next round's `with_inputs`. Tracking
//! `(live, slot)` per `ThreadId` inside `FixturePool` (without any statics or `thread_local!`)
//! guarantees every thread finishes dropping its own round `r` leases (`live -> 0`) before its own
//! first round `r + 1` `acquire` (`0 -> 1`), so all threads stay in lockstep on
//! `fixtures[round % fixtures.len()]` with zero atomics or locks inside the timed loop.

use std::sync::Mutex;
use std::thread::ThreadId;

struct ThreadCursor {
    thread_id: ThreadId,
    slot: usize,
    live: usize,
}

/// Pool of live fixtures that rotates one slot per round per thread.
pub struct FixturePool<T> {
    fixtures: Vec<T>,
    threads: Mutex<Vec<ThreadCursor>>,
}

impl<T> FixturePool<T> {
    /// Builds `count` live fixtures upfront.
    pub fn new(count: usize, mut build: impl FnMut() -> T) -> Self {
        assert!(count > 0, "FixturePool count must be at least 1");
        let fixtures = (0..count).map(|_| build()).collect();
        Self {
            fixtures,
            threads: Mutex::new(Vec::new()),
        }
    }

    /// Acquires a lease for the calling thread's current round.
    ///
    /// Advances the calling thread's fixture slot on its `0 -> 1` live-lease transition and reuses
    /// that slot while the thread still holds at least one live lease.
    pub fn acquire(&self) -> FixtureLease<'_, T> {
        let thread_id = std::thread::current().id();
        let mut threads = self
            .threads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (thread_index, slot) = match threads
            .iter_mut()
            .enumerate()
            .find(|(_, cursor)| cursor.thread_id == thread_id)
        {
            Some((index, cursor)) => {
                if cursor.live == 0 {
                    cursor.slot = (cursor.slot + 1) % self.fixtures.len();
                }
                cursor.live = cursor
                    .live
                    .checked_add(1)
                    .expect("FixtureLease count overflowed");
                (index, cursor.slot)
            }
            None => {
                let index = threads.len();
                threads.push(ThreadCursor {
                    thread_id,
                    slot: 0,
                    live: 1,
                });
                (index, 0)
            }
        };
        FixtureLease {
            pool: self,
            thread_index,
            fixture: &self.fixtures[slot],
        }
    }
}

/// Active lease returned by [`FixturePool::acquire`].
pub struct FixtureLease<'a, T> {
    pool: &'a FixturePool<T>,
    thread_index: usize,
    fixture: &'a T,
}

impl<T> FixtureLease<'_, T> {
    /// Returns the leased fixture without touching any locks or atomics.
    pub fn fixture(&self) -> &T {
        self.fixture
    }
}

impl<T> Drop for FixtureLease<'_, T> {
    fn drop(&mut self) {
        let mut threads = self
            .pool
            .threads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let cursor = &mut threads[self.thread_index];
        cursor.live = cursor
            .live
            .checked_sub(1)
            .expect("FixtureLease count underflowed");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn fixture_pool_rotates_in_lockstep_when_drops_overlap_next_round_acquires() {
        const THREADS: usize = 4;
        const ROUNDS: usize = 6;
        const SAMPLE_SIZE: usize = 32;
        const FIXTURE_COUNT: usize = 5;

        let mut next_id = 0usize;
        let pool = FixturePool::new(FIXTURE_COUNT, || {
            let id = next_id;
            next_id += 1;
            id
        });
        let start_barrier = Barrier::new(THREADS);
        let end_barrier = Barrier::new(THREADS);
        let acquired_for_round: Vec<AtomicUsize> =
            (0..ROUNDS).map(|_| AtomicUsize::new(0)).collect();

        std::thread::scope(|scope| {
            for thread_idx in 0..THREADS {
                let pool = &pool;
                let start_barrier = &start_barrier;
                let end_barrier = &end_barrier;
                let acquired_for_round = &acquired_for_round;
                scope.spawn(move || {
                    for round in 0..ROUNDS {
                        let mut leases: Vec<_> = (0..SAMPLE_SIZE).map(|_| pool.acquire()).collect();
                        let first_ptr = leases[0].fixture() as *const usize;
                        for lease in &leases {
                            assert!(std::ptr::eq(lease.fixture(), first_ptr));
                        }
                        if thread_idx != 0 {
                            acquired_for_round[round].fetch_add(1, Ordering::Release);
                        }

                        start_barrier.wait();
                        let expected = &pool.fixtures[round % FIXTURE_COUNT];
                        assert!(
                            std::ptr::eq(leases[0].fixture(), expected),
                            "thread {thread_idx} round {round}: got fixture {}, expected {}",
                            leases[0].fixture(),
                            expected
                        );
                        end_barrier.wait();

                        if thread_idx == 0 && round + 1 < ROUNDS {
                            // Drop half our round `round` leases and keep the rest live until all
                            // sibling threads have acquired their round `round + 1` leases,
                            // deterministically reproducing Divan's overlapping drop/acquire window.
                            leases.truncate(SAMPLE_SIZE / 2);
                            while acquired_for_round[round + 1].load(Ordering::Acquire)
                                < THREADS - 1
                            {
                                std::thread::yield_now();
                            }
                        }
                        drop(leases);
                    }
                });
            }
        });
    }

    #[test]
    fn partial_drop_reuses_current_slot_until_all_thread_leases_drop() {
        let mut next_id = 0usize;
        let pool = FixturePool::new(3, || {
            let id = next_id;
            next_id += 1;
            id
        });

        let lease_a = pool.acquire();
        let lease_b = pool.acquire();
        assert_eq!(*lease_a.fixture(), 0);
        assert!(std::ptr::eq(lease_a.fixture(), lease_b.fixture()));

        drop(lease_a);
        let lease_c = pool.acquire();
        assert_eq!(*lease_c.fixture(), 0);
        assert!(std::ptr::eq(lease_b.fixture(), lease_c.fixture()));

        drop(lease_b);
        drop(lease_c);
        let next_round = pool.acquire();
        assert_eq!(*next_round.fixture(), 1);
    }
}
