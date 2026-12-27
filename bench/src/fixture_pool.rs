use std::sync::atomic::{AtomicU64, Ordering};

/// Hooks invoked once when a pooled fixture becomes active for a Divan round and once when all
/// leases for that round drop.
pub trait RoundLifecycle {
    #[inline]
    fn enter_round(&self) {}

    #[inline]
    fn leave_round(&self) {}
}

/// Keeps `count` live benchmark fixtures simultaneously so `mimalloc` assigns distinct heap and
/// physical pages (and distinct CMN-700 `HN-F` home-node slices on Graviton4) across fixtures,
/// rotating away from single-allocation L1D set-conflict and L2 page-coloring cliffs.
///
/// Divan invokes `with_inputs` `sample_size` times per thread before its start barrier (outside the
/// timed loop), runs `bench_refs` / `bench_local_refs` over the stored [`FixtureLease`]s with zero
/// atomics inside the timed loop, and drops every lease after `sync_threads(false)` before starting
/// the next round. Tracking `(slot, live_leases)` in one `AtomicU64` (top 6 bits bounded slot
/// index, low 58 bits live lease count) advances the fixture slot once per round (whenever
/// `live_leases` transitions `0 -> 1`), so all threads in every round hit the same fixture
/// regardless of `--threads`, `--sample-size`, `--sample-count`, or `--smoke`.
pub struct FixturePool<T: RoundLifecycle> {
    fixtures: Vec<T>,
    state: AtomicU64,
}

impl<T: RoundLifecycle> FixturePool<T> {
    const SLOT_SHIFT: u32 = 58;
    const LIVE_MASK: u64 = (1u64 << Self::SLOT_SHIFT) - 1;
    pub const MAX_FIXTURES: usize = 1 << (64 - Self::SLOT_SHIFT);

    pub fn new(count: usize, mut build: impl FnMut() -> T) -> Self {
        assert!(
            count > 0 && count <= Self::MAX_FIXTURES,
            "FixturePool count {count} must be in 1..={}",
            Self::MAX_FIXTURES
        );
        let fixtures = (0..count).map(|_| build()).collect();
        // Start at the last slot so the very first `0 -> 1` transition advances to slot 0.
        let initial_state = ((count - 1) as u64) << Self::SLOT_SHIFT;
        Self {
            fixtures,
            state: AtomicU64::new(initial_state),
        }
    }

    /// Builds `release_count` fixtures in `release` / `bench` profiles, clamping unoptimized
    /// `cargo test --benches` debug runs (`cfg!(debug_assertions)`) to 2 slots so Divan's
    /// single-iteration `--test` check exercises multi-slot pooling without allocating 32 full
    /// caches per benchmark case on debug CI runners.
    pub fn pooled(release_count: usize, build: impl FnMut() -> T) -> Self {
        let count = if cfg!(debug_assertions) {
            release_count.min(2)
        } else {
            release_count
        };
        Self::new(count, build)
    }

    pub fn acquire(&self) -> FixtureLease<'_, T> {
        let mut current = self.state.load(Ordering::Acquire);
        loop {
            let slot = (current >> Self::SLOT_SHIFT) as usize;
            let live = current & Self::LIVE_MASK;
            let (next_slot, next_live) = if live == 0 {
                ((slot + 1) % self.fixtures.len(), 1)
            } else {
                assert!(live < Self::LIVE_MASK, "FixtureLease count overflowed");
                (slot, live + 1)
            };
            let next = ((next_slot as u64) << Self::SLOT_SHIFT) | next_live;
            match self.state.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    let fixture = &self.fixtures[next_slot];
                    if live == 0 {
                        fixture.enter_round();
                    }
                    return FixtureLease {
                        pool: self,
                        fixture,
                    };
                }
                Err(observed) => current = observed,
            }
        }
    }
}

pub struct FixtureLease<'a, T: RoundLifecycle> {
    pool: &'a FixturePool<T>,
    fixture: &'a T,
}

impl<T: RoundLifecycle> FixtureLease<'_, T> {
    #[inline]
    pub fn fixture(&self) -> &T {
        self.fixture
    }
}

impl<T: RoundLifecycle> Drop for FixtureLease<'_, T> {
    fn drop(&mut self) {
        let prev = self.pool.state.fetch_sub(1, Ordering::AcqRel);
        if (prev & FixturePool::<T>::LIVE_MASK) == 1 {
            self.fixture.leave_round();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::{FixturePool, RoundLifecycle};

    struct TrackedSlot {
        id: usize,
        entered: AtomicUsize,
        left: AtomicUsize,
    }

    impl RoundLifecycle for TrackedSlot {
        fn enter_round(&self) {
            self.entered.fetch_add(1, Ordering::Relaxed);
        }

        fn leave_round(&self) {
            self.left.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn rotates_once_per_round_and_keeps_concurrent_leases_on_same_slot() {
        let mut next_id = 0;
        let pool = FixturePool::new(3, || {
            let id = next_id;
            next_id += 1;
            TrackedSlot {
                id,
                entered: AtomicUsize::new(0),
                left: AtomicUsize::new(0),
            }
        });

        for round in 0..6 {
            let expected = round % 3;
            let leases: Vec<_> = (0..4).map(|_| pool.acquire()).collect();
            for lease in &leases {
                assert_eq!(lease.fixture().id, expected);
                assert_eq!(
                    lease.fixture().entered.load(Ordering::Relaxed),
                    round / 3 + 1
                );
                assert_eq!(lease.fixture().left.load(Ordering::Relaxed), round / 3);
            }
            drop(leases);
        }
    }
}
