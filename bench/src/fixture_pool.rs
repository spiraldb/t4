#![expect(
    clippy::unwrap_used,
    reason = "The benchmark must stop if a fixture or measurement fails."
)]
use std::sync::Mutex;

/// Hooks invoked once when a pooled fixture becomes active for a Divan round and once when all
/// leases for that round drop.
pub trait RoundLifecycle {
    #[inline]
    fn enter_round(&self) {}

    #[inline]
    fn leave_round(&self) {}
}

// An odd stride in 64-byte lines visits all eight phases before it repeats.
// The extra line compensates for an even fixture size after alignment.
#[repr(C, align(64))]
struct Slot<T, const PAD: usize>(T, [u8; PAD]);

enum Slots<T> {
    Plain(Vec<Slot<T, 0>>),
    Padded(Vec<Slot<T, 64>>),
}

struct Round {
    slot: usize,
    live: usize,
}

/// Divan acquires all leases before the start barrier and drops them after the end barrier.
/// The mutex protects both lifecycle hooks. The timed loop uses only the fixture reference.
pub struct FixturePool<T: RoundLifecycle> {
    fixtures: Slots<T>,
    round: Mutex<Round>,
}

impl<T: RoundLifecycle> FixturePool<T> {
    pub const MAX_FIXTURES: usize = 64;

    pub fn new(count: usize, mut build: impl FnMut() -> T) -> Self {
        assert!(
            count > 0 && count <= Self::MAX_FIXTURES,
            "FixturePool count {count} must be in 1..={}",
            Self::MAX_FIXTURES
        );
        let fixtures = if size_of::<Slot<T, 0>>().is_multiple_of(128) {
            Slots::Padded((0..count).map(|_| Slot(build(), [0; 64])).collect())
        } else {
            Slots::Plain((0..count).map(|_| Slot(build(), [])).collect())
        };
        Self {
            fixtures,
            round: Mutex::new(Round { slot: 0, live: 0 }),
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
        let mut round = self.round.lock().unwrap();
        let fixture = match &self.fixtures {
            Slots::Plain(slots) => &slots[round.slot].0,
            Slots::Padded(slots) => &slots[round.slot].0,
        };
        if round.live == 0 {
            fixture.enter_round();
        }
        round.live += 1;
        FixtureLease {
            pool: self,
            fixture,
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
        let mut round = self.pool.round.lock().unwrap();
        round.live -= 1;
        if round.live == 0 {
            self.fixture.leave_round();
            let count = match &self.pool.fixtures {
                Slots::Plain(slots) => slots.len(),
                Slots::Padded(slots) => slots.len(),
            };
            round.slot = (round.slot + 1) % count;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::FixturePool;
    use super::RoundLifecycle;

    impl<const N: usize> RoundLifecycle for [u8; N] {}

    #[test]
    fn visits_all_line_phases_for_even_and_odd_slot_sizes() {
        for phases in [
            line_phases::<32>(),
            line_phases::<64>(),
            line_phases::<128>(),
            line_phases::<136>(),
        ] {
            assert_eq!(phases, [0, 1, 2, 3, 4, 5, 6, 7]);
        }
    }

    fn line_phases<const N: usize>() -> [usize; 8] {
        let pool = FixturePool::new(8, || [0u8; N]);
        let mut phases =
            std::array::from_fn(|_| pool.acquire().fixture().as_ptr() as usize / 64 % 8);
        phases.sort_unstable();
        phases
    }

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
