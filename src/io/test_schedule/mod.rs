#![cfg_attr(
    all(test, feature = "shuttle"),
    expect(clippy::panic, reason = "An unexpected result fails the scenario.")
)]
//! The checked-in schedule corpus. Never draw scheduler seeds from entropy here: a seed comes
//! from this file or from the caller, who prints it, so every failure replays.
#[cfg(all(test, feature = "shuttle"))]
use shuttle::scheduler::PctScheduler;
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
use shuttle::scheduler::RandomScheduler;
#[cfg(all(test, feature = "shuttle"))]
use shuttle::scheduler::ReplayScheduler;
#[cfg(all(test, feature = "shuttle"))]
use shuttle::scheduler::Scheduler;

pub(crate) struct TestSchedule;

impl TestSchedule {
    #[cfg(all(test, feature = "shuttle"))]
    const SEEDS: [u64; 2] = [0x57bf_0283, 0x0dc8_2a31];
    /// PCT finds every bug of this many ordering constraints with a known
    /// probability per iteration; random scheduling gives no such bound.
    #[cfg(all(test, feature = "shuttle"))]
    const PCT_DEPTH: usize = 3;

    #[cfg(test)]
    pub(crate) fn check(test: impl Fn() + Send + Sync + 'static) {
        #[cfg(feature = "shuttle")]
        Self::iterations(16, test);
        #[cfg(not(feature = "shuttle"))]
        test();
    }

    #[cfg(test)]
    pub(crate) fn concurrent_only() -> bool {
        #[cfg(feature = "shuttle")]
        {
            std::env::var_os("T4_SHUTTLE_CONCURRENT_ONLY").is_some()
        }
        #[cfg(not(feature = "shuttle"))]
        {
            false
        }
    }

    /// A test with no thread of its own: one run, inside shuttle's runtime
    /// because its primitives need one. PCT refuses to repeat a run with no
    /// concurrency, and repeating it would explore nothing.
    #[cfg(test)]
    pub(crate) fn once(test: impl Fn() + Send + Sync + 'static) {
        if Self::concurrent_only() {
            return;
        }
        #[cfg(feature = "shuttle")]
        shuttle::Runner::new(
            PctScheduler::new_from_seed(
                std::env::var("T4_SHUTTLE_SEED")
                    .map_or(Self::SEEDS[0], |seed| Self::parsed_seed(&seed)),
                Self::PCT_DEPTH,
                1,
            ),
            Self::config(),
        )
        .run(test);
        #[cfg(not(feature = "shuttle"))]
        test();
    }

    /// DFS covers all schedules on the first pass. A fresh seed adds no schedules.
    #[cfg(test)]
    pub(crate) fn dfs(test: impl Fn() + Send + Sync + 'static) {
        if Self::concurrent_only() {
            return;
        }
        #[cfg(feature = "shuttle")]
        shuttle::check_dfs(test, None);
        #[cfg(not(feature = "shuttle"))]
        test();
    }

    /// Like [`Self::once`], catching the expected panic outside the runner so skipping
    /// single-threaded passes under `T4_SHUTTLE_CONCURRENT_ONLY` never trips an outer
    /// `#[should_panic]` harness wrapper.
    #[cfg(test)]
    pub(crate) fn once_panics(expected: &str, test: impl Fn() + Send + Sync + 'static) {
        if Self::concurrent_only() {
            return;
        }
        let err = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Self::once(test)))
            .expect_err("expected test to panic");
        let message = err
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| err.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("<non-string panic>");
        assert!(
            message.contains(expected),
            "panic message {message:?} did not contain {expected:?}"
        );
    }

    /// A fuzz input is one run from its own seed, so that it replays exactly.
    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
    pub(crate) fn fuzzed(seed: u64, test: impl Fn() + Send + Sync + 'static) {
        shuttle::Runner::new(RandomScheduler::new_from_seed(seed, 1), Self::config()).run(test);
    }

    /// Runs preserved random regression `default_seeds` on PRs while honoring `T4_SHUTTLE_REPLAY`,
    /// `T4_SHUTTLE_SEED`, and `T4_SHUTTLE_BUDGET` overrides in nightly fresh-seed runs.
    #[cfg(all(unix, test, feature = "object-store", feature = "shuttle"))]
    pub(crate) fn check_with_default_seeds(
        default_seeds: &[u64],
        iterations: usize,
        test: impl Fn() + Send + Sync + 'static,
    ) {
        Self::run_seeded(default_seeds, iterations, test, |seed, count| {
            eprintln!("shuttle: random seed={seed:#x}, iterations={count}");
            RandomScheduler::new_from_seed(seed, count)
        });
    }

    /// `T4_SHUTTLE_SEED` (hex) replaces the corpus's seeds, and `T4_SHUTTLE_BUDGET` multiplies
    /// the iterations: the nightly run's fresh seeds, at a higher budget.
    #[cfg(all(test, feature = "shuttle"))]
    pub(crate) fn iterations(iterations: usize, test: impl Fn() + Send + Sync + 'static) {
        Self::run_seeded(&Self::SEEDS, iterations, test, |seed, count| {
            eprintln!(
                "shuttle: pct seed={seed:#x}, depth={}, iterations={count}",
                Self::PCT_DEPTH
            );
            PctScheduler::new_from_seed(seed, Self::PCT_DEPTH, count)
        });
    }

    #[cfg(all(test, feature = "shuttle"))]
    fn run_seeded<S: Scheduler + 'static>(
        default_seeds: &[u64],
        iterations: usize,
        test: impl Fn() + Send + Sync + 'static,
        mut make_scheduler: impl FnMut(u64, usize) -> S,
    ) {
        if let Ok(schedule) = std::env::var("T4_SHUTTLE_REPLAY") {
            shuttle::Runner::new(ReplayScheduler::new_from_encoded(&schedule), Self::config())
                .run(test);
            return;
        }
        let seeds = match std::env::var("T4_SHUTTLE_SEED") {
            Ok(seed) => vec![Self::parsed_seed(&seed)],
            Err(_) => default_seeds.to_vec(),
        };
        let budget = std::env::var("T4_SHUTTLE_BUDGET").map_or(1, |budget| {
            (budget.trim().parse())
                .unwrap_or_else(|_| panic!("T4_SHUTTLE_BUDGET={budget}: not a count"))
        });
        let iterations = iterations * budget;
        let test = std::sync::Arc::new(test);
        for seed in seeds {
            let test = std::sync::Arc::clone(&test);
            shuttle::Runner::new(make_scheduler(seed, iterations), Self::config())
                .run(move || test());
        }
    }

    #[cfg(all(test, feature = "shuttle"))]
    fn parsed_seed(seed: &str) -> u64 {
        let digits = seed.trim().trim_start_matches("0x");
        u64::from_str_radix(digits, 16)
            .unwrap_or_else(|_| panic!("T4_SHUTTLE_SEED={seed}: not hex"))
    }

    #[cfg(feature = "shuttle")]
    fn config() -> shuttle::Config {
        let mut config = shuttle::Config::new();
        config.stack_size = 512 * 1024;
        config
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;

    use super::TestSchedule;

    #[test]
    fn once_and_dfs_run_only_on_full_passes() {
        let calls = Arc::new(Mutex::new(0));
        let count = Arc::clone(&calls);
        TestSchedule::once(move || *count.lock().unwrap() += 1);
        let expected = usize::from(
            !cfg!(feature = "shuttle") || std::env::var_os("T4_SHUTTLE_CONCURRENT_ONLY").is_none(),
        );
        assert_eq!(*calls.lock().unwrap(), expected);
        let count = Arc::clone(&calls);
        TestSchedule::dfs(move || *count.lock().unwrap() += 1);
        assert_eq!(*calls.lock().unwrap(), 2 * expected);
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn fuzzed_schedules_vary_across_seeds() {
        use std::collections::HashSet;

        use crate::io::sync::thread;

        let mut distinct = HashSet::new();
        for seed in 0..16 {
            let trace = Arc::new(Mutex::new(Vec::new()));
            let recorded = Arc::clone(&trace);
            TestSchedule::fuzzed(seed, move || {
                let mut handles = Vec::new();
                for worker in 0..3_u8 {
                    let recorded = Arc::clone(&recorded);
                    handles.push(thread::spawn(move || {
                        for step in 0..4_u8 {
                            recorded.lock().unwrap().push((worker, step));
                            thread::yield_now();
                        }
                    }));
                }
                for handle in handles {
                    handle.join().unwrap();
                }
            });
            let order = std::mem::take(&mut *trace.lock().unwrap());
            distinct.insert(order);
        }
        assert!(
            distinct.len() >= 8,
            "fuzzed seeds must explore distinct schedules, saw only {} unique orderings",
            distinct.len()
        );
    }
}
