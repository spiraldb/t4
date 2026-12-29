use std::time::Duration;

use super::read::{FetchRuns, Io, IoEvent, IoPhase, LocatedRead, ReadPlan, ReadPolicy};
use crate::cache::BLOCK_SIZE_U64;
use crate::io::sync::atomic::{AtomicU64, Ordering};
use crate::io::sync::{Mutex, MutexGuard};

/// Races normal and latency GETs once after a size-dependent delay.
/// Bulk GETs contribute samples but never race.
#[derive(Debug)]
pub struct RaceStragglers {
    fetches: FetchRuns,
    quantile: f64,
    estimates: PublishedEstimates,
    heard: Mutex<Heard>,
}

impl RaceStragglers {
    pub const HEARD: usize = 64;
    const MIN_RATE_BYTES: u64 = 256 << 10;
    /// The initial delay before the cache learns the request and transfer times.
    pub const START: Duration = Duration::from_millis(500);

    /// Uses `quantile` for both the base latency window and transfer time per MiB.
    pub fn at(quantile: f64) -> Self {
        assert!(
            quantile > 0.0 && quantile < 1.0,
            "a quantile is strictly between 0 and 1, not {quantile}"
        );
        Self {
            fetches: FetchRuns::default(),
            quantile,
            estimates: PublishedEstimates::default(),
            heard: Mutex::default(),
        }
    }

    #[must_use]
    pub fn planning_as(self, fetches: FetchRuns) -> Self {
        Self { fetches, ..self }
    }

    /// The delay for a one-block GET.
    pub fn trigger(&self) -> Duration {
        self.trigger_for(BLOCK_SIZE_U64)
    }

    /// The delay for a GET of exactly `bytes` bytes.
    pub fn trigger_for(&self, bytes: u64) -> Duration {
        self.estimates.load().trigger_for(bytes)
    }

    fn heard(&self) -> MutexGuard<'_, Heard> {
        self.heard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The default policy for a cache with a timer.
impl Default for RaceStragglers {
    fn default() -> Self {
        Self::at(0.9)
    }
}

impl ReadPolicy for RaceStragglers {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        let mut plan = self.fetches.plan(read);
        if plan.gets().is_empty() || read.is_bulk() {
            return plan;
        }
        let estimates = self.estimates.load();
        for get in plan.gets_mut() {
            let blocks = get.blocks();
            let start = read.block_bytes(blocks.start).start;
            let end = read.block_bytes(blocks.end - 1).end;
            get.set_late_race(estimates.trigger_for(end - start));
        }
        plan
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        let Io::Get { .. } = event.io() else { return };
        if let IoPhase::Landed {
            answered, received, ..
        } = event.phase()
        {
            let mut heard = self.heard();
            heard.on_landed(event.io().bytes(), answered, received, self.quantile);
            self.estimates.publish(heard.estimates());
        }
    }
}

/// The sample lock serializes writers. A writer fills the inactive slot first,
/// so a reader can always use a complete pair if the writer pauses.
#[derive(Debug, Default)]
struct PublishedEstimates {
    generation: AtomicU64,
    slots: [[AtomicU64; 2]; 2],
}

impl PublishedEstimates {
    fn publish(&self, estimates: Estimates) {
        let next = self.generation.load(Ordering::Relaxed).wrapping_add(1);
        let slot = &self.slots[(next & 1) as usize];
        for (field, time) in slot.iter().zip([estimates.base, estimates.per_mib]) {
            // Zero denotes an empty sample window. A zero-duration sample is valid.
            let ns = time.map_or(0, |t| u64::try_from(t.as_nanos() + 1).unwrap_or(u64::MAX));
            field.store(ns, Ordering::Release);
        }
        self.generation.store(next, Ordering::Release);
    }

    fn load(&self) -> Estimates {
        loop {
            let generation = self.generation.load(Ordering::Acquire);
            let slot = &self.slots[(generation & 1) as usize];
            let [base, per_mib] = slot.each_ref().map(|field| {
                field
                    .load(Ordering::Acquire)
                    .checked_sub(1)
                    .map(Duration::from_nanos)
            });
            // If either load saw a reused slot, it also acquired the intervening publication.
            if self.generation.load(Ordering::Relaxed) == generation {
                return Estimates { base, per_mib };
            }
        }
    }
}

#[derive(Debug, Default)]
struct Heard {
    base: HeardTimes,
    per_mib: HeardTimes,
}

impl Heard {
    fn estimates(&self) -> Estimates {
        Estimates {
            base: self.base.estimate,
            per_mib: self.per_mib.estimate,
        }
    }

    fn on_landed(&mut self, bytes: u64, answered: Duration, received: Duration, quantile: f64) {
        let base_sample = if bytes >= RaceStragglers::MIN_RATE_BYTES {
            let rate = Estimates::scale(received.saturating_sub(answered), BLOCK_SIZE_U64, bytes);
            self.per_mib.hear(rate, quantile);
            answered
        } else {
            answered.max(received.saturating_sub(self.estimates().body_for(bytes)))
        };
        self.base.hear(base_sample, quantile);
    }
}

struct Estimates {
    base: Option<Duration>,
    per_mib: Option<Duration>,
}

impl Estimates {
    fn body_for(&self, bytes: u64) -> Duration {
        match self.per_mib {
            Some(rate) => Self::scale(rate, bytes, BLOCK_SIZE_U64),
            None => Self::scale(RaceStragglers::START, bytes, FetchRuns::NORMAL_GET_MOST),
        }
    }

    fn trigger_for(&self, bytes: u64) -> Duration {
        let Some(base) = self.base else {
            return RaceStragglers::START;
        };
        let trigger = base.saturating_add(self.body_for(bytes));
        if self.per_mib.is_none() && bytes >= RaceStragglers::MIN_RATE_BYTES {
            trigger.max(RaceStragglers::START)
        } else {
            trigger
        }
    }

    fn scale(time: Duration, numerator: u64, denominator: u64) -> Duration {
        let us =
            u128::from(HeardTimes::micros(time)) * u128::from(numerator) / u128::from(denominator);
        Duration::from_micros(u64::try_from(us).unwrap_or(u64::MAX))
    }
}

#[derive(Debug, Default)]
struct HeardTimes {
    times: Vec<u64>,
    next: usize,
    estimate: Option<Duration>,
}

impl HeardTimes {
    fn hear(&mut self, time: Duration, quantile: f64) {
        let us = Self::micros(time);
        if self.times.len() < RaceStragglers::HEARD {
            self.times.push(us);
            if self.times.len() < RaceStragglers::HEARD {
                return;
            }
        } else {
            self.times[self.next] = us;
            self.next = (self.next + 1) % RaceStragglers::HEARD;
        }
        let mut times = [0; RaceStragglers::HEARD];
        times.copy_from_slice(&self.times);
        let at = ((times.len() as f64 * quantile) as usize).min(times.len() - 1);
        let (_, nth, _) = times.select_nth_unstable(at);
        self.estimate = Some(Duration::from_micros(*nth));
    }

    fn micros(time: Duration) -> u64 {
        u64::try_from(time.as_micros()).unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::BLOCK_SIZE_U64;
    use crate::cache::policy::{BlockSource, ReadIntent};

    fn landed_get(bytes: u64, answered: Duration, received: Duration) -> IoEvent<'static> {
        IoEvent::new(
            Io::Get {
                path: b"f",
                bytes: 0..bytes,
                racer: 0,
            },
            IoPhase::Landed {
                answered,
                received,
                landing: Duration::ZERO,
                after: received,
                waited: Duration::ZERO,
            },
        )
    }

    fn landed(ms: u64) -> IoEvent<'static> {
        landed_get(BLOCK_SIZE_U64, Duration::ZERO, Duration::from_millis(ms))
    }

    fn late_races(policy: &RaceStragglers, intent: Option<ReadIntent>) -> Vec<Option<Duration>> {
        let sources = [BlockSource::Remote];
        let size = BLOCK_SIZE_U64;
        let read = LocatedRead::new(b"f", size, 0..size, intent, 0, &sources);
        policy
            .plan(&read)
            .gets()
            .iter()
            .map(|get| get.late_race())
            .collect()
    }

    #[test]
    fn races_a_normal_reads_gets_at_the_start_then_the_quantile_heard() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let policy = RaceStragglers::at(0.9);
            for ms in 1..RaceStragglers::HEARD as u64 {
                policy.on_io(&landed(ms));
            }
            assert_eq!(
                late_races(&policy, None),
                [Some(RaceStragglers::START)],
                "not learned yet"
            );
            policy.on_io(&landed(RaceStragglers::HEARD as u64));
            // 1..=64 ms heard: their p90, the 58th.
            let trigger = Duration::from_millis(58);
            assert_eq!(policy.trigger(), trigger);
            assert_eq!(late_races(&policy, None), [Some(trigger)]);
            assert_eq!(
                late_races(&policy, Some(ReadIntent::Latency)),
                [Some(trigger)]
            );
            assert_eq!(late_races(&policy, Some(ReadIntent::Throughput)), [None]);
            assert_eq!(late_races(&policy, Some(ReadIntent::Warm)), [None]);
        });
    }

    #[cfg(not(any(feature = "shuttle", loom)))]
    #[test]
    fn a_poisoned_sample_lock_still_accepts_samples_and_plans_reads() {
        let policy = RaceStragglers::default();
        let _ = std::panic::catch_unwind(|| {
            let _guard = policy.heard();
            panic!("interrupt a sample");
        });
        assert!(policy.heard.is_poisoned());
        for _ in 0..RaceStragglers::HEARD {
            policy.on_io(&landed(10));
        }
        assert_eq!(policy.trigger(), Duration::from_millis(10));
        assert_eq!(late_races(&policy, None), [Some(policy.trigger())]);
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn planning_reads_one_complete_pair_while_the_sample_lock_is_held() {
        use crate::io::sync::{Arc, thread};

        crate::io::test_schedule::TestSchedule::check(|| {
            let policy = Arc::new(RaceStragglers::default());
            let _guard = policy.heard();
            let estimate = |ms| Estimates {
                base: Some(Duration::from_millis(ms)),
                per_mib: Some(Duration::from_millis(30 - ms)),
            };
            policy.estimates.publish(estimate(0));
            let reader = Arc::clone(&policy);
            let plan = thread::spawn(move || late_races(&reader, None));
            // The second update reuses the slot that the planner can still read.
            policy.estimates.publish(estimate(10));
            policy.estimates.publish(estimate(20));
            assert_eq!(plan.join().unwrap(), [Some(Duration::from_millis(30))]);
        });
    }

    #[test]
    fn learns_from_the_latest_times() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let policy = RaceStragglers::at(0.5);
            for _ in 0..RaceStragglers::HEARD {
                policy.on_io(&landed(1000));
            }
            for _ in 0..RaceStragglers::HEARD {
                policy.on_io(&landed(10));
            }
            assert_eq!(policy.trigger(), Duration::from_millis(10));
        });
    }

    #[test]
    fn small_gets_do_not_set_the_transfer_rate_for_large_gets() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let policy = RaceStragglers::default();
            let small = 4096;
            let large = 4 * BLOCK_SIZE_U64;
            let ttfb = Duration::from_millis(30);
            let complete = |bytes, body_ms| {
                let io = Io::Get {
                    path: b"f",
                    bytes: 0..bytes,
                    racer: 0,
                };
                let received = ttfb + Duration::from_millis(body_ms);
                for phase in [
                    IoPhase::Answered { after: ttfb },
                    IoPhase::Finished {
                        bytes,
                        after: received,
                    },
                    IoPhase::Landed {
                        answered: ttfb,
                        received,
                        landing: Duration::ZERO,
                        after: received,
                        waited: Duration::ZERO,
                    },
                ] {
                    policy.on_io(&IoEvent::new(io.clone(), phase));
                }
            };
            for _ in 0..RaceStragglers::HEARD {
                complete(small, 100);
            }
            assert_eq!(policy.trigger_for(small), Duration::from_millis(130));
            for _ in 0..RaceStragglers::HEARD {
                complete(small, 0);
            }
            assert_eq!(policy.trigger_for(small), Duration::from_micros(30_488));
            assert_eq!(policy.trigger(), RaceStragglers::START);
            assert_eq!(policy.trigger_for(large), Duration::from_millis(530));
            for _ in 1..RaceStragglers::HEARD {
                complete(large, 80);
            }
            assert_eq!(policy.trigger(), RaceStragglers::START);
            assert_eq!(policy.trigger_for(large), Duration::from_millis(530));
            // The 64th rate sample comes from a bulk GET; verify the all-large TTFB/body split
            // before refilling TTFB with zero-body small GETs.
            complete(2 * large, 160);
            assert_eq!(policy.trigger_for(large), Duration::from_millis(110));
            for _ in 0..RaceStragglers::HEARD {
                complete(small, 0);
            }
            assert_eq!(policy.trigger(), Duration::from_millis(50));
            let size = large + small;
            let sources = [BlockSource::Remote; 5];
            let read = LocatedRead::new(b"f", size, 0..size, None, 0, &sources);
            let plan = policy.plan(&read);
            assert_eq!(plan.gets()[0].late_race(), Some(Duration::from_millis(110)));
            assert_eq!(
                plan.gets()[1].late_race(),
                Some(Duration::from_micros(30_078))
            );
            // Slow small-GET bodies raise the base estimate, then age out once large GETs resume.
            for _ in 0..RaceStragglers::HEARD {
                complete(small, 100);
            }
            assert_eq!(policy.trigger_for(small), Duration::from_millis(130));
            for _ in 0..RaceStragglers::HEARD {
                complete(large, 80);
            }
            assert_eq!(policy.trigger_for(large), Duration::from_millis(110));
            assert_eq!(policy.trigger_for(small), Duration::from_micros(30_078));
        });
    }

    #[cfg(not(any(feature = "shuttle", loom)))]
    #[test]
    fn arbtest_planned_delays_match_the_last_64_samples_of_each_window() {
        const MIB: u64 = 1 << 20;
        const RATE_THRESHOLD: u64 = 256 << 10;
        const START_US: u64 = 500_000;

        arbtest::arbtest(|u| {
            let percentile = u.int_in_range(1u8..=99)?;
            let policy = RaceStragglers::at(f64::from(percentile) / 100.0);
            let rank = 64 * usize::from(percentile) / 100;
            let estimate = |history: &[u64]| {
                let mut window = *history.last_chunk::<64>()?;
                window.sort_unstable();
                Some(window[rank])
            };
            // Both histories use microseconds. Only large GETs contribute rates.
            let mut bases = Vec::new();
            let mut rates = Vec::new();
            // Each run gives the base 320 samples and the rate 224, even at the smallest seed.
            for step in 0..320 {
                let bytes = match step % 10 {
                    0 => 0,
                    1 => RATE_THRESHOLD - 1,
                    2 => u.int_in_range(1..=RATE_THRESHOLD - 1)?,
                    3 => RATE_THRESHOLD,
                    _ => u.int_in_range(RATE_THRESHOLD..=16 * MIB)?,
                };
                let answered = u.int_in_range(1u64..=800_000)?;
                let received = match step % 11 {
                    0 => 0,
                    1 => answered,
                    _ => answered + u.int_in_range(1..=2_000_000)?,
                };
                policy.on_io(&landed_get(
                    bytes,
                    Duration::from_micros(answered),
                    Duration::from_micros(received),
                ));

                if bytes >= RATE_THRESHOLD {
                    rates.push(received.saturating_sub(answered) * MIB / bytes);
                }
                let rate = estimate(&rates);
                let body = |size| rate.unwrap_or(START_US / 4) * size / MIB;
                bases.push(if bytes < RATE_THRESHOLD {
                    answered.max(received.saturating_sub(body(bytes)))
                } else {
                    answered
                });
                let base = estimate(&bases);
                for size in [4097, RATE_THRESHOLD, MIB] {
                    let expected = match base {
                        None => START_US,
                        Some(us) if rate.is_none() && size >= RATE_THRESHOLD => {
                            START_US.max(us + body(size))
                        }
                        Some(us) => us + body(size),
                    };
                    let sources = [BlockSource::Remote];
                    let read = LocatedRead::new(b"f", size, 0..size, None, 0, &sources);
                    let plan = policy.plan(&read);
                    assert_eq!(plan.gets().len(), 1);
                    assert_eq!(
                        plan.gets()[0].late_race(),
                        Some(Duration::from_micros(expected)),
                        "step={step}, size={size}, percentile={percentile}"
                    );
                }
            }
            Ok(())
        })
        .size_min(4096)
        .budget_ms(200)
        .run();
    }

    #[test]
    fn arbtest_trigger_is_monotonic_in_size_and_isolates_small_transfer_rates() {
        crate::io::test_schedule::TestSchedule::once(|| {
            arbtest::arbtest(|u| {
                let q = f64::from(u.int_in_range(1u8..=99)?) / 100.0;
                let policy = RaceStragglers::at(q);
                let fast_small_only = RaceStragglers::at(q);
                let steps = u.int_in_range(64usize..=160)?;

                for _ in 0..steps {
                    let is_large = u.arbitrary::<bool>()?;
                    let bytes = if is_large {
                        u.int_in_range(RaceStragglers::MIN_RATE_BYTES..=16 * BLOCK_SIZE_U64)?
                    } else {
                        u.int_in_range(1u64..=RaceStragglers::MIN_RATE_BYTES - 1)?
                    };
                    let ttfb = Duration::from_micros(u.int_in_range(0u64..=800_000)?);
                    let body = if u.arbitrary::<bool>()? {
                        Duration::ZERO
                    } else {
                        Duration::from_micros(u.int_in_range(0u64..=2_000_000)?)
                    };
                    let received = ttfb + body;
                    let io = Io::Get {
                        path: b"f",
                        bytes: 0..bytes,
                        racer: u.int_in_range(0u8..=1)?,
                    };
                    if u.ratio(1, 5)? {
                        // Non-Landed phases must never mutate learned latency estimates.
                        let before = (
                            policy.trigger_for(4096),
                            policy.trigger_for(4 * BLOCK_SIZE_U64),
                        );
                        let phase = match u.int_in_range(0u8..=3)? {
                            0 => IoPhase::Started,
                            1 => IoPhase::Answered { after: ttfb },
                            2 => IoPhase::Finished {
                                bytes,
                                after: received,
                            },
                            _ => IoPhase::Cancelled { after: received },
                        };
                        policy.on_io(&IoEvent::new(io, phase));
                        assert_eq!(
                            before,
                            (
                                policy.trigger_for(4096),
                                policy.trigger_for(4 * BLOCK_SIZE_U64)
                            )
                        );
                        continue;
                    }

                    let event = IoEvent::new(
                        io,
                        IoPhase::Landed {
                            answered: ttfb,
                            received,
                            landing: Duration::ZERO,
                            after: received,
                            waited: Duration::ZERO,
                        },
                    );
                    policy.on_io(&event);
                    let fast_ttfb = ttfb.min(Duration::from_millis(50));
                    let small_bytes = if is_large { 4096 } else { bytes };
                    fast_small_only.on_io(&landed_get(small_bytes, fast_ttfb, fast_ttfb));

                    let a = u.int_in_range(0u64..=16 * BLOCK_SIZE_U64)?;
                    let b = u.int_in_range(a..=16 * BLOCK_SIZE_U64)?;
                    assert!(
                        policy.trigger_for(a) <= policy.trigger_for(b),
                        "non-monotonic trigger: {a} -> {:?} > {b} -> {:?}",
                        policy.trigger_for(a),
                        policy.trigger_for(b),
                    );
                    assert!(
                        fast_small_only.trigger_for(4 * BLOCK_SIZE_U64) >= RaceStragglers::START,
                        "fast small GETs must never populate per_mib or drop bulk trigger below START"
                    );
                }
                Ok(())
            })
            .budget_ms(200)
            .run();
        });
    }
}
