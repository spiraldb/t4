//! An owned clock: clones share an epoch, and tests explicitly advance time.
use std::time::Duration;

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
use crate::io::sync::Mutex;
#[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
use crate::io::sync::thread;

#[cfg(feature = "simulation")]
mod virtual_clock;
#[cfg(feature = "simulation")]
pub(crate) use virtual_clock::SimClock;

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
#[derive(Default)]
struct ManualTime {
    now: Duration,
    #[cfg(unix)]
    timers: Vec<thread::Thread>,
}

#[derive(Clone)]
pub(crate) struct Clock(ClockInner);

#[derive(Clone)]
enum ClockInner {
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    System(std::time::Instant),
    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
    Manual(std::sync::Arc<Mutex<ManualTime>>),
    #[cfg(feature = "simulation")]
    Sim(SimClock),
}

impl Default for Clock {
    fn default() -> Self {
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        {
            Self(ClockInner::System(std::time::Instant::now()))
        }
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        {
            Self(ClockInner::Manual(Default::default()))
        }
    }
}

impl Clock {
    #[cfg(feature = "simulation")]
    pub(crate) fn from_sim(clock: SimClock) -> Self {
        Self(ClockInner::Sim(clock))
    }

    pub(crate) fn is_simulated(&self) -> bool {
        match &self.0 {
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            ClockInner::System(_) => false,
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            ClockInner::Manual(_) => true,
            #[cfg(feature = "simulation")]
            ClockInner::Sim(_) => true,
        }
    }

    #[cfg_attr(
        all(feature = "shuttle", any(test, t4_simulated)),
        expect(
            clippy::unwrap_used,
            reason = "A poisoned manual clock invalidates the schedule."
        )
    )]
    pub(crate) fn now(&self) -> Duration {
        match &self.0 {
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            ClockInner::System(epoch) => epoch.elapsed(),
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            ClockInner::Manual(manual) => manual.lock().unwrap().now,
            #[cfg(feature = "simulation")]
            ClockInner::Sim(sim) => sim.now(),
        }
    }

    #[cfg(unix)]
    pub(crate) fn wait(&self, duration: Duration) {
        match &self.0 {
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            ClockInner::System(_) => std::thread::sleep(duration),
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            ClockInner::Manual(_) => {
                self.advance(duration);
                thread::yield_now();
            }
            #[cfg(feature = "simulation")]
            ClockInner::Sim(sim) => {
                let _ = sim.advance_time(duration);
            }
        }
    }

    #[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
    #[expect(
        clippy::unwrap_used,
        reason = "A poisoned manual clock invalidates the schedule."
    )]
    pub(crate) fn advance(&self, duration: Duration) {
        match &self.0 {
            ClockInner::Manual(manual) => {
                let timers = {
                    let mut time = manual.lock().unwrap();
                    time.now += duration;
                    std::mem::take(&mut time.timers)
                };
                for timer in timers {
                    timer.unpark();
                }
            }
            #[cfg(feature = "simulation")]
            ClockInner::Sim(sim) => {
                let _ = sim.advance_time(duration);
            }
        }
    }

    #[cfg(all(
        unix,
        feature = "shuttle",
        feature = "object-store",
        any(test, all(feature = "__fuzz", t4_simulated))
    ))]
    #[expect(
        clippy::unwrap_used,
        reason = "A poisoned manual clock invalidates the schedule."
    )]
    pub(crate) fn timers_waiting(&self) -> usize {
        match &self.0 {
            ClockInner::Manual(manual) => manual.lock().unwrap().timers.len(),
            #[cfg(feature = "simulation")]
            ClockInner::Sim(_) => 0,
        }
    }

    #[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
    #[expect(
        clippy::unwrap_used,
        reason = "A poisoned manual clock invalidates the schedule."
    )]
    pub(crate) fn register_timer(&self) {
        match &self.0 {
            ClockInner::Manual(manual) => {
                let thread = thread::current();
                let mut time = manual.lock().unwrap();
                if !time.timers.iter().any(|timer| timer.id() == thread.id()) {
                    time.timers.push(thread);
                }
            }
            #[cfg(feature = "simulation")]
            ClockInner::Sim(_) => {}
        }
    }
}
