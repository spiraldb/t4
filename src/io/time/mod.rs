//! An owned clock: clones share an epoch, and tests explicitly advance time.
use std::time::Duration;

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
#[derive(Clone)]
struct BaseClock(std::time::Instant);

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
impl Default for BaseClock {
    fn default() -> Self {
        Self(std::time::Instant::now())
    }
}

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
#[derive(Clone, Default)]
struct BaseClock(std::sync::Arc<crate::io::sync::Mutex<ManualTime>>);

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
#[derive(Default)]
struct ManualTime {
    now: Duration,
    #[cfg(unix)]
    timers: Vec<crate::io::sync::thread::Thread>,
}

impl BaseClock {
    fn now(&self) -> Duration {
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        {
            self.0.elapsed()
        }
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        {
            self.0.lock().unwrap().now
        }
    }

    #[cfg(unix)]
    fn wait(&self, duration: Duration) {
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        std::thread::sleep(duration);
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        {
            self.advance(duration);
            crate::io::sync::thread::yield_now();
        }
    }

    #[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
    fn advance(&self, duration: Duration) {
        let timers = {
            let mut time = self.0.lock().unwrap();
            time.now += duration;
            std::mem::take(&mut time.timers)
        };
        for timer in timers {
            timer.unpark();
        }
    }

    #[cfg(all(
        unix,
        feature = "shuttle",
        feature = "object-store",
        any(test, t4_simulated)
    ))]
    fn timers_waiting(&self) -> usize {
        self.0.lock().unwrap().timers.len()
    }

    #[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
    fn register_timer(&self) {
        let thread = crate::io::sync::thread::current();
        let mut time = self.0.lock().unwrap();
        if !time.timers.iter().any(|timer| timer.id() == thread.id()) {
            time.timers.push(thread);
        }
    }
}

#[cfg(not(feature = "simulation"))]
#[derive(Clone, Default)]
pub(crate) struct Clock(BaseClock);

#[cfg(feature = "simulation")]
#[derive(Clone)]
pub(crate) struct Clock(ClockInner);

#[cfg(feature = "simulation")]
#[derive(Clone)]
enum ClockInner {
    Default(BaseClock),
    Sim(crate::sim::SimClock),
}

#[cfg(feature = "simulation")]
impl Default for Clock {
    fn default() -> Self {
        Self(ClockInner::Default(BaseClock::default()))
    }
}

impl Clock {
    #[cfg(feature = "simulation")]
    pub(crate) fn from_sim(clock: crate::sim::SimClock) -> Self {
        Self(ClockInner::Sim(clock))
    }

    pub(crate) fn now(&self) -> Duration {
        #[cfg(not(feature = "simulation"))]
        {
            self.0.now()
        }
        #[cfg(feature = "simulation")]
        match &self.0 {
            ClockInner::Default(base) => base.now(),
            ClockInner::Sim(sim) => sim.now(),
        }
    }

    #[cfg(unix)]
    pub(crate) fn wait(&self, duration: Duration) {
        #[cfg(not(feature = "simulation"))]
        {
            self.0.wait(duration);
        }
        #[cfg(feature = "simulation")]
        match &self.0 {
            ClockInner::Default(base) => base.wait(duration),
            ClockInner::Sim(sim) => {
                let _ = sim.advance_time(duration);
            }
        }
    }

    #[cfg(all(
        unix,
        feature = "shuttle",
        feature = "object-store",
        any(test, t4_simulated)
    ))]
    pub(crate) fn advance(&self, duration: Duration) {
        #[cfg(not(feature = "simulation"))]
        {
            self.0.advance(duration);
        }
        #[cfg(feature = "simulation")]
        match &self.0 {
            ClockInner::Default(base) => base.advance(duration),
            ClockInner::Sim(sim) => {
                let _ = sim.advance_time(duration);
            }
        }
    }

    #[cfg(all(
        unix,
        feature = "shuttle",
        feature = "object-store",
        any(test, t4_simulated)
    ))]
    pub(crate) fn timers_waiting(&self) -> usize {
        #[cfg(not(feature = "simulation"))]
        {
            self.0.timers_waiting()
        }
        #[cfg(feature = "simulation")]
        match &self.0 {
            ClockInner::Default(base) => base.timers_waiting(),
            ClockInner::Sim(_) => 0,
        }
    }

    #[cfg(all(unix, feature = "shuttle", any(test, t4_simulated)))]
    pub(crate) fn register_timer(&self) {
        #[cfg(not(feature = "simulation"))]
        {
            self.0.register_timer();
        }
        #[cfg(feature = "simulation")]
        match &self.0 {
            ClockInner::Default(base) => base.register_timer(),
            ClockInner::Sim(_) => {}
        }
    }
}
