//! Time passes while every other thread waits, as it does on a machine: a wait that looks again
//! every second comes due. Under `PctScheduler`, each yield lowers this thread below runnable
//! peers; under `RandomScheduler` (`TestSchedule::fuzzed`), `QUIET_YIELDS` bounds how fast virtual
//! seconds pass while peers are still runnable. Once the script stops making progress it gives up,
//! so that a hang ends in the deadlock shuttle reports rather than in time passing for good.

use std::time::Duration;

use crate::io::sync::Arc;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::AtomicUsize;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::thread::JoinHandle;
use crate::io::sync::thread::{self};
use crate::io::time::Clock;

pub(super) struct Ticker {
    clock: Clock,
    state: Arc<TickerState>,
    thread: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct TickerState {
    progress: AtomicUsize,
    stopped: AtomicBool,
}

impl Ticker {
    /// `FrameSocket::RECHECK`, a waiting thread's longest sleep.
    pub(super) const TICK: Duration = Duration::from_secs(1);
    /// Consecutive ticker yields without script progress before advancing virtual time by `TICK`.
    const QUIET_YIELDS: usize = 32;
    /// Virtual-second advances with no progress of the script's before parking so hangs deadlock.
    const IDLE_TICKS: usize = 64;

    pub(super) fn start(clock: Clock) -> Self {
        let state = Arc::new(TickerState::default());
        let ticking = Arc::clone(&state);
        let timer = clock.clone();
        let thread = thread::spawn(move || ticking.run(&timer));
        Self {
            clock,
            state,
            thread: Some(thread),
        }
    }

    // Explicit Tick operations advance the same clock as the ticker thread.
    pub(super) fn now(&self) -> Duration {
        self.clock.now()
    }

    pub(super) fn progressed(&self) {
        self.state.progress.fetch_add(1, Ordering::Relaxed);
        if let Some(thread) = &self.thread {
            thread.thread().unpark();
        }
    }
}

impl Drop for Ticker {
    fn drop(&mut self) {
        self.state.stopped.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            drop(thread.join());
        }
    }
}

impl TickerState {
    fn run(&self, clock: &Clock) {
        let (mut seen, mut idle_ticks, mut quiet_yields) = (0, 0, 0);
        while !self.stopped.load(Ordering::Relaxed) {
            let progress = self.progress.load(Ordering::Relaxed);
            if progress != seen {
                (seen, idle_ticks, quiet_yields) = (progress, 0, 0);
            }
            if idle_ticks == Ticker::IDLE_TICKS {
                thread::park();
                continue;
            }
            quiet_yields += 1;
            if quiet_yields == Ticker::QUIET_YIELDS {
                quiet_yields = 0;
                idle_ticks += 1;
                if clock.timers_waiting() > 0 {
                    clock.advance(Ticker::TICK);
                }
            }
            thread::yield_now();
        }
    }
}
