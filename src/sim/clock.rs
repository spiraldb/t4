//! Deterministic virtual clock and timer queue for simulation mode.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::future::BoxFuture;

#[derive(Clone, Debug, Default)]
pub(crate) struct SimClock {
    state: Arc<Mutex<SimClockState>>,
}

#[derive(Debug, Default)]
struct SimClockState {
    now: Duration,
    next_timer_id: u64,
    timers: BTreeMap<(Duration, u64), Option<Waker>>,
}

impl SimClock {
    pub(crate) fn now(&self) -> Duration {
        self.lock().now
    }

    pub(crate) fn advance_time(&self, delta: Duration) -> usize {
        let mut expired = Vec::new();
        let woken_count = {
            let mut state = self.lock();
            state.now = state.now.saturating_add(delta);
            let now = state.now;
            let keys: Vec<(Duration, u64)> = state
                .timers
                .range(..=(now, u64::MAX))
                .map(|(&key, _)| key)
                .collect();
            let count = keys.len();
            for key in keys {
                if let Some(Some(waker)) = state.timers.remove(&key) {
                    expired.push(waker);
                }
            }
            count
        };
        for waker in expired {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()));
            }))
            .map_err(std::mem::forget);
        }
        woken_count
    }

    pub(crate) fn next_timer_deadline(&self) -> Option<Duration> {
        self.lock()
            .timers
            .keys()
            .next()
            .map(|&(deadline, _)| deadline)
    }

    pub(crate) fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        let mut state = self.lock();
        let deadline = state.now.saturating_add(duration);
        if duration.is_zero() {
            return Box::pin(std::future::ready(()));
        }
        state.next_timer_id = state.next_timer_id.wrapping_add(1);
        let id = state.next_timer_id;
        state.timers.insert((deadline, id), None);
        drop(state);
        Box::pin(SimSleep {
            clock: self.clone(),
            deadline,
            id,
            completed: false,
        })
    }

    fn lock(&self) -> MutexGuard<'_, SimClockState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct SimSleep {
    clock: SimClock,
    deadline: Duration,
    id: u64,
    completed: bool,
}

impl Future for SimSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.completed {
            return Poll::Ready(());
        }
        // Clone before acquiring `self.clock` so custom `RawWaker` vtables cannot deadlock.
        let new_waker = cx.waker().clone();
        let (ready, displaced_wakers) = {
            let mut state = self.clock.lock();
            if state.now >= self.deadline {
                let removed = state.timers.remove(&(self.deadline, self.id)).flatten();
                (true, (Some(new_waker), removed))
            } else {
                let displaced = state
                    .timers
                    .entry((self.deadline, self.id))
                    .or_insert(None)
                    .replace(new_waker);
                (false, (None, displaced))
            }
        };
        drop(displaced_wakers);
        if ready {
            self.completed = true;
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl Drop for SimSleep {
    fn drop(&mut self) {
        if !self.completed {
            let removed = {
                let mut state = self.clock.lock();
                state.timers.remove(&(self.deadline, self.id))
            };
            drop(removed);
        }
    }
}
