#![expect(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_in_result,
    reason = "An unexpected result fails the scenario."
)]
#![expect(
    clippy::unwrap_used,
    reason = "A poisoned callback lock fails the test."
)]
use std::future::Future;
use std::sync::Mutex as StdMutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::RawWaker;
use std::task::RawWakerVTable;
use std::task::Waker;
#[cfg(not(feature = "shuttle"))]
use std::time::Duration;
#[cfg(not(feature = "shuttle"))]
use std::time::Instant;

use crate::io::sync::Arc;
use crate::io::sync::Condvar;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::thread;

pub(in crate::cache) struct ReentrantWaker {
    on_clone: StdMutex<Option<Box<dyn FnOnce() + Send>>>,
    on_drop: StdMutex<Option<Box<dyn FnOnce() + Send>>>,
    clones: AtomicUsize,
    dropped: AtomicBool,
}

impl ReentrantWaker {
    const VTABLE: RawWakerVTable = RawWakerVTable::new(
        Self::clone_raw,
        Self::wake_raw,
        Self::wake_by_ref_raw,
        Self::drop_raw,
    );

    #[inline(never)]
    fn vtable() -> &'static RawWakerVTable {
        &Self::VTABLE
    }

    pub(in crate::cache) fn new(
        on_clone: Option<Box<dyn FnOnce() + Send>>,
        on_drop: Option<Box<dyn FnOnce() + Send>>,
    ) -> (Arc<Self>, Waker) {
        let state = Arc::new(Self {
            on_clone: StdMutex::new(on_clone),
            on_drop: StdMutex::new(on_drop),
            clones: AtomicUsize::new(0),
            dropped: AtomicBool::new(false),
        });
        let raw = RawWaker::new(Arc::into_raw(Arc::clone(&state)).cast(), Self::vtable());
        // SAFETY: `raw` owns one `Arc<Self>` refcount balanced by `wake_raw`/`drop_raw`.
        let waker = unsafe { Waker::from_raw(raw) };
        (state, waker)
    }

    pub(in crate::cache) fn arm_drop(&self, callback: impl FnOnce() + Send + 'static) {
        *self.on_drop.lock().unwrap() = Some(Box::new(callback));
    }

    #[cfg(feature = "shuttle")]
    pub(in crate::cache) fn was_cloned(&self) -> bool {
        self.clone_count() != 0
    }

    pub(in crate::cache) fn clone_count(&self) -> usize {
        self.clones.load(Ordering::Acquire)
    }

    pub(in crate::cache) fn was_dropped(&self) -> bool {
        self.dropped.load(Ordering::Acquire)
    }

    unsafe fn clone_raw(data: *const ()) -> RawWaker {
        let ptr = data.cast::<Self>();
        // SAFETY: `data` came from `Arc::into_raw` with a live refcount.
        unsafe { Arc::increment_strong_count(ptr) };
        let state = unsafe { Arc::from_raw(ptr) };
        state.clones.fetch_add(1, Ordering::Release);
        if let Some(callback) = state.on_clone.lock().unwrap().take() {
            callback();
        }
        RawWaker::new(Arc::into_raw(state).cast(), Self::vtable())
    }

    unsafe fn wake_raw(data: *const ()) {
        // SAFETY: `wake` consumes one owned `Arc<Self>` refcount.
        drop(unsafe { Arc::from_raw(data.cast::<Self>()) });
    }

    unsafe fn wake_by_ref_raw(_data: *const ()) {}

    unsafe fn drop_raw(data: *const ()) {
        // SAFETY: `drop` consumes one owned `Arc<Self>` refcount.
        let state = unsafe { Arc::from_raw(data.cast::<Self>()) };
        state.dropped.store(true, Ordering::Release);
        if let Some(callback) = state.on_drop.lock().unwrap().take() {
            callback();
        }
    }
}

/// Test executor that holds its per-executor task lock across every `Future::poll` and across
/// `Future` completion/cancellation drop, while its `RawWaker` acquires that exact same task lock
/// on `clone`, `wake`, `wake_by_ref`, and `drop`.
///
/// Uses `crate::io::sync::Mutex` (`std::sync::Mutex` on OS threads with a fast-fail deadlock
/// timeout, and `shuttle::sync::Mutex` under `--features shuttle` so Shuttle's scheduler
/// explores cross-thread waker contention without parking the single carrier OS thread).
#[derive(Clone)]
pub(in crate::cache) struct HostileExecutor {
    core: Arc<HostileCore>,
    hold_across_poll: bool,
}

struct HostileCore {
    state: Mutex<HostileTaskState>,
    available: Condvar,
    woken: Condvar,
    #[cfg(not(feature = "shuttle"))]
    timeout: Duration,
}

#[derive(Default)]
struct HostileTaskState {
    owner: Option<thread::ThreadId>,
    depth: usize,
    notified: bool,
    on_wake: Option<Box<dyn FnOnce() + Send>>,
    timed_out_in: Option<&'static str>,
    clones: usize,
    wakes: usize,
    drops: usize,
}

struct TaskLockGuard<'a> {
    core: &'a HostileCore,
}

impl Default for HostileExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl HostileExecutor {
    #[cfg(not(feature = "shuttle"))]
    const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

    pub(in crate::cache) fn new() -> Self {
        Self {
            core: Arc::new(HostileCore {
                state: Mutex::new(HostileTaskState::default()),
                available: Condvar::new(),
                woken: Condvar::new(),
                #[cfg(not(feature = "shuttle"))]
                timeout: Self::DEFAULT_TIMEOUT,
            }),
            hold_across_poll: true,
        }
    }

    /// Disables holding the waker-acquired task lock across `Future::poll` and `Future::drop` on
    /// sibling multi-executor workers so at most one `HostileExecutor` holds a poll-spanning lock
    /// at a time (preventing synthetic `ExecA -> ExecB -> ExecA` cross-executor waker cycles with
    /// zero `t4` locks involved, while still catching any `t4` lock -> `Waker` inversion).
    #[cfg(all(unix, feature = "object-store"))]
    pub(in crate::cache) fn with_poll_lock(mut self, hold_across_poll: bool) -> Self {
        self.hold_across_poll = hold_across_poll;
        self
    }

    pub(in crate::cache) fn arm_on_wake(&self, hook: impl FnOnce() + Send + 'static) {
        self.core.lock_state().on_wake = Some(Box::new(hook));
    }

    #[cfg(all(test, unix, feature = "object-store"))]
    pub(in crate::cache) fn is_parked(&self) -> bool {
        let state = self.core.lock_state();
        state.owner.is_none() && !state.notified
    }

    pub(in crate::cache) fn drive<F: Future>(&self, fut: F) -> F::Output {
        #[cfg(not(feature = "shuttle"))]
        let deadline = Instant::now() + self.core.timeout;

        let mut pinned = Some(Box::pin(fut));
        loop {
            let task_guard = self.hold_across_poll.then(|| {
                self.core.acquire_task_lock(
                    "HostileExecutor::drive(poll)",
                    #[cfg(not(feature = "shuttle"))]
                    Some(deadline),
                )
            });
            self.core.clear_notified();
            let waker = self.core.new_waker();
            let poll = {
                let mut cx = Context::from_waker(&waker);
                pinned
                    .as_mut()
                    .expect("future stays live until Ready")
                    .as_mut()
                    .poll(&mut cx)
            };
            match poll {
                Poll::Ready(output) => {
                    // Drop both the completed future and its waker while still holding the task lock.
                    drop(pinned.take());
                    drop(waker);
                    drop(task_guard);
                    self.core.assert_no_timeout();
                    return output;
                }
                Poll::Pending => {
                    drop(waker);
                    drop(task_guard);
                    self.core.assert_no_timeout();
                    self.core.wait_for_wake(
                        #[cfg(not(feature = "shuttle"))]
                        deadline,
                    );
                }
            }
        }
    }

    pub(in crate::cache) fn cancel_after_polls<F: Future>(
        &self,
        fut: F,
        max_polls: usize,
    ) -> Option<F::Output> {
        #[cfg(not(feature = "shuttle"))]
        let deadline = Instant::now() + self.core.timeout;

        let mut pinned = Some(Box::pin(fut));
        if max_polls == 0 {
            let task_guard = self.hold_across_poll.then(|| {
                self.core.acquire_task_lock(
                    "HostileExecutor::cancel_after_polls(0)",
                    #[cfg(not(feature = "shuttle"))]
                    Some(deadline),
                )
            });
            drop(pinned.take());
            drop(task_guard);
            self.core.assert_no_timeout();
            return None;
        }

        for poll_index in 0..max_polls {
            let task_guard = self.hold_across_poll.then(|| {
                self.core.acquire_task_lock(
                    "HostileExecutor::cancel_after_polls",
                    #[cfg(not(feature = "shuttle"))]
                    Some(deadline),
                )
            });
            self.core.clear_notified();
            let waker = self.core.new_waker();
            let poll = {
                let mut cx = Context::from_waker(&waker);
                pinned
                    .as_mut()
                    .expect("future stays live until Ready or final poll")
                    .as_mut()
                    .poll(&mut cx)
            };
            match poll {
                Poll::Ready(output) => {
                    drop(pinned.take());
                    drop(waker);
                    drop(task_guard);
                    self.core.assert_no_timeout();
                    return Some(output);
                }
                Poll::Pending if poll_index + 1 == max_polls => {
                    // Cancel/drop `fut` while STILL holding the exact same task lock guard.
                    drop(pinned.take());
                    drop(waker);
                    drop(task_guard);
                    self.core.assert_no_timeout();
                    return None;
                }
                Poll::Pending => {
                    drop(waker);
                    drop(task_guard);
                    self.core.assert_no_timeout();
                    thread::yield_now();
                }
            }
        }
        unreachable!("loop returns on final poll_index")
    }

    pub(in crate::cache) fn clone_count(&self) -> usize {
        self.core.lock_state().clones
    }

    pub(in crate::cache) fn wake_count(&self) -> usize {
        self.core.lock_state().wakes
    }

    pub(in crate::cache) fn drop_count(&self) -> usize {
        self.core.lock_state().drops
    }
}

impl HostileCore {
    const VTABLE: RawWakerVTable = RawWakerVTable::new(
        Self::clone_raw,
        Self::wake_raw,
        Self::wake_by_ref_raw,
        Self::drop_raw,
    );

    #[inline(never)]
    fn vtable() -> &'static RawWakerVTable {
        &Self::VTABLE
    }

    fn lock_state(&self) -> MutexGuard<'_, HostileTaskState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn clear_notified(&self) {
        self.lock_state().notified = false;
    }

    fn assert_no_timeout(&self) {
        if !thread::panicking()
            && let Some(op) = self.lock_state().timed_out_in
        {
            panic!("HostileExecutor detected task-lock deadlock timeout during {op}");
        }
    }

    fn acquire_task_lock(
        &self,
        op: &'static str,
        #[cfg(not(feature = "shuttle"))] deadline: Option<Instant>,
    ) -> TaskLockGuard<'_> {
        let current = thread::current().id();
        let mut state = self.lock_state();
        if state.owner == Some(current) {
            state.depth += 1;
            return TaskLockGuard { core: self };
        }

        #[cfg(not(feature = "shuttle"))]
        let deadline = deadline.unwrap_or_else(|| Instant::now() + self.timeout);

        while state.owner.is_some() {
            #[cfg(feature = "shuttle")]
            {
                let _ = op;
                state = self
                    .available
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            #[cfg(not(feature = "shuttle"))]
            {
                let now = Instant::now();
                let Some(remaining) = deadline.checked_duration_since(now) else {
                    state.timed_out_in.get_or_insert(op);
                    panic!(
                        "HostileExecutor task-lock timeout after {:?} in {op}: lock-order inversion",
                        self.timeout
                    );
                };
                let (next_state, wait_res) = self
                    .available
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(PoisonError::into_inner);
                state = next_state;
                if wait_res.timed_out() && state.owner.is_some() {
                    state.timed_out_in.get_or_insert(op);
                    panic!(
                        "HostileExecutor task-lock timeout after {:?} in {op}: lock-order inversion",
                        self.timeout
                    );
                }
            }
        }

        state.owner = Some(current);
        state.depth = 1;
        TaskLockGuard { core: self }
    }

    fn wait_for_wake(&self, #[cfg(not(feature = "shuttle"))] deadline: Instant) {
        let mut state = self.lock_state();
        while !state.notified && state.timed_out_in.is_none() {
            #[cfg(feature = "shuttle")]
            {
                state = self
                    .woken
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            #[cfg(not(feature = "shuttle"))]
            {
                let now = Instant::now();
                let Some(remaining) = deadline.checked_duration_since(now) else {
                    state
                        .timed_out_in
                        .get_or_insert("HostileExecutor::drive(wait)");
                    panic!(
                        "HostileExecutor drive timed out waiting {:?} for wakeup",
                        self.timeout
                    );
                };
                let (next_state, wait_res) = self
                    .woken
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(PoisonError::into_inner);
                state = next_state;
                if wait_res.timed_out() && !state.notified && state.timed_out_in.is_none() {
                    state
                        .timed_out_in
                        .get_or_insert("HostileExecutor::drive(wait)");
                    panic!(
                        "HostileExecutor drive timed out waiting {:?} for wakeup",
                        self.timeout
                    );
                }
            }
        }
        if let Some(op) = state.timed_out_in {
            panic!("HostileExecutor detected task-lock deadlock timeout during {op}");
        }
    }

    fn new_waker(self: &Arc<Self>) -> Waker {
        let raw = RawWaker::new(Arc::into_raw(Arc::clone(self)).cast(), Self::vtable());
        // SAFETY: `raw` owns one `Arc<Self>` refcount balanced by `wake_raw`/`drop_raw`.
        unsafe { Waker::from_raw(raw) }
    }

    fn record_wake(&self, op: &'static str, also_drop: bool) {
        let task_guard = self.acquire_task_lock(
            op,
            #[cfg(not(feature = "shuttle"))]
            None,
        );
        let hook = {
            let mut state = self.lock_state();
            state.wakes += 1;
            if also_drop {
                state.drops += 1;
            }
            state.notified = true;
            let hook = state.on_wake.take();
            self.woken.notify_all();
            hook
        };
        if let Some(hook) = hook {
            hook();
        }
        drop(task_guard);
    }

    unsafe fn clone_raw(data: *const ()) -> RawWaker {
        let ptr = data.cast::<Self>();
        // SAFETY: `data` came from `Arc::into_raw` with a live refcount.
        let core = unsafe { &*ptr };
        let task_guard = core.acquire_task_lock(
            "RawWaker::clone",
            #[cfg(not(feature = "shuttle"))]
            None,
        );
        core.lock_state().clones += 1;
        // SAFETY: `ptr` has at least one active strong count while `clone_raw` runs.
        unsafe { Arc::increment_strong_count(ptr) };
        drop(task_guard);
        RawWaker::new(data, Self::vtable())
    }

    unsafe fn wake_raw(data: *const ()) {
        // SAFETY: `wake` consumes one owned `Arc<Self>` refcount.
        let core = unsafe { Arc::from_raw(data.cast::<Self>()) };
        core.record_wake("RawWaker::wake", true);
    }

    unsafe fn wake_by_ref_raw(data: *const ()) {
        // SAFETY: `data` came from `Arc::into_raw` with a live refcount.
        let core = unsafe { &*data.cast::<Self>() };
        core.record_wake("RawWaker::wake_by_ref", false);
    }

    unsafe fn drop_raw(data: *const ()) {
        // SAFETY: `drop` consumes one owned `Arc<Self>` refcount.
        let core = unsafe { Arc::from_raw(data.cast::<Self>()) };
        let task_guard = core.acquire_task_lock(
            "RawWaker::drop",
            #[cfg(not(feature = "shuttle"))]
            None,
        );
        core.lock_state().drops += 1;
        drop(task_guard);
    }
}

impl Drop for TaskLockGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.core.lock_state();
        debug_assert!(state.depth >= 1, "TaskLockGuard depth underflow");
        state.depth -= 1;
        if state.depth == 0 {
            state.owner = None;
            self.core.available.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn cloned_wakers_wake_the_same_task() {
        TestSchedule::once(|| {
            let (_, reentrant) = ReentrantWaker::new(None, None);
            assert!(reentrant.clone().will_wake(&reentrant));

            let hostile = HostileExecutor::new().core.new_waker();
            assert!(hostile.clone().will_wake(&hostile));
        });
    }

    #[test]
    fn hostile_executor_drives_wakes_and_cancels_under_task_lock() {
        TestSchedule::once(|| {
            let exec = HostileExecutor::default();
            let hook_fired = Arc::new(AtomicBool::new(false));
            let hook_flag = Arc::clone(&hook_fired);
            exec.arm_on_wake(move || {
                hook_flag.store(true, Ordering::Release);
            });

            let mut polled_once = false;
            let out = exec.drive(std::future::poll_fn(|cx| {
                if !polled_once {
                    polled_once = true;
                    let cloned = cx.waker().clone();
                    cloned.wake_by_ref();
                    cloned.wake();
                    Poll::Pending
                } else {
                    Poll::Ready(42usize)
                }
            }));
            assert_eq!(out, 42);
            assert!(hook_fired.load(Ordering::Acquire));
            assert!(exec.clone_count() >= 1);
            assert!(exec.wake_count() >= 2);
            assert!(exec.drop_count() >= 1);

            let cancelled: Option<()> = exec.cancel_after_polls(std::future::pending(), 2);
            assert_eq!(cancelled, None);
            let zero_cancelled: Option<()> = exec.cancel_after_polls(std::future::pending(), 0);
            assert_eq!(zero_cancelled, None);
        });
    }
}
