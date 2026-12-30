use std::future::Future;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::catch_foreign_unwind;
use crate::io::sync::cooperative_yield;
use crate::io::sync::mpsc;
use crate::io::waker_relay::WakerRelay;

pub(crate) type PendingReadCompletion = PendingCompletion<(AlignedBuf, usize)>;
pub(crate) type PendingWriteCompletion = PendingCompletion<()>;

/// Ensures every request accepted onto the worker channel completes even if the worker unwinds or
/// drops its receiver concurrently with `Sender::send`, routing orphaned read wakers through
/// [`WakerRelay`].
pub(crate) struct PendingCompletion<T> {
    completion: Option<Arc<TaskCompletion<T>>>,
    relay: Option<Arc<WakerRelay>>,
}

impl<T> PendingCompletion<T> {
    fn new(completion: Arc<TaskCompletion<T>>, relay: Option<Arc<WakerRelay>>) -> Self {
        Self {
            completion: Some(completion),
            relay,
        }
    }

    pub(super) fn complete(mut self, result: Result<T>) {
        if let Some(completion) = self.completion.take() {
            if let Some(relay) = self.relay.take() {
                if let Some(waker) = completion.complete_taking_waker(result) {
                    relay.wake(waker);
                }
            } else {
                completion.complete(result);
            }
        }
    }

    fn complete_taking_waker(mut self, result: Result<T>) -> Option<Waker> {
        self.relay = None;
        self.completion
            .take()
            .and_then(|completion| completion.complete_taking_waker(result))
    }
}

impl PendingReadCompletion {
    pub(super) fn is_cancelled(&self) -> bool {
        // Only the queued request and its consumer own this completion.
        // Skip the mutex while the consumer still holds its reference.
        self.completion
            .as_ref()
            .is_some_and(|task| Arc::strong_count(task) == 1 && task.is_cancelled())
    }

    pub(super) fn complete_read(
        self,
        buf: AlignedBuf,
        result: Result<usize>,
        read_wakers: Option<&mut Vec<Waker>>,
    ) {
        // Release a failed read's buffer before the caller can observe the error.
        let result = match result {
            Ok(done) => Ok((buf, done)),
            Err(err) => {
                drop(buf);
                Err(err)
            }
        };
        if let Some(batch) = read_wakers {
            if let Some(waker) = self.complete_taking_waker(result) {
                batch.push(waker);
            }
        } else {
            self.complete(result);
        }
    }
}

impl<T> Drop for PendingCompletion<T> {
    fn drop(&mut self) {
        if let Some(completion) = self.completion.take()
            && Arc::strong_count(&completion) > 1
        {
            let err = Err(Error::worker_disconnected());
            if let Some(relay) = self.relay.take() {
                if let Some(waker) = completion.complete_taking_waker(err) {
                    relay.wake(waker);
                }
            } else {
                completion.complete(err);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FilePosition {
    file: u32,
    offset: u64,
}

impl FilePosition {
    pub(crate) fn new(file: u32, offset: u64) -> Self {
        Self { file, offset }
    }

    pub(crate) fn file(self) -> u32 {
        self.file
    }

    pub(crate) fn offset(self) -> u64 {
        self.offset
    }

    pub(crate) fn advanced(self, bytes: u64) -> Self {
        Self {
            file: self.file,
            offset: self.offset + bytes,
        }
    }
}

#[derive(Debug)]
pub(crate) struct PageWrite {
    pub(crate) buf: AlignedBuf,
    pub(crate) at: FilePosition,
}

pub(crate) struct TaskCompletion<T> {
    // A poll can prepare its waker outside the lock. Only the mutex grants
    // ownership of the result or the registered waker.
    ready: AtomicBool,
    inner: Mutex<TaskCompletionState<T>>,
}

enum TaskCompletionState<T> {
    Pending(Option<Waker>),
    Ready(Result<T>),
    Consumed,
    Cancelled,
}

impl<T> TaskCompletion<T> {
    pub(crate) fn new() -> Self {
        Self {
            ready: AtomicBool::new(false),
            inner: Mutex::new(TaskCompletionState::Pending(None)),
        }
    }

    pub(crate) fn ready(result: Result<T>) -> Self {
        Self {
            ready: AtomicBool::new(true),
            inner: Mutex::new(TaskCompletionState::Ready(result)),
        }
    }

    #[expect(
        clippy::expect_used,
        clippy::panic,
        reason = "A task must complete once and its consumer must take the result once."
    )]
    pub(crate) fn complete_taking_waker(&self, result: Result<T>) -> Option<Waker> {
        let mut inner = self
            .inner
            .lock()
            .expect("task completion mutex poisoned while completing");
        match &mut *inner {
            TaskCompletionState::Pending(waker) => {
                let waker = waker.take();
                *inner = TaskCompletionState::Ready(result);
                self.ready.store(true, Ordering::Release);
                waker
            }
            TaskCompletionState::Cancelled => {
                drop(inner);
                None
            }
            TaskCompletionState::Ready(_) => panic!("task completion completed twice"),
            TaskCompletionState::Consumed => {
                panic!("task completion completed after result was consumed")
            }
        }
    }

    pub(crate) fn complete(&self, result: Result<T>) {
        if let Some(waker) = self.complete_taking_waker(result) {
            // A panicking foreign `Waker` (or panic-payload destructor) must not unwind the
            // completing worker thread.
            catch_foreign_unwind(|| waker.wake());
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    fn is_cancelled(&self) -> bool {
        matches!(
            *self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            TaskCompletionState::Cancelled
        )
    }

    // Shared waiters cancel only their waker. GetQueue::hand_all must retain
    // each permit until all sibling turns have a result.
    pub(crate) fn cancel(&self) {
        self.cancel_pending(false);
    }

    fn cancel_pending(&self, discard_result: bool) {
        let waker = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let TaskCompletionState::Pending(waker) = &mut *inner else {
                return;
            };
            let waker = waker.take();
            if discard_result {
                *inner = TaskCompletionState::Cancelled;
            }
            waker
        };
        drop(waker);
    }

    #[expect(
        clippy::expect_used,
        clippy::panic,
        reason = "A task must complete once and its consumer must take the result once."
    )]
    pub(crate) fn poll_result(&self, cx: &mut Context<'_>) -> Poll<Result<T>> {
        // A clone can reenter completion. Check the authoritative state after
        // the clone, and release the lock before either waker can drop.
        let new_waker = (!self.is_ready()).then(|| cx.waker().clone());
        let mut inner = self
            .inner
            .lock()
            .expect("task completion mutex poisoned while polling");
        match &mut *inner {
            TaskCompletionState::Pending(waker) => {
                let old = waker.replace(new_waker.expect("completion cannot revert to pending"));
                drop(inner);
                drop(old);
                cooperative_yield();
                Poll::Pending
            }
            TaskCompletionState::Ready(_) => {
                let TaskCompletionState::Ready(result) =
                    std::mem::replace(&mut *inner, TaskCompletionState::Consumed)
                else {
                    unreachable!("state changed while polling completion");
                };
                self.ready.store(false, Ordering::Release);
                Poll::Ready(result)
            }
            TaskCompletionState::Cancelled => {
                Poll::Ready(Err(Error::Io(std::io::ErrorKind::Interrupted.into())))
            }
            TaskCompletionState::Consumed => {
                drop(inner);
                panic!("task completion polled after result consumed");
            }
        }
    }
}

impl Error {
    pub(crate) fn worker_disconnected() -> Self {
        Self::Io(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "io worker thread is not running",
        ))
    }
}

pub(crate) enum WorkerRequest {
    Read {
        buf: AlignedBuf,
        at: FilePosition,
        completion: PendingReadCompletion,
        #[cfg(feature = "simulation")]
        submission_seq: u64,
    },
    Write {
        writes: Vec<PageWrite>,
        completion: PendingWriteCompletion,
        #[cfg(feature = "simulation")]
        submission_seq: u64,
    },
}

impl WorkerRequest {
    pub(super) fn op_count(&self) -> usize {
        match self {
            Self::Read { .. } => 1,
            Self::Write { writes, .. } => writes.len(),
        }
    }

    pub(super) fn fail(self, err: Error, read_wakers: Option<&mut Vec<Waker>>) {
        match self {
            Self::Read {
                buf, completion, ..
            } => {
                completion.complete_read(buf, Err(err), read_wakers);
            }
            Self::Write {
                writes, completion, ..
            } => {
                drop(writes);
                completion.complete(Err(err));
            }
        }
    }

    #[cfg(feature = "simulation")]
    pub(super) fn submission_seq(&self) -> u64 {
        match self {
            Self::Read { submission_seq, .. } | Self::Write { submission_seq, .. } => {
                *submission_seq
            }
        }
    }

    #[cfg(feature = "simulation")]
    fn set_submission_seq(&mut self, seq: u64) {
        match self {
            Self::Read { submission_seq, .. } | Self::Write { submission_seq, .. } => {
                *submission_seq = seq;
            }
        }
    }

    fn send(
        mut self,
        tx: &mpsc::Sender<Self>,
        #[cfg(feature = "simulation")] sim: Option<&dyn SimTaskNotify>,
    ) -> Result<()> {
        #[cfg(feature = "simulation")]
        let op_count = self.op_count();
        #[cfg(feature = "simulation")]
        if let Some(sim) = sim {
            self.set_submission_seq(sim.reserve_send(op_count));
        }
        #[cfg(not(feature = "simulation"))]
        let _ = &mut self;
        tx.send(self).map_err(|_| {
            #[cfg(feature = "simulation")]
            if let Some(sim) = sim {
                sim.cancel_send(op_count);
            }
            Error::worker_disconnected()
        })
    }
}

#[cfg(feature = "simulation")]
pub(crate) trait SimTaskNotify: Send + Sync {
    fn reserve_send(&self, op_count: usize) -> u64;
    fn cancel_send(&self, op_count: usize);
    fn auto_drain_io_if_enabled(&self);
}

#[cfg(feature = "simulation")]
pub(crate) type SimTaskHandle = Arc<dyn SimTaskNotify>;

struct WorkerTask<T> {
    completion: Option<Arc<TaskCompletion<T>>>,
    #[cfg(feature = "simulation")]
    sim: Option<SimTaskHandle>,
}

impl<T> WorkerTask<T> {
    fn ready(result: Result<T>) -> Self {
        Self {
            completion: Some(Arc::new(TaskCompletion::ready(result))),
            #[cfg(feature = "simulation")]
            sim: None,
        }
    }

    fn submit(
        tx: &mpsc::Sender<WorkerRequest>,
        relay: Option<Arc<WakerRelay>>,
        #[cfg(feature = "simulation")] sim: Option<SimTaskHandle>,
        make_request: impl FnOnce(PendingCompletion<T>) -> WorkerRequest,
    ) -> Result<Self> {
        let completion = Arc::new(TaskCompletion::new());
        make_request(PendingCompletion::new(Arc::clone(&completion), relay)).send(
            tx,
            #[cfg(feature = "simulation")]
            sim.as_deref(),
        )?;
        Ok(Self {
            completion: Some(completion),
            #[cfg(feature = "simulation")]
            sim,
        })
    }

    #[expect(clippy::panic, reason = "The caller must not poll a completed task.")]
    fn poll(&mut self, cx: &mut Context<'_>, name: &str) -> Poll<Result<T>> {
        let completion = self
            .completion
            .as_ref()
            .unwrap_or_else(|| panic!("{name} polled after completion"));
        let poll = completion.poll_result(cx);
        #[cfg(feature = "simulation")]
        let poll = if poll.is_pending()
            && let Some(sim) = &self.sim
        {
            sim.auto_drain_io_if_enabled();
            completion.poll_result(cx)
        } else {
            poll
        };
        if poll.is_ready() {
            self.completion = None;
        }
        poll
    }
}

impl<T> Drop for WorkerTask<T> {
    fn drop(&mut self) {
        if let Some(completion) = self.completion.take() {
            completion.cancel_pending(true);
        }
    }
}

pub(crate) struct FileReadTask(WorkerTask<(AlignedBuf, usize)>);

impl FileReadTask {
    /// Sends now, not on first poll, so the channel's order is the callers' order.
    #[cfg(test)]
    pub(crate) fn new(
        tx: mpsc::Sender<WorkerRequest>,
        buf: AlignedBuf,
        at: FilePosition,
    ) -> Result<Self> {
        Self::submit(
            &tx,
            None,
            #[cfg(feature = "simulation")]
            None,
            buf,
            at,
        )
    }

    pub(crate) fn submit(
        tx: &mpsc::Sender<WorkerRequest>,
        relay: Option<Arc<WakerRelay>>,
        #[cfg(feature = "simulation")] sim: Option<SimTaskHandle>,
        buf: AlignedBuf,
        at: FilePosition,
    ) -> Result<Self> {
        Ok(Self(WorkerTask::submit(
            tx,
            relay,
            #[cfg(feature = "simulation")]
            sim,
            |completion| WorkerRequest::Read {
                buf,
                at,
                completion,
                #[cfg(feature = "simulation")]
                submission_seq: 0,
            },
        )?))
    }
}

impl Future for FileReadTask {
    type Output = Result<(AlignedBuf, usize)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().0.poll(cx, "FileReadTask")
    }
}

pub(crate) struct FileWriteTask(WorkerTask<()>);

impl FileWriteTask {
    pub(crate) fn ready(result: Result<()>) -> Self {
        Self(WorkerTask::ready(result))
    }

    /// Sends now, not on first poll, so the channel's order is the callers', not the poll order.
    pub(crate) fn submit(
        tx: &mpsc::Sender<WorkerRequest>,
        #[cfg(feature = "simulation")] sim: Option<SimTaskHandle>,
        writes: Vec<PageWrite>,
    ) -> Result<Self> {
        Ok(Self(WorkerTask::submit(
            tx,
            None,
            #[cfg(feature = "simulation")]
            sim,
            |completion| WorkerRequest::Write {
                writes,
                completion,
                #[cfg(feature = "simulation")]
                submission_seq: 0,
            },
        )?))
    }
}

impl Future for FileWriteTask {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().0.poll(cx, "FileWriteTask")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc as StdArc;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::task::Wake;

    use super::*;
    use crate::io::test_schedule::TestSchedule;

    struct PanickingWaker {
        called: AtomicBool,
    }

    impl Wake for PanickingWaker {
        fn wake(self: StdArc<Self>) {
            self.called.store(true, Ordering::Release);
            panic!("foreign waker panicked");
        }
    }

    #[test]
    fn panicking_waker_does_not_unwind_or_poison_completion() {
        TestSchedule::once(|| {
            let completion = TaskCompletion::<usize>::new();
            let flag = StdArc::new(PanickingWaker {
                called: AtomicBool::new(false),
            });
            let waker = Waker::from(StdArc::clone(&flag));

            assert!(matches!(
                completion.poll_result(&mut Context::from_waker(&waker)),
                Poll::Pending
            ));

            assert!(!completion.is_ready());
            completion.complete(Ok(42));
            assert!(completion.is_ready());
            assert!(flag.called.load(Ordering::Acquire));

            let poll = completion.poll_result(&mut Context::from_waker(Waker::noop()));
            assert!(matches!(poll, Poll::Ready(Ok(42))));
            assert!(!completion.is_ready());
        });
    }

    #[test]
    fn dropping_pending_worker_task_cancels_waker_and_leaves_ready_intact() {
        use std::sync::atomic::AtomicUsize;

        struct TrackingWaker {
            wakes: StdArc<AtomicUsize>,
            drops: StdArc<AtomicUsize>,
            drop_thread: StdArc<StdMutex<Option<std::thread::ThreadId>>>,
        }

        impl Wake for TrackingWaker {
            fn wake(self: StdArc<Self>) {
                self.wakes.fetch_add(1, Ordering::AcqRel);
            }
        }

        impl Drop for TrackingWaker {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::AcqRel);
                *self.drop_thread.lock().unwrap() = Some(std::thread::current().id());
            }
        }

        TestSchedule::once(|| {
            // 1. Cancelling a pending task extracts and drops its waker on the caller thread so
            //    a subsequent completion never invokes the cancelled waker.
            let completion = Arc::new(TaskCompletion::new());
            let mut task = WorkerTask {
                completion: Some(Arc::clone(&completion)),
                #[cfg(feature = "simulation")]
                sim: None,
            };
            let wakes = StdArc::new(AtomicUsize::new(0));
            let drops = StdArc::new(AtomicUsize::new(0));
            let drop_thread = StdArc::new(StdMutex::new(None));
            let tracker = StdArc::new(TrackingWaker {
                wakes: StdArc::clone(&wakes),
                drops: StdArc::clone(&drops),
                drop_thread: StdArc::clone(&drop_thread),
            });
            let waker = Waker::from(tracker);
            assert!(
                task.poll(&mut Context::from_waker(&waker), "test")
                    .is_pending()
            );
            drop(waker);
            assert_eq!(drops.load(Ordering::Acquire), 0);

            drop(task);
            assert_eq!(
                drops.load(Ordering::Acquire),
                1,
                "cancelled task must drop its waker immediately on the caller thread"
            );
            assert_eq!(
                *drop_thread.lock().unwrap(),
                Some(std::thread::current().id())
            );

            assert!(completion.is_cancelled());
            let result = StdArc::new(7);
            assert!(
                completion
                    .complete_taking_waker(Ok(StdArc::clone(&result)))
                    .is_none()
            );
            assert_eq!(StdArc::strong_count(&result), 1);
            assert!(!completion.is_ready());
            assert_eq!(
                wakes.load(Ordering::Acquire),
                0,
                "completing a cancelled task must not invoke its waker"
            );
            assert!(matches!(
                completion.poll_result(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Err(Error::Io(err))) if err.kind() == std::io::ErrorKind::Interrupted
            ));

            // 2. Cancelling an already-ready task leaves Ready(_) intact without overwriting it.
            let ready_completion = Arc::new(TaskCompletion::ready(Ok(99_usize)));
            let ready_task = WorkerTask {
                completion: Some(Arc::clone(&ready_completion)),
                #[cfg(feature = "simulation")]
                sim: None,
            };
            drop(ready_task);
            assert!(matches!(
                ready_completion.poll_result(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Ok(99))
            ));
        });
    }
}

#[cfg(test)]
#[cfg(all(loom, not(feature = "shuttle")))]
mod loom_tests {
    use std::io::ErrorKind;
    use std::sync::Arc as StdArc;

    use loom::thread;

    use super::*;
    use crate::io::waker_relay::loom_tests::CountingWaker;

    #[test]
    fn loom_poll_waker_replacement_races_complete_without_lost_wakeup() {
        loom::model(|| {
            let completion = Arc::new(TaskCompletion::<usize>::new());
            let (tracker_1, waker_1) = CountingWaker::new();
            let (tracker_2, waker_2) = CountingWaker::new();

            let poller_completion = Arc::clone(&completion);
            let poller = thread::spawn(move || {
                match poller_completion.poll_result(&mut Context::from_waker(&waker_1)) {
                    Poll::Ready(res) => Some(res.expect("expected Ok result")),
                    Poll::Pending => {
                        match poller_completion.poll_result(&mut Context::from_waker(&waker_2)) {
                            Poll::Ready(res) => Some(res.expect("expected Ok result")),
                            Poll::Pending => None,
                        }
                    }
                }
            });

            let completer_completion = Arc::clone(&completion);
            let completer = thread::spawn(move || {
                PendingCompletion::new(completer_completion, None).complete(Ok(42));
            });

            let observed = poller.join().unwrap();
            completer.join().unwrap();

            let wakes_1 = tracker_1.wakes();
            let wakes_2 = tracker_2.wakes();
            assert!(wakes_1 + wakes_2 <= 1, "at most one waker may fire");

            match observed {
                Some(value) => assert_eq!(value, 42),
                None => {
                    assert_eq!(wakes_1, 0, "replaced waker must not fire after second poll");
                    assert_eq!(
                        wakes_2, 1,
                        "final Pending poll must receive wakeup from racing complete()"
                    );
                    let final_poll =
                        completion.poll_result(&mut Context::from_waker(Waker::noop()));
                    assert!(matches!(final_poll, Poll::Ready(Ok(42))));
                }
            }

            assert_eq!(StdArc::strong_count(&tracker_1), 1);
            assert_eq!(StdArc::strong_count(&tracker_2), 1);
        });
    }

    #[test]
    fn loom_poll_and_cancel_race_complete_with_relay() {
        poll_and_cancel_race(false);
        poll_and_cancel_race(true);
    }

    fn poll_and_cancel_race(discard_result: bool) {
        loom::model(move || {
            let relay = Arc::new(WakerRelay::inline());
            let completion = Arc::new(TaskCompletion::<usize>::new());
            let (tracker, waker) = CountingWaker::new();

            let caller_completion = Arc::clone(&completion);
            let caller = thread::spawn(move || {
                match caller_completion.poll_result(&mut Context::from_waker(&waker)) {
                    Poll::Ready(res) => Some(res.expect("expected Ok result")),
                    Poll::Pending => {
                        caller_completion.cancel_pending(discard_result);
                        None
                    }
                }
            });

            let worker_completion = Arc::clone(&completion);
            let worker = thread::spawn(move || {
                if let Some(waker) = worker_completion.complete_taking_waker(Ok(77)) {
                    relay.wake(waker);
                }
            });

            let observed = caller.join().unwrap();
            worker.join().unwrap();

            match observed {
                Some(value) => {
                    assert_eq!(value, 77);
                    assert_eq!(tracker.wakes(), 0);
                }
                None if completion.is_cancelled() => {
                    assert!(discard_result);
                    assert_eq!(tracker.wakes(), 0);
                    assert!(!completion.is_ready());
                }
                None => {
                    assert!(tracker.wakes() <= 1);
                    if discard_result {
                        assert_eq!(tracker.wakes(), 1);
                    }
                    let final_poll =
                        completion.poll_result(&mut Context::from_waker(Waker::noop()));
                    assert!(matches!(final_poll, Poll::Ready(Ok(77))));
                }
            }
            assert_eq!(StdArc::strong_count(&tracker), 1);
        });
    }

    #[test]
    fn loom_pending_completion_drop_delivers_disconnect_without_lost_wakeup() {
        loom::model(|| {
            let completion = Arc::new(TaskCompletion::<usize>::new());
            let (tracker, waker) = CountingWaker::new();

            let caller_completion = Arc::clone(&completion);
            let caller = thread::spawn(move || {
                caller_completion.poll_result(&mut Context::from_waker(&waker))
            });

            let pending = PendingCompletion::new(
                Arc::clone(&completion),
                Some(Arc::new(WakerRelay::inline())),
            );
            let worker = thread::spawn(move || {
                drop(pending);
            });

            let first_poll = caller.join().unwrap();
            worker.join().unwrap();

            let result = match first_poll {
                Poll::Ready(res) => {
                    assert_eq!(tracker.wakes(), 0);
                    res
                }
                Poll::Pending => {
                    assert_eq!(
                        tracker.wakes(),
                        1,
                        "PendingCompletion::drop must wake registered waiter"
                    );
                    match completion.poll_result(&mut Context::from_waker(Waker::noop())) {
                        Poll::Ready(res) => res,
                        Poll::Pending => panic!("completion remained Pending after drop"),
                    }
                }
            };
            assert!(matches!(
                &result,
                Err(Error::Io(err)) if err.kind() == ErrorKind::BrokenPipe
            ));
            assert_eq!(StdArc::strong_count(&tracker), 1);
        });
    }
}
