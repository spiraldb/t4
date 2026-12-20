use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::io::sync::cooperative_yield;
use crate::io::sync::mpsc;
use crate::io::sync::{Arc, Mutex};

pub(crate) type ReadCompletion = Arc<TaskCompletion<(AlignedBuf, usize)>>;
pub(crate) type WriteCompletion = Arc<TaskCompletion<()>>;
pub(crate) type PendingReadCompletion = PendingCompletion<(AlignedBuf, usize)>;
pub(crate) type PendingWriteCompletion = PendingCompletion<()>;

/// Ensures every request accepted onto the worker channel completes even if the worker unwinds or
/// drops its receiver concurrently with `Sender::send`.
pub(crate) struct PendingCompletion<T>(Option<Arc<TaskCompletion<T>>>);

impl<T> PendingCompletion<T> {
    fn new(completion: Arc<TaskCompletion<T>>) -> Self {
        Self(Some(completion))
    }

    pub(crate) fn complete(mut self, result: Result<T>) {
        if let Some(completion) = self.0.take() {
            completion.complete(result);
        }
    }
}

impl<T> Drop for PendingCompletion<T> {
    fn drop(&mut self) {
        if let Some(completion) = self.0.take() {
            completion.complete(Err(worker_disconnected_error()));
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilePosition {
    file: u32,
    offset: u64,
}

impl FilePosition {
    pub fn new(file: u32, offset: u64) -> Self {
        Self { file, offset }
    }

    pub fn file(self) -> u32 {
        self.file
    }

    pub fn offset(self) -> u64 {
        self.offset
    }

    pub fn advanced(self, bytes: u64) -> Self {
        Self {
            file: self.file,
            offset: self.offset + bytes,
        }
    }
}

#[derive(Debug)]
pub struct PageWrite {
    pub buf: AlignedBuf,
    pub at: FilePosition,
}

pub(crate) struct TaskCompletion<T> {
    inner: Mutex<TaskCompletionState<T>>,
}

enum TaskCompletionState<T> {
    PendingUnpolled,
    Pending { waker: Waker },
    Ready(Result<T>),
    Consumed,
}

impl<T> TaskCompletion<T> {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(TaskCompletionState::PendingUnpolled),
        }
    }

    pub(crate) fn complete(&self, result: Result<T>) {
        let waker = match std::mem::replace(
            &mut *self
                .inner
                .lock()
                .expect("task completion mutex poisoned while completing"),
            TaskCompletionState::Ready(result),
        ) {
            TaskCompletionState::PendingUnpolled => None,
            TaskCompletionState::Pending { waker } => Some(waker),
            TaskCompletionState::Ready(_) => panic!("task completion completed twice"),
            TaskCompletionState::Consumed => {
                panic!("task completion completed after result was consumed")
            }
        };
        if let Some(waker) = waker {
            // A panicking foreign `Waker` must not unwind the dedicated I/O worker while other
            // kernel operations are still in flight.
            if let Err(payload) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()))
            {
                // Dropping a foreign panic payload can itself panic; catch that too and leak
                // any nested payload rather than unwinding the I/O worker.
                if let Err(nested) =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload)))
                {
                    std::mem::forget(nested);
                }
            }
        }
    }

    /// Never blocks: a completion held by its completer just then reads as not ready.
    #[cfg(unix)]
    pub(crate) fn is_ready(&self) -> bool {
        matches!(
            self.inner.try_lock().as_deref(),
            Ok(TaskCompletionState::Ready(_))
        )
    }

    pub(crate) fn poll_result(&self, cx: &mut Context<'_>) -> Poll<Result<T>> {
        // Clone before acquiring `self.inner` so custom `RawWaker` vtables cannot deadlock.
        let new_waker = cx.waker().clone();
        let (poll, dropped_waker) = {
            let mut inner = self
                .inner
                .lock()
                .expect("task completion mutex poisoned while polling");
            match &mut *inner {
                TaskCompletionState::PendingUnpolled => {
                    *inner = TaskCompletionState::Pending { waker: new_waker };
                    (Poll::Pending, None)
                }
                TaskCompletionState::Pending { waker } => {
                    let old_waker = std::mem::replace(waker, new_waker);
                    (Poll::Pending, Some(old_waker))
                }
                TaskCompletionState::Ready(_) => {
                    let TaskCompletionState::Ready(result) =
                        std::mem::replace(&mut *inner, TaskCompletionState::Consumed)
                    else {
                        unreachable!("state changed while polling completion");
                    };
                    (Poll::Ready(result), Some(new_waker))
                }
                TaskCompletionState::Consumed => {
                    drop(inner);
                    drop(new_waker);
                    panic!("task completion polled after result consumed");
                }
            }
        };
        drop(dropped_waker);
        if poll.is_pending() {
            cooperative_yield();
        }
        poll
    }
}

pub(crate) fn worker_disconnected_error() -> Error {
    Error::Io(std::io::Error::new(
        std::io::ErrorKind::BrokenPipe,
        "io worker thread is not running",
    ))
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
#[derive(Clone)]
pub(crate) struct WorkerSender {
    tx: mpsc::Sender<WorkerRequest>,
    #[cfg(feature = "simulation")]
    sim: Option<crate::sim::SimWorkerNotify>,
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
impl WorkerSender {
    fn send(&self, mut request: WorkerRequest) -> Result<()> {
        #[cfg(feature = "simulation")]
        let op_count = request.op_count();
        #[cfg(feature = "simulation")]
        if let Some(sim) = &self.sim {
            request.set_submission_seq(sim.reserve_submission_seqs(op_count));
        }
        #[cfg(not(feature = "simulation"))]
        let _ = &mut request;
        self.tx
            .send(request)
            .map_err(|_| worker_disconnected_error())?;
        #[cfg(feature = "simulation")]
        if let Some(sim) = &self.sim {
            sim.on_send(op_count);
        }
        Ok(())
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn attach_sim(&mut self, sim: crate::sim::SimWorkerNotify) {
        self.sim = Some(sim);
    }

    #[cfg(feature = "simulation")]
    fn sim_notify(&self) -> Option<crate::sim::SimWorkerNotify> {
        self.sim.clone()
    }
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
pub(crate) struct WorkerReceiver(mpsc::Receiver<WorkerRequest>);

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
impl std::ops::Deref for WorkerReceiver {
    type Target = mpsc::Receiver<WorkerRequest>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
pub(crate) fn worker_channel() -> (WorkerSender, WorkerReceiver) {
    let (tx, rx) = mpsc::channel();
    (
        WorkerSender {
            tx,
            #[cfg(feature = "simulation")]
            sim: None,
        },
        WorkerReceiver(rx),
    )
}

// `shuttle::sync::mpsc::Receiver::drop` marks the channel closed without dropping buffered items
// until the last `Sender` drops; coordinate `send` and `Drop` so simulated teardown drains queued
// requests immediately just as `crossbeam_channel` does in production.
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
#[derive(Clone)]
pub(crate) struct WorkerSender {
    tx: mpsc::Sender<WorkerRequest>,
    open: Arc<Mutex<bool>>,
    #[cfg(feature = "simulation")]
    sim: Option<crate::sim::SimWorkerNotify>,
}

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
impl WorkerSender {
    fn send(&self, mut request: WorkerRequest) -> Result<()> {
        let open = self.open.lock().expect("worker channel lock poisoned");
        if !*open {
            return Err(worker_disconnected_error());
        }
        #[cfg(feature = "simulation")]
        let op_count = request.op_count();
        #[cfg(feature = "simulation")]
        if let Some(sim) = &self.sim {
            request.set_submission_seq(sim.reserve_submission_seqs(op_count));
        }
        #[cfg(not(feature = "simulation"))]
        let _ = &mut request;
        self.tx
            .send(request)
            .map_err(|_| worker_disconnected_error())?;
        #[cfg(feature = "simulation")]
        if let Some(sim) = &self.sim {
            sim.on_send(op_count);
        }
        Ok(())
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn attach_sim(&mut self, sim: crate::sim::SimWorkerNotify) {
        self.sim = Some(sim);
    }

    #[cfg(feature = "simulation")]
    fn sim_notify(&self) -> Option<crate::sim::SimWorkerNotify> {
        self.sim.clone()
    }
}

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(crate) struct WorkerReceiver {
    rx: mpsc::Receiver<WorkerRequest>,
    open: Arc<Mutex<bool>>,
}

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
impl std::ops::Deref for WorkerReceiver {
    type Target = mpsc::Receiver<WorkerRequest>;

    fn deref(&self) -> &Self::Target {
        &self.rx
    }
}

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
impl Drop for WorkerReceiver {
    fn drop(&mut self) {
        *self.open.lock().expect("worker channel lock poisoned") = false;
        while self.rx.try_recv().is_ok() {}
    }
}

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(crate) fn worker_channel() -> (WorkerSender, WorkerReceiver) {
    let (tx, rx) = mpsc::channel();
    let open = Arc::new(Mutex::new(true));
    (
        WorkerSender {
            tx,
            open: Arc::clone(&open),
            #[cfg(feature = "simulation")]
            sim: None,
        },
        WorkerReceiver { rx, open },
    )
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

#[cfg(feature = "simulation")]
impl WorkerRequest {
    fn op_count(&self) -> usize {
        match self {
            Self::Read { .. } => 1,
            Self::Write { writes, .. } => writes.len(),
        }
    }

    fn set_submission_seq(&mut self, seq: u64) {
        match self {
            Self::Read { submission_seq, .. } | Self::Write { submission_seq, .. } => {
                *submission_seq = seq;
            }
        }
    }
}

enum FileReadTaskState {
    Waiting(ReadCompletion),
    Done,
}

pub struct FileReadTask {
    state: FileReadTaskState,
    #[cfg(feature = "simulation")]
    sim: Option<crate::sim::SimWorkerNotify>,
}

impl FileReadTask {
    /// Sends now, not on first poll, so the channel's order is the callers' order.
    pub(crate) fn new(tx: WorkerSender, buf: AlignedBuf, at: FilePosition) -> Result<Self> {
        #[cfg(feature = "simulation")]
        let sim = tx.sim_notify();
        let completion = Arc::new(TaskCompletion::new());
        let request = WorkerRequest::Read {
            buf,
            at,
            completion: PendingCompletion::new(Arc::clone(&completion)),
            #[cfg(feature = "simulation")]
            submission_seq: 0,
        };
        tx.send(request)?;
        Ok(Self {
            state: FileReadTaskState::Waiting(completion),
            #[cfg(feature = "simulation")]
            sim,
        })
    }
}

impl Future for FileReadTask {
    type Output = Result<(AlignedBuf, usize)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.state {
            FileReadTaskState::Waiting(completion) => {
                let poll = completion.poll_result(cx);
                #[cfg(feature = "simulation")]
                let poll = if poll.is_pending()
                    && let Some(sim) = &this.sim
                {
                    sim.auto_drain_io_if_enabled();
                    completion.poll_result(cx)
                } else {
                    poll
                };
                if poll.is_ready() {
                    this.state = FileReadTaskState::Done;
                }
                poll
            }
            FileReadTaskState::Done => panic!("FileReadTask polled after completion"),
        }
    }
}

enum FileWriteTaskState {
    Waiting(WriteCompletion),
    Done,
}

pub struct FileWriteTask {
    state: FileWriteTaskState,
    #[cfg(feature = "simulation")]
    sim: Option<crate::sim::SimWorkerNotify>,
}

impl FileWriteTask {
    /// Sends now, not on first poll, so the channel's order is the callers', not the poll order.
    pub(crate) fn new(tx: WorkerSender, writes: Vec<PageWrite>) -> Result<Self> {
        #[cfg(feature = "simulation")]
        let sim = tx.sim_notify();
        let completion = Arc::new(TaskCompletion::new());
        let request = WorkerRequest::Write {
            writes,
            completion: PendingCompletion::new(Arc::clone(&completion)),
            #[cfg(feature = "simulation")]
            submission_seq: 0,
        };
        tx.send(request)?;
        Ok(Self {
            state: FileWriteTaskState::Waiting(completion),
            #[cfg(feature = "simulation")]
            sim,
        })
    }
}

impl Future for FileWriteTask {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.state {
            FileWriteTaskState::Waiting(completion) => {
                let poll = completion.poll_result(cx);
                #[cfg(feature = "simulation")]
                let poll = if poll.is_pending()
                    && let Some(sim) = &this.sim
                {
                    sim.auto_drain_io_if_enabled();
                    completion.poll_result(cx)
                } else {
                    poll
                };
                if poll.is_ready() {
                    this.state = FileWriteTaskState::Done;
                }
                poll
            }
            FileWriteTaskState::Done => panic!("FileWriteTask polled after completion"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc as StdArc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::Wake;

    use super::*;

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
        crate::io::test_schedule::TestSchedule::once(|| {
            let completion = TaskCompletion::<usize>::new();
            let flag = StdArc::new(PanickingWaker {
                called: AtomicBool::new(false),
            });
            let waker = Waker::from(StdArc::clone(&flag));

            assert!(matches!(
                completion.poll_result(&mut Context::from_waker(&waker)),
                Poll::Pending
            ));

            completion.complete(Ok(42));
            assert!(flag.called.load(Ordering::Acquire));

            let poll = completion.poll_result(&mut Context::from_waker(Waker::noop()));
            assert!(matches!(poll, Poll::Ready(Ok(42))));
        });
    }

    struct PanickingPayload {
        dropped: StdArc<AtomicBool>,
    }

    impl Drop for PanickingPayload {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
            panic!("panic payload destructor panicked");
        }
    }

    struct PanickingPayloadWaker {
        called: AtomicBool,
        payload_dropped: StdArc<AtomicBool>,
    }

    impl Wake for PanickingPayloadWaker {
        fn wake(self: StdArc<Self>) {
            self.called.store(true, Ordering::Release);
            std::panic::panic_any(PanickingPayload {
                dropped: StdArc::clone(&self.payload_dropped),
            });
        }
    }

    #[test]
    fn panicking_waker_payload_drop_does_not_unwind_completion() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let completion = TaskCompletion::<usize>::new();
            let payload_dropped = StdArc::new(AtomicBool::new(false));
            let waker_state = StdArc::new(PanickingPayloadWaker {
                called: AtomicBool::new(false),
                payload_dropped: StdArc::clone(&payload_dropped),
            });
            let waker = Waker::from(StdArc::clone(&waker_state));

            assert!(matches!(
                completion.poll_result(&mut Context::from_waker(&waker)),
                Poll::Pending
            ));

            completion.complete(Ok(99));
            assert!(waker_state.called.load(Ordering::Acquire));
            assert!(payload_dropped.load(Ordering::Acquire));

            let poll = completion.poll_result(&mut Context::from_waker(Waker::noop()));
            assert!(matches!(poll, Poll::Ready(Ok(99))));
        });
    }

    struct ResubmittingWaker {
        tx: WorkerSender,
        resubmit_failed: AtomicBool,
    }

    impl Wake for ResubmittingWaker {
        fn wake(self: StdArc<Self>) {
            let buf = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
            let err = FileReadTask::new(self.tx.clone(), buf, FilePosition::new(0, 0)).is_err();
            self.resubmit_failed.store(err, Ordering::Release);
        }
    }

    #[test]
    fn dropping_worker_receiver_allows_waker_to_attempt_send_without_deadlock() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let (tx, rx) = worker_channel();
            let buf = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
            let mut queued = FileReadTask::new(tx.clone(), buf, FilePosition::new(0, 0)).unwrap();

            let waker_state = StdArc::new(ResubmittingWaker {
                tx: tx.clone(),
                resubmit_failed: AtomicBool::new(false),
            });
            let waker = Waker::from(StdArc::clone(&waker_state));
            assert!(
                Pin::new(&mut queued)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );

            drop(rx);
            assert!(waker_state.resubmit_failed.load(Ordering::Acquire));
            assert!(matches!(
                Pin::new(&mut queued).poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Err(_))
            ));
            drop(tx);
        });
    }
}
