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
            // A panicking foreign `Waker` (or panic-payload destructor) must not unwind the
            // dedicated I/O worker while other kernel operations are still in flight.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()));
            }))
            .map_err(std::mem::forget);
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
    #[cfg(feature = "simulation")]
    fn op_count(&self) -> usize {
        match self {
            Self::Read { .. } => 1,
            Self::Write { writes, .. } => writes.len(),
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
        #[cfg(feature = "simulation")] sim: Option<&crate::sim::SimWorkerNotify>,
    ) -> Result<()> {
        #[cfg(feature = "simulation")]
        let op_count = self.op_count();
        #[cfg(feature = "simulation")]
        if let Some(sim) = sim {
            self.set_submission_seq(sim.reserve_submission_seqs(op_count));
        }
        #[cfg(not(feature = "simulation"))]
        let _ = &mut self;
        tx.send(self).map_err(|_| worker_disconnected_error())?;
        #[cfg(feature = "simulation")]
        if let Some(sim) = sim {
            sim.on_send(op_count);
        }
        Ok(())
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
    #[cfg(test)]
    pub(crate) fn new(
        tx: mpsc::Sender<WorkerRequest>,
        buf: AlignedBuf,
        at: FilePosition,
    ) -> Result<Self> {
        Self::submit(
            &tx,
            #[cfg(feature = "simulation")]
            None,
            buf,
            at,
        )
    }

    pub(crate) fn submit(
        tx: &mpsc::Sender<WorkerRequest>,
        #[cfg(feature = "simulation")] sim: Option<crate::sim::SimWorkerNotify>,
        buf: AlignedBuf,
        at: FilePosition,
    ) -> Result<Self> {
        let completion = Arc::new(TaskCompletion::new());
        let request = WorkerRequest::Read {
            buf,
            at,
            completion: PendingCompletion::new(Arc::clone(&completion)),
            #[cfg(feature = "simulation")]
            submission_seq: 0,
        };
        request.send(
            tx,
            #[cfg(feature = "simulation")]
            sim.as_ref(),
        )?;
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
    pub(crate) fn submit(
        tx: &mpsc::Sender<WorkerRequest>,
        #[cfg(feature = "simulation")] sim: Option<crate::sim::SimWorkerNotify>,
        writes: Vec<PageWrite>,
    ) -> Result<Self> {
        let completion = Arc::new(TaskCompletion::new());
        let request = WorkerRequest::Write {
            writes,
            completion: PendingCompletion::new(Arc::clone(&completion)),
            #[cfg(feature = "simulation")]
            submission_seq: 0,
        };
        request.send(
            tx,
            #[cfg(feature = "simulation")]
            sim.as_ref(),
        )?;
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
}
