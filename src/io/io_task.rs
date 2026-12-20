use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::io::sync::cooperative_yield;
use crate::io::sync::mpsc;
use crate::io::sync::{Arc, Mutex};

pub(crate) type PendingReadCompletion = PendingCompletion<(AlignedBuf, usize)>;
pub(crate) type PendingWriteCompletion = PendingCompletion<()>;

/// Ensures every request accepted onto the worker channel completes even if the worker unwinds or
/// drops its receiver concurrently with `Sender::send`.
pub(crate) struct PendingCompletion<T>(Option<Arc<TaskCompletion<T>>>);

impl<T> PendingCompletion<T> {
    fn new(completion: Arc<TaskCompletion<T>>) -> Self {
        Self(Some(completion))
    }

    pub(super) fn complete(mut self, result: Result<T>) {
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
    pub(super) fn op_count(&self) -> usize {
        match self {
            Self::Read { .. } => 1,
            Self::Write { writes, .. } => writes.len(),
        }
    }

    pub(super) fn fail(self, err: Error) {
        match self {
            Self::Read {
                buf, completion, ..
            } => {
                drop(buf);
                completion.complete(Err(err));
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

struct WorkerTask<T> {
    completion: Option<Arc<TaskCompletion<T>>>,
    #[cfg(feature = "simulation")]
    sim: Option<crate::sim::SimWorkerNotify>,
}

impl<T> WorkerTask<T> {
    fn submit(
        tx: &mpsc::Sender<WorkerRequest>,
        #[cfg(feature = "simulation")] sim: Option<crate::sim::SimWorkerNotify>,
        make_request: impl FnOnce(PendingCompletion<T>) -> WorkerRequest,
    ) -> Result<Self> {
        let completion = Arc::new(TaskCompletion::new());
        make_request(PendingCompletion::new(Arc::clone(&completion))).send(
            tx,
            #[cfg(feature = "simulation")]
            sim.as_ref(),
        )?;
        Ok(Self {
            completion: Some(completion),
            #[cfg(feature = "simulation")]
            sim,
        })
    }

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

pub struct FileReadTask(WorkerTask<(AlignedBuf, usize)>);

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
        Ok(Self(WorkerTask::submit(
            tx,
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

pub struct FileWriteTask(WorkerTask<()>);

impl FileWriteTask {
    /// Sends now, not on first poll, so the channel's order is the callers', not the poll order.
    pub(crate) fn submit(
        tx: &mpsc::Sender<WorkerRequest>,
        #[cfg(feature = "simulation")] sim: Option<crate::sim::SimWorkerNotify>,
        writes: Vec<PageWrite>,
    ) -> Result<Self> {
        Ok(Self(WorkerTask::submit(
            tx,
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
