use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::io::sync::mpsc;
use crate::io::sync::{Arc, Mutex, catch_foreign_unwind, cooperative_yield};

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
    Pending(Option<Waker>),
    Ready(Result<T>),
    Consumed,
}

impl<T> TaskCompletion<T> {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(TaskCompletionState::Pending(None)),
        }
    }

    pub(crate) fn ready(result: Result<T>) -> Self {
        Self {
            inner: Mutex::new(TaskCompletionState::Ready(result)),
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
            TaskCompletionState::Pending(waker) => waker,
            TaskCompletionState::Ready(_) => panic!("task completion completed twice"),
            TaskCompletionState::Consumed => {
                panic!("task completion completed after result was consumed")
            }
        };
        if let Some(waker) = waker {
            // A panicking foreign `Waker` (or panic-payload destructor) must not unwind the
            // dedicated I/O worker while other kernel operations are still in flight.
            catch_foreign_unwind(|| waker.wake());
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

    pub(crate) fn cancel(&self) {
        let waker = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &mut *inner {
                TaskCompletionState::Pending(waker) => waker.take(),
                TaskCompletionState::Ready(_) | TaskCompletionState::Consumed => None,
            }
        };
        drop(waker);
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
                TaskCompletionState::Pending(waker) => (Poll::Pending, waker.replace(new_waker)),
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
    fn ready(result: Result<T>) -> Self {
        Self {
            completion: Some(Arc::new(TaskCompletion::ready(result))),
            #[cfg(feature = "simulation")]
            sim: None,
        }
    }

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

impl<T> Drop for WorkerTask<T> {
    fn drop(&mut self) {
        if let Some(completion) = self.completion.take() {
            completion.cancel();
        }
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
    pub(crate) fn ready(result: Result<()>) -> Self {
        Self(WorkerTask::ready(result))
    }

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

    #[test]
    fn dropping_pending_worker_task_cancels_waker_and_leaves_ready_intact() {
        use std::sync::atomic::AtomicUsize;

        struct TrackingWaker {
            wakes: StdArc<AtomicUsize>,
            drops: StdArc<AtomicUsize>,
            drop_thread: StdArc<std::sync::Mutex<Option<std::thread::ThreadId>>>,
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

        crate::io::test_schedule::TestSchedule::once(|| {
            // 1. Cancelling a pending task extracts and drops its waker on the caller thread so
            //    a subsequent completion never invokes the cancelled waker.
            let completion = Arc::new(TaskCompletion::<usize>::new());
            let mut task = WorkerTask {
                completion: Some(Arc::clone(&completion)),
                #[cfg(feature = "simulation")]
                sim: None,
            };
            let wakes = StdArc::new(AtomicUsize::new(0));
            let drops = StdArc::new(AtomicUsize::new(0));
            let drop_thread = StdArc::new(std::sync::Mutex::new(None));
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

            completion.complete(Ok(7));
            assert_eq!(
                wakes.load(Ordering::Acquire),
                0,
                "completing a cancelled task must not invoke its waker"
            );
            assert!(matches!(
                completion.poll_result(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Ok(7))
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
