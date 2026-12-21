use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};

use super::*;
use crate::PAGE_SIZE_NZ_U32;
use crate::io::io_task::FileReadTask;

struct DropTracker {
    _buf: std::sync::Mutex<AlignedBuf>,
    dropped: StdArc<AtomicBool>,
}

impl DropTracker {
    fn tracked_buf(dropped: StdArc<AtomicBool>) -> AlignedBuf {
        let mut backing = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let ptr = std::ptr::NonNull::new(backing.as_mut_ptr()).unwrap();
        let keeper = StdArc::new(Self {
            _buf: std::sync::Mutex::new(backing),
            dropped,
        });
        // SAFETY: `ptr` points to `PAGE_SIZE_NZ_U32` page-aligned bytes owned by `keeper` for its
        // lifetime.
        unsafe { AlignedBuf::lent(ptr, PAGE_SIZE_NZ_U32, keeper) }
    }
}

impl Drop for DropTracker {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

struct PanicOnSecondSubmitDriver {
    queued: Vec<(u64, u32)>,
    taken: Vec<(u64, u32)>,
    completed: VecDeque<CompletionEvent>,
    submits: usize,
    taken_buf_dropped: StdArc<AtomicBool>,
    drained_while_buffer_alive: StdArc<AtomicBool>,
}

impl IoDriver for PanicOnSecondSubmitDriver {
    fn available_submission_slots(&mut self) -> usize {
        // Submit one entry per batch so the first enters `taken` before the second panics.
        usize::from(self.queued.is_empty())
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        let SubmissionEntry::Read {
            buf_len, user_data, ..
        } = entry
        else {
            panic!("the test only reads");
        };
        self.queued.push((user_data, buf_len));
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        self.submits += 1;
        if self.submits == 1 {
            self.taken.append(&mut self.queued);
            return Ok(());
        }
        panic!("unexpected driver panic during submit");
    }

    fn unsubmitted(&mut self) -> usize {
        self.queued.len()
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        self.completed.pop_front()
    }

    fn wait_for_progress(&mut self, _request_rx: &mpsc::Receiver<WorkerRequest>) {
        // During unwind (`BackendLoop::drop`), kernel-taken buffers must still be alive until
        // their completions are reaped.
        if self.submits >= 2 && !self.taken.is_empty() {
            assert!(
                !self.taken_buf_dropped.load(Ordering::Acquire),
                "kernel-taken DMA buffer was dropped before completion"
            );
            self.drained_while_buffer_alive
                .store(true, Ordering::Release);
            for (user_data, buf_len) in self.taken.drain(..) {
                self.completed.push_back(CompletionEvent {
                    user_data,
                    result: i32::try_from(buf_len).unwrap(),
                });
            }
        }
    }
}

#[test]
fn drop_drains_kernel_taken_operations_before_dropping_buffers() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let (tx, rx) = mpsc::channel();
        let taken_dropped = StdArc::new(AtomicBool::new(false));
        let untaken_dropped = StdArc::new(AtomicBool::new(false));
        let pending_dropped = StdArc::new(AtomicBool::new(false));
        let queued_dropped = StdArc::new(AtomicBool::new(false));
        let drained_while_buffer_alive = StdArc::new(AtomicBool::new(false));

        let mut taken = FileReadTask::new(
            tx.clone(),
            DropTracker::tracked_buf(StdArc::clone(&taken_dropped)),
            FilePosition::new(0, 0),
        )
        .unwrap();
        let mut untaken = FileReadTask::new(
            tx.clone(),
            DropTracker::tracked_buf(StdArc::clone(&untaken_dropped)),
            FilePosition::new(0, 4096),
        )
        .unwrap();
        let mut pending = FileReadTask::new(
            tx.clone(),
            DropTracker::tracked_buf(StdArc::clone(&pending_dropped)),
            FilePosition::new(0, 8192),
        )
        .unwrap();
        let mut queued = FileReadTask::new(
            tx.clone(),
            DropTracker::tracked_buf(StdArc::clone(&queued_dropped)),
            FilePosition::new(0, 12288),
        )
        .unwrap();
        drop(tx);

        let driver = PanicOnSecondSubmitDriver {
            queued: Vec::new(),
            taken: Vec::new(),
            completed: VecDeque::new(),
            submits: 0,
            taken_buf_dropped: StdArc::clone(&taken_dropped),
            drained_while_buffer_alive: StdArc::clone(&drained_while_buffer_alive),
        };
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            BackendLoop::new(8, rx, driver).run();
        }));
        assert!(unwind.is_err(), "submit panic should propagate after drain");
        assert!(
            drained_while_buffer_alive.load(Ordering::Acquire),
            "Drop must drain kernel-taken ops while their buffers are still live"
        );
        assert!(
            !taken_dropped.load(Ordering::Acquire),
            "taken buffer was returned to its completion, never dropped mid-DMA"
        );
        assert!(
            untaken_dropped.load(Ordering::Acquire),
            "untaken buffer is safely dropped once BackendLoop drops"
        );
        assert!(
            pending_dropped.load(Ordering::Acquire),
            "pending buffer is safely dropped once BackendLoop drops"
        );
        assert!(
            queued_dropped.load(Ordering::Acquire),
            "queued buffer is safely dropped once BackendLoop drops"
        );

        let Poll::Ready(Ok((buf, n))) =
            Pin::new(&mut taken).poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("kernel-taken read should have completed during BackendLoop::drop");
        };
        assert_eq!(n, buf.len());
        drop(buf);
        assert!(taken_dropped.load(Ordering::Acquire));

        assert!(matches!(
            Pin::new(&mut untaken).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(_))
        ));
        assert!(matches!(
            Pin::new(&mut pending).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(_))
        ));
        assert!(matches!(
            Pin::new(&mut queued).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(_))
        ));
    });
}

#[test]
fn concurrent_send_during_backend_drop_never_leaves_pending_future() {
    struct EnqueueDuringTeardownDriver {
        queued: Vec<(u64, u32)>,
        taken: Vec<(u64, u32)>,
        completed: VecDeque<CompletionEvent>,
        late_tx: Option<mpsc::Sender<WorkerRequest>>,
        late_task: StdArc<std::sync::Mutex<Option<FileReadTask>>>,
        submits: usize,
    }

    impl IoDriver for EnqueueDuringTeardownDriver {
        fn available_submission_slots(&mut self) -> usize {
            usize::from(self.queued.is_empty())
        }

        fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
            if let SubmissionEntry::Read {
                buf_len, user_data, ..
            } = entry
            {
                self.queued.push((user_data, buf_len));
            }
            Ok(())
        }

        fn submit(&mut self) -> Result<()> {
            self.submits += 1;
            if self.submits == 2 {
                panic!("driver panicked during second submit");
            }
            self.taken.append(&mut self.queued);
            Ok(())
        }

        fn unsubmitted(&mut self) -> usize {
            self.queued.len()
        }

        fn pop_completion(&mut self) -> Option<CompletionEvent> {
            self.completed.pop_front()
        }

        fn wait_for_progress(&mut self, _request_rx: &mpsc::Receiver<WorkerRequest>) {
            if self.submits < 2 {
                return;
            }
            // Simulate a concurrent caller enqueuing onto `tx` while `BackendLoop::drop`
            // is running `drain_submitted()`, right before `receiver` drops.
            if let Some(tx) = self.late_tx.take() {
                let late_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
                let task = FileReadTask::new(tx, late_buf, FilePosition::new(0, 8192)).unwrap();
                *self.late_task.lock().unwrap() = Some(task);
            }
            for (user_data, len) in self.taken.drain(..) {
                self.completed.push_back(CompletionEvent {
                    user_data,
                    result: i32::try_from(len).unwrap(),
                });
            }
        }
    }

    crate::io::test_schedule::TestSchedule::once(|| {
        let (tx, rx) = mpsc::channel();
        let mut first = FileReadTask::new(
            tx.clone(),
            AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
            FilePosition::new(0, 0),
        )
        .unwrap();
        let mut second = FileReadTask::new(
            tx.clone(),
            AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
            FilePosition::new(0, 4096),
        )
        .unwrap();

        let late_task = StdArc::new(std::sync::Mutex::new(None));
        let driver = EnqueueDuringTeardownDriver {
            queued: Vec::new(),
            taken: Vec::new(),
            completed: VecDeque::new(),
            late_tx: Some(tx.clone()),
            late_task: StdArc::clone(&late_task),
            submits: 0,
        };

        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            BackendLoop::new(4, rx, driver).run();
        }));
        assert!(unwind.is_err());

        // Keep `tx` alive across all assertions, just as a live `IoWorker` retains its sender.
        assert!(matches!(
            Pin::new(&mut first).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(_))
        ));
        assert!(matches!(
            Pin::new(&mut second).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(_))
        ));
        let mut late = late_task
            .lock()
            .unwrap()
            .take()
            .expect("late task enqueued during teardown");
        assert!(
            matches!(
                Pin::new(&mut late).poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Err(_))
            ),
            "request enqueued during BackendLoop::drop must resolve even while a sender lives"
        );
        drop(tx);
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn failed_submit_snapshots_channel_before_retrying_waker_runs() {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake;

    struct FailingDriver(bool);

    impl IoDriver for FailingDriver {
        fn available_submission_slots(&mut self) -> usize {
            usize::from(!self.0)
        }

        fn push(&mut self, _: SubmissionEntry) -> Result<()> {
            self.0 = true;
            Ok(())
        }

        fn submit(&mut self) -> Result<()> {
            Err(Error::Io(std::io::Error::other("broken")))
        }

        fn unsubmitted(&mut self) -> usize {
            1
        }

        fn pop_completion(&mut self) -> Option<CompletionEvent> {
            None
        }

        fn wait_for_progress(&mut self, _: &mpsc::Receiver<WorkerRequest>) {
            unreachable!()
        }
    }

    struct RetryingWaker {
        tx: mpsc::Sender<WorkerRequest>,
        wakes: AtomicUsize,
        latest: Mutex<Option<FileReadTask>>,
    }

    impl RetryingWaker {
        fn send(&self) -> Result<FileReadTask> {
            FileReadTask::new(
                self.tx.clone(),
                AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
                FilePosition::new(0, 0),
            )
        }

        fn arm(self: &StdArc<Self>) {
            self.latest.lock().unwrap().take();
            if let Ok(mut task) = self.send() {
                assert!(
                    Pin::new(&mut task)
                        .poll(&mut Context::from_waker(&Waker::from(StdArc::clone(self))))
                        .is_pending()
                );
                *self.latest.lock().unwrap() = Some(task);
            }
        }
    }

    impl Wake for RetryingWaker {
        fn wake(self: StdArc<Self>) {
            if self.wakes.fetch_add(1, Ordering::SeqCst) < 31 {
                self.arm();
            }
        }
    }

    let (tx, rx) = mpsc::channel();
    let retry = StdArc::new(RetryingWaker {
        tx,
        wakes: AtomicUsize::new(0),
        latest: Mutex::new(None),
    });
    let retry_waker = Waker::from(StdArc::clone(&retry));
    let mut inflight = retry.send().unwrap();
    assert!(
        Pin::new(&mut inflight)
            .poll(&mut Context::from_waker(&retry_waker))
            .is_pending()
    );
    let _pending = retry.send().unwrap();
    let _queued = retry.send().unwrap();
    BackendLoop::new(1, rx, FailingDriver(false)).run();
    let wakes = retry.wakes.load(Ordering::SeqCst);
    assert!(
        wakes <= 2,
        "expected queued snapshot to bound retry wakes, got {wakes}"
    );
}

#[test]
fn panicking_waker_preserves_tracked_buffer_lifetimes_until_caller_drops() {
    use std::task::Wake;

    struct TestWaker {
        woke: AtomicBool,
        panic_on_wake: bool,
    }

    impl Wake for TestWaker {
        fn wake(self: StdArc<Self>) {
            self.woke.store(true, Ordering::Release);
            if self.panic_on_wake {
                panic!("foreign waker panicked");
            }
        }
    }

    struct CompletingReadDriver {
        taken: VecDeque<(u64, u32)>,
        completed: VecDeque<CompletionEvent>,
    }

    impl IoDriver for CompletingReadDriver {
        fn available_submission_slots(&mut self) -> usize {
            8
        }

        fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
            let SubmissionEntry::Read {
                buf_len, user_data, ..
            } = entry
            else {
                panic!("the test only reads");
            };
            self.taken.push_back((user_data, buf_len));
            Ok(())
        }

        fn submit(&mut self) -> Result<()> {
            Ok(())
        }

        fn unsubmitted(&mut self) -> usize {
            0
        }

        fn pop_completion(&mut self) -> Option<CompletionEvent> {
            self.completed.pop_front()
        }

        fn wait_for_progress(&mut self, _request_rx: &mpsc::Receiver<WorkerRequest>) {
            if let Some((user_data, buf_len)) = self.taken.pop_front() {
                self.completed.push_back(CompletionEvent {
                    user_data,
                    result: i32::try_from(buf_len).unwrap(),
                });
            }
        }
    }

    crate::io::test_schedule::TestSchedule::once(|| {
        let (tx, rx) = mpsc::channel();
        let first_dropped = StdArc::new(AtomicBool::new(false));
        let second_dropped = StdArc::new(AtomicBool::new(false));

        let mut first = FileReadTask::new(
            tx.clone(),
            DropTracker::tracked_buf(StdArc::clone(&first_dropped)),
            FilePosition::new(0, 0),
        )
        .unwrap();
        let mut second = FileReadTask::new(
            tx.clone(),
            DropTracker::tracked_buf(StdArc::clone(&second_dropped)),
            FilePosition::new(0, 4096),
        )
        .unwrap();
        drop(tx);

        let panic_waker = StdArc::new(TestWaker {
            woke: AtomicBool::new(false),
            panic_on_wake: true,
        });
        let ok_waker = StdArc::new(TestWaker {
            woke: AtomicBool::new(false),
            panic_on_wake: false,
        });
        assert!(
            Pin::new(&mut first)
                .poll(&mut Context::from_waker(&Waker::from(StdArc::clone(
                    &panic_waker
                ))))
                .is_pending()
        );
        assert!(
            Pin::new(&mut second)
                .poll(&mut Context::from_waker(&Waker::from(StdArc::clone(
                    &ok_waker
                ))))
                .is_pending()
        );

        let driver = CompletingReadDriver {
            taken: VecDeque::new(),
            completed: VecDeque::new(),
        };
        BackendLoop::new(8, rx, driver).run();

        assert!(panic_waker.woke.load(Ordering::Acquire));
        assert!(ok_waker.woke.load(Ordering::Acquire));
        assert!(
            !first_dropped.load(Ordering::Acquire),
            "first buffer stays owned by its completion"
        );
        assert!(
            !second_dropped.load(Ordering::Acquire),
            "second buffer stays owned by its completion"
        );

        let Poll::Ready(Ok((buf1, n1))) =
            Pin::new(&mut first).poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("first read should complete cleanly");
        };
        let Poll::Ready(Ok((buf2, n2))) =
            Pin::new(&mut second).poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("second read should complete cleanly");
        };
        assert_eq!(n1, buf1.len());
        assert_eq!(n2, buf2.len());
        drop(buf1);
        drop(buf2);
        assert!(first_dropped.load(Ordering::Acquire));
        assert!(second_dropped.load(Ordering::Acquire));
    });
}
