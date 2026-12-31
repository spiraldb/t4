#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
#![expect(
    clippy::unwrap_in_result,
    reason = "An unexpected result fails the scenario."
)]
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc as StdArc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use super::*;
use crate::PAGE_SIZE_NZ_U32;
use crate::io::io_task::FileReadTask;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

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

struct PanicOnSecondSubmitDriver<F> {
    queued: Vec<(u64, u32)>,
    taken: Vec<(u64, u32)>,
    completed: VecDeque<CompletionEvent>,
    submits: usize,
    on_drain: Option<F>,
}

impl<F> PanicOnSecondSubmitDriver<F> {
    fn new(on_drain: F) -> Self {
        Self {
            queued: Vec::new(),
            taken: Vec::new(),
            completed: VecDeque::new(),
            submits: 0,
            on_drain: Some(on_drain),
        }
    }
}

impl FileReadTask {
    pub(super) fn zeroed_page(tx: &mpsc::Sender<WorkerRequest>, offset: u64) -> Self {
        Self::new(
            tx.clone(),
            AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
            FilePosition::new(0, offset),
        )
        .unwrap()
    }
}

impl<F: FnOnce()> IoDriver for PanicOnSecondSubmitDriver<F> {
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

    fn wait_for_progress(
        &mut self,
        _request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
    ) -> Result<()> {
        // During unwind (`BackendLoop::drop`), kernel-taken buffers must still be alive until
        // their completions are reaped.
        if self.submits >= 2 && !self.taken.is_empty() {
            self.on_drain.take().unwrap()();
            for (user_data, buf_len) in self.taken.drain(..) {
                self.completed.push_back(CompletionEvent {
                    user_data,
                    result: i32::try_from(buf_len).unwrap(),
                });
            }
        }
        Ok(())
    }
}

#[test]
fn drop_drains_kernel_taken_operations_before_dropping_buffers() {
    TestSchedule::once(|| {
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

        let driver = PanicOnSecondSubmitDriver::new(|| {
            assert!(
                !taken_dropped.load(Ordering::Acquire),
                "kernel-taken DMA buffer was dropped before completion"
            );
            drained_while_buffer_alive.store(true, Ordering::Release);
        });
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
    TestSchedule::once(|| {
        let (tx, rx) = mpsc::channel();
        let mut first = FileReadTask::zeroed_page(&tx, 0);
        let mut second = FileReadTask::zeroed_page(&tx, 4096);

        let mut late_task = None;
        let driver = PanicOnSecondSubmitDriver::new(|| {
            late_task = Some(FileReadTask::zeroed_page(&tx, 8192));
        });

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
        let mut late = late_task.expect("late task enqueued during teardown");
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

        fn wait_for_progress(&mut self, _: Option<&mpsc::Receiver<WorkerRequest>>) -> Result<()> {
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
            assert!(!self.panic_on_wake, "foreign waker panicked")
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

        fn wait_for_progress(
            &mut self,
            _request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
        ) -> Result<()> {
            if let Some((user_data, buf_len)) = self.taken.pop_front() {
                self.completed.push_back(CompletionEvent {
                    user_data,
                    result: i32::try_from(buf_len).unwrap(),
                });
            }
            Ok(())
        }
    }

    TestSchedule::once(|| {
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

struct GatedProgressDriver {
    queue_depth: usize,
    inflight: VecDeque<(u64, u32)>,
    completed: VecDeque<CompletionEvent>,
    retry_after_release: Option<StdArc<AtomicBool>>,
    wait_tx: mpsc::Sender<bool>,
    release_rx: mpsc::Receiver<()>,
}

impl GatedProgressDriver {
    fn new(queue_depth: usize) -> (Self, mpsc::Receiver<bool>, mpsc::Sender<()>) {
        let (wait_tx, wait_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        (
            Self {
                queue_depth,
                inflight: VecDeque::new(),
                completed: VecDeque::new(),
                retry_after_release: None,
                wait_tx,
                release_rx,
            },
            wait_rx,
            release_tx,
        )
    }

    fn complete_one(&mut self) {
        if let Some((user_data, buf_len)) = self.inflight.pop_front() {
            self.completed.push_back(CompletionEvent {
                user_data,
                result: i32::try_from(buf_len).unwrap(),
            });
        }
    }
}

impl IoDriver for GatedProgressDriver {
    fn available_submission_slots(&mut self) -> usize {
        self.queue_depth.saturating_sub(self.inflight.len())
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        let SubmissionEntry::Read {
            buf_len, user_data, ..
        } = entry
        else {
            panic!("the test only reads");
        };
        self.inflight.push_back((user_data, buf_len));
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        Ok(())
    }

    fn submit_or_wait(&mut self, _: &mpsc::Receiver<WorkerRequest>) -> Result<()> {
        if let Some(released) = self.retry_after_release.take() {
            assert!(
                released.load(Ordering::Acquire),
                "retry preceded the deferred error"
            );
        }
        self.submit()
    }

    fn unsubmitted(&mut self) -> usize {
        usize::from(self.retry_after_release.is_some())
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        self.completed.pop_front()
    }

    fn wait_for_progress(
        &mut self,
        request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
    ) -> Result<()> {
        let _ = self.wait_tx.send(request_rx.is_some());
        #[cfg(not(feature = "shuttle"))]
        if let Some(rx) = request_rx {
            let mut sel = crossbeam_channel::Select::new();
            sel.recv(rx);
            sel.recv(&self.release_rx);
            sel.ready();
            if self.release_rx.try_recv().is_ok() {
                self.complete_one();
            }
            return Ok(());
        }
        if self.release_rx.recv().is_ok() {
            self.complete_one();
        }
        Ok(())
    }
}

#[test]
fn submission_pressure_retries_only_after_the_deferred_error() {
    use crate::io::io_task::FileWriteTask;

    TestSchedule::once(|| {
        let (tx, rx) = mpsc::channel();
        let dropped = StdArc::new(AtomicBool::new(false));
        let writes = [0, 4096].map(|offset| PageWrite {
            buf: DropTracker::tracked_buf(StdArc::clone(&dropped)),
            at: FilePosition::new(0, offset),
        });
        let mut oversized = FileWriteTask::submit(
            &tx,
            #[cfg(feature = "simulation")]
            None,
            writes.into(),
        )
        .unwrap();
        let mut read = FileReadTask::zeroed_page(&tx, 0);
        let (mut driver, _wait, release) = GatedProgressDriver::new(1);
        driver.retry_after_release = Some(dropped);
        release.send(()).unwrap();
        let mut backend = BackendLoop::new(1, rx, driver);
        backend.submit_and_flush().unwrap();
        assert_eq!(backend.driver.unsubmitted(), 0);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut oversized).poll(&mut cx),
            Poll::Ready(Err(_))
        ));
        drop(backend);
        assert!(matches!(
            Pin::new(&mut read).poll(&mut cx),
            Poll::Ready(Ok(_))
        ));
    });
}

#[test]
fn backpressure_wait_for_progress_omits_request_rx() {
    TestSchedule::check(|| {
        let (tx, rx) = mpsc::channel();
        let mut first = FileReadTask::zeroed_page(&tx, 0);
        let mut second = FileReadTask::zeroed_page(&tx, 4096);
        let mut third = FileReadTask::zeroed_page(&tx, 8192);

        let (driver, wait_rx, release_tx) = GatedProgressDriver::new(1);
        let backend = thread::spawn(move || BackendLoop::new(1, rx, driver).run());

        // `first` is in flight, `second` is buffered in `pending_request`, `third` sits unread in
        // `rx` while `tx` stays alive. Waiting must omit `request_rx` and park instead of spinning.
        assert!(
            !wait_rx.recv().unwrap(),
            "wait_for_progress must receive None while pending_request is buffered and queue is full"
        );
        assert!(matches!(wait_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));

        release_tx.send(()).unwrap();
        assert!(
            !wait_rx.recv().unwrap(),
            "wait_for_progress must receive None while second is in flight and third is pending"
        );
        assert!(matches!(wait_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));

        release_tx.send(()).unwrap();
        assert!(
            !wait_rx.recv().unwrap(),
            "wait_for_progress must receive None while queue is full even with pending_request empty"
        );
        assert!(matches!(wait_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));

        release_tx.send(()).unwrap();
        drop(tx);
        assert!(
            wait_rx.recv().is_err(),
            "worker should exit without spinning after all in-flight ops complete"
        );
        backend.join().unwrap();

        for task in [&mut first, &mut second, &mut third] {
            assert!(matches!(
                Pin::new(task).poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Ok(_))
            ));
        }
    });
}

#[test]
fn disconnected_sender_omits_request_rx_with_a_free_slot() {
    TestSchedule::check(|| {
        let (tx, rx) = mpsc::channel();
        let mut inflight = FileReadTask::zeroed_page(&tx, 0);
        drop(tx);

        // `queue_depth = 2` leaves a free submission slot so only channel disconnect suppresses
        // `request_rx`.
        let (driver, wait_rx, release_tx) = GatedProgressDriver::new(2);
        let backend = thread::spawn(move || BackendLoop::new(2, rx, driver).run());

        assert!(
            !wait_rx.recv().unwrap(),
            "a disconnected receiver must not participate in the wait"
        );
        assert!(matches!(wait_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));

        release_tx.send(()).unwrap();
        assert!(
            wait_rx.recv().is_err(),
            "the worker must park until completion"
        );
        backend.join().unwrap();

        assert!(matches!(
            Pin::new(&mut inflight).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(_))
        ));
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn live_sender_drop_transitions_wait_for_progress_to_none() {
    let (tx, rx) = mpsc::channel();
    let mut inflight = FileReadTask::zeroed_page(&tx, 0);

    let (driver, wait_rx, release_tx) = GatedProgressDriver::new(2);
    let backend = thread::spawn(move || BackendLoop::new(2, rx, driver).run());

    // With a free slot and connected sender, wait_for_progress selects on request_rx too.
    assert!(
        wait_rx.recv().unwrap(),
        "wait_for_progress should receive Some(request_rx) when a slot is free and sender lives"
    );

    // Disconnect wakes the active Select once. The next wait uses only the completion channel.
    drop(tx);
    assert!(
        !wait_rx.recv().unwrap(),
        "after sender drops, wait_for_progress must switch to None instead of spinning on disconnect"
    );
    assert!(matches!(wait_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));

    release_tx.send(()).unwrap();
    assert!(
        wait_rx.recv().is_err(),
        "worker must exit cleanly after in-flight op completes"
    );
    backend.join().unwrap();

    assert!(matches!(
        Pin::new(&mut inflight).poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Ok(_))
    ));
}

#[test]
fn backend_loop_resumes_partial_reads_and_writes_and_handles_eof_and_write_zero() {
    use crate::io::io_task::FileWriteTask;
    use crate::io::io_task::PageWrite;

    struct PartialDriver {
        queue_depth: usize,
        direct_io: bool,
        storage: Vec<u8>,
        read_caps: VecDeque<usize>,
        write_caps: VecDeque<usize>,
        inflight: VecDeque<SubmissionEntry>,
        completed: VecDeque<CompletionEvent>,
    }

    impl IoDriver for PartialDriver {
        fn available_submission_slots(&mut self) -> usize {
            self.queue_depth.saturating_sub(self.inflight.len())
        }
        fn is_direct_io(&self, _file_index: u32) -> bool {
            self.direct_io
        }
        fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
            self.inflight.push_back(entry);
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
        fn wait_for_progress(&mut self, _: Option<&mpsc::Receiver<WorkerRequest>>) -> Result<()> {
            let Some(entry) = self.inflight.pop_front() else {
                return Ok(());
            };
            let (user_data, result) = match entry {
                SubmissionEntry::Read {
                    buf_ptr,
                    buf_len,
                    at,
                    user_data,
                } => {
                    let cap = self.read_caps.pop_front().unwrap_or(buf_len as usize);
                    assert_ne!(
                        cap,
                        usize::MAX,
                        "unexpected resubmit after unaligned short read"
                    );
                    let off = at.offset() as usize;
                    let n = (buf_len as usize)
                        .min(cap)
                        .min(self.storage.len().saturating_sub(off));
                    if n > 0 {
                        // SAFETY: `BackendLoop` keeps `buf_ptr` valid until reaped.
                        unsafe {
                            std::ptr::copy_nonoverlapping(
                                self.storage.as_ptr().add(off),
                                buf_ptr,
                                n,
                            )
                        };
                    }
                    (user_data, n as i32)
                }
                SubmissionEntry::Write {
                    buf_ptr,
                    buf_len,
                    at,
                    user_data,
                } => {
                    let cap = self.write_caps.pop_front().unwrap_or(buf_len as usize);
                    assert_ne!(
                        cap,
                        usize::MAX,
                        "unexpected resubmit after unaligned direct short write"
                    );
                    let off = at.offset() as usize;
                    let n = (buf_len as usize).min(cap);
                    if n > 0 {
                        if self.storage.len() < off + n {
                            self.storage.resize(off + n, 0);
                        }
                        // SAFETY: `BackendLoop` keeps `buf_ptr` valid until reaped.
                        self.storage[off..off + n]
                            .copy_from_slice(unsafe { std::slice::from_raw_parts(buf_ptr, n) });
                    }
                    (user_data, n as i32)
                }
            };
            self.completed
                .push_back(CompletionEvent { user_data, result });
            Ok(())
        }
    }

    TestSchedule::once(|| {
        let two_pages = std::num::NonZeroU32::new(2 * crate::PAGE_SIZE_U32).unwrap();
        let payload: Vec<u8> = (0..(2 * crate::PAGE_SIZE))
            .map(|i| ((i * 13 + 7) % 251) as u8)
            .collect();
        let noop = &mut Context::from_waker(Waker::noop());
        let submit_write = |tx: &mpsc::Sender<WorkerRequest>, buf: AlignedBuf, off: u64| {
            FileWriteTask::submit(
                tx,
                #[cfg(feature = "simulation")]
                None,
                vec![PageWrite {
                    buf,
                    at: FilePosition::new(0, off),
                }],
            )
            .unwrap()
        };

        // 1. Buffered reads and writes resume after unaligned short transfers and disconnect.
        let (tx, rx) = mpsc::channel();
        let mut wbuf = AlignedBuf::new_zeroed(two_pages).unwrap();
        wbuf.as_mut_slice().copy_from_slice(&payload);
        let mut write = submit_write(&tx, wbuf, 0);
        let mut read = FileReadTask::new(
            tx,
            AlignedBuf::new_zeroed(two_pages).unwrap(),
            FilePosition::new(0, 0),
        )
        .unwrap();
        BackendLoop::new(
            1,
            rx,
            PartialDriver {
                queue_depth: 1,
                direct_io: false,
                storage: Vec::new(),
                read_caps: VecDeque::from([137, 1000]),
                write_caps: VecDeque::from([1000, 1500]),
                inflight: VecDeque::new(),
                completed: VecDeque::new(),
            },
        )
        .run();
        assert!(matches!(
            Pin::new(&mut write).poll(noop),
            Poll::Ready(Ok(()))
        ));
        let Poll::Ready(Ok((rbuf, n))) = Pin::new(&mut read).poll(noop) else {
            panic!("partial read failed")
        };
        assert_eq!((n, rbuf.as_slice()), (payload.len(), payload.as_slice()));

        // 2. Direct-I/O mode (`direct_io: true`): page-aligned partial read hitting 0-byte EOF
        //    returns bytes read so far; unaligned short read completes immediately without
        //    resubmitting an unaligned O_DIRECT tail; unaligned short write fails WriteZero
        //    immediately without resubmitting an unaligned O_DIRECT tail.
        let (tx, rx) = mpsc::channel();
        let mut aligned_eof_read = FileReadTask::new(
            tx.clone(),
            AlignedBuf::new_zeroed(two_pages).unwrap(),
            FilePosition::new(0, 0),
        )
        .unwrap();
        let mut unaligned_short_read = FileReadTask::zeroed_page(&tx, 0);
        let mut short_direct_write =
            submit_write(&tx, AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(), 8192);
        drop(tx);
        BackendLoop::new(
            4,
            rx,
            PartialDriver {
                queue_depth: 4,
                direct_io: true,
                storage: payload[..crate::PAGE_SIZE].to_vec(),
                // Initial batch submits `aligned_eof_read` (gets 4096) and `unaligned_short_read`
                // (gets 137 and completes immediately without resubmitting); next round resubmits
                // only `aligned_eof_read` (gets 0 at exact page EOF). If either unaligned op
                // resubmitted, it would hit the trailing `usize::MAX` poison cap.
                read_caps: VecDeque::from([crate::PAGE_SIZE, 137, 0, usize::MAX]),
                write_caps: VecDeque::from([300, usize::MAX]),
                inflight: VecDeque::new(),
                completed: VecDeque::new(),
            },
        )
        .run();
        let Poll::Ready(Ok((ebuf, en))) = Pin::new(&mut aligned_eof_read).poll(noop) else {
            panic!("aligned eof read failed")
        };
        assert_eq!(
            (en, &ebuf.as_slice()[..crate::PAGE_SIZE]),
            (crate::PAGE_SIZE, &payload[..crate::PAGE_SIZE])
        );
        let Poll::Ready(Ok((ubuf, un))) = Pin::new(&mut unaligned_short_read).poll(noop) else {
            panic!("unaligned short read failed")
        };
        assert_eq!((un, &ubuf.as_slice()[..137]), (137, &payload[..137]));
        assert!(matches!(
            Pin::new(&mut short_direct_write).poll(noop),
            Poll::Ready(Err(Error::Io(err))) if err.kind() == std::io::ErrorKind::WriteZero
        ));
    });
}

#[test]
fn write_and_failed_read_buffers_drop_before_waker_runs_on_both_wake_paths() {
    use crate::io::io_task::FileWriteTask;
    use crate::io::io_task::PageWrite;
    use crate::io::waker_relay::WakerRelay;

    struct ImmediateDriver(VecDeque<CompletionEvent>);

    impl IoDriver for ImmediateDriver {
        fn available_submission_slots(&mut self) -> usize {
            8
        }

        fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
            let (user_data, result) = match entry {
                SubmissionEntry::Read { user_data, .. } => (user_data, -5),
                SubmissionEntry::Write {
                    buf_len, user_data, ..
                } => (user_data, i32::try_from(buf_len).unwrap()),
            };
            self.0.push_back(CompletionEvent { user_data, result });
            Ok(())
        }

        fn submit(&mut self) -> Result<()> {
            Ok(())
        }

        fn unsubmitted(&mut self) -> usize {
            0
        }

        fn pop_completion(&mut self) -> Option<CompletionEvent> {
            self.0.pop_front()
        }

        fn wait_for_progress(&mut self, _: Option<&mpsc::Receiver<WorkerRequest>>) -> Result<()> {
            Ok(())
        }
    }

    struct ObserveDroppedOnWake {
        buf_dropped: StdArc<AtomicBool>,
        saw_dropped_at_wake: StdArc<AtomicBool>,
    }

    impl std::task::Wake for ObserveDroppedOnWake {
        fn wake(self: StdArc<Self>) {
            self.saw_dropped_at_wake
                .store(self.buf_dropped.load(Ordering::Acquire), Ordering::Release);
        }
    }

    TestSchedule::once(|| {
        for relayed in [false, true] {
            let (tx, rx) = mpsc::channel();
            let read_dropped = StdArc::new(AtomicBool::new(false));
            let read_saw = StdArc::new(AtomicBool::new(false));
            let write_dropped = StdArc::new(AtomicBool::new(false));
            let write_saw = StdArc::new(AtomicBool::new(false));

            let relay = relayed.then(|| Arc::new(WakerRelay::inline()));
            let mut read = FileReadTask::submit(
                &tx,
                relay.clone(),
                #[cfg(feature = "simulation")]
                None,
                DropTracker::tracked_buf(StdArc::clone(&read_dropped)),
                FilePosition::new(0, 0),
            )
            .unwrap();
            let mut write = FileWriteTask::submit(
                &tx,
                #[cfg(feature = "simulation")]
                None,
                vec![PageWrite {
                    buf: DropTracker::tracked_buf(StdArc::clone(&write_dropped)),
                    at: FilePosition::new(0, 0),
                }],
            )
            .unwrap();
            // Also queue an over-depth request to cover `WorkerRequest::fail` buffer release before wake.
            let over_dropped = StdArc::new(AtomicBool::new(false));
            let over_saw = StdArc::new(AtomicBool::new(false));
            let mut over_write = FileWriteTask::submit(
                &tx,
                #[cfg(feature = "simulation")]
                None,
                vec![
                    PageWrite {
                        buf: DropTracker::tracked_buf(StdArc::clone(&over_dropped)),
                        at: FilePosition::new(0, 0),
                    },
                    PageWrite {
                        buf: AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
                        at: FilePosition::new(0, 4096),
                    },
                    PageWrite {
                        buf: AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
                        at: FilePosition::new(0, 8192),
                    },
                ],
            )
            .unwrap();
            drop(tx);

            let read_waker = Waker::from(StdArc::new(ObserveDroppedOnWake {
                buf_dropped: StdArc::clone(&read_dropped),
                saw_dropped_at_wake: StdArc::clone(&read_saw),
            }));
            let write_waker = Waker::from(StdArc::new(ObserveDroppedOnWake {
                buf_dropped: StdArc::clone(&write_dropped),
                saw_dropped_at_wake: StdArc::clone(&write_saw),
            }));
            let over_waker = Waker::from(StdArc::new(ObserveDroppedOnWake {
                buf_dropped: StdArc::clone(&over_dropped),
                saw_dropped_at_wake: StdArc::clone(&over_saw),
            }));
            assert!(
                Pin::new(&mut read)
                    .poll(&mut Context::from_waker(&read_waker))
                    .is_pending()
            );
            assert!(
                Pin::new(&mut write)
                    .poll(&mut Context::from_waker(&write_waker))
                    .is_pending()
            );
            assert!(
                Pin::new(&mut over_write)
                    .poll(&mut Context::from_waker(&over_waker))
                    .is_pending()
            );

            let mut backend = BackendLoop::new(2, rx, ImmediateDriver(VecDeque::new()));
            if let Some(relay) = relay {
                backend.set_read_waker(relay);
            }
            backend.run();

            assert!(
                read_saw.load(Ordering::Acquire),
                "failed read buffer must drop before wake (relayed={relayed})"
            );
            assert!(
                write_saw.load(Ordering::Acquire),
                "write page buffer must drop before wake (relayed={relayed})"
            );
            assert!(
                over_saw.load(Ordering::Acquire),
                "rejected write buffer must drop before wake (relayed={relayed})"
            );
        }
    });
}
