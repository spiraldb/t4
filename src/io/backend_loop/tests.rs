use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::Context;
use std::task::Waker;

use shuttle::future::block_on;

use super::*;
use crate::PAGE_SIZE_NZ_U32;
use crate::io::io_task::FileReadTask;
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
use crate::io::sync::atomic::AtomicUsize;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

struct BufferCountedLease {
    _buf: std::sync::Mutex<AlignedBuf>,
    live: Arc<AtomicUsize>,
}

impl BufferCountedLease {
    fn page(live: &Arc<AtomicUsize>) -> AlignedBuf {
        use crate::io::sync::atomic::Ordering;
        let mut backing = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let ptr = std::ptr::NonNull::new(backing.as_mut_ptr()).unwrap();
        live.fetch_add(1, Ordering::AcqRel);
        let owner = std::sync::Arc::new(Self {
            _buf: std::sync::Mutex::new(backing),
            live: Arc::clone(live),
        });
        // SAFETY: `ptr` points to `PAGE_SIZE_NZ_U32` page-aligned bytes owned by `owner`.
        unsafe { AlignedBuf::lent(ptr, PAGE_SIZE_NZ_U32, owner) }
    }
}

impl Drop for BufferCountedLease {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::AcqRel);
    }
}

struct WakeSnapshot {
    live: Arc<AtomicUsize>,
    recorded: Mutex<Option<(Option<String>, usize)>>,
}

impl WakeSnapshot {
    fn new(live: &Arc<AtomicUsize>) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            live: Arc::clone(live),
            recorded: Mutex::new(None),
        })
    }

    fn poll_pending(self: &std::sync::Arc<Self>, task: &mut (impl Future + Unpin)) {
        let waker = Waker::from(std::sync::Arc::clone(self));
        assert!(
            Pin::new(task)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }

    fn wait(&self) -> (Option<String>, usize) {
        loop {
            if let Some(entry) = self.recorded.lock().unwrap().clone() {
                return entry;
            }
            thread::yield_now();
        }
    }
}

impl std::task::Wake for WakeSnapshot {
    fn wake(self: std::sync::Arc<Self>) {
        let live_now = self.live.load(Ordering::Acquire);
        let name = thread::current().name().map(str::to_owned);
        *self.recorded.lock().unwrap() = Some((name, live_now));
    }
}

struct ContendedSlotState {
    queued: Vec<(u64, u32, u64)>,
    taken: Vec<(u64, u32, u64)>,
    completed: VecDeque<CompletionEvent>,
    ring_cap: usize,
    push_budget: usize,
    arm_tail_checks: usize,
    pending_tails: usize,
    waited_while_tails_pending: bool,
    rx_passed_while_tails_pending: bool,
    fresh_request_queued: bool,
    fail_next_submit: bool,
    failed: bool,
    waited_after_failure: bool,
}

impl ContendedSlotState {
    fn new(ring_cap: usize, push_budget: usize) -> Self {
        Self {
            queued: Vec::new(),
            taken: Vec::new(),
            completed: VecDeque::new(),
            ring_cap,
            push_budget,
            arm_tail_checks: 0,
            pending_tails: 0,
            waited_while_tails_pending: false,
            rx_passed_while_tails_pending: false,
            fresh_request_queued: false,
            fail_next_submit: false,
            failed: false,
            waited_after_failure: false,
        }
    }
}

#[derive(Clone)]
struct ContendedDriver(Arc<Mutex<ContendedSlotState>>);

impl ContendedDriver {
    fn with<T>(&self, f: impl FnOnce(&mut ContendedSlotState) -> T) -> T {
        f(&mut self.0.lock().unwrap())
    }

    fn wait_until(&self, pred: impl Fn(&ContendedSlotState) -> bool) {
        while !self.with(|s| pred(s)) {
            thread::yield_now();
        }
    }
}

impl IoDriver for ContendedDriver {
    fn available_submission_slots(&mut self) -> usize {
        self.with(|s| {
            let ring_free = s.ring_cap.saturating_sub(s.queued.len() + s.taken.len());
            let batch_free = s.push_budget.saturating_sub(s.queued.len());
            ring_free.min(batch_free)
        })
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        let (user_data, buf_len, offset) = match entry {
            SubmissionEntry::Read {
                user_data,
                buf_len,
                at,
                ..
            }
            | SubmissionEntry::Write {
                user_data,
                buf_len,
                at,
                ..
            } => (user_data, buf_len, at.offset()),
        };
        self.with(|s| {
            if s.pending_tails > 0 {
                assert_eq!(
                    offset % 4096,
                    2048,
                    "fresh channel request submitted ahead of pending_resubmits tail"
                );
                s.pending_tails -= 1;
            }
            s.queued.push((user_data, buf_len, offset));
        });
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        self.with(|s| {
            if std::mem::take(&mut s.fail_next_submit) {
                s.failed = true;
                return Err(Error::Io(std::io::Error::other("submit failed")));
            }
            let batch = std::mem::take(&mut s.queued);
            s.taken.extend(batch);
            Ok(())
        })
    }

    fn unsubmitted(&mut self) -> usize {
        self.with(|s| s.queued.len())
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        self.with(|s| {
            let ev = s.completed.pop_front()?;
            s.taken.retain(|&(ud, ..)| ud != ev.user_data);
            if s.arm_tail_checks > 0 {
                s.arm_tail_checks -= 1;
                s.pending_tails += 1;
            }
            Some(ev)
        })
    }

    fn wait_for_progress(
        &mut self,
        request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
    ) -> Result<()> {
        let tail_pending = self.with(|s| {
            s.waited_after_failure |= s.failed;
            if s.pending_tails > 0 {
                assert_eq!(s.pending_tails, 1);
                assert_eq!(s.taken.len(), 1);
                s.waited_while_tails_pending = true;
                s.rx_passed_while_tails_pending |= request_rx.is_some();
            }
            s.pending_tails > 0
        });
        if tail_pending {
            // Keep the second tail pending until the test queues a fresh read.
            self.wait_until(|s| s.fresh_request_queued);
        }
        thread::yield_now();
        Ok(())
    }
}

#[test]
fn cancelled_reads_return_loans_before_submission_even_after_a_slot_wait() {
    use crate::io::io_task::FileWriteTask;

    TestSchedule::once(|| {
        let driver = ContendedDriver(Arc::new(Mutex::new(ContendedSlotState::new(1, 1))));
        let (tx, rx) = mpsc::channel();
        let mut backend = BackendLoop::new(1, rx, driver.clone());
        let live = Arc::new(AtomicUsize::new(0));
        let read = || {
            FileReadTask::new(
                tx.clone(),
                BufferCountedLease::page(&live),
                FilePosition::new(0, 0),
            )
            .unwrap()
        };
        drop(read());
        drop(read());
        assert_eq!(live.load(Ordering::Acquire), 2);
        assert_eq!(backend.submit_requests().unwrap(), 2);
        assert_eq!(live.load(Ordering::Acquire), 0);
        assert_eq!(backend.next_request_id, 0);
        assert!(backend.batch_requests.is_empty());

        drop(read());
        let write = FileWriteTask::submit(
            &tx,
            #[cfg(feature = "simulation")]
            None,
            vec![PageWrite {
                buf: BufferCountedLease::page(&live),
                at: FilePosition::new(0, 4096),
            }],
        )
        .unwrap();
        drop(write);
        let waiting = read();
        assert_eq!(backend.submit_requests().unwrap(), 3);
        assert!(backend.pending_request.is_some());
        drop(waiting);
        assert_eq!(backend.submit_requests().unwrap(), 0);
        assert!(backend.pending_request.is_none());
        assert_eq!(live.load(Ordering::Acquire), 1);
        driver.with(|state| {
            let &[(user_data, len, 4096)] = state.taken.as_slice() else {
                panic!("only the write must reach the driver");
            };
            state.completed.push_back(CompletionEvent {
                user_data,
                result: i32::try_from(len).unwrap(),
            });
        });
        backend.poll_completions(true);
        backend.flush_completions();
        assert!(backend.inflight_requests.is_empty());
        assert_eq!(live.load(Ordering::Acquire), 0);
    });
}

#[test]
fn partial_resubmits_prioritize_tails_batch_relay_wakes_and_drain_on_disconnect() {
    use crate::io::sync::atomic::Ordering;
    TestSchedule::iterations(64, || {
        let driver = ContendedDriver(Arc::new(Mutex::new(ContendedSlotState::new(2, 1))));
        let (tx, rx) = mpsc::channel();
        let relay = Arc::new(WakerRelay::new("t4-test-relay"));
        assert!(relay.try_start().unwrap());
        let exited = relay.exited_flag();
        let mut loop_state = BackendLoop::new(2, rx, driver.clone());
        loop_state.set_read_waker(Arc::clone(&relay));
        let worker = thread::Builder::new()
            .name("t4-io-worker".into())
            .spawn(move || loop_state.run())
            .unwrap();

        let live = Arc::new(AtomicUsize::new(0));
        let mut r0 = FileReadTask::submit(
            &tx,
            Some(Arc::clone(&relay)),
            #[cfg(feature = "simulation")]
            None,
            BufferCountedLease::page(&live),
            FilePosition::new(0, 0),
        )
        .unwrap();
        let mut r1 = FileReadTask::submit(
            &tx,
            Some(Arc::clone(&relay)),
            #[cfg(feature = "simulation")]
            None,
            BufferCountedLease::page(&live),
            FilePosition::new(0, 4096),
        )
        .unwrap();
        let w0 = WakeSnapshot::new(&live);
        let w1 = WakeSnapshot::new(&live);
        w0.poll_pending(&mut r0);
        w1.poll_pending(&mut r1);
        driver.wait_until(|s| s.taken.len() == 2);

        // One push per batch leaves a free slot and a queued tail after the first submit.
        // No buffered request can mask the pending_resubmits check.
        driver.with(|s| {
            s.arm_tail_checks = 2;
            let snapshot = s.taken.clone();
            for (user_data, ..) in snapshot {
                s.completed.push_back(CompletionEvent {
                    user_data,
                    result: 2048,
                });
            }
        });
        driver.wait_until(|s| s.waited_while_tails_pending);
        assert!(!driver.with(|s| s.rx_passed_while_tails_pending));

        let mut r2 = FileReadTask::submit(
            &tx,
            Some(Arc::clone(&relay)),
            #[cfg(feature = "simulation")]
            None,
            BufferCountedLease::page(&live),
            FilePosition::new(0, 8192),
        )
        .unwrap();

        let w2 = WakeSnapshot::new(&live);
        w2.poll_pending(&mut r2);
        driver.with(|s| s.fresh_request_queued = true);
        driver.wait_until(|s| s.pending_tails == 0 && s.taken.len() == 2);

        // Complete both tails together so `ready_read_wakers.len() == 2` hits `relay.wake_all`.
        driver.with(|s| {
            s.push_budget = 2;
            let snapshot = s.taken.clone();
            for (user_data, len, _) in snapshot {
                s.completed.push_back(CompletionEvent {
                    user_data,
                    result: len as i32,
                });
            }
        });
        assert_eq!(w0.wait().0.as_deref(), Some("t4-test-relay"));
        assert_eq!(w1.wait().0.as_deref(), Some("t4-test-relay"));
        assert_eq!(block_on(r0).unwrap().1, 4096);
        assert_eq!(block_on(r1).unwrap().1, 4096);

        // Disconnect `tx` before `r2` needs a resubmission.
        driver.wait_until(|s| s.completed.is_empty() && s.taken.len() == 1);
        drop(tx);
        driver.with(|s| {
            let &(user_data, ..) = s.taken.last().unwrap();
            s.completed.push_back(CompletionEvent {
                user_data,
                result: 2048,
            });
        });
        driver.wait_until(|s| s.completed.is_empty() && s.taken.len() == 1);
        driver.with(|s| {
            let &(user_data, len, _) = s.taken.last().unwrap();
            s.completed.push_back(CompletionEvent {
                user_data,
                result: len as i32,
            });
        });
        assert_eq!(w2.wait().0.as_deref(), Some("t4-test-relay"));
        assert_eq!(block_on(r2).unwrap().1, 4096);

        worker.join().unwrap();
        drop(relay);
        while !exited.load(Ordering::Acquire) {
            thread::yield_now();
        }
        assert_eq!(live.load(Ordering::Acquire), 0);
    });
}

#[test]
fn direct_and_relayed_failures_release_buffers_before_waking() {
    use crate::io::io_task::FileWriteTask;
    use crate::io::sync::atomic::Ordering;
    TestSchedule::iterations(64, || {
        let driver = ContendedDriver(Arc::new(Mutex::new(ContendedSlotState::new(2, 1))));
        let (tx, rx) = mpsc::channel();
        let relay = Arc::new(WakerRelay::new("t4-test-fail-relay"));
        assert!(relay.try_start().unwrap());
        let exited = relay.exited_flag();
        let mut backend = BackendLoop::new(2, rx, driver.clone());
        backend.set_read_waker(Arc::clone(&relay));
        let worker = thread::spawn(move || backend.run());

        let read_live = Arc::new(AtomicUsize::new(0));
        let mut bad_read = FileReadTask::submit(
            &tx,
            Some(Arc::clone(&relay)),
            #[cfg(feature = "simulation")]
            None,
            BufferCountedLease::page(&read_live),
            FilePosition::new(0, 0),
        )
        .unwrap();
        let read_wake = WakeSnapshot::new(&read_live);
        read_wake.poll_pending(&mut bad_read);
        driver.wait_until(|s| s.completed.is_empty() && s.taken.len() == 1);
        driver.with(|s| {
            let &(user_data, ..) = s.taken.last().unwrap();
            s.completed.push_back(CompletionEvent {
                user_data,
                result: CompletionEvent::encode_io_result(Err(std::io::Error::other("io error"))),
            });
        });
        let (thread, live) = read_wake.wait();
        assert_eq!(thread.as_deref(), Some("t4-test-fail-relay"));
        assert_eq!(live, 0);
        assert!(block_on(bad_read).is_err());

        let submit_write = |offset| {
            let live = Arc::new(AtomicUsize::new(0));
            let mut task = FileWriteTask::submit(
                &tx,
                #[cfg(feature = "simulation")]
                None,
                vec![PageWrite {
                    buf: BufferCountedLease::page(&live),
                    at: FilePosition::new(0, offset),
                }],
            )
            .unwrap();
            let wake = WakeSnapshot::new(&live);
            wake.poll_pending(&mut task);
            (task, wake)
        };
        let (taken_write, in_flight_wake) = submit_write(0);
        driver.wait_until(|s| s.taken.len() == 1);

        // The failed submit fills the last slot. The third write stays a WorkerRequest
        // until fail_all drains the first write and fails the rest.
        driver.with(|s| s.fail_next_submit = true);
        let (failing_submit_write, failing_submit_wake) = submit_write(4096);
        let (untaken_queued_write, untaken_wake) = submit_write(8192);
        driver.wait_until(|s| s.waited_after_failure);
        driver.with(|s| {
            assert_eq!(s.queued.len(), 1);
            assert_eq!(s.queued[0].2, 4096);
            let (user_data, ..) = s.taken[0];
            s.completed.push_back(CompletionEvent {
                user_data,
                result: CompletionEvent::encode_io_result(Err(std::io::Error::other("io error"))),
            });
        });
        assert_eq!(untaken_wake.wait().1, 0);
        assert_eq!(failing_submit_wake.wait().1, 0);
        assert_eq!(in_flight_wake.wait().1, 0);
        assert!(block_on(untaken_queued_write).is_err());
        assert!(block_on(failing_submit_write).is_err());
        assert!(block_on(taken_write).is_err());

        drop(tx);
        worker.join().unwrap();
        drop(relay);
        while !exited.load(Ordering::Acquire) {
            thread::yield_now();
        }
    });
}
