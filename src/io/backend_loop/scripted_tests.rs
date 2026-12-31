use std::future::Future;
use std::pin::Pin;
use std::task::Context;
#[cfg(feature = "simulation")]
use std::task::Poll;

#[cfg(feature = "shuttle")]
use shuttle::future::block_on;

use super::*;
use crate::PAGE_SIZE_NZ_U32;
use crate::io::io_task::FileReadTask;
use crate::io::sync::Mutex;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;

#[derive(Default)]
struct ScriptedKernel {
    queued: Vec<(u64, u32)>,
    taken: Vec<(u64, u32)>,
    completed: VecDeque<CompletionEvent>,
    #[cfg(feature = "shuttle")]
    fail_wait: bool,
    fail_next_submit: bool,
    #[cfg(feature = "shuttle")]
    failed: bool,
    #[cfg(feature = "shuttle")]
    waited_after_failure: bool,
}

#[cfg(feature = "shuttle")]
impl ScriptedKernel {
    fn complete_taken(&mut self) {
        for (user_data, len) in self.taken.drain(..) {
            let result = i32::try_from(len).unwrap();
            self.completed
                .push_back(CompletionEvent { user_data, result });
        }
    }
}

#[derive(Clone, Default)]
struct Script(Arc<Mutex<ScriptedKernel>>);

impl Script {
    fn with<T>(&self, act: impl FnOnce(&mut ScriptedKernel) -> T) -> T {
        act(&mut self.0.lock().unwrap())
    }

    /// Shuttle detects a stall without a deadline.
    #[cfg(feature = "shuttle")]
    fn wait_until(&self, done: impl Fn(&ScriptedKernel) -> bool) {
        while !self.with(|kernel| done(kernel)) {
            thread::yield_now();
        }
    }
}

struct ScriptedDriver(Script);

impl IoDriver for ScriptedDriver {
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
        self.0
            .with(|kernel| kernel.queued.push((user_data, buf_len)));
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        self.0.with(|kernel| {
            if std::mem::take(&mut kernel.fail_next_submit) {
                #[cfg(feature = "shuttle")]
                {
                    kernel.failed = true;
                }
                return Err(Error::Io(std::io::Error::other("the submit fails")));
            }
            let queued = std::mem::take(&mut kernel.queued);
            kernel.taken.extend(queued);
            Ok(())
        })
    }

    fn unsubmitted(&mut self) -> usize {
        self.0.with(|kernel| kernel.queued.len())
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        self.0.with(|kernel| kernel.completed.pop_front())
    }

    fn wait_for_progress(
        &mut self,
        _request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
    ) -> Result<()> {
        #[cfg(feature = "shuttle")]
        if self.0.with(|kernel| {
            kernel.waited_after_failure |= kernel.failed;
            if kernel.fail_wait && kernel.failed {
                kernel.complete_taken();
            }
            kernel.failed |= kernel.fail_wait;
            kernel.fail_wait
        }) {
            return Err(Error::worker_failed("fatal completion wait"));
        }
        thread::yield_now();
        Ok(())
    }
}

#[cfg(feature = "simulation")]
impl AbortableDriver for ScriptedDriver {
    fn discard_all(&mut self) {
        self.0.with(|kernel| {
            kernel.taken.clear();
            kernel.queued.clear();
            kernel.completed.clear();
        });
    }
}

#[cfg(feature = "simulation")]
#[test]
fn failed_intake_never_submits_a_late_request() {
    TestSchedule::once(|| {
        let script = Script::default();
        let (tx, rx) = mpsc::channel();
        let mut backend = BackendLoop::new(1, rx, ScriptedDriver(script.clone()));
        let mut deferred = Vec::new();
        script.with(|kernel| kernel.fail_next_submit = true);
        let mut first = FileReadTask::zeroed_page(&tx, 0);
        assert_eq!(backend.intake_submissions(&mut deferred), 0);
        DeferredCompletion::complete_all(std::mem::take(&mut deferred));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut first).poll(&mut cx),
            Poll::Ready(Err(_))
        ));
        let mut late = FileReadTask::zeroed_page(&tx, 4096);
        assert_eq!(backend.intake_submissions(&mut deferred), 0);
        assert!(script.with(|kernel| kernel.taken.is_empty()));
        drop(backend);
        assert!(matches!(
            Pin::new(&mut late).poll(&mut cx),
            Poll::Ready(Err(_))
        ));
    });
}

#[cfg(feature = "simulation")]
#[test]
fn abort_orders_short_reads_by_original_request_even_after_resubmission() {
    TestSchedule::once(|| {
        for resubmit in [false, true] {
            let script = Script::default();
            let (tx, rx) = mpsc::channel();
            let mut backend = BackendLoop::new(8, rx, ScriptedDriver(script.clone()));
            backend.next_request_id = u32::MAX - 1;
            let mut reads = Vec::new();
            for seq in [2, 1, 3] {
                let page = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
                reads.push(FileReadTask::new(tx.clone(), page, FilePosition::new(0, 0)).unwrap());
                let mut request = backend.receiver.try_recv().unwrap();
                let WorkerRequest::Read { submission_seq, .. } = &mut request else {
                    unreachable!()
                };
                *submission_seq = seq;
                backend.submit_request(request);
            }
            backend.driver.submit().unwrap();
            script.with(|kernel| {
                let (user_data, _) = kernel.taken.remove(1);
                kernel.completed.push_back(CompletionEvent {
                    user_data,
                    result: 1,
                });
            });
            backend.poll_completions(true);
            assert_eq!(backend.pending_resubmits.len(), 1);
            if resubmit {
                backend.submit_requests().unwrap();
            }
            let mut done = Vec::new();
            backend.abort_all(Error::worker_disconnected(), &mut done);
            let order: Vec<_> = done
                .iter()
                .map(DeferredCompletion::submission_seq)
                .collect();
            assert_eq!(order, [1, 2, 3]);
            DeferredCompletion::complete_all(done);
            let mut cx = Context::from_waker(Waker::noop());
            for mut read in reads {
                assert!(matches!(
                    Pin::new(&mut read).poll(&mut cx),
                    Poll::Ready(Err(_))
                ));
            }
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn failed_wait_drains_late_completions_and_fails_active_reads() {
    TestSchedule::once(|| {
        for connected in [true, false] {
            let script = Script::default();
            script.with(|kernel| kernel.fail_wait = true);
            let (tx, rx) = mpsc::channel();
            let read = FileReadTask::new(
                tx.clone(),
                AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
                FilePosition::new(0, 0),
            )
            .unwrap();
            let _sender = connected.then_some(tx);
            BackendLoop::new(8, rx, ScriptedDriver(script.clone())).run();
            assert!(script.with(|kernel| kernel.waited_after_failure && kernel.taken.is_empty()));
            let err = block_on(read).unwrap_err();
            assert!(err.to_string().contains("fatal completion wait"));
        }
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn a_failed_submit_waits_for_what_the_kernel_took() {
    TestSchedule::check(|| {
        let script = Script::default();
        let (tx, rx) = mpsc::channel();
        let driver = ScriptedDriver(script.clone());
        let backend = thread::spawn(move || BackendLoop::new(8, rx, driver).run());
        let page = || AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();

        let mut taken = FileReadTask::new(tx.clone(), page(), FilePosition::new(0, 0)).unwrap();
        script.wait_until(|kernel| kernel.taken.len() == 1);
        script.with(|kernel| kernel.fail_next_submit = true);
        let untaken = FileReadTask::new(tx.clone(), page(), FilePosition::new(0, 4096)).unwrap();

        script.wait_until(|kernel| kernel.waited_after_failure);
        let answered = Pin::new(&mut taken).poll(&mut Context::from_waker(Waker::noop()));
        assert!(
            answered.is_pending(),
            "a read the kernel holds isn't answered, its buffer dropped: {answered:?}"
        );

        script.with(ScriptedKernel::complete_taken);
        let (buf, read_len) = block_on(taken).unwrap();
        assert_eq!(read_len, buf.len());
        // Shuttle detects a deadlock if the loop waits for the untaken read.
        let (failed_tx, failed_rx) = mpsc::channel();
        thread::spawn(move || failed_tx.send(block_on(untaken).is_err()).unwrap());
        let failed = failed_rx.recv().expect("the read never taken is answered");
        assert!(failed, "a read never taken fails");
        drop(tx);
        backend.join().unwrap();
    });
}
