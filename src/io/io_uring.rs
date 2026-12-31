use std::collections::VecDeque;
use std::io;
use std::os::fd::AsFd;
use std::os::fd::AsRawFd;
use std::os::fd::OwnedFd;
use std::sync::Arc;

use io_uring::EnterFlags;
use io_uring::IoUring;
use io_uring::opcode;
use io_uring::squeue;
use io_uring::types;
use rustix::event::EventfdFlags;
use rustix::event::eventfd;
use rustix::io::read;
use rustix::io::retry_on_intr;
use rustix::io::write;

use crate::io::backend_loop::CompletionEvent;
use crate::io::backend_loop::IoDriver;
use crate::io::backend_loop::SubmissionEntry;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::file_system::OpenFile;
use crate::io::io_task::FilePosition;
use crate::io::io_task::WorkerRequest;
use crate::io::submission_bell::SubmissionBell as BellState;
use crate::io::sync::mpsc;

// Each request fits the u32 queue depth, so its zero-based operation index
// (the low 32 bits) never reaches u32::MAX.
const WAKE_USER_DATA: u64 = u64::MAX;

pub(super) struct SubmissionBell {
    fd: OwnedFd,
    state: BellState,
}

impl SubmissionBell {
    fn new() -> io::Result<Self> {
        Ok(Self {
            fd: eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?,
            state: BellState::default(),
        })
    }

    pub(super) fn notify(&self) {
        self.state.notify(|| self.wake());
    }

    pub(super) fn close(&self) {
        self.state.close(|| self.wake());
    }

    #[expect(
        clippy::host_endian_bytes,
        reason = "Linux eventfd reads and writes a native-endian u64."
    )]
    fn wake(&self) {
        // EAGAIN means that the counter is already readable.
        let _ = retry_on_intr(|| write(&self.fd, &1u64.to_ne_bytes()));
    }

    fn drain(&self) {
        let _ = retry_on_intr(|| read(&self.fd, &mut [0u8; 8]));
    }
}

#[derive(PartialEq)]
enum WakePoll {
    Idle,
    // An interrupted enter can leave the poll at the head of the SQ.
    Queued,
    Armed,
}

pub(super) struct UringDriver {
    ring: IoUring,
    bell: Arc<SubmissionBell>,
    wake: WakePoll,
    // After a fatal error the SQ can contain pointers to released buffers.
    failed: bool,
    files: Box<[OpenFile]>,
    /// A saturated direct I/O batch can wait without a wake poll.
    all_direct_io: bool,
    /// Requested queue depth cap (`ring.submission().capacity()` rounds up to a power of two).
    queue_depth: usize,
    /// User operations from push until delivery to the backend.
    in_flight: usize,
    /// CQEs reaped under submission pressure still count until the backend takes them.
    ready: VecDeque<CompletionEvent>,
}

impl UringDriver {
    #[cfg(test)]
    fn new(files: Vec<OpenFile>, queue_depth: u32) -> Result<Self> {
        let ring = Self::build_ring(queue_depth)?;
        Self::with_ring(ring, files, queue_depth)
    }

    pub(super) fn with_ring(ring: IoUring, files: Vec<OpenFile>, queue_depth: u32) -> Result<Self> {
        let sq_capacity = ring.params().sq_entries() as usize;
        let all_direct_io = !files.is_empty() && files.iter().all(OpenFile::is_direct_io);
        Ok(Self {
            ring,
            bell: Arc::new(SubmissionBell::new()?),
            wake: WakePoll::Idle,
            failed: false,
            files: files.into_boxed_slice(),
            all_direct_io,
            queue_depth: (queue_depth as usize).min(sq_capacity - 1),
            in_flight: 0,
            ready: VecDeque::new(),
        })
    }

    pub(super) fn bell(&self) -> Arc<SubmissionBell> {
        Arc::clone(&self.bell)
    }

    pub(super) fn queue_depth(&self) -> usize {
        self.queue_depth
    }

    /// `IoWorker` builds, submits to, reaps from, and drops the ring on one thread, so
    /// `SINGLE_ISSUER | DEFER_TASKRUN` eliminates cross-CPU `task_work` reschedule IPIs without
    /// spawning a second polling core (`SQPOLL`). Falls back cleanly on older Linux kernels.
    pub(super) fn build_ring(queue_depth: u32) -> io::Result<IoUring> {
        const MAX_IORING_ENTRIES: u32 = 32_768;
        // Reserve one SQE and its CQE for the one-shot poll, bounded by the kernel's SQ cap.
        let queue_depth = queue_depth.saturating_add(1).min(MAX_IORING_ENTRIES);
        let attempts: &[fn(&mut io_uring::Builder)] = &[
            |builder| {
                builder
                    .setup_single_issuer()
                    .setup_defer_taskrun()
                    .setup_taskrun_flag()
                    .setup_no_sqarray()
                    .setup_submit_all();
            },
            |builder| {
                builder
                    .setup_single_issuer()
                    .setup_defer_taskrun()
                    .setup_taskrun_flag()
                    .setup_submit_all();
            },
            |builder| {
                builder
                    .setup_coop_taskrun()
                    .setup_taskrun_flag()
                    .setup_submit_all();
            },
        ];
        for configure in attempts {
            let mut builder = IoUring::builder();
            configure(&mut builder);
            match builder.build(queue_depth) {
                Ok(ring) => return Ok(ring),
                Err(err) if err.raw_os_error() == Some(libc::EINVAL) => continue,
                Err(err) => return Err(err),
            }
        }
        IoUring::new(queue_depth)
    }

    fn fd(&self, at: FilePosition) -> Result<types::Fd> {
        let file = self
            .files
            .get(at.file() as usize)
            .ok_or(Error::InvalidArgument(
                "an I/O names a file the worker hasn't",
            ))?;
        Ok(types::Fd(file.as_fd().as_raw_fd()))
    }

    fn build_sqe(&self, entry: SubmissionEntry) -> Result<squeue::Entry> {
        Ok(match entry {
            SubmissionEntry::Read {
                buf_ptr,
                buf_len,
                at,
                user_data,
            } => opcode::Read::new(self.fd(at)?, buf_ptr, buf_len)
                .offset(at.offset())
                .build()
                .user_data(user_data),
            SubmissionEntry::Write {
                buf_ptr,
                buf_len,
                at,
                user_data,
            } => opcode::Write::new(self.fd(at)?, buf_ptr, buf_len)
                .offset(at.offset())
                .build()
                .user_data(user_data),
        })
    }

    fn check_active(&self) -> Result<()> {
        if self.failed {
            return Err(Error::worker_disconnected());
        }
        Ok(())
    }

    fn fail(&mut self, err: io::Error) -> Result<()> {
        self.failed = true;
        Err(err.into())
    }

    // Only the poll can enter the SQ here. In particular, a failed submit
    // can leave a suffix of user operations that must never reach the kernel.
    fn enter(&mut self, submit_poll: bool) -> Result<()> {
        self.enter_with(submit_poll, |ring, count| {
            // SAFETY: PollAdd references no user buffer. The signal mask is null.
            unsafe {
                ring.submitter().enter::<libc::sigset_t>(
                    count,
                    1,
                    EnterFlags::GETEVENTS.bits(),
                    None,
                )
            }
        })
    }

    fn enter_with(
        &mut self,
        submit_poll: bool,
        mut enter: impl FnMut(&IoUring, u32) -> io::Result<usize>,
    ) -> Result<()> {
        self.check_active()?;
        loop {
            let count = u32::from(submit_poll && self.wake == WakePoll::Queued);
            let result = enter(&self.ring, count);
            if count != 0 && self.ring.submission().is_empty() {
                self.wake = WakePoll::Armed;
            }
            match result {
                Ok(_) => return Ok(()),
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) if matches!(err.raw_os_error(), Some(libc::EAGAIN | libc::EBUSY)) => {
                    // Reap any CQEs before another enter. Back off if the
                    // kernel still lacks resources and the CQ is empty.
                    if self.ring.completion().is_empty() {
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                    return Ok(());
                }
                Err(err) => return self.fail(err),
            }
        }
    }

    fn submit_with(
        &mut self,
        allow_wait: bool,
        request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
        mut submit: impl FnMut(&IoUring, usize) -> io::Result<usize>,
    ) -> Result<()> {
        self.check_active()?;
        loop {
            let batch = self.unsubmitted();
            if batch == 0 && self.wake != WakePoll::Queued {
                return Ok(());
            }
            let saturated =
                self.all_direct_io && self.in_flight == self.queue_depth && self.ready.is_empty();
            // A fresh batch can wait in the submit syscall. The poll is
            // already active or first in the SQ. An eventfd write before
            // PollAdd reaches the kernel leaves the descriptor readable.
            let armed = allow_wait
                && !saturated
                && self.wake != WakePoll::Idle
                && batch > 0
                && self.in_flight == batch
                && request_rx.is_some_and(|rx| self.bell.state.prepare_wait(|| rx.is_empty()));
            let result = submit(&self.ring, usize::from(allow_wait && (saturated || armed)));
            if armed {
                self.bell.state.cancel_wait();
            }
            // The poll precedes all batch entries, even on a short submit.
            if self.wake == WakePoll::Queued && self.ring.submission().len() <= batch {
                self.wake = WakePoll::Armed;
            }
            match result {
                Ok(0) => {
                    return self.fail(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "io_uring submitted 0 queued SQEs",
                    ));
                }
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) if matches!(err.raw_os_error(), Some(libc::EAGAIN | libc::EBUSY)) => {
                    // Never resubmit the queued suffix in a completion-only wait.
                    // An armed eventfd poll cannot guarantee progress.
                    if self.ring.completion().is_empty() {
                        if self.in_flight == self.unsubmitted() + self.ready.len() {
                            return self.fail(err);
                        }
                        if !allow_wait {
                            // The worker flushes deferred completions before it retries this suffix.
                            return Ok(());
                        }
                        self.enter(false)?;
                    }
                    while let Some(event) = self.reap() {
                        self.ready.push_back(event);
                    }
                }
                Err(err) => return self.fail(err),
            }
        }
    }

    fn reap(&mut self) -> Option<CompletionEvent> {
        while let Some(cqe) = self.ring.completion().next() {
            if cqe.user_data() == WAKE_USER_DATA {
                self.wake = WakePoll::Idle;
                self.bell.drain();
                continue;
            }
            return Some(CompletionEvent {
                user_data: cqe.user_data(),
                result: cqe.result(),
            });
        }
        None
    }

    #[expect(
        clippy::expect_used,
        reason = "The ring reserves one slot for the wake poll."
    )]
    fn queue_wake_poll(&mut self) {
        let poll = opcode::PollAdd::new(types::Fd(self.bell.fd.as_raw_fd()), libc::POLLIN as u32)
            .build()
            .user_data(WAKE_USER_DATA);
        // SAFETY: The bell outlives the ring. PollAdd takes no buffer.
        unsafe { self.ring.submission().push(&poll) }.expect("reserved wake slot");
        self.wake = WakePoll::Queued;
    }
}

impl IoDriver for UringDriver {
    fn available_submission_slots(&mut self) -> usize {
        self.queue_depth.saturating_sub(self.in_flight)
    }

    fn is_direct_io(&self, file_index: u32) -> bool {
        self.files
            .get(file_index as usize)
            .is_some_and(OpenFile::is_direct_io)
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        self.check_active()?;
        if self.available_submission_slots() == 0 {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::WouldBlock,
                "submission queue is full",
            )));
        }
        let sqe = self.build_sqe(entry)?;
        if self.in_flight == 0 && self.wake == WakePoll::Idle {
            self.queue_wake_poll();
        }
        let mut sq = self.ring.submission();
        // SAFETY: `self.files` outlives the ring. `BackendLoop` keeps the pages alive and
        // untouched until it reaps the CQE. A fatal drain retains all unreaped buffers.
        unsafe {
            sq.push(&sqe).map_err(|_| {
                Error::Io(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "submission queue is full",
                ))
            })?;
        }
        self.in_flight += 1;
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        self.submit_with(false, None, IoUring::submit_and_wait)
    }

    fn submit_or_wait(&mut self, request_rx: &mpsc::Receiver<WorkerRequest>) -> Result<()> {
        self.submit_with(true, Some(request_rx), IoUring::submit_and_wait)
    }

    /// User SQEs still queued in the submission ring that the kernel has not consumed (including
    /// after a short or failed `submit`). Excludes an unconsumed `WakePoll::Queued` entry, which
    /// owns no user buffer and never participates in `BackendLoop::fail_all` buffer draining.
    fn unsubmitted(&mut self) -> usize {
        self.ring.submission().len() - usize::from(self.wake == WakePoll::Queued)
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        let event = self.ready.pop_front().or_else(|| self.reap())?;
        self.in_flight -= 1;
        Some(event)
    }

    fn wait_for_progress(
        &mut self,
        request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
    ) -> Result<()> {
        self.check_active()?;
        let unsubmitted = self.unsubmitted();
        if !self.ready.is_empty()
            || self.in_flight <= unsubmitted
            || !self.ring.completion().is_empty()
        {
            return Ok(());
        }
        if let Some(rx) = request_rx
            && unsubmitted == 0
        {
            if !self.bell.state.prepare_wait(|| rx.is_empty()) {
                return Ok(());
            }
            if self.wake == WakePoll::Idle {
                self.queue_wake_poll();
            }
            let result = self.enter(true);
            self.bell.state.cancel_wait();
            result
        } else {
            // GETEVENTS runs deferred task work without submission.
            self.enter(false)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::time::Duration;
    use std::time::Instant;

    use super::*;
    use crate::PAGE_SIZE_NZ_U32;
    use crate::io::aligned_buf::AlignedBuf;

    impl SubmissionBell {
        fn wait_for_parked(&self, expected: bool) {
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.state.is_waiting() != expected {
                assert!(Instant::now() < deadline, "expected parked = {expected}");
                std::thread::yield_now();
            }
        }

        fn is_readable(&self) -> bool {
            let mut fds = [libc::pollfd {
                fd: self.fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            }];
            // SAFETY: `fds` points to one valid `pollfd` borrowing `self.fd` for a non-blocking poll.
            let ready = unsafe { libc::poll(fds.as_mut_ptr(), 1, 0) };
            assert!(ready >= 0, "poll on eventfd failed");
            ready > 0 && (fds[0].revents & libc::POLLIN) != 0
        }

        fn wait_for_drained(&self) {
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.state.is_waiting() || self.is_readable() {
                assert!(
                    Instant::now() < deadline,
                    "worker did not wake and drain eventfd"
                );
                std::thread::yield_now();
            }
        }
    }

    #[test]
    #[expect(
        clippy::host_endian_bytes,
        reason = "Linux eventfd reads and writes a native-endian u64."
    )]
    fn early_notification_skips_wait_and_parked_senders_coalesce() {
        let bell = SubmissionBell::new().unwrap();
        bell.notify();
        assert!(!bell.state.prepare_wait(|| false));
        let mut counter = [0; 8];
        assert_eq!(read(&bell.fd, &mut counter), Err(rustix::io::Errno::AGAIN));

        assert!(bell.state.prepare_wait(|| true));
        bell.notify();
        bell.notify();
        assert_eq!(read(&bell.fd, &mut counter), Ok(8));
        assert_eq!(u64::from_ne_bytes(counter), 1);
        assert!(!bell.state.prepare_wait(|| false));
    }

    #[test]
    fn cancel_wait_preserves_a_concurrent_notification() {
        let bell = SubmissionBell::new().unwrap();
        for notify_first in [true, false] {
            assert!(bell.state.prepare_wait(|| true));
            if notify_first {
                bell.notify();
                bell.state.cancel_wait();
                assert!(bell.state.is_pending());
            } else {
                bell.state.cancel_wait();
                bell.notify();
            }
            bell.notify();
            assert!(bell.state.is_pending());
            assert_eq!(bell.is_readable(), notify_first);
            bell.drain();
            assert!(!bell.state.prepare_wait(|| false));
        }
    }

    impl UringDriver {
        fn push_nop(&mut self, tag: u64) {
            let nop = opcode::Nop::new().build().user_data(tag);
            // SAFETY: a NOP uses no file or user memory.
            unsafe { self.ring.submission().push(&nop) }.unwrap();
            self.in_flight += 1;
        }
    }

    #[test]
    fn completion_wait_retries_interrupts_and_propagates_fatal_errors() {
        for errno in [
            libc::EAGAIN,
            libc::EBUSY,
            libc::EBADF,
            libc::EFAULT,
            libc::EINVAL,
        ] {
            let mut driver = UringDriver::new(vec![], 2).unwrap();
            let mut errors = [libc::EINTR, errno].into_iter();
            let result = driver.enter_with(false, |_, count| {
                assert_eq!(count, 0);
                Err(io::Error::from_raw_os_error(errors.next().unwrap()))
            });
            assert!(errors.next().is_none());
            if matches!(errno, libc::EAGAIN | libc::EBUSY) {
                result.unwrap();
            } else {
                assert!(matches!(result, Err(Error::Io(err)) if err.raw_os_error() == Some(errno)));
                assert!(driver.enter_with(true, |_, _| unreachable!()).is_err());
                assert!(driver.submit().is_err());
            }
        }
    }

    #[test]
    fn fatal_errors_leave_the_unsubmitted_suffix_untouched() {
        for failure in [Ok(0), Err(libc::EIO), Err(libc::EBUSY), Err(libc::EAGAIN)] {
            let mut driver = UringDriver::new(vec![], 2).unwrap();
            driver.queue_wake_poll();
            driver.push_nop(1);
            let result = driver.submit_with(false, None, |_, _| {
                failure.map_err(io::Error::from_raw_os_error)
            });
            assert!(result.is_err());
            let (_tx, rx) = mpsc::channel();
            assert!(
                driver
                    .submit_with(false, None, |_, _| unreachable!())
                    .is_err()
            );
            assert!(driver.enter_with(true, |_, _| unreachable!()).is_err());
            assert!(driver.submit().is_err());
            assert!(driver.submit_or_wait(&rx).is_err());
            assert!(driver.wait_for_progress(None).is_err());
            assert!(driver.wait_for_progress(Some(&rx)).is_err());
            assert_eq!(driver.unsubmitted(), 1);
        }
    }

    #[test]
    fn fresh_batch_arms_before_submit_and_skips_wait_for_a_queued_request() {
        use crate::io::io_task::FileReadTask;

        let mut driver = UringDriver::new(vec![], 2).unwrap();
        let bell = driver.bell();
        let (tx, rx) = mpsc::channel();
        driver.queue_wake_poll();
        driver.push_nop(1);
        bell.notify();
        let mut waits = Vec::new();
        driver
            .submit_with(true, Some(&rx), |ring, wait| {
                waits.push(wait);
                assert!(bell.state.is_waiting());
                // A sender wins the interval between the empty check and enter.
                bell.notify();
                assert!(bell.is_readable());
                ring.submit_and_wait(wait)
            })
            .unwrap();
        assert_eq!(waits, [1]);
        assert!(!bell.state.is_waiting());
        while driver.pop_completion().is_none() {
            driver.wait_for_progress(None).unwrap();
        }
        if driver.wake == WakePoll::Idle {
            driver.queue_wake_poll();
        }
        driver.push_nop(2);
        let _read = FileReadTask::new(
            tx,
            AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
            FilePosition::new(0, 0),
        )
        .unwrap();
        driver
            .submit_with(true, Some(&rx), |ring, wait| {
                assert!(!bell.state.is_waiting());
                assert_eq!(wait, 0);
                ring.submit_and_wait(wait)
            })
            .unwrap();
    }

    #[test]
    fn disconnect_after_empty_prevents_a_fresh_batch_wait() {
        let mut driver = UringDriver::new(vec![], 2).unwrap();
        let (tx, rx) = mpsc::channel();
        driver.queue_wake_poll();
        driver.push_nop(1);
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        drop(tx);
        driver.bell().close();
        driver
            .submit_with(true, Some(&rx), |ring, wait| {
                assert_eq!(wait, 0);
                ring.submit_and_wait(wait)
            })
            .unwrap();
        assert!(!driver.bell.state.prepare_wait(|| rx.is_empty()));
    }

    #[test]
    fn saturated_submit_does_not_wait_with_deferred_completions() {
        for pressure in [None, Some(libc::EAGAIN), Some(libc::EBUSY)] {
            let mut driver = UringDriver::new(vec![], 2).unwrap();
            driver.all_direct_io = true;
            // Model one earlier operation without a CQE. Only the new NOP is in the SQ.
            driver.in_flight = 1;
            driver.push_nop(1);
            driver
                .submit_with(false, None, |ring, wait| {
                    assert_eq!(wait, 0);
                    match pressure {
                        Some(errno) => Err(io::Error::from_raw_os_error(errno)),
                        None => ring.submit_and_wait(wait),
                    }
                })
                .unwrap();
            assert_eq!(driver.unsubmitted(), usize::from(pressure.is_some()));
        }
    }

    #[test]
    fn saturated_submit_waits_for_one_and_retries_after_pressure() {
        for errno in [libc::EAGAIN, libc::EBUSY] {
            let mut driver = UringDriver::new(vec![], 64).unwrap();
            driver.all_direct_io = true;
            for id in 0..63 {
                driver.push_nop(id);
            }
            driver.submit().unwrap();
            driver.push_nop(63);
            let mut waits = Vec::new();
            driver
                .submit_with(true, None, |ring, wait| {
                    waits.push(wait);
                    if waits.len() == 1 {
                        return Err(io::Error::from_raw_os_error(errno));
                    }
                    ring.submit_and_wait(wait)
                })
                .unwrap();
            assert_eq!(waits, [1, 0]);
            let mut tags = Vec::new();
            while tags.len() < 64 {
                driver.wait_for_progress(None).unwrap();
                while let Some(event) = driver.pop_completion() {
                    tags.push(event.user_data);
                }
            }
            tags.sort_unstable();
            assert_eq!(tags, (0..64).collect::<Vec<_>>());
            assert_eq!(driver.available_submission_slots(), 64);
        }
    }

    #[test]
    fn a_wake_poll_alone_cannot_relieve_submission_pressure() {
        for errno in [libc::EAGAIN, libc::EBUSY] {
            let mut driver = UringDriver::new(vec![], 2).unwrap();
            driver.queue_wake_poll();
            driver.submit().unwrap();
            driver.push_nop(1);
            let result =
                driver.submit_with(false, None, |_, _| Err(io::Error::from_raw_os_error(errno)));
            assert!(matches!(result, Err(Error::Io(err)) if err.raw_os_error() == Some(errno)));
            assert_eq!(driver.unsubmitted(), 1);
        }
    }

    #[test]
    fn one_in_flight_wakes_on_submission_and_last_sender_drop() {
        use std::num::NonZeroU32;

        use crate::io::io_task::PageWrite;
        use crate::io::io_worker::IoWorker;

        let (reader, writer) = io::pipe().unwrap();
        let files = vec![
            File::from(OwnedFd::from(reader)).into(),
            tempfile::tempfile().unwrap().into(),
        ];
        let worker = IoWorker::new(NonZeroU32::new(2).unwrap(), files).unwrap();
        // On unwind, close the pipe before the worker joins.
        let release = writer;
        let bell = worker.submission_bell();
        let page = || AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let blocked = worker.read_at(page(), FilePosition::new(0, 0)).unwrap();
        bell.wait_for_parked(true);

        let write = worker
            .write(vec![PageWrite {
                buf: page(),
                at: FilePosition::new(1, 0),
            }])
            .unwrap();
        let (tx, rx) = mpsc::channel();
        let waiter = std::thread::spawn(move || tx.send(pollster::block_on(write)));
        rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        waiter.join().unwrap().unwrap();

        bell.wait_for_parked(true);
        let closer = std::thread::spawn(move || drop(worker));
        // Prove the worker woke from `io_uring_enter`, reaped `WAKE_USER_DATA`, and drained the
        // eventfd while the pipe write end is still open.
        bell.wait_for_drained();
        drop(release);
        closer.join().unwrap();
        assert_eq!(pollster::block_on(blocked).unwrap().1, 0);
    }

    #[test]
    fn one_in_flight_wakes_on_user_completion_with_poll_still_armed() {
        let (reader, writer) = io::pipe().unwrap();
        let mut buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let mut driver =
            UringDriver::new(vec![File::from(OwnedFd::from(reader)).into()], 2).unwrap();
        // Model an interrupted enter before the kernel took the poll. The
        // next submit must take both SQEs and count only the user read.
        driver.queue_wake_poll();
        assert_eq!(driver.unsubmitted(), 0);
        let bell = driver.bell();
        let (_tx, rx) = mpsc::channel();
        let close = std::thread::spawn(move || {
            bell.wait_for_parked(true);
            drop(writer);
        });
        driver
            .push(SubmissionEntry::Read {
                buf_ptr: buf.as_mut_ptr(),
                buf_len: buf.len_u32(),
                at: FilePosition::new(0, 0),
                user_data: 7,
            })
            .unwrap();
        assert_eq!(driver.unsubmitted(), 1);
        driver.submit().unwrap();
        let completion = loop {
            driver.wait_for_progress(Some(&rx)).unwrap();
            if let Some(cqe) = driver.pop_completion() {
                break cqe;
            }
        };
        close.join().unwrap();
        assert_eq!((completion.user_data, completion.result), (7, 0));
        assert!(driver.wake == WakePoll::Armed);
        assert_eq!(driver.available_submission_slots(), 2);
        assert_eq!(driver.unsubmitted(), 0);
    }

    #[test]
    fn a_slot_frees_once_its_completion_is_reaped() {
        let mut driver = UringDriver::new(vec![tempfile::tempfile().unwrap().into()], 1).unwrap();
        assert!(driver.ring.submission().capacity() >= 2);
        let mut buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let read = SubmissionEntry::Read {
            buf_ptr: buf.as_mut_ptr(),
            buf_len: buf.len_u32(),
            at: FilePosition::new(0, 0),
            user_data: 7,
        };
        driver.push(read).unwrap();
        driver.submit().unwrap();
        assert_eq!(driver.available_submission_slots(), 0, "taken, not reaped");
        let completion = loop {
            driver.wait_for_progress(None).unwrap();
            if let Some(cqe) = driver.pop_completion() {
                break cqe;
            }
        };
        assert_eq!(completion.user_data, 7);
        assert_eq!(driver.available_submission_slots(), 1);
    }

    #[test]
    fn non_power_of_two_queue_depth_caps_available_slots_below_rounded_ring_capacity() {
        let mut driver = UringDriver::new(vec![tempfile::tempfile().unwrap().into()], 65).unwrap();
        assert!(driver.ring.submission().capacity() >= 128);
        assert_eq!(driver.available_submission_slots(), 65);
    }

    #[test]
    fn writes_in_a_batch_submit_independently_across_files() {
        let first_file = tempfile::NamedTempFile::new().unwrap();
        let second_file = tempfile::NamedTempFile::new().unwrap();
        let read_only = File::open(first_file.path()).unwrap().into();
        let read_write = File::options()
            .read(true)
            .write(true)
            .open(second_file.path())
            .unwrap()
            .into();
        let mut driver = UringDriver::new(vec![read_only, read_write], 4).unwrap();
        let mut first = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        first.as_mut_slice()[..5].copy_from_slice(b"first");
        let mut second = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        second.as_mut_slice()[..6].copy_from_slice(b"second");

        driver
            .push(SubmissionEntry::Write {
                buf_ptr: first.as_ptr(),
                buf_len: first.len_u32(),
                at: FilePosition::new(0, 0),
                user_data: 1,
            })
            .unwrap();
        driver
            .push(SubmissionEntry::Write {
                buf_ptr: second.as_ptr(),
                buf_len: second.len_u32(),
                at: FilePosition::new(1, 0),
                user_data: 2,
            })
            .unwrap();
        driver.submit().unwrap();

        // Collect every completion before asserting so an unwind cannot drop an in-flight buffer.
        let mut completions = Vec::new();
        while completions.len() < 2 {
            driver.wait_for_progress(None).unwrap();
            if let Some(cqe) = driver.pop_completion() {
                completions.push((cqe.user_data, cqe.result));
            }
        }
        completions.sort_unstable_by_key(|&(user_data, _)| user_data);
        assert_eq!(completions[0], (1, -libc::EBADF));
        assert_eq!(completions[1], (2, second.len_u32() as i32));
        assert_eq!(driver.available_submission_slots(), 4);

        let mut read_back = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        driver
            .push(SubmissionEntry::Read {
                buf_ptr: read_back.as_mut_ptr(),
                buf_len: read_back.len_u32(),
                at: FilePosition::new(1, 0),
                user_data: 3,
            })
            .unwrap();
        driver.submit().unwrap();
        let completion = loop {
            driver.wait_for_progress(None).unwrap();
            if let Some(event) = driver.pop_completion() {
                break event;
            }
        };
        assert_eq!(completion.user_data, 3);
        assert_eq!(completion.result, read_back.len_u32() as i32);
        assert_eq!(&read_back.as_slice()[..6], b"second");
    }

    #[test]
    fn progress_flushes_completions_without_submitting_queued_sqes() {
        use std::io::Write;

        let (_tx, rx) = mpsc::channel();
        for request_rx in [None, Some(&rx)] {
            let (reader, mut write_end) = io::pipe().unwrap();
            let read_end = File::from(OwnedFd::from(reader));
            let mut driver = UringDriver::new(
                vec![read_end.into(), tempfile::tempfile().unwrap().into()],
                4,
            )
            .unwrap();
            let mut first = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            let mut second = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();

            driver
                .push(SubmissionEntry::Read {
                    buf_ptr: first.as_mut_ptr(),
                    buf_len: first.len_u32(),
                    at: FilePosition::new(0, 0),
                    user_data: 1,
                })
                .unwrap();
            driver.submit().unwrap();
            let unsubmitted_after_first = driver.unsubmitted();

            // Queue a second entry on a regular file without submitting it, as after a failed `submit()`.
            driver
                .push(SubmissionEntry::Read {
                    buf_ptr: second.as_mut_ptr(),
                    buf_len: second.len_u32(),
                    at: FilePosition::new(1, 0),
                    user_data: 2,
                })
                .unwrap();
            let unsubmitted_with_queued = driver.unsubmitted();

            // Writing to the pipe arms `IORING_SQ_TASKRUN` under `DEFER_TASKRUN` without completing inline.
            let write_result = write_end.write_all(b"hi");
            drop(write_end);

            let first_cqe = loop {
                driver.wait_for_progress(request_rx).unwrap();
                if let Some(cqe) = driver.pop_completion() {
                    break cqe;
                }
            };
            let unsubmitted_after_flush = driver.unsubmitted();
            let premature_second = driver.pop_completion();

            // Submit and reap any remaining entry before asserting so an unwind cannot drop an in-flight buffer.
            let second_cqe = match premature_second {
                Some(cqe) => cqe,
                None => {
                    driver.submit().unwrap();
                    loop {
                        driver.wait_for_progress(None).unwrap();
                        if let Some(cqe) = driver.pop_completion() {
                            break cqe;
                        }
                    }
                }
            };

            write_result.unwrap();
            assert_eq!(unsubmitted_after_first, 0);
            assert_eq!(unsubmitted_with_queued, 1);
            assert_eq!(first_cqe.user_data, 1);
            assert_eq!(first_cqe.result, 2);
            assert_eq!(&first.as_slice()[..2], b"hi");
            assert_eq!(
                unsubmitted_after_flush, 1,
                "progress flush must not submit queued SQEs"
            );
            assert!(premature_second.is_none());
            assert_eq!(second_cqe.user_data, 2);
            assert_eq!(second_cqe.result, 0);
            assert_eq!(driver.available_submission_slots(), 4);
        }
    }

    #[test]
    fn dropping_worker_releases_file_locks_immediately() {
        use std::num::NonZeroU32;

        use crate::io::file_system::FileSystem;
        use crate::io::io_task::PageWrite;
        use crate::io::io_worker::IoWorker;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("locked.cache");
        let fs = FileSystem::default();

        for iteration in 0..32u8 {
            let file = fs.open_cache_file(&path, false).unwrap();
            file.try_lock().expect("lock must be free after drop");
            let worker = IoWorker::new(NonZeroU32::new(4).unwrap(), vec![file]).unwrap();

            let mut write_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            write_buf.as_mut_slice()[0] = iteration;
            pollster::block_on(
                worker
                    .write(vec![PageWrite {
                        buf: write_buf,
                        at: FilePosition::new(0, 0),
                    }])
                    .unwrap(),
            )
            .unwrap();

            let read_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            let read_buf =
                pollster::block_on(worker.read_exact_at(read_buf, FilePosition::new(0, 0)))
                    .unwrap();
            assert_eq!(read_buf.as_slice()[0], iteration);
            drop(worker);
        }
    }

    #[test]
    fn dropping_uring_driver_keeps_shared_file_lock_while_clone_lives() {
        use crate::io::file_system::FileSystem;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared-lock.cache");
        let fs = FileSystem::default();

        let file = fs.open_cache_file(&path, false).unwrap();
        file.try_lock().unwrap();
        let headroom_clone = file.try_clone().unwrap();

        let driver = UringDriver::new(vec![file], 4).unwrap();
        drop(driver);

        let probe = fs.open_existing(&path, true).unwrap();
        assert!(
            matches!(probe.try_lock(), Err(Error::Busy)),
            "dropping UringDriver must not unlock a file still held by a live cache owner"
        );

        headroom_clone.unlock().unwrap();
        drop(headroom_clone);
        probe
            .try_lock()
            .expect("lock releases once the remaining owner descriptor unlocks and closes");
    }
}
