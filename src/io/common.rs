use std::collections::HashMap;

use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::{Error, Result};
use crate::io::sync::mpsc;

use super::io_task::{
    FilePosition, PageWrite, PendingReadCompletion, PendingWriteCompletion, WorkerRequest,
};

fn worker_failed_error(message: impl Into<String>) -> Error {
    Error::Io(std::io::Error::other(message.into()))
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct CompletionEvent {
    pub(crate) user_data: u64,
    pub(crate) result: i32,
}

fn decode_cqe_result(result: i32) -> Result<usize> {
    if result < 0 {
        return Err(Error::Io(std::io::Error::from_raw_os_error(-result)));
    }
    Ok(result as usize)
}

#[cfg(feature = "simulation")]
pub(crate) struct DeferredCompletion(DeferredCompletionKind);

#[cfg(feature = "simulation")]
enum DeferredCompletionKind {
    Inflight(InflightRequest),
    InflightError(InflightRequest, Error),
    RequestError(WorkerRequest, Error),
}

#[cfg(feature = "simulation")]
impl DeferredCompletion {
    pub(crate) fn complete(self) {
        match self.0 {
            DeferredCompletionKind::Inflight(request) => request.complete(),
            DeferredCompletionKind::InflightError(request, err) => request.complete_with_error(err),
            DeferredCompletionKind::RequestError(request, err) => request.fail(err),
        }
    }
}

enum CompletionSink<'a> {
    Immediate(std::marker::PhantomData<&'a ()>),
    #[cfg(feature = "simulation")]
    Deferred(&'a mut Vec<DeferredCompletion>),
}

impl CompletionSink<'_> {
    fn immediate() -> Self {
        Self::Immediate(std::marker::PhantomData)
    }

    fn complete_inflight(&mut self, request: InflightRequest) {
        match self {
            Self::Immediate(_) => request.complete(),
            #[cfg(feature = "simulation")]
            Self::Deferred(out) => out.push(DeferredCompletion(DeferredCompletionKind::Inflight(
                request,
            ))),
        }
    }

    fn fail_inflight(&mut self, request: InflightRequest, err: Error) {
        match self {
            Self::Immediate(_) => request.complete_with_error(err),
            #[cfg(feature = "simulation")]
            Self::Deferred(out) => out.push(DeferredCompletion(
                DeferredCompletionKind::InflightError(request, err),
            )),
        }
    }

    fn fail_request(&mut self, request: WorkerRequest, err: Error) {
        match self {
            Self::Immediate(_) => request.fail(err),
            #[cfg(feature = "simulation")]
            Self::Deferred(out) => out.push(DeferredCompletion(
                DeferredCompletionKind::RequestError(request, err),
            )),
        }
    }
}

type RequestId = u32;

struct InflightRequest {
    remaining: usize,
    error: Option<Error>,
    kind: InflightRequestKind,
}

enum InflightRequestKind {
    Read {
        buf: Option<AlignedBuf>,
        completion: PendingReadCompletion,
        result: Option<usize>,
    },
    Write {
        pages: Vec<PageWrite>,
        completion: PendingWriteCompletion,
    },
}

impl InflightRequest {
    /// Buffers not handed back drop before the caller wakes, so what they held (a write's chunks)
    /// is free once its future is ready.
    fn complete(self) {
        match self.kind {
            InflightRequestKind::Read {
                buf,
                completion,
                result,
            } => match self.error {
                Some(err) => {
                    drop(buf);
                    completion.complete(Err(err));
                }
                None => completion.complete(Ok((
                    buf.expect("read buffer missing at completion"),
                    result.expect("read result missing at completion"),
                ))),
            },
            InflightRequestKind::Write { pages, completion } => {
                drop(pages);
                match self.error {
                    Some(err) => completion.complete(Err(err)),
                    None => completion.complete(Ok(())),
                }
            }
        }
    }

    fn complete_with_error(self, err: Error) {
        match self.kind {
            InflightRequestKind::Read {
                buf, completion, ..
            } => {
                drop(buf);
                completion.complete(Err(err));
            }
            InflightRequestKind::Write { pages, completion } => {
                drop(pages);
                completion.complete(Err(err));
            }
        }
    }
}

fn encode_user_data(request_id: RequestId, op_index: usize) -> u64 {
    ((request_id as u64) << 32) | (op_index as u32 as u64)
}

fn decode_user_data(user_data: u64) -> (RequestId, usize) {
    ((user_data >> 32) as RequestId, user_data as u32 as usize)
}

pub(crate) enum SubmissionEntry {
    Read {
        buf_ptr: *mut u8,
        buf_len: u32,
        at: FilePosition,
        user_data: u64,
    },
    Write {
        buf_ptr: *const u8,
        buf_len: u32,
        at: FilePosition,
        user_data: u64,
    },
}

#[cfg(feature = "simulation")]
impl SubmissionEntry {
    pub(crate) fn position(&self) -> FilePosition {
        match *self {
            Self::Read { at, .. } | Self::Write { at, .. } => at,
        }
    }

    pub(crate) fn user_data(&self) -> u64 {
        match *self {
            Self::Read { user_data, .. } | Self::Write { user_data, .. } => user_data,
        }
    }
}

unsafe impl Send for SubmissionEntry {}

pub(crate) trait IoDriver {
    fn available_submission_slots(&mut self) -> usize;
    fn push(&mut self, entry: SubmissionEntry) -> Result<()>;
    #[cfg(feature = "simulation")]
    fn push_with_seq(&mut self, entry: SubmissionEntry, _submission_seq: u64) -> Result<()> {
        self.push(entry)
    }
    fn submit(&mut self) -> Result<()>;
    /// Pushed entries the kernel hasn't taken: after a failed `submit` they never run.
    fn unsubmitted(&mut self) -> usize;
    fn pop_completion(&mut self) -> Option<CompletionEvent>;
    /// Returning early is fine: the loop checks requests and completions, then waits again.
    fn wait_for_progress(&mut self, request_rx: &mpsc::Receiver<WorkerRequest>);
}

pub(crate) struct BackendLoop<D: IoDriver> {
    receiver: mpsc::Receiver<WorkerRequest>,
    driver: D,
    queue_depth: usize,
    pending_request: Option<WorkerRequest>,
    inflight_requests: HashMap<RequestId, InflightRequest>,
    next_request_id: RequestId,
}

impl<D: IoDriver> BackendLoop<D> {
    pub(crate) fn new(queue_depth: usize, rx: mpsc::Receiver<WorkerRequest>, driver: D) -> Self {
        Self {
            receiver: rx,
            driver,
            queue_depth,
            pending_request: None,
            inflight_requests: HashMap::new(),
            next_request_id: 0,
        }
    }

    #[cfg(any(unix, test, all(feature = "shuttle", t4_simulated)))]
    pub(crate) fn run(mut self) {
        loop {
            self.poll_completions();

            let disconnected = match self.submit_requests() {
                Ok(disconnected) => disconnected,
                Err(err) => {
                    self.fail_all(err);
                    return;
                }
            };
            if disconnected {
                self.finish_in_flight();
                return;
            }

            if self.inflight_requests.is_empty() && self.pending_request.is_none() {
                match self.receiver.recv() {
                    Ok(request) => self.pending_request = Some(request),
                    Err(_) => return,
                }
            } else {
                self.driver.wait_for_progress(&self.receiver);
            }
        }
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn driver(&self) -> &D {
        &self.driver
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn driver_mut(&mut self) -> &mut D {
        &mut self.driver
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn total_pending_ops(&self) -> usize {
        self.operations_in_flight()
            + self
                .pending_request
                .as_ref()
                .map_or(0, WorkerRequest::op_count)
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn intake_submissions(&mut self, deferred: &mut Vec<DeferredCompletion>) -> usize {
        let mut sink = CompletionSink::Deferred(deferred);
        match self.submit_requests_with(&mut sink) {
            Ok((_disconnected, popped)) => popped,
            Err(err) => {
                self.fail_all_with(err, &mut sink);
                0
            }
        }
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn poll_ready_completions(&mut self, deferred: &mut Vec<DeferredCompletion>) {
        self.poll_completions_with(&mut CompletionSink::Deferred(deferred));
    }

    /// The loop returns only after this, so no buffer the kernel still fills is freed, no caller
    /// waits forever, and no file closes under an operation.
    #[cfg(any(unix, test, all(feature = "shuttle", t4_simulated)))]
    fn finish_in_flight(&mut self) {
        while !self.inflight_requests.is_empty() {
            self.driver.wait_for_progress(&self.receiver);
            self.poll_completions();
        }
    }

    #[cfg(any(unix, test, all(feature = "shuttle", t4_simulated)))]
    fn submit_requests(&mut self) -> Result<bool> {
        self.submit_requests_with(&mut CompletionSink::immediate())
            .map(|(disconnected, _)| disconnected)
    }

    fn submit_requests_with(&mut self, sink: &mut CompletionSink<'_>) -> Result<(bool, usize)> {
        let mut disconnected = false;
        let mut submitted_any = false;
        let mut popped_ops = 0usize;

        loop {
            let request = match self.pending_request.take() {
                Some(request) => request,
                None => match self.receiver.try_recv() {
                    Ok(request) => {
                        popped_ops += request.op_count();
                        request
                    }
                    Err(mpsc::TryRecvError::Empty) => break,
                    Err(mpsc::TryRecvError::Disconnected) => {
                        disconnected = true;
                        break;
                    }
                },
            };
            let op_count = request.op_count();
            assert!(op_count > 0, "request has no operations");
            if op_count > self.queue_depth {
                sink.fail_request(
                    request,
                    Error::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!(
                            "request needs {op_count} SQEs, queue depth is {}",
                            self.queue_depth
                        ),
                    )),
                );
                continue;
            }
            if self.driver.available_submission_slots() < op_count {
                self.pending_request = Some(request);
                break;
            }
            if self.submit_request(request, sink)? {
                submitted_any = true;
            }
        }

        if submitted_any {
            self.driver.submit()?;
        }

        Ok((disconnected, popped_ops))
    }

    fn submit_request(
        &mut self,
        request: WorkerRequest,
        sink: &mut CompletionSink<'_>,
    ) -> Result<bool> {
        let request_id = self.allocate_request_id();
        match request {
            WorkerRequest::Read {
                buf,
                at,
                completion,
                #[cfg(feature = "simulation")]
                submission_seq,
            } => {
                self.inflight_requests.insert(
                    request_id,
                    InflightRequest {
                        remaining: 1,
                        error: None,
                        kind: InflightRequestKind::Read {
                            buf: Some(buf),
                            completion,
                            result: None,
                        },
                    },
                );

                let push_result = {
                    let request = self
                        .inflight_requests
                        .get_mut(&request_id)
                        .expect("read request missing after insert");
                    let InflightRequestKind::Read { buf, .. } = &mut request.kind else {
                        unreachable!("request kind changed while submitting read");
                    };
                    let buf = buf.as_mut().expect("read buffer missing while submitting");
                    let entry = SubmissionEntry::Read {
                        buf_ptr: buf.as_mut_ptr(),
                        buf_len: buf.len_u32(),
                        at,
                        user_data: encode_user_data(request_id, 0),
                    };
                    #[cfg(feature = "simulation")]
                    {
                        self.driver.push_with_seq(entry, submission_seq)
                    }
                    #[cfg(not(feature = "simulation"))]
                    {
                        self.driver.push(entry)
                    }
                };
                self.finish_single_submit(request_id, push_result, sink)
            }
            WorkerRequest::Write {
                writes,
                completion,
                #[cfg(feature = "simulation")]
                submission_seq,
            } => {
                let page_count = writes.len();
                self.inflight_requests.insert(
                    request_id,
                    InflightRequest {
                        remaining: page_count,
                        error: None,
                        kind: InflightRequestKind::Write {
                            pages: writes,
                            completion,
                        },
                    },
                );

                let mut submitted_pages = 0;
                for index in 0..page_count {
                    let push_result = {
                        let request = self
                            .inflight_requests
                            .get(&request_id)
                            .expect("write request missing after insert");
                        let InflightRequestKind::Write { pages, .. } = &request.kind else {
                            unreachable!("request kind changed while submitting write");
                        };
                        let page = pages
                            .get(index)
                            .expect("write page missing while submitting");
                        let entry = SubmissionEntry::Write {
                            buf_ptr: page.buf.as_ptr(),
                            buf_len: page.buf.len_u32(),
                            at: page.at,
                            user_data: encode_user_data(request_id, index),
                        };
                        #[cfg(feature = "simulation")]
                        {
                            let seq = if submission_seq != 0 {
                                submission_seq.wrapping_add(index as u64)
                            } else {
                                0
                            };
                            self.driver.push_with_seq(entry, seq)
                        }
                        #[cfg(not(feature = "simulation"))]
                        {
                            self.driver.push(entry)
                        }
                    };

                    match push_result {
                        Ok(()) => submitted_pages += 1,
                        Err(err) => {
                            self.handle_write_submit_error(request_id, submitted_pages, err, sink);
                            return Ok(submitted_pages > 0);
                        }
                    }
                }

                Ok(true)
            }
        }
    }

    #[cfg(any(unix, test, all(feature = "shuttle", t4_simulated)))]
    fn poll_completions(&mut self) {
        self.poll_completions_with(&mut CompletionSink::immediate());
    }

    fn poll_completions_with(&mut self, sink: &mut CompletionSink<'_>) {
        while let Some(cqe) = self.driver.pop_completion() {
            let (request_id, op_index) = decode_user_data(cqe.user_data);

            let Some(request) = self.inflight_requests.get_mut(&request_id) else {
                debug_assert!(false, "missing inflight request for cqe {}", cqe.user_data);
                continue;
            };

            match &mut request.kind {
                InflightRequestKind::Read { result, .. } => {
                    debug_assert_eq!(op_index, 0, "read request should only have op 0");
                    match decode_cqe_result(cqe.result) {
                        Ok(n) => *result = Some(n),
                        Err(err) if request.error.is_none() => request.error = Some(err),
                        Err(_) => {}
                    }
                }
                InflightRequestKind::Write { pages, .. } => {
                    let Some(page) = pages.get(op_index) else {
                        debug_assert!(false, "write page index out of range: {}", op_index);
                        continue;
                    };
                    let expected = page.buf.len();
                    let result = decode_cqe_result(cqe.result).and_then(|n| {
                        if n == expected {
                            Ok(())
                        } else {
                            Err(Error::Io(std::io::Error::new(
                                std::io::ErrorKind::WriteZero,
                                format!("short write: expected {expected}, got {n}"),
                            )))
                        }
                    });
                    if let Err(err) = result
                        && request.error.is_none()
                    {
                        request.error = Some(err);
                    }
                }
            }

            if request.remaining > 0 {
                request.remaining -= 1;
            }
            if request.remaining == 0 {
                let request = self
                    .inflight_requests
                    .remove(&request_id)
                    .expect("inflight request missing at completion");
                sink.complete_inflight(request);
            }
        }
    }

    /// Waits for the operations the kernel took first: they still use their buffers. Only the
    /// untaken ones, which nothing will fill, fail at once.
    #[cfg(any(unix, test, all(feature = "shuttle", t4_simulated)))]
    fn fail_all(&mut self, err: Error) {
        self.fail_all_with(err, &mut CompletionSink::immediate());
    }

    fn fail_all_with(&mut self, err: Error, sink: &mut CompletionSink<'_>) {
        let msg = format!("io worker failed: {err}");
        self.drain_submitted_with(sink);
        self.fail_remaining_with(&msg, sink);
    }

    fn fail_remaining_with(&mut self, msg: &str, sink: &mut CompletionSink<'_>) {
        let inflight: Vec<_> = self
            .inflight_requests
            .drain()
            .map(|(_, request)| request)
            .collect();
        let pending = self.pending_request.take();
        let mut queued = Vec::new();
        while let Ok(request) = self.receiver.try_recv() {
            queued.push(request);
        }
        for request in inflight {
            sink.fail_inflight(request, worker_failed_error(msg));
        }
        if let Some(request) = pending {
            sink.fail_request(request, worker_failed_error(msg));
        }
        for request in queued {
            sink.fail_request(request, worker_failed_error(msg));
        }
    }

    /// Waits for every kernel-taken operation so `inflight_requests` never drops `AlignedBuf` /
    /// `OutputMemory` pages while kernel DMA still accesses them.
    fn drain_submitted(&mut self) {
        self.drain_submitted_with(&mut CompletionSink::immediate());
    }

    fn drain_submitted_with(&mut self, sink: &mut CompletionSink<'_>) {
        if self.inflight_requests.is_empty() {
            return;
        }
        let untaken = self.driver.unsubmitted();
        while self.operations_in_flight() > untaken {
            self.driver.wait_for_progress(&self.receiver);
            self.poll_completions_with(sink);
        }
    }

    /// Taken by the kernel or not.
    fn operations_in_flight(&self) -> usize {
        self.inflight_requests
            .values()
            .map(|request| request.remaining)
            .sum()
    }

    fn finish_single_submit(
        &mut self,
        request_id: RequestId,
        push_result: Result<()>,
        sink: &mut CompletionSink<'_>,
    ) -> Result<bool> {
        match push_result {
            Ok(()) => Ok(true),
            Err(err) => {
                let request = self
                    .inflight_requests
                    .remove(&request_id)
                    .expect("request missing after failed submit");
                sink.fail_inflight(request, err);
                Ok(false)
            }
        }
    }

    fn handle_write_submit_error(
        &mut self,
        request_id: RequestId,
        submitted_pages: usize,
        err: Error,
        sink: &mut CompletionSink<'_>,
    ) {
        if submitted_pages == 0 {
            let request = self
                .inflight_requests
                .remove(&request_id)
                .expect("write request missing after failed first submit");
            sink.fail_inflight(request, err);
            return;
        }

        let request = self
            .inflight_requests
            .get_mut(&request_id)
            .expect("write request missing after partial submit");
        request.remaining = submitted_pages;
        if request.error.is_none() {
            request.error = Some(err);
        }
    }

    fn allocate_request_id(&mut self) -> RequestId {
        loop {
            self.next_request_id = self.next_request_id.wrapping_add(1);
            if !self.inflight_requests.contains_key(&self.next_request_id) {
                return self.next_request_id;
            }
        }
    }
}

#[cfg(feature = "simulation")]
impl BackendLoop<crate::sim::SimDriver> {
    /// Discards all unexecuted driver ops and collects pending, in-flight, and channel-queued
    /// requests as deferred error completions in deterministic `submission_seq` order without
    /// invoking wakers or dropping buffers yet.
    pub(crate) fn abort_all(&mut self, err: Error, deferred: &mut Vec<DeferredCompletion>) {
        let msg = format!("io worker aborted: {err}");
        let mut sink = CompletionSink::Deferred(deferred);
        for user_data in self.driver.discard_all() {
            let (request_id, _) = decode_user_data(user_data);
            if let Some(request) = self.inflight_requests.remove(&request_id) {
                sink.fail_inflight(request, worker_failed_error(&msg));
            }
        }
        self.fail_remaining_with(&msg, &mut sink);
    }
}

impl<D: IoDriver> Drop for BackendLoop<D> {
    fn drop(&mut self) {
        // Drain kernel-taken DMA operations first; remaining `pending_request`, unsubmitted
        // `inflight_requests`, and any queued `receiver` items then drop their `PendingCompletion`
        // guards and report disconnection automatically.
        self.drain_submitted();
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        {
            let queued: Vec<_> = std::iter::from_fn(|| self.receiver.try_recv().ok()).collect();
            drop(queued);
        }
    }
}

#[cfg(test)]
mod drop_and_waker_tests {
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc as StdArc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use super::*;
    use crate::PAGE_SIZE_NZ_U32;
    use crate::io::io_task::FileReadTask;

    struct PanickingWaker(AtomicBool);

    impl Wake for PanickingWaker {
        fn wake(self: StdArc<Self>) {
            self.0.store(true, Ordering::Release);
            panic!("foreign waker panicked");
        }
    }

    struct FlagWaker(AtomicBool);

    impl Wake for FlagWaker {
        fn wake(self: StdArc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }

    struct DropTracker {
        _buf: std::sync::Mutex<AlignedBuf>,
        dropped: StdArc<AtomicBool>,
    }

    impl Drop for DropTracker {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    fn tracked_buf(dropped: StdArc<AtomicBool>) -> AlignedBuf {
        let mut backing = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let ptr = std::ptr::NonNull::new(backing.as_mut_ptr()).unwrap();
        let keeper = StdArc::new(DropTracker {
            _buf: std::sync::Mutex::new(backing),
            dropped,
        });
        // SAFETY: `ptr` points to `PAGE_SIZE_NZ_U32` page-aligned bytes owned by `keeper` for its
        // lifetime.
        unsafe { AlignedBuf::lent(ptr, PAGE_SIZE_NZ_U32, keeper) }
    }

    struct PanickingWakerDriver {
        taken: VecDeque<(u64, u32)>,
        completed: VecDeque<CompletionEvent>,
    }

    impl IoDriver for PanickingWakerDriver {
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

    #[test]
    fn panicking_waker_does_not_kill_worker_or_drop_other_inflight_requests() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let (tx, rx) = mpsc::channel();
            let first_dropped = StdArc::new(AtomicBool::new(false));
            let second_dropped = StdArc::new(AtomicBool::new(false));

            let mut first = FileReadTask::new(
                tx.clone(),
                tracked_buf(StdArc::clone(&first_dropped)),
                FilePosition::new(0, 0),
            )
            .unwrap();
            let mut second = FileReadTask::new(
                tx.clone(),
                tracked_buf(StdArc::clone(&second_dropped)),
                FilePosition::new(0, 4096),
            )
            .unwrap();
            drop(tx);

            let panic_waker = StdArc::new(PanickingWaker(AtomicBool::new(false)));
            let ok_waker = StdArc::new(FlagWaker(AtomicBool::new(false)));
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

            let driver = PanickingWakerDriver {
                taken: VecDeque::new(),
                completed: VecDeque::new(),
            };
            BackendLoop::new(8, rx, driver).run();

            assert!(panic_waker.0.load(Ordering::Acquire));
            assert!(ok_waker.0.load(Ordering::Acquire));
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
                tracked_buf(StdArc::clone(&taken_dropped)),
                FilePosition::new(0, 0),
            )
            .unwrap();
            let mut untaken = FileReadTask::new(
                tx.clone(),
                tracked_buf(StdArc::clone(&untaken_dropped)),
                FilePosition::new(0, 4096),
            )
            .unwrap();
            let mut pending = FileReadTask::new(
                tx.clone(),
                tracked_buf(StdArc::clone(&pending_dropped)),
                FilePosition::new(0, 8192),
            )
            .unwrap();
            let mut queued = FileReadTask::new(
                tx.clone(),
                tracked_buf(StdArc::clone(&queued_dropped)),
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
}

#[cfg(all(test, feature = "shuttle"))]
mod tests {
    use crate::io::sync::{Arc, Mutex};
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Waker};

    use shuttle::future::block_on;

    use super::*;
    use crate::PAGE_SIZE_NZ_U32;
    use crate::io::io_task::FileReadTask;

    #[derive(Default)]
    struct ScriptedKernel {
        queued: Vec<(u64, u32)>,
        taken: Vec<(u64, u32)>,
        completed: VecDeque<CompletionEvent>,
        fail_next_submit: bool,
        failed: bool,
        waited_after_failure: bool,
    }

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

        /// No deadline: shuttle fails a schedule that stalls here.
        fn wait_until(&self, _what: &str, done: impl Fn(&ScriptedKernel) -> bool) {
            while !self.with(|kernel| done(kernel)) {
                crate::io::sync::thread::yield_now();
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
                    kernel.failed = true;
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

        fn wait_for_progress(&mut self, _request_rx: &mpsc::Receiver<WorkerRequest>) {
            self.0
                .with(|kernel| kernel.waited_after_failure |= kernel.failed);
            crate::io::sync::thread::yield_now();
        }
    }

    #[test]
    fn a_failed_submit_waits_for_what_the_kernel_took() {
        crate::io::test_schedule::TestSchedule::check(|| {
            let script = Script::default();
            let (tx, rx) = mpsc::channel();
            let driver = ScriptedDriver(script.clone());
            let backend =
                crate::io::sync::thread::spawn(move || BackendLoop::new(8, rx, driver).run());
            let page = || AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();

            let mut taken = FileReadTask::new(tx.clone(), page(), FilePosition::new(0, 0)).unwrap();
            script.wait_until("the kernel takes the first read", |kernel| {
                kernel.taken.len() == 1
            });
            script.with(|kernel| kernel.fail_next_submit = true);
            let untaken =
                FileReadTask::new(tx.clone(), page(), FilePosition::new(0, 4096)).unwrap();

            // The loop has handled the failure once it waits on the kernel or returns.
            while !script.with(|kernel| kernel.waited_after_failure) {
                crate::io::sync::thread::yield_now();
            }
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
            crate::io::sync::thread::spawn(move || {
                failed_tx.send(block_on(untaken).is_err()).unwrap()
            });
            let failed = failed_rx.recv().expect("the read never taken is answered");
            assert!(failed, "a read never taken fails");
            drop(tx);
            backend.join().unwrap();
        });
    }
}
