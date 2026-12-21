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

#[cfg(any(
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
impl CompletionEvent {
    /// Maps an `io::ErrorKind` to a platform raw OS error code suitable for CQE encoding.
    pub(crate) fn raw_os_error(kind: std::io::ErrorKind) -> i32 {
        #[cfg(unix)]
        {
            match kind {
                std::io::ErrorKind::NotFound => libc::ENOENT,
                std::io::ErrorKind::PermissionDenied => libc::EACCES,
                std::io::ErrorKind::AlreadyExists => libc::EEXIST,
                std::io::ErrorKind::WouldBlock => libc::EAGAIN,
                std::io::ErrorKind::InvalidInput => libc::EINVAL,
                std::io::ErrorKind::TimedOut => libc::ETIMEDOUT,
                std::io::ErrorKind::Interrupted => libc::EINTR,
                std::io::ErrorKind::BrokenPipe => libc::EPIPE,
                std::io::ErrorKind::StorageFull => libc::ENOSPC,
                std::io::ErrorKind::Unsupported => libc::ENOTSUP,
                _ => libc::EIO,
            }
        }
        #[cfg(windows)]
        {
            match kind {
                std::io::ErrorKind::NotFound => 2,         // ERROR_FILE_NOT_FOUND
                std::io::ErrorKind::PermissionDenied => 5, // ERROR_ACCESS_DENIED
                std::io::ErrorKind::AlreadyExists => 183,  // ERROR_ALREADY_EXISTS
                std::io::ErrorKind::InvalidInput => 87,    // ERROR_INVALID_PARAMETER
                std::io::ErrorKind::BrokenPipe => 109,     // ERROR_BROKEN_PIPE
                std::io::ErrorKind::StorageFull => 112,    // ERROR_DISK_FULL
                _ => 1117,                                 // ERROR_IO_DEVICE
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = kind;
            5
        }
    }

    pub(crate) fn encode_io_result(result: std::io::Result<usize>) -> i32 {
        match result {
            Ok(len) => len as i32,
            Err(err) => -err
                .raw_os_error()
                .unwrap_or_else(|| Self::raw_os_error(err.kind())),
        }
    }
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

#[cfg(any(
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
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

    /// Executes this submission against an in-memory simulated file.
    ///
    /// # Safety
    ///
    /// `BackendLoop` must keep `buf_ptr` valid for `buf_len` bytes until the resulting
    /// completion is reaped.
    pub(crate) unsafe fn execute_in_memory(
        &self,
        file: &crate::io::file_system::SimOpenFile,
        max_read_bytes: Option<usize>,
    ) -> std::io::Result<usize> {
        match *self {
            Self::Read {
                buf_ptr,
                buf_len,
                at,
                ..
            } => {
                // SAFETY: caller guarantees `buf_ptr` is valid for `buf_len` writable bytes;
                // `MaybeUninit<u8>` allows uninitialized bytes in the lent output buffer.
                let buf = unsafe {
                    std::slice::from_raw_parts_mut(
                        buf_ptr.cast::<std::mem::MaybeUninit<u8>>(),
                        buf_len as usize,
                    )
                };
                file.read_at_uninit_capped(buf, at.offset(), max_read_bytes.unwrap_or(buf.len()))
            }
            Self::Write {
                buf_ptr,
                buf_len,
                at,
                ..
            } => {
                // SAFETY: caller guarantees `buf_ptr` is valid for `buf_len` readable bytes.
                let bytes = unsafe { std::slice::from_raw_parts(buf_ptr, buf_len as usize) };
                file.write_at(bytes, at.offset())
            }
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

    struct TestWaker {
        woke: AtomicBool,
        should_panic: bool,
    }

    impl TestWaker {
        fn arm(task: &mut FileReadTask, should_panic: bool) -> StdArc<Self> {
            let state = StdArc::new(Self {
                woke: AtomicBool::new(false),
                should_panic,
            });
            let waker = Waker::from(StdArc::clone(&state));
            assert!(
                Pin::new(task)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            state
        }
    }

    impl Wake for TestWaker {
        fn wake(self: StdArc<Self>) {
            self.woke.store(true, Ordering::Release);
            if self.should_panic {
                panic!("foreign waker panicked");
            }
        }
    }

    #[derive(Default)]
    struct StubIoDriver {
        batch_limit: usize,
        panic_on_submit: Option<usize>,
        submits: usize,
        queued: Vec<(u64, u32)>,
        taken: VecDeque<(u64, u32)>,
        completed: VecDeque<CompletionEvent>,
    }

    impl IoDriver for StubIoDriver {
        fn available_submission_slots(&mut self) -> usize {
            self.batch_limit.saturating_sub(self.queued.len())
        }

        fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
            let SubmissionEntry::Read {
                buf_len, user_data, ..
            } = entry
            else {
                unreachable!("stub driver only accepts reads");
            };
            self.queued.push((user_data, buf_len));
            Ok(())
        }

        fn submit(&mut self) -> Result<()> {
            self.submits += 1;
            if self.panic_on_submit == Some(self.submits) {
                panic!("unexpected driver panic during submit");
            }
            self.taken.extend(self.queued.drain(..));
            Ok(())
        }

        fn unsubmitted(&mut self) -> usize {
            self.queued.len()
        }

        fn pop_completion(&mut self) -> Option<CompletionEvent> {
            self.completed.pop_front()
        }

        fn wait_for_progress(&mut self, _request_rx: &mpsc::Receiver<WorkerRequest>) {
            if self.panic_on_submit.is_some_and(|n| self.submits < n) {
                return;
            }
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
            let page = || AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            let mut first = FileReadTask::new(tx.clone(), page(), FilePosition::new(0, 0)).unwrap();
            let mut second = FileReadTask::new(tx, page(), FilePosition::new(0, 4096)).unwrap();
            let panic_waker = TestWaker::arm(&mut first, true);
            let ok_waker = TestWaker::arm(&mut second, false);

            let driver = StubIoDriver {
                batch_limit: 8,
                ..Default::default()
            };
            BackendLoop::new(8, rx, driver).run();

            assert!(panic_waker.woke.load(Ordering::Acquire));
            assert!(ok_waker.woke.load(Ordering::Acquire));
            for task in [&mut first, &mut second] {
                let Poll::Ready(Ok((buf, n))) =
                    Pin::new(task).poll(&mut Context::from_waker(Waker::noop()))
                else {
                    panic!("read should complete cleanly");
                };
                assert_eq!(n, buf.len());
            }
        });
    }

    #[test]
    fn drop_drains_kernel_taken_operations_before_failing_unsubmitted_work() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let (tx, rx) = mpsc::channel();
            let page = || AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            let mut taken = FileReadTask::new(tx.clone(), page(), FilePosition::new(0, 0)).unwrap();
            let mut rest = [
                FileReadTask::new(tx.clone(), page(), FilePosition::new(0, 4096)).unwrap(),
                FileReadTask::new(tx.clone(), page(), FilePosition::new(0, 8192)).unwrap(),
                FileReadTask::new(tx, page(), FilePosition::new(0, 12288)).unwrap(),
            ];

            let driver = StubIoDriver {
                batch_limit: 1,
                panic_on_submit: Some(2),
                ..Default::default()
            };
            let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                BackendLoop::new(8, rx, driver).run();
            }));
            assert!(unwind.is_err(), "submit panic should propagate after drain");

            let Poll::Ready(Ok((buf, n))) =
                Pin::new(&mut taken).poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("kernel-taken read should complete during BackendLoop::drop");
            };
            assert_eq!(n, buf.len());
            for task in &mut rest {
                assert!(matches!(
                    Pin::new(task).poll(&mut Context::from_waker(Waker::noop())),
                    Poll::Ready(Err(_))
                ));
            }
        });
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

#[cfg(test)]
#[path = "teardown_tests.rs"]
mod teardown_tests;
