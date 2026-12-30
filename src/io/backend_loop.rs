use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::collections::hash_map::OccupiedEntry;
use std::mem::ManuallyDrop;
use std::task::Waker;

use super::io_task::FilePosition;
use super::io_task::PageWrite;
use super::io_task::PendingReadCompletion;
use super::io_task::PendingWriteCompletion;
use super::io_task::WorkerRequest;
use crate::io::aligned_buf::AlignedBuf;
use crate::io::error::Error;
use crate::io::error::Result;
#[cfg(any(
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
use crate::io::file_system::SimOpenFile;
use crate::io::file_system::UnlockOnDrop;
use crate::io::sync::Arc;
#[cfg(all(unix, test, feature = "shuttle"))]
use crate::io::sync::Mutex;
use crate::io::sync::mpsc;
use crate::io::waker_relay::WakerRelay;

impl Error {
    fn worker_failed(message: impl Into<String>) -> Self {
        Self::Io(std::io::Error::other(message.into()))
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct CompletionEvent {
    pub(crate) user_data: u64,
    pub(crate) result: i32,
}

impl CompletionEvent {
    fn decode_result(self) -> Result<usize> {
        if self.result < 0 {
            return Err(Error::Io(std::io::Error::from_raw_os_error(-self.result)));
        }
        Ok(self.result as usize)
    }
}

#[cfg(any(
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
impl CompletionEvent {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "The I/O completion ABI uses a signed 32-bit byte count."
    )]
    pub(crate) fn encode_io_result(result: std::io::Result<usize>) -> i32 {
        match result {
            Ok(len) => len as i32,
            Err(err) => -err
                .raw_os_error()
                .unwrap_or_else(|| Error::raw_os_error(err.kind())),
        }
    }
}

pub(crate) struct DeferredCompletion(DeferredCompletionKind);

enum DeferredCompletionKind {
    Inflight(InflightRequest),
    // The kernel can still use the pages even if this batch never reaches flush_completions.
    Unreaped(ManuallyDrop<InflightRequest>, Error),
    RequestError(WorkerRequest, Error),
}

impl DeferredCompletion {
    #[cfg(feature = "simulation")]
    fn submission_seq(&self) -> u64 {
        match &self.0 {
            DeferredCompletionKind::Inflight(inflight) => inflight.submission_seq,
            DeferredCompletionKind::Unreaped(inflight, _) => inflight.submission_seq,
            DeferredCompletionKind::RequestError(request, _) => request.submission_seq(),
        }
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn complete_all(deferred: Vec<Self>) {
        for completion in deferred {
            completion.complete(None);
        }
    }

    fn complete(self, read_wakers: Option<&mut Vec<Waker>>) {
        match self.0 {
            DeferredCompletionKind::Inflight(request) => request.complete(read_wakers),
            DeferredCompletionKind::Unreaped(request, err) => {
                ManuallyDrop::into_inner(request).fail_unreaped(err);
            }
            DeferredCompletionKind::RequestError(request, err) => request.fail(err, read_wakers),
        }
    }
}

type RequestId = u32;

struct InflightRequest {
    #[cfg(feature = "simulation")]
    submission_seq: u64,
    remaining: usize,
    error: Option<Error>,
    kind: InflightRequestKind,
}

enum InflightRequestKind {
    Read {
        buf: AlignedBuf,
        at: FilePosition,
        done: usize,
        completion: PendingReadCompletion,
    },
    Write {
        pages: Vec<(PageWrite, usize)>,
        completion: PendingWriteCompletion,
    },
}

impl InflightRequest {
    #[expect(
        clippy::mem_forget,
        reason = "The kernel can still access these buffers after a failed drain."
    )]
    fn fail_unreaped(self, err: Error) {
        match self.kind {
            InflightRequestKind::Read {
                buf, completion, ..
            } => {
                std::mem::forget(buf);
                completion.complete(Err(err));
            }
            InflightRequestKind::Write { pages, completion } => {
                std::mem::forget(pages);
                completion.complete(Err(err));
            }
        }
    }

    fn finish_op(mut slot: OccupiedEntry<'_, RequestId, Self>, err: Option<Error>) -> Option<Self> {
        let request = slot.get_mut();
        if request.error.is_none() {
            request.error = err;
        }
        request.remaining -= 1;
        (request.remaining == 0).then(|| slot.remove())
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "Progress cannot exceed the u32 request length."
    )]
    fn submission_entry(&mut self, op_index: usize, user_data: u64) -> Option<SubmissionEntry> {
        match &mut self.kind {
            InflightRequestKind::Read { buf, at, done, .. } => {
                debug_assert_eq!(op_index, 0, "read request should only have op 0");
                debug_assert!(*done < buf.len());
                // SAFETY: `*done < buf.len()` and `buf` lives in `self` until reaped.
                let buf_ptr = unsafe { buf.as_mut_ptr().add(*done) };
                Some(SubmissionEntry::Read {
                    buf_ptr,
                    buf_len: buf.len_u32() - *done as u32,
                    at: at.advanced(*done as u64),
                    user_data,
                })
            }
            InflightRequestKind::Write { pages, .. } => {
                let (page, done) = pages.get(op_index)?;
                debug_assert!(*done < page.buf.len());
                // SAFETY: `*done < page.buf.len()` and `page.buf` lives in `self` until reaped.
                let buf_ptr = unsafe { page.buf.as_ptr().add(*done) };
                Some(SubmissionEntry::Write {
                    buf_ptr,
                    buf_len: page.buf.len_u32() - *done as u32,
                    at: page.at.advanced(*done as u64),
                    user_data,
                })
            }
        }
    }

    fn complete(self, read_wakers: Option<&mut Vec<Waker>>) {
        match self.kind {
            InflightRequestKind::Read {
                buf,
                done,
                completion,
                ..
            } => {
                completion.complete_read(buf, self.error.map_or(Ok(done), Err), read_wakers);
            }
            InflightRequestKind::Write { pages, completion } => {
                drop(pages);
                completion.complete(self.error.map_or(Ok(()), Err));
            }
        }
    }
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

impl SubmissionEntry {
    pub(crate) fn user_data(&self) -> u64 {
        match *self {
            Self::Read { user_data, .. } | Self::Write { user_data, .. } => user_data,
        }
    }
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

    /// Executes this submission against an in-memory simulated file.
    ///
    /// # Safety
    ///
    /// `BackendLoop` must keep `buf_ptr` valid for `buf_len` bytes until the resulting
    /// completion is reaped.
    pub(crate) unsafe fn execute_in_memory(
        &self,
        file: &SimOpenFile,
        max_read_bytes: Option<usize>,
    ) -> std::io::Result<usize> {
        match *self {
            Self::Read {
                buf_ptr,
                buf_len,
                at,
                ..
            } => {
                let len = buf_len as usize;
                // SAFETY: caller guarantees `buf_ptr` is valid for `buf_len` writable bytes;
                // raw-pointer copying avoids forming `&mut [MaybeUninit<u8>]` over peer-writable
                // shared-memory pages.
                unsafe {
                    file.read_at_ptr_capped(
                        buf_ptr,
                        len,
                        at.offset(),
                        max_read_bytes.unwrap_or(len),
                    )
                }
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

// SAFETY: `BackendLoop` owns the pages for each transfer. It retains them until the
// operation completes, or until process exit if the driver cannot prove completion.
unsafe impl Send for SubmissionEntry {}

pub(crate) trait IoDriver {
    fn available_submission_slots(&mut self) -> usize;
    fn is_direct_io(&self, _file_index: u32) -> bool {
        false
    }
    fn push(&mut self, entry: SubmissionEntry) -> Result<()>;
    #[cfg(feature = "simulation")]
    fn push_with_seq(&mut self, entry: SubmissionEntry, _submission_seq: u64) -> Result<()> {
        self.push(entry)
    }
    /// Submit without a wait. Under pressure, the worker can retry the untaken suffix after a flush.
    fn submit(&mut self) -> Result<()>;
    /// The worker can wait for a completion if a new request also wakes it.
    fn submit_or_wait(&mut self, _request_rx: &mpsc::Receiver<WorkerRequest>) -> Result<()> {
        self.submit()
    }
    /// On a failed submit, the untaken entries form a suffix of the batch in push order.
    /// A completion wait must never submit this suffix.
    fn unsubmitted(&mut self) -> usize;
    fn pop_completion(&mut self) -> Option<CompletionEvent>;
    /// Returning early is fine: the loop checks requests and completions, then waits again.
    /// When `request_rx` is `None`, the loop cannot accept new requests yet (queue full,
    /// buffered request, or channel teardown) and only waits for completions.
    fn wait_for_progress(
        &mut self,
        request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
    ) -> Result<()>;
}

#[cfg(all(unix, test))]
pub(crate) struct ReadPause {
    started: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
}

#[cfg(all(unix, test))]
impl ReadPause {
    #[expect(
        clippy::unwrap_used,
        reason = "The test requires both ends of the pause channel."
    )]
    pub(crate) fn wait_until_started(&self) {
        self.started.recv().unwrap();
    }

    pub(crate) fn resume(self) {
        let _ = self.release.send(());
    }
}

#[cfg(all(unix, test))]
struct PausedRead {
    started: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}

#[cfg(all(unix, test))]
#[derive(Default)]
pub(crate) struct ReadGate {
    #[cfg(feature = "shuttle")]
    paused: Mutex<Option<PausedRead>>,
    #[cfg(not(feature = "shuttle"))]
    paused: std::sync::Mutex<Option<PausedRead>>,
}

#[cfg(all(unix, test))]
impl ReadGate {
    pub(crate) fn pause_next(&self) -> ReadPause {
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *self
            .paused
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(PausedRead {
            started: started_tx,
            release: release_rx,
        });
        ReadPause {
            started: started_rx,
            release: release_tx,
        }
    }

    fn wait_if_paused(&self) {
        let paused = self
            .paused
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(paused) = paused {
            let _ = paused.started.send(());
            let _ = paused.release.recv();
        }
    }
}

pub(crate) struct BackendLoop<D: IoDriver> {
    receiver: mpsc::Receiver<WorkerRequest>,
    receiver_disconnected: bool,
    failed: bool,
    driver: D,
    unlock: Option<Arc<UnlockOnDrop>>,
    queue_depth: usize,
    pending_request: Option<WorkerRequest>,
    pending_resubmits: VecDeque<(RequestId, usize)>,
    // In SQ order, including resubmissions. A failed submit can leave any suffix untaken.
    batch_requests: Vec<RequestId>,
    inflight_requests: HashMap<RequestId, InflightRequest>,
    deferred: Vec<DeferredCompletion>,
    ready_read_wakers: Vec<Waker>,
    read_waker: Option<Arc<WakerRelay>>,
    next_request_id: RequestId,
    #[cfg(all(unix, test))]
    read_gate: Option<Arc<ReadGate>>,
}

impl<D: IoDriver> BackendLoop<D> {
    pub(crate) fn new(queue_depth: usize, rx: mpsc::Receiver<WorkerRequest>, driver: D) -> Self {
        Self {
            receiver: rx,
            receiver_disconnected: false,
            failed: false,
            driver,
            unlock: None,
            queue_depth,
            pending_request: None,
            pending_resubmits: VecDeque::new(),
            batch_requests: Vec::new(),
            inflight_requests: HashMap::new(),
            deferred: Vec::new(),
            ready_read_wakers: Vec::new(),
            read_waker: None,
            next_request_id: 0,
            #[cfg(all(unix, test))]
            read_gate: None,
        }
    }

    #[cfg(all(
        target_os = "linux",
        feature = "io-uring",
        not(feature = "shuttle"),
        test
    ))]
    pub(super) fn max_batch_ops(&mut self) -> usize {
        self.queue_depth
            .min(self.driver.available_submission_slots())
    }

    #[cfg(any(unix, test, all(feature = "shuttle", t4_simulated)))]
    pub(crate) fn set_read_waker(&mut self, relay: Arc<WakerRelay>) {
        self.read_waker = Some(relay);
    }

    #[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
    pub(super) fn set_unlock(&mut self, unlock: Arc<UnlockOnDrop>) {
        self.unlock = Some(unlock);
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The operation index fits the low half of the completion token."
    )]
    const fn encode_user_data(request_id: RequestId, op_index: usize) -> u64 {
        ((request_id as u64) << 32) | (op_index as u32 as u64)
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "The low 32 bits encode the operation index."
    )]
    const fn decode_user_data(user_data: u64) -> (RequestId, usize) {
        ((user_data >> 32) as RequestId, user_data as u32 as usize)
    }

    fn defer_inflight(&mut self, request: InflightRequest) {
        self.deferred
            .push(DeferredCompletion(DeferredCompletionKind::Inflight(
                request,
            )));
    }

    fn defer_inflight_error(&mut self, mut request: InflightRequest, err: Error) {
        request.error = Some(err);
        self.defer_inflight(request);
    }

    fn defer_request_error(&mut self, request: WorkerRequest, err: Error) {
        self.deferred
            .push(DeferredCompletion(DeferredCompletionKind::RequestError(
                request, err,
            )));
    }

    fn flush_completions(&mut self) {
        if self.deferred.is_empty() {
            return;
        }
        let mut batch = self
            .read_waker
            .as_ref()
            .map(|_| &mut self.ready_read_wakers);
        for completion in self.deferred.drain(..) {
            completion.complete(batch.as_deref_mut());
        }
        if let Some(relay) = &self.read_waker {
            relay.wake_batch(&mut self.ready_read_wakers);
        }
    }

    #[cfg(all(unix, test))]
    pub(crate) fn set_read_gate(&mut self, gate: Arc<ReadGate>) {
        self.read_gate = Some(gate);
    }

    #[cfg(any(unix, test, all(feature = "shuttle", t4_simulated)))]
    pub(crate) fn run(mut self) {
        // The selector borrows a handle across mutable calls on the backend.
        // Both handles consume the same queue on this thread.
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let idle_rx = self.receiver.clone();
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let mut idle_requests = super::waker_relay::parked_messages(&idle_rx);

        loop {
            self.poll_completions(true);
            self.flush_completions();

            if let Err(err) = self.submit_and_flush() {
                self.fail_all(err);
                self.flush_completions();
                return;
            }

            if self.inflight_requests.is_empty() && self.pending_request.is_none() {
                if self.receiver_disconnected {
                    return;
                }
                #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
                let mut idle_requests = self.receiver.iter();
                self.pending_request = idle_requests.next();
                if self.pending_request.is_none() {
                    self.receiver_disconnected = true;
                    return;
                }
            } else {
                let request_rx = (!self.receiver_disconnected
                    && self.pending_request.is_none()
                    && self.pending_resubmits.is_empty()
                    && self.driver.available_submission_slots() > 0)
                    .then_some(&self.receiver);
                if let Err(err) = self.driver.wait_for_progress(request_rx) {
                    self.fail_wait(err);
                    return;
                }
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
        if self.failed {
            return 0;
        }
        let popped = match self.submit_requests() {
            Ok(popped) => popped,
            Err(err) => {
                self.fail_all(err);
                0
            }
        };
        deferred.append(&mut self.deferred);
        popped
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn poll_ready_completions(&mut self, deferred: &mut Vec<DeferredCompletion>) {
        self.poll_completions(true);
        deferred.append(&mut self.deferred);
    }

    #[cfg(any(unix, test, all(feature = "shuttle", t4_simulated)))]
    fn submit_and_flush(&mut self) -> Result<()> {
        self.submit_requests()?;
        self.flush_completions();
        // Only a successful submit can retry under pressure. A fatal drain must
        // leave the unsubmitted suffix untouched.
        if !self.batch_requests.is_empty() && self.driver.unsubmitted() != 0 {
            self.driver.submit_or_wait(&self.receiver)?;
        }
        Ok(())
    }

    /// Each batch starts with partial transfers that await resubmission.
    #[expect(
        clippy::expect_used,
        reason = "The queue only resubmits live operations."
    )]
    fn start_batch(&mut self) {
        self.batch_requests.clear();
        while let Some(&(request_id, op_index)) = self.pending_resubmits.front() {
            let Entry::Occupied(mut slot) = self.inflight_requests.entry(request_id) else {
                self.pending_resubmits.pop_front();
                continue;
            };
            let request = slot.get_mut();
            if request.error.is_some() {
                self.pending_resubmits.pop_front();
                if let Some(done) = InflightRequest::finish_op(slot, None) {
                    self.defer_inflight(done);
                }
                continue;
            }
            if self.driver.available_submission_slots() == 0 {
                break;
            }
            self.pending_resubmits.pop_front();
            let user_data = Self::encode_user_data(request_id, op_index);
            let entry = request
                .submission_entry(op_index, user_data)
                .expect("resubmit op missing from inflight request");
            match self.driver.push(entry) {
                Ok(()) => self.batch_requests.push(request_id),
                Err(err) => {
                    if let Some(done) = InflightRequest::finish_op(slot, Some(err)) {
                        self.defer_inflight(done);
                    }
                }
            }
        }
    }

    fn submit_requests(&mut self) -> Result<usize> {
        self.start_batch();
        let mut popped_ops = 0usize;

        while self.pending_resubmits.is_empty() {
            let request = match self.pending_request.take() {
                Some(request) => request,
                None if self.receiver_disconnected => break,
                None => match self.receiver.try_recv() {
                    Ok(request) => {
                        popped_ops += request.op_count();
                        request
                    }
                    Err(mpsc::TryRecvError::Empty) => break,
                    Err(mpsc::TryRecvError::Disconnected) => {
                        self.receiver_disconnected = true;
                        break;
                    }
                },
            };
            // The channel count includes skipped reads. A request that waited for
            // a slot can also lose its consumer. Writes must always run.
            if let WorkerRequest::Read { completion, .. } = &request
                && completion.is_cancelled()
            {
                continue;
            }
            let op_count = request.op_count();
            assert!(op_count > 0, "request has no operations");
            if op_count > self.queue_depth {
                self.defer_request_error(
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
            self.submit_request(request);
        }

        if !self.batch_requests.is_empty() {
            if self.deferred.is_empty()
                && self.pending_request.is_none()
                && self.pending_resubmits.is_empty()
                && !self.receiver_disconnected
            {
                self.driver.submit_or_wait(&self.receiver)?;
            } else {
                self.driver.submit()?;
            }
        }

        Ok(popped_ops)
    }

    #[expect(
        clippy::expect_used,
        reason = "The operation index comes from this request."
    )]
    fn submit_request(&mut self, request: WorkerRequest) {
        let slot = loop {
            self.next_request_id = self.next_request_id.wrapping_add(1);
            if let Entry::Vacant(slot) = self.inflight_requests.entry(self.next_request_id) {
                break slot;
            }
        };
        let request_id = *slot.key();
        let remaining = request.op_count();
        #[cfg(feature = "simulation")]
        let submission_seq = request.submission_seq();
        let kind = match request {
            WorkerRequest::Read {
                buf,
                at,
                completion,
                ..
            } => InflightRequestKind::Read {
                buf,
                at,
                done: 0,
                completion,
            },
            WorkerRequest::Write {
                writes, completion, ..
            } => InflightRequestKind::Write {
                pages: writes.into_iter().map(|page| (page, 0)).collect(),
                completion,
            },
        };
        let mut slot = slot.insert_entry(InflightRequest {
            #[cfg(feature = "simulation")]
            submission_seq,
            remaining,
            error: None,
            kind,
        });
        for index in 0..remaining {
            let user_data = Self::encode_user_data(request_id, index);
            let entry = slot
                .get_mut()
                .submission_entry(index, user_data)
                .expect("request operation");
            #[cfg(feature = "simulation")]
            let pushed = {
                let seq = if submission_seq == 0 {
                    0
                } else {
                    submission_seq.wrapping_add(index as u64)
                };
                self.driver.push_with_seq(entry, seq)
            };
            #[cfg(not(feature = "simulation"))]
            let pushed = self.driver.push(entry);
            if let Err(err) = pushed {
                if index == 0 {
                    let failed = slot.remove();
                    self.defer_inflight_error(failed, err);
                    return;
                }
                // Only the prefix that reached the driver can produce completions.
                let request = slot.get_mut();
                request.remaining = index;
                request.error = Some(err);
                break;
            }
            self.batch_requests.push(request_id);
        }
    }

    fn poll_completions(&mut self, allow_resubmit: bool) {
        while let Some(cqe) = self.driver.pop_completion() {
            let (request_id, op_index) = Self::decode_user_data(cqe.user_data);

            let Entry::Occupied(mut slot) = self.inflight_requests.entry(request_id) else {
                debug_assert!(false, "missing inflight request for cqe {}", cqe.user_data);
                continue;
            };

            let request = slot.get_mut();
            let (done_ref, expected, at, is_write) = match &mut request.kind {
                InflightRequestKind::Read { buf, at, done, .. } => {
                    debug_assert_eq!(op_index, 0, "read request should only have op 0");
                    (done, buf.len(), *at, false)
                }
                InflightRequestKind::Write { pages, .. } => {
                    let Some((page, done)) = pages.get_mut(op_index) else {
                        debug_assert!(false, "write page index out of range: {}", op_index);
                        continue;
                    };
                    (done, page.buf.len(), page.at, true)
                }
            };
            let direct_io = self.driver.is_direct_io(at.file());

            let remaining = expected - *done_ref;
            let op_error = match cqe.decode_result() {
                Ok(0) if is_write => Some(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    format!("short write: expected {expected}, got {}", *done_ref),
                ))),
                Ok(0) => None,
                Ok(n) if n > remaining => Some(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("transfer returned {n} bytes with only {remaining} remaining"),
                ))),
                Ok(n) => {
                    *done_ref += n;
                    if *done_ref < expected {
                        let aligned_for_direct_resume = !direct_io
                            || ((*done_ref).is_multiple_of(crate::PAGE_SIZE)
                                && (expected - *done_ref).is_multiple_of(crate::PAGE_SIZE)
                                && (at.offset() + *done_ref as u64)
                                    .is_multiple_of(crate::PAGE_SIZE_U64));
                        if !aligned_for_direct_resume {
                            is_write.then(|| {
                                Error::Io(std::io::Error::new(
                                    std::io::ErrorKind::WriteZero,
                                    format!("short write: expected {expected}, got {}", *done_ref),
                                ))
                            })
                        } else if allow_resubmit && request.error.is_none() {
                            self.pending_resubmits.push_back((request_id, op_index));
                            continue;
                        } else {
                            Some(if is_write {
                                Error::Io(std::io::Error::new(
                                    std::io::ErrorKind::WriteZero,
                                    format!("short write: expected {expected}, got {}", *done_ref),
                                ))
                            } else {
                                Error::worker_failed("io worker stopped mid-read")
                            })
                        }
                    } else {
                        None
                    }
                }
                Err(err) => Some(err),
            };
            if let Some(request) = InflightRequest::finish_op(slot, op_error) {
                #[cfg(all(unix, test))]
                if matches!(request.kind, InflightRequestKind::Read { .. })
                    && let Some(gate) = &self.read_gate
                {
                    gate.wait_if_paused();
                }
                self.defer_inflight(request);
            }
        }
    }

    #[cfg(any(unix, test, all(feature = "shuttle", t4_simulated)))]
    fn fail_wait(&mut self, err: Error) {
        // Drain for buffer ownership only. A late CQE cannot hide the wait error.
        for request in self.inflight_requests.values_mut() {
            request.error = Some(Error::worker_failed(err.to_string()));
        }
        self.fail_all(err);
        self.flush_completions();
    }

    /// The final drain collects any available completions before the channel snapshot.
    fn fail_all(&mut self, err: Error) {
        let msg = format!("io worker failed: {err}");
        let drain_error = self.drain_submitted_deferred();
        self.fail_remaining_with(drain_error, || Error::worker_failed(&msg));
    }

    #[expect(
        clippy::mem_forget,
        reason = "An unreaped write needs the file lock until process exit."
    )]
    fn fail_remaining_with(&mut self, drain_error: Option<Error>, make_err: impl Fn() -> Error) {
        self.failed = true;
        // Snapshot the channel before flush_completions can invoke a caller that retries.
        let queued: Vec<_> = std::iter::from_fn(|| self.receiver.try_recv().ok()).collect();
        self.pending_resubmits.clear();
        let mut inflight: Vec<_> = self.inflight_requests.drain().collect();
        // Oldest first, even when request IDs wrap or a short transfer awaits resubmission.
        inflight.sort_unstable_by_key(|(id, _)| {
            std::cmp::Reverse(self.next_request_id.wrapping_sub(*id))
        });
        for (_, request) in inflight {
            if let Some(err) = &drain_error
                && request.remaining != 0
            {
                if matches!(request.kind, InflightRequestKind::Write { .. }) {
                    // Without a CQE, the kernel can still write. Keep the flock until process exit.
                    std::mem::forget(self.unlock.take());
                }
                self.deferred
                    .push(DeferredCompletion(DeferredCompletionKind::Unreaped(
                        ManuallyDrop::new(request),
                        Error::worker_failed(err.to_string()),
                    )));
            } else {
                self.defer_inflight_error(request, make_err());
            }
        }
        if let Some(request) = self.pending_request.take() {
            self.defer_request_error(request, make_err());
        }
        for request in queued {
            self.defer_request_error(request, make_err());
        }
    }

    /// On a fatal drain error, each request counts only operations that can still use its pages.
    fn drain_submitted_deferred(&mut self) -> Option<Error> {
        if self.inflight_requests.is_empty() {
            return None;
        }
        // Reap ready completions first. Otherwise, a driver can execute an unsubmitted
        // entry in `wait_for_progress` when only ready completions remain.
        self.poll_completions(false);
        let untaken = self.driver.unsubmitted();
        while self.driver_operations_in_flight() > untaken {
            let wait = self.driver.wait_for_progress(None);
            self.poll_completions(false);
            if let Err(err) = wait
                && self.driver_operations_in_flight() > untaken
            {
                // Neither the unsubmitted SQ suffix nor a partial transfer that awaits
                // resubmission can still access its buffer. Other operations lack a CQE.
                let queued = self.batch_requests.iter().rev().take(untaken);
                let tails = self.pending_resubmits.iter().map(|(id, _)| id);
                for id in queued.chain(tails) {
                    if let Some(request) = self.inflight_requests.get_mut(id) {
                        request.remaining -= 1;
                    }
                }
                return Some(err);
            }
        }
        None
    }

    /// Operations currently owned by `self.driver` (taken by the kernel or queued unsubmitted).
    fn driver_operations_in_flight(&self) -> usize {
        self.operations_in_flight() - self.pending_resubmits.len()
    }

    /// Taken by the kernel or not.
    fn operations_in_flight(&self) -> usize {
        self.inflight_requests
            .values()
            .map(|request| request.remaining)
            .sum()
    }
}

#[cfg(feature = "simulation")]
pub(crate) trait AbortableDriver: IoDriver {
    /// Discard all operations and completions.
    fn discard_all(&mut self);
}

#[cfg(feature = "simulation")]
impl<D: AbortableDriver> BackendLoop<D> {
    /// Discards all unexecuted driver ops and collects pending, in-flight, and channel-queued
    /// requests as deferred error completions in deterministic `submission_seq` order without
    /// invoking wakers or dropping buffers yet.
    pub(crate) fn abort_all(&mut self, err: Error, deferred: &mut Vec<DeferredCompletion>) {
        let msg = format!("io worker aborted: {err}");
        // A resubmitted tail has a new driver sequence. Use the original request sequence.
        self.driver.discard_all();
        self.fail_remaining_with(None, || Error::worker_failed(&msg));
        self.deferred
            .sort_by_key(DeferredCompletion::submission_seq);
        deferred.append(&mut self.deferred);
    }
}

impl<D: IoDriver> Drop for BackendLoop<D> {
    fn drop(&mut self) {
        if !self.failed {
            let drain_error = self.drain_submitted_deferred();
            self.fail_remaining_with(drain_error, Error::worker_disconnected);
        }
        self.flush_completions();
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        {
            let queued: Vec<_> = std::iter::from_fn(|| self.receiver.try_recv().ok()).collect();
            drop(queued);
        }
    }
}

#[cfg(test)]
#[cfg(unix)]
mod worker_tests {
    use super::*;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn successive_single_reads_wake_only_marked_tasks_on_the_worker() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::Arc as StdArc;
        use std::task::Context;
        use std::task::Wake;

        #[cfg(feature = "shuttle")]
        use crate::io::file_system::FileSystem;
        #[cfg(not(feature = "shuttle"))]
        use crate::io::file_system::OpenFile;
        use crate::io::io_worker::IoWorker;
        use crate::io::sync::thread;

        struct RecordThread(mpsc::Sender<String>);

        impl Wake for RecordThread {
            fn wake(self: StdArc<Self>) {
                self.0
                    .send(thread::current().name().unwrap().to_owned())
                    .unwrap();
            }
        }

        TestSchedule::check(|| {
            #[cfg(feature = "shuttle")]
            let file = FileSystem::default()
                .open_cache_file(std::path::Path::new("qd1"), false)
                .unwrap();
            #[cfg(not(feature = "shuttle"))]
            let file = OpenFile::from(tempfile::tempfile().unwrap());
            file.set_size(crate::PAGE_SIZE_U64).unwrap();
            let worker = IoWorker::new(std::num::NonZeroU32::MIN, vec![file]).unwrap();
            let mut relayed = 0;
            for inline in [false, true, false, true] {
                let pause = worker.pausing_next_read();
                let page = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
                let mut read = worker.read_at(page, FilePosition::new(0, 0)).unwrap();
                pause.wait_until_started();
                let (tx, rx) = mpsc::channel();
                let mut waker = Waker::from(StdArc::new(RecordThread(tx)));
                let expected = if inline {
                    waker = WakerRelay::inline_safe_waker(waker);
                    "t4-io-worker"
                } else {
                    relayed += 1;
                    "t4-io-waker"
                };
                assert!(
                    Pin::new(&mut read)
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                drop(waker);
                pause.resume();
                assert_eq!(rx.recv().unwrap(), expected);
                assert_eq!(worker.relayed_read_wakes(), relayed);
                let result = Pin::new(&mut read).poll(&mut Context::from_waker(Waker::noop()));
                assert!(matches!(
                    result,
                    std::task::Poll::Ready(Ok((_, crate::PAGE_SIZE)))
                ));
            }
        });
    }
}

#[cfg(test)]
#[cfg(any(feature = "shuttle", feature = "simulation"))]
mod scripted_tests {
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
                    reads.push(
                        FileReadTask::new(tx.clone(), page, FilePosition::new(0, 0)).unwrap(),
                    );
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
                assert!(
                    script.with(|kernel| kernel.waited_after_failure && kernel.taken.is_empty())
                );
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
            let untaken =
                FileReadTask::new(tx.clone(), page(), FilePosition::new(0, 4096)).unwrap();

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
}

#[cfg(test)]
#[cfg(feature = "shuttle")]
mod tests {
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
                    result: CompletionEvent::encode_io_result(Err(std::io::Error::other(
                        "io error",
                    ))),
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
                    result: CompletionEvent::encode_io_result(Err(std::io::Error::other(
                        "io error",
                    ))),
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
}

#[cfg(test)]
#[path = "teardown_tests.rs"]
mod teardown_tests;
