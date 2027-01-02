//! Frame parsing and ordered sending, shared by Unix and modeled sockets.
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io::IoSlice;
use std::io::{self};
use std::sync::Arc;
use std::sync::PoisonError;
use std::time::Duration;

use bytes::Buf;
use bytes::Bytes;
use bytes::BytesMut;

use crate::io::io_task::TaskCompletion;
use crate::io::sync::Arc as SyncArc;
use crate::io::sync::Condvar;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::thread::JoinHandle;
use crate::io::sync::thread::{self};
use crate::io::waker_relay::WakerRelay;

#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(super) mod simulated;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
mod unix;
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(in crate::cache::cache_stores::shared) use simulated::FrameSocket;
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
pub(crate) use simulated::Transport;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
pub(in crate::cache::cache_stores::shared) use unix::FrameSocket;

impl FrameSocket {
    fn with_slices<'a, T>(
        parts: impl IntoIterator<Item = &'a [u8]>,
        mut skip: usize,
        send: impl FnOnce(&mut [IoSlice<'a>]) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut parts = parts.into_iter().filter_map(|part| {
            let start = skip.min(part.len());
            skip -= start;
            (start < part.len()).then(|| IoSlice::new(&part[start..]))
        });
        let mut stack = [IoSlice::new(&[]); 16];
        for (i, slot) in stack.iter_mut().enumerate() {
            let Some(part) = parts.next() else {
                return send(&mut stack[..i]);
            };
            *slot = part;
        }
        let Some(extra) = parts.next() else {
            return send(&mut stack);
        };
        let mut slices: Vec<_> = stack.into_iter().chain([extra]).chain(parts).collect();
        send(&mut slices)
    }

    pub(in crate::cache::cache_stores::shared) fn send_all(
        &self,
        frames: &[impl AsRef<[u8]>],
    ) -> io::Result<()> {
        Self::with_slices(frames.iter().map(AsRef::as_ref), 0, |slices| {
            self.send_all_slices(slices)
        })
    }

    pub(in crate::cache::cache_stores::shared) fn send_parts(
        &self,
        frames: &[Outbound],
        head_offset: usize,
    ) -> io::Result<()> {
        Self::with_slices(
            frames.iter().flat_map(Outbound::parts),
            head_offset,
            |slices| self.send_all_slices(slices),
        )
    }
}

// LandStaged and a warm Started reply each need 38 bytes with the length prefix.
pub(super) enum Header {
    Inline {
        bytes: [u8; Self::INLINE_BYTES],
        len: u8,
    },
    Heap(Vec<u8>),
}

impl Header {
    pub(super) const INLINE_BYTES: usize = 38;

    pub(super) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { bytes, len } => &bytes[..usize::from(*len)],
            Self::Heap(bytes) => bytes,
        }
    }

    pub(super) fn into_vec(self) -> Vec<u8> {
        match self {
            Self::Heap(bytes) => bytes,
            Self::Inline { .. } => self.as_slice().to_vec(),
        }
    }

    pub(super) fn reserve(&mut self, additional: usize) {
        match self {
            Self::Inline { bytes, len } => {
                let needed = usize::from(*len) + additional;
                if needed > bytes.len() {
                    let mut heap = Vec::with_capacity(needed.max(64));
                    heap.extend_from_slice(self.as_slice());
                    *self = Self::Heap(heap);
                }
            }
            Self::Heap(bytes) => bytes.reserve(additional),
        }
    }
}

/// A complete wire frame. The header length includes the separate payload.
pub(in crate::cache::cache_stores::shared) struct Outbound {
    pub(super) header: Header,
    payload: Payload,
}

enum Payload {
    Single(Bytes),
    Spans {
        total: usize,
        spans: Vec<Bytes>,
        // A memory hit can supply bytes that do not own the heap reservation.
        _guard: Arc<dyn Send + Sync>,
    },
}

impl From<Vec<u8>> for Outbound {
    fn from(header: Vec<u8>) -> Self {
        Self::new(Header::Heap(header), Bytes::new())
    }
}

impl Outbound {
    pub(super) fn new(header: Header, bytes: Bytes) -> Self {
        Self {
            header,
            payload: Payload::Single(bytes),
        }
    }

    pub(super) fn with_spans(
        header: Header,
        total: usize,
        spans: Vec<Bytes>,
        guard: Arc<dyn Send + Sync>,
    ) -> Self {
        debug_assert_eq!(total, spans.iter().map(Bytes::len).sum::<usize>());
        Self {
            header,
            payload: Payload::Spans {
                total,
                spans,
                _guard: guard,
            },
        }
    }

    pub(in crate::cache::cache_stores::shared) fn len(&self) -> usize {
        self.header.as_slice().len()
            + match &self.payload {
                Payload::Single(bytes) => bytes.len(),
                Payload::Spans { total, .. } => *total,
            }
    }

    pub(in crate::cache::cache_stores::shared) fn parts(&self) -> impl Iterator<Item = &[u8]> {
        let spans = match &self.payload {
            Payload::Single(bytes) => std::slice::from_ref(bytes),
            Payload::Spans { spans, .. } => spans.as_slice(),
        };
        std::iter::once(self.header.as_slice()).chain(
            spans
                .iter()
                .filter(|span| !span.is_empty())
                .map(Bytes::as_ref),
        )
    }
}

pub(in crate::cache::cache_stores::shared) struct FrameReceiver {
    socket: FrameSocket,
    read: BytesMut,
    idle: bool,
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    partial_since: Option<std::time::Instant>,
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    last_read_at: Option<std::time::Instant>,
}

impl FrameReceiver {
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    fn share_shutdown(&mut self, sender: &FrameSocket) {
        self.socket.share_shutdown(sender);
    }

    pub(super) const READ_AHEAD: usize = 64 << 10;

    const LENGTH: usize = size_of::<u64>();

    pub(in crate::cache::cache_stores::shared) fn new(socket: FrameSocket) -> Self {
        Self {
            socket,
            read: BytesMut::with_capacity(Self::READ_AHEAD),
            idle: false,
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            partial_since: None,
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            last_read_at: None,
        }
    }

    pub(in crate::cache::cache_stores::shared) fn has_ready_frame(&self, most: u64) -> bool {
        let Some((length, body)) = self.read.split_first_chunk::<{ Self::LENGTH }>() else {
            return false;
        };
        let length = u64::from_le_bytes(*length);
        length > most || usize::try_from(length).map_or(true, |len| body.len() >= len)
    }

    pub(in crate::cache::cache_stores::shared) fn receive(
        &mut self,
        most: u64,
    ) -> io::Result<Option<Bytes>> {
        loop {
            if let Some(body) = self.next_frame(most)? {
                return Ok(Some(body));
            }
            if !self.idle {
                self.socket.spin_until_readable()?;
            }
            match self.fill() {
                Ok(true) => self.idle = false,
                Ok(false) => {
                    return match self.read.is_empty() {
                        true => Ok(None),
                        false => Err(io::ErrorKind::UnexpectedEof.into()),
                    };
                }
                Err(error) => {
                    if error.kind() == io::ErrorKind::WouldBlock {
                        self.idle = true;
                        self.check_incomplete_frame(FrameSocket::MOST_BYTES)?;
                    }
                    return Err(error);
                }
            }
        }
    }

    /// Errors with `TimedOut` if an incomplete frame has made no socket progress for
    /// `FrameSocket::IO_TIMEOUT`. Whole-frame boundaries (idle connections or long-running reads)
    /// are never timed out.
    pub(in crate::cache::cache_stores::shared) fn check_incomplete_frame(
        &mut self,
        most: u64,
    ) -> io::Result<()> {
        if self.incomplete_frame_remaining(most) == Some(Duration::ZERO) {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "shared cache peer stalled mid-frame",
            ));
        }
        Ok(())
    }

    pub(in crate::cache::cache_stores::shared) fn incomplete_frame_remaining(
        &mut self,
        most: u64,
    ) -> Option<Duration> {
        if self.read.is_empty() || self.has_ready_frame(most) {
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            {
                self.partial_since = None;
            }
            return None;
        }
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        {
            let since = *self
                .partial_since
                .get_or_insert_with(std::time::Instant::now);
            Some(self.socket.io_timeout().saturating_sub(since.elapsed()))
        }
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        {
            None
        }
    }

    pub(in crate::cache::cache_stores::shared) fn next_frame(
        &mut self,
        most: u64,
    ) -> io::Result<Option<Bytes>> {
        let frame = Self::decode_next(&mut self.read, most)?;
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        if frame.is_some() && self.read.is_empty() {
            self.partial_since = None;
        }
        Ok(frame)
    }

    pub(super) fn decode_next(read: &mut BytesMut, most: u64) -> io::Result<Option<Bytes>> {
        let Some((length, body)) = read.split_first_chunk::<{ Self::LENGTH }>() else {
            return Ok(None);
        };
        let length = u64::from_le_bytes(*length);
        if length > most {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("a frame of {length} bytes, past the {most} taken"),
            ));
        }
        let length = usize::try_from(length).map_err(|_| io::ErrorKind::InvalidData)?;
        if body.len() < length {
            return Ok(None);
        }
        read.advance(Self::LENGTH);
        let frame = read.split_to(length).freeze();
        Ok(Some(frame))
    }

    /// Takes what the socket already holds and never waits, since a peer can stop reads but
    /// keep its write half open. `most` bounds what a peer that keeps writing can add.
    pub(in crate::cache::cache_stores::shared) fn fill_queued(&mut self, most: u64) {
        let mut taken = 0;
        while taken < most {
            self.read.reserve(Self::READ_AHEAD);
            match self.socket.read_queued_into(&mut self.read) {
                Ok(0) => return,
                Ok(read) => taken += read as u64,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return,
            }
        }
    }

    pub(in crate::cache::cache_stores::shared) fn fill(&mut self) -> io::Result<bool> {
        // The buffer is taken back once the frames handed out from it drop.
        self.read.reserve(Self::READ_AHEAD);
        loop {
            match self.socket.read_into(&mut self.read) {
                Ok(read) => {
                    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
                    if read != 0 {
                        let now = std::time::Instant::now();
                        self.partial_since = Some(now);
                        self.last_read_at = Some(now);
                    }
                    return Ok(read != 0);
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }

    pub(in crate::cache::cache_stores::shared) fn shut_down(&self) {
        self.socket.shut_down();
    }

    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    pub(in crate::cache::cache_stores::shared) fn last_read_at(
        &self,
    ) -> Option<std::time::Instant> {
        self.last_read_at
    }
}

/// A caller writes its frames itself while the socket has room and no other is writing, which
/// saves waking the writer thread. Dropped, it drops the frames still waiting.
pub(in crate::cache::cache_stores::shared) struct FrameSender {
    queue: Arc<SenderQueue>,
    writer: Option<JoinHandle<()>>,
}

impl FrameSender {
    pub(in crate::cache::cache_stores::shared) fn share_shutdown_and_relay(
        &self,
        frames: &mut FrameReceiver,
    ) -> Arc<WakerRelay> {
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        frames.share_shutdown(&self.queue.socket);
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        let _ = frames;
        Arc::clone(&self.queue.relay)
    }

    pub(in crate::cache::cache_stores::shared) fn close(&self) {
        self.queue.state().close(&self.queue);
    }

    const MAX_QUEUED_FRAMES: usize = 4096;
    const MAX_QUEUED_BYTES: usize = 32 << 20;

    pub(in crate::cache::cache_stores::shared) fn start(socket: FrameSocket) -> io::Result<Self> {
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        if let Some((frames, bytes)) = socket.sender_limits() {
            return Self::start_with_limits(socket, frames, bytes);
        }
        Self::start_with_limits(socket, Self::MAX_QUEUED_FRAMES, Self::MAX_QUEUED_BYTES)
    }

    fn start_with_limits(
        socket: FrameSocket,
        max_frames: usize,
        max_bytes: usize,
    ) -> io::Result<Self> {
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let (socket, wake) = {
            #[cfg(target_vendor = "apple")]
            socket.start_client_io()?;
            let (wake, bell) = super::ShutdownWake::pair()?;
            (socket.with_shutdown_bell(Arc::new(bell)), wake)
        };
        let queue = Arc::new(SenderQueue {
            relay: Arc::new(WakerRelay::new("t4-ipc-waker")),
            socket,
            state: Mutex::new(SenderState {
                max_frames,
                max_bytes,
                #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
                wake,
                ..SenderState::default()
            }),
            waiting: Condvar::new(),
        });
        let writing = Arc::clone(&queue);
        let writer = thread::Builder::new()
            .name("t4-client-writer".into())
            .spawn(move || writing.write_waiting())?;
        Ok(Self {
            queue,
            writer: Some(writer),
        })
    }

    #[cfg(all(
        test,
        feature = "shuttle",
        feature = "object-store",
        target_os = "linux"
    ))]
    pub(in crate::cache::cache_stores::shared) fn has_pending_frames(&self) -> bool {
        self.queue.state().has_pending_frames()
    }

    pub(in crate::cache::cache_stores::shared) fn send(
        &self,
        frames: impl IntoIterator<Item = impl Into<Outbound>>,
    ) {
        let frames: VecDeque<_> = frames.into_iter().map(Into::into).collect();
        let bytes = frames.iter().map(Outbound::len).sum();
        self.submit(self.queue.state(), frames, bytes);
    }

    /// Sends `frame` immediately only when the sender queue is below its bulk congestion
    /// watermark, returning `false` without closing the socket if congested so bursty metadata
    /// observations coalesce in `ClientRetirements` instead of overflowing `MAX_QUEUED_FRAMES`.
    pub(in crate::cache::cache_stores::shared) fn try_send_uncongested(
        &self,
        frame: Vec<u8>,
    ) -> bool {
        let bytes = frame.len();
        let state = self.queue.state();
        if !state.has_bulk_room(bytes) {
            return false;
        }
        self.submit(state, VecDeque::from([frame.into()]), bytes);
        true
    }

    /// Bulk sends leave half of the queue free for control frames.
    pub(in crate::cache::cache_stores::shared) async fn send_backpressured(
        &self,
        frame: impl Into<Outbound>,
    ) {
        let frame = frame.into();
        let bytes = frame.len();
        loop {
            let waiter = {
                let mut state = self.queue.state();
                if state.has_bulk_room(bytes) {
                    self.submit(state, VecDeque::from([frame]), bytes);
                    return;
                }
                let Some(waiter) = state.wait_for_room(&self.queue) else {
                    return;
                };
                waiter
            };
            if waiter.wait(&self.queue.relay).await.is_err() {
                self.close();
                return;
            }
        }
    }

    fn submit(
        &self,
        mut state: MutexGuard<'_, SenderState>,
        frames: VecDeque<Outbound>,
        bytes: usize,
    ) {
        let Some(mut frames) = state.start_send(&self.queue, frames, bytes) else {
            return;
        };
        drop(state);
        let sent = FrameSocket::with_slices(frames.iter().flat_map(Outbound::parts), 0, |slices| {
            self.queue.socket.send_some(slices)
        });
        self.queue
            .state()
            .finish_direct_send(&self.queue, &mut frames, bytes, sent);
    }
}

impl Drop for FrameSender {
    fn drop(&mut self) {
        // A writer blocked on a socket its peer doesn't read fails.
        self.close();
        if let Some(writer) = self.writer.take()
            && thread::current().id() != writer.thread().id()
        {
            drop(writer.join());
        }
        self.queue.relay.close();
    }
}

struct RoomWaiter(SyncArc<TaskCompletion<()>>);

impl RoomWaiter {
    async fn wait(self, relay: &WakerRelay) -> crate::Result<()> {
        if !self.0.is_ready() {
            relay.try_start()?;
        }
        poll_fn(|cx| self.0.poll_result(cx)).await
    }
}

impl Drop for RoomWaiter {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct SenderQueue {
    relay: Arc<WakerRelay>,
    socket: FrameSocket,
    state: Mutex<SenderState>,
    waiting: Condvar,
}

#[derive(Default)]
struct SenderState {
    max_frames: usize,
    max_bytes: usize,
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    wake: super::ShutdownWake,
    frames: VecDeque<Outbound>,
    head_offset: usize,
    queued_bytes: usize,
    discarded: VecDeque<Outbound>,
    writing: bool,
    closed: bool,
    room_waiters: Vec<SyncArc<TaskCompletion<()>>>,
}

impl SenderState {
    fn has_pending_frames(&self) -> bool {
        self.writing || !self.frames.is_empty()
    }

    /// Only the caller that claims the idle socket takes frames out of the lock.
    fn start_send(
        &mut self,
        queue: &SenderQueue,
        frames: VecDeque<Outbound>,
        bytes: usize,
    ) -> Option<VecDeque<Outbound>> {
        if self.closed {
            return None;
        }
        if !self.has_pending_frames() {
            self.writing = true;
            return Some(frames);
        }
        if self.can_queue(frames.len(), bytes) {
            self.frames.extend(frames);
            self.queued_bytes += bytes;
            queue.waiting.notify_one();
        } else {
            self.close(queue);
        }
        None
    }

    fn finish_direct_send(
        &mut self,
        queue: &SenderQueue,
        frames: &mut VecDeque<Outbound>,
        bytes: usize,
        sent: io::Result<usize>,
    ) {
        self.writing = false;
        if self.closed {
            return;
        }
        let sent = match sent {
            Ok(n) => n,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => 0,
            Err(_) => {
                self.close(queue);
                return;
            }
        };
        if !self.requeue_unsent(frames, bytes, sent) {
            self.close(queue);
            return;
        }
        if !self.frames.is_empty() {
            queue.waiting.notify_one();
        }
    }

    fn requeue_unsent(
        &mut self,
        frames: &mut VecDeque<Outbound>,
        bytes: usize,
        sent: usize,
    ) -> bool {
        if sent >= bytes {
            return true;
        }
        let mut offset = sent;
        let mut count = frames.len();
        for frame in frames.iter() {
            if offset < frame.len() {
                break;
            }
            offset -= frame.len();
            count -= 1;
        }
        if !self.can_queue(count, bytes - sent) {
            return false;
        }
        // Keep complete frames with the caller for drop after unlock.
        self.head_offset = offset;
        self.queued_bytes += bytes - sent;
        for frame in frames.drain(frames.len() - count..).rev() {
            self.frames.push_front(frame);
        }
        true
    }

    fn wait_for_room(&mut self, queue: &SenderQueue) -> Option<RoomWaiter> {
        if self.closed {
            return None;
        }
        if self.frames.is_empty() {
            self.close(queue);
            return None;
        }
        let waiter = SyncArc::new(TaskCompletion::new());
        self.room_waiters.push(SyncArc::clone(&waiter));
        Some(RoomWaiter(waiter))
    }

    fn can_queue(&self, incoming_frames: usize, incoming_bytes: usize) -> bool {
        self.frames
            .len()
            .checked_add(incoming_frames)
            .is_some_and(|total| total <= self.max_frames)
            && self
                .queued_bytes
                .checked_add(incoming_bytes)
                .is_some_and(|total| total <= self.max_bytes)
    }

    fn has_bulk_room(&self, bytes: usize) -> bool {
        if self.closed {
            return false;
        }
        if self.frames.is_empty() {
            return self.can_queue(1, bytes);
        }
        self.frames.len() < (self.max_frames / 2).max(1)
            && self
                .queued_bytes
                .checked_add(bytes)
                .is_some_and(|total| total <= (self.max_bytes / 2).max(1))
    }

    fn writer_must_wait(&self) -> bool {
        !self.closed && (self.frames.is_empty() || self.writing)
    }

    fn take_batch(&mut self) -> Option<(VecDeque<Outbound>, usize)> {
        if self.closed {
            return None;
        }
        self.writing = true;
        self.queued_bytes = 0;
        Some((
            std::mem::take(&mut self.frames),
            std::mem::take(&mut self.head_offset),
        ))
    }

    fn take_room_waiters(&mut self) -> Vec<SyncArc<TaskCompletion<()>>> {
        std::mem::take(&mut self.room_waiters)
    }

    fn finish_batch(&mut self, queue: &SenderQueue, sent: io::Result<()>) {
        self.writing = false;
        if sent.is_err() {
            self.close(queue);
        }
    }

    fn close(&mut self, queue: &SenderQueue) {
        if self.closed {
            return;
        }
        self.closed = true;
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        self.wake.wake();
        self.discarded = std::mem::take(&mut self.frames);
        self.queued_bytes = 0;
        queue.waiting.notify_one();
        queue.socket.shut_down();
    }
}

impl SenderQueue {
    fn wake_room_waiters(&self, waiters: Vec<SyncArc<TaskCompletion<()>>>) {
        for waiter in waiters {
            if let Some(waker) = waiter.complete_taking_waker(Ok(())) {
                self.relay.wake(waker);
            }
        }
    }

    fn write_waiting(&self) {
        let mut state = self.state();
        loop {
            while state.writer_must_wait() {
                state = self
                    .waiting
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            let batch = state.take_batch();
            let discarded = std::mem::take(&mut state.discarded);
            let waiters = state.take_room_waiters();
            drop(state);
            drop(discarded);
            // The writer releases room waiters even if the sender closed.
            self.wake_room_waiters(waiters);
            let Some((mut frames, head_offset)) = batch else {
                return;
            };
            let sent = self
                .socket
                .send_parts(frames.make_contiguous(), head_offset);
            drop(frames);
            state = self.state();
            state.finish_batch(self, sent);
        }
    }

    fn state(&self) -> MutexGuard<'_, SenderState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod tests {
    use std::io::Read;
    use std::io::Write;
    #[cfg(not(feature = "shuttle"))]
    use std::os::unix::net::UnixStream;
    #[cfg(not(feature = "shuttle"))]
    use std::time::Duration;

    use super::FrameReceiver;
    use super::FrameSender;
    use super::FrameSocket;
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;

    #[test]
    fn miri_partial_write_resumes_at_every_byte_across_the_stack_slice_limit() {
        use super::Bytes;
        use super::IoSlice;
        use super::Outbound;
        use super::SenderState;
        use super::VecDeque;

        for split in [false, true] {
            let batch = || {
                (0..11u8)
                    .map(|id| {
                        let header = super::Header::Heap(vec![4 * id, 4 * id + 1]);
                        let bytes = Bytes::from(vec![4 * id + 2, 4 * id + 3]);
                        if id == 9 && split {
                            let spans = vec![bytes.slice(..1), Bytes::new(), bytes.slice(1..)];
                            Outbound::with_spans(header, 2, spans, super::Arc::new(()))
                        } else if id % 2 == 1 {
                            Outbound::new(header, bytes)
                        } else {
                            Outbound::new(header, Bytes::new())
                        }
                    })
                    .collect::<VecDeque<_>>()
            };
            let wire: Vec<_> = (0..11u8)
                .flat_map(|id| 4 * id..4 * id + if id % 2 == 1 { 4 } else { 2 })
                .collect();
            for cut in 0..=wire.len() {
                let mut frames = batch();
                FrameSocket::with_slices(
                    frames.iter().flat_map(Outbound::parts),
                    0,
                    |mut slices| {
                        assert_eq!(slices.len(), 16 + usize::from(split));
                        IoSlice::advance_slices(&mut slices, cut);
                        assert!(slices.iter().flat_map(|s| s.iter()).eq(&wire[cut..]));
                        Ok(())
                    },
                )
                .unwrap();

                // A later frame entered the queue during the direct write.
                let mut state = SenderState {
                    max_frames: frames.len() + 1,
                    max_bytes: wire.len() - cut + 1,
                    frames: VecDeque::from([vec![255].into()]),
                    queued_bytes: 1,
                    ..SenderState::default()
                };
                assert!(state.requeue_unsent(&mut frames, wire.len(), cut));
                assert_eq!(state.queued_bytes, state.max_bytes);
                let (queued, offset) = state.take_batch().unwrap();
                assert_eq!(state.head_offset, 0);
                assert_eq!(state.queued_bytes, 0);
                assert!(offset < queued[0].len());
                assert_eq!(
                    frames.iter().map(Outbound::len).sum::<usize>() + offset,
                    cut
                );
                FrameSocket::with_slices(
                    queued.iter().flat_map(Outbound::parts),
                    offset,
                    |slices| {
                        assert!(slices.iter().all(|s| !s.is_empty()));
                        let actual = slices.iter().flat_map(|s| s.iter().copied());
                        assert!(
                            actual.eq(wire[cut..].iter().copied().chain([255])),
                            "cut {cut}"
                        );
                        Ok(())
                    },
                )
                .unwrap();
            }
        }
    }

    #[test]
    fn next_frame_does_not_preallocate_claimed_header_length() {
        TestSchedule::once(|| {
            #[cfg(not(feature = "shuttle"))]
            let (mut sender, receiver) = {
                let (sender, receiver) = UnixStream::pair().unwrap();
                (sender, FrameSocket::new(receiver).unwrap())
            };
            #[cfg(feature = "shuttle")]
            let (mut sender, receiver) = FrameSocket::pair().unwrap();

            let mut frames = FrameReceiver::new(receiver);
            let initial_capacity = frames.read.capacity();
            assert_eq!(initial_capacity, FrameReceiver::READ_AHEAD);

            // Feed an 8-byte header claiming 512 MiB plus 4 payload bytes.
            let claimed_len: u64 = 512 << 20;
            let mut partial = Vec::from(claimed_len.to_le_bytes());
            partial.extend_from_slice(&[1, 2, 3, 4]);
            sender.write_all(&partial).unwrap();

            assert!(frames.fill().unwrap());
            assert!(
                frames
                    .next_frame(FrameSocket::MOST_BYTES)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(frames.read.len(), 12);
            assert_eq!(
                frames.read.capacity(),
                initial_capacity,
                "incomplete header must not pre-allocate 512 MiB"
            );
        });
    }

    #[test]
    fn frame_sender_closes_and_shuts_down_when_queue_limits_are_exceeded() {
        TestSchedule::once(|| {
            for (max_frames, max_bytes, payload_len, sends) in [
                // Exceed frame count limit while peer does not read.
                (4, 4 << 20, 64 << 10, 64),
                // Exceed queued byte limit while peer does not read.
                (1024, 32 << 10, 128 << 10, 8),
            ] {
                #[cfg(not(feature = "shuttle"))]
                let (sender_sock, receiver_sock) = {
                    let (a, b) = UnixStream::pair().unwrap();
                    (
                        FrameSocket::new(a)
                            .unwrap()
                            .with_io_timeout(Duration::from_millis(50))
                            .unwrap(),
                        b,
                    )
                };
                #[cfg(feature = "shuttle")]
                let (sender_sock, receiver_sock) = FrameSocket::pair().unwrap();

                let sender =
                    FrameSender::start_with_limits(sender_sock, max_frames, max_bytes).unwrap();
                let frame = vec![0xAB; payload_len];
                for _ in 0..sends {
                    sender.send(vec![frame.clone()]);
                }
                assert!(
                    sender.queue.state().closed,
                    "queue overflow (max_frames={max_frames}, max_bytes={max_bytes}) must close sender"
                );
                assert!(sender.queue.state().frames.is_empty());
                assert_eq!(sender.queue.state().queued_bytes, 0);

                // Drain whatever fit in the kernel/pipe buffer before shutdown, then observe EOF.
                let mut drain = [0_u8; 64 << 10];
                loop {
                    #[cfg(not(feature = "shuttle"))]
                    let n = (&receiver_sock).read(&mut drain).unwrap();
                    #[cfg(feature = "shuttle")]
                    let n = (&receiver_sock).read(&mut drain).unwrap();
                    if n == 0 {
                        break;
                    }
                }
                drop(sender);
            }
        });
    }

    #[cfg(all(target_vendor = "apple", not(feature = "shuttle")))]
    #[test]
    fn apple_client_hands_off_partial_and_blocked_writes_without_a_socket_wait() {
        use std::time::Instant;

        let (client, mut peer) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(client).unwrap();
        let mut reader = FrameReceiver::new(socket.try_clone().unwrap());
        let sender = FrameSender::start(socket).unwrap();
        sender.share_shutdown_and_relay(&mut reader);
        assert!(
            rustix::fs::fcntl_getfl(&reader.socket)
                .unwrap()
                .contains(rustix::fs::OFlags::NONBLOCK)
        );

        let payload = vec![1; 2 << 20];
        let start = Instant::now();
        let sent = sender
            .queue
            .socket
            .send_some(&[std::io::IoSlice::new(&payload)])
            .unwrap();
        assert!(sent > 0 && sent < payload.len());
        assert_eq!(
            sender
                .queue
                .socket
                .send_some(&[std::io::IoSlice::new(b"x")])
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::WouldBlock
        );
        sender.send(vec![vec![2; 8192]]);
        let elapsed = start.elapsed();
        assert!(
            elapsed < FrameSocket::RECHECK / 2,
            "inline writes took {elapsed:?}"
        );
        assert!(sender.queue.state().has_pending_frames());

        // Drain the queued suffix and exercise the reader on the same file description.
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut received = vec![0; sent + 8192];
        peer.read_exact(&mut received).unwrap();
        assert_eq!(received[..sent], payload[..sent]);
        assert_eq!(received[sent..], [2; 8192]);
        peer.write_all(&1u64.to_le_bytes()).unwrap();
        peer.write_all(b"x").unwrap();
        assert_eq!(reader.receive(1).unwrap().unwrap(), &b"x"[..]);
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn frame_socket_send_all_times_out_when_peer_stops_reading() {
        let (sender_end, _stalled_peer) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(sender_end)
            .unwrap()
            .with_io_timeout(Duration::from_millis(50))
            .unwrap();
        let big = vec![0xCD; 4 << 20];
        let err = socket.send_all(&[big]).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn frame_receiver_marks_idle_after_would_block_and_clears_on_data() {
        let (mut sender, receiver_end) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(receiver_end).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_millis(10)))
            .unwrap();
        let mut frames = FrameReceiver::new(socket);
        assert!(!frames.idle);

        let err = frames.receive(FrameSocket::MOST_BYTES).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
        assert!(
            frames.idle,
            "idle RECHECK timeout must skip SpinWait on subsequent polls"
        );

        let mut encoded = Vec::from((3u64).to_le_bytes());
        encoded.extend_from_slice(b"abc");
        sender.write_all(&encoded).unwrap();
        let body = frames.receive(FrameSocket::MOST_BYTES).unwrap().unwrap();
        assert_eq!(&body[..], b"abc");
        assert!(!frames.idle, "incoming bytes restore active spinning");
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn peer_closed_frame_socket_handles_timeouts_and_drains_buffered_frame() {
        // 1. Pre-`new` peer close: Darwin rejects `SO_NOSIGPIPE` with `BrokenPipe` rather than
        //    returning an un-armed socket; Linux uses per-send `MSG_NOSIGNAL` and fails on send.
        let (peer, stream) = UnixStream::pair().unwrap();
        drop(peer);
        #[cfg(target_vendor = "apple")]
        assert_eq!(
            FrameSocket::new(stream)
                .err()
                .expect("peer closed before FrameSocket::new")
                .kind(),
            std::io::ErrorKind::BrokenPipe
        );
        #[cfg(not(target_vendor = "apple"))]
        {
            let socket = FrameSocket::new(stream).unwrap();
            assert_eq!(
                socket.send(b"gone").unwrap_err().kind(),
                std::io::ErrorKind::BrokenPipe
            );
        }

        // 2. Post-`new` peer close with an unread buffered frame: userspace `Duration::ZERO`
        //    validation still fails with `InvalidInput`, valid timeout updates succeed even after
        //    Darwin XNU disconnects `so_pcb`, sends fail with `BrokenPipe` (no `SIGPIPE`), and
        //    buffered frames remain readable until `EOF`.
        let (mut peer, stream) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(stream).unwrap();
        let mut encoded = Vec::from((5u64).to_le_bytes());
        encoded.extend_from_slice(b"hello");
        peer.write_all(&encoded).unwrap();
        drop(peer);

        assert_eq!(
            socket
                .set_read_timeout(Some(Duration::ZERO))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        #[cfg(target_vendor = "apple")]
        assert_eq!(
            socket
                .set_write_timeout(Some(Duration::ZERO))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );

        socket.set_read_timeout(Some(FrameSocket::RECHECK)).unwrap();
        #[cfg(target_vendor = "apple")]
        socket
            .set_write_timeout(Some(Duration::from_millis(20)))
            .unwrap();
        let socket = socket.with_io_timeout(Duration::from_millis(20)).unwrap();
        assert_eq!(
            socket.send(b"gone").unwrap_err().kind(),
            std::io::ErrorKind::BrokenPipe
        );

        let mut frames = FrameReceiver::new(socket);
        let body = frames.receive(FrameSocket::MOST_BYTES).unwrap().unwrap();
        assert_eq!(&body[..], b"hello");
        assert!(frames.receive(FrameSocket::MOST_BYTES).unwrap().is_none());
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn relay_wakes_bulk_waiter_on_overflow_or_peer_close() {
        use std::sync::Arc;
        use std::sync::mpsc;
        use std::task::Context;
        use std::task::Wake;
        use std::task::Waker;
        use std::thread;
        use std::time::Instant;

        struct WakeThread(mpsc::Sender<thread::ThreadId>);
        impl Wake for WakeThread {
            fn wake(self: Arc<Self>) {
                self.0.send(thread::current().id()).unwrap();
            }
        }

        for overflow in [true, false] {
            let (socket, stalled_peer) = UnixStream::pair().unwrap();
            let sender =
                FrameSender::start_with_limits(FrameSocket::new(socket).unwrap(), 4, 4 << 20)
                    .unwrap();
            sender.send(vec![vec![1; 4 << 20]]);
            let deadline = Instant::now() + Duration::from_secs(2);
            while !sender.queue.state().writing {
                assert!(Instant::now() < deadline, "writer did not start");
                thread::yield_now();
            }
            sender.send(vec![vec![2; 3 << 20]]);
            let (tx, rx) = mpsc::channel();
            let waker = Waker::from(Arc::new(WakeThread(tx)));
            let mut bulk = std::pin::pin!(sender.send_backpressured(vec![3]));
            let mut cx = Context::from_waker(&waker);
            assert!(bulk.as_mut().poll(&mut cx).is_pending());
            if overflow {
                sender.send(vec![vec![4; 2 << 20]]);
            } else {
                drop(stalled_peer);
            }
            assert_ne!(
                rx.recv_timeout(Duration::from_secs(3)).unwrap(),
                sender.writer.as_ref().unwrap().thread().id()
            );
            assert!(bulk.as_mut().poll(&mut cx).is_ready());
        }
    }

    #[test]
    fn send_failures_close_the_socket_and_wake_room_waiters() {
        use std::io::ErrorKind;
        use std::sync::Arc;
        use std::task::Context;
        use std::task::Wake;
        use std::task::Waker;

        use crate::io::sync::atomic::AtomicBool;
        use crate::io::sync::atomic::Ordering;
        use crate::io::waker_relay::WakerRelay;

        #[derive(Debug)]
        enum Failure {
            BrokenPipe,
            RemainderOverflow,
            Batch,
        }

        struct Woke(AtomicBool);
        impl Wake for Woke {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Release);
            }
        }

        TestSchedule::once(|| {
            for failure in [
                Failure::BrokenPipe,
                Failure::RemainderOverflow,
                Failure::Batch,
            ] {
                #[cfg(not(feature = "shuttle"))]
                let (socket, _peer) = {
                    let (a, b) = UnixStream::pair().unwrap();
                    (FrameSocket::new(a).unwrap(), b)
                };
                #[cfg(feature = "shuttle")]
                let (socket, _peer) = FrameSocket::pair().unwrap();
                let mut sender = FrameSender::start_with_limits(socket, 1, 1).unwrap();
                let writer = sender.writer.take().unwrap();
                let queue = &sender.queue;
                // Hold the socket and fill the queue behind the active write.
                let mut direct = {
                    let mut state = queue.state();
                    let mut frames = state.start_send(queue, [vec![1].into()].into(), 1).unwrap();
                    if matches!(failure, Failure::Batch) {
                        state.finish_direct_send(
                            queue,
                            &mut frames,
                            1,
                            Err(ErrorKind::WouldBlock.into()),
                        );
                        state.take_batch().unwrap().0
                    } else {
                        frames
                    }
                };
                sender.send(vec![vec![2]]);
                let woke = Arc::new(Woke(AtomicBool::new(false)));
                let waker = WakerRelay::inline_safe_waker(Waker::from(Arc::clone(&woke)));
                let mut cx = Context::from_waker(&waker);
                let mut bulk = std::pin::pin!(sender.send_backpressured(vec![3]));
                assert!(bulk.as_mut().poll(&mut cx).is_pending());

                let mut state = queue.state();
                match failure {
                    Failure::BrokenPipe => state.finish_direct_send(
                        queue,
                        &mut direct,
                        1,
                        Err(ErrorKind::BrokenPipe.into()),
                    ),
                    Failure::RemainderOverflow => state.finish_direct_send(
                        queue,
                        &mut direct,
                        1,
                        Err(ErrorKind::WouldBlock.into()),
                    ),
                    Failure::Batch => state.finish_batch(queue, Err(ErrorKind::BrokenPipe.into())),
                }
                assert!(state.closed, "{failure:?}");
                drop(state);
                writer.join().unwrap();
                assert!(woke.0.load(Ordering::Acquire), "{failure:?}");
                assert!(bulk.as_mut().poll(&mut cx).is_ready(), "{failure:?}");
            }
        });
    }

    #[cfg(feature = "object-store")]
    #[test]
    fn direct_send_remainder_precedes_queued_and_backpressured_frames() {
        use std::task::Context;

        use futures_util::task::noop_waker_ref;

        TestSchedule::once(|| {
            #[cfg(not(feature = "shuttle"))]
            let (socket, peer) = {
                let (a, b) = UnixStream::pair().unwrap();
                (FrameSocket::new(a).unwrap(), b)
            };
            #[cfg(feature = "shuttle")]
            let (socket, peer) = FrameSocket::pair().unwrap();
            let sender = FrameSender::start_with_limits(socket, 4, 8).unwrap();
            assert!(sender.try_send_uncongested(vec![0]));

            // Hold a direct write across concurrent submissions. Only its first byte fits.
            let queue = &sender.queue;
            let mut direct = queue
                .state()
                .start_send(queue, [vec![1, 2].into()].into(), 2)
                .unwrap();
            sender.send(vec![vec![3, 4]]);
            assert!(sender.try_send_uncongested(vec![5]));
            assert!(!sender.try_send_uncongested(vec![6]));
            let mut bulk = std::pin::pin!(sender.send_backpressured(vec![7]));
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(bulk.as_mut().poll(&mut cx).is_pending());
            assert!(bulk.as_mut().poll(&mut cx).is_pending());
            assert_eq!(queue.state().room_waiters.len(), 1);
            queue
                .state()
                .finish_direct_send(queue, &mut direct, 2, Ok(1));

            #[cfg(not(feature = "shuttle"))]
            pollster::block_on(bulk);
            #[cfg(feature = "shuttle")]
            shuttle::future::block_on(bulk);
            let mut received = [0; 6];
            (&peer).read_exact(&mut received).unwrap();
            assert_eq!(received, [0, 2, 3, 4, 5, 7]);
            sender.close();
            assert!(!sender.try_send_uncongested(vec![8]));
        });
    }

    #[test]
    fn send_backpressured_waits_for_drain_without_closing_sender() {
        TestSchedule::check(|| {
            #[cfg(not(feature = "shuttle"))]
            let (sender_sock, mut receiver_sock) = {
                let (a, b) = UnixStream::pair().unwrap();
                (FrameSocket::new(a).unwrap(), b)
            };
            #[cfg(feature = "shuttle")]
            let (sender_sock, receiver_sock) = FrameSocket::pair().unwrap();

            let max_bytes = 64 << 10;
            let sender = std::sync::Arc::new(
                FrameSender::start_with_limits(sender_sock, 16, max_bytes).unwrap(),
            );
            let chunk_len = 16 << 10;
            let chunks = 48usize;
            let total_bytes = chunk_len * chunks;

            let reader = thread::spawn(move || {
                #[cfg(not(feature = "shuttle"))]
                thread::sleep(Duration::from_millis(40));
                #[cfg(feature = "shuttle")]
                thread::yield_now();
                let mut got = Vec::with_capacity(total_bytes);
                let mut buf = [0_u8; 8192];
                while got.len() < total_bytes {
                    #[cfg(not(feature = "shuttle"))]
                    let n = receiver_sock.read(&mut buf).unwrap();
                    #[cfg(feature = "shuttle")]
                    let n = (&receiver_sock).read(&mut buf).unwrap();
                    assert!(n > 0, "sender closed prematurely under backpressure");
                    got.extend_from_slice(&buf[..n]);
                }
                got
            });

            let send_all_chunks = async {
                for idx in 0..chunks {
                    sender.send_backpressured(vec![idx as u8; chunk_len]).await;
                }
            };
            #[cfg(not(feature = "shuttle"))]
            pollster::block_on(send_all_chunks);
            #[cfg(feature = "shuttle")]
            shuttle::future::block_on(send_all_chunks);

            let received = reader.join().unwrap();
            assert!(!sender.queue.state().closed);
            assert_eq!(received.len(), total_bytes);
            for (idx, piece) in received.chunks_exact(chunk_len).enumerate() {
                assert!(piece.iter().all(|&b| b == idx as u8));
            }
        });
    }

    #[cfg(feature = "object-store")]
    #[test]
    fn oversized_backpressured_send_closes_empty_queue_without_parking() {
        TestSchedule::once(|| {
            #[cfg(not(feature = "shuttle"))]
            let (socket, _peer) = {
                let (a, b) = UnixStream::pair().unwrap();
                (FrameSocket::new(a).unwrap(), b)
            };
            #[cfg(feature = "shuttle")]
            let (socket, _peer) = FrameSocket::pair().unwrap();

            let sender = FrameSender::start_with_limits(socket, 4, 8).unwrap();
            #[cfg(not(feature = "shuttle"))]
            pollster::block_on(sender.send_backpressured(vec![0; 9]));
            #[cfg(feature = "shuttle")]
            shuttle::future::block_on(sender.send_backpressured(vec![0; 9]));

            let state = sender.queue.state();
            assert!(state.closed);
            assert!(state.room_waiters.is_empty());
        });
    }
}
