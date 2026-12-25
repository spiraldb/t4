//! Frame parsing and ordered sending, shared by Unix and modeled sockets.
use crate::io::io_task::TaskCompletion;
use crate::io::sync::{
    Arc as SyncArc, Condvar, Mutex, MutexGuard,
    thread::{self, JoinHandle},
};
use crate::io::waker_relay::WakerRelay;
use bytes::{Buf, Bytes, BytesMut};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io;
use std::sync::{Arc, PoisonError};
use std::task::Poll;
use std::time::Duration;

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
    const READ_AHEAD: usize = 64 << 10;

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
        let Some((length, body)) = self.read.split_first_chunk::<{ Self::LENGTH }>() else {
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
        self.read.advance(Self::LENGTH);
        let frame = self.read.split_to(length).freeze();
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        if self.read.is_empty() {
            self.partial_since = None;
        }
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
        {
            frames.socket.share_shutdown(&self.queue.socket);
        }
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        let _ = frames;
        Arc::clone(&self.queue.relay)
    }

    pub(in crate::cache::cache_stores::shared) fn close(&self) {
        self.queue.state().close(&self.queue);
    }

    /// A frame takes a few µs to send: an owner not reading for this long is busy, or stuck.
    pub(in crate::cache::cache_stores::shared) const SEND_WAIT: Duration =
        Duration::from_micros(200);
    const MAX_QUEUED_FRAMES: usize = 4096;
    const MAX_QUEUED_BYTES: usize = 32 << 20;

    pub(in crate::cache::cache_stores::shared) fn start(
        socket: FrameSocket,
        wait: Duration,
    ) -> io::Result<Self> {
        Self::start_with_limits(
            socket,
            wait,
            Self::MAX_QUEUED_FRAMES,
            Self::MAX_QUEUED_BYTES,
        )
    }

    fn start_with_limits(
        socket: FrameSocket,
        wait: Duration,
        max_frames: usize,
        max_bytes: usize,
    ) -> io::Result<Self> {
        #[cfg(target_vendor = "apple")]
        socket.set_write_timeout(Some(wait))?;
        #[cfg(not(target_vendor = "apple"))]
        let _ = wait;
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let (socket, wake) = {
            let (wake, bell) = super::ShutdownWake::pair()?;
            let mut socket = socket;
            socket.set_shutdown_bell(bell);
            (socket, wake)
        };
        let queue = Arc::new(SenderQueue {
            relay: Arc::new(WakerRelay::new("t4-ipc-waker")),
            socket,
            max_frames,
            max_bytes,
            state: Mutex::new(SenderState {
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
        let state = self.queue.state();
        state.writing || !state.frames.is_empty()
    }

    pub(in crate::cache::cache_stores::shared) fn send(&self, frames: Vec<Vec<u8>>) {
        let frames = VecDeque::from(frames);
        let bytes: usize = frames.iter().map(Vec::len).sum();
        {
            let mut state = self.queue.state();
            if state.closed {
                return;
            }
            if !state.frames.is_empty() || state.writing {
                if !state.can_queue(frames.len(), bytes, &self.queue) {
                    state.close(&self.queue);
                    return;
                }
                state.push_back_all(frames, bytes);
                self.queue.waiting.notify_one();
                return;
            }
            // The socket is this caller's till it has sent: others queue meanwhile, unheld.
            state.writing = true;
        }
        self.finish_direct_send(frames, bytes);
    }

    /// Sends `frame` immediately only when the sender queue is below its bulk congestion
    /// watermark, returning `false` without closing the socket if congested so bursty metadata
    /// observations coalesce in `ClientRetirements` instead of overflowing `MAX_QUEUED_FRAMES`.
    #[cfg(feature = "object-store")]
    pub(in crate::cache::cache_stores::shared) fn try_send_uncongested(
        &self,
        frame: Vec<u8>,
    ) -> bool {
        let len = frame.len();
        {
            let mut state = self.queue.state();
            if state.closed || !state.can_queue_bulk(1, len, &self.queue) {
                return false;
            }
            if !state.frames.is_empty() || state.writing {
                state.push_back_all(VecDeque::from([frame]), len);
                self.queue.waiting.notify_one();
                return true;
            }
            state.writing = true;
        }
        self.finish_direct_send(VecDeque::from([frame]), len);
        true
    }

    /// Waits for bulk queue room below half the sender cap before queueing `frame`, leaving
    /// headroom for control frames so large inline `Land` streams never disconnect healthy peers.
    pub(in crate::cache::cache_stores::shared) async fn send_backpressured(&self, frame: Vec<u8>) {
        let mut pending_frame = Some(frame);
        let mut waiter = RoomWaiter(None);
        poll_fn(|cx| {
            loop {
                let frame_len = pending_frame.as_ref().expect("polled after ready").len();
                let mut state = self.queue.state();
                if state.closed {
                    let prev = waiter.0.take();
                    drop(state);
                    if let Some(prev) = prev {
                        prev.cancel();
                    }
                    pending_frame = None;
                    return Poll::Ready(());
                }
                if !state.can_queue_bulk(1, frame_len, &self.queue) {
                    let completion = match &waiter.0 {
                        Some(existing) => SyncArc::clone(existing),
                        None => {
                            let fresh = SyncArc::new(TaskCompletion::new());
                            state.room_waiters.push(SyncArc::clone(&fresh));
                            waiter.0 = Some(SyncArc::clone(&fresh));
                            fresh
                        }
                    };
                    drop(state);
                    if !completion.is_ready() && self.queue.relay.try_start().is_err() {
                        self.close();
                        continue;
                    }
                    if completion.poll_result(cx).is_pending() {
                        return Poll::Pending;
                    }
                    waiter.0 = None;
                    continue;
                }
                let prev = waiter.0.take();
                let frame = pending_frame.take().expect("checked Some");
                if !state.frames.is_empty() || state.writing {
                    state.push_back_all(VecDeque::from([frame]), frame_len);
                    self.queue.waiting.notify_one();
                    drop(state);
                    if let Some(prev) = prev {
                        prev.cancel();
                    }
                    return Poll::Ready(());
                }
                state.writing = true;
                drop(state);
                if let Some(prev) = prev {
                    prev.cancel();
                }
                self.finish_direct_send(VecDeque::from([frame]), frame_len);
                return Poll::Ready(());
            }
        })
        .await;
    }

    fn finish_direct_send(&self, mut frames: VecDeque<Vec<u8>>, mut bytes: usize) {
        let sent = self.queue.socket.send_some(frames.make_contiguous());
        let mut state = self.queue.state();
        state.writing = false;
        if state.closed {
            return;
        }
        match sent {
            Ok(mut sent) => {
                bytes -= sent;
                while let Some(first) = frames.front_mut() {
                    if sent < first.len() {
                        first.drain(..sent);
                        break;
                    }
                    sent -= first.len();
                    frames.pop_front();
                }
                debug_assert_eq!(bytes, frames.iter().map(Vec::len).sum::<usize>());
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(_) => {
                // The peer has gone: the reader sees it too.
                state.close(&self.queue);
                return;
            }
        }
        if !frames.is_empty() {
            if !state.can_queue(frames.len(), bytes, &self.queue) {
                state.close(&self.queue);
                return;
            }
            // What didn't fit goes first, before what others queued meanwhile.
            state.push_front_all(frames, bytes);
        }
        if !state.frames.is_empty() {
            self.queue.waiting.notify_one();
        }
    }
}

impl Drop for FrameSender {
    fn drop(&mut self) {
        // A writer blocked on a socket its peer doesn't read fails.
        self.close();
        if let Some(writer) = self.writer.take()
            && thread::current().id() != writer.thread().id()
        {
            let _ = writer.join();
        }
        self.queue.relay.close();
    }
}

struct RoomWaiter(Option<SyncArc<TaskCompletion<()>>>);

impl Drop for RoomWaiter {
    fn drop(&mut self) {
        if let Some(waiter) = self.0.take() {
            waiter.cancel();
        }
    }
}

struct SenderQueue {
    relay: Arc<WakerRelay>,
    socket: FrameSocket,
    max_frames: usize,
    max_bytes: usize,
    state: Mutex<SenderState>,
    waiting: Condvar,
}

#[derive(Default)]
struct SenderState {
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    wake: super::ShutdownWake,
    frames: VecDeque<Vec<u8>>,
    queued_bytes: usize,
    writing: bool,
    closed: bool,
    room_waiters: Vec<SyncArc<TaskCompletion<()>>>,
}

impl SenderState {
    fn can_queue(
        &self,
        incoming_frames: usize,
        incoming_bytes: usize,
        queue: &SenderQueue,
    ) -> bool {
        self.frames
            .len()
            .checked_add(incoming_frames)
            .is_some_and(|total| total <= queue.max_frames)
            && self
                .queued_bytes
                .checked_add(incoming_bytes)
                .is_some_and(|total| total <= queue.max_bytes)
    }

    fn can_queue_bulk(
        &self,
        incoming_frames: usize,
        incoming_bytes: usize,
        queue: &SenderQueue,
    ) -> bool {
        if self.frames.is_empty() {
            return self.can_queue(incoming_frames, incoming_bytes, queue);
        }
        let bulk_frames = (queue.max_frames / 2).max(1);
        let bulk_bytes = (queue.max_bytes / 2).max(1);
        self.frames
            .len()
            .checked_add(incoming_frames)
            .is_some_and(|total| total <= bulk_frames)
            && self
                .queued_bytes
                .checked_add(incoming_bytes)
                .is_some_and(|total| total <= bulk_bytes)
    }

    fn push_back_all(&mut self, frames: VecDeque<Vec<u8>>, bytes: usize) {
        self.frames.extend(frames);
        self.queued_bytes += bytes;
    }

    fn push_front_all(&mut self, frames: VecDeque<Vec<u8>>, bytes: usize) {
        for frame in frames.into_iter().rev() {
            self.frames.push_front(frame);
        }
        self.queued_bytes += bytes;
    }

    fn drain_all(&mut self) -> (Vec<Vec<u8>>, Vec<SyncArc<TaskCompletion<()>>>) {
        self.queued_bytes = 0;
        let frames = self.frames.drain(..).collect();
        let waiters = std::mem::take(&mut self.room_waiters);
        (frames, waiters)
    }

    fn close(&mut self, queue: &SenderQueue) {
        if self.closed {
            return;
        }
        self.closed = true;
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        self.wake.wake();
        self.frames.clear();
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
            while !state.closed && (state.frames.is_empty() || state.writing) {
                state = self
                    .waiting
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            if state.closed {
                // The writer completes all waiters even if a caller closed the queue.
                let waiters = std::mem::take(&mut state.room_waiters);
                drop(state);
                self.wake_room_waiters(waiters);
                return;
            }
            state.writing = true;
            let (frames, waiters) = state.drain_all();
            drop(state);
            self.wake_room_waiters(waiters);
            let sent = self.socket.send_all(&frames);
            state = self.state();
            state.writing = false;
            if sent.is_err() {
                // The peer has gone: the reader sees it too.
                state.close(self);
            }
        }
    }

    fn state(&self) -> MutexGuard<'_, SenderState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    #[cfg(not(feature = "shuttle"))]
    use std::os::unix::net::UnixStream;
    #[cfg(not(feature = "shuttle"))]
    use std::time::Duration;

    use super::{FrameReceiver, FrameSender, FrameSocket};

    #[test]
    fn next_frame_does_not_preallocate_claimed_header_length() {
        crate::io::test_schedule::TestSchedule::once(|| {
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
        crate::io::test_schedule::TestSchedule::once(|| {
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

                let sender = FrameSender::start_with_limits(
                    sender_sock,
                    FrameSender::SEND_WAIT,
                    max_frames,
                    max_bytes,
                )
                .unwrap();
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
        use std::sync::{Arc, mpsc};
        use std::task::{Context, Wake, Waker};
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
            let sender = FrameSender::start_with_limits(
                FrameSocket::new(socket).unwrap(),
                FrameSender::SEND_WAIT,
                4,
                4 << 20,
            )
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
    fn send_backpressured_waits_for_drain_without_closing_sender() {
        crate::io::test_schedule::TestSchedule::once(|| {
            #[cfg(not(feature = "shuttle"))]
            let (sender_sock, mut receiver_sock) = {
                let (a, b) = UnixStream::pair().unwrap();
                (FrameSocket::new(a).unwrap(), b)
            };
            #[cfg(feature = "shuttle")]
            let (sender_sock, receiver_sock) = FrameSocket::pair().unwrap();

            let max_bytes = 64 << 10;
            let sender = std::sync::Arc::new(
                FrameSender::start_with_limits(sender_sock, FrameSender::SEND_WAIT, 16, max_bytes)
                    .unwrap(),
            );
            let chunk_len = 16 << 10;
            let chunks = 48usize;
            let total_bytes = chunk_len * chunks;

            let reader = crate::io::sync::thread::spawn(move || {
                #[cfg(not(feature = "shuttle"))]
                std::thread::sleep(Duration::from_millis(40));
                #[cfg(feature = "shuttle")]
                crate::io::sync::thread::yield_now();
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
}
