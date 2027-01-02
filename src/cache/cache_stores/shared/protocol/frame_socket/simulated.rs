//! Bounded in-process byte streams. Only the transport changes: frames, sender,
//! client connection and owner sessions are the production implementations.
use std::collections::VecDeque;
use std::io::Read;
use std::io::{self};
use std::sync::Arc;
use std::time::Duration;

use super::super::region::RegionDescriptor;
use crate::io::file_system::FileIdentity;
use crate::io::file_system::OpenFile;
use crate::io::sync::Condvar;
use crate::io::sync::Mutex;
use crate::io::sync::mpsc;
use crate::io::sync::thread;
use crate::io::time::Clock;

struct ListenerRegistration {
    file: FileIdentity,
    connections: mpsc::Sender<FrameSocket>,
}

#[derive(Clone, Default)]
pub(crate) struct Transport {
    clock: Clock,
    listeners: Arc<Mutex<Vec<ListenerRegistration>>>,
    fail_listen: Arc<Mutex<bool>>,
    handshakes: Arc<(Mutex<bool>, Condvar)>,
    partial: bool,
    sender_limits: Option<(usize, usize)>,
    loses_wakeups: bool,
    region_bytes: Option<u64>,
    coalesces_frames: bool,
}

#[expect(
    clippy::unwrap_in_result,
    clippy::unwrap_used,
    reason = "A poisoned lock invalidates the queue state."
)]
impl Transport {
    #[cfg(any(test, feature = "__fuzz"))]
    pub(crate) fn clock(&self) -> &Clock {
        &self.clock
    }

    #[cfg(all(feature = "object-store", any(test, feature = "__fuzz")))]
    pub(in crate::cache) fn advance_clock(&self, delta: Duration) {
        self.clock.advance(delta);
    }

    /// A shutdown wakes no thread already waiting to read its own end, as macOS may lose that
    /// wakeup (`doc/11-shared-mode.md`, decision 7): such a thread wakes as its peer closes, or
    /// as it looks again once `FrameSocket::RECHECK` is up.
    #[cfg(all(feature = "object-store", any(test, feature = "__fuzz")))]
    pub(crate) fn losing_shutdown_wakeups(mut self) -> Self {
        self.loses_wakeups = true;
        self
    }

    #[cfg(any(test, feature = "__fuzz"))]
    pub(crate) fn with_region_bytes(mut self, bytes: u64) -> Self {
        self.region_bytes = Some(bytes);
        self
    }

    pub(in crate::cache::cache_stores::shared) fn region_bytes(&self) -> Option<u64> {
        self.region_bytes
    }

    /// Alternates sub-header / mid-frame partial reads with yield-then-drain bursts so
    /// `FrameReceiver` exercises partial-frame assembly and coalesced `[EndRead, StartRead]`
    /// batches in a single `fill()`.
    #[cfg(all(feature = "object-store", any(test, feature = "__fuzz")))]
    pub(crate) fn coalescing_frames(mut self) -> Self {
        self.coalesces_frames = true;
        self
    }

    #[cfg(all(feature = "object-store", any(test, feature = "__fuzz")))]
    pub(in crate::cache) fn with_partial_direct_sends(mut self) -> Self {
        self.partial = true;
        self
    }

    #[cfg(all(feature = "object-store", any(test, feature = "__fuzz")))]
    pub(in crate::cache) fn with_sender_limits(mut self, frames: usize, bytes: usize) -> Self {
        assert!(frames >= 64 && bytes >= 2 * crate::cache::BLOCK_SIZE + 65_536);
        self.sender_limits = Some((frames, bytes));
        self
    }

    #[cfg(all(feature = "object-store", any(test, feature = "__fuzz")))]
    pub(in crate::cache) fn fail_next_listen(&self) {
        *self.fail_listen.lock().unwrap() = true;
    }

    #[cfg(any(test, feature = "__fuzz"))]
    pub(in crate::cache) fn hold_handshakes(&self) {
        *self.handshakes.0.lock().unwrap() = true;
    }

    #[cfg(any(test, feature = "__fuzz"))]
    pub(in crate::cache) fn release_handshakes(&self) {
        *self.handshakes.0.lock().unwrap() = false;
        self.handshakes.1.notify_all();
    }

    pub(in crate::cache::cache_stores::shared) fn await_handshake(&self) {
        let (held, changed) = &*self.handshakes;
        let mut guard = held.lock().unwrap();
        while *guard {
            guard = changed.wait(guard).unwrap();
        }
    }

    pub(in crate::cache::cache_stores::shared) fn listen(
        &self,
        file: FileIdentity,
    ) -> io::Result<Listener> {
        let mut listeners = self.listeners.lock().unwrap();
        if std::mem::take(&mut *self.fail_listen.lock().unwrap())
            || listeners.iter().any(|listener| listener.file == file)
        {
            return Err(io::ErrorKind::AddrInUse.into());
        }
        let (send, receive) = mpsc::channel();
        listeners.push(ListenerRegistration {
            file,
            connections: send,
        });
        Ok(Listener(receive))
    }
    pub(in crate::cache::cache_stores::shared) fn connect(
        &self,
        file: FileIdentity,
    ) -> io::Result<FrameSocket> {
        let listeners = self.listeners.lock().unwrap();
        let listener = listeners
            .iter()
            .find(|listener| listener.file == file)
            .ok_or(io::ErrorKind::ConnectionRefused)?;
        let (mut client, owner) = FrameSocket::pair_on(
            self.clock.clone(),
            self.loses_wakeups,
            self.coalesces_frames,
        )?;
        client.partial = self.partial;
        client.sender_limits = self.sender_limits;
        listener
            .connections
            .send(owner)
            .map_err(|_| io::ErrorKind::ConnectionRefused)?;
        Ok(client)
    }
    pub(in crate::cache::cache_stores::shared) fn remove(&self, file: FileIdentity) {
        self.listeners
            .lock()
            .unwrap()
            .retain(|listener| listener.file != file);
    }
}
pub(in crate::cache::cache_stores::shared) struct Listener(mpsc::Receiver<FrameSocket>);
impl Listener {
    #[cfg(all(test, feature = "object-store"))]
    pub(in crate::cache::cache_stores::shared) fn accept(&self) -> io::Result<(FrameSocket, ())> {
        self.0
            .recv()
            .map(|socket| (socket, ()))
            .map_err(|_| io::ErrorKind::ConnectionAborted.into())
    }

    pub(in crate::cache::cache_stores::shared) fn incoming(
        &self,
    ) -> impl Iterator<Item = io::Result<FrameSocket>> + '_ {
        std::iter::from_fn(|| self.0.recv().ok().map(Ok))
    }
}

#[derive(Default)]
struct Pipe {
    state: Mutex<PipeState>,
    changed: Condvar,
}
#[derive(Default)]
struct PipeState {
    bytes: VecDeque<u8>,
    closed: bool,
    /// Threads asleep on the pipe whose wakeup a shutdown lost, and when: one sees the shutdown
    /// once a notify reaches it, or once its wait times out.
    unnoticed: Vec<(thread::ThreadId, Duration)>,
    session: Option<thread::Thread>,
    readers: Vec<thread::Thread>,
    descriptors: Option<(OpenFile, Option<RegionDescriptor>)>,
    read_steps: usize,
    send_steps: usize,
}
impl Pipe {
    fn notify(&self, state: &mut PipeState) {
        state.unnoticed.clear();
        self.changed.notify_all();
        for reader in &state.readers {
            reader.unpark();
        }
        if let Some(session) = &state.session {
            session.unpark();
        }
    }

    /// Wakes the peer's writers waiting for room, not this end's readers.
    fn notify_writers(&self) {
        self.changed.notify_all();
    }
}

#[derive(Clone)]
pub(in crate::cache::cache_stores::shared) struct FrameSocket {
    incoming: Arc<Pipe>,
    outgoing: Arc<Pipe>,
    life: Arc<()>,
    partial: bool,
    sender_limits: Option<(usize, usize)>,
    clock: Clock,
    timeout: Arc<Mutex<Option<Duration>>>,
    loses_wakeups: bool,
    coalesces_frames: bool,
}

#[expect(
    clippy::unwrap_in_result,
    clippy::unwrap_used,
    reason = "A poisoned lock invalidates the queue state."
)]
impl FrameSocket {
    const FRAGMENT_STEPS: [usize; 6] = [3, 7, Self::CAPACITY, 1, 19, Self::CAPACITY];

    /// Zero when the pipe holds nothing: a read here never parks.
    pub(super) fn sender_limits(&self) -> Option<(usize, usize)> {
        self.sender_limits
    }

    pub(super) fn read_queued_into(&self, buffer: &mut bytes::BytesMut) -> io::Result<usize> {
        let mut state = self.incoming.state.lock().unwrap();
        let read = (buffer.capacity() - buffer.len()).min(state.bytes.len());
        buffer.extend(state.bytes.drain(..read));
        self.incoming.notify(&mut state);
        Ok(read)
    }

    pub(super) fn read_into(&self, buffer: &mut bytes::BytesMut) -> io::Result<usize> {
        let avail = (buffer.capacity() - buffer.len()).min(Self::CAPACITY);
        let limit = if self.coalesces_frames {
            let step = {
                let mut state = self.incoming.state.lock().unwrap();
                let step = Self::FRAGMENT_STEPS[state.read_steps % Self::FRAGMENT_STEPS.len()];
                state.read_steps = state.read_steps.wrapping_add(1);
                step
            };
            if step == Self::CAPACITY {
                // Let back-to-back peer frames (e.g. `EndRead` followed immediately by
                // `StartRead` + `Finish`) land in the pipe before draining the burst.
                thread::yield_now();
            }
            avail.min(step)
        } else {
            avail
        };
        let mut bytes = vec![0; limit];
        let read = (&*self).read(&mut bytes)?;
        buffer.extend_from_slice(&bytes[..read]);
        Ok(read)
    }

    /// Simulated time stands still while a thread spins: a read here sleeps at once.
    pub(super) fn spin_until_readable(&self) -> io::Result<()> {
        Ok(())
    }

    pub(in crate::cache::cache_stores::shared) const MOST_BYTES: u64 = 1 << 31;
    pub(in crate::cache::cache_stores::shared) const RECHECK: Duration = Duration::from_secs(1);
    const CAPACITY: usize = 64 << 10;

    pub(in crate::cache::cache_stores::shared) fn new(socket: Self) -> io::Result<Self> {
        Ok(socket)
    }
    #[cfg(test)]
    pub(in crate::cache::cache_stores::shared) fn pair() -> io::Result<(Self, Self)> {
        Self::pair_on(Default::default(), false, false)
    }
    fn pair_on(
        clock: Clock,
        loses_wakeups: bool,
        coalesces_frames: bool,
    ) -> io::Result<(Self, Self)> {
        let (a, b) = (Arc::new(Pipe::default()), Arc::new(Pipe::default()));
        Ok((
            Self {
                incoming: Arc::clone(&a),
                outgoing: Arc::clone(&b),
                life: Arc::new(()),
                partial: false,
                sender_limits: None,
                clock: clock.clone(),
                timeout: Arc::new(Mutex::new(None)),
                loses_wakeups,
                coalesces_frames,
            },
            Self {
                incoming: b,
                outgoing: a,
                life: Arc::new(()),
                partial: false,
                sender_limits: None,
                clock,
                timeout: Arc::new(Mutex::new(None)),
                loses_wakeups,
                coalesces_frames,
            },
        ))
    }
    pub(in crate::cache::cache_stores::shared) fn try_clone(&self) -> io::Result<Self> {
        Ok(self.clone())
    }
    pub(in crate::cache::cache_stores::shared) fn send(&self, frame: &[u8]) -> io::Result<()> {
        self.send_all(&[frame])
    }
    pub(super) fn send_all_slices(&self, frames: &mut [io::IoSlice<'_>]) -> io::Result<()> {
        for frame in frames {
            let mut bytes = &frame[..];
            while !bytes.is_empty() {
                match self.send_chunk(&[io::IoSlice::new(bytes)], false) {
                    Ok(sent) => bytes = &bytes[sent..],
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        let mut state = self.outgoing.state.lock().unwrap();
                        while state.bytes.len() == Self::CAPACITY && !state.closed {
                            state = self.outgoing.changed.wait(state).unwrap();
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }
    pub(super) fn send_some(&self, frames: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.send_chunk(frames, self.partial)
    }

    fn send_chunk(&self, frames: &[io::IoSlice<'_>], partial: bool) -> io::Result<usize> {
        let mut state = self.outgoing.state.lock().unwrap();
        if state.closed {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let mut room = Self::CAPACITY - state.bytes.len();
        if room == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        if partial {
            room = room.min([13, 257, 4096][state.send_steps % 3]);
            state.send_steps += 1;
        }
        let before = room;
        for frame in frames {
            let bytes = &frame[..];
            let sent = room.min(bytes.len());
            state.bytes.extend(&bytes[..sent]);
            room -= sent;
            if room == 0 {
                break;
            }
        }
        self.outgoing.notify(&mut state);
        Ok(before - room)
    }
    pub(in crate::cache::cache_stores::shared) fn set_read_timeout(
        &self,
        timeout: Option<Duration>,
    ) -> io::Result<()> {
        *self.timeout.lock().unwrap() = timeout;
        Ok(())
    }
    pub(in crate::cache::cache_stores::shared) fn shut_down(&self) {
        for pipe in [&self.incoming, &self.outgoing] {
            let mut state = pipe.state.lock().unwrap();
            state.closed = true;
            if self.loses_wakeups && Arc::ptr_eq(pipe, &self.incoming) {
                let now = self.clock.now();
                let asleep = state.readers.iter().chain(&state.session);
                state.unnoticed = asleep.map(|thread| (thread.id(), now)).collect();
                pipe.notify_writers();
            } else {
                pipe.notify(&mut state);
            }
        }
        // On another core, the peer woken runs at once: before the shutter's next step.
        thread::yield_now();
    }
    pub(in crate::cache::cache_stores::shared) fn ready(&self, poll_incoming: bool) -> bool {
        let mut state = self.incoming.state.lock().unwrap();
        state.session = Some(thread::current());
        (poll_incoming && !state.bytes.is_empty()) || self.closed_for_me(&state, Self::RECHECK)
    }

    /// Shuttle wakes a parked thread spuriously, which would show it a shutdown whose wakeup
    /// was lost: such a thread sees it only once noticed, or once a wait of `timeout` is up.
    fn closed_for_me(&self, state: &PipeState, timeout: Duration) -> bool {
        let me = thread::current().id();
        let now = self.clock.now();
        state.closed
            && !(state.unnoticed.iter())
                .any(|&(thread, since)| thread == me && now < since + timeout)
    }

    /// The thread wakes at the clock's next advance, to look again, as a `poll` that waits
    /// `RECHECK` at most does.
    pub(in crate::cache::cache_stores::shared) fn recheck_later(&self) {
        self.clock.register_timer();
    }

    pub(in crate::cache::cache_stores::shared) fn now(&self) -> Duration {
        self.clock.now()
    }
    pub(in crate::cache::cache_stores::shared) fn send_descriptors(
        &self,
        file: OpenFile,
        region: Option<RegionDescriptor>,
    ) {
        self.outgoing.state.lock().unwrap().descriptors = Some((file, region));
    }
    pub(in crate::cache::cache_stores::shared) fn take_descriptors(
        &self,
    ) -> Option<(OpenFile, Option<RegionDescriptor>)> {
        self.incoming.state.lock().unwrap().descriptors.take()
    }
}

#[expect(
    clippy::unwrap_in_result,
    clippy::unwrap_used,
    reason = "A poisoned lock invalidates the queue state."
)]
impl Read for &FrameSocket {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let timeout = *self.timeout.lock().unwrap();
        let deadline = timeout.map(|timeout| self.clock.now() + timeout);
        let recheck = timeout.unwrap_or(FrameSocket::RECHECK);
        let mut state = self.incoming.state.lock().unwrap();
        while state.bytes.is_empty() && !self.closed_for_me(&state, recheck) {
            if let Some(deadline) = deadline {
                self.clock.register_timer();
                if self.clock.now() >= deadline {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
            } else if state.closed {
                // Mirror `unix.rs`: `ShutdownBell` bounds lost shutdown wakes by `RECHECK`.
                self.clock.register_timer();
            }
            let current = thread::current();
            if !state
                .readers
                .iter()
                .any(|reader| reader.id() == current.id())
            {
                state.readers.push(current);
            }
            drop(state);
            thread::park();
            state = self.incoming.state.lock().unwrap();
        }
        let read = bytes.len().min(state.bytes.len());
        for byte in &mut bytes[..read] {
            *byte = state.bytes.pop_front().unwrap();
        }
        self.incoming.notify(&mut state);
        Ok(read)
    }
}
impl Drop for FrameSocket {
    fn drop(&mut self) {
        if !std::thread::panicking() && Arc::strong_count(&self.life) == 1 {
            self.shut_down();
        }
    }
}

impl io::Write for FrameSocket {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.send(bytes)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
