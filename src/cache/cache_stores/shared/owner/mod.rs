#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
use super::protocol::{Listener as UnixListener, Transport};
use crate::io::sync::Mutex;
use crate::io::sync::atomic::{AtomicBool, Ordering};
use crate::io::sync::thread::{self, JoinHandle};
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::PoisonError;
use std::task::{Context, Waker};

use super::protocol::{
    ClientFrame, FrameReceiver, FrameSocket, Hello, OwnerAddress, OwnerFrame, OwnerRegion,
    PROTOCOL_VERSION,
};
use crate::cache::storage::ObjectCache;
use crate::io::error::Result;
use crate::io::file_system::FileIdentity;
use crate::io::sync::Arc;

mod client_reads;
#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
mod session_waker;
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
#[path = "simulated_waker.rs"]
mod session_waker;

use client_reads::ClientReads;
use session_waker::SessionWaker;

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
struct AcceptWake {
    notify: Option<UnixStream>,
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
struct AcceptBell {
    wait: UnixStream,
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
impl AcceptWake {
    fn pair() -> std::io::Result<(Self, AcceptBell)> {
        let (notify, wait) = UnixStream::pair()?;
        #[cfg(target_vendor = "apple")]
        rustix::net::sockopt::set_socket_nosigpipe(&notify, true)?;
        notify.set_nonblocking(true)?;
        wait.set_nonblocking(true)?;
        Ok((
            Self {
                notify: Some(notify),
            },
            AcceptBell { wait },
        ))
    }

    fn wake(&mut self) {
        if let Some(notify) = self.notify.take() {
            let _ = rustix::net::send(&notify, &[1], FrameSocket::SEND_FLAGS);
            drop(notify);
        }
    }
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
impl AcceptBell {
    fn wait_ready(&self, listener: &UnixListener) -> std::io::Result<bool> {
        let mut ready = [
            rustix::event::PollFd::new(listener, rustix::event::PollFlags::IN),
            rustix::event::PollFd::new(&self.wait, rustix::event::PollFlags::IN),
        ];
        loop {
            match rustix::event::poll(&mut ready, None) {
                Err(rustix::io::Errno::INTR) => {}
                Ok(_) => return Ok(ready[1].revents().is_empty()),
                Err(error) => return Err(std::io::Error::from(error)),
            }
        }
    }

    fn wait_backoff(&self, duration: std::time::Duration) {
        let mut ready = [rustix::event::PollFd::new(
            &self.wait,
            rustix::event::PollFlags::IN,
        )];
        let timeout = FrameSocket::timespec(duration);
        let _ = rustix::event::poll(&mut ready, Some(&timeout));
    }
}

/// The file lock must outlive the sessions and the removal of the socket address.
pub(super) struct OwnerListener {
    address: Arc<OwnerAddress>,
    cache: Arc<ObjectCache>,
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    wake: AcceptWake,
    stopping: std::sync::Arc<AtomicBool>,
    sessions: std::sync::Arc<Mutex<Vec<Session>>>,
    accepting: Option<JoinHandle<()>>,
}

impl OwnerListener {
    pub(super) fn listen(
        cache: Arc<ObjectCache>,
        first_file: FileIdentity,
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))] transport: &Transport,
    ) -> Result<Self> {
        let address = OwnerAddress::of(
            first_file,
            #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
            transport,
        )?;
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let (wake, bell) = AcceptWake::pair()?;
        let listener = address.listen()?;
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        listener.set_nonblocking(true)?;
        let acceptor = Acceptor {
            listener,
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            bell,
            user: rustix::process::geteuid(),
            max_live_sessions: Acceptor::MAX_LIVE_SESSIONS,
            stopping: std::sync::Arc::default(),
            sessions: std::sync::Arc::default(),
            cache: Arc::clone(&cache),
            first_file,
        };
        let (stopping, sessions) = (
            std::sync::Arc::clone(&acceptor.stopping),
            std::sync::Arc::clone(&acceptor.sessions),
        );
        let accepting = thread::Builder::new()
            .name("t4-owner".into())
            .spawn(move || acceptor.run())?;
        Ok(Self {
            address: Arc::new(address),
            cache,
            #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
            wake,
            stopping,
            sessions,
            accepting: Some(accepting),
        })
    }

    /// A session's socket is gone once its thread has dropped it, the last of its reads with it.
    #[cfg(all(feature = "shuttle", feature = "object-store", any(test, t4_simulated)))]
    pub(super) fn live_sessions(&self) -> usize {
        let sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        let live = sessions
            .iter()
            .filter(|session| session.socket.strong_count() > 0);
        live.count()
    }
}

impl Drop for OwnerListener {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        // Wakes the accept thread, which finds itself stopping, without allocating any new FD.
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        self.wake.wake();
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        self.address.wake();
        let accepting = self.accepting.take().expect("the accept thread");
        let sessions =
            std::mem::take(&mut *self.sessions.lock().unwrap_or_else(PoisonError::into_inner));
        for session in &sessions {
            if let Some(socket) = session.socket.upgrade() {
                socket.shut_down();
            }
        }

        // A callback can hold a lock that a sibling needs before it can exit.
        let current = thread::current().id();
        let internal = accepting.thread().id() == current
            || sessions
                .iter()
                .any(|session| session.thread.thread().id() == current);
        let address = Arc::clone(&self.address);
        let cache = Arc::clone(&self.cache);
        let cleanup = move || {
            let _ = accepting.join();
            for session in sessions {
                let _ = session.thread.join();
            }
            address.remove();
            drop(cache);
        };
        if internal {
            // If no thread can start, detach the stopped sessions and unlink now.
            if thread::Builder::new()
                .name("t4-owner-cleanup".into())
                .spawn(cleanup)
                .is_err()
            {
                self.address.remove();
            }
        } else {
            cleanup();
        }
    }
}

struct Session {
    socket: std::sync::Weak<FrameSocket>,
    thread: JoinHandle<()>,
}

struct Acceptor {
    listener: UnixListener,
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    bell: AcceptBell,
    user: rustix::fs::Uid,
    max_live_sessions: usize,
    stopping: std::sync::Arc<AtomicBool>,
    sessions: std::sync::Arc<Mutex<Vec<Session>>>,
    cache: Arc<ObjectCache>,
    first_file: FileIdentity,
}

#[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
type AcceptedStream = UnixStream;
#[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
type AcceptedStream = FrameSocket;

impl Acceptor {
    const MAX_LIVE_SESSIONS: usize = 256;
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    const ACCEPT_ERROR_BACKOFF: std::time::Duration = std::time::Duration::from_millis(10);

    fn run(self) {
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        {
            let mut incoming = std::iter::from_fn(|| self.accept_next());
            self.accept_loop(&mut incoming, || {
                self.bell.wait_backoff(Self::ACCEPT_ERROR_BACKOFF);
            });
        }
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        {
            let mut incoming = self.listener.incoming();
            self.accept_loop(&mut incoming, thread::yield_now);
        }
    }

    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    fn accept_next(&self) -> Option<std::io::Result<AcceptedStream>> {
        loop {
            if self.stopping.load(Ordering::Acquire) {
                return None;
            }
            match self.listener.accept() {
                Ok((stream, _)) => match stream.set_nonblocking(false) {
                    Ok(()) => return Some(Ok(stream)),
                    Err(_) => continue,
                },
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    match self.bell.wait_ready(&self.listener) {
                        Ok(true) => {}
                        Ok(false) => return None,
                        Err(error) => return Some(Err(error)),
                    }
                }
                Err(error) => return Some(Err(error)),
            }
        }
    }

    fn accept_loop(
        &self,
        incoming: &mut impl Iterator<Item = std::io::Result<AcceptedStream>>,
        mut on_accept_error: impl FnMut(),
    ) {
        while !self.stopping.load(Ordering::Acquire) {
            let Some(stream) = incoming.next() else {
                return;
            };
            if self.stopping.load(Ordering::Acquire) {
                return;
            }
            let stream = match stream {
                Ok(stream) => stream,
                Err(_) => {
                    on_accept_error();
                    continue;
                }
            };
            // A connection that fails here is gone: its client reads from the remote, or retries.
            let Ok(socket) = OwnerAddress::admit_peer(stream, self.user).and_then(FrameSocket::new)
            else {
                continue;
            };
            // Publish the handle before the new session can drain the session list.
            let Some(mut sessions) = self.session_slot() else {
                continue;
            };
            let socket = std::sync::Arc::new(socket);
            let shut = std::sync::Arc::downgrade(&socket);
            let session = ClientSession {
                socket,
                stopping: std::sync::Arc::clone(&self.stopping),
                cache: Arc::clone(&self.cache),
                first_file: self.first_file,
            };
            let Ok(thread) = thread::Builder::new()
                .name("t4-session".into())
                .spawn(move || session.run())
            else {
                continue;
            };
            sessions.push(Session {
                socket: shut,
                thread,
            });
        }
    }

    fn session_slot(&self) -> Option<crate::io::sync::MutexGuard<'_, Vec<Session>>> {
        let sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        if self.stopping.load(Ordering::Acquire) {
            return None;
        }
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let mut sessions = sessions;
        #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
        let live = {
            sessions.retain(|session| !session.thread.is_finished());
            sessions.len()
        };
        #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
        let live = sessions
            .iter()
            .filter(|session| session.socket.strong_count() > 0)
            .count();
        (live < self.max_live_sessions).then_some(sessions)
    }
}

struct ClientSession {
    socket: std::sync::Arc<FrameSocket>,
    stopping: std::sync::Arc<AtomicBool>,
    cache: Arc<ObjectCache>,
    first_file: FileIdentity,
}

impl ClientSession {
    /// Inline `Land` frames chunk at `BLOCK_SIZE` (1 MiB), and control frames are a few KiB.
    const MOST_CLIENT_FRAME_BYTES: u64 = 4 << 20;

    fn run(self) {
        // Shut it however the session ended: the listener's handle would keep it open.
        let _ = self.serve();
        self.socket.shut_down();
    }

    fn serve(&self) -> Result<()> {
        self.socket.set_read_timeout(Some(Hello::WAIT))?;
        let hello = Hello::receive(&self.socket)?;
        if hello.version() != PROTOCOL_VERSION {
            // Told this version, a client of another gives up at once rather than retry till its
            // wait runs out (`doc/11-shared-mode.md`, decision 6).
            let (version, region) = (PROTOCOL_VERSION, false);
            self.socket
                .send(&OwnerFrame::Welcome { version, region }.encode())?;
        }
        hello.admit(self.first_file)?;
        // A region refused, the client's reads' bytes go in the frames.
        let region = hello
            .into_region()
            .and_then(|memory| OwnerRegion::accept(memory).ok())
            .map(std::sync::Arc::new);
        let welcome = OwnerFrame::Welcome {
            version: PROTOCOL_VERSION,
            region: region.is_some(),
        };
        self.socket.send(&welcome.encode())?;
        self.socket.set_read_timeout(None)?;
        let mut frames = FrameReceiver::new(self.socket.try_clone()?);
        self.serve_reads(&mut frames, region)
    }

    /// The thread takes the frames itself, as it would wait to be woken by a thread that did.
    fn serve_reads(
        &self,
        frames: &mut FrameReceiver,
        region: Option<std::sync::Arc<OwnerRegion>>,
    ) -> Result<()> {
        let waker = std::sync::Arc::new(SessionWaker::new()?);
        let mut reads = ClientReads::new(&self.cache, region, std::sync::Arc::clone(&waker));
        let task_waker = Waker::from(std::sync::Arc::clone(&waker));
        let mut context = Context::from_waker(&task_waker);
        loop {
            // Drain any complete frames buffered in `FrameReceiver` before waiting on the socket,
            // pausing when `ClientReads` reaches its backpressure watermark so kernel socket
            // buffering throttles `FrameSender::send_backpressured` without disconnecting reads.
            while !reads.is_inbox_backpressured()
                && let Some(body) = frames.next_frame(Self::MOST_CLIENT_FRAME_BYTES)?
            {
                reads.take(ClientFrame::decode(body)?)?;
            }
            reads.run(&mut context);
            if self.stopping.load(Ordering::Acquire) {
                return Ok(());
            }
            let outgoing: Vec<Vec<u8>> = reads
                .take_outgoing()?
                .iter()
                .map(OwnerFrame::encode)
                .collect();
            if !outgoing.is_empty()
                && let Err(error) = self.socket.send_all(&outgoing)
            {
                frames.fill_queued(Self::MOST_CLIENT_FRAME_BYTES);
                let _ = Self::drain_closing_retirements(frames, &mut reads, &mut context);
                return Err(error.into());
            }
            let accept_incoming = !reads.is_inbox_backpressured();
            if accept_incoming && frames.has_ready_frame(Self::MOST_CLIENT_FRAME_BYTES) {
                continue;
            }

            let remaining = frames.incomplete_frame_remaining(Self::MOST_CLIENT_FRAME_BYTES);
            let poll_incoming = accept_incoming || remaining.is_some();
            let wait_timeout = match (reads.next_wait_timeout(), remaining) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            if waker.wait_for(&self.socket, poll_incoming, wait_timeout)? {
                // A frame half come waits for its rest, not the session.
                match frames.fill() {
                    Ok(true) => {}
                    Ok(false) => {
                        return Self::drain_closing_retirements(frames, &mut reads, &mut context);
                    }
                    Err(error) => {
                        let _ = Self::drain_closing_retirements(frames, &mut reads, &mut context);
                        return Err(error.into());
                    }
                }
            } else {
                frames.check_incomplete_frame(Self::MOST_CLIENT_FRAME_BYTES)?;
            }
        }
    }

    fn drain_closing_retirements(
        frames: &mut FrameReceiver,
        reads: &mut ClientReads<'_>,
        context: &mut Context<'_>,
    ) -> Result<()> {
        // A full inbox can delay a retirement until the peer closes; a data frame
        // its read's inbox refuses must not suppress later retirements.
        while let Some(body) = frames.next_frame(Self::MOST_CLIENT_FRAME_BYTES)? {
            let frame = ClientFrame::decode(body)?;
            if matches!(
                frame,
                ClientFrame::ForgetPath { .. } | ClientFrame::ForgetAllPaths
            ) {
                reads.take(frame)?;
            } else {
                let _ = reads.take(frame);
            }
        }
        reads.run(context);
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
