use std::io::{self, IoSlice, Read};
use std::net::Shutdown;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use rustix::event::{PollFd, PollFlags, Timespec};
use rustix::net::{RecvFlags, SendAncillaryBuffer, SendFlags};

use crate::cache::cache_stores::shared::spin_wait::SpinWait;

/// A send to a gone peer fails rather than raise `SIGPIPE`, which the process, a user's app,
/// may not ignore.
pub(in crate::cache::cache_stores::shared) struct FrameSocket {
    stream: UnixStream,
    io_timeout: Duration,
}

impl FrameSocket {
    pub(super) fn read_into(&self, buffer: &mut BytesMut) -> io::Result<usize> {
        self.receive_into(buffer, RecvFlags::empty())
    }

    /// `WouldBlock` when the socket holds nothing: both Linux and macOS take `MSG_DONTWAIT`
    /// on a receive.
    pub(super) fn read_queued_into(&self, buffer: &mut BytesMut) -> io::Result<usize> {
        self.receive_into(buffer, RecvFlags::DONTWAIT)
    }

    fn receive_into(&self, buffer: &mut BytesMut, flags: RecvFlags) -> io::Result<usize> {
        let ((read, _), _) = rustix::net::recv(self, buffer.spare_capacity_mut(), flags)?;
        let read = read.len();
        // SAFETY: recv initialized these bytes in the buffer's spare capacity.
        unsafe { buffer.set_len(buffer.len() + read) };
        Ok(read)
    }

    /// More than a read or a piece of a GET's body holds.
    pub(in crate::cache::cache_stores::shared) const MOST_BYTES: u64 = 1 << 31;

    /// macOS asks for no `SIGPIPE` per socket instead (`Self::new`).
    #[cfg(not(target_vendor = "apple"))]
    pub(in crate::cache::cache_stores::shared) const SEND_FLAGS: SendFlags = SendFlags::NOSIGNAL;
    #[cfg(target_vendor = "apple")]
    pub(in crate::cache::cache_stores::shared) const SEND_FLAGS: SendFlags = SendFlags::empty();

    /// macOS ignores `MSG_DONTWAIT` on a Unix socket: there the write timeout bounds a send.
    #[cfg(not(target_vendor = "apple"))]
    const SEND_SOME_FLAGS: SendFlags = Self::SEND_FLAGS.union(SendFlags::DONTWAIT);
    #[cfg(target_vendor = "apple")]
    const SEND_SOME_FLAGS: SendFlags = Self::SEND_FLAGS;

    /// macOS can lose a shutdown's wakeup racing a read, leaving the thread asleep for good
    /// (about 1 in 300, `doc/11-shared-mode.md`, Cost): every long wait looks again this often.
    pub(in crate::cache::cache_stores::shared) const RECHECK: Duration = Duration::from_secs(1);

    /// Conservative IPC stall bound: disconnect if an active peer makes zero socket progress
    /// for this long.
    pub(in crate::cache::cache_stores::shared) const IO_TIMEOUT: Duration = Duration::from_secs(30);

    /// `IOV_MAX` on Linux and macOS.
    const MOST_SLICES: usize = 1024;

    pub(in crate::cache::cache_stores::shared) fn new(stream: UnixStream) -> io::Result<Self> {
        #[cfg(target_vendor = "apple")]
        rustix::net::sockopt::set_socket_nosigpipe(&stream, true).map_err(|err| match err {
            rustix::io::Errno::INVAL => io::Error::from(io::ErrorKind::BrokenPipe),
            other => other.into(),
        })?;
        let socket = Self {
            stream,
            io_timeout: Self::IO_TIMEOUT,
        };
        #[cfg(target_vendor = "apple")]
        socket.set_write_timeout(Some(Self::RECHECK))?;
        Ok(socket)
    }

    #[cfg(test)]
    pub(in crate::cache::cache_stores::shared) fn with_io_timeout(
        mut self,
        timeout: Duration,
    ) -> io::Result<Self> {
        self.io_timeout = timeout;
        #[cfg(target_vendor = "apple")]
        if timeout < Self::RECHECK {
            self.set_write_timeout(Some(timeout))?;
        }
        Ok(self)
    }

    pub(super) fn io_timeout(&self) -> Duration {
        self.io_timeout
    }

    pub(in crate::cache::cache_stores::shared) fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            stream: self.stream.try_clone()?,
            io_timeout: self.io_timeout,
        })
    }

    pub(in crate::cache::cache_stores::shared) fn send(&self, frame: &[u8]) -> io::Result<()> {
        self.send_all(&[frame])
    }

    pub(in crate::cache::cache_stores::shared) fn send_all(
        &self,
        frames: &[impl AsRef<[u8]>],
    ) -> io::Result<()> {
        let mut slices = Self::slices(frames);
        let mut unsent = &mut slices[..];
        let mut stalled_since: Option<Instant> = None;
        while !unsent.is_empty() {
            match self.send_slices(unsent, Self::SEND_SOME_FLAGS) {
                Ok(sent) => {
                    IoSlice::advance_slices(&mut unsent, sent);
                    stalled_since = None;
                }
                // Buffer full (non-blocking on Linux, write timeout on macOS): wait for room up
                // to `io_timeout`, rechecking every `RECHECK` so shutdowns wake promptly.
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    let since = *stalled_since.get_or_insert_with(Instant::now);
                    let remaining = self.io_timeout.saturating_sub(since.elapsed());
                    if remaining.is_zero() {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "shared cache peer stopped reading from the socket",
                        ));
                    }
                    self.poll(
                        PollFlags::OUT,
                        &Self::timespec(remaining.min(Self::RECHECK)),
                    )?;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Not by `O_NONBLOCK`: a descriptor's flag would be every clone's, the reader's too.
    pub(super) fn send_some(&self, frames: &[impl AsRef<[u8]>]) -> io::Result<usize> {
        self.send_slices(&Self::slices(frames), Self::SEND_SOME_FLAGS)
    }

    fn slices(frames: &[impl AsRef<[u8]>]) -> Vec<IoSlice<'_>> {
        frames
            .iter()
            .map(|frame| IoSlice::new(frame.as_ref()))
            .filter(|slice| !slice.is_empty())
            .collect()
    }

    fn send_slices(&self, slices: &[IoSlice<'_>], flags: SendFlags) -> io::Result<usize> {
        let some = &slices[..slices.len().min(Self::MOST_SLICES)];
        loop {
            let mut control = SendAncillaryBuffer::default();
            match rustix::net::sendmsg(&self.stream, some, &mut control, flags) {
                Ok(0) if !some.is_empty() => return Err(io::ErrorKind::WriteZero.into()),
                Err(rustix::io::Errno::INTR) => {}
                sent => return Ok(sent?),
            }
        }
    }

    /// On Darwin, kernel `setsockopt` returns `EINVAL` once the peer has shut down or closed an
    /// `AF_UNIX` stream, even while buffered bytes remain readable until `EOF`. Userspace
    /// validation errors (such as `Some(Duration::ZERO)`) carry no OS errno and still fail.
    #[cfg(target_vendor = "apple")]
    fn ignore_peer_closed_inval(result: io::Result<()>) -> io::Result<()> {
        match result {
            Err(err)
                if rustix::io::Errno::from_io_error(&err) == Some(rustix::io::Errno::INVAL) =>
            {
                Ok(())
            }
            other => other,
        }
    }

    /// Every clone's sends wait as long.
    #[cfg(target_vendor = "apple")]
    pub(super) fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        Self::ignore_peer_closed_inval(self.stream.set_write_timeout(timeout))
    }

    pub(super) fn spin_until_readable(&self) -> io::Result<()> {
        SpinWait::BEFORE_SLEEP
            .until(|| self.poll(PollFlags::IN, &Timespec::default()))
            .map(drop)
    }

    fn poll(&self, ready: PollFlags, timeout: &Timespec) -> io::Result<bool> {
        let mut socket = [PollFd::new(&self.stream, ready)];
        loop {
            match rustix::event::poll(&mut socket, Some(timeout)) {
                Err(rustix::io::Errno::INTR) => {}
                polled => return Ok(polled? > 0),
            }
        }
    }

    pub(in crate::cache::cache_stores::shared) fn timespec(duration: Duration) -> Timespec {
        Timespec {
            tv_sec: duration.as_secs().try_into().expect("duration fits"),
            tv_nsec: duration.subsec_nanos().into(),
        }
    }

    pub(in crate::cache::cache_stores::shared) fn recheck() -> Timespec {
        Self::timespec(Self::RECHECK)
    }

    pub(in crate::cache::cache_stores::shared) fn set_read_timeout(
        &self,
        timeout: Option<Duration>,
    ) -> io::Result<()> {
        let result = self.stream.set_read_timeout(timeout);
        #[cfg(target_vendor = "apple")]
        let result = Self::ignore_peer_closed_inval(result);
        result
    }

    pub(in crate::cache::cache_stores::shared) fn shut_down(&self) {
        // Fails only if the peer shut it first: shut either way.
        let _ = self.stream.shutdown(Shutdown::Both);
    }
}

impl AsFd for FrameSocket {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.stream.as_fd()
    }
}

impl Read for &FrameSocket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&self.stream).read(buf)
    }
}
