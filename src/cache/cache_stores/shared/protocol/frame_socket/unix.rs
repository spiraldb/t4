use std::io::IoSlice;
use std::io::Read;
use std::io::{self};
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::os::fd::AsFd;
use std::os::fd::BorrowedFd;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use bytes::BytesMut;
use rustix::event::PollFd;
use rustix::event::PollFlags;
use rustix::event::Timespec;
use rustix::net::AncillaryDrain;
use rustix::net::RecvAncillaryMessage;
use rustix::net::RecvFlags;
use rustix::net::SendAncillaryBuffer;
use rustix::net::SendFlags;
use rustix::net::sockopt;

use super::super::ShutdownBell;
use super::super::ShutdownWake;
use crate::cache::cache_stores::shared::spin_wait::SpinWait;

/// A send to a gone peer fails rather than raise `SIGPIPE`, which the process, a user's app,
/// may not ignore.
pub(in crate::cache::cache_stores::shared) struct FrameSocket {
    stream: UnixStream,
    io_timeout: Duration,
    // Socket clones share the timeout. The handshake changes it after the reader gets its clone.
    read_timeout_ns: Arc<AtomicU64>,
    bell: Option<Arc<ShutdownBell>>,
}

impl FrameSocket {
    pub(in crate::cache::cache_stores::shared) fn with_shutdown_bell(
        mut self,
        bell: Arc<ShutdownBell>,
    ) -> Self {
        self.bell = Some(bell);
        self
    }

    pub(super) fn share_shutdown(&mut self, sender: &Self) {
        self.bell.clone_from(&sender.bell);
    }

    pub(super) fn read_into(&self, buffer: &mut BytesMut) -> io::Result<usize> {
        if let Some(bell) = &self.bell {
            // A lost shutdown wake cannot strand a client inside recvmsg.
            match self.read_queued_into(buffer) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => return result,
            }
            let timeout = ShutdownBell::timespec(Duration::from_nanos(
                self.read_timeout_ns.load(Ordering::Relaxed),
            ));
            if !bell.wait_to_retry(self, PollFlags::IN, Some(&timeout))? {
                return Ok(0);
            }
            return self.read_queued_into(buffer);
        }
        self.receive_into(buffer, RecvFlags::empty())
    }

    /// `WouldBlock` when the socket holds nothing: both Linux and macOS take `MSG_DONTWAIT`
    /// on a receive.
    pub(super) fn read_queued_into(&self, buffer: &mut BytesMut) -> io::Result<usize> {
        self.receive_into(buffer, RecvFlags::DONTWAIT)
    }

    fn receive_into(&self, buffer: &mut BytesMut, flags: RecvFlags) -> io::Result<usize> {
        #[cfg(target_vendor = "apple")]
        let read =
            Self::without_descriptors(self.receive_message(buffer.spare_capacity_mut(), flags)?)?;
        #[cfg(not(target_vendor = "apple"))]
        let read = {
            let ((read, _), _) = rustix::net::recv(self, buffer.spare_capacity_mut(), flags)?;
            read.len()
        };
        // SAFETY: recv initialized these bytes in the buffer's spare capacity.
        unsafe { buffer.set_len(buffer.len() + read) };
        Ok(read)
    }

    pub(in crate::cache::cache_stores::shared::protocol) const MAX_HANDSHAKE_DESCRIPTORS: usize = 2;

    fn receive_until_deadline<T>(
        &self,
        on_shutdown: T,
        mut try_recv: impl FnMut(RecvFlags) -> io::Result<T>,
    ) -> io::Result<T> {
        if let Some(bell) = &self.bell {
            let timeout = Duration::from_nanos(self.read_timeout_ns.load(Ordering::Relaxed));
            let deadline = Instant::now() + timeout;
            loop {
                match try_recv(RecvFlags::DONTWAIT) {
                    Ok(received) => return Ok(received),
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            return Err(io::Error::from(io::ErrorKind::TimedOut));
                        }
                        let wait = ShutdownBell::timespec(remaining);
                        if !bell.wait_to_retry(self, PollFlags::IN, Some(&wait))? {
                            return Ok(on_shutdown);
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        loop {
            match try_recv(RecvFlags::empty()) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => return result,
            }
        }
    }

    /// None means that the kernel truncated the control data.
    pub(in crate::cache::cache_stores::shared::protocol) fn receive_with_descriptors(
        &self,
        frame: &mut [u8],
    ) -> io::Result<(usize, Option<Vec<OwnedFd>>)> {
        self.receive_until_deadline((0, Some(Vec::new())), |flags| {
            self.receive_with_descriptors_once(frame, flags)
        })
    }

    fn receive_with_descriptors_once(
        &self,
        frame: &mut [u8],
        call_flags: RecvFlags,
    ) -> io::Result<(usize, Option<Vec<OwnedFd>>)> {
        #[cfg(target_vendor = "apple")]
        {
            // SAFETY: u8 and MaybeUninit<u8> share a layout. recvmsg only writes
            // initialized bytes and leaves the rest of the slice intact.
            let dst =
                unsafe { std::slice::from_raw_parts_mut(frame.as_mut_ptr().cast(), frame.len()) };
            self.receive_message(dst, call_flags)
        }

        #[cfg(not(target_vendor = "apple"))]
        {
            use std::io::IoSliceMut;

            use rustix::net::RecvAncillaryBuffer;
            use rustix::net::ReturnFlags;

            #[cfg(target_os = "linux")]
            let flags = call_flags.union(RecvFlags::CMSG_CLOEXEC);
            #[cfg(not(target_os = "linux"))]
            let flags = call_flags;
            let mut space = [MaybeUninit::uninit();
                rustix::cmsg_space!(ScmRights(Self::MAX_HANDSHAKE_DESCRIPTORS))];
            let mut control = RecvAncillaryBuffer::new(&mut space);
            let received =
                rustix::net::recvmsg(self, &mut [IoSliceMut::new(frame)], &mut control, flags)?;
            let descriptors = Self::descriptors(
                control.drain(),
                received.flags.contains(ReturnFlags::CTRUNC),
            );
            Ok((received.bytes, descriptors))
        }
    }

    fn descriptors(control: AncillaryDrain<'_>, truncated: bool) -> Option<Vec<OwnedFd>> {
        // Take ownership before any error or EOF check, even on MSG_CTRUNC.
        let mut descriptors = Vec::new();
        for message in control {
            if let RecvAncillaryMessage::ScmRights(sent) = message {
                descriptors.extend(sent);
            }
        }
        (!truncated).then_some(descriptors)
    }

    #[cfg(target_vendor = "apple")]
    fn without_descriptors(
        (bytes, descriptors): (usize, Option<Vec<OwnedFd>>),
    ) -> io::Result<usize> {
        if !descriptors.is_some_and(|fds| fds.is_empty()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected ancillary descriptors on frame socket",
            ));
        }
        Ok(bytes)
    }

    #[cfg(target_vendor = "apple")]
    #[cfg_attr(
        target_os = "macos",
        expect(
            clippy::cast_possible_truncation,
            reason = "The fixed control buffer fits the socket length field."
        )
    )]
    fn receive_message(
        &self,
        dst: &mut [MaybeUninit<u8>],
        flags: RecvFlags,
    ) -> io::Result<(usize, Option<Vec<OwnedFd>>)> {
        use std::os::fd::AsRawFd;

        // XNU installs all rights before it truncates the control data. Reserve
        // room for the largest AF_UNIX message or the omitted descriptors leak.
        const DARWIN_MAX_SCM_RIGHTS: usize = 254;
        const SPACE: usize = rustix::cmsg_space!(ScmRights(DARWIN_MAX_SCM_RIGHTS));
        #[repr(align(4))]
        struct Control([MaybeUninit<u8>; SPACE]);
        const _: () = assert!(align_of::<Control>() >= align_of::<libc::cmsghdr>());
        let mut control = Control([MaybeUninit::uninit(); SPACE]);
        let mut iov = libc::iovec {
            iov_base: dst.as_mut_ptr().cast(),
            iov_len: dst.len(),
        };
        let mut message = libc::msghdr {
            msg_name: std::ptr::null_mut(),
            msg_namelen: 0,
            msg_iov: &raw mut iov,
            msg_iovlen: 1,
            msg_control: control.0.as_mut_ptr().cast(),
            msg_controllen: control.0.len() as _,
            msg_flags: 0,
        };
        // SAFETY: both output buffers live through recvmsg and match their lengths.
        // Unlike rustix's IoSliceMut, iovec accepts uninitialized spare capacity.
        let bytes =
            unsafe { libc::recvmsg(self.stream.as_raw_fd(), &raw mut message, flags.bits() as _) };
        if bytes < 0 {
            return Err(io::Error::last_os_error());
        }
        // XNU installs rights even on plain read(). Keep the control buffer
        // uninitialized and skip the drain for ordinary data.
        if message.msg_controllen == 0 && message.msg_flags & libc::MSG_CTRUNC == 0 {
            return Ok((bytes as usize, Some(Vec::new())));
        }
        // SAFETY: recvmsg wrote this aligned prefix of Darwin control messages.
        // The drain takes sole ownership of each SCM_RIGHTS descriptor.
        let drain = unsafe {
            AncillaryDrain::parse(control.0[..message.msg_controllen as usize].assume_init_mut())
        };
        Ok((
            bytes as usize,
            Self::descriptors(drain, message.msg_flags & libc::MSG_CTRUNC != 0),
        ))
    }

    /// More than a read or a piece of a GET's body holds.
    pub(in crate::cache::cache_stores::shared) const MOST_BYTES: u64 = 1 << 31;

    /// Apple clients use `O_NONBLOCK` after the handshake. Other Apple sends use the write timeout.
    #[cfg(not(target_vendor = "apple"))]
    const SEND_SOME_FLAGS: SendFlags = ShutdownWake::SEND_FLAGS.union(SendFlags::DONTWAIT);
    #[cfg(target_vendor = "apple")]
    const SEND_SOME_FLAGS: SendFlags = ShutdownWake::SEND_FLAGS;

    /// The shutdown bell wakes both client threads. This interval bounds idle checks and fallback waits.
    pub(in crate::cache::cache_stores::shared) const RECHECK: Duration = Duration::from_secs(1);

    /// Conservative IPC stall bound: disconnect if an active peer makes zero socket progress
    /// for this long.
    pub(in crate::cache::cache_stores::shared) const IO_TIMEOUT: Duration = Duration::from_secs(30);

    /// `IOV_MAX` on Linux and macOS.
    const MOST_SLICES: usize = 1024;

    #[expect(
        clippy::cast_possible_truncation,
        reason = "RECHECK fits in a u64 count of nanoseconds."
    )]
    pub(in crate::cache::cache_stores::shared) fn new(stream: UnixStream) -> io::Result<Self> {
        #[cfg(target_vendor = "apple")]
        sockopt::set_socket_nosigpipe(&stream, true).map_err(|err| match err {
            rustix::io::Errno::INVAL => io::Error::from(io::ErrorKind::BrokenPipe),
            other => other.into(),
        })?;
        // Darwin defaults to 8 KiB. Keep larger system buffers and tolerate kernel limits.
        const BUFFER_BYTES: usize = 256 << 10;
        if sockopt::socket_send_buffer_size(&stream).is_ok_and(|size| size < BUFFER_BYTES) {
            let _ = sockopt::set_socket_send_buffer_size(&stream, BUFFER_BYTES);
        }
        if sockopt::socket_recv_buffer_size(&stream).is_ok_and(|size| size < BUFFER_BYTES) {
            let _ = sockopt::set_socket_recv_buffer_size(&stream, BUFFER_BYTES);
        }
        let socket = Self {
            stream,
            io_timeout: Self::IO_TIMEOUT,
            read_timeout_ns: Arc::new(AtomicU64::new(Self::RECHECK.as_nanos() as u64)),
            bell: None,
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
            read_timeout_ns: Arc::clone(&self.read_timeout_ns),
            bell: self.bell.clone(),
        })
    }

    pub(in crate::cache::cache_stores::shared) fn send(&self, frame: &[u8]) -> io::Result<()> {
        self.send_all(&[frame])
    }

    pub(super) fn send_all_slices(&self, mut unsent: &mut [IoSlice<'_>]) -> io::Result<()> {
        let mut stalled_since: Option<Instant> = None;
        while !unsent.is_empty() {
            match self.send_slices(unsent, Self::SEND_SOME_FLAGS) {
                Ok(sent) => {
                    IoSlice::advance_slices(&mut unsent, sent);
                    stalled_since = None;
                }
                // Wait for room until the stall deadline. The shutdown bell interrupts this wait.
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    let since = *stalled_since.get_or_insert_with(Instant::now);
                    let remaining = self.io_timeout.saturating_sub(since.elapsed());
                    if remaining.is_zero() {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "shared cache peer stopped reading from the socket",
                        ));
                    }
                    let timeout = ShutdownBell::timespec(remaining.min(Self::RECHECK));
                    if let Some(bell) = &self.bell {
                        if !bell.wait_to_retry(self, PollFlags::OUT, Some(&timeout))? {
                            return Err(io::ErrorKind::BrokenPipe.into());
                        }
                    } else {
                        self.poll(PollFlags::OUT, &timeout)?;
                    }
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// XNU ignores `MSG_DONTWAIT` on send. Even a writable socket can stall mid-frame.
    /// Set the shared flag only after Welcome. The client reader polls with the shutdown
    /// bell, and the writer already polls for space after a short send.
    #[cfg(target_vendor = "apple")]
    pub(super) fn start_client_io(&self) -> io::Result<()> {
        self.stream.set_nonblocking(true)
    }

    pub(super) fn send_some(&self, slices: &[IoSlice<'_>]) -> io::Result<usize> {
        self.send_slices(slices, Self::SEND_SOME_FLAGS)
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

    /// Polls this socket alongside `wake_fd` and any attached `ShutdownBell`.
    ///
    /// Returns `(timed_out, wake_ready, socket_ready_without_shutdown)`.
    #[expect(
        clippy::expect_used,
        clippy::unwrap_in_result,
        reason = "RECHECK bounds the timeout in seconds."
    )]
    pub(in crate::cache::cache_stores::shared) fn poll_with_wake(
        &self,
        wake_fd: impl AsFd,
        poll_incoming: bool,
        spin_first: bool,
        wait_limit: Option<Duration>,
    ) -> io::Result<(bool, bool, bool)> {
        let socket_flags = if poll_incoming {
            PollFlags::IN
        } else {
            // Darwin ignores empty event masks. Linux reports a half-close via POLLRDHUP.
            let flags = PollFlags::HUP;
            #[cfg(target_os = "linux")]
            let flags = flags | PollFlags::RDHUP;
            flags
        };
        let mut with_shutdown;
        let mut without_shutdown;
        let ready: &mut [PollFd<'_>] = match &self.bell {
            Some(shutdown) => {
                with_shutdown = [
                    PollFd::new(&self.stream, socket_flags),
                    PollFd::new(&wake_fd, PollFlags::IN),
                    PollFd::new(shutdown, PollFlags::IN),
                ];
                &mut with_shutdown
            }
            None => {
                without_shutdown = [
                    PollFd::new(&self.stream, socket_flags),
                    PollFd::new(&wake_fd, PollFlags::IN),
                ];
                &mut without_shutdown
            }
        };
        let now = Timespec::default();
        let woke = spin_first && SpinWait::BEFORE_SLEEP.until(|| Self::poll_fds(ready, &now))?;
        let timed_out = if !woke {
            let timeout = match wait_limit {
                Some(limit) if limit < Self::RECHECK => Timespec {
                    tv_sec: limit.as_secs().try_into().expect("smaller than RECHECK"),
                    tv_nsec: limit.subsec_nanos().into(),
                },
                _ => Self::recheck(),
            };
            !Self::poll_fds(ready, &timeout)?
        } else {
            false
        };
        let socket_ready = !ready[0].revents().is_empty();
        let wake_ready = !ready[1].revents().is_empty();
        let shutdown_ready = ready.get(2).is_some_and(|fd| !fd.revents().is_empty());
        Ok((timed_out, wake_ready, socket_ready && !shutdown_ready))
    }

    fn poll(&self, ready: PollFlags, timeout: &Timespec) -> io::Result<bool> {
        let mut socket = [PollFd::new(&self.stream, ready)];
        Self::poll_fds(&mut socket, timeout)
    }

    fn poll_fds(ready: &mut [PollFd<'_>], timeout: &Timespec) -> io::Result<bool> {
        loop {
            match rustix::event::poll(ready, Some(timeout)) {
                Err(rustix::io::Errno::INTR) => {}
                polled => return Ok(polled? > 0),
            }
        }
    }

    fn recheck() -> Timespec {
        ShutdownBell::timespec(Self::RECHECK)
    }

    pub(in crate::cache::cache_stores::shared) fn set_read_timeout(
        &self,
        timeout: Option<Duration>,
    ) -> io::Result<()> {
        let result = self.stream.set_read_timeout(timeout);
        #[cfg(target_vendor = "apple")]
        let result = Self::ignore_peer_closed_inval(result);
        result?;
        let nanos = timeout.unwrap_or(Self::RECHECK).as_nanos();
        self.read_timeout_ns
            .store(u64::try_from(nanos).unwrap_or(u64::MAX), Ordering::Relaxed);
        Ok(())
    }

    pub(in crate::cache::cache_stores::shared) fn shut_down(&self) {
        // Fails only if the peer shut it first: shut either way.
        drop(self.stream.shutdown(Shutdown::Both));
    }
}

impl AsFd for FrameSocket {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.stream.as_fd()
    }
}

impl Read for &FrameSocket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        #[cfg(target_vendor = "apple")]
        {
            FrameSocket::without_descriptors(self.receive_with_descriptors(buf)?)
        }
        #[cfg(not(target_vendor = "apple"))]
        {
            let socket = *self;
            socket.receive_until_deadline(0, |flags| {
                Ok(rustix::net::recv(socket, &mut *buf, flags)?.0)
            })
        }
    }
}

#[cfg(test)]
impl FrameSocket {
    /// Largest `SCM_RIGHTS` array accepted in one `AF_UNIX` `sendmsg` (`254` on Darwin XNU,
    /// `SCM_MAX_FD = 253` on Linux).
    #[cfg(target_vendor = "apple")]
    pub(in crate::cache::cache_stores::shared::protocol) const MAX_TEST_SCM_RIGHTS: usize = 254;
    #[cfg(not(target_vendor = "apple"))]
    pub(in crate::cache::cache_stores::shared::protocol) const MAX_TEST_SCM_RIGHTS: usize = 253;

    pub(in crate::cache::cache_stores::shared::protocol) fn with_pipe_writers(
        frame: &[u8],
        count: usize,
    ) -> (Self, io::PipeReader) {
        use rustix::fs::OFlags;
        use rustix::fs::fcntl_setfl;
        use rustix::net::SendAncillaryMessage;

        let (sender, receiver) = UnixStream::pair().unwrap();
        let (reader, writer) = io::pipe().unwrap();
        fcntl_setfl(&reader, OFlags::NONBLOCK).unwrap();
        let mut space =
            [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(Self::MAX_TEST_SCM_RIGHTS))];
        let mut control = SendAncillaryBuffer::new(&mut space);
        let writers = vec![writer.as_fd(); count];
        assert!(control.push(SendAncillaryMessage::ScmRights(&writers)));
        let sent = rustix::net::sendmsg(
            &sender,
            &[IoSlice::new(frame)],
            &mut control,
            ShutdownWake::SEND_FLAGS,
        )
        .unwrap();
        assert_eq!(sent, frame.len());
        (Self::new(receiver).unwrap(), reader)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use bytes::BytesMut;

    use super::FrameSocket;

    #[test]
    fn post_hello_reads_close_unexpected_descriptors() {
        for count in [1, 32, FrameSocket::MAX_TEST_SCM_RIGHTS] {
            for buffered in [true, false] {
                let (socket, mut reader) = FrameSocket::with_pipe_writers(b"x", count);
                let result = if buffered {
                    socket.read_into(&mut BytesMut::with_capacity(1))
                } else {
                    (&socket).read(&mut [0])
                };
                #[cfg(target_vendor = "apple")]
                assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::InvalidData);
                #[cfg(not(target_vendor = "apple"))]
                assert_eq!(result.unwrap(), 1);
                assert!(matches!(reader.read(&mut [0]), Ok(0)), "pipe writer leaked");
            }
        }
    }

    #[cfg(target_vendor = "apple")]
    #[test]
    fn darwin_kernel_rejects_more_than_254_scm_rights_descriptors() {
        use std::io::IoSlice;
        use std::io::{self};
        use std::mem::MaybeUninit;
        use std::os::fd::AsFd;
        use std::os::unix::net::UnixStream;

        use rustix::net::SendAncillaryBuffer;
        use rustix::net::SendAncillaryMessage;

        const ABOVE_LIMIT: usize = FrameSocket::MAX_TEST_SCM_RIGHTS + 1;
        let (sender, _receiver) = UnixStream::pair().unwrap();
        let (_reader, writer) = io::pipe().unwrap();
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(ABOVE_LIMIT))];
        let mut control = SendAncillaryBuffer::new(&mut space);
        let writers = vec![writer.as_fd(); ABOVE_LIMIT];
        assert!(control.push(SendAncillaryMessage::ScmRights(&writers)));
        let err = rustix::net::sendmsg(
            &sender,
            &[IoSlice::new(b"x")],
            &mut control,
            super::ShutdownWake::SEND_FLAGS,
        )
        .unwrap_err();
        assert_eq!(err, rustix::io::Errno::INVAL);
    }
}
