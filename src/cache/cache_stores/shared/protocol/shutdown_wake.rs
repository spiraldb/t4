use std::os::fd::AsFd;
use std::os::fd::BorrowedFd;
use std::os::unix::net::UnixStream;

use rustix::event::Timespec;
use rustix::net::SendFlags;
#[cfg(target_vendor = "apple")]
use rustix::net::sockopt::set_socket_nosigpipe;

#[derive(Default)]
pub(in crate::cache::cache_stores::shared) struct ShutdownWake {
    notify: Option<UnixStream>,
}

pub(in crate::cache::cache_stores::shared) struct ShutdownBell {
    wait: UnixStream,
}

impl ShutdownWake {
    /// On macOS, each socket disables `SIGPIPE` at creation.
    #[cfg(not(target_vendor = "apple"))]
    pub(super) const SEND_FLAGS: SendFlags = SendFlags::NOSIGNAL;
    #[cfg(target_vendor = "apple")]
    pub(super) const SEND_FLAGS: SendFlags = SendFlags::empty();

    pub(in crate::cache::cache_stores::shared) fn pair() -> std::io::Result<(Self, ShutdownBell)> {
        let (notify, wait) = UnixStream::pair()?;
        #[cfg(target_vendor = "apple")]
        set_socket_nosigpipe(&notify, true)?;
        notify.set_nonblocking(true)?;
        wait.set_nonblocking(true)?;
        Ok((
            Self {
                notify: Some(notify),
            },
            ShutdownBell { wait },
        ))
    }

    pub(in crate::cache::cache_stores::shared) fn wake(&mut self) {
        if let Some(notify) = self.notify.take() {
            let _ = rustix::net::send(&notify, &[1], Self::SEND_FLAGS);
            drop(notify);
        }
    }
}

impl ShutdownBell {
    #[expect(
        clippy::expect_used,
        reason = "The wake deadline fits the OS time range."
    )]
    pub(super) fn timespec(duration: std::time::Duration) -> Timespec {
        duration.try_into().expect("duration fits")
    }

    /// Return false on shutdown. On readiness or timeout, retry the nonblocking operation.
    /// No thread drains the bell, so one signal wakes both socket threads.
    pub(in crate::cache::cache_stores::shared) fn wait_to_retry(
        &self,
        socket: &impl AsFd,
        events: rustix::event::PollFlags,
        timeout: Option<&Timespec>,
    ) -> std::io::Result<bool> {
        let mut ready = [
            rustix::event::PollFd::new(socket, events),
            rustix::event::PollFd::new(&self.wait, rustix::event::PollFlags::IN),
        ];
        loop {
            match rustix::event::poll(&mut ready, timeout) {
                Err(rustix::io::Errno::INTR) => {}
                Ok(_) => return Ok(ready[1].revents().is_empty()),
                Err(error) => return Err(std::io::Error::from(error)),
            }
        }
    }

    pub(in crate::cache::cache_stores::shared) fn wait_backoff(
        &self,
        duration: std::time::Duration,
    ) {
        let mut ready = [rustix::event::PollFd::new(
            &self.wait,
            rustix::event::PollFlags::IN,
        )];
        let timeout = Self::timespec(duration);
        let _ = rustix::event::poll(&mut ready, Some(&timeout));
    }
}

impl AsFd for ShutdownBell {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.wait.as_fd()
    }
}
