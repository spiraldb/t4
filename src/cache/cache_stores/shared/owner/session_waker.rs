use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::task::Wake;
use std::thread::{self, ThreadId};
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec};

use crate::cache::cache_stores::shared::protocol::FrameSocket;
use crate::cache::cache_stores::shared::spin_wait::SpinWait;
use crate::io::sync::atomic::{AtomicBool, Ordering};

struct BellLatch {
    rung: AtomicBool,
}

impl BellLatch {
    fn new() -> Self {
        Self {
            rung: AtomicBool::new(false),
        }
    }

    /// Marks the bell as rung and returns `true` if the caller should write a wake byte.
    ///
    /// `SeqCst` pairs with [`Self::rearm`] so a producer queueing work before `try_ring`
    /// and the consumer checking queued work after `rearm` cannot both miss each other on
    /// weak memory architectures (e.g. ARM64 Store-Load reordering).
    fn try_ring(&self) -> bool {
        !self.rung.swap(true, Ordering::SeqCst)
    }

    /// Rearms the bell after draining it so subsequent wakes write a fresh wake byte.
    ///
    /// Uses `swap(..., SeqCst)` rather than `store(..., Release)` so this write cannot be
    /// reordered after the consumer's subsequent check of queued work and synchronizes with
    /// a racing `try_ring` that observed the bell already rung.
    fn rearm(&self) {
        self.rung.swap(false, Ordering::SeqCst);
    }
}

pub(super) struct SessionWaker {
    session: ThreadId,
    latch: BellLatch,
    ring: UnixStream,
    bell: UnixStream,
    idle: AtomicBool,
}

impl SessionWaker {
    pub(super) fn new() -> io::Result<Self> {
        let (ring, bell) = UnixStream::pair()?;
        ring.set_nonblocking(true)?;
        bell.set_nonblocking(true)?;
        Ok(Self {
            session: thread::current().id(),
            latch: BellLatch::new(),
            ring,
            bell,
            idle: AtomicBool::new(false),
        })
    }

    #[cfg(test)]
    pub(super) fn is_idle(&self) -> bool {
        self.idle.load(Ordering::Relaxed)
    }

    pub(super) fn wait_for(
        &self,
        socket: &FrameSocket,
        poll_incoming: bool,
        wait_limit: Option<Duration>,
    ) -> io::Result<bool> {
        let socket_flags = if poll_incoming {
            PollFlags::IN
        } else {
            // Darwin XNU ignores descriptors polled with empty `events`; `POLLHUP` wakes on peer
            // closure on both Linux and macOS without waking on unread bytes while backpressured.
            PollFlags::HUP
        };
        let mut with_shutdown;
        let mut without_shutdown;
        let ready: &mut [PollFd<'_>] = match socket.shutdown_bell() {
            Some(shutdown) => {
                with_shutdown = [
                    PollFd::new(socket, socket_flags),
                    PollFd::new(&self.bell, PollFlags::IN),
                    PollFd::new(shutdown, PollFlags::IN),
                ];
                &mut with_shutdown
            }
            None => {
                without_shutdown = [
                    PollFd::new(socket, socket_flags),
                    PollFd::new(&self.bell, PollFlags::IN),
                ];
                &mut without_shutdown
            }
        };
        let now = Timespec::default();
        let woke = !self.idle.load(Ordering::Relaxed)
            && SpinWait::BEFORE_SLEEP.until(|| Self::poll(ready, &now))?;
        let timed_out = if !woke {
            let timeout = match wait_limit {
                Some(limit) if limit < FrameSocket::RECHECK => Timespec {
                    tv_sec: limit.as_secs().try_into().expect("smaller than RECHECK"),
                    tv_nsec: limit.subsec_nanos().into(),
                },
                _ => FrameSocket::recheck(),
            };
            !Self::poll(ready, &timeout)?
        } else {
            false
        };
        self.idle.store(timed_out, Ordering::Relaxed);
        let socket_ready = !ready[0].revents().is_empty();
        let bell_ready = !ready[1].revents().is_empty();
        let shutdown_ready = ready.get(2).is_some_and(|fd| !fd.revents().is_empty());
        if bell_ready {
            // A bell drained whenever it rang never holds a byte when it hasn't: no spin.
            let mut rung = [0; 64];
            while matches!((&self.bell).read(&mut rung), Ok(read) if read > 0) {}
        }
        // Wakes from here on ring again; those before are the session's to run next.
        self.latch.rearm();
        Ok(socket_ready && !shutdown_ready)
    }

    fn poll(ready: &mut [PollFd<'_>], timeout: &Timespec) -> io::Result<bool> {
        loop {
            match rustix::event::poll(ready, Some(timeout)) {
                Err(rustix::io::Errno::INTR) => {}
                polled => return Ok(polled? > 0),
            }
        }
    }
}

impl SessionWaker {
    /// Its own thread sends what is queued before it waits, and would only ring its own bell.
    pub(super) fn wake_to_send(self: &std::sync::Arc<Self>) {
        if thread::current().id() != self.session {
            self.wake_by_ref();
        }
    }
}

impl Wake for SessionWaker {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        if self.latch.try_ring() {
            // A full bell has a byte to wake the thread already.
            let _ = (&self.ring).write(&[1]);
        }
    }
}

#[cfg(all(loom, test, not(feature = "shuttle")))]
mod loom_tests {
    use loom::sync::Arc;
    use loom::thread;

    use super::*;

    #[test]
    fn bell_latch_prevents_lost_wakeup_when_already_rung() {
        loom::model(|| {
            let latch = Arc::new(BellLatch::new());
            let work_queued = Arc::new(AtomicBool::new(false));
            // Simulate a prior wake that woke the consumer and is now being drained.
            assert!(latch.try_ring());

            let producer_latch = Arc::clone(&latch);
            let producer_work = Arc::clone(&work_queued);
            let producer = thread::spawn(move || {
                producer_work.store(true, Ordering::Release);
                producer_latch.try_ring()
            });

            // Consumer drains the bell, rearms the latch, and checks for queued work.
            latch.rearm();
            let saw_work = work_queued.load(Ordering::Acquire);
            let rang = producer.join().unwrap();

            assert!(
                saw_work || rang,
                "lost wakeup: consumer missed queued work and producer did not ring"
            );
        });
    }

    #[test]
    fn bell_latch_prevents_lost_wakeup_with_two_producers() {
        loom::model(|| {
            let latch = Arc::new(BellLatch::new());
            let work_a = Arc::new(AtomicBool::new(false));
            let work_b = Arc::new(AtomicBool::new(false));
            assert!(latch.try_ring());

            let latch_a = Arc::clone(&latch);
            let flag_a = Arc::clone(&work_a);
            let producer_a = thread::spawn(move || {
                flag_a.store(true, Ordering::Release);
                latch_a.try_ring()
            });

            let latch_b = Arc::clone(&latch);
            let flag_b = Arc::clone(&work_b);
            let producer_b = thread::spawn(move || {
                flag_b.store(true, Ordering::Release);
                latch_b.try_ring()
            });

            latch.rearm();
            let saw_a = work_a.load(Ordering::Acquire);
            let saw_b = work_b.load(Ordering::Acquire);

            let rang_a = producer_a.join().unwrap();
            let rang_b = producer_b.join().unwrap();

            assert!(
                (saw_a && saw_b) || rang_a || rang_b,
                "lost wakeup: missed queued work with no fresh ring"
            );
        });
    }
}
