//! Shuttle's park token models the socket bell without losing a wake between checks.
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::task::Wake;
use std::time::Duration;

use super::super::protocol::FrameSocket;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::thread::Thread;
use crate::io::sync::thread::{self};

pub(super) struct SessionWaker {
    session: Thread,
    rung: AtomicBool,
    last_now: Mutex<Option<Duration>>,
}
impl SessionWaker {
    pub(super) fn new() -> io::Result<Self> {
        Ok(Self {
            session: thread::current(),
            rung: AtomicBool::new(false),
            last_now: Mutex::new(None),
        })
    }
    pub(super) fn wait_for(
        &self,
        socket: &FrameSocket,
        poll_incoming: bool,
        wait_limit: Option<Duration>,
    ) -> io::Result<bool> {
        let seen = {
            let mut last_now = self.last_now.lock().unwrap_or_else(PoisonError::into_inner);
            *last_now.get_or_insert_with(|| socket.now())
        };
        loop {
            let ready = socket.ready(poll_incoming);
            if self.rung.swap(false, Ordering::AcqRel)
                || ready
                || wait_limit.is_some_and(|limit| limit.is_zero())
            {
                *self.last_now.lock().unwrap_or_else(PoisonError::into_inner) = Some(socket.now());
                return Ok(ready);
            }
            socket.recheck_later();
            let now = socket.now();
            if now != seen {
                *self.last_now.lock().unwrap_or_else(PoisonError::into_inner) = Some(now);
                return Ok(false);
            }
            thread::park();
        }
    }
    pub(super) fn wake_to_send(self: &Arc<Self>) {
        if thread::current().id() != self.session.id() {
            self.wake_by_ref();
        }
    }
}
impl Wake for SessionWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.rung.store(true, Ordering::Release);
        self.session.unpark();
    }
}
