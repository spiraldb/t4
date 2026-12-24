//! Shuttle's park token models the socket bell without losing a wake between checks.
use super::super::protocol::FrameSocket;
use crate::io::sync::{
    atomic::{AtomicBool, Ordering},
    thread::{self, Thread},
};
use crate::io::waker_relay::{InlineSafeWake, WakerRelay};
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Waker;
use std::time::Duration;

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
    pub(super) fn task_waker(self: &Arc<Self>) -> Waker {
        WakerRelay::inline_safe_waker(Arc::clone(self))
    }
    pub(super) fn wake_by_ref(&self) {
        self.rung.store(true, Ordering::Release);
        self.session.unpark();
    }
    pub(super) fn wake_to_send(self: &Arc<Self>) {
        if thread::current().id() != self.session.id() {
            self.wake_by_ref();
        }
    }
}
impl InlineSafeWake for SessionWaker {
    fn wake_inline_safe(&self) {
        self.wake_by_ref();
    }
}
