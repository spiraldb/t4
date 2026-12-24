use std::io;
use std::mem::ManuallyDrop;
use std::task::{RawWaker, RawWakerVTable, Waker};

#[cfg(test)]
use crate::io::sync::Arc;
#[cfg(test)]
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::{AtomicU8, Ordering};
use crate::io::sync::thread;
use crate::io::sync::{Mutex, catch_foreign_unwind, mpsc};

/// Internal `t4`-owned wakeup primitive that is guaranteed never to panic, block, acquire caller
/// locks, or drop cache/worker handles, and is therefore safe to invoke inline on internal worker
/// threads without hopping through a [`WakerRelay`] helper thread.
#[cfg(any(unix, test))]
pub(crate) trait InlineSafeWake: Send + Sync + 'static {
    fn wake_inline_safe(&self);
}

#[cfg(any(unix, test))]
impl<T: InlineSafeWake> InlineSafeWake for std::sync::Arc<T> {
    fn wake_inline_safe(&self) {
        (**self).wake_inline_safe();
    }
}

struct InlineWaker {
    #[cfg(any(unix, test))]
    inner: Box<dyn InlineSafeWake>,
}

impl InlineWaker {
    #[cfg(any(unix, test))]
    fn into_waker(wake: impl InlineSafeWake) -> Waker {
        let raw = std::sync::Arc::into_raw(std::sync::Arc::new(Self {
            inner: Box::new(wake),
        }))
        .cast::<()>();
        // SAFETY: `raw` comes from `Arc::into_raw(Arc<InlineWaker>)`, and `vtable()` upholds
        // `RawWakerVTable`'s ownership contract on that `Arc` across threads (`Send + Sync`).
        unsafe { Waker::from_raw(RawWaker::new(raw, Self::vtable())) }
    }

    #[inline(never)]
    fn vtable() -> &'static RawWakerVTable {
        const VTABLE: RawWakerVTable = RawWakerVTable::new(
            InlineWaker::clone_raw,
            InlineWaker::wake_raw,
            InlineWaker::wake_by_ref_raw,
            InlineWaker::drop_raw,
        );
        &VTABLE
    }

    unsafe fn clone_raw(data: *const ()) -> RawWaker {
        // SAFETY: `data` is a live `Arc<Self>` raw pointer owned by the cloned `Waker`.
        unsafe { std::sync::Arc::increment_strong_count(data.cast::<Self>()) };
        RawWaker::new(data, Self::vtable())
    }

    unsafe fn wake_raw(data: *const ()) {
        // SAFETY: `wake` consumes the `Waker`'s owned `Arc<Self>` reference.
        let this = unsafe { std::sync::Arc::from_raw(data.cast::<Self>()) };
        #[cfg(any(unix, test))]
        this.inner.wake_inline_safe();
        #[cfg(not(any(unix, test)))]
        let _ = this;
    }

    unsafe fn wake_by_ref_raw(data: *const ()) {
        // SAFETY: `data` remains borrowed for the duration of `wake_by_ref`.
        let this = ManuallyDrop::new(unsafe { std::sync::Arc::from_raw(data.cast::<Self>()) });
        #[cfg(any(unix, test))]
        this.inner.wake_inline_safe();
        #[cfg(not(any(unix, test)))]
        let _ = this;
    }

    unsafe fn drop_raw(data: *const ()) {
        // SAFETY: `drop` consumes the `Waker`'s owned `Arc<Self>` reference.
        drop(unsafe { std::sync::Arc::from_raw(data.cast::<Self>()) });
    }
}

enum WakeItem {
    One(Waker),
    Batch(Vec<Waker>),
}

impl WakeItem {
    fn deliver(self) {
        match self {
            Self::One(waker) => {
                catch_foreign_unwind(|| waker.wake());
            }
            Self::Batch(wakers) => WakerRelay::wake_inline(wakers),
        }
    }
}

#[derive(Default)]
struct RelayChannel {
    tx: Option<mpsc::Sender<WakeItem>>,
    closed: bool,
}

/// Dispatches foreign `Waker::wake()` callbacks on a lazily-spawned helper thread so internal
/// worker threads (`t4-io-worker`, `t4-disk-writer`) never block on caller/executor locks held
/// across synchronous teardown.
///
/// Closing or dropping `WakerRelay` detaches and closes the sender without joining the helper
/// thread, so foreign `Waker` or thread-local destructors can never form a teardown join cycle.
pub(crate) struct WakerRelay {
    thread_name: &'static str,
    inline: bool,
    state: AtomicU8,
    channel: Mutex<RelayChannel>,
    #[cfg(test)]
    fail_spawn: AtomicBool,
    #[cfg(test)]
    exited: Arc<AtomicBool>,
}

impl WakerRelay {
    const UNSTARTED: u8 = 0;
    const STARTED: u8 = 1;
    const CLOSED: u8 = 2;

    pub(crate) fn new(thread_name: &'static str) -> Self {
        Self::build(thread_name, false)
    }

    /// Delivers wakers inline with panic isolation (used in deterministic zero-thread simulation,
    /// Shuttle model checking, and standalone unit tests without a worker thread).
    #[cfg(any(test, feature = "shuttle", feature = "simulation"))]
    pub(crate) fn inline() -> Self {
        Self::build("", true)
    }

    fn build(thread_name: &'static str, inline: bool) -> Self {
        Self {
            thread_name,
            inline,
            state: AtomicU8::new(if inline {
                Self::STARTED
            } else {
                Self::UNSTARTED
            }),
            channel: Mutex::default(),
            #[cfg(test)]
            fail_spawn: AtomicBool::new(false),
            #[cfg(test)]
            exited: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Lazily spawns the helper thread if not yet started. Returns `Ok(true)` when ready to
    /// accept wakes, `Ok(false)` if `close()` has already been called, or `Err(err)` if OS thread
    /// creation failed (for example `EAGAIN`). Once started, subsequent checks are a single
    /// lock-free `Acquire` load.
    pub(crate) fn try_start(&self) -> io::Result<bool> {
        if self.inline {
            return Ok(true);
        }
        match self.state.load(Ordering::Acquire) {
            Self::STARTED => return Ok(true),
            Self::CLOSED => return Ok(false),
            _ => {}
        }
        let mut channel = self
            .channel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if channel.closed {
            return Ok(false);
        }
        if channel.tx.is_some() {
            return Ok(true);
        }
        #[cfg(test)]
        if self.fail_spawn.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "simulated waker relay spawn failure",
            ));
        }
        let (tx, rx) = mpsc::channel::<WakeItem>();
        #[cfg(test)]
        let exited = Arc::clone(&self.exited);
        thread::Builder::new()
            .name(self.thread_name.into())
            .spawn(move || {
                while let Ok(first) = rx.recv() {
                    first.deliver();
                    while let Ok(more) = rx.try_recv() {
                        more.deliver();
                    }
                }
                #[cfg(test)]
                exited.store(true, Ordering::Release);
            })?;
        channel.tx = Some(tx);
        self.state.store(Self::STARTED, Ordering::Release);
        Ok(true)
    }

    fn try_send(&self, item: WakeItem) -> Option<WakeItem> {
        let channel = self
            .channel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &channel.tx {
            Some(tx) => tx.send(item).err().map(|err| err.0),
            None => Some(item),
        }
    }

    fn dispatch(&self, item: WakeItem) {
        if self.inline {
            item.deliver();
            return;
        }
        if let Some(item) = self.try_send(item)
            && matches!(self.try_start(), Ok(true))
        {
            let _ = self.try_send(item);
        }
    }

    /// Wraps an internal [`InlineSafeWake`] into a [`Waker`] that [`WakerRelay`] delivers inline
    /// on the completing thread without hopping through the detached foreign-waker relay thread.
    #[cfg(any(unix, test))]
    pub(crate) fn inline_safe_waker(wake: impl InlineSafeWake) -> Waker {
        InlineWaker::into_waker(wake)
    }

    #[inline]
    fn is_inline_safe(waker: &Waker) -> bool {
        std::ptr::eq(waker.vtable(), InlineWaker::vtable())
    }

    pub(crate) fn wake(&self, waker: Waker) {
        if Self::is_inline_safe(&waker) {
            waker.wake();
            return;
        }
        self.dispatch(WakeItem::One(waker));
    }

    pub(crate) fn wake_all(&self, mut wakers: Vec<Waker>) {
        wakers.retain(|waker| {
            if Self::is_inline_safe(waker) {
                waker.wake_by_ref();
                false
            } else {
                true
            }
        });
        match wakers.len() {
            0 => {}
            1 => self.dispatch(WakeItem::One(wakers.pop().expect("single waker"))),
            _ => self.dispatch(WakeItem::Batch(wakers)),
        }
    }

    /// Invokes every waker on the current thread with individual panic isolation.
    pub(crate) fn wake_inline(wakers: impl IntoIterator<Item = Waker>) {
        for waker in wakers {
            catch_foreign_unwind(|| waker.wake());
        }
    }

    /// Drops the sender without joining the helper thread so queued wakers drain naturally and
    /// teardown never blocks on foreign locks or TLS destructors.
    pub(crate) fn close(&self) {
        if self.inline {
            return;
        }
        let tx = {
            let mut channel = self
                .channel
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            channel.closed = true;
            self.state.store(Self::CLOSED, Ordering::Release);
            channel.tx.take()
        };
        drop(tx);
    }

    #[cfg(test)]
    pub(crate) fn set_fail_spawn(&self, fail: bool) {
        self.fail_spawn.store(fail, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn has_thread(&self) -> bool {
        self.channel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tx
            .is_some()
    }

    #[cfg(test)]
    pub(crate) fn exited_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.exited)
    }

    #[cfg(all(loom, test, not(feature = "shuttle")))]
    fn started_for_loom() -> (Self, mpsc::Receiver<WakeItem>) {
        let (tx, rx) = mpsc::channel();
        let relay = Self {
            thread_name: "t4-loom-relay",
            inline: false,
            state: AtomicU8::new(Self::STARTED),
            channel: Mutex::new(RelayChannel {
                tx: Some(tx),
                closed: false,
            }),
            fail_spawn: AtomicBool::new(false),
            exited: Arc::new(AtomicBool::new(false)),
        };
        (relay, rx)
    }
}

impl Drop for WakerRelay {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc as StdArc;
    use std::task::Wake;

    use super::*;

    struct ThreadRecorder {
        tx: mpsc::Sender<Option<String>>,
        panic_after_send: bool,
    }

    impl Wake for ThreadRecorder {
        fn wake(self: StdArc<Self>) {
            let _ = self.tx.send(thread::current().name().map(str::to_owned));
            if self.panic_after_send {
                panic!("foreign waker panicked on relay thread");
            }
        }
    }

    #[test]
    fn relay_isolates_panics_and_drains_queued_wakes_on_close() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let relay = WakerRelay::new("t4-test-relay");
            assert!(!relay.has_thread());
            assert!(relay.try_start().unwrap());
            assert!(relay.has_thread());

            let exited = relay.exited_flag();
            let (tx, rx) = mpsc::channel();
            let panicking = Waker::from(StdArc::new(ThreadRecorder {
                tx: tx.clone(),
                panic_after_send: true,
            }));
            let normal = Waker::from(StdArc::new(ThreadRecorder {
                tx,
                panic_after_send: false,
            }));

            relay.wake(panicking);
            relay.wake_all(vec![normal]);
            relay.close();
            assert!(!relay.has_thread());
            assert!(!relay.try_start().unwrap());

            assert_eq!(rx.recv().unwrap().as_deref(), Some("t4-test-relay"));
            assert_eq!(rx.recv().unwrap().as_deref(), Some("t4-test-relay"));
            while !exited.load(Ordering::Acquire) {
                thread::yield_now();
            }

            let inline = WakerRelay::inline();
            assert!(inline.try_start().unwrap());
            let (inline_tx, inline_rx) = mpsc::channel();
            inline.wake(Waker::from(StdArc::new(ThreadRecorder {
                tx: inline_tx,
                panic_after_send: true,
            })));
            assert!(inline_rx.try_recv().is_ok());
            inline.close();
        });
    }

    struct InlineThreadRecorder {
        tx: mpsc::Sender<thread::ThreadId>,
    }

    impl InlineSafeWake for InlineThreadRecorder {
        fn wake_inline_safe(&self) {
            let _ = self.tx.send(thread::current().id());
        }
    }

    #[test]
    fn inline_safe_wakers_bypass_relay_thread_in_single_and_mixed_batches() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let relay = WakerRelay::new("t4-test-mixed-relay");
            let caller_id = thread::current().id();
            let (inline_tx, inline_rx) = mpsc::channel();
            let inline_source = StdArc::new(InlineThreadRecorder { tx: inline_tx });

            // Waking an inline-safe waker neither spawns nor queues onto the relay thread.
            relay.wake(WakerRelay::inline_safe_waker(StdArc::clone(&inline_source)));
            assert!(!relay.has_thread());
            assert_eq!(inline_rx.try_recv().unwrap(), caller_id);

            // Cloned inline-safe wakers preserve vtable identity across `wake_all` mixed batches.
            assert!(relay.try_start().unwrap());
            let exited = relay.exited_flag();
            let (foreign_tx, foreign_rx) = mpsc::channel();
            let inline_waker = WakerRelay::inline_safe_waker(inline_source).clone();
            let foreign_waker = Waker::from(StdArc::new(ThreadRecorder {
                tx: foreign_tx,
                panic_after_send: false,
            }));
            relay.wake_all(vec![inline_waker, foreign_waker]);
            assert_eq!(inline_rx.try_recv().unwrap(), caller_id);
            assert_eq!(
                foreign_rx.recv().unwrap().as_deref(),
                Some("t4-test-mixed-relay")
            );
            relay.close();
            while !exited.load(Ordering::Acquire) {
                thread::yield_now();
            }
        });
    }

    #[test]
    fn miri_inline_safe_waker_clone_wake_by_ref_wake_and_drop() {
        crate::io::test_schedule::TestSchedule::once(|| {
            use crate::io::sync::atomic::AtomicUsize;

            struct Counter(AtomicUsize);

            impl InlineSafeWake for Counter {
                fn wake_inline_safe(&self) {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }

            let relay = WakerRelay::new("t4-unstarted-miri-relay");
            let count = StdArc::new(Counter(AtomicUsize::new(0)));
            let w1 = WakerRelay::inline_safe_waker(StdArc::clone(&count));
            let w2 = w1.clone();
            let w3 = w2.clone();
            w1.wake_by_ref();
            drop(w1);

            let worker = thread::spawn(move || {
                w2.wake_by_ref();
                w2.wake();
            });
            relay.wake_all(vec![w3.clone(), w3]);
            worker.join().unwrap();

            assert!(!relay.has_thread());
            assert_eq!(count.0.load(Ordering::Relaxed), 5);
        });
    }
}

#[cfg(all(loom, test, not(feature = "shuttle")))]
mod loom_tests {
    use std::sync::Arc as StdArc;
    use std::task::Wake;

    use loom::sync::atomic::{AtomicUsize, Ordering as LoomOrdering};
    use loom::thread as loom_thread;

    use super::*;

    struct CountingWaker {
        wakes: AtomicUsize,
    }

    impl CountingWaker {
        fn new() -> (StdArc<Self>, Waker) {
            let tracker = StdArc::new(Self {
                wakes: AtomicUsize::new(0),
            });
            let waker = Waker::from(StdArc::clone(&tracker));
            (tracker, waker)
        }

        fn wakes(&self) -> usize {
            self.wakes.load(LoomOrdering::Acquire)
        }
    }

    impl Wake for CountingWaker {
        fn wake(self: StdArc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &StdArc<Self>) {
            self.wakes.fetch_add(1, LoomOrdering::AcqRel);
        }
    }

    #[test]
    fn loom_wake_batch_and_wake_racing_close_deliver_at_most_once() {
        loom::model(|| {
            let (relay, rx) = WakerRelay::started_for_loom();
            let relay = StdArc::new(relay);
            let (b1_tracker, b1) = CountingWaker::new();
            let (b2_tracker, b2) = CountingWaker::new();
            let (single_tracker, single) = CountingWaker::new();

            let producer_relay = StdArc::clone(&relay);
            let producer = loom_thread::spawn(move || {
                producer_relay.wake_all(vec![b1, b2]);
                producer_relay.wake(single);
            });

            let closer_relay = StdArc::clone(&relay);
            let closer = loom_thread::spawn(move || {
                closer_relay.close();
            });

            producer.join().unwrap();
            closer.join().unwrap();

            while let Ok(item) = rx.try_recv() {
                item.deliver();
            }

            assert!(b1_tracker.wakes() <= 1);
            assert_eq!(b1_tracker.wakes(), b2_tracker.wakes());
            assert!(single_tracker.wakes() <= 1);
            assert_eq!(StdArc::strong_count(&b1_tracker), 1);
            assert_eq!(StdArc::strong_count(&b2_tracker), 1);
            assert_eq!(StdArc::strong_count(&single_tracker), 1);
        });
    }

    #[test]
    fn loom_wake_with_disconnected_channel_races_close_without_inline_call() {
        loom::model(|| {
            let (relay, rx) = WakerRelay::started_for_loom();
            drop(rx);
            let relay = StdArc::new(relay);
            let (b1_tracker, b1) = CountingWaker::new();
            let (b2_tracker, b2) = CountingWaker::new();

            let producer_relay = StdArc::clone(&relay);
            let producer = loom_thread::spawn(move || {
                producer_relay.wake_all(vec![b1, b2]);
            });

            let closer_relay = StdArc::clone(&relay);
            let closer = loom_thread::spawn(move || {
                closer_relay.close();
            });

            producer.join().unwrap();
            closer.join().unwrap();

            assert_eq!(b1_tracker.wakes(), 0);
            assert_eq!(b2_tracker.wakes(), 0);
            assert_eq!(StdArc::strong_count(&b1_tracker), 1);
            assert_eq!(StdArc::strong_count(&b2_tracker), 1);
        });
    }

    #[test]
    fn loom_unstarted_spawn_failure_and_inline_relay_race_close() {
        loom::model(|| {
            let drop_relay = StdArc::new(WakerRelay::new("t4-loom-drop"));
            drop_relay.set_fail_spawn(true);
            let (b1_tracker, b1) = CountingWaker::new();
            let (single_tracker, single) = CountingWaker::new();

            let producer_drop = StdArc::clone(&drop_relay);
            let producer = loom_thread::spawn(move || {
                producer_drop.wake_all(vec![b1]);
                producer_drop.wake(single);
            });

            let closer_drop = StdArc::clone(&drop_relay);
            let closer = loom_thread::spawn(move || {
                closer_drop.close();
            });

            producer.join().unwrap();
            closer.join().unwrap();

            assert_eq!(b1_tracker.wakes(), 0);
            assert_eq!(single_tracker.wakes(), 0);
            assert_eq!(StdArc::strong_count(&b1_tracker), 1);
            assert_eq!(StdArc::strong_count(&single_tracker), 1);
        });

        loom::model(|| {
            let inline = StdArc::new(WakerRelay::inline());
            let (b_tracker, b) = CountingWaker::new();
            let (s_tracker, s) = CountingWaker::new();

            let w_inline = StdArc::clone(&inline);
            let waker_thread = loom_thread::spawn(move || {
                w_inline.wake_all(vec![b]);
                w_inline.wake(s);
            });
            let c_inline = StdArc::clone(&inline);
            let close_thread = loom_thread::spawn(move || {
                c_inline.close();
            });

            waker_thread.join().unwrap();
            close_thread.join().unwrap();

            assert_eq!(b_tracker.wakes(), 1);
            assert_eq!(s_tracker.wakes(), 1);
        });
    }
}
