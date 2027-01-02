use std::io;
use std::task::Waker;

#[cfg(test)]
use crate::io::sync::Arc;
use crate::io::sync::Mutex;
#[cfg(test)]
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::AtomicU8;
#[cfg(test)]
use crate::io::sync::atomic::AtomicUsize;
use crate::io::sync::atomic::Ordering;
use crate::io::sync::catch_foreign_unwind;
use crate::io::sync::mpsc;
use crate::io::sync::thread;

/// Crossbeam 0.5.17 spins and yields before `recv` parks on an empty channel.
/// At QD=1 the worker and the relay can both pay this cost after a read.
/// A single-arm `select!` expands to `recv`. The reusable `Select::select`
/// tries once before it registers the waiter.
pub(super) fn parked_messages<T>(rx: &mpsc::Receiver<T>) -> impl Iterator<Item = T> + '_ {
    #[cfg(all(feature = "shuttle", any(test, t4_simulated)))]
    {
        rx.iter()
    }
    #[cfg(not(all(feature = "shuttle", any(test, t4_simulated))))]
    {
        let mut select = crossbeam_channel::Select::new();
        select.recv(rx);
        std::iter::from_fn(move || select.select().recv(rx).ok())
    }
}

/// Wraps an internal `t4`-owned [`Waker`] (such as `ClientReads`'s `FuturesUnordered` session task
/// waker, which only enqueues onto an internal lock-free MPSC list and rings `SessionWaker`'s
/// nonblocking socketpair) so [`WakerRelay`] delivers it inline on the completing worker thread
/// without hopping through the detached foreign-waker relay thread.
#[cfg(any(unix, test))]
mod inline_waker {
    use std::mem::ManuallyDrop;
    use std::sync::Arc;
    use std::task::RawWaker;
    use std::task::RawWakerVTable;
    use std::task::Waker;

    pub(super) fn wrap(inner: Waker) -> Waker {
        let raw = Arc::into_raw(Arc::new(inner)).cast::<()>();
        // SAFETY: `raw` comes from `Arc::into_raw(Arc<Waker>)`, and `vtable()` upholds
        // `RawWakerVTable`'s ownership contract on that `Arc<Waker>` across threads.
        unsafe { Waker::from_raw(RawWaker::new(raw, vtable())) }
    }

    #[inline]
    pub(super) fn is_inline_safe(waker: &Waker) -> bool {
        std::ptr::eq(waker.vtable(), vtable())
    }

    #[inline(never)]
    fn vtable() -> &'static RawWakerVTable {
        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(clone_raw, wake_raw, wake_by_ref_raw, drop_raw);
        &VTABLE
    }

    unsafe fn clone_raw(data: *const ()) -> RawWaker {
        // SAFETY: `data` is a live `Arc<Waker>` pointer owned by the cloned `Waker`.
        unsafe { Arc::increment_strong_count(data.cast::<Waker>()) };
        RawWaker::new(data, vtable())
    }

    unsafe fn wake_raw(data: *const ()) {
        // SAFETY: `wake` consumes the `Waker`'s owned `Arc<Waker>` reference.
        let inner = unsafe { Arc::from_raw(data.cast::<Waker>()) };
        inner.wake_by_ref();
    }

    unsafe fn wake_by_ref_raw(data: *const ()) {
        // SAFETY: `data` remains borrowed for the duration of `wake_by_ref`.
        let inner = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<Waker>()) });
        inner.wake_by_ref();
    }

    unsafe fn drop_raw(data: *const ()) {
        // SAFETY: `drop` consumes the `Waker`'s owned `Arc<Waker>` reference.
        drop(unsafe { Arc::from_raw(data.cast::<Waker>()) });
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

/// The helper thread isolates foreign callbacks from worker locks. If the
/// helper cannot accept a wake, the caller delivers it with panic isolation.
pub(crate) struct WakerRelay {
    thread_name: &'static str,
    inline: bool,
    state: AtomicU8,
    channel: Mutex<Option<mpsc::Sender<WakeItem>>>,
    #[cfg(test)]
    fail_spawn: AtomicBool,
    #[cfg(test)]
    relayed_count: AtomicUsize,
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
            relayed_count: AtomicUsize::new(0),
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
        if self.state.load(Ordering::Acquire) == Self::CLOSED {
            return Ok(false);
        }
        if channel.is_some() {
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
                for first in parked_messages(&rx) {
                    first.deliver();
                    while let Ok(more) = rx.try_recv() {
                        more.deliver();
                    }
                }
                #[cfg(test)]
                exited.store(true, Ordering::Release);
            })?;
        *channel = Some(tx);
        self.state.store(Self::STARTED, Ordering::Release);
        Ok(true)
    }

    fn try_send(&self, item: WakeItem) -> Option<WakeItem> {
        let channel = self
            .channel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*channel {
            Some(tx) => tx.send(item).err().map(|err| err.0),
            None => Some(item),
        }
    }

    fn dispatch(&self, item: WakeItem) {
        if self.inline {
            item.deliver();
            return;
        }
        #[cfg(test)]
        self.relayed_count.fetch_add(1, Ordering::Relaxed);
        let unsent = if matches!(self.try_start(), Ok(true)) {
            self.try_send(item)
        } else {
            Some(item)
        };
        // The channel lock must be free before a callback can reenter close().
        if let Some(item) = unsent {
            item.deliver();
        }
    }

    #[cfg(any(unix, test))]
    pub(crate) fn inline_safe_waker(inner: Waker) -> Waker {
        inline_waker::wrap(inner)
    }

    #[inline]
    fn is_inline_safe(waker: &Waker) -> bool {
        #[cfg(any(unix, test))]
        {
            inline_waker::is_inline_safe(waker)
        }
        #[cfg(not(any(unix, test)))]
        {
            let _ = waker;
            false
        }
    }

    pub(crate) fn wake(&self, waker: Waker) {
        if Self::is_inline_safe(&waker) {
            waker.wake();
            return;
        }
        self.dispatch(WakeItem::One(waker));
    }

    pub(crate) fn wake_all(&self, mut wakers: Vec<Waker>) {
        self.wake_batch(&mut wakers);
    }

    #[expect(
        clippy::expect_used,
        reason = "The branch checks for exactly one waker."
    )]
    pub(super) fn wake_batch(&self, wakers: &mut Vec<Waker>) {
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
            _ => self.dispatch(WakeItem::Batch(std::mem::take(wakers))),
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
            self.state.store(Self::CLOSED, Ordering::Release);
            channel.take()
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
            .is_some()
    }

    #[cfg(test)]
    pub(crate) fn exited_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.exited)
    }

    #[cfg(test)]
    pub(crate) fn relayed_count(&self) -> usize {
        self.relayed_count.load(Ordering::Relaxed)
    }

    #[cfg(all(loom, test, not(feature = "shuttle")))]
    fn started_for_loom() -> (Self, mpsc::Receiver<WakeItem>) {
        let (tx, rx) = mpsc::channel();
        let relay = Self {
            thread_name: "t4-loom-relay",
            inline: false,
            state: AtomicU8::new(Self::STARTED),
            channel: Mutex::new(Some(tx)),
            fail_spawn: AtomicBool::new(false),
            relayed_count: AtomicUsize::new(0),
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
    use crate::io::test_schedule::TestSchedule;

    struct ThreadRecorder {
        tx: mpsc::Sender<Option<String>>,
        panic_after_send: bool,
    }

    impl Wake for ThreadRecorder {
        fn wake(self: StdArc<Self>) {
            drop(self.tx.send(thread::current().name().map(str::to_owned)));
            assert!(
                !self.panic_after_send,
                "foreign waker panicked on relay thread"
            )
        }
    }

    #[test]
    fn relay_isolates_panics_and_drains_queued_wakes_on_close() {
        TestSchedule::check(|| {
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

    #[test]
    fn spawn_failure_and_close_deliver_inline_even_after_a_panic() {
        TestSchedule::once(|| {
            let relay = WakerRelay::new("unavailable");
            relay.set_fail_spawn(true);
            let (tx, rx) = mpsc::channel();
            let record = |panic_after_send| {
                Waker::from(StdArc::new(ThreadRecorder {
                    tx: tx.clone(),
                    panic_after_send,
                }))
            };
            relay.wake_all(vec![record(true), record(false)]);
            relay.close();
            relay.wake(record(false));
            for _ in 0..3 {
                assert_eq!(
                    rx.try_recv().unwrap(),
                    thread::current().name().map(str::to_owned)
                );
            }
            assert!(rx.try_recv().is_err());
        });
    }

    #[test]
    fn miri_inline_safe_waker_clone_wake_by_ref_wake_and_drop() {
        TestSchedule::check(|| {
            struct Counter(AtomicUsize);

            impl Wake for Counter {
                fn wake(self: StdArc<Self>) {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }

            let relay = WakerRelay::new("t4-unstarted-miri-relay");
            let count = StdArc::new(Counter(AtomicUsize::new(0)));
            let w1 = WakerRelay::inline_safe_waker(Waker::from(StdArc::clone(&count)));
            assert!(w1.clone().will_wake(&w1));
            let w2 = w1.clone();
            assert!(WakerRelay::is_inline_safe(&w2));
            let w3 = w2.clone();
            w1.wake_by_ref();
            drop(w1);

            let worker = thread::spawn(move || {
                w2.wake_by_ref();
                w2.wake();
            });
            let mut batch = vec![w3.clone(), w3];
            let capacity = batch.capacity();
            relay.wake_batch(&mut batch);
            assert!(batch.is_empty());
            assert_eq!(batch.capacity(), capacity);
            worker.join().unwrap();

            assert!(!relay.has_thread());
            assert_eq!(relay.relayed_count(), 0);
            assert_eq!(count.0.load(Ordering::Relaxed), 5);
        });
    }
}

#[cfg(test)]
#[cfg(all(loom, not(feature = "shuttle")))]
pub(super) mod loom_tests {
    use std::sync::Arc as StdArc;
    use std::task::Wake;

    use loom::sync::atomic::AtomicUsize;
    use loom::sync::atomic::Ordering as LoomOrdering;
    use loom::thread as loom_thread;

    use super::*;

    pub(in crate::io) struct CountingWaker {
        wakes: AtomicUsize,
    }

    impl CountingWaker {
        pub(in crate::io) fn new() -> (StdArc<Self>, Waker) {
            let tracker = StdArc::new(Self {
                wakes: AtomicUsize::new(0),
            });
            let waker = Waker::from(StdArc::clone(&tracker));
            (tracker, waker)
        }

        pub(in crate::io) fn wakes(&self) -> usize {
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
    fn loom_wake_batch_and_wake_racing_close_deliver_exactly_once() {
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

            assert_eq!(b1_tracker.wakes(), 1);
            assert_eq!(b1_tracker.wakes(), b2_tracker.wakes());
            assert_eq!(single_tracker.wakes(), 1);
            assert_eq!(StdArc::strong_count(&b1_tracker), 1);
            assert_eq!(StdArc::strong_count(&b2_tracker), 1);
            assert_eq!(StdArc::strong_count(&single_tracker), 1);
        });
    }

    #[test]
    fn loom_disconnected_channel_delivers_inline_despite_close() {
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

            assert_eq!(b1_tracker.wakes(), 1);
            assert_eq!(b2_tracker.wakes(), 1);
            assert_eq!(StdArc::strong_count(&b1_tracker), 1);
            assert_eq!(StdArc::strong_count(&b2_tracker), 1);
        });
    }

    #[test]
    fn loom_unstarted_spawn_failure_races_close() {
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

            assert_eq!(b1_tracker.wakes(), 1);
            assert_eq!(single_tracker.wakes(), 1);
            assert_eq!(StdArc::strong_count(&b1_tracker), 1);
            assert_eq!(StdArc::strong_count(&single_tracker), 1);
        });
    }
}
