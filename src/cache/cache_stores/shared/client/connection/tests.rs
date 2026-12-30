use std::cell::Cell;
use std::io::Read;
#[cfg(not(feature = "shuttle"))]
use std::io::Write;
#[cfg(not(feature = "shuttle"))]
use std::os::unix::net::UnixStream;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::task::Waker;

use super::*;
#[cfg(not(feature = "shuttle"))]
use crate::cache::cache_stores::shared::protocol::OwnerRegion;
use crate::cache::policy::FetchRuns;
use crate::cache::policy::IoPhase;
use crate::cache::policy::LocatedRead;
use crate::cache::policy::ReadPlan;

impl Default for CallTable {
    fn default() -> Self {
        Self {
            #[cfg(feature = "object-store")]
            retirements: ClientRetirements::new(16),
            relay: std::sync::Arc::new(WakerRelay::new("t4-ipc-waker")),
            #[cfg(not(feature = "shuttle"))]
            outgoing: Default::default(),
            owner_gone: AtomicBool::new(false),
            calls: Mutex::default(),
        }
    }
}

#[cfg(all(feature = "object-store", feature = "shuttle"))]
#[test]
fn the_reader_confirms_only_the_generation_before_the_answered_call() {
    use crate::cache::storage::PathRetirement;
    use crate::cache::storage::PathTable;

    crate::io::test_schedule::TestSchedule::check(|| {
        let (peer, socket) = FrameSocket::pair().unwrap();
        let frames = FrameReceiver::new(socket.try_clone().unwrap());
        let mut requests = FrameReceiver::new(peer.try_clone().unwrap());
        let outbox = ClientRetirements::new(16);
        let connection = OwnerConnection::start(socket, frames, None, outbox.clone(), 1).unwrap();
        let record = |path: &[u8]| {
            outbox
                .lock()
                .unwrap()
                .record_path(path, PathRetirement::All)
                .unwrap();
        };
        record(b"first");
        let long = vec![0; PathTable::MAX_PATH_LEN + 1];
        assert_eq!(
            shuttle::future::block_on(connection.known_size(&long)).unwrap(),
            None
        );
        assert_eq!(connection.socket_bytes().0, 0);

        let mut probe = std::pin::pin!(connection.known_size(b"probe"));
        assert!(
            probe
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let mut next = || {
            ClientFrame::decode(requests.receive(FrameSocket::MOST_BYTES).unwrap().unwrap())
                .unwrap()
        };
        assert!(matches!(next(), ClientFrame::ForgetPath { .. }));
        let ClientFrame::KnownSize { call, .. } = next() else {
            panic!("expected size probe")
        };
        // Eagerly flush `second` onto the same connection before `KnownSize` answers so
        // `flushed.generation` advances past `receipt.generation`; answering `call` must still
        // confirm only `first` and leave `second` unconfirmed for replay on disconnect.
        {
            let mut pending = outbox.lock().unwrap();
            let frame = pending.record_path(b"second", PathRetirement::All).unwrap();
            connection.try_flush_retirement(&mut pending, &frame);
            assert_eq!(
                pending.flushed,
                Some(RetirementReceipt {
                    connection: 1,
                    generation: 2,
                })
            );
        }
        assert!(matches!(next(), ClientFrame::ForgetPath { .. }));
        peer.send(&OwnerFrame::KnownSize { call, size: None }.encode())
            .unwrap();
        peer.shut_down();
        while !connection.owner_gone() {
            thread::yield_now();
        }
        // The caller never polls the reply. The disconnect leaves the newer path for replay.
        let pending = outbox.lock().unwrap();
        assert_eq!(pending.paths.len(), 1);
        assert!(pending.paths.contains_key(&b"second"[..]));
    });
}

#[test]
fn disk_events_are_bounded_per_read_and_delivered_in_order_before_a_ready_reply() {
    struct Record(Mutex<Vec<u64>>);
    impl ReadPolicy for Record {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            FetchRuns::default().plan(read)
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            self.0.lock().unwrap().push(event.io().bytes());
        }
    }

    crate::io::test_schedule::TestSchedule::once(|| {
        let table = std::sync::Arc::new(CallTable::default());
        let event = |bytes| IoEvent::new(Io::DiskRead { drive: 0, bytes }, IoPhase::Started);
        table.calls().reads.insert(10, ReadEvents::default());
        for bytes in 1..=CallTable::MAX_READ_EVENTS as u32 {
            table.disk_read(10, event(bytes)).unwrap();
        }
        assert!(table.disk_read(10, event(1)).is_err());
        for poll_early in [false, true] {
            let (read, [started, finish]) = table.start_read().unwrap().unwrap();
            let record = Record(Mutex::default());
            let call = started.number;
            let mut start = std::pin::pin!(started.for_read(read, &record));
            let mut cx = Context::from_waker(Waker::noop());
            if poll_early {
                assert!(start.as_mut().poll(&mut cx).is_pending());
            }
            table.disk_read(read, event(9)).unwrap();
            let frame = OwnerFrame::Started {
                call,
                version: crate::cache::storage::FileVersion::named(
                    crate::cache::FileVersionId::new(1),
                    4096,
                )
                .unwrap(),
                next: crate::cache::cache_stores::shared::protocol::NextStep::Fetch(Vec::new()),
            };
            table.answer(frame.clone()).unwrap();
            table.disk_read(read, event(3)).unwrap();
            table
                .answer(OwnerFrame::Served {
                    call: finish.number,
                    bytes: None,
                })
                .unwrap();
            assert_eq!(start.poll(&mut cx).map(Result::unwrap), Poll::Ready(frame));
            assert_eq!(*record.0.lock().unwrap(), [9]);
            let done = std::pin::pin!(finish.for_read(read, &record));
            assert!(matches!(
                done.poll(&mut cx),
                Poll::Ready(Ok(OwnerFrame::Served { .. }))
            ));
            assert_eq!(*record.0.lock().unwrap(), [9, 3]);
            table.calls().reads.remove(&read);
        }
        table.calls().reads.remove(&10);
        table.disk_read(10, event(1)).unwrap();
        assert!(!table.calls().reads.contains_key(&10));
    });
}

#[test]
fn an_answer_to_a_call_given_up_is_dropped() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let table = std::sync::Arc::new(CallTable::default());
        let given_up = table.wait().unwrap();
        let number = given_up.number;
        drop(given_up);
        assert!(table.calls().waiting.values().next().is_none());
        table
            .answer(OwnerFrame::Committed { call: number })
            .unwrap();

        let never_made = OwnerFrame::Committed { call: number + 1 };
        assert!(table.answer(never_made).is_err());
    });
}

#[test]
fn spans_lent_come_back_only_once_the_owner_ends_their_read() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let region = ClientRegion::make().unwrap();
        let all = region.free_pages();
        let span = || std::sync::Arc::new(region.span(1).unwrap());
        let lent = LentSpans::default();
        lent.keep_until_ended(1, vec![span()]);
        lent.keep_until_ended(2, vec![span(), span()]);
        assert_eq!(region.free_pages(), all - 3);

        lent.ended(1);
        assert_eq!(region.free_pages(), all - 2);
        drop(lent);
        assert_eq!(region.free_pages(), all - 2, "never ended, never free");
    });
}

#[test]
fn owner_frames_shutdown_guard_fails_waiting_calls_keeps_live_lent_spans_and_shuts_socket() {
    crate::io::test_schedule::TestSchedule::once(|| {
        #[cfg(not(feature = "shuttle"))]
        let (mut owner_end, client_socket) = {
            let (owner_end, client_end) = UnixStream::pair().unwrap();
            (owner_end, FrameSocket::new(client_end).unwrap())
        };
        #[cfg(feature = "shuttle")]
        let (owner_end, client_socket) = FrameSocket::pair().unwrap();

        let region = ClientRegion::make().unwrap();
        let all = region.free_pages();
        let calls = std::sync::Arc::new(CallTable::default());
        let lent = std::sync::Arc::new(LentSpans::default());
        lent.keep_until_ended(1, vec![std::sync::Arc::new(region.span(1).unwrap())]);
        assert_eq!(region.free_pages(), all - 1);

        let mut waiting = calls.wait().unwrap();
        let reader = OwnerFrames {
            frames: FrameReceiver::new(client_socket),
            calls: std::sync::Arc::clone(&calls),
            lent: std::sync::Arc::clone(&lent),
            #[cfg(not(feature = "shuttle"))]
            call_timeout: OwnerConnection::CALL_TIMEOUT,
            #[cfg(test)]
            traffic: std::sync::Arc::new(Traffic::default()),
        };

        let unwound = catch_unwind(AssertUnwindSafe(move || {
            let mut reader = reader;
            let _shutdown = OwnerFramesShutdown(&mut reader);
            panic!("reader failure");
        }));
        assert!(unwound.is_err());

        assert!(calls.owner_gone());
        assert_eq!(
            region.free_pages(),
            all - 1,
            "client-side unwind must keep lent spans pinned while the owner may still touch them"
        );
        drop(lent);
        assert_eq!(
            region.free_pages(),
            all - 1,
            "dropping LentSpans leaves unended spans to the owner rather than freeing them"
        );

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match Pin::new(&mut waiting).poll(&mut cx) {
            Poll::Ready(Err(Error::Io(err))) => {
                assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
            }
            other => panic!("expected BrokenPipe error after unwind, got {other:?}"),
        }

        let mut probe = [0_u8; 1];
        #[cfg(not(feature = "shuttle"))]
        let eof = owner_end.read(&mut probe).unwrap();
        #[cfg(feature = "shuttle")]
        let eof = (&owner_end).read(&mut probe).unwrap();
        assert_eq!(eof, 0, "reader socket shut down on unwind");
    });
}

#[test]
fn waiting_call_spins_only_on_first_pending_poll() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let table = std::sync::Arc::new(CallTable::default());
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // Verify exact spin-invocation count across multiple Pending polls via `poll_once`.
        let mut tracked = table.wait().unwrap();
        let tracked_num = tracked.number;
        let spins = Cell::new(0_usize);
        for _ in 0..4 {
            let poll = Pin::new(&mut tracked).poll_once(&mut cx, |_| {
                spins.set(spins.get() + 1);
            });
            assert!(poll.is_pending());
        }
        assert_eq!(spins.get(), 1, "must spin only on the first Pending poll");
        table
            .answer(OwnerFrame::Committed { call: tracked_num })
            .unwrap();
        let ready = Pin::new(&mut tracked).poll_once(&mut cx, |_| {
            spins.set(spins.get() + 1);
        });
        assert_eq!(
            ready.map(|reply| reply.unwrap().frame),
            Poll::Ready(OwnerFrame::Committed { call: tracked_num })
        );
        assert_eq!(spins.get(), 1);

        // `disable_spin()` suppresses spinning completely on cold-miss / remote-fetch calls.
        let mut no_spin = table.wait().unwrap();
        no_spin.disable_spin();
        let cold_spins = Cell::new(0_usize);
        for _ in 0..3 {
            let poll = Pin::new(&mut no_spin).poll_once(&mut cx, |_| {
                cold_spins.set(cold_spins.get() + 1);
            });
            assert!(poll.is_pending());
        }
        assert_eq!(cold_spins.get(), 0, "disable_spin must skip spinning");
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn owner_frames_keeps_unanswered_calls_alive_past_io_timeout() {
    use std::time::Duration;

    let (mut owner_end, client_end) = UnixStream::pair().unwrap();
    let client_socket = FrameSocket::new(client_end)
        .unwrap()
        .with_io_timeout(Duration::from_millis(50))
        .unwrap();
    client_socket
        .set_read_timeout(Some(Duration::from_millis(15)))
        .unwrap();

    let calls = std::sync::Arc::new(CallTable::default());
    let lent = std::sync::Arc::new(LentSpans::default());
    let mut waiting = calls.wait().unwrap();
    let call_number = waiting.number;
    let reader = OwnerFrames {
        frames: FrameReceiver::new(client_socket),
        calls: std::sync::Arc::clone(&calls),
        lent,
        call_timeout: OwnerConnection::CALL_TIMEOUT,
        traffic: std::sync::Arc::new(Traffic::default()),
    };
    let reader_thread = thread::spawn(move || reader.run());

    std::thread::sleep(Duration::from_millis(120));
    assert!(
        !calls.owner_gone(),
        "slow unanswered owner calls must not be killed by an inactivity deadline"
    );
    owner_end
        .write_all(&OwnerFrame::Committed { call: call_number }.encode())
        .unwrap();
    drop(owner_end);
    reader_thread.join().unwrap();

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert_eq!(
        Pin::new(&mut waiting).poll(&mut cx).map(Result::unwrap),
        Poll::Ready(OwnerFrame::Committed { call: call_number })
    );
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn owner_frames_times_out_incomplete_frame_and_preserves_lent_spans() {
    use std::time::Duration;

    let (mut owner_end, client_end) = UnixStream::pair().unwrap();
    let client_socket = FrameSocket::new(client_end)
        .unwrap()
        .with_io_timeout(Duration::from_millis(50))
        .unwrap();
    client_socket
        .set_read_timeout(Some(Duration::from_millis(15)))
        .unwrap();

    let region = ClientRegion::make().unwrap();
    let all = region.free_pages();
    let calls = std::sync::Arc::new(CallTable::default());
    let lent = std::sync::Arc::new(LentSpans::default());
    lent.keep_until_ended(1, vec![std::sync::Arc::new(region.span(1).unwrap())]);
    assert_eq!(region.free_pages(), all - 1);

    let mut waiting = calls.wait().unwrap();
    // Send half of an 8-byte frame length header and stall mid-frame.
    owner_end.write_all(&100u64.to_le_bytes()[..4]).unwrap();
    let reader = OwnerFrames {
        frames: FrameReceiver::new(client_socket),
        calls: std::sync::Arc::clone(&calls),
        lent: std::sync::Arc::clone(&lent),
        call_timeout: OwnerConnection::CALL_TIMEOUT,
        traffic: std::sync::Arc::new(Traffic::default()),
    };
    let reader_thread = thread::spawn(move || reader.run());
    reader_thread.join().unwrap();

    assert!(calls.owner_gone());
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match Pin::new(&mut waiting).poll(&mut cx) {
        Poll::Ready(Err(Error::Io(err))) => assert_eq!(err.kind(), io::ErrorKind::BrokenPipe),
        other => panic!("expected BrokenPipe after mid-frame stall timeout, got {other:?}"),
    }

    let mut probe = [0_u8; 1];
    assert_eq!(
        owner_end.read(&mut probe).unwrap(),
        0,
        "timed-out reader shuts down the socket"
    );

    // Unacknowledged spans must stay left to the owner when LentSpans drops.
    drop(lent);
    assert_eq!(
        region.free_pages(),
        all - 1,
        "mid-frame timeout must preserve LentSpans::leave_to_owner safety"
    );
}

/// The owner still lands a fetch from a span it was lent, whichever side closed the connection:
/// on Linux a freed span this large is punched, and would land as zeros.
#[cfg(not(feature = "shuttle"))]
#[test]
fn a_lent_span_keeps_its_bytes_for_the_owner_past_the_connection() {
    for owner_closes_first in [true, false] {
        let (owner_end, client_end) = UnixStream::pair().unwrap();
        let socket = FrameSocket::new(client_end).unwrap();
        // As once admitted: macOS can lose the wakeup of a shutdown.
        socket.set_read_timeout(Some(FrameSocket::RECHECK)).unwrap();
        let frames = FrameReceiver::new(socket.try_clone().unwrap());
        let region = ClientRegion::make().unwrap();
        let descriptor = region.descriptor().try_clone_to_owned().unwrap();
        let owner_region = OwnerRegion::accept(descriptor).unwrap();
        let connection = OwnerConnection::start(
            socket,
            frames,
            Some(region),
            #[cfg(feature = "object-store")]
            ClientRetirements::new(16),
            1,
        )
        .unwrap();

        // Keep the loan above the hot prefix so an early release still punches it on Linux.
        let _hot = connection.span(ClientRegion::HOT_BYTES).unwrap();
        let staged_bytes = vec![7; 4 << 20];
        let mut staged = connection.span(staged_bytes.len() as u64).unwrap();
        staged.copy_in(0, &staged_bytes);
        let staged_name = staged.name();
        connection.keep_until_ended(1, vec![std::sync::Arc::new(staged)]);
        if owner_closes_first {
            owner_end.shutdown(std::net::Shutdown::Both).unwrap();
            while !connection.owner_gone() {
                thread::yield_now();
            }
            assert!(connection.span(1).is_none(), "no span is lent to no owner");
        }
        drop(connection);

        let landed = owner_region.copy_staged(staged_name).unwrap();
        assert!(
            landed == staged_bytes,
            "owner closes first: {owner_closes_first}"
        );
    }
}

#[test]
fn relay_can_drop_the_last_owner_connection() {
    use std::task::Wake;

    struct DropConnectionOnWake {
        connection: Mutex<Option<std::sync::Arc<OwnerConnection>>>,
        done: crate::io::sync::mpsc::Sender<(thread::ThreadId, bool)>,
    }

    impl Wake for DropConnectionOnWake {
        fn wake(self: std::sync::Arc<Self>) {
            let connection = self
                .connection
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            drop(connection);
            let _ = self
                .done
                .send((thread::current().id(), std::thread::panicking()));
        }
    }

    crate::io::test_schedule::TestSchedule::once(|| {
        #[cfg(not(feature = "shuttle"))]
        let (owner_end, client_socket) = {
            let (owner_end, client_end) = UnixStream::pair().unwrap();
            (owner_end, FrameSocket::new(client_end).unwrap())
        };
        #[cfg(feature = "shuttle")]
        let (owner_end, client_socket) = FrameSocket::pair().unwrap();

        client_socket
            .set_read_timeout(Some(FrameSocket::RECHECK))
            .unwrap();
        let frames = FrameReceiver::new(client_socket.try_clone().unwrap());
        let connection = std::sync::Arc::new(
            OwnerConnection::start(
                client_socket,
                frames,
                None,
                #[cfg(feature = "object-store")]
                ClientRetirements::new(16),
                1,
            )
            .unwrap(),
        );
        let reader_id = connection
            .reader
            .as_ref()
            .expect("reader thread spawned")
            .thread()
            .id();
        let weak_connection = std::sync::Arc::downgrade(&connection);

        let (done_tx, done_rx) = crate::io::sync::mpsc::channel();
        let waker = Waker::from(std::sync::Arc::new(DropConnectionOnWake {
            connection: Mutex::new(Some(std::sync::Arc::clone(&connection))),
            done: done_tx,
        }));
        let mut waiting = connection.calls.wait().unwrap();
        waiting.disable_spin();
        assert!(
            Pin::new(&mut waiting)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );

        // Leave the waiting call's registered waker as the sole remaining `Arc<OwnerConnection>`.
        drop((waker, connection));
        assert_eq!(weak_connection.strong_count(), 1);

        // Closing the owner peer wakes the waiting call through the relay.
        #[cfg(not(feature = "shuttle"))]
        drop(owner_end);
        #[cfg(feature = "shuttle")]
        {
            owner_end.shut_down();
            drop(owner_end);
        }

        #[cfg(not(feature = "shuttle"))]
        let (woke_on, panicking) = done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("OwnerConnection::drop on the relay must not self-join or panic");
        #[cfg(feature = "shuttle")]
        let (woke_on, panicking) = done_rx
            .recv()
            .expect("OwnerConnection::drop on the relay must not self-join or panic");

        assert_ne!(woke_on, reader_id);
        assert!(!panicking);
        assert!(weak_connection.upgrade().is_none());

        match Pin::new(&mut waiting).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Err(Error::Io(err))) => assert_eq!(err.kind(), io::ErrorKind::BrokenPipe),
            other => panic!("expected BrokenPipe error after disconnect, got {other:?}"),
        }
    });
}

#[test]
fn dropping_waiting_call_after_table_pop_cancels_waker_before_complete() {
    use std::sync::Arc as StdArc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering as StdOrdering;
    use std::task::Wake;

    struct TrackingWake {
        wakes: StdArc<AtomicUsize>,
        drops: StdArc<AtomicUsize>,
    }

    impl Wake for TrackingWake {
        fn wake(self: StdArc<Self>) {
            self.wakes.fetch_add(1, StdOrdering::AcqRel);
        }
    }

    impl Drop for TrackingWake {
        fn drop(&mut self) {
            self.drops.fetch_add(1, StdOrdering::AcqRel);
        }
    }

    crate::io::test_schedule::TestSchedule::once(|| {
        let table = std::sync::Arc::new(CallTable::default());
        let mut waiting = table.wait().unwrap();
        waiting.disable_spin();
        let number = waiting.number;

        let wakes = StdArc::new(AtomicUsize::new(0));
        let drops = StdArc::new(AtomicUsize::new(0));
        let waker = Waker::from(StdArc::new(TrackingWake {
            wakes: StdArc::clone(&wakes),
            drops: StdArc::clone(&drops),
        }));
        assert!(
            Pin::new(&mut waiting)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);

        // Simulate `t4-client-reader` popping the entry in `CallTable::answer` right before
        // the caller cancels/drops `WaitingCall` (`CR-D-43`).
        let popped = table
            .calls()
            .waiting
            .remove(number)
            .expect("call registered");
        assert_eq!(drops.load(StdOrdering::Acquire), 0);

        drop(waiting);
        assert_eq!(
            drops.load(StdOrdering::Acquire),
            1,
            "WaitingCall::drop must cancel and drop its registered waker immediately"
        );

        popped.completion.complete(Ok(Reply {
            frame: OwnerFrame::Committed { call: number },
            events: Vec::new(),
        }));
        assert_eq!(
            wakes.load(StdOrdering::Acquire),
            0,
            "completing a cancelled call must never invoke the cancelled waker"
        );
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn dropping_final_owner_connection_under_waker_lock_does_not_deadlock() {
    use std::sync::mpsc as std_mpsc;
    use std::task::Wake;
    use std::time::Duration;

    struct LockingWake {
        lock: std::sync::Arc<std::sync::Mutex<()>>,
        entered: std_mpsc::Sender<()>,
    }

    impl Wake for LockingWake {
        fn wake(self: std::sync::Arc<Self>) {
            let _ = self.entered.send(());
            let _guard = self.lock.lock().unwrap();
        }
    }

    let (mut owner_end, client_end) = UnixStream::pair().unwrap();
    let socket = FrameSocket::new(client_end).unwrap();
    socket.set_read_timeout(Some(FrameSocket::RECHECK)).unwrap();
    let frames = FrameReceiver::new(socket.try_clone().unwrap());
    let connection = std::sync::Arc::new(
        OwnerConnection::start(
            socket,
            frames,
            None,
            #[cfg(feature = "object-store")]
            ClientRetirements::new(16),
            1,
        )
        .unwrap(),
    );
    let mut waiting = connection
        .send_read_call(1, true, |call| ClientFrame::Finish { call, read: 1 })
        .unwrap();
    waiting.disable_spin();
    let call_number = waiting.number;

    let lock = std::sync::Arc::new(std::sync::Mutex::new(()));
    let (entered_tx, entered_rx) = std_mpsc::channel();
    let waker = Waker::from(std::sync::Arc::new(LockingWake {
        lock: std::sync::Arc::clone(&lock),
        entered: entered_tx,
    }));
    assert!(
        Pin::new(&mut waiting)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);

    let (drop_now_tx, drop_now_rx) = std_mpsc::channel();
    let (drop_done_tx, drop_done_rx) = std_mpsc::channel();
    let dropper_lock = std::sync::Arc::clone(&lock);
    let dropper = std::thread::spawn(move || {
        let _guard = dropper_lock.lock().unwrap();
        drop_now_rx.recv().unwrap();
        drop(connection);
        drop_done_tx.send(()).unwrap();
    });

    owner_end
        .write_all(&OwnerFrame::Committed { call: call_number }.encode())
        .unwrap();
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("relay did not enter the waker");
    drop_now_tx.send(()).unwrap();

    drop_done_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("final OwnerConnection::drop deadlocked against reader waker lock (MC-7)");
    dropper.join().unwrap();
    drop(owner_end);
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn owner_frames_fails_unanswered_calls_after_call_timeout_unless_socket_makes_progress() {
    use std::time::Duration;
    use std::time::Instant;

    // 1. Active owner streaming `DiskRead` frames resets the silence deadline.
    let (mut active_owner, client_end) = UnixStream::pair().unwrap();
    let client_socket = FrameSocket::new(client_end).unwrap();
    client_socket
        .set_read_timeout(Some(Duration::from_millis(15)))
        .unwrap();
    let calls = std::sync::Arc::new(CallTable::default());
    let mut waiting = calls.wait().unwrap();
    let call_num = waiting.number;
    let call_timeout = Duration::from_millis(350);
    let reader = OwnerFrames {
        frames: FrameReceiver::new(client_socket),
        calls: std::sync::Arc::clone(&calls),
        lent: std::sync::Arc::new(LentSpans::default()),
        call_timeout,
        traffic: std::sync::Arc::new(Traffic::default()),
    };
    let reader_thread = thread::spawn(move || reader.run());
    let started = Instant::now();
    while started.elapsed() < call_timeout + Duration::from_millis(100) {
        std::thread::sleep(Duration::from_millis(20));
        active_owner
            .write_all(
                &OwnerFrame::DiskRead {
                    read: 1,
                    drive: 0,
                    bytes: 4096,
                    phase: IoPhase::Started,
                }
                .encode(),
            )
            .unwrap();
    }
    assert!(
        !calls.owner_gone(),
        "owner socket byte progress must keep unanswered calls alive"
    );
    active_owner
        .write_all(&OwnerFrame::Committed { call: call_num }.encode())
        .unwrap();
    drop(active_owner);
    reader_thread.join().unwrap();
    assert_eq!(
        Pin::new(&mut waiting)
            .poll(&mut Context::from_waker(Waker::noop()))
            .map(Result::unwrap),
        Poll::Ready(OwnerFrame::Committed { call: call_num })
    );

    // 2. Complete owner silence past `call_timeout` fails unanswered calls and shuts the socket.
    let (_stalled_owner, stalled_client) = UnixStream::pair().unwrap();
    let stalled_socket = FrameSocket::new(stalled_client).unwrap();
    stalled_socket
        .set_read_timeout(Some(Duration::from_millis(15)))
        .unwrap();
    let stalled_calls = std::sync::Arc::new(CallTable::default());
    let mut stalled_waiting = stalled_calls.wait().unwrap();
    let stalled_reader = OwnerFrames {
        frames: FrameReceiver::new(stalled_socket),
        calls: std::sync::Arc::clone(&stalled_calls),
        lent: std::sync::Arc::new(LentSpans::default()),
        call_timeout: Duration::from_millis(60),
        traffic: std::sync::Arc::new(Traffic::default()),
    };
    let stalled_thread = thread::spawn(move || stalled_reader.run());
    stalled_thread.join().unwrap();
    assert!(stalled_calls.owner_gone());
    match Pin::new(&mut stalled_waiting).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(Err(Error::Io(err))) => assert_eq!(err.kind(), io::ErrorKind::BrokenPipe),
        other => panic!("expected BrokenPipe after owner call silence timeout, got {other:?}"),
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn an_unanswered_finish_probe_closes_a_silent_connection() {
    let (peer, client) = UnixStream::pair().unwrap();
    let peer = FrameSocket::new(peer).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut peer_frames = FrameReceiver::new(peer);
    let socket = FrameSocket::new(client).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_millis(15)))
        .unwrap();
    let frames = FrameReceiver::new(socket.try_clone().unwrap());
    let connection = OwnerConnection::start_with_call_timeout(
        socket,
        frames,
        None,
        #[cfg(feature = "object-store")]
        ClientRetirements::new(16),
        1,
        Duration::from_millis(60),
    )
    .unwrap();
    let finish = connection
        .send_read_call(1, false, |call| ClientFrame::Finish { call, read: 1 })
        .unwrap();
    let mut next = || {
        ClientFrame::decode(
            peer_frames
                .receive(FrameSocket::MOST_BYTES)
                .unwrap()
                .unwrap(),
        )
        .unwrap()
    };
    assert!(matches!(next(), ClientFrame::Finish { .. }));
    assert!(matches!(next(), ClientFrame::KnownSize { .. }));
    assert!(pollster::block_on(finish).is_err());
    assert!(connection.owner_gone());
}

#[cfg(any(feature = "shuttle", feature = "object-store"))]
#[test]
fn dropping_connection_inside_poll_allows_reader_to_wake_failed_call() {
    use crate::cache::test_waker::HostileExecutor;

    crate::io::test_schedule::TestSchedule::once(|| {
        #[cfg(feature = "shuttle")]
        let (owner, socket) = FrameSocket::pair().unwrap();
        #[cfg(not(feature = "shuttle"))]
        let (owner, socket) = {
            let (owner, client) = UnixStream::pair().unwrap();
            (
                FrameSocket::new(owner).unwrap(),
                FrameSocket::new(client).unwrap(),
            )
        };
        let frames = FrameReceiver::new(socket.try_clone().unwrap());
        let connection = OwnerConnection::start(
            socket,
            frames,
            None,
            #[cfg(feature = "object-store")]
            ClientRetirements::new(16),
            1,
        )
        .unwrap();
        let mut waiting = connection.calls.wait().unwrap();
        waiting.disable_spin();

        HostileExecutor::new().drive(async move {
            std::future::poll_fn(|cx| {
                assert!(Pin::new(&mut waiting).poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            // The relay needs this task lock to wake `waiting` in `fail_all`.
            owner.shut_down();
            drop(connection);
            assert_eq!(std::sync::Arc::strong_count(&waiting.table), 1);
            assert!(waiting.answer.is_ready());
            assert!(waiting.await.is_err());
        });
    });
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn immediate_disconnects_do_not_wait_for_socket_recheck() {
    check_socket_descriptors(|| {
        let mut worst = Duration::ZERO;
        for congested in [false, true] {
            for number in 0..250 {
                let (_owner, client) = UnixStream::pair().unwrap();
                let socket = FrameSocket::new(client).unwrap();
                let frames = FrameReceiver::new(socket.try_clone().unwrap());
                let connection = OwnerConnection::start(
                    socket,
                    frames,
                    None,
                    #[cfg(feature = "object-store")]
                    ClientRetirements::new(16),
                    number,
                )
                .unwrap();
                let micros = if congested {
                    connection.outgoing.send(vec![vec![1; 512 << 10]]);
                    number * 400 / 249
                } else {
                    40 + number * 300 / 249
                };
                let start = std::time::Instant::now();
                while start.elapsed() < Duration::from_micros(micros) {
                    std::hint::spin_loop();
                }
                let start = std::time::Instant::now();
                drop(connection);
                worst = worst.max(start.elapsed());
            }
        }
        assert!(
            worst < FrameSocket::RECHECK / 2,
            "slowest disconnect took {worst:?}"
        );
    });
}

// Other tests open descriptors in parallel. Run each count in its own process.
#[cfg(not(feature = "shuttle"))]
fn check_socket_descriptors(test: impl FnOnce()) {
    const CHILD: &str = "T4_SOCKET_DESCRIPTOR_TEST";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--nocapture",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let count = || std::fs::read_dir("/dev/fd").unwrap().count();
    let before = count();
    test();
    let start = std::time::Instant::now();
    while count() != before {
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "descriptor count changed from {before} to {}",
            count()
        );
        thread::yield_now();
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
fn blocked_policy_allows_sibling_replies_span_release_and_teardown() {
    use std::sync::mpsc;
    struct BlockedPolicy {
        entered: mpsc::Sender<std::thread::ThreadId>,
        lock: std::sync::Arc<std::sync::Mutex<()>>,
    }

    impl ReadPolicy for BlockedPolicy {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            FetchRuns::default().plan(read)
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            assert_eq!(event.phase(), IoPhase::Started);
            self.entered.send(thread::current().id()).unwrap();
            let _guard = self.lock.lock().unwrap();
        }
    }

    let (mut owner, client) = UnixStream::pair().unwrap();
    let socket = FrameSocket::new(client).unwrap();
    let frames = FrameReceiver::new(socket.try_clone().unwrap());
    let region = ClientRegion::make().unwrap();
    let all = region.free_pages();
    let connection = OwnerConnection::start(
        socket,
        frames,
        Some(region.clone()),
        #[cfg(feature = "object-store")]
        ClientRetirements::new(16),
        1,
    )
    .unwrap();
    let (read, _) = connection.calls.start_read().unwrap().unwrap();
    let mut first = connection
        .send_read_call(read, false, |call| ClientFrame::Finish { call, read })
        .unwrap();
    first.disable_spin();
    let (entered, callback) = mpsc::channel();
    let lock = std::sync::Arc::new(std::sync::Mutex::new(()));
    let policy = BlockedPolicy {
        entered,
        lock: lock.clone(),
    };
    let (locked, ready) = mpsc::channel();
    let (close, closing) = mpsc::channel::<OwnerConnection>();
    let (done, closed) = mpsc::channel();
    let dropper = thread::spawn(move || {
        let _guard = lock.lock().unwrap();
        locked.send(()).unwrap();
        drop(closing.recv().unwrap());
        done.send(()).unwrap();
    });
    ready.recv().unwrap();
    let (park, parked) = mpsc::channel();
    let caller = thread::spawn(move || {
        let mut reply = std::pin::pin!(first.for_read(read, &policy));
        pollster::block_on(std::future::poll_fn(|cx| {
            let result = reply.as_mut().poll(cx);
            if result.is_pending() {
                park.send(()).unwrap();
            }
            result
        }))
    });
    let timeout = Duration::from_secs(3);
    parked.recv_timeout(timeout).unwrap();
    owner
        .write_all(
            &OwnerFrame::DiskRead {
                read,
                drive: 0,
                bytes: 4096,
                phase: IoPhase::Started,
            }
            .encode(),
        )
        .unwrap();
    assert_eq!(
        callback.recv_timeout(timeout).unwrap(),
        caller.thread().id()
    );

    let (sibling, _) = connection.calls.start_read().unwrap().unwrap();
    let reply = connection
        .send_read_call(sibling, true, |call| ClientFrame::Finish {
            call,
            read: sibling,
        })
        .unwrap();
    owner
        .write_all(
            &OwnerFrame::Served {
                call: reply.number,
                bytes: None,
            }
            .encode(),
        )
        .unwrap();
    let deadline = std::time::Instant::now() + timeout;
    while !reply.answer.is_ready() {
        assert!(
            std::time::Instant::now() < deadline,
            "reader stalled on Served"
        );
        thread::yield_now();
    }
    pollster::block_on(reply.for_read(sibling, &FetchRuns::default())).unwrap();
    connection.keep_until_ended(
        sibling,
        vec![std::sync::Arc::new(connection.span(1).unwrap())],
    );
    connection.tell(ClientFrame::EndRead { read: sibling });
    connection.release_read(sibling);
    owner
        .write_all(&OwnerFrame::Ended { read: sibling }.encode())
        .unwrap();
    while region.free_pages() != all {
        assert!(
            std::time::Instant::now() < deadline,
            "reader stalled on Ended"
        );
        thread::yield_now();
    }
    close.send(connection).unwrap();
    closed.recv_timeout(timeout).unwrap();
    dropper.join().unwrap();
    assert!(caller.join().unwrap().is_err());
}

#[test]
fn event_between_first_drain_and_reply_is_delivered_before_ready() {
    struct Inject {
        table: std::sync::Arc<CallTable>,
        call: u64,
        seen: Mutex<Vec<u64>>,
    }
    impl ReadPolicy for Inject {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            FetchRuns::default().plan(read)
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            let first = {
                let mut seen = self.seen.lock().unwrap();
                seen.push(event.io().bytes());
                seen.len() == 1
            };
            if first {
                let late = IoEvent::new(Io::DiskRead { drive: 0, bytes: 2 }, IoPhase::Started);
                self.table.disk_read(2, late).unwrap();
                self.table
                    .answer(OwnerFrame::Served {
                        call: self.call,
                        bytes: None,
                    })
                    .unwrap();
            }
        }
    }

    crate::io::test_schedule::TestSchedule::once(|| {
        let table = std::sync::Arc::new(CallTable::default());
        let mut waiting = table.wait_for_read(2, true).unwrap();
        waiting.disable_spin();
        table.calls().reads.insert(2, ReadEvents::default());
        let early = IoEvent::new(Io::DiskRead { drive: 0, bytes: 1 }, IoPhase::Started);
        table.disk_read(2, early).unwrap();
        let policy = Inject {
            table: std::sync::Arc::clone(&table),
            call: waiting.number,
            seen: Mutex::default(),
        };
        let mut future = std::pin::pin!(waiting.for_read(2, &policy));
        let mut cx = Context::from_waker(Waker::noop());
        let mut polls = 0;
        loop {
            polls += 1;
            assert!(polls < 4, "the reply never became ready");
            if let Poll::Ready(reply) = future.as_mut().poll(&mut cx) {
                assert!(matches!(reply, Ok(OwnerFrame::Served { .. })));
                break;
            }
        }
        assert_eq!(*policy.seen.lock().unwrap(), [1, 2]);
    });
}

#[cfg(all(feature = "shuttle", feature = "object-store"))]
#[test]
fn concurrent_disk_events_and_reply_deliver_every_event_before_ready() {
    struct Record(Mutex<Vec<u64>>);
    impl ReadPolicy for Record {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            FetchRuns::default().plan(read)
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            self.0.lock().unwrap().push(event.io().bytes());
        }
    }

    crate::io::test_schedule::TestSchedule::iterations(256, || {
        let (peer, socket) = FrameSocket::pair().unwrap();
        let frames = FrameReceiver::new(socket.try_clone().unwrap());
        let connection =
            OwnerConnection::start(socket, frames, None, ClientRetirements::new(16), 1).unwrap();
        let (read, _) = connection.calls.start_read().unwrap().unwrap();
        let mut waiting = connection
            .send_read_call(read, false, |call| ClientFrame::Finish { call, read })
            .unwrap();
        waiting.disable_spin();
        let call = waiting.number;
        let owner = thread::spawn(move || {
            for bytes in [1, 2] {
                let event = OwnerFrame::DiskRead {
                    read,
                    drive: 0,
                    bytes,
                    phase: IoPhase::Started,
                };
                peer.send(&event.encode()).unwrap();
            }
            peer.send(&OwnerFrame::Served { call, bytes: None }.encode())
                .unwrap();
            peer
        });
        let record = Record(Mutex::default());
        let reply = shuttle::future::block_on(waiting.for_read(read, &record));
        assert!(matches!(reply, Ok(OwnerFrame::Served { .. })));
        assert_eq!(*record.0.lock().unwrap(), [1, 2]);
        connection.release_read(read);
        drop(owner.join().unwrap());
    });
}

#[cfg(all(feature = "shuttle", feature = "object-store"))]
#[test]
fn receipt_binding_rejects_stale_connections_disconnects_and_confirms_every_start_read_reply() {
    use super::super::read_number::ReadNumber;
    use crate::cache::storage::PathRetirement;

    crate::io::test_schedule::TestSchedule::once(|| {
        let make_conn = |outbox: Arc<Mutex<ClientRetirements>>, number: u64| {
            let (peer, socket) = FrameSocket::pair().unwrap();
            let frames = FrameReceiver::new(socket.try_clone().unwrap());
            let requests = FrameReceiver::new(peer.try_clone().unwrap());
            let conn = OwnerConnection::start(socket, frames, None, outbox, number).unwrap();
            (peer, requests, conn)
        };
        let next_frame = |requests: &mut FrameReceiver| {
            ClientFrame::decode(requests.receive(FrameSocket::MOST_BYTES).unwrap().unwrap())
                .unwrap()
        };

        // 1. Stale connection guard (M04, M23) and disconnect non-confirmation (M06).
        let outbox = ClientRetirements::new(16);
        let (peer1, req1, conn1) = make_conn(outbox.clone(), 1);
        let (peer2, mut req2, conn2) = make_conn(outbox.clone(), 2);
        outbox
            .lock()
            .unwrap()
            .record_path(b"stale-check", PathRetirement::All)
            .unwrap();
        let receipt2 = conn2
            .flush_retirements(&mut outbox.lock().unwrap())
            .unwrap();
        assert_eq!(receipt2.connection, 2);
        assert!(matches!(
            next_frame(&mut req2),
            ClientFrame::ForgetPath { .. }
        ));
        // An older connection must neither reset `flushed` nor confirm `conn2`'s generation.
        assert_eq!(conn1.flush_retirements(&mut outbox.lock().unwrap()), None);
        outbox.lock().unwrap().confirm(RetirementReceipt {
            connection: 1,
            generation: receipt2.generation,
        });
        assert!(!outbox.lock().unwrap().is_empty());

        // Disconnecting `conn2` while a call with an attached receipt is waiting must not confirm.
        outbox
            .lock()
            .unwrap()
            .record_path(b"disconnect-check", PathRetirement::All)
            .unwrap();
        let mut pending_probe = Box::pin(conn2.known_size(b"probe"));
        assert!(
            pending_probe
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(matches!(
            next_frame(&mut req2),
            ClientFrame::ForgetPath { .. }
        ));
        assert!(matches!(
            next_frame(&mut req2),
            ClientFrame::KnownSize { .. }
        ));
        peer2.shut_down();
        while !conn2.owner_gone() {
            thread::yield_now();
        }
        assert_eq!(outbox.lock().unwrap().paths.len(), 2);
        drop(pending_probe);
        drop((peer1, req1, conn1, conn2));

        // 2. Wire order (`ForgetPath` before `StartRead`, M22) and `Started` / `Failed` replies (M26, M27).
        for kind in [0u8, 1] {
            let outbox = ClientRetirements::new(16);
            let (peer, mut requests, conn) = make_conn(outbox.clone(), 1);
            outbox
                .lock()
                .unwrap()
                .record_path(b"before-start", PathRetirement::All)
                .unwrap();
            let conn = std::sync::Arc::new(conn);
            let (number, [started, _finish]) = ReadNumber::send_start_read(
                std::sync::Arc::clone(&conn),
                None,
                |call, read, output| {
                    ClientFrame::encode_start(
                        call,
                        read,
                        (b"obj", "v1"),
                        64,
                        &(0..64),
                        None,
                        output,
                    )
                },
            )
            .unwrap()
            .unwrap();
            assert!(
                matches!(next_frame(&mut requests), ClientFrame::ForgetPath { .. }),
                "retirement frame must precede StartRead on the wire"
            );
            let ClientFrame::StartRead { call, .. } = next_frame(&mut requests) else {
                panic!("expected StartRead after ForgetPath");
            };
            assert!(matches!(
                next_frame(&mut requests),
                ClientFrame::Finish { .. }
            ));
            let reply = if kind == 0 {
                use crate::cache::FileVersionId;
                use crate::cache::cache_stores::shared::protocol::NextStep;
                use crate::cache::storage::FileVersion;
                OwnerFrame::Started {
                    call,
                    version: FileVersion::named(FileVersionId::new(1), 64).unwrap(),
                    next: NextStep::Fetch(Vec::new()),
                }
            } else {
                OwnerFrame::Failed { call }
            };
            peer.send(&reply.encode()).unwrap();
            let _ = shuttle::future::block_on(started).unwrap();
            assert!(
                outbox.lock().unwrap().is_empty(),
                "StartRead reply variant {kind} must confirm attached retirement receipt"
            );
            assert!(number.clone_output().is_none());
            let read = number.number();
            drop(number);
            assert_eq!(next_frame(&mut requests), ClientFrame::EndRead { read });
            assert_eq!(conn.open_read_count(), 0);
            drop((conn, peer));
        }
    });
}

#[test]
fn call_slots_distinguish_live_and_canceled_generations() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let table = std::sync::Arc::new(CallTable::default());
        let first = table.wait_for_read(1, false).unwrap();
        for _ in 1..256 {
            drop(table.wait().unwrap());
        }
        let second = table.wait().unwrap();
        assert_eq!(second.number, first.number + 256);
        let old = first.number;
        drop(first);
        for _ in 1..256 {
            drop(table.wait().unwrap());
        }
        let third = table.wait().unwrap();
        table.answer(OwnerFrame::Committed { call: old }).unwrap();
        assert!(!third.answer.is_ready());
        assert!(!second.answer.is_ready());
        table
            .answer(OwnerFrame::Committed {
                call: second.number,
            })
            .unwrap();
        assert!(second.answer.is_ready());
        assert!(!third.answer.is_ready());
        table.fail_all();
        assert!(third.answer.is_ready());
        assert!(table.calls().waiting.values().next().is_none());
    });
}
