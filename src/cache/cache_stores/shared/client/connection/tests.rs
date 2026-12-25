use std::cell::Cell;
use std::io::{Read, Write};
#[cfg(not(feature = "shuttle"))]
use std::os::unix::net::UnixStream;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::task::Waker;

use super::*;
#[cfg(not(feature = "shuttle"))]
use crate::cache::cache_stores::shared::protocol::OwnerRegion;
use crate::cache::policy::{FetchRuns, IoPhase, LocatedRead, ReadPlan};

impl Default for CallTable {
    fn default() -> Self {
        Self {
            relay: std::sync::Arc::new(WakerRelay::new("t4-ipc-waker")),
            #[cfg(not(feature = "shuttle"))]
            outgoing: Default::default(),
            owner_gone: AtomicBool::new(false),
            calls: Mutex::default(),
        }
    }
}

struct PanickingReadPolicy;

impl ReadPolicy for PanickingReadPolicy {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        FetchRuns::default().plan(read)
    }

    fn on_io(&self, _event: &IoEvent<'_>) {
        panic!("read policy on_io panicked");
    }
}

#[test]
fn an_answer_to_a_call_given_up_is_dropped() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let table = std::sync::Arc::new(CallTable::default());
        let given_up = table.wait().unwrap();
        let number = given_up.number;
        drop(given_up);
        assert!(table.calls().waiting.is_empty());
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
fn owner_frames_unwind_fails_waiting_calls_keeps_live_lent_spans_and_shuts_socket() {
    crate::io::test_schedule::TestSchedule::once(|| {
        #[cfg(not(feature = "shuttle"))]
        let (mut owner_end, client_socket) = {
            let (owner_end, client_end) = UnixStream::pair().unwrap();
            (owner_end, FrameSocket::new(client_end).unwrap())
        };
        #[cfg(feature = "shuttle")]
        let (mut owner_end, client_socket) = FrameSocket::pair().unwrap();

        let region = ClientRegion::make().unwrap();
        let all = region.free_pages();
        let calls = std::sync::Arc::new(CallTable::default());
        let lent = std::sync::Arc::new(LentSpans::default());
        lent.keep_until_ended(1, vec![std::sync::Arc::new(region.span(1).unwrap())]);
        assert_eq!(region.free_pages(), all - 1);

        let mut waiting = calls.wait().unwrap();
        owner_end
            .write_all(
                &OwnerFrame::DiskRead {
                    drive: 0,
                    bytes: 4096,
                    phase: IoPhase::Started,
                }
                .encode(),
            )
            .unwrap();

        let reader = OwnerFrames {
            frames: FrameReceiver::new(client_socket),
            calls: std::sync::Arc::clone(&calls),
            lent: std::sync::Arc::clone(&lent),
            reads: Arc::new(PanickingReadPolicy),
            #[cfg(not(feature = "shuttle"))]
            call_timeout: OwnerConnection::CALL_TIMEOUT,
            #[cfg(test)]
            traffic: std::sync::Arc::new(Traffic::default()),
        };

        let unwound = catch_unwind(AssertUnwindSafe(|| reader.run()));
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
            ready.map(Result::unwrap),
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
        reads: Arc::new(FetchRuns::default()),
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
        reads: Arc::new(FetchRuns::default()),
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
        let reads = Arc::new(FetchRuns::default());
        let connection = OwnerConnection::start(socket, frames, Some(region), reads, 1).unwrap();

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
                Arc::new(FetchRuns::default()),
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
    use std::sync::atomic::{AtomicUsize, Ordering as StdOrdering};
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
            .remove(&number)
            .expect("call registered");
        assert_eq!(drops.load(StdOrdering::Acquire), 0);

        drop(waiting);
        assert_eq!(
            drops.load(StdOrdering::Acquire),
            1,
            "WaitingCall::drop must cancel and drop its registered waker immediately"
        );

        popped
            .completion
            .complete(Ok(OwnerFrame::Committed { call: number }));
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
        OwnerConnection::start(socket, frames, None, Arc::new(FetchRuns::default()), 1).unwrap(),
    );
    let mut waiting = connection
        .send_call(|call| ClientFrame::Finish { call, read: 1 })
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
    use std::time::{Duration, Instant};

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
        reads: Arc::new(FetchRuns::default()),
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
        reads: Arc::new(FetchRuns::default()),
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
        Arc::new(FetchRuns::default()),
        1,
        Duration::from_millis(60),
    )
    .unwrap();
    let finish = connection
        .send_deferred_call(|call| ClientFrame::Finish { call, read: 1 })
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
        let connection =
            OwnerConnection::start(socket, frames, None, Arc::new(FetchRuns::default()), 1)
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
                    Arc::new(FetchRuns::default()),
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
fn policy_callback_dropping_last_connection_on_reader_wakes_waiting_call() {
    struct DropConnection(Mutex<Option<Arc<OwnerConnection>>>);
    impl ReadPolicy for DropConnection {
        fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
            FetchRuns::default().plan(read)
        }

        fn on_io(&self, _: &IoEvent<'_>) {
            assert_eq!(thread::current().name(), Some("t4-client-reader"));
            let connection = self.0.lock().unwrap().take().unwrap();
            drop(connection);
        }
    }

    struct WakeThread(std::sync::mpsc::Sender<String>);
    impl std::task::Wake for WakeThread {
        fn wake(self: Arc<Self>) {
            self.0
                .send(thread::current().name().unwrap().to_owned())
                .unwrap();
        }
    }

    check_socket_descriptors(|| {
        for number in 0..40 {
            let (mut owner, client) = UnixStream::pair().unwrap();
            let socket = FrameSocket::new(client).unwrap();
            let frames = FrameReceiver::new(socket.try_clone().unwrap());
            let policy = Arc::new(DropConnection(Mutex::new(None)));
            let connection = Arc::new(
                OwnerConnection::start(socket, frames, None, policy.clone(), number).unwrap(),
            );
            let mut waiting = connection.calls.wait().unwrap();
            waiting.disable_spin();
            let (tx, rx) = std::sync::mpsc::channel();
            let waker = Waker::from(Arc::new(WakeThread(tx)));
            let mut cx = Context::from_waker(&waker);
            assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
            *policy.0.lock().unwrap() = Some(connection);
            owner
                .write_all(
                    &OwnerFrame::DiskRead {
                        drive: 0,
                        bytes: 4096,
                        phase: IoPhase::Started,
                    }
                    .encode(),
                )
                .unwrap();
            assert_eq!(
                rx.recv_timeout(Duration::from_millis(500)).unwrap(),
                "t4-ipc-waker"
            );
            assert!(matches!(
                Pin::new(&mut waiting).poll(&mut cx),
                Poll::Ready(Err(_))
            ));
            assert!(policy.0.lock().unwrap().is_none());
        }
    });
}
