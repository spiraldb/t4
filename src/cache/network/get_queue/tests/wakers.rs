use super::*;
#[cfg(not(any(feature = "shuttle", loom)))]
use crate::cache::network::Network;
#[cfg(not(any(feature = "shuttle", loom)))]
use crate::cache::policy::FetchRuns;

#[test]
fn panicking_waker_is_isolated_in_turn_completion_and_handoff() {
    struct PanicWaker;
    impl std::task::Wake for PanicWaker {
        fn wake(self: Arc<Self>) {
            panic!("injected get_queue waker panic");
        }
    }

    TestSchedule::once(|| {
        // The relay isolates a panicking waker so subsequent waiters still receive turns.
        let capped = queue(2 * MIB, 0);
        let blocker = at_once(&capped, file(9), 0..2 * MIB);
        let mut first = capped.turn(file(1), 0..MIB, ONE, false, None).boxed();
        let mut second = capped.turn(file(2), 0..MIB, ONE, false, None).boxed();

        let panic_waker = Waker::from(Arc::new(PanicWaker));
        let (sibling_waker, woke) = SignalWaker::channel();
        assert!(
            first
                .as_mut()
                .poll(&mut Context::from_waker(&panic_waker))
                .is_pending()
        );
        assert!(
            second
                .as_mut()
                .poll(&mut Context::from_waker(&sibling_waker))
                .is_pending()
        );

        drop(blocker);
        woke.recv_timeout(Duration::from_secs(2))
            .expect("sibling waiter must still be woken after an earlier waker panics");
        let first = sent(polled(&mut first).expect("first turn handed"));
        let second = sent(polled(&mut second).expect("second turn handed"));
        drop((first, second));
        assert_eq!(capped.in_flight(), 0);

        // Handoff::end isolates a panicking joined waker during hand_all and Drop.
        let merged = queue(3 * MIB, 3 * MIB);
        let blocker = at_once(&merged, file(9), 0..3 * MIB);
        let mut p0 = merged.turn(file(1), 0..MIB, ONE, true, None).boxed();
        let mut p1 = merged.turn(file(1), MIB..2 * MIB, ONE, true, None).boxed();
        let mut p2 = merged
            .turn(file(1), 2 * MIB..3 * MIB, ONE, true, None)
            .boxed();
        assert!(polled(&mut p0).is_none());
        assert!(polled(&mut p1).is_none());
        assert!(polled(&mut p2).is_none());
        drop(blocker);

        let (place, mut parts) = sent(polled(&mut p2).unwrap());
        let mut j0 = joined(polled(&mut p0).unwrap()).bytes().boxed();
        let mut j1 = joined(polled(&mut p1).unwrap()).bytes().boxed();

        let (joined_waker, woke) = SignalWaker::channel();
        assert!(
            j0.as_mut()
                .poll(&mut Context::from_waker(&panic_waker))
                .is_pending()
        );
        assert!(
            j1.as_mut()
                .poll(&mut Context::from_waker(&joined_waker))
                .is_pending()
        );

        let mut all = body(3 * MIB);
        parts.take_front(&mut all);
        parts.hand_all();
        woke.recv_timeout(Duration::from_secs(2))
            .expect("second joined part must still be woken after first joined waker panics");
        assert!(polled(&mut j0).unwrap().is_some());
        assert!(polled(&mut j1).unwrap().is_some());
        drop(place);
        assert_eq!(merged.in_flight(), 0);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn reentrant_waker_clone_and_drop_do_not_deadlock_waiting_turn() {
    use crate::cache::test_waker::ReentrantWaker;

    TestSchedule::once(|| {
        // 1. Reentrant `RawWaker::clone` dropping the active `GetPlace` delivers the turn
        //    immediately without deadlocking on the completion lock.
        let capped = queue(MIB, 0);
        let (first, _) = at_once(&capped, file(1), 0..MIB);
        let mut second = capped.turn(file(1), MIB..2 * MIB, ONE, false, None).boxed();

        let (state, waker) = ReentrantWaker::new(Some(Box::new(move || drop(first))), None);
        let outcome = second.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(state.was_cloned());
        let Poll::Ready(turn) = outcome else {
            panic!("queued GET must receive its turn after waker clone releases active permit");
        };
        drop(sent(turn));
        assert_eq!(capped.in_flight(), 0);

        // 2. Replacing a stored waker drops the displaced waker outside the completion lock.
        let (active, _) = at_once(&capped, file(2), 0..MIB);
        let mut waiter = capped.turn(file(2), MIB..2 * MIB, ONE, false, None).boxed();
        let (old_state, old_waker) = ReentrantWaker::new(None, None);
        assert!(
            waiter
                .as_mut()
                .poll(&mut Context::from_waker(&old_waker))
                .is_pending()
        );
        old_state.arm_drop(move || drop(active));
        assert!(
            waiter
                .as_mut()
                .poll(&mut Context::from_waker(noop_waker_ref()))
                .is_pending()
        );
        assert!(old_state.was_dropped());
        let granted = sent(polled(&mut waiter).expect("displaced waker released active permit"));
        drop(granted);
        assert_eq!(capped.in_flight(), 0);
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn reentrant_waker_clone_and_drop_do_not_deadlock_handoff() {
    use crate::cache::test_waker::ReentrantWaker;

    TestSchedule::once(|| {
        // 1. Reentrant `RawWaker::clone` dropping the merged sender completes as `Abandoned`
        //    without deadlocking on `Handoff::state`.
        let merged = queue(2 * MIB, 2 * MIB);
        let blocker = at_once(&merged, file(9), 0..2 * MIB);
        let mut low = merged.turn(file(1), 0..MIB, ONE, true, None).boxed();
        let mut high = merged.turn(file(1), MIB..2 * MIB, ONE, true, None).boxed();
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut high).is_none());
        drop(blocker);

        let joined_get = joined(polled(&mut low).unwrap());
        let sender = sent(polled(&mut high).unwrap());
        let (state, waker) = ReentrantWaker::new(Some(Box::new(move || drop(sender))), None);
        let mut wait = joined_get.wait_bytes(None).boxed();
        let outcome = wait.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(state.was_cloned());
        assert!(matches!(outcome, Poll::Ready(JoinedOutcome::Abandoned)));
        assert_eq!(merged.in_flight(), 0);

        // 2. Replacing a stored waker drops the displaced waker outside `Handoff::state`.
        let blocker = at_once(&merged, file(9), 0..2 * MIB);
        let mut low = merged.turn(file(2), 0..MIB, ONE, true, None).boxed();
        let mut high = merged.turn(file(2), MIB..2 * MIB, ONE, true, None).boxed();
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut high).is_none());
        drop(blocker);

        let joined_get = joined(polled(&mut low).unwrap());
        let sender = sent(polled(&mut high).unwrap());
        let (old_state, old_waker) = ReentrantWaker::new(None, None);
        let mut wait = joined_get.wait_bytes(None).boxed();
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&old_waker))
                .is_pending()
        );
        old_state.arm_drop(move || drop(sender));
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(noop_waker_ref()))
                .is_pending()
        );
        assert!(old_state.was_dropped());
        assert!(matches!(polled(&mut wait), Some(JoinedOutcome::Abandoned)));
        assert_eq!(merged.in_flight(), 0);
    });
}

#[test]
fn blocked_first_waker_does_not_prevent_second_admitted_turn_delivery() {
    struct BlockingWaker {
        entered: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl std::task::Wake for BlockingWaker {
        fn wake(self: Arc<Self>) {
            let _ = self.entered.send(());
            let _ = self.release.lock().unwrap().recv();
        }
    }

    TestSchedule::check(|| {
        let capped = queue(2 * MIB, 0);
        let blocker = at_once(&capped, file(9), 0..2 * MIB);
        let mut first = capped.turn(file(1), 0..MIB, ONE, false, None).boxed();
        let mut second = capped.turn(file(2), 0..MIB, ONE, false, None).boxed();

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let first_waker = Waker::from(Arc::new(BlockingWaker {
            entered: entered_tx,
            release: Mutex::new(release_rx),
        }));
        let (second_waker, woke) = SignalWaker::channel();
        assert!(
            first
                .as_mut()
                .poll(&mut Context::from_waker(&first_waker))
                .is_pending()
        );
        assert!(
            second
                .as_mut()
                .poll(&mut Context::from_waker(&second_waker))
                .is_pending()
        );

        let releaser = thread::spawn(move || {
            drop(blocker);
        });
        entered_rx.recv().unwrap();

        // While the first waker is still blocked, the second admitted turn must already
        // hold its GetTurn.
        let second_turn = sent(
            polled(&mut second)
                .expect("second admitted turn must be populated before first waker returns"),
        );

        release_tx.send(()).unwrap();
        releaser.join().unwrap();
        woke.recv_timeout(Duration::from_secs(2))
            .expect("second waker runs once first waker returns");
        let first_turn = sent(polled(&mut first).expect("first admitted turn"));
        drop((first_turn, second_turn));
        assert_eq!(capped.in_flight(), 0);
    });
}

#[test]
fn cancelled_earlier_waiter_does_not_reenter_before_sibling_turn_is_stored() {
    struct Observe(Arc<TaskCompletion<GetTurn>>, mpsc::Sender<bool>);

    impl std::task::Wake for Observe {
        fn wake(self: Arc<Self>) {
            let stored = self
                .0
                .poll_result(&mut Context::from_waker(noop_waker_ref()))
                .is_ready();
            let _ = self.1.send(stored);
        }
    }

    TestSchedule::once(|| {
        let q = tracked_queue(2 * MIB, 0);
        let blocker = at_once(&q, file(9), 0..2 * MIB);
        let mut first = q.turn(file(1), 0..MIB, ONE, false, None).boxed();
        let mut second = q.turn(file(2), 0..MIB, ONE, false, None).boxed();
        let mut third = q.turn(file(3), 0..MIB, ONE, false, None).boxed();
        let (tx, _rx) = mpsc::channel();
        let task = Arc::new(SignalWaker(tx));
        let waker = Waker::from(Arc::clone(&task));
        assert!(
            first
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        assert_eq!(Arc::strong_count(&task), 2);
        assert!(polled(&mut second).is_none());
        let slot = {
            let state = q.state();
            Arc::clone(&state.waiting[&state.order[1]].turn)
        };
        let (tx, observed) = mpsc::channel();
        let waker = Waker::from(Arc::new(Observe(slot, tx)));
        assert!(
            third
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let turns = {
            let mut state = q.state();
            assert!(state.freeze_stalled());
            q.admit(&mut state)
        };
        assert_eq!(turns.len(), 2);
        drop(first);
        assert_eq!(
            Arc::strong_count(&task),
            1,
            "cancellation must release the task before hand_all"
        );
        q.hand_all(turns);
        assert!(
            observed.recv_timeout(Duration::from_secs(2)).unwrap(),
            "third waker ran before second turn was stored"
        );
        drop(blocker);
    });
}

#[test]
fn repeated_cancellations_behind_blocked_front_waiter_keep_order_bounded() {
    TestSchedule::once(|| {
        let q = queue(MIB, 0);
        let active = at_once(&q, file(1), 0..MIB);
        let mut front = q.turn(file(2), 0..MIB, ONE, false, None).boxed();
        assert!(polled(&mut front).is_none());

        for i in 0..10_000u64 {
            let mut doomed = q.turn(file(3 + i), 0..MIB, ONE, false, None).boxed();
            assert!(polled(&mut doomed).is_none());
            drop(doomed);
            assert!(
                q.order_len() <= 33,
                "order_len={} grew unbounded at cancellation {i}",
                q.order_len()
            );
        }
        assert_eq!(q.waiting(), 1);
        assert!(q.order_len() <= 32);

        drop(active);
        let front_turn = sent(polled(&mut front).expect("front waiter admitted after churn"));
        drop(front_turn);
        assert_eq!((q.in_flight(), q.waiting(), q.order_len()), (0, 0, 0));
    });
}

#[cfg(not(any(feature = "shuttle", loom)))]
#[test]
fn permit_dropped_under_task_lock_does_not_deadlock_or_starve_second_notification() {
    use std::sync::Arc as StdArc;
    use std::sync::Mutex as StdMutex;
    use std::sync::mpsc;
    use std::task::Context;
    use std::task::Wake;
    use std::task::Waker;

    struct TaskWaker {
        lock: StdArc<StdMutex<()>>,
        entered: mpsc::Sender<()>,
        acquired: mpsc::Sender<()>,
    }
    impl Wake for TaskWaker {
        fn wake(self: StdArc<Self>) {
            let _ = self.entered.send(());
            let _guard = self.lock.lock().unwrap();
            let _ = self.acquired.send(());
        }
    }

    let q = Network::new(
        Arc::new(FetchRuns::default()),
        NonZeroU64::new(2 * MIB).unwrap(),
        0,
        None,
        None,
        Clock::default(),
    )
    .gets;
    let active = at_once(&q, file(9), 0..2 * MIB);
    let mut first = q.turn(file(1), 0..MIB, ONE, false, None).boxed();
    let mut second = q.turn(file(2), 0..MIB, ONE, false, None).boxed();

    let task_lock = StdArc::new(StdMutex::new(()));
    let (entered_tx, entered_rx) = mpsc::channel();
    let (acquired_tx, acquired_rx) = mpsc::channel();
    let first_waker = Waker::from(StdArc::new(TaskWaker {
        lock: StdArc::clone(&task_lock),
        entered: entered_tx,
        acquired: acquired_tx,
    }));
    let (second_waker, second_woke) = SignalWaker::channel();

    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&first_waker))
            .is_pending()
    );
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&second_waker))
            .is_pending()
    );

    let (drop_done_tx, drop_done_rx) = mpsc::channel();
    let (release_lock_tx, release_lock_rx) = mpsc::channel();
    let task_lock_for_drop = StdArc::clone(&task_lock);
    let releaser = thread::spawn(move || {
        let _task_guard = task_lock_for_drop.lock().unwrap();
        drop(active);
        drop_done_tx.send(()).unwrap();
        release_lock_rx.recv().unwrap();
    });

    // `GetPlace::drop` completes without deadlocking even while `_task_guard` is still held,
    // and both turns are already stored in their slots.
    drop_done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("permit drop must not deadlock on caller's task lock");
    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("background waker thread entered first waker");
    let second_turn = sent(polled(&mut second).expect("second turn stored synchronously"));

    release_lock_tx.send(()).unwrap();
    releaser.join().unwrap();

    acquired_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    second_woke.recv_timeout(Duration::from_secs(2)).unwrap();
    let first_turn = sent(polled(&mut first).expect("first turn stored synchronously"));
    drop((first_turn, second_turn));
    assert_eq!(q.in_flight(), 0);
}
