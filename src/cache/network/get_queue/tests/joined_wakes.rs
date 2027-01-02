use std::sync::mpsc;
use std::thread::ThreadId;
use std::thread::{self};

use super::*;

struct WakeThread(mpsc::Sender<ThreadId>);

impl std::task::Wake for WakeThread {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(thread::current().id());
    }
}

fn merged_pair() -> (GetPlace, JoinedParts, JoinedGet) {
    let q = queue(2, 2);
    let blocker = at_once(&q, file(9), 0..2);
    let mut low = q.turn(file(1), 0..1, ONE, true, None).boxed();
    let mut high = q.turn(file(1), 1..2, ONE, true, None).boxed();
    assert!(polled(&mut low).is_none());
    assert!(polled(&mut high).is_none());
    drop(blocker);
    let (place, parts) = sent(polled(&mut high).unwrap());
    (place, parts, joined(polled(&mut low).unwrap()))
}

#[test]
fn joined_wake_runs_off_the_sender_thread() {
    for deliver in [true, false] {
        let (_place, mut parts, get) = merged_pair();
        let (tx, rx) = mpsc::channel();
        let waker = Waker::from(Arc::new(WakeThread(tx)));
        let mut wait = get.bytes().boxed();
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        if deliver {
            parts.take_front(&mut body(1));
            parts.hand_all();
        } else {
            drop(parts);
        }
        assert_ne!(
            rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            thread::current().id()
        );
        assert_eq!(polled(&mut wait).unwrap().is_some(), deliver);
    }
}

#[test]
fn cancelled_joined_wait_releases_its_waker_before_delivery() {
    let (_place, mut parts, get) = merged_pair();
    let (tx, rx) = mpsc::channel();
    let waker = Waker::from(Arc::new(WakeThread(tx)));
    let mut wait = get.wait_bytes(None).boxed();
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(wait);
    drop(waker);
    assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    parts.take_front(&mut body(1));
    parts.hand_all();
}

#[test]
fn timeout_detaches_the_joiner_before_drop() {
    for deliver in [true, false] {
        let relay = Arc::new(WakerRelay::new("t4-get-waker"));
        let (mut part, get) = JoinedPart::pair(0..1, None, Arc::clone(&relay));
        let sleep: Sleep = Arc::new(|_| Box::pin(async {}));
        let mut timer = ProgressTimer::new(Some((Duration::ZERO, &sleep)));
        let (waker, _) = SignalWaker::channel();
        assert!(matches!(
            get.poll_bytes(&mut Context::from_waker(&waker), &mut timer),
            Poll::Ready(JoinedOutcome::TimedOut)
        ));

        // The sender can finish before the receiver destructor runs.
        if deliver {
            part.take_front(&mut body(1));
            part.hand();
        } else {
            drop(part);
        }
        assert_eq!(relay.relayed_count(), 0);
        assert!(!relay.has_thread());
        drop(get);
    }
}

#[test]
fn sender_completion_during_the_last_timer_poll_wins_over_timeout() {
    for deliver in [true, false] {
        let (_place, mut parts, get) = merged_pair();
        parts.take_front(&mut body(1));
        let sender = Mutex::new(Some(parts));
        let sleep: Sleep = Arc::new(move |_| {
            let parts = sender.lock().unwrap().take().unwrap();
            Box::pin(async move {
                if deliver {
                    parts.hand_all();
                }
            })
        });
        let mut wait = get.wait_bytes(Some((Duration::ZERO, &sleep))).boxed();
        match polled(&mut wait).unwrap() {
            JoinedOutcome::Bytes(pieces) => {
                assert!(deliver);
                assert_eq!(concatenated(pieces), body(1));
            }
            JoinedOutcome::Abandoned => assert!(!deliver),
            JoinedOutcome::TimedOut => panic!("the sender finished before the timeout"),
        }
    }
}

#[test]
fn waker_spawn_failure_fails_closed_without_inline_deadlock_or_starving_waiters() {
    use std::sync::Mutex as StdMutex;

    struct ReentrantLockWaker {
        lock: Arc<StdMutex<()>>,
        tx: mpsc::Sender<ThreadId>,
    }

    impl std::task::Wake for ReentrantLockWaker {
        fn wake(self: Arc<Self>) {
            let _guard = self.lock.lock().unwrap();
            let _ = self.tx.send(thread::current().id());
        }
    }

    // First confirm that when `t4-get-waker` fails to spawn before any waiter parks,
    // `try_turn` fails closed with `Error::Io` rather than parking an unwakeable waiter or
    // falling back to inline wake execution, and leaves queue accounting intact for recovery.
    let queue = Arc::new(GetQueue::new(
        NonZeroU64::new(2 * MIB).unwrap(),
        0,
        false,
        false,
    ));
    let held = at_once(&queue, file(1), 0..2 * MIB);
    queue.set_fail_waker_spawn(true);
    let mut blocked = queue
        .try_turn(file(2), 0..MIB, ONE, None, false, None)
        .boxed();
    assert!(matches!(
        polled(&mut blocked),
        Some(Err(crate::Error::Io(_)))
    ));
    drop(blocked);
    drop(held);
    assert_eq!(queue.in_flight(), 0);

    // Once thread pressure clears, the same `GetQueue` starts `t4-get-waker` on the next
    // parked waiter; dropping a permit while holding `task_lock` returns without deadlocking
    // and delivers both wakers off-thread once `task_lock` releases.
    queue.set_fail_waker_spawn(false);
    let permit = at_once(&queue, file(1), 0..2 * MIB);
    let task_lock = Arc::new(StdMutex::new(()));
    let (tx1, rx1) = mpsc::channel();
    let (tx2, rx2) = mpsc::channel();
    let waker1 = Waker::from(Arc::new(ReentrantLockWaker {
        lock: Arc::clone(&task_lock),
        tx: tx1,
    }));
    let waker2 = Waker::from(Arc::new(WakeThread(tx2)));
    let mut w1 = queue
        .try_turn(file(2), 0..MIB, ONE, None, false, None)
        .boxed();
    let mut w2 = queue
        .try_turn(file(3), 0..MIB, ONE, None, false, None)
        .boxed();
    assert!(
        w1.as_mut()
            .poll(&mut Context::from_waker(&waker1))
            .is_pending()
    );
    assert!(
        w2.as_mut()
            .poll(&mut Context::from_waker(&waker2))
            .is_pending()
    );

    {
        let _held_task_lock = task_lock.lock().unwrap();
        drop(permit);
    }
    assert_ne!(
        rx1.recv_timeout(Duration::from_secs(2)).unwrap(),
        thread::current().id()
    );
    assert_ne!(
        rx2.recv_timeout(Duration::from_secs(2)).unwrap(),
        thread::current().id()
    );
    drop((polled(&mut w1).unwrap(), polled(&mut w2).unwrap()));
    assert_eq!(queue.in_flight(), 0);
}

#[test]
fn validated_bytes_wake_the_joiner_before_the_sender_commits() {
    use super::late_race::Fetch;
    use super::late_race::MergedReader;
    use crate::cache::policy::IoPhase;
    use crate::cache::policy::PlannedGet;

    for cancel in [true, false] {
        let reader = Arc::new(MergedReader::new(2 * MIB));
        let network = reader.network(Clock::default());
        let commit = TaskCompletion::new();
        let busy = network.hold_capacity(2 * MIB);
        let mut low = network
            .fetch(&*reader, Fetch::new(PlannedGet::once(0..1)))
            .boxed();
        let mut high = network
            .fetch(
                &*reader,
                Fetch::new(PlannedGet::once(1..2)).with_commit(&commit),
            )
            .boxed();
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut high).is_none());
        drop(busy);
        let (waker, wakes) = SignalWaker::channel();
        assert!(
            low.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(polled(&mut high).is_none());
        assert!(wakes.try_recv().is_err());
        reader.release_eof();
        assert!(polled(&mut high).is_none());
        wakes.recv_timeout(Duration::from_secs(2)).unwrap();
        if cancel {
            drop(high);
            polled(&mut low).unwrap().unwrap();
            assert!(matches!(
                reader.phases().as_slice(),
                [
                    IoPhase::Started,
                    IoPhase::Answered { .. },
                    IoPhase::Cancelled { .. }
                ]
            ));
        } else {
            polled(&mut low).unwrap().unwrap();
            commit.complete(Err(crate::Error::Busy));
            assert!(matches!(polled(&mut high), Some(Err(crate::Error::Busy))));
            assert!(matches!(
                reader.phases().last(),
                Some(IoPhase::Failed { .. })
            ));
        }
        assert_eq!(reader.requests(), std::slice::from_ref(&(0..2 * MIB)));
    }
}
