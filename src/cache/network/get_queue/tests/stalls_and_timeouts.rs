use super::*;

#[test]
fn waiting_turn_and_joined_get_require_zero_progress_and_bound_recovery() {
    TestSchedule::once(|| {
        let timeout = Duration::from_millis(25);
        let panic_sleep: Sleep = Arc::new(|_| panic!("fast path must not invoke sleep"));

        // Fast path: room available skips sleep.
        let capped = tracked_queue(MIB, 0);
        let first = sent(
            capped
                .turn(file(1), 0..MIB, ONE, true, Some((timeout, &panic_sleep)))
                .now_or_never()
                .expect("room free"),
        );

        let gates = Arc::new(Mutex::new(VecDeque::<Arc<AtomicBool>>::new()));
        let sleep_gates = Arc::clone(&gates);
        let sleep: Sleep = Arc::new(move |_| {
            let fired = Arc::new(AtomicBool::new(false));
            sleep_gates.lock().unwrap().push_back(Arc::clone(&fired));
            Box::pin(poll_fn(move |_| {
                if fired.load(Ordering::Acquire) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
        });

        let mut second = capped
            .turn(file(1), MIB..2 * MIB, ONE, true, Some((timeout, &sleep)))
            .boxed();
        let mut third = capped
            .turn(
                file(1),
                2 * MIB..3 * MIB,
                ONE,
                true,
                Some((timeout, &sleep)),
            )
            .boxed();
        assert!(polled(&mut second).is_none());
        assert!(polled(&mut third).is_none());
        assert_eq!((capped.in_flight(), capped.waiting()), (MIB, 2));
        assert_eq!(gates.lock().unwrap().len(), 2);

        // Progress on `first` advances past the snapshot so both timers rearm instead of freezing `first`.
        first.0.note_progress();
        gates
            .lock()
            .unwrap()
            .pop_front()
            .unwrap()
            .store(true, Ordering::Release);
        gates
            .lock()
            .unwrap()
            .pop_front()
            .unwrap()
            .store(true, Ordering::Release);
        assert!(polled(&mut second).is_none());
        assert!(polled(&mut third).is_none());
        assert_eq!(capped.stalled_in_flight(), 0);
        assert_eq!(gates.lock().unwrap().len(), 2);

        // Zero progress across a full timeout marks `first` stalled and admits `second`.
        let second_retry_gate = gates.lock().unwrap().pop_front().unwrap();
        let third_retry_gate = gates.lock().unwrap().pop_front().unwrap();
        second_retry_gate.store(true, Ordering::Release);
        let (second_place, _) = sent(polled(&mut second).expect("bounded recovery admitted"));
        assert_eq!(
            (
                capped.in_flight(),
                capped.stalled_in_flight(),
                capped.waiting()
            ),
            (MIB, MIB, 1)
        );

        // `first` is already frozen, so `third`'s sweep is a no-op and `third` arms a fresh window without stampeding.
        third_retry_gate.store(true, Ordering::Release);
        assert!(polled(&mut third).is_none());
        assert_eq!((capped.in_flight(), capped.stalled_in_flight()), (MIB, MIB));

        // Returning `second`'s active place frees the unfrozen cap and admits `third` while `first` stays stalled.
        drop(second_place);
        let (third_place, _) = sent(polled(&mut third).expect("next waiter admitted"));
        assert_eq!(
            (
                capped.in_flight(),
                capped.stalled_in_flight(),
                capped.waiting()
            ),
            (MIB, MIB, 0)
        );
        drop(third_place);
        assert_eq!((capped.in_flight(), capped.stalled_in_flight()), (0, MIB));
        drop(first);
        assert_eq!((capped.in_flight(), capped.stalled_in_flight()), (0, 0));

        // Merged GET: sender progress on an earlier part resets JoinedGet's timer, whereas an
        // unrelated GET's progress never resets it, and a frozen sender times out.
        gates.lock().unwrap().clear();
        let merged = tracked_queue(4 * MIB, 3 * MIB);
        let blocker = at_once(&merged, file(9), 0..4 * MIB);
        let mut low = merged.turn(file(1), 0..MIB, ONE, true, None).boxed();
        let mut mid = merged.turn(file(1), MIB..2 * MIB, ONE, true, None).boxed();
        let mut high = merged
            .turn(file(1), 2 * MIB..3 * MIB, ONE, true, None)
            .boxed();
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut mid).is_none());
        assert!(polled(&mut high).is_none());
        drop(blocker);

        let (place, mut parts) = sent(polled(&mut high).expect("sender admitted"));
        let unrelated = at_once(&merged, file(2), 0..MIB);
        let _low_get = joined(polled(&mut low).expect("low joined"));
        let mid_get = joined(polled(&mut mid).expect("mid joined"));
        let mut mid_wait = mid_get.wait_bytes(Some((timeout, &sleep))).boxed();
        assert!(polled(&mut mid_wait).is_none());
        assert_eq!(gates.lock().unwrap().len(), 1);

        // Landing bytes for `low` (an earlier part) counts as forward progress for `mid`.
        place.note_progress();
        let mut chunk = body(MIB / 2);
        parts.take_front(&mut chunk);
        gates
            .lock()
            .unwrap()
            .pop_front()
            .unwrap()
            .store(true, Ordering::Release);
        assert!(polled(&mut mid_wait).is_none(), "progress reset wait timer");
        assert_eq!(gates.lock().unwrap().len(), 1);

        // Progress on an unrelated GET must not reset `mid`'s handoff timer.
        unrelated.0.note_progress();
        drop(unrelated);
        gates
            .lock()
            .unwrap()
            .pop_front()
            .unwrap()
            .store(true, Ordering::Release);
        assert!(matches!(
            polled(&mut mid_wait),
            Some(JoinedOutcome::TimedOut)
        ));

        // Late sender completion drops handoff bytes cleanly and frees cap.
        let mut rest = body(5 * MIB / 2);
        parts.take_front(&mut rest);
        parts.hand_all();
        drop(place);
        assert_eq!(
            (
                merged.in_flight(),
                merged.stalled_in_flight(),
                merged.waiting()
            ),
            (0, 0, 0)
        );
    });
}

#[test]
fn later_timer_recovers_past_a_canceled_timer_and_an_idle_head() {
    TestSchedule::once(|| {
        let queue = tracked_queue(3, 0);
        let hung = at_once(&queue, file(1), 0..1);
        let live = at_once(&queue, file(2), 0..1);
        let finishing = at_once(&queue, file(3), 0..1);

        let tick = Arc::new(AtomicU64::new(0));
        let clock = Arc::clone(&tick);
        let sleep: Sleep = Arc::new(move |_| {
            let clock = Arc::clone(&clock);
            let start = clock.load(Ordering::Acquire);
            Box::pin(poll_fn(move |_| {
                if clock.load(Ordering::Acquire) > start {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
        });
        let wait = Some((Duration::from_secs(1), &sleep));
        let park = |id| {
            let mut turn = queue.turn(file(id), 0..1, ONE, false, wait).boxed();
            assert!(polled(&mut turn).is_none());
            turn
        };
        let first = park(4);
        let mut mid_window = park(5);
        let idle_head = park(6);
        let mut tail = park(7);
        drop(first);
        drop(finishing);
        let mid_window = sent(polled(&mut mid_window).unwrap());

        // Only the tail polls its timer. The new GET lacks a full interval.
        live.0.note_progress();
        tick.store(1, Ordering::Release);
        assert!(polled(&mut tail).is_none());
        assert_eq!((queue.stalled_in_flight(), queue.waiting()), (1, 1));
        hung.0.note_progress();
        assert_eq!((queue.in_flight(), queue.stalled_in_flight()), (4, 0));

        // Both the new GET and the idle head now lack progress for a full interval.
        live.0.note_progress();
        tick.store(2, Ordering::Release);
        let last = sent(polled(&mut tail).expect("tail timer must admit its own turn"));
        assert_eq!((queue.in_flight(), queue.stalled_in_flight()), (3, 2));
        mid_window.0.note_progress();
        assert_eq!((queue.in_flight(), queue.stalled_in_flight()), (4, 1));
        drop((last, idle_head, mid_window, live, hung));
        assert_eq!((queue.in_flight(), queue.stalled_in_flight()), (0, 0));
    });
}

#[test]
fn stalled_get_is_frozen_while_trickling_sibling_stays_unfrozen() {
    TestSchedule::once(|| {
        let timeout = Duration::from_millis(25);
        let queue = tracked_queue(200 * MIB, 0);
        let hung = at_once(&queue, file(1), 0..199 * MIB);
        let trickling = at_once(&queue, file(2), 0..MIB);

        let gates = Arc::new(Mutex::new(VecDeque::<Arc<AtomicBool>>::new()));
        let sleep_gates = Arc::clone(&gates);
        let sleep: Sleep = Arc::new(move |_| {
            let fired = Arc::new(AtomicBool::new(false));
            sleep_gates.lock().unwrap().push_back(Arc::clone(&fired));
            Box::pin(poll_fn(move |_| {
                if fired.load(Ordering::Acquire) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
        });

        let mut waiter = queue
            .turn(file(3), 0..2 * MIB, ONE, true, Some((timeout, &sleep)))
            .boxed();
        assert!(polled(&mut waiter).is_none());
        assert_eq!((queue.in_flight(), queue.waiting()), (200 * MIB, 1));

        // `trickling` keeps making progress while `hung` never reports progress.
        trickling.0.note_progress();
        trickling.0.note_progress();

        gates
            .lock()
            .unwrap()
            .pop_front()
            .unwrap()
            .store(true, Ordering::Release);
        let admitted = sent(polled(&mut waiter).expect("hung GET frozen while sibling trickles"));
        assert_eq!(
            (
                queue.in_flight(),
                queue.stalled_in_flight(),
                queue.waiting()
            ),
            (3 * MIB, 199 * MIB, 0),
            "only the hung 199 MiB GET is frozen; trickling 1 MiB and admitted 2 MiB stay unfrozen"
        );

        drop((admitted, trickling, hung));
        assert_eq!((queue.in_flight(), queue.stalled_in_flight()), (0, 0));

        // Out-of-order completion of earlier/middle active GETs leaves only the remaining
        // stalled GETs to be frozen while finished and progressing GETs are ignored.
        let ordered_queue = tracked_queue(4 * MIB, 0);
        let g0 = at_once(&ordered_queue, file(10), 0..MIB);
        let g1 = at_once(&ordered_queue, file(11), 0..MIB);
        let g2 = at_once(&ordered_queue, file(12), 0..MIB);
        let g3 = at_once(&ordered_queue, file(13), 0..MIB);
        let mut w = ordered_queue
            .turn(file(14), 0..2 * MIB, ONE, true, Some((timeout, &sleep)))
            .boxed();
        assert!(polled(&mut w).is_none());
        // Drop `g1` (middle) and advance `g2`, leaving `g0` and `g3` stalled.
        drop(g1);
        g2.0.note_progress();
        gates
            .lock()
            .unwrap()
            .pop_front()
            .unwrap()
            .store(true, Ordering::Release);
        let admitted = sent(polled(&mut w).expect("g0 and g3 frozen to admit 2 MiB waiter"));
        assert_eq!(
            (
                ordered_queue.in_flight(),
                ordered_queue.stalled_in_flight(),
                ordered_queue.waiting()
            ),
            (3 * MIB, 2 * MIB, 0),
            "g0 and g3 are frozen (2 MiB stalled); g2 (1 MiB) and admitted waiter (2 MiB) stay active"
        );
        drop((admitted, g3, g0, g2));
        assert_eq!(
            (ordered_queue.in_flight(), ordered_queue.stalled_in_flight()),
            (0, 0)
        );

        // `has_room` saturates cleanly without overflowing when `bytes == u64::MAX`.
        let max_queue = tracked_queue(u64::MAX, 0);
        let small = at_once(&max_queue, file(1), 0..MIB);
        let mut huge = max_queue
            .turn(file(2), 0..u64::MAX, ONE, false, None)
            .boxed();
        assert!(polled(&mut huge).is_none());
        drop(small);
        let huge = sent(polled(&mut huge).expect("huge GET goes once queue empties"));
        drop(huge);
        assert_eq!(max_queue.in_flight(), 0);
    });
}
