use super::*;

#[test]
fn gets_past_the_cap_wait_their_turn_first_come_first_served() {
    TestSchedule::once(|| {
        let queue = queue(2 * MIB, 0);
        let first = at_once(&queue, file(1), 0..MIB);
        let second = at_once(&queue, file(1), 4 * MIB..5 * MIB);
        let mut third = queue
            .turn(file(1), 8 * MIB..9 * MIB, ONE, true, None)
            .boxed();
        let mut fourth = queue.turn(file(2), 0..MIB, ONE, true, None).boxed();
        assert!(polled(&mut third).is_none());
        assert!(polled(&mut fourth).is_none());
        assert_eq!((queue.in_flight(), queue.waiting()), (2 * MIB, 2));

        drop(second);
        let third = sent(polled(&mut third).expect("first to wait, first to go"));
        assert!(polled(&mut fourth).is_none(), "no room yet");
        drop(first);
        let fourth = sent(polled(&mut fourth).expect("room given back"));
        assert_eq!((queue.in_flight(), queue.waiting()), (2 * MIB, 0));
        drop((third, fourth));
        assert_eq!(queue.in_flight(), 0);
    });
}

#[test]
fn direct_gets_wait_with_cached_gets_but_never_merge() {
    TestSchedule::once(|| {
        let queue = queue(3, 3);
        let busy = at_once(&queue, file(1), 0..3);
        let mut first = queue.take_direct(0..1, None).boxed();
        let mut second = queue.take_direct(1..2, None).boxed();
        let mut cached = queue.turn(file(1), 2..3, ONE, true, None).boxed();
        assert!(polled(&mut first).is_none());
        assert!(polled(&mut second).is_none());
        assert!(polled(&mut cached).is_none());
        drop(busy);

        let first = polled(&mut first).unwrap().unwrap();
        let second = polled(&mut second).unwrap().unwrap();
        let (cached, joined) = sent(polled(&mut cached).unwrap());
        assert_eq!(joined.start(), None);
        assert_eq!(queue.in_flight(), 3);
        drop(first);
        assert_eq!(queue.in_flight(), 2);
        drop((second, cached));
        assert_eq!(queue.in_flight(), 0);
    });
}

#[test]
fn a_stalled_oversized_direct_get_frees_the_cap_until_progress() {
    TestSchedule::once(|| {
        let queue = tracked_queue(2, 0);
        let busy = at_once(&queue, file(1), 0..1);
        let mut oversized = queue.take_direct(0..3, None).boxed();
        assert!(polled(&mut oversized).is_none());
        drop(busy);
        let oversized = polled(&mut oversized).unwrap().unwrap();
        assert_eq!(queue.in_flight(), 3);

        let sleep: Sleep = Arc::new(|_| Box::pin(std::future::ready(())));
        let wait = Some((Duration::from_secs(1), &sleep));
        let next = queue
            .take_direct(3..5, wait)
            .now_or_never()
            .unwrap()
            .unwrap();
        assert_eq!((queue.in_flight(), queue.stalled_in_flight()), (2, 3));
        oversized.note_progress();
        assert_eq!((queue.in_flight(), queue.stalled_in_flight()), (5, 0));
        drop((oversized, next));
        assert_eq!(queue.in_flight(), 0);
    });
}

/// Also: a GET bigger than the cap goes once nothing is in flight.
#[test]
fn a_gets_bytes_count_once_for_each_racer() {
    TestSchedule::once(|| {
        let two = NonZeroU8::new(2).unwrap();
        let queue = queue(3 * MIB, 0);
        let first = sent(
            queue
                .turn(file(1), 0..MIB, two, true, None)
                .now_or_never()
                .unwrap(),
        );
        let mut second = queue.turn(file(1), MIB..2 * MIB, two, true, None).boxed();
        assert!(polled(&mut second).is_none(), "2 + 2 MiB past 3");
        drop(first);
        let second = sent(polled(&mut second).unwrap());
        assert_eq!(queue.in_flight(), 2 * MIB);
        drop(second);

        let alone = at_once(&queue, file(1), 0..8 * MIB);
        assert_eq!(queue.in_flight(), 8 * MIB);
        drop(alone);
    });
}

#[test]
fn a_get_given_up_on_leaves_the_queue_or_gives_its_place_back() {
    TestSchedule::once(|| {
        let queue = queue(MIB, 0);
        let first = at_once(&queue, file(1), 0..MIB);
        let mut second = queue.turn(file(1), MIB..2 * MIB, ONE, true, None).boxed();
        let mut third = queue
            .turn(file(1), 4 * MIB..5 * MIB, ONE, true, None)
            .boxed();
        assert!(polled(&mut second).is_none());
        assert!(polled(&mut third).is_none());

        drop(second);
        assert_eq!(queue.waiting(), 1);
        // third gets its turn but never takes it.
        drop(first);
        assert_eq!((queue.in_flight(), queue.waiting()), (MIB, 0));
        drop(third);
        assert_eq!(queue.in_flight(), 0);
    });
}

#[test]
fn an_empty_waiter_never_indexes_itself() {
    TestSchedule::once(|| {
        let queue = queue(8, 8);
        let busy = at_once(&queue, file(1), 0..9);
        let mut empty = queue.turn(file(1), 4..4, ONE, true, None).boxed();
        assert!(polled(&mut empty).is_none());
        assert!(queue.state().by_start.is_empty());
        assert!(queue.state().by_end.is_empty());
        drop(busy);
        let (_, parts) = sent(polled(&mut empty).unwrap());
        assert_eq!(parts.start(), None);
        assert_eq!(queue.in_flight(), 0);
    });
}
