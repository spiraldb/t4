use super::late_race::Fetch;
use super::late_race::MergedReader;
use super::*;
use crate::cache::policy::IoPhase;
use crate::cache::policy::PlannedGet;

#[test]
fn waiting_gets_of_adjacent_bytes_go_as_one() {
    TestSchedule::once(|| {
        let queue = queue(4 * MIB, 4 * MIB);
        let first = at_once(&queue, file(9), 0..4 * MIB);
        let mut middle = queue.turn(file(1), MIB..2 * MIB, ONE, true, None).boxed();
        let mut low = queue.turn(file(1), 0..MIB, ONE, true, None).boxed();
        let mut high = queue
            .turn(file(1), 2 * MIB..3 * MIB, ONE, true, None)
            .boxed();
        let mut other_file = queue
            .turn(file(2), 3 * MIB..4 * MIB, ONE, true, None)
            .boxed();
        for waiting in [&mut middle, &mut low, &mut high, &mut other_file] {
            assert!(polled(waiting).is_none());
        }

        drop(first);
        let (place, mut parts) = sent(polled(&mut high).expect("the last bytes send"));
        assert_eq!(parts.start(), Some(0));
        let mut middle = joined(polled(&mut middle).unwrap()).bytes().boxed();
        let mut low = joined(polled(&mut low).unwrap()).bytes().boxed();
        let other_file = sent(polled(&mut other_file).expect("room for it beside"));
        assert_eq!((queue.in_flight(), queue.waiting()), (4 * MIB, 0));

        let body = body(3 * MIB);
        let mut piece = body.slice(..(3 * MIB / 2) as usize);
        parts.take_front(&mut piece);
        assert!(piece.is_empty(), "the joined GETs' bytes");
        assert!(polled(&mut low).is_none(), "the sender still awaits EOF");
        assert!(polled(&mut middle).is_none(), "half in");

        let mut piece = body.slice((3 * MIB / 2) as usize..);
        parts.take_front(&mut piece);
        assert_eq!(piece, body.slice(2 * MIB as usize..), "the sender's own");
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut middle).is_none());
        parts.hand_all();
        let low = polled(&mut low).expect("all in").expect("handed");
        assert_eq!(concatenated(low), body.slice(..MIB as usize));
        let middle = polled(&mut middle).expect("all in").expect("handed");
        assert_eq!(
            concatenated(middle),
            body.slice(MIB as usize..2 * MIB as usize)
        );

        drop(place);
        assert_eq!(queue.in_flight(), MIB, "the merged GET's place, whole");
        drop(other_file);
    });
}

#[test]
fn canceling_a_duplicate_keeps_both_adjacent_merges() {
    TestSchedule::once(|| {
        for cancel_first in [false, true] {
            let queue = queue(3, 4);
            let busy = at_once(&queue, file(2), 0..3);
            let enqueue = |key, bytes| {
                let mut turn = queue.turn(key, bytes, ONE, true, None).boxed();
                assert!(polled(&mut turn).is_none());
                turn
            };
            #[cfg(unix)]
            let (key, successor) = (owner(1), owner(2));
            #[cfg(not(unix))]
            let (key, successor) = (file(1), file(2));
            let mut middle = enqueue(key, 3..4);
            // The first neighbor exceeds the cap. The next belongs to a different owner.
            let mut oversized = enqueue(key, 0..3);
            let mut other = enqueue(successor, 2..3);
            let mut low = [enqueue(key, 2..3), enqueue(key, 2..3)];
            let mut high = [enqueue(key, 4..5), enqueue(key, 4..5)];
            let mut later_low = enqueue(key, 2..3);
            let mut later_high = enqueue(key, 4..5);
            if cancel_first {
                low.swap(0, 1);
                high.swap(0, 1);
            }
            let [mut low, cancel_low] = low;
            let [mut high, cancel_high] = high;
            drop((cancel_low, cancel_high, busy));
            assert_eq!(queue.in_flight(), 3);
            for waiting in [&mut oversized, &mut other, &mut later_low, &mut later_high] {
                assert!(polled(waiting).is_none());
            }
            drop((oversized, other, later_low, later_high));
            let low = joined(polled(&mut low).unwrap());
            let middle = joined(polled(&mut middle).unwrap());
            let (place, mut parts) = sent(polled(&mut high).unwrap());
            assert_eq!(parts.start(), Some(2));
            let mut data = Bytes::from_static(b"abc");
            parts.take_front(&mut data);
            parts.hand_all();
            assert_eq!(
                low.bytes().now_or_never().unwrap().unwrap(),
                [b"a".as_slice()]
            );
            assert_eq!(
                middle.bytes().now_or_never().unwrap().unwrap(),
                [b"b".as_slice()]
            );
            assert_eq!(data, b"c".as_slice());
            drop(place);
            assert_eq!((queue.in_flight(), queue.waiting()), (0, 0));
        }
    });
}

#[test]
fn waiting_gets_merge_up_to_a_size_and_the_room_left() {
    TestSchedule::once(|| {
        for (most, merged_up_to) in [(4 * MIB, 2 * MIB), (2 * MIB, 4 * MIB)] {
            let queue = queue(most, merged_up_to);
            let first = at_once(&queue, file(9), 0..most);
            let mut low = queue.turn(file(1), 0..MIB, ONE, true, None).boxed();
            let mut middle = queue.turn(file(1), MIB..2 * MIB, ONE, true, None).boxed();
            let mut high = queue
                .turn(file(1), 2 * MIB..3 * MIB, ONE, true, None)
                .boxed();
            for waiting in [&mut low, &mut middle, &mut high] {
                assert!(polled(waiting).is_none());
            }

            drop(first);
            let (place, parts) = sent(polled(&mut middle).expect("2 MiB at most"));
            assert_eq!(parts.start(), Some(0));
            let _low = joined(polled(&mut low).unwrap());
            let high = polled(&mut high);
            assert_eq!(
                high.is_some(),
                most == 4 * MIB,
                "beside it if there is room"
            );
            drop((place, parts, high));
        }

        let queue = queue(MIB, 4 * MIB);
        let first = at_once(&queue, file(9), 0..MIB);
        let mut low = queue.turn(file(1), 0..MIB, ONE, true, None).boxed();
        let mut racing = queue
            .turn(
                file(1),
                MIB..2 * MIB,
                NonZeroU8::new(2).unwrap(),
                true,
                None,
            )
            .boxed();
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut racing).is_none());
        drop(first);
        let (place, parts) = sent(polled(&mut low).unwrap());
        assert_eq!(parts.start(), None, "a racing GET merges with none");
        drop((place, parts));
        let _racing = sent(polled(&mut racing).unwrap());
    });
}

#[test]
fn a_merged_get_given_up_on_leaves_its_joined_gets_to_wait_again() {
    TestSchedule::once(|| {
        for taken in [true, false] {
            let queue = queue(2 * MIB, 4 * MIB);
            let first = at_once(&queue, file(9), 0..2 * MIB);
            let mut low = queue.turn(file(1), 0..MIB, ONE, true, None).boxed();
            let mut high = queue.turn(file(1), MIB..2 * MIB, ONE, true, None).boxed();
            assert!(polled(&mut low).is_none());
            assert!(polled(&mut high).is_none());

            drop(first);
            let mut low = joined(polled(&mut low).unwrap()).bytes().boxed();
            if taken {
                let (place, mut parts) = sent(polled(&mut high).unwrap());
                let mut piece = body(MIB / 2);
                parts.take_front(&mut piece);
                drop((place, parts));
            } else {
                drop(high);
            }
            assert_eq!(polled(&mut low), Some(None));
            assert_eq!(queue.in_flight(), 0, "its place given back");
        }
    });
}

#[test]
fn a_merged_get_waits_for_room_for_all_its_bytes() {
    TestSchedule::once(|| {
        let queue = queue(4 * MIB, 4 * MIB);
        let big = at_once(&queue, file(9), 0..3 * MIB);
        let small = at_once(&queue, file(9), 3 * MIB..4 * MIB);
        let mut low = queue.turn(file(1), 0..MIB, ONE, true, None).boxed();
        let mut high = queue.turn(file(1), MIB..2 * MIB, ONE, true, None).boxed();
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut high).is_none());

        drop(small);
        assert!(polled(&mut low).is_none(), "room for one of the two");
        assert!(polled(&mut high).is_none());
        drop(big);
        let (place, parts) = sent(polled(&mut high).expect("room for both"));
        assert_eq!(parts.start(), Some(0));
        let _low = joined(polled(&mut low).unwrap());
        assert_eq!(queue.in_flight(), 2 * MIB);
        drop((place, parts));
    });
}

#[test]
fn huge_races_saturate_and_high_offsets_merge_by_length() {
    TestSchedule::once(|| {
        let queue = queue(8, 8);
        let end = u64::MAX;
        let (busy, _) = sent(
            queue
                .turn(file(1), 0..end, NonZeroU8::MAX, true, None)
                .now_or_never()
                .unwrap(),
        );
        assert_eq!(queue.in_flight(), end);
        let mut high = queue.turn(file(1), end - 4..end, ONE, true, None).boxed();
        let mut low = queue
            .turn(file(1), end - 8..end - 4, ONE, true, None)
            .boxed();
        assert!(polled(&mut high).is_none());
        assert!(polled(&mut low).is_none());
        drop(busy);
        let (place, parts) = sent(polled(&mut high).unwrap());
        assert_eq!(parts.start(), Some(end - 8));
        assert_eq!(queue.in_flight(), 8);
        drop(joined(polled(&mut low).unwrap()));
        drop(place);
        assert_eq!(queue.in_flight(), 0);
    });
}

#[test]
fn tiny_fragments_switch_to_one_contiguous_buffer() {
    TestSchedule::once(|| {
        let queue = queue(1024, 1024);
        let busy = at_once(&queue, file(2), 0..1024);
        let mut low = queue.turn(file(1), 0..900, ONE, true, None).boxed();
        let mut high = queue.turn(file(1), 900..904, ONE, true, None).boxed();
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut high).is_none());
        drop(busy);
        let (_place, mut parts) = sent(polled(&mut high).unwrap());
        let expected = body(904);
        for i in 0..898 {
            parts.take_front(&mut expected.slice(i..i + 1));
            if let Some(part) = parts.parts.first() {
                assert!(part.pieces.len() < 256);
                if i == 254 {
                    assert_eq!(part.pieces[0].as_ptr(), expected.as_ptr());
                }
            }
        }
        let mut straddling = expected.slice(898..904);
        parts.take_front(&mut straddling);
        parts.hand_all();
        assert_eq!(straddling, expected.slice(900..904));
        let received = joined(polled(&mut low).unwrap())
            .bytes()
            .now_or_never()
            .unwrap()
            .unwrap();
        assert_eq!(received, [expected.slice(0..900)]);
    });
}

#[test]
fn abandoned_senders_cost_at_most_one_extra_transfer_per_block() {
    let check = |count: u32, prefix: u32| {
        let size = u64::from(count) * MIB;
        let reader = Arc::new(MergedReader::new(size));
        reader.expose(u64::from(prefix) * MIB);
        let network = reader.network(Clock::default());
        let busy = network.hold_capacity(size);
        let mut reads: Vec<_> = (0..count)
            .map(|i| {
                let mut read = network
                    .fetch(&*reader, Fetch::new(PlannedGet::once(i..i + 1)))
                    .boxed();
                assert!(polled(&mut read).is_none());
                read
            })
            .collect();
        drop(busy);
        while let Some(mut sender) = reads.pop() {
            assert!(polled(&mut sender).is_none());
            // Keep the queue full across cancellation so all retries can queue together.
            let mut blocker = network.reserve_capacity(size);
            assert!(polled(&mut blocker).is_none());
            drop(sender);
            for read in &mut reads {
                assert!(polled(read).is_none());
            }
            drop(blocker);
        }
        let requests = reader.requests();
        assert_eq!(requests[0], 0..size);
        assert_eq!(requests.len(), count as usize);
        assert_eq!(
            reader
                .phases()
                .iter()
                .filter(|phase| matches!(phase, IoPhase::Cancelled { .. }))
                .count(),
            requests.len()
        );
        assert_eq!(
            requests.iter().map(|r| r.end - r.start).sum::<u64>(),
            size + (size - MIB)
        );
    };
    TestSchedule::once(move || check(17, 17));
    arbtest::arbtest(|u| {
        let count = u.int_in_range(2..=10)?;
        let prefix = u.int_in_range(0..=count)?;
        TestSchedule::once(move || check(count, prefix));
        Ok(())
    })
    .budget_ms(100)
    .run();
}

#[cfg(all(unix, feature = "shuttle"))]
#[test]
fn retry_wait_counts_both_permit_waits_and_excludes_the_handoff() {
    TestSchedule::once(|| {
        let clock = Clock::default();
        let reader = Arc::new(MergedReader::new(2 * MIB));
        let network = reader.network(clock.clone());
        let busy = network.hold_capacity(2 * MIB);
        let fetch = |i| {
            network
                .fetch(&*reader, Fetch::new(PlannedGet::once(i..i + 1)))
                .boxed()
        };
        let mut low = fetch(0);
        let mut high = fetch(1);
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut high).is_none());
        clock.advance(Duration::from_millis(5));
        drop(busy);
        assert!(polled(&mut low).is_none());
        assert!(polled(&mut high).is_none());
        clock.advance(Duration::from_millis(100));
        drop(high);
        let busy = network.hold_capacity(2 * MIB);
        assert!(polled(&mut low).is_none());
        clock.advance(Duration::from_millis(7));
        drop(busy);
        reader.release_eof();
        polled(&mut low).unwrap().unwrap();
        assert_eq!(reader.requests(), [0..2 * MIB, 0..MIB]);
        let Some(IoPhase::Landed { waited, .. }) = reader.phases().last().copied() else {
            panic!("the retry did not land");
        };
        assert_eq!(waited, Duration::from_millis(12));
    });
}
