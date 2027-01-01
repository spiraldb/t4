#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
#![cfg(not(loom))]

use futures_util::FutureExt;

use super::tests::*;
use super::*;
use crate::io::sync::mpsc;
use crate::io::test_schedule::TestSchedule;

struct Tracked<'a, T> {
    future: BoxFuture<'a, T>,
    waker: Waker,
    wakes: mpsc::Receiver<()>,
}

impl<'a, T> Tracked<'a, T> {
    fn new(future: BoxFuture<'a, T>) -> Self {
        let (waker, wakes) = SignalWaker::channel();
        waker.wake_by_ref();
        Self {
            future,
            waker,
            wakes,
        }
    }

    fn poll_ready(&mut self) -> Option<T> {
        self.wakes.try_recv().ok()?;
        // Coalesce all notifications before this poll. Preserve a self-wake during the poll.
        while self.wakes.try_recv().is_ok() {}
        let mut cx = Context::from_waker(&self.waker);
        match self.future.as_mut().poll(&mut cx) {
            Poll::Ready(value) => Some(value),
            Poll::Pending => None,
        }
    }

    fn finish(mut self) -> T {
        self.poll_ready().expect("handoff lost its wake or result")
    }
}

#[cfg(not(feature = "shuttle"))]
#[test]
#[expect(
    clippy::cognitive_complexity,
    reason = "The assertions follow one scenario in execution order."
)]
fn arbtest_queue_admission_and_delivery() {
    struct Request<'a> {
        bytes: Range<u64>,
        cost: u64,
        merge: Option<FileVersionKey>,
        late_race: Option<Duration>,
        turn: Tracked<'a, crate::Result<GetTurn>>,
    }

    impl Request<'_> {
        // Scan the FIFO for each extension. Prefer the left side, then the oldest fit.
        fn group(&self, pending: &[Self], limit: u64) -> Vec<usize> {
            let mut members = vec![0];
            let Some(file) = self.merge else {
                return members;
            };
            let mut span = self.bytes.clone();
            while let Some((index, next)) = pending
                .iter()
                .enumerate()
                .filter(|(_, r)| {
                    r.merge == Some(file)
                        && r.late_race.is_some() == self.late_race.is_some()
                        && (r.bytes.end == span.start || r.bytes.start == span.end)
                        && u128::from(r.cost) + u128::from(span.end - span.start)
                            <= u128::from(limit)
                })
                .min_by_key(|(_, r)| r.bytes.end != span.start)
            {
                span.start = span.start.min(next.bytes.start);
                span.end = span.end.max(next.bytes.end);
                members.push(index);
            }
            members
        }
    }

    const LIMIT: u64 = 24;
    arbtest::arbtest(|u| {
        let crowded = u.arbitrary::<bool>()?;
        let cap = if crowded { u.int_in_range(3..=8)? } else { 32 };
        let keys = [
            file(1),
            file(2),
            #[cfg(unix)]
            owner(1),
            #[cfg(unix)]
            owner(2),
        ];
        let queue = Arc::new(GetQueue::new(
            NonZeroU64::new(cap).unwrap(),
            LIMIT,
            u.arbitrary()?,
            true,
        ));
        let mut pending = Vec::<Request>::new();
        let mut active = vec![(at_once(&queue, file(2), 0..cap).0, cap)];
        let mut cursor = 0u64;
        let operations = u.bytes(u.len().min(256))?;
        for op in operations
            .as_chunks::<2>()
            .0
            .iter()
            .copied()
            .map(Some)
            .chain(std::iter::repeat(None))
        {
            let mut admit = true;
            match op {
                None if active.is_empty() => break,
                None => drop(active.pop()),
                Some([code, index]) if code % 5 == 0 && !active.is_empty() => {
                    drop(active.swap_remove(usize::from(index) % active.len()));
                }
                Some([code, index]) if code % 5 == 1 && !pending.is_empty() => {
                    drop(pending.remove(usize::from(index) % pending.len()));
                }
                Some([code, position]) => {
                    // A new neighbor can shorten the next group. Only a release or
                    // cancellation reconsiders the head of a nonempty queue.
                    admit = pending.is_empty();
                    // Mix dense, out-of-order endpoints with the original sequential workload.
                    let (key, bytes) = if crowded {
                        let start = u64::from(position % 8);
                        let key = keys[usize::from(position / 8) % keys.len()];
                        (key, start..start + 1 + u64::from(code % 4))
                    } else {
                        let len = match code & 15 {
                            15 => u64::MAX,
                            n => u64::from(n),
                        };
                        let bytes = cursor..cursor.saturating_add(len);
                        cursor += if len == u64::MAX { 1 } else { len.max(1) };
                        (file(1), bytes)
                    };
                    let requests = if crowded || code & 32 == 0 {
                        ONE
                    } else {
                        NonZeroU8::new(2 + code / 64).unwrap()
                    };
                    let allow = crowded || code & 16 == 0;
                    let delay = code >> 6;
                    let late_race =
                        (!crowded && delay != 0).then_some(Duration::from_millis(u64::from(delay)));
                    let cost = u128::from(bytes.end - bytes.start) * u128::from(requests.get());
                    let turn = queue
                        .try_turn(key, bytes.clone(), requests, late_race, allow, None)
                        .boxed();
                    pending.push(Request {
                        merge: (allow && requests == ONE && !bytes.is_empty()).then_some(key),
                        bytes,
                        cost: u64::try_from(cost).unwrap_or(u64::MAX),
                        late_race,
                        turn: Tracked::new(turn),
                    });
                }
            }

            let mut used: u128 = active.iter().map(|(_, cost)| u128::from(*cost)).sum();
            while admit && let Some(head) = pending.first() {
                let mut indices = head.group(&pending, LIMIT.min(cap));
                let cost = indices.iter().map(|&i| pending[i].cost).sum::<u64>();
                if used != 0 && used + u128::from(cost) > u128::from(cap) {
                    break;
                }
                // Remove from the back to preserve indices, then deliver in byte order.
                indices.sort_unstable();
                let mut group: Vec<_> = indices
                    .into_iter()
                    .rev()
                    .map(|i| pending.remove(i))
                    .collect();
                group.sort_unstable_by_key(|r| r.bytes.start);
                let expected_delay = group.iter().filter_map(|r| r.late_race).min();
                let start = group[0].bytes.start;
                let sender = group.pop().unwrap();
                let end = sender.bytes.end;
                let GetTurn::Send {
                    place,
                    joined: mut parts,
                    late_race,
                } = sender.turn.finish().unwrap()
                else {
                    panic!("highest range must send")
                };
                assert_eq!(late_race, expected_delay);
                assert_eq!(parts.start(), (!group.is_empty()).then_some(start));
                if !group.is_empty() {
                    assert!(end - start <= LIMIT);
                    let deliveries: Vec<_> = group
                        .into_iter()
                        .map(|member| {
                            let get = joined(member.turn.finish().unwrap());
                            let mut delivery = Tracked::new(get.bytes().boxed());
                            assert!(delivery.poll_ready().is_none());
                            (member.bytes, delivery)
                        })
                        .collect();
                    let payload = body(end - start);
                    let width = usize::from(op.unwrap_or_default()[0] % 7 + 1);
                    let mut remainder = Vec::new();
                    for chunk in payload.chunks(width) {
                        let mut piece = Bytes::copy_from_slice(chunk);
                        parts.take_front(&mut piece);
                        remainder.extend_from_slice(&piece);
                    }
                    assert_eq!(remainder, payload[(sender.bytes.start - start) as usize..]);
                    parts.hand_all();
                    for (bytes, delivery) in deliveries {
                        let pieces = delivery.finish().unwrap();
                        let range = (bytes.start - start) as usize..(bytes.end - start) as usize;
                        assert_eq!(concatenated(pieces), payload.slice(range));
                    }
                }
                active.push((place, cost));
                used += u128::from(cost);
            }
            for request in &mut pending {
                assert!(
                    request.turn.poll_ready().is_none(),
                    "a waiter passed the FIFO head"
                );
            }
            let stats = queue.stats();
            assert_eq!(stats.gets_waiting, pending.len());
            assert_eq!(u128::from(stats.bytes_in_flight), used);
            assert_eq!(queue.waiting(), pending.len());
            assert_eq!(u128::from(queue.in_flight()), used);
            assert!(
                used <= u128::from(cap) || active.iter().filter(|(_, cost)| *cost > 0).count() == 1
            );
        }
        assert!(pending.is_empty());
        assert_eq!((queue.waiting(), queue.in_flight()), (0, 0));
        Ok(())
    })
    .size_min(128)
    .run();
}

#[test]
#[expect(
    clippy::cognitive_complexity,
    reason = "The assertions follow one scenario in execution order."
)]
fn arbtest_queue_bidirectional_merge_coalesce_and_stalls() {
    const CAP: u64 = 384;
    const LIMIT: u64 = 352;

    struct Request {
        file: u64,
        bytes: Range<u64>,
        requests: NonZeroU8,
        late: Option<Duration>,
    }

    arbtest::arbtest(|u| {
        let files = u.int_in_range(2..=3)?;
        let base = if u.arbitrary()? { u64::MAX - CAP } else { 0 };
        let fragmented_delivery = u.arbitrary::<bool>()?;
        let pieces = u.int_in_range(260usize..=300)?;
        let abandon = u.choose_index(5)? == 0;
        let timed = u.arbitrary::<bool>()?;
        let racing = u.arbitrary::<bool>()?;
        let mut requests = Vec::new();
        // Start in the middle so the queue must use both indexes.
        for range in [304..313, 0..304, 313..325] {
            requests.push(Request {
                file: 1,
                bytes: base + range.start..base + range.end,
                requests: ONE,
                late: racing.then_some(Duration::from_millis(*u.choose(&[0, 1, 5, 25])?)),
            });
        }
        // Keep the next sender queued across the first recovery window.
        requests.push(Request {
            file: 2,
            bytes: 0..CAP,
            requests: ONE,
            late: None,
        });
        for _ in 0..u.int_in_range(3..=12)? {
            let offset = *u.choose(&[10, 15, 20, 32, 44, 74])?;
            let len = *u.choose(&[0, 5, 9, 12, 30, 49])?;
            requests.push(Request {
                file: u.int_in_range(1..=files)?,
                bytes: base + offset..base + offset + len,
                requests: NonZeroU8::new(u.int_in_range(1..=4)?).unwrap(),
                late: u
                    .choose(&[None, Some(0), Some(1), Some(5), Some(25)])?
                    .map(Duration::from_millis),
            });
        }
        let cancel = u.int_in_range(4..=requests.len() - 1)?;
        let cancel_admitted = u.arbitrary::<bool>()?;
        TestSchedule::once(move || {
            let queue = Arc::new(GetQueue::new(
                NonZeroU64::new(CAP).unwrap(),
                LIMIT,
                true,
                true,
            ));
            let blocker = at_once(&queue, file(1), 0..CAP);
            let timers = Arc::new(Mutex::new(Vec::new()));
            let alarms = Arc::clone(&timers);
            let sleep: Sleep = Arc::new(move |_| {
                let timer = Arc::new(TaskCompletion::new());
                alarms.lock().unwrap().push(Arc::clone(&timer));
                Box::pin(poll_fn(move |cx| timer.poll_result(cx).map(Result::unwrap)))
            });
            let wait = timed.then_some((Duration::from_millis(5), &sleep));
            let mut pending: Vec<_> = requests
                .iter()
                .map(|r| {
                    let bytes = r.bytes.clone();
                    let turn = queue
                        .try_turn(file(r.file), bytes, r.requests, r.late, true, wait)
                        .boxed();
                    let mut turn = Tracked::new(turn);
                    assert!(turn.poll_ready().is_none());
                    (r, turn)
                })
                .collect();
            drop(pending.remove(cancel));
            if timed {
                // Fire two old timers. The second must not freeze the new permit.
                let mut armed = std::mem::take(&mut *timers.lock().unwrap());
                armed.remove(cancel);
                for (timer, (_, turn)) in armed[3..=4].iter().zip(&mut pending[3..=4]) {
                    timer.complete(Ok(()));
                    assert!(turn.poll_ready().is_none());
                }
                assert_eq!((queue.in_flight(), queue.stalled_in_flight()), (325, CAP));
                assert_eq!(queue.stats().bytes_in_flight, 325);
                blocker.0.note_progress();
                assert_eq!(queue.stats().bytes_in_flight, 325 + CAP);
                assert_eq!(
                    (queue.in_flight(), queue.stalled_in_flight()),
                    (325 + CAP, 0)
                );
            }
            drop(blocker);
            let mut first = true;
            while !pending.is_empty() {
                let mut senders = Vec::new();
                let mut members = Vec::new();
                pending.retain_mut(|(req, turn)| {
                    match turn.poll_ready() {
                        None => return true,
                        Some(Ok(GetTurn::Joined(get))) => members.push((*req, get)),
                        Some(Ok(GetTurn::Send {
                            place,
                            joined,
                            late_race,
                        })) => senders.push((*req, place, joined, late_race)),
                        Some(Err(error)) => panic!("{error}"),
                    }
                    false
                });
                // Every admitted turn must leave the wait set on this pass.
                assert_eq!(queue.waiting(), pending.len(), "lost turn wake");
                assert!(!senders.is_empty());
                for (sender, place, mut parts, delay) in senders {
                    let start = parts.start().unwrap_or(sender.bytes.start);
                    let len = sender.bytes.end - start;
                    if first {
                        assert_eq!((start, len), (base, 325));
                        // A ready sleep must yield after a single recovery attempt.
                        let calls = Arc::new(Mutex::new(0));
                        let arms = Arc::clone(&calls);
                        let immediate: Sleep = Arc::new(move |_| {
                            let mut count = arms.lock().unwrap();
                            *count += 1;
                            assert!(*count <= 2);
                            Box::pin(std::future::ready(()))
                        });
                        let wait = Some((Duration::ZERO, &immediate));
                        let extra = queue.turn(file(2), 0..CAP, ONE, true, wait).boxed();
                        let mut extra = Tracked::new(extra);
                        assert!(extra.poll_ready().is_none());
                        extra.wakes.try_recv().expect("timer lost its self-wake");
                        assert_eq!(*calls.lock().unwrap(), 2);
                    }
                    let mut cursor = start;
                    let mut earliest = sender.late;
                    let mut joined = Vec::new();
                    for part in &parts.parts {
                        let index = members
                            .iter()
                            .position(|(_, get)| Arc::ptr_eq(&get.handoff, &part.handoff))
                            .unwrap();
                        let (req, get) = members.swap_remove(index);
                        assert_eq!(
                            (req.file, req.late.is_some()),
                            (sender.file, sender.late.is_some())
                        );
                        assert_eq!((req.requests, sender.requests), (ONE, ONE));
                        assert_eq!(req.bytes, part.bytes);
                        assert_eq!(req.bytes.start, cursor);
                        cursor = req.bytes.end;
                        assert!(len <= LIMIT.min(CAP));
                        earliest = earliest.min(req.late);
                        let mut delivery = Tracked::new(get.bytes().boxed());
                        assert!(delivery.poll_ready().is_none());
                        joined.push((req, delivery));
                    }
                    assert_eq!((cursor, earliest), (sender.bytes.start, delay));
                    let payload = body(len);
                    let mut sent = 0;
                    let mut remainder = Vec::new();
                    let chunks = if first && fragmented_delivery {
                        pieces
                    } else {
                        1
                    };
                    for n in 1..=chunks {
                        let end = if n == chunks { payload.len() } else { n };
                        let mut piece = payload.slice(sent..end);
                        parts.take_front(&mut piece);
                        remainder.extend_from_slice(&piece);
                        sent = end;
                        if first && abandon && n == chunks / 2 {
                            break;
                        }
                    }
                    let validated = !(first && abandon);
                    if validated {
                        parts.hand_all();
                    } else {
                        drop(parts);
                    }
                    drop(place);
                    if first && cancel_admitted {
                        // The next sender owns a full permit before it polls its stored turn.
                        assert_eq!(queue.in_flight(), CAP);
                        pending[0].1.wakes.try_recv().expect("lost sender wake");
                        drop(pending.remove(0));
                    }
                    let suffix = (sender.bytes.start - start) as usize;
                    assert_eq!(remainder, payload[suffix.min(sent)..sent]);
                    for (req, get) in joined {
                        let range =
                            (req.bytes.start - start) as usize..(req.bytes.end - start) as usize;
                        let delivered = get.finish();
                        if !validated {
                            assert!(delivered.is_none());
                        } else {
                            let bytes = delivered.unwrap();
                            if first && fragmented_delivery && range.start == 0 {
                                assert_eq!(bytes.len(), 1);
                            }
                            assert_eq!(concatenated(bytes), payload.slice(range));
                        }
                    }
                    first = false;
                }
                assert!(members.is_empty());
            }
            assert_eq!(
                (
                    queue.in_flight(),
                    queue.stalled_in_flight(),
                    queue.waiting()
                ),
                (0, 0, 0)
            );
        });
        Ok(())
    })
    .size_min(96)
    .budget_ms(150)
    .run();
}
