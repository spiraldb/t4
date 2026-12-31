#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::task::Context;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use futures_util::task::noop_waker_ref;

use super::*;
use crate::cache::FileVersionId;
use crate::cache::cache_stores::VersionIdSource;
#[cfg(not(any(feature = "shuttle", loom)))]
use crate::cache::network::Network;
#[cfg(not(any(feature = "shuttle", loom)))]
use crate::cache::policy::FetchRuns;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::mpsc;
use crate::io::sync::thread;
use crate::io::test_schedule::TestSchedule;
use crate::io::time::Clock;

const MIB: u64 = 1 << 20;
pub(super) const ONE: NonZeroU8 = NonZeroU8::MIN;

fn queue(most: u64, merged_up_to: u64) -> Arc<GetQueue> {
    Arc::new(GetQueue::new(
        NonZeroU64::new(most).unwrap(),
        merged_up_to,
        false,
        Clock::default().is_simulated(),
    ))
}

fn tracked_queue(most: u64, merged_up_to: u64) -> Arc<GetQueue> {
    Arc::new(GetQueue::new(
        NonZeroU64::new(most).unwrap(),
        merged_up_to,
        true,
        Clock::default().is_simulated(),
    ))
}

pub(super) fn file(number: u64) -> FileVersionKey {
    FileVersionKey::new(VersionIdSource::OwnCache, FileVersionId::new(number))
}

#[cfg(unix)]
pub(super) fn owner(connection: u64) -> FileVersionKey {
    FileVersionKey::new(VersionIdSource::Owner { connection }, FileVersionId::new(1))
}

fn polled<T>(waiting: &mut BoxFuture<'_, T>) -> Option<T> {
    match waiting
        .as_mut()
        .poll(&mut Context::from_waker(noop_waker_ref()))
    {
        Poll::Ready(turn) => Some(turn),
        Poll::Pending => None,
    }
}

fn sent(turn: GetTurn) -> (GetPlace, JoinedParts) {
    match turn {
        GetTurn::Send { place, joined, .. } => (place, joined),
        GetTurn::Joined(_) => panic!("joined another GET"),
    }
}

pub(super) fn joined(turn: GetTurn) -> JoinedGet {
    match turn {
        GetTurn::Joined(get) => get,
        GetTurn::Send { .. } => panic!("sent its own GET"),
    }
}

pub(super) fn at_once(
    queue: &Arc<GetQueue>,
    file: FileVersionKey,
    bytes: Range<u64>,
) -> (GetPlace, JoinedParts) {
    sent(
        queue
            .turn(file, bytes, ONE, true, None)
            .now_or_never()
            .expect("room free"),
    )
}

pub(super) fn body(len: u64) -> Bytes {
    (0..len)
        .map(|at| (at % 251) as u8)
        .collect::<Vec<_>>()
        .into()
}

pub(super) fn concatenated(pieces: Vec<Bytes>) -> Bytes {
    pieces.concat().into()
}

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

mod late_race {
    use std::future::pending;

    use super::*;
    use crate::cache::cache_stores::CacheStoreFetch;
    use crate::cache::network::Network;
    use crate::cache::network::RangeReader;
    use crate::cache::policy::BlockSource;
    use crate::cache::policy::FetchRuns;
    use crate::cache::policy::Io;
    use crate::cache::policy::IoEvent;
    use crate::cache::policy::IoPhase;
    use crate::cache::policy::LocatedRead;
    use crate::cache::policy::PlannedGet;
    use crate::cache::policy::RaceStragglers;
    use crate::cache::policy::ReadPlan;
    use crate::cache::policy::ReadPolicy;
    use crate::io::test_schedule::TestSchedule;
    use crate::io::time::Clock;

    // Keep the first request pending so the network must arm its late timer.
    #[derive(Default)]
    struct PendingReader(Mutex<Vec<Range<u64>>>);

    impl RangeReader for PendingReader {
        type Error = crate::Error;
        type Body<'a> = futures_util::stream::Empty<crate::Result<Bytes>>;

        fn path(&self) -> &str {
            "f"
        }

        async fn get(&self, range: Range<u64>) -> crate::Result<Self::Body<'_>> {
            self.0.lock().unwrap().push(range);
            pending().await
        }

        fn cache_error(error: crate::Error) -> crate::Error {
            error
        }
        fn wrong_length(message: String) -> crate::Error {
            panic!("{message}")
        }
    }

    struct Fetch(PlannedGet);

    impl CacheStoreFetch for Fetch {
        fn range(&self) -> Range<u64> {
            let blocks = self.0.blocks();
            u64::from(blocks.start) * MIB..u64::from(blocks.end) * MIB
        }

        fn file(&self) -> FileVersionKey {
            file(1)
        }
        fn race(&self) -> NonZeroU8 {
            self.0.race()
        }
        fn late_race(&self) -> Option<Duration> {
            self.0.late_race()
        }
        async fn land(&mut self, bytes: Bytes) -> crate::Result<()> {
            let range = self.range();
            assert_eq!(bytes.len() as u64, range.end - range.start);
            Ok(())
        }
        async fn finish(self) -> crate::Result<()> {
            Ok(())
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum PrimaryEnd {
        HeaderError,
        BodyError,
        Empty,
        Short,
        Oversized,
        Pending,
    }

    struct FetchScenario {
        end: PrimaryEnd,
        primary: TaskCompletion<()>,
        hedge: TaskCompletion<()>,
        requests: AtomicUsize,
        events: Mutex<[Vec<IoPhase>; 2]>,
        received: Mutex<Vec<u8>>,
        clock: Clock,
    }

    impl RangeReader for FetchScenario {
        type Error = String;
        type Body<'a> = futures_util::stream::BoxStream<'a, Result<Bytes, String>>;

        fn path(&self) -> &str {
            "scenario"
        }

        async fn get(&self, range: Range<u64>) -> Result<Self::Body<'_>, String> {
            use futures_util::StreamExt;
            use futures_util::stream;

            if self.requests.fetch_add(1, Ordering::Relaxed) != 0 {
                let rest = match self.end {
                    PrimaryEnd::HeaderError | PrimaryEnd::Empty => "abcd",
                    _ => "cd",
                };
                assert_eq!(range, (4 - rest.len() as u64)..4);
                poll_fn(|cx| self.hedge.poll_result(cx))
                    .await
                    .map_err(Self::cache_error)?;
                return Ok(stream::iter([Ok(Bytes::from_static(rest.as_bytes()))]).boxed());
            }
            assert_eq!(range, 0..4);
            if matches!(self.end, PrimaryEnd::HeaderError) {
                poll_fn(|cx| self.primary.poll_result(cx)).await.unwrap();
                return Err("primary".into());
            }
            let prefix =
                (!matches!(self.end, PrimaryEnd::Empty)).then_some(Ok(Bytes::from_static(b"ab")));
            let tail = stream::poll_fn(|cx| {
                self.primary.poll_result(cx).map(|done| {
                    done.unwrap();
                    match self.end {
                        PrimaryEnd::BodyError => Some(Err("primary".into())),
                        PrimaryEnd::Oversized => Some(Ok(Bytes::from_static(b"cde"))),
                        PrimaryEnd::Short | PrimaryEnd::Empty => None,
                        _ => unreachable!(),
                    }
                })
            });
            Ok(stream::iter(prefix).chain(tail).boxed())
        }

        fn cache_error(error: crate::Error) -> String {
            error.to_string()
        }

        fn wrong_length(message: String) -> String {
            message
        }
    }

    impl ReadPolicy for FetchScenario {
        fn plan(&self, _: &LocatedRead<'_>) -> ReadPlan {
            unreachable!()
        }

        fn on_io(&self, event: &IoEvent<'_>) {
            let Io::Get { racer, .. } = event.io() else {
                unreachable!()
            };
            self.events.lock().unwrap()[usize::from(*racer)].push(event.phase());
        }
    }

    impl CacheStoreFetch for &FetchScenario {
        fn range(&self) -> Range<u64> {
            0..4
        }
        fn file(&self) -> FileVersionKey {
            file(1)
        }
        fn race(&self) -> NonZeroU8 {
            ONE
        }
        fn late_race(&self) -> Option<Duration> {
            Some(Duration::MAX)
        }

        async fn land(&mut self, bytes: Bytes) -> crate::Result<()> {
            #[cfg(all(unix, feature = "shuttle"))]
            self.clock.advance(Duration::from_millis(
                if self.received.lock().unwrap().is_empty() {
                    10
                } else {
                    2
                },
            ));
            self.received.lock().unwrap().extend_from_slice(&bytes);
            Ok(())
        }

        // As for a disconnected owner, finish alone cannot detect a short response.
        async fn finish(self) -> crate::Result<()> {
            #[cfg(all(unix, feature = "shuttle"))]
            self.clock.advance(Duration::from_millis(1));
            Ok(())
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Hedge {
        Asleep,
        FailedFirst,
        FailedLast,
        Healthy,
    }

    #[test]
    fn only_a_dispatched_hedge_can_rescue_a_failed_primary() {
        use Hedge::*;
        use PrimaryEnd::*;
        TestSchedule::once(|| {
            for end in [HeaderError, BodyError, Empty, Short] {
                for hedge in [Asleep, FailedFirst, FailedLast, Healthy] {
                    FetchScenario::check(end, hedge);
                }
            }
            FetchScenario::check(Oversized, Healthy);
            FetchScenario::check(Pending, Healthy);
        });
    }

    impl FetchScenario {
        fn check(end: PrimaryEnd, hedge: Hedge) {
            let scenario = Arc::new(Self {
                end,
                primary: TaskCompletion::new(),
                hedge: TaskCompletion::new(),
                requests: AtomicUsize::new(0),
                events: Mutex::default(),
                received: Mutex::default(),
                clock: Clock::default(),
            });
            let sleep: Sleep = Arc::new(move |_| {
                if matches!(hedge, Hedge::Asleep) {
                    pending().boxed()
                } else {
                    std::future::ready(()).boxed()
                }
            });
            let network = Network::new(
                Arc::<Self>::clone(&scenario),
                NonZeroU64::new(4).unwrap(),
                0,
                Some(sleep),
                None,
                scenario.clock.clone(),
            );
            let busy = at_once(&network.gets, file(2), 0..4);
            let mut fetch = network.fetch(&*scenario, &*scenario).boxed();
            assert!(polled(&mut fetch).is_none());
            #[cfg(all(unix, feature = "shuttle"))]
            scenario.clock.advance(Duration::from_millis(20));
            drop(busy);
            if matches!(hedge, Hedge::FailedFirst) {
                scenario.hedge.complete(Err(crate::Error::Busy));
            }
            assert!(polled(&mut fetch).is_none());
            let asleep = matches!(hedge, Hedge::Asleep);
            assert_eq!(
                scenario.requests.load(Ordering::Relaxed),
                if asleep { 1 } else { 2 }
            );
            if !matches!(end, PrimaryEnd::Pending) {
                scenario.primary.complete(Ok(()));
            }
            if !matches!(end, PrimaryEnd::Oversized)
                && matches!(hedge, Hedge::Healthy | Hedge::FailedLast)
            {
                assert!(polled(&mut fetch).is_none(), "{end:?} lost the hedge");
                scenario.hedge.complete(if matches!(hedge, Hedge::Healthy) {
                    Ok(())
                } else {
                    Err(crate::Error::Busy)
                });
            }
            let result = polled(&mut fetch).expect("the fetch must terminate");
            scenario.check_outcome(hedge, result);
        }

        fn check_outcome(&self, hedge: Hedge, result: Result<(), String>) {
            let end = self.end;
            let events = self.events.lock().unwrap();
            let [primary, late] = &*events;
            if matches!(end, PrimaryEnd::Pending) {
                assert!(matches!(primary.last(), Some(IoPhase::Cancelled { .. })));
            } else {
                assert!(matches!(primary.last(), Some(IoPhase::Failed { .. })));
            }
            if matches!(hedge, Hedge::Healthy) && !matches!(end, PrimaryEnd::Oversized) {
                result.unwrap();
                assert_eq!(*self.received.lock().unwrap(), b"abcd");
                let Some(IoPhase::Landed {
                    after,
                    landing,
                    waited,
                    ..
                }) = late.last()
                else {
                    panic!("{events:?}")
                };
                assert_eq!(*waited, Duration::ZERO);
                assert!(landing <= after);
                #[cfg(all(unix, feature = "shuttle"))]
                if matches!(
                    end,
                    PrimaryEnd::Pending | PrimaryEnd::BodyError | PrimaryEnd::Short
                ) {
                    assert_eq!(*landing, Duration::from_millis(3));
                }
            } else {
                let error = result.unwrap_err();
                match end {
                    PrimaryEnd::Empty | PrimaryEnd::Short => {
                        assert!(error.ends_with("bytes short"))
                    }
                    PrimaryEnd::Oversized => assert!(error.contains("only 2 left")),
                    _ => assert_eq!(error, "primary"),
                }
                assert!(!events.iter().flatten().any(|phase| matches!(
                    phase,
                    IoPhase::Finished { .. } | IoPhase::Landed { .. }
                )));
            }
        }
    }

    fn check_pair(low: PlannedGet, high: PlannedGet, timed: bool) {
        for high_first in [false, true] {
            let delays = Arc::new(Mutex::new(Vec::new()));
            let armed = Arc::clone(&delays);
            let sleep: Sleep = Arc::new(move |delay| {
                armed.lock().unwrap().push(delay);
                pending().boxed()
            });
            let network = Network::new(
                Arc::new(FetchRuns::default()),
                NonZeroU64::new(2 * MIB).unwrap(),
                2 * MIB,
                timed.then_some(sleep),
                None,
                Clock::default(),
            );
            let reader = PendingReader::default();
            let blocker = at_once(&network.gets, file(2), 0..2 * MIB);
            let fetch = |get| network.fetch(&reader, Fetch(get)).boxed();
            let mut lower = fetch(low.clone());
            let mut upper = fetch(high.clone());
            let order = if high_first {
                [&mut upper, &mut lower]
            } else {
                [&mut lower, &mut upper]
            };
            for waiter in order {
                assert!(polled(waiter).is_none());
            }
            drop(blocker);
            let before = network.clock.now();
            assert!(polled(&mut lower).is_none());
            assert!(polled(&mut upper).is_none());
            let elapsed = network.clock.now() - before;
            let mut requests = reader.0.lock().unwrap();
            let expected = [low.late_race(), high.late_race()]
                .into_iter()
                .flatten()
                .min()
                .filter(|_| timed);
            match (expected, delays.lock().unwrap().as_slice()) {
                (None, []) => {}
                (Some(after), [delay]) => {
                    assert!((after.saturating_sub(elapsed)..=after).contains(delay));
                }
                // A preemption can consume the entire delay before the first timer poll.
                (Some(after), []) if elapsed >= after => {
                    let sent = requests.len();
                    requests.dedup();
                    assert_eq!(sent, requests.len() + 1, "one immediate retry");
                }
                pair => panic!("unexpected late timer {pair:?}"),
            }
            if timed && low.late_race().is_some() != high.late_race().is_some() {
                assert_eq!(*requests, [0..MIB, MIB..2 * MIB]);
            } else {
                assert_eq!(requests.as_slice(), std::slice::from_ref(&(0..2 * MIB)));
            }
        }
    }

    #[test]
    fn adjacent_gets_share_the_earliest_timer_only_if_both_race() {
        TestSchedule::once(|| {
            let soon = Duration::from_millis(5);
            let later = Duration::from_millis(50);
            let low = PlannedGet::once(0..1);
            let high = PlannedGet::once(1..2);
            for timed in [true, false] {
                for (a, b) in [(soon, soon), (soon, later), (later, soon)] {
                    check_pair(
                        low.clone().with_late_race(a),
                        high.clone().with_late_race(b),
                        timed,
                    );
                }
                check_pair(low.clone().with_late_race(soon), high.clone(), timed);
                check_pair(low.clone(), high.clone().with_late_race(soon), timed);
            }
        });
    }

    #[cfg(all(unix, feature = "shuttle"))]
    #[test]
    fn repeated_hedge_wins_exclude_the_primary_delay_from_the_next_trigger() {
        use futures_util::stream::BoxStream;
        use futures_util::stream::{self};

        use crate::io::time::Clock;

        const SIZE: u64 = 4 * MIB;
        const TTFB: Duration = Duration::from_millis(10);
        const BODY: Duration = Duration::from_millis(20);

        struct StalledPrimary {
            clock: Clock,
            requests: AtomicUsize,
            data: Bytes,
        }

        impl RangeReader for StalledPrimary {
            type Error = crate::Error;
            type Body<'a> = BoxStream<'a, crate::Result<Bytes>>;

            fn path(&self) -> &str {
                "f"
            }

            async fn get(&self, range: Range<u64>) -> crate::Result<Self::Body<'_>> {
                assert_eq!(range, 0..SIZE);
                self.clock.advance(TTFB);
                let request = self.requests.fetch_add(1, Ordering::Relaxed);
                if request.is_multiple_of(2) {
                    return Ok(Box::pin(stream::pending()));
                }
                Ok(Box::pin(stream::once(async {
                    self.clock.advance(BODY);
                    Ok(self.data.clone())
                })))
            }

            fn cache_error(error: crate::Error) -> crate::Error {
                error
            }

            fn wrong_length(message: String) -> crate::Error {
                panic!("{message}")
            }
        }

        TestSchedule::once(|| {
            let reader = StalledPrimary {
                clock: Clock::default(),
                requests: AtomicUsize::new(0),
                data: Bytes::from(vec![3; SIZE as usize]),
            };
            let timer = reader.clock.clone();
            let policy = Arc::new(RaceStragglers::default());
            let network = Network::new(
                Arc::<RaceStragglers>::clone(&policy),
                NonZeroU64::new(SIZE).unwrap(),
                SIZE,
                Some(Arc::new(move |delay| {
                    timer.advance(delay);
                    std::future::ready(()).boxed()
                })),
                None,
                reader.clock.clone(),
            );
            let read = LocatedRead::new(b"f", SIZE, 0..SIZE, None, 0, &[BlockSource::Remote; 4]);
            for i in 0..2 * RaceStragglers::HEARD {
                let get = policy.plan(&read).gets()[0].clone();
                let start = reader.clock.now();
                network
                    .fetch(&reader, Fetch(get))
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                let trigger = reader.clock.now() - start - TTFB - BODY;
                let expected = if i < RaceStragglers::HEARD {
                    RaceStragglers::START
                } else {
                    TTFB + BODY
                };
                assert_eq!(trigger, expected, "hedge {i}");
            }
            assert_eq!(
                reader.requests.load(Ordering::Relaxed),
                4 * RaceStragglers::HEARD
            );
            assert_eq!(policy.trigger_for(0), TTFB);
        });
    }

    #[test]
    fn adjacent_plans_still_merge_after_a_p90_change() {
        TestSchedule::once(|| {
            let policy = RaceStragglers::default();
            let learn = |us| {
                let total = Duration::from_micros(us);
                policy.on_io(&IoEvent::new(
                    Io::Get {
                        path: b"f",
                        bytes: 0..MIB,
                        racer: 0,
                    },
                    IoPhase::Landed {
                        answered: Duration::ZERO,
                        received: total,
                        landing: Duration::ZERO,
                        after: total,
                        waited: Duration::ZERO,
                    },
                ))
            };
            let plan = |block: u32| {
                let start = u64::from(block) * MIB;
                let read = LocatedRead::new(
                    b"f",
                    2 * MIB,
                    start..start + MIB,
                    None,
                    block,
                    &[BlockSource::Remote],
                );
                policy.plan(&read).gets()[0].clone()
            };
            for _ in 0..RaceStragglers::HEARD {
                learn(61_203);
            }
            let low = plan(0);
            for _ in 0..7 {
                learn(61_940);
            }
            let high = plan(1);
            assert_eq!(low.late_race(), Some(Duration::from_micros(61_203)));
            assert_eq!(high.late_race(), Some(Duration::from_micros(61_940)));
            check_pair(low, high, true);
        });
    }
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

pub(super) struct SignalWaker(mpsc::Sender<()>);

impl SignalWaker {
    pub(super) fn channel() -> (Waker, mpsc::Receiver<()>) {
        let (tx, rx) = mpsc::channel();
        (Waker::from(Arc::new(Self(tx))), rx)
    }
}

impl std::task::Wake for SignalWaker {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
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

#[cfg(not(any(feature = "shuttle", loom)))]
mod joined_wakes {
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
