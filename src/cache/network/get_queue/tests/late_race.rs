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
            assert!(
                !events.iter().flatten().any(|phase| matches!(
                    phase,
                    IoPhase::Finished { .. } | IoPhase::Landed { .. }
                ))
            );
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
