use std::future::Future;
use std::num::NonZeroU8;
use std::ops::Range;
use std::pin::Pin;
use std::pin::pin;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::Either;
use futures_util::future::FutureExt;
use futures_util::future::pending;
use futures_util::future::select;
use futures_util::future::select_ok;
use futures_util::stream::TryStreamExt;

use super::BodyBounds;
use super::BodyError;
use super::Network;
use super::RangeCollector;
use super::RangeReader;
use super::ReadOutput;
use super::get_queue::GetPlace;
use super::get_queue::GetTurn;
use super::get_queue::JoinedOutcome;
use super::get_queue::JoinedParts;
use crate::cache::cache_stores::CacheStoreFetch;
use crate::cache::io_report::IoReport;
use crate::cache::policy::Io;
use crate::io::sync::atomic::AtomicBool;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;
use crate::io::time::Clock;

enum PrimaryFailure<E> {
    // Only a transport error or short EOF permits an in-flight hedge to supply the rest.
    Recoverable(E),
    Fatal(E),
}

struct BodyLanding<'f, F> {
    place: &'f GetPlace,
    joined: JoinedParts,
    blocks: F,
    clock: &'f Clock,
    /// The GET's bytes landed so far, read by the late request as it asks for the rest.
    landed: &'f AtomicU64,
    landing: Duration,
}

impl<'f, F: CacheStoreFetch> BodyLanding<'f, F> {
    fn new(
        place: &'f GetPlace,
        joined: JoinedParts,
        blocks: F,
        clock: &'f Clock,
        landed: &'f AtomicU64,
    ) -> Self {
        Self {
            place,
            joined,
            blocks,
            clock,
            landed,
            landing: Duration::ZERO,
        }
    }

    fn into_parts(self) -> (F, JoinedParts, Duration) {
        (self.blocks, self.joined, self.landing)
    }

    async fn race<'a, R: RangeReader + 'a>(
        &mut self,
        bytes: &Range<u64>,
        first: impl Future<Output = Result<(R::Body<'a>, IoReport<'a>), R::Error>>,
        late: impl Future<Output = Option<(Bytes, IoReport<'a>, Duration)>>,
        dispatched: &AtomicBool,
        waited: Duration,
    ) -> Result<(IoReport<'a>, Duration, Duration), R::Error> {
        let mut late = pin!(late);
        // A failed hedge cannot win the race. Stop tracking it before the primary resumes.
        let winner = {
            let success = async {
                if let Some(answer) = late.as_mut().await {
                    return answer;
                }
                dispatched.store(false, Ordering::Relaxed);
                pending().await
            };
            self.land_first::<R, _>(bytes, first, pin!(success)).await
        };
        let (rest, report, received_at) = match winner {
            Ok(Either::Left((report, received_at))) => return Ok((report, received_at, waited)),
            Ok(Either::Right(answer)) => answer,
            Err(PrimaryFailure::Recoverable(error)) if dispatched.load(Ordering::Relaxed) => {
                late.await.ok_or(error)?
            }
            Err(PrimaryFailure::Recoverable(error) | PrimaryFailure::Fatal(error)) => {
                return Err(error);
            }
        };
        // The hedge bypasses the queue and pays only for its own suffix and commit.
        self.landing = Duration::ZERO;
        if let Err(error) = self.land::<R>(rest).await {
            report.failed();
            return Err(error);
        }
        Ok((report, received_at, Duration::ZERO))
    }

    /// Only the waits race the late request: a piece dropped half landed would leave `landed`
    /// counting bytes the blocks never took.
    async fn land_first<'a, R: RangeReader + 'a, Late>(
        &mut self,
        bytes: &Range<u64>,
        first: impl Future<Output = Result<(R::Body<'a>, IoReport<'a>), R::Error>>,
        mut late: Pin<&mut impl Future<Output = Late>>,
    ) -> Result<Either<(IoReport<'a>, Duration), Late>, PrimaryFailure<R::Error>> {
        let (mut pieces, report) = match select(pin!(first), late.as_mut()).await {
            Either::Left((first, _)) => first.map_err(PrimaryFailure::Recoverable)?,
            Either::Right((late, _)) => return Ok(Either::Right(late)),
        };
        let mut bounds = BodyBounds::new(bytes);
        let mut received = self.place.received_bytes();
        let failure = loop {
            let piece = match select(pieces.try_next(), late.as_mut()).await {
                Either::Left((Ok(Some(piece)), _)) => piece,
                Either::Left((Ok(None), _)) => match bounds.finish() {
                    Ok(()) => return Ok(Either::Left((report, self.clock.now()))),
                    Err(error) => {
                        break PrimaryFailure::Recoverable(R::wrong_length(error.to_string()));
                    }
                },
                Either::Left((Err(error), _)) => break PrimaryFailure::Recoverable(error),
                Either::Right((late, _)) => return Ok(Either::Right(late)),
            };
            received.record(&piece);
            if let Err(error) = bounds.step(piece.len()) {
                if matches!(error, BodyError::Oversized { .. }) {
                    self.blocks
                        .abort_oversized(self.joined.start().is_some())
                        .await;
                }
                break PrimaryFailure::Fatal(R::wrong_length(error.to_string()));
            }
            if !piece.is_empty()
                && let Err(error) = self.land::<R>(piece).await
            {
                break PrimaryFailure::Fatal(error);
            }
        };
        report.failed();
        Err(failure)
    }

    async fn land<R: RangeReader>(&mut self, mut piece: Bytes) -> Result<(), R::Error> {
        let started = self.clock.now();
        let len = piece.len() as u64;
        if len > 0 {
            self.place.note_progress();
        }
        self.joined.take_front(&mut piece);
        if !piece.is_empty() {
            self.blocks.land(piece).await.map_err(R::cache_error)?;
        }
        self.landing += self.clock.now() - started;
        self.landed.fetch_add(len, Ordering::Relaxed);
        Ok(())
    }
}

impl Network {
    pub(in crate::cache) async fn fetch_direct<R: RangeReader>(
        &self,
        reader: &R,
        range: Range<u64>,
    ) -> Result<Bytes, R::Error> {
        let waiting = self.clock.now();
        let wait = self.wait_timeout.zip(self.sleep.as_ref());
        let place = self
            .gets
            .take_direct(range.clone(), wait)
            .await
            .map_err(R::cache_error)?;
        let waited = self.clock.now() - waiting;
        let (answer, report) = self
            .first_answer(reader, reader.path().as_bytes(), &range, NonZeroU8::MIN)
            .await?;
        let mut landing = Duration::ZERO;
        let result = RangeCollector::collect::<R>(
            answer,
            range,
            &place,
            &self.clock,
            |output, at, piece| {
                let started = self.clock.now();
                output.copy_in(at, piece);
                landing += self.clock.now() - started;
            },
        )
        .await;
        drop(place);
        match result {
            Ok((bytes, received_at)) => {
                report.landed(received_at, landing, waited);
                Ok(bytes)
            }
            Err(error) => {
                report.failed();
                Err(error)
            }
        }
    }

    pub(in crate::cache) async fn fetch<R: RangeReader>(
        &self,
        reader: &R,
        mut blocks: impl CacheStoreFetch,
    ) -> Result<(), R::Error> {
        let Some((place, joined, late_race, waited)) = self.turn::<R>(&mut blocks).await? else {
            // Its bytes came with another GET's.
            return blocks.finish().await.map_err(R::cache_error);
        };
        let own = blocks.range();
        let (bytes, late_race) = match joined.start() {
            Some(start) => (
                start..own.end,
                late_race.map(|min| self.reads.merged_late_race(own.end - start, min)),
            ),
            None => (own, late_race),
        };
        let path = reader.path().as_bytes();
        let primary_start = self.clock.now();
        let racers = blocks.race();
        let landed = AtomicU64::new(0);
        let mut body = BodyLanding::new(&place, joined, blocks, &self.clock, &landed);
        let dispatched = AtomicBool::new(false);
        let late = async {
            let (after, sleep) = late_race.zip(self.sleep.as_ref())?;
            let elapsed = self.clock.now().saturating_sub(primary_start);
            if elapsed < after {
                sleep(after - elapsed).await;
            }
            let before = landed.load(Ordering::Relaxed);
            let rest = (bytes.start + before)..bytes.end;
            if rest.is_empty() {
                return None;
            }
            dispatched.store(true, Ordering::Relaxed);
            let (body, report, received_at) = self
                .late_answer(reader, path, rest, racers.get(), &place)
                .await?;
            // Only complete primary pieces advance the count. The collector checked the
            // entire suffix, so the overlap fits in its buffer even if the primary finished.
            let overlap = landed.load(Ordering::Relaxed) - before;
            let Ok(skip) = usize::try_from(overlap) else {
                report.failed();
                return None;
            };
            Some((body.slice(skip..), report, received_at))
        };
        let first = self.first_answer(reader, path, &bytes, racers);
        let (report, received_at, waited) = body
            .race::<R>(&bytes, first, late, &dispatched, waited)
            .await?;
        let (blocks, joined, mut landing) = body.into_parts();
        // The byte cap covers the transfer only.
        drop(place);
        // EOF validates every slice. Each reader can now commit independently.
        joined.hand_all();
        let finish_started = self.clock.now();
        if let Err(error) = blocks.finish().await.map_err(R::cache_error) {
            report.failed();
            return Err(error);
        }
        landing += self.clock.now().saturating_sub(finish_started);
        report.landed(received_at, landing, waited);
        Ok(())
    }

    async fn turn<R: RangeReader>(
        &self,
        blocks: &mut impl CacheStoreFetch,
    ) -> Result<Option<(GetPlace, JoinedParts, Option<Duration>, Duration)>, R::Error> {
        let late_race = blocks.late_race().filter(|_| self.sleep.is_some());
        let wait = self.wait_timeout.zip(self.sleep.as_ref());
        let mut allow_merge = true;
        let mut waited = Duration::ZERO;
        loop {
            let turn_start = self.clock.now();
            let turn = self
                .gets
                .try_turn(
                    blocks.file(),
                    blocks.range(),
                    blocks.race(),
                    late_race,
                    allow_merge,
                    wait,
                )
                .await
                .map_err(R::cache_error)?;
            waited += self.clock.now().saturating_sub(turn_start);
            match turn {
                GetTurn::Send {
                    place,
                    joined,
                    late_race,
                } => return Ok(Some((place, joined, late_race, waited))),
                GetTurn::Joined(get) => match get.wait_bytes(wait).await {
                    JoinedOutcome::Bytes(pieces) => {
                        for piece in pieces {
                            blocks.land(piece).await.map_err(R::cache_error)?;
                        }
                        return Ok(None);
                    }
                    JoinedOutcome::Abandoned | JoinedOutcome::TimedOut => {
                        allow_merge = false;
                        continue;
                    }
                },
            }
        }
    }

    fn start_racer<'a, R: RangeReader>(
        &'a self,
        reader: &'a R,
        path: &'a [u8],
        bytes: &Range<u64>,
        racer: u8,
    ) -> impl Future<Output = Result<(R::Body<'a>, IoReport<'a>), R::Error>> + Send + 'a {
        let get = Io::Get {
            path,
            bytes: bytes.clone(),
            racer,
        };
        let mut report = IoReport::start(&*self.reads, get, &self.clock);
        self.gets.start_get();
        let get = reader.get(bytes.clone());
        async move {
            match get.await {
                Ok(answer) => {
                    report.answered();
                    Ok((answer, report))
                }
                Err(error) => {
                    report.failed();
                    Err(error)
                }
            }
        }
    }

    async fn first_answer<'a, R: RangeReader>(
        &'a self,
        reader: &'a R,
        path: &'a [u8],
        bytes: &Range<u64>,
        racers: NonZeroU8,
    ) -> Result<(R::Body<'a>, IoReport<'a>), R::Error> {
        if racers.get() == 1 {
            return self.start_racer(reader, path, bytes, 0).await;
        }
        let racers =
            (0..racers.get()).map(|racer| self.start_racer(reader, path, bytes, racer).boxed());
        let (first, _losers) = select_ok(racers).await?;
        Ok(first)
    }

    async fn late_answer<'a, R: RangeReader>(
        &'a self,
        reader: &'a R,
        path: &'a [u8],
        rest: Range<u64>,
        racer: u8,
        place: &GetPlace,
    ) -> Option<(Bytes, IoReport<'a>, Duration)> {
        let (answer, report) = self.start_racer(reader, path, &rest, racer).await.ok()?;
        match RangeCollector::collect::<R>(answer, rest, place, &self.clock, ReadOutput::copy_in)
            .await
        {
            Ok((body, received_at)) => Some((body, report, received_at)),
            Err(_) => {
                report.failed();
                None
            }
        }
    }
}
