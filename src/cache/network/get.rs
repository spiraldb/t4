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

use super::BodyProgress;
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
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;
use crate::io::time::Clock;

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

    fn into_parts(self) -> (F, Duration) {
        (self.blocks, self.landing)
    }

    /// Only the waits race the late request: a piece dropped half landed would leave `landed`
    /// counting bytes the blocks never took.
    async fn land_first<'a, R: RangeReader + 'a, Late>(
        &mut self,
        bytes: &Range<u64>,
        first: impl Future<Output = Result<(R::Body<'a>, IoReport<'a>), R::Error>>,
        mut late: Pin<&mut impl Future<Output = Late>>,
    ) -> Result<Either<IoReport<'a>, Late>, R::Error> {
        let (answer, report) = match select(pin!(first), late.as_mut()).await {
            Either::Left((first, _)) => first?,
            Either::Right((late, _)) => return Ok(Either::Right(late)),
        };
        let mut pieces = answer;
        let mut remaining = bytes.end - bytes.start;
        let mut progress = BodyProgress::default();
        let received = async {
            loop {
                match select(pieces.try_next(), late.as_mut()).await {
                    Either::Left((Ok(Some(piece)), _)) => {
                        progress
                            .check(&piece)
                            .map_err(|reason| R::wrong_length(reason.into()))?;
                        let len = piece.len() as u64;
                        if len > remaining {
                            let merged = bytes.start != self.blocks.range().start;
                            self.blocks.abort_oversized(merged).await;
                            return Err(R::wrong_length(format!(
                                "the response exceeded {bytes:?}"
                            )));
                        }
                        if len != 0 {
                            self.land::<R>(piece).await?;
                            remaining -= len;
                        }
                    }
                    Either::Left((Ok(None), _)) => return Ok(None),
                    Either::Left((Err(error), _)) => return Err(error),
                    Either::Right((late, _)) => return Ok(Some(late)),
                }
            }
        };
        match received.await {
            Ok(None) => Ok(Either::Left(report)),
            Ok(Some(late)) => Ok(Either::Right(late)),
            Err(error) => {
                report.failed();
                Err(error)
            }
        }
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
        let result = RangeCollector::collect::<R>(answer, range, &place, |output, at, piece| {
            let started = self.clock.now();
            output.copy_in(at, piece);
            landing += self.clock.now() - started;
        })
        .await;
        let received_at = self.clock.now();
        drop(place);
        match result {
            Ok(bytes) => {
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
        let waiting = self.clock.now();
        let Some((place, joined, late_race)) = self.turn::<R>(&mut blocks).await? else {
            // Its bytes came with another GET's.
            return blocks.finish().await.map_err(R::cache_error);
        };
        let own = blocks.range();
        let bytes = joined.start().unwrap_or(own.start)..own.end;
        let path = reader.path().as_bytes();
        let primary_start = self.clock.now();
        let waited = primary_start - waiting;
        let racers = blocks.race();
        let landed = AtomicU64::new(0);
        let mut body = BodyLanding::new(&place, joined, blocks, &self.clock, &landed);
        // Never answers if there is no late request or it fails: the first goes on alone.
        let late = async {
            let Some((after, sleep)) = late_race.zip(self.sleep.as_ref()) else {
                return pending().await;
            };
            let elapsed = self.clock.now().saturating_sub(primary_start);
            if elapsed < after {
                sleep(after - elapsed).await;
            }
            let before = landed.load(Ordering::Relaxed);
            let rest = (bytes.start + before)..bytes.end;
            let Some((body, report)) = self
                .late_answer(reader, path, rest, racers.get(), &place)
                .await
            else {
                return pending().await;
            };
            // Only complete primary pieces advance the count. The collector checked the
            // entire suffix, so the overlap fits in its buffer even if the primary finished.
            let overlap = landed.load(Ordering::Relaxed) - before;
            let Ok(skip) = usize::try_from(overlap) else {
                report.failed();
                return pending().await;
            };
            (body.slice(skip..), report)
        };
        let first = self.first_answer(reader, path, &bytes, racers);
        let report = match body.land_first::<R, _>(&bytes, first, pin!(late)).await? {
            Either::Left(report) => report,
            Either::Right((rest, report)) => {
                if let Err(error) = body.land::<R>(rest).await {
                    report.failed();
                    return Err(error);
                }
                report
            }
        };
        let (blocks, mut landing) = body.into_parts();
        let received_at = self.clock.now();
        // The cap is on bytes in flight: give the place back before caching the blocks.
        drop(place);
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
    ) -> Result<Option<(GetPlace, JoinedParts, Option<Duration>)>, R::Error> {
        let late_race = blocks.late_race().filter(|_| self.sleep.is_some());
        let wait = self.wait_timeout.zip(self.sleep.as_ref());
        let mut allow_merge = true;
        loop {
            match self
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
                .map_err(R::cache_error)?
            {
                GetTurn::Send {
                    place,
                    joined,
                    late_race,
                } => return Ok(Some((place, joined, late_race))),
                GetTurn::Joined(get) => match get.wait_bytes(wait).await {
                    JoinedOutcome::Bytes(pieces) => {
                        for piece in pieces {
                            blocks.land(piece).await.map_err(R::cache_error)?;
                        }
                        return Ok(None);
                    }
                    JoinedOutcome::Abandoned => continue,
                    JoinedOutcome::TimedOut => {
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

    /// Never answers if no bytes are left or the request fails, so the first request wins.
    async fn late_answer<'a, R: RangeReader>(
        &'a self,
        reader: &'a R,
        path: &'a [u8],
        rest: Range<u64>,
        racer: u8,
        place: &GetPlace,
    ) -> Option<(Bytes, IoReport<'a>)> {
        if rest.is_empty() {
            return None;
        }
        let (answer, report) = self.start_racer(reader, path, &rest, racer).await.ok()?;
        match RangeCollector::collect::<R>(answer, rest, place, ReadOutput::copy_in).await {
            Ok(body) => Some((body, report)),
            Err(_) => {
                report.failed();
                None
            }
        }
    }
}
