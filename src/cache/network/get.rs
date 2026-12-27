use crate::io::sync::atomic::{AtomicU64, Ordering};
use std::future::Future;
use std::num::NonZeroU8;
use std::ops::Range;
use std::pin::{Pin, pin};
use std::time::Duration;

use super::Network;
use super::RangeReader;
use super::get_queue::{GetPlace, GetTurn, JoinedOutcome, JoinedParts};
use crate::cache::FileVersionId;
use crate::cache::cache_stores::{CacheStoreFetch, FileVersionKey, VersionIdSource};
use crate::cache::io_report::IoReport;
use crate::cache::policy::Io;
use crate::cache::read_output::ReadOutput;
use crate::io::time::Clock;
use bytes::Bytes;
use futures_util::future::{Either, FutureExt, pending, select, select_ok};
use futures_util::stream::{Stream, TryStreamExt};

struct BodyLanding<'c, 'f> {
    place: &'f GetPlace,
    joined: JoinedParts,
    blocks: Box<dyn CacheStoreFetch<'c> + 'c>,
    clock: &'f Clock,
    /// The GET's bytes landed so far, read by the late request as it asks for the rest.
    landed: &'f AtomicU64,
    landing: Duration,
}

impl<'c, 'f> BodyLanding<'c, 'f> {
    fn new(
        place: &'f GetPlace,
        joined: JoinedParts,
        blocks: Box<dyn CacheStoreFetch<'c> + 'c>,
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

    fn into_parts(self) -> (Box<dyn CacheStoreFetch<'c> + 'c>, Duration) {
        (self.blocks, self.landing)
    }

    /// Only the waits race the late request: a piece dropped half landed would leave `landed`
    /// counting bytes the blocks never took.
    async fn land_first<'a, R: RangeReader + 'a, Late>(
        &mut self,
        first: impl Future<Output = Result<(R::Body<'a>, IoReport<'a>), R::Error>>,
        mut late: Pin<&mut impl Future<Output = Late>>,
    ) -> Result<Either<IoReport<'a>, Late>, R::Error> {
        let (answer, report) = match select(pin!(first), late.as_mut()).await {
            Either::Left((first, _)) => first?,
            Either::Right((late, _)) => return Ok(Either::Right(late)),
        };
        let mut pieces = answer;
        let received = async {
            loop {
                match select(pieces.try_next(), late.as_mut()).await {
                    Either::Left((Ok(Some(piece)), _)) => self.land::<R>(piece).await?,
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

    async fn land_rest<R: RangeReader>(
        &mut self,
        bytes: &Range<u64>,
        from: u64,
        rest: Bytes,
    ) -> Result<(), R::Error> {
        let skip = bytes
            .start
            .checked_add(self.landed.load(Ordering::Relaxed))
            .and_then(|landed| landed.checked_sub(from))
            .and_then(|offset| usize::try_from(offset).ok())
            .filter(|&skip| skip <= rest.len())
            .ok_or_else(|| {
                R::wrong_length(format!(
                    "the inner store's body for {bytes:?} landed past late range {from}..{}",
                    bytes.end
                ))
            })?;
        self.land::<R>(rest.slice(skip..)).await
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
    /// Direct reads share the byte cap but have no cache version or merge partners.
    pub(in crate::cache) async fn fetch_uncached<E, S: Stream<Item = Result<Bytes, E>> + Unpin>(
        &self,
        path: &str,
        bytes: Range<u64>,
        get: impl Future<Output = Result<(Range<u64>, S), E>>,
        cache_error: fn(crate::Error) -> E,
        wrong_length: impl Fn(String) -> E,
    ) -> Result<Bytes, E> {
        let waiting = self.clock.now();
        // try_turn ignores the file key when merges are disabled.
        let file = FileVersionKey::new(VersionIdSource::OwnCache, FileVersionId::new(0));
        let GetTurn::Send { place, .. } = self
            .gets
            .try_turn(
                file,
                bytes.clone(),
                NonZeroU8::MIN,
                None,
                false,
                self.wait_timeout.zip(self.sleep.as_ref()),
            )
            .await
            .map_err(cache_error)?
        else {
            unreachable!("an unmergeable GET always sends its own request");
        };
        let sent = self.clock.now();
        let io = Io::Get {
            path: path.as_bytes(),
            bytes,
            racer: 0,
        };
        let mut report = IoReport::start_at(&*self.reads, io, sent, &self.clock);
        let result = async {
            let (range, body) = get.await?;
            report.answered_range(range.clone());
            Self::collect_range(body, range, cache_error, wrong_length, || {
                place.note_progress()
            })
            .await
        }
        .await;
        let received = self.clock.now();
        drop(place);
        match result {
            Ok(bytes) => {
                report.landed(received, Duration::ZERO, sent - waiting);
                Ok(bytes)
            }
            Err(error) => {
                report.failed();
                Err(error)
            }
        }
    }

    async fn collect_range<E>(
        mut body: impl Stream<Item = Result<Bytes, E>> + Unpin,
        range: Range<u64>,
        cache_error: fn(crate::Error) -> E,
        wrong_length: impl Fn(String) -> E,
        progress: impl Fn(),
    ) -> Result<Bytes, E> {
        let mut output = ReadOutput::new(range.clone()).map_err(cache_error)?;
        let mut at = range.start;
        let wrong_length = || {
            wrong_length(format!(
                "the inner store's body for {range:?} held other bytes"
            ))
        };
        while let Some(piece) = body.try_next().await? {
            if piece.len() as u64 > range.end - at {
                return Err(wrong_length());
            }
            if !piece.is_empty() {
                progress();
            }
            output.copy_in(at, &piece);
            at += piece.len() as u64;
        }
        if at != range.end {
            return Err(wrong_length());
        }
        Ok(output
            .into_bytes()
            .expect("an output that lent no buffer is its caller's once filled"))
    }

    pub(in crate::cache) async fn fetch<'c, R: RangeReader>(
        &self,
        reader: &R,
        mut blocks: Box<dyn CacheStoreFetch<'c> + 'c>,
    ) -> Result<(), R::Error> {
        let waiting = self.clock.now();
        let Some((place, joined, late_race)) = self.turn::<R>(&mut *blocks).await? else {
            // Its bytes came with another GET's.
            return blocks.finish().await.map_err(R::cache_error);
        };
        let own = blocks.range();
        let bytes = joined.start().unwrap_or(own.start)..own.end;
        let path = reader.path().as_bytes();
        let sent = self.clock.now();
        let waited = sent - waiting;
        let racers = blocks.race();
        let landed = AtomicU64::new(0);
        let mut body = BodyLanding::new(&place, joined, blocks, &self.clock, &landed);
        // Never answers if there is no late request or it fails: the first goes on alone.
        let late = async {
            let Some((after, sleep)) = late_race.zip(self.sleep.as_ref()) else {
                return pending().await;
            };
            let elapsed = self.clock.now().saturating_sub(sent);
            if elapsed < after {
                sleep(after - elapsed).await;
            }
            let from = bytes.start.saturating_add(landed.load(Ordering::Relaxed));
            let racer = racers.get();
            let rest = from..bytes.end;
            match self
                .late_answer(reader, path, rest, racer, sent, &place)
                .await
            {
                Some(answer) => answer,
                None => pending().await,
            }
        };
        let first = self.first_answer(reader, path, &bytes, racers);
        let report = match body.land_first::<R, _>(first, pin!(late)).await? {
            Either::Left(report) => report,
            // The first request may have landed more since the late one asked.
            Either::Right((from, rest, report)) => {
                if let Err(error) = body.land_rest::<R>(&bytes, from, rest).await {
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
        blocks: &mut dyn CacheStoreFetch<'_>,
    ) -> Result<Option<(GetPlace, JoinedParts, Option<Duration>)>, R::Error> {
        let late_race = self.sleep.as_ref().and(blocks.late_race());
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
        sent: Duration,
        place: &GetPlace,
    ) -> Option<(u64, Bytes, IoReport<'a>)> {
        if rest.is_empty() {
            return None;
        }
        let get = Io::Get {
            path,
            bytes: rest.clone(),
            racer,
        };
        let mut report = IoReport::start_at(&*self.reads, get, sent, &self.clock);
        let answer = match reader.get(rest.clone()).await {
            Ok(answer) => answer,
            Err(_) => {
                report.failed();
                return None;
            }
        };
        report.answered();
        match Self::collect_range(
            answer,
            rest.clone(),
            R::cache_error,
            R::wrong_length,
            || {
                place.note_progress();
            },
        )
        .await
        {
            Ok(body) => Some((rest.start, body, report)),
            Err(_) => {
                report.failed();
                None
            }
        }
    }
}
