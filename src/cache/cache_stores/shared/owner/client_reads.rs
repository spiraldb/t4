use crate::io::sync::Mutex;
use crate::io::sync::atomic::{AtomicU64, Ordering};
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::ops::Range;
use std::rc::Rc;
use std::sync::PoisonError;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{Buf, Bytes};
use futures_util::FutureExt;
use futures_util::future::{AbortHandle, Abortable, LocalBoxFuture, join};
use futures_util::stream::{FuturesUnordered, StreamExt};

use super::session_waker::SessionWaker;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::cache_stores::shared::protocol::{
    ClientFrame, FetchSpec, FrameReader, MAX_OPEN_READS, MOST_READ_BYTES, NextStep, OwnerFrame,
    OwnerRegion, SpanName,
};
use crate::cache::cache_stores::{InProcessRound, RoundEnd};
use crate::cache::policy::{FetchRuns, Io, IoEvent, LocatedRead, ReadIntent, ReadPlan, ReadPolicy};
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::FileVersion;
use crate::cache::storage::{FetchedBlocks, ObjectCache, WaitDeadline};
use crate::io::error::Result;

pub(super) struct ClientReads<'c> {
    cache: &'c ObjectCache,
    region: Option<std::sync::Arc<OwnerRegion>>,
    outbox: Outbox,
    reads: BTreeMap<u64, ReadInbox>,
    heap_output_bytes: std::sync::Arc<AtomicU64>,
    tasks: FuturesUnordered<Abortable<LocalBoxFuture<'c, ()>>>,
}

impl<'c> ClientReads<'c> {
    pub(super) const MAX_OPEN_READS: usize = MAX_OPEN_READS;
    pub(super) const MAX_HEAP_OUTPUT_BYTES: u64 = 32 << 20;

    pub(super) fn new(
        cache: &'c ObjectCache,
        region: Option<std::sync::Arc<OwnerRegion>>,
        session: std::sync::Arc<SessionWaker>,
    ) -> Self {
        Self {
            cache,
            region,
            outbox: Outbox::new(session),
            reads: BTreeMap::new(),
            heap_output_bytes: std::sync::Arc::new(AtomicU64::new(0)),
            tasks: FuturesUnordered::new(),
        }
    }

    pub(super) fn take(&mut self, frame: ClientFrame) -> Result<()> {
        match frame {
            ClientFrame::Hello { .. } => Err(FrameReader::malformed("hello: once admitted")),
            ClientFrame::StartRead {
                call,
                read,
                path,
                e_tag,
                size,
                range,
                intent,
                output,
            } => {
                if self.reads.contains_key(&read) {
                    return Err(FrameReader::malformed("read number: started twice"));
                }
                if self.reads.len() >= Self::MAX_OPEN_READS {
                    return Err(FrameReader::malformed("read count: too many open reads"));
                }
                let (output, heap_lease) = match (output, &self.region) {
                    (Some(span), Some(region)) => {
                        (Some((std::sync::Arc::clone(region), span)), None)
                    }
                    (Some(_), None) => {
                        return Err(FrameReader::malformed("output: a span of no region"));
                    }
                    (None, _) => {
                        let Some(guard) =
                            Self::heap_output_bytes_for(&range, size).and_then(|bytes| {
                                HeapOutputGuard::reserve(
                                    &self.heap_output_bytes,
                                    bytes,
                                    Self::MAX_HEAP_OUTPUT_BYTES,
                                )
                            })
                        else {
                            self.outbox.send(OwnerFrame::Failed { call });
                            let end = std::sync::Arc::new(ReadEnd {
                                read,
                                outbox: self.outbox.clone(),
                            });
                            self.reads.insert(
                                read,
                                ReadInbox {
                                    frames: Rc::default(),
                                    wait_deadline: None,
                                    abort: None,
                                    _end: end,
                                },
                            );
                            return Ok(());
                        };
                        (None, Some(guard))
                    }
                };
                let (abort, registration) = AbortHandle::new_pair();
                let frames = Rc::default();
                let wait_deadline = self
                    .cache
                    .in_flight_wait_timeout()
                    .is_some()
                    .then(|| Rc::new(WaitDeadline::default()));
                let end = std::sync::Arc::new(ReadEnd {
                    read,
                    outbox: self.outbox.clone(),
                });
                let served = ServedRead {
                    cache: self.cache,
                    region: self.region.clone(),
                    outbox: self.outbox.clone(),
                    frames: Rc::clone(&frames),
                    wait_deadline: wait_deadline.clone(),
                    heap_guard: heap_lease,
                    end: std::sync::Arc::clone(&end),
                };
                let start = ReadStart {
                    call,
                    path,
                    e_tag,
                    size,
                    range,
                    intent,
                    output,
                };
                let task = served.serve(start).boxed_local();
                self.tasks.push(Abortable::new(task, registration));
                let inbox = ReadInbox {
                    frames,
                    wait_deadline,
                    abort: Some(abort),
                    _end: end,
                };
                self.reads.insert(read, inbox);
                Ok(())
            }
            ClientFrame::KnownSize { call, path } => {
                let size = self.cache.known_size(&path);
                self.outbox.send(OwnerFrame::KnownSize { call, size });
                Ok(())
            }
            ClientFrame::EndRead { read } => {
                // Ended goes with the last of its inbox, its task and the buffers over its spans.
                let ended = self.reads.remove(&read).ok_or_else(Self::no_read)?;
                if let Some(abort) = ended.abort {
                    abort.abort();
                }
                Ok(())
            }
            ClientFrame::TakeGets { read, .. }
            | ClientFrame::Land { read, .. }
            | ClientFrame::LandStaged { read, .. }
            | ClientFrame::Commit { read, .. }
            | ClientFrame::Abandon { read, .. }
            | ClientFrame::Finish { read, .. } => {
                self.reads
                    .get(&read)
                    .ok_or_else(Self::no_read)?
                    .deliver(frame);
                Ok(())
            }
        }
    }

    pub(super) fn run(&mut self, cx: &mut Context<'_>) {
        if self.cache.in_flight_wait_timeout().is_some() {
            let now = self.cache.clock().now();
            for inbox in self.reads.values() {
                if let Some(deadline) = &inbox.wait_deadline {
                    deadline.wake_if_due(now);
                }
            }
        }
        while let Poll::Ready(Some(_)) = self.tasks.poll_next_unpin(cx) {}
    }

    pub(super) fn next_wait_timeout(&self) -> Option<Duration> {
        self.cache.in_flight_wait_timeout()?;
        let now = self.cache.clock().now();
        self.reads
            .values()
            .filter_map(|inbox| inbox.wait_deadline.as_ref()?.remaining(now))
            .min()
    }

    pub(super) fn take_outgoing(&self) -> Result<Vec<OwnerFrame>> {
        self.outbox.take()
    }

    #[cfg(test)]
    pub(super) fn heap_output_bytes(&self) -> u64 {
        self.heap_output_bytes.load(Ordering::Acquire)
    }

    fn heap_output_bytes_for(range: &Range<u64>, size: u64) -> Option<u64> {
        let end = range.end.min(size);
        let start = range.start.min(end);
        ReadOutput::padded_len(&(start..end)).ok()
    }

    fn no_read() -> crate::io::error::Error {
        FrameReader::malformed("read number: of no read started")
    }
}

/// RAII guard that keeps reserved `output: None` heap budget accounted until the task aborts
/// before allocation or the final `Arc<OutputMemory>` holding the allocation drops (including
/// across threads when a disk read finishes on `t4-io-worker`).
struct HeapOutputGuard {
    used: std::sync::Arc<AtomicU64>,
    bytes: u64,
}

impl HeapOutputGuard {
    fn reserve(used: &std::sync::Arc<AtomicU64>, bytes: u64, limit: u64) -> Option<Self> {
        let mut current = used.load(Ordering::Acquire);
        loop {
            let next = current.checked_add(bytes).filter(|&next| next <= limit)?;
            match used.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    return Some(Self {
                        used: std::sync::Arc::clone(used),
                        bytes,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for HeapOutputGuard {
    fn drop(&mut self) {
        let prev = self.used.fetch_sub(self.bytes, Ordering::AcqRel);
        debug_assert!(prev >= self.bytes, "heap output bytes underflow");
    }
}

struct ReadInbox {
    frames: Rc<RefCell<ReadFrames>>,
    wait_deadline: Option<Rc<WaitDeadline>>,
    abort: Option<AbortHandle>,
    _end: std::sync::Arc<ReadEnd>,
}

impl ReadInbox {
    /// Drops `frame` if the task ended, the read served or failed before the client knew.
    fn deliver(&self, frame: ClientFrame) {
        // The task holds the other handle on its frames as long as it runs.
        if Rc::strong_count(&self.frames) == 1 {
            return;
        }
        let mut frames = self.frames.borrow_mut();
        frames.queued.push_back(frame);
        if let Some(waker) = frames.waker.take() {
            waker.wake();
        }
    }
}

#[derive(Default)]
struct ReadFrames {
    queued: VecDeque<ClientFrame>,
    waker: Option<Waker>,
}

/// Its last holder may be a buffer over the read's spans, dropped by I/O on another thread.
struct ReadEnd {
    read: u64,
    outbox: Outbox,
}

impl Drop for ReadEnd {
    fn drop(&mut self) {
        self.outbox
            .send_waking(OwnerFrame::Ended { read: self.read });
    }
}

/// Queued, as a read's policy hears its reads from disk deep in a poll.
#[derive(Clone)]
struct Outbox {
    frames: std::sync::Arc<Mutex<OutboxFrames>>,
    session: std::sync::Arc<SessionWaker>,
}

#[derive(Default)]
struct OutboxFrames {
    frames: Vec<OwnerFrame>,
    broken: Option<&'static str>,
}

impl Outbox {
    fn new(session: std::sync::Arc<SessionWaker>) -> Self {
        Self {
            frames: std::sync::Arc::default(),
            session,
        }
    }

    fn send(&self, frame: OwnerFrame) {
        self.frames().frames.push(frame);
    }

    fn send_waking(&self, frame: OwnerFrame) {
        self.send(frame);
        self.session.wake_to_send();
    }

    fn break_protocol(&self, frame: &'static str) {
        self.frames().broken.get_or_insert(frame);
    }

    fn take(&self) -> Result<Vec<OwnerFrame>> {
        let mut frames = self.frames();
        match frames.broken {
            Some(frame) => Err(FrameReader::malformed(frame)),
            None => Ok(std::mem::take(&mut frames.frames)),
        }
    }

    fn frames(&self) -> crate::io::sync::MutexGuard<'_, OutboxFrames> {
        self.frames.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// It plans nothing: the storage half never asks it, as the client plans.
struct ForwardedDiskReads {
    outbox: Outbox,
}

impl ReadPolicy for ForwardedDiskReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        FetchRuns::default().plan(read)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if let Io::DiskRead { drive, bytes } = *event.io() {
            self.outbox.send(OwnerFrame::DiskRead {
                drive,
                bytes,
                phase: event.phase(),
            });
        }
    }
}

struct ReadStart {
    call: u64,
    path: Bytes,
    e_tag: String,
    size: u64,
    range: Range<u64>,
    intent: Option<ReadIntent>,
    output: Option<(std::sync::Arc<OwnerRegion>, SpanName)>,
}

#[derive(Clone, Copy)]
enum StepAnswer {
    Started { call: u64, version: FileVersion },
    Next { call: u64 },
    Retry { call: u64 },
}

impl StepAnswer {
    fn call(self) -> u64 {
        match self {
            Self::Started { call, .. } | Self::Next { call } | Self::Retry { call } => call,
        }
    }

    fn with(self, next: NextStep) -> OwnerFrame {
        match self {
            Self::Started { call, version } => OwnerFrame::Started {
                call,
                version,
                next,
            },
            Self::Next { call } => OwnerFrame::Next { call, next },
            Self::Retry { call } => OwnerFrame::Retry { call, next },
        }
    }
}

struct ServedRead<'c> {
    cache: &'c ObjectCache,
    region: Option<std::sync::Arc<OwnerRegion>>,
    outbox: Outbox,
    frames: Rc<RefCell<ReadFrames>>,
    wait_deadline: Option<Rc<WaitDeadline>>,
    heap_guard: Option<HeapOutputGuard>,
    end: std::sync::Arc<ReadEnd>,
}

impl<'c> ServedRead<'c> {
    async fn serve(mut self, start: ReadStart) {
        let ReadStart {
            call,
            path,
            e_tag,
            size,
            range,
            intent,
            output,
        } = start;
        let Ok((file, provisional)) = self.cache.resolve_provisional(&path, Some(&e_tag), size)
        else {
            self.outbox.send(OwnerFrame::Uncacheable { call });
            return;
        };
        // Of a version of any size the client names: planned, its blocks alone would take the
        // owner's memory, then its output more.
        let in_span = output.is_some();
        let end = range.end.min(file.version().size());
        if end - range.start.min(end) > MOST_READ_BYTES {
            match in_span {
                true => self
                    .outbox
                    .break_protocol("output: a span that can't hold it"),
                false => self.outbox.send(OwnerFrame::Failed { call }),
            }
            return;
        }
        let reads = ForwardedDiskReads {
            outbox: self.outbox.clone(),
        };
        let output_span = output.as_ref().map(|&(_, span)| span);
        let started = match output {
            Some((region, span)) => InProcessRound::start_into(
                self.cache,
                &reads,
                file,
                provisional,
                range,
                intent,
                |asked| region.output(span, asked, std::sync::Arc::clone(&self.end)),
            ),
            None => InProcessRound::start_into(
                self.cache,
                &reads,
                file,
                provisional,
                range,
                intent,
                |asked| {
                    let guard = self
                        .heap_guard
                        .take()
                        .expect("output: None StartRead reserves a HeapOutputGuard");
                    ReadOutput::new_with_guard(asked, Box::new(guard))
                },
            ),
        };
        let mut round = match started {
            Ok(round) => round,
            // A span that can't hold the read is the client's mistake: it breaks the protocol.
            Err(_) if in_span => {
                self.outbox
                    .break_protocol("output: a span that can't hold it");
                return;
            }
            Err(_) => {
                self.outbox.send(OwnerFrame::Failed { call });
                return;
            }
        };
        let mut answer = StepAnswer::Started {
            call,
            version: file.version(),
        };
        loop {
            // The client may send the round's finish with its start, before its run is planned.
            let mut finish = None;
            let Some(answer_fetches) = self.plan(&mut round, answer, &mut finish).await else {
                return;
            };
            let (fetches, fetching) = match round.into_fetches() {
                Ok(fetching) => fetching,
                Err(_) => {
                    self.fail(answer_fetches, finish);
                    return;
                }
            };
            let specs = (fetches.iter())
                .map(|blocks| FetchSpec::new(blocks.range(), blocks.race(), blocks.late_race()))
                .collect();
            (self.outbox).send(answer_fetches.with(NextStep::Fetch(specs)));
            let landed = self.land(fetches, finish, output_span);
            let ended = fetching.ended_for_session(self.wait_deadline.as_deref());
            let (landed, ended) = join(landed, ended).await;
            let Some(landed) = landed else {
                return;
            };
            let call = landed.finish;
            if !landed.all_committed {
                self.outbox.send(OwnerFrame::Failed { call });
                return;
            }
            match ended {
                Ok(RoundEnd::Served(read)) => {
                    let served = if !in_span {
                        let bytes = read.into_bytes();
                        OwnerFrame::Served { call, bytes }
                    } else {
                        let asked = read.bytes();
                        match read.filled_in_place() {
                            true => OwnerFrame::ServedInSpan { call, asked },
                            false => OwnerFrame::Served { call, bytes: None },
                        }
                    };
                    self.outbox.send(served);
                    return;
                }
                Ok(RoundEnd::Retry(next)) => {
                    round = next;
                    answer = StepAnswer::Retry { call };
                }
                Err(_) => {
                    self.outbox.send(OwnerFrame::Failed { call });
                    return;
                }
            }
        }
    }

    /// The answer the round's fetches go in: a run's GETs are taken in a call of their own.
    async fn plan(
        &self,
        round: &mut InProcessRound<'_>,
        answer: StepAnswer,
        finish: &mut Option<u64>,
    ) -> Option<StepAnswer> {
        match round.locate() {
            Ok(Some(held)) => {
                self.outbox
                    .send(answer.with(NextStep::Plan(held.run().clone())));
                let (call, plan) = self.run_gets(finish).await?;
                round.take_gets(held, &plan);
                Some(StepAnswer::Next { call })
            }
            Ok(None) => Some(answer),
            Err(_) => {
                self.fail(answer, *finish);
                None
            }
        }
    }

    async fn run_gets(&self, finish: &mut Option<u64>) -> Option<(u64, ReadPlan)> {
        loop {
            match self.next_frame().await {
                ClientFrame::TakeGets { call, plan, .. } => return Some((call, plan)),
                ClientFrame::Finish { call, .. } if finish.is_none() => *finish = Some(call),
                _ => {
                    self.outbox.break_protocol("frame: a run's GETs were due");
                    return None;
                }
            }
        }
    }

    fn fail(&self, answer: StepAnswer, finish: Option<u64>) {
        for call in std::iter::once(answer.call()).chain(finish) {
            self.outbox.send(OwnerFrame::Failed { call });
        }
    }

    /// A piece staged in the read's `output` would land onto itself.
    async fn land(
        &self,
        fetches: Vec<FetchedBlocks<'_>>,
        mut finish: Option<u64>,
        output: Option<SpanName>,
    ) -> Option<Landed> {
        let mut fetches: Vec<_> = fetches.into_iter().map(LandingFetch::Landing).collect();
        let mut all_committed = true;
        while finish.is_none() || fetches.iter().any(LandingFetch::is_open) {
            let frame = self.next_frame().await;
            let landed = match frame {
                ClientFrame::Land { fetch, bytes, .. } => match fetches.get_mut(fetch as usize) {
                    Some(landing) => landing.land(bytes).await,
                    None => Err("fetch number: of no fetch"),
                },
                ClientFrame::LandStaged { fetch, staged, .. } => {
                    match (fetches.get_mut(fetch as usize), &self.region) {
                        _ if output.is_some_and(|output| output.overlaps(staged)) => {
                            Err("staged bytes: in the read's output")
                        }
                        (Some(landing), Some(region)) => landing.land_staged(region, staged).await,
                        (None, _) => Err("fetch number: of no fetch"),
                        (Some(_), None) => Err("staged bytes: in no region"),
                    }
                }
                ClientFrame::Commit { call, fetch, .. } => match fetches.get_mut(fetch as usize) {
                    Some(landing) => match landing.commit().await {
                        Ok(committed) => {
                            all_committed &= committed;
                            let answer = if committed {
                                OwnerFrame::Committed { call }
                            } else {
                                OwnerFrame::Failed { call }
                            };
                            self.outbox.send(answer);
                            Ok(())
                        }
                        Err(misuse) => Err(misuse),
                    },
                    None => Err("fetch number: of no fetch"),
                },
                ClientFrame::Abandon { fetch, .. } => match fetches.get_mut(fetch as usize) {
                    Some(landing) => {
                        all_committed = false;
                        landing.abandon()
                    }
                    None => Err("fetch number: of no fetch"),
                },
                ClientFrame::Finish { call, .. } if finish.is_none() => {
                    finish = Some(call);
                    Ok(())
                }
                _ => Err("frame: a fetch's or the finish was due"),
            };
            if let Err(misuse) = landed {
                self.outbox.break_protocol(misuse);
                return None;
            }
        }
        finish.map(|finish| Landed {
            finish,
            all_committed,
        })
    }

    /// The read's task is dropped if the client ends the read first.
    async fn next_frame(&self) -> ClientFrame {
        poll_fn(|cx| {
            let mut frames = self.frames.borrow_mut();
            match frames.queued.pop_front() {
                Some(frame) => Poll::Ready(frame),
                None => {
                    frames.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

struct Landed {
    finish: u64,
    all_committed: bool,
}

enum LandingFetch<'c> {
    Landing(FetchedBlocks<'c>),
    Overflowed,
    Settled,
}

impl LandingFetch<'_> {
    fn is_open(&self) -> bool {
        !matches!(self, Self::Settled)
    }

    async fn land(&mut self, bytes: impl Buf) -> std::result::Result<(), &'static str> {
        match self {
            Self::Landing(blocks) => {
                if blocks.land(bytes).await.is_err() {
                    *self = Self::Overflowed;
                }
                Ok(())
            }
            Self::Overflowed => Ok(()),
            Self::Settled => Err("land: after its fetch was settled"),
        }
    }

    /// Validates `staged` against `region` and remaining fetch length before copying, and
    /// bounds transient snapshot allocations to at most `BLOCK_SIZE_U64` (1 MiB) per chunk.
    async fn land_staged(
        &mut self,
        region: &OwnerRegion,
        staged: SpanName,
    ) -> std::result::Result<(), &'static str> {
        region
            .ensure_unclaimed(staged)
            .map_err(|_| "staged bytes: unusable span")?;
        let blocks = match self {
            Self::Landing(blocks) => blocks,
            Self::Overflowed => return Ok(()),
            Self::Settled => return Err("land: after its fetch was settled"),
        };
        if staged.len() > blocks.remaining_bytes() {
            *self = Self::Overflowed;
            return Ok(());
        }
        let mut offset = staged.offset();
        let mut left = staged.len();
        while left > 0 {
            let step = left.min(BLOCK_SIZE_U64);
            let piece = region
                .copy_staged(SpanName::new(offset, step))
                .map_err(|_| "staged bytes: unusable span")?;
            if blocks.land(piece).await.is_err() {
                *self = Self::Overflowed;
                return Ok(());
            }
            offset += step;
            left -= step;
        }
        Ok(())
    }

    async fn commit(&mut self) -> std::result::Result<bool, &'static str> {
        match std::mem::replace(self, Self::Settled) {
            Self::Landing(blocks) => Ok(blocks.finish().await.is_ok()),
            Self::Overflowed => Ok(false),
            Self::Settled => Err("commit: after its fetch was settled"),
        }
    }

    fn abandon(&mut self) -> std::result::Result<(), &'static str> {
        match std::mem::replace(self, Self::Settled) {
            Self::Landing(_) | Self::Overflowed => Ok(()),
            Self::Settled => Err("abandon: after its fetch was settled"),
        }
    }
}
