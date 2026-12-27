use crate::io::sync::Mutex;
use crate::io::sync::atomic::{AtomicU64, Ordering};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::{Future, poll_fn};
use std::ops::Range;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::PoisonError;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{Buf, Bytes};
use futures_util::FutureExt;
use futures_util::future::{LocalBoxFuture, try_join};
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
use crate::cache::storage::{
    FetchedBlocks, FileVersion, ObjectCache, PathRetirement, PathTable, WaitDeadline,
};
use crate::io::error::Result;
use crate::io::waker_relay::WakerRelay;

pub(super) struct ClientReads<'c> {
    cache: &'c ObjectCache,
    region: Option<std::sync::Arc<OwnerRegion>>,
    outbox: Outbox,
    reads: BTreeMap<u64, ReadInbox<'c>>,
    heap_output_bytes: std::sync::Arc<AtomicU64>,
    queued_inbox: Rc<Cell<(usize, u64)>>,
    tasks: FuturesUnordered<ReadTask<'c>>,
}

impl<'c> ClientReads<'c> {
    pub(super) const MAX_OPEN_READS: usize = MAX_OPEN_READS;
    pub(super) const MAX_HEAP_OUTPUT_BYTES: u64 = 32 << 20;
    pub(super) const MAX_QUEUED_INBOX_FRAMES: usize = 4096;
    pub(super) const MAX_QUEUED_INBOX_BYTES: u64 = 32 << 20;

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
            queued_inbox: Rc::new(Cell::new((0, 0))),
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
                if output.is_some() && self.region.is_none() {
                    return Err(FrameReader::malformed("output: a span of no region"));
                }
                if PathTable::cacheable(&path, Some(&e_tag), size).is_err() {
                    self.refuse(read, OwnerFrame::Uncacheable { call });
                    return Ok(());
                }
                let (output, heap_lease) = match output {
                    Some(span) => {
                        let region = self.region.as_ref().expect("checked region presence");
                        (Some((std::sync::Arc::clone(region), span)), None)
                    }
                    None => {
                        let Some(guard) =
                            Self::heap_output_bytes_for(&range, size).and_then(|bytes| {
                                HeapOutputGuard::reserve(
                                    &self.heap_output_bytes,
                                    bytes,
                                    Self::MAX_HEAP_OUTPUT_BYTES,
                                )
                            })
                        else {
                            self.refuse(read, OwnerFrame::Failed { call });
                            return Ok(());
                        };
                        (None, Some(guard))
                    }
                };
                let frames = Rc::new(RefCell::new(ReadFrames {
                    start: Some(ReadStart {
                        call,
                        path,
                        e_tag,
                        size,
                        range,
                        intent,
                        output,
                        retired: false,
                    }),
                    ..ReadFrames::default()
                }));
                let wait_deadline = self.cache.new_wait_deadline().map(Rc::new);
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
                let slot = Rc::new(RefCell::new(ReadTaskSlot {
                    future: Some(served.serve().boxed_local()),
                    waker: None,
                    inline_waker: None,
                }));
                self.tasks.push(ReadTask(Rc::clone(&slot)));
                let inbox = ReadInbox {
                    frames,
                    queued_inbox: Rc::clone(&self.queued_inbox),
                    wait_deadline,
                    task: Some(slot),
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
            ClientFrame::ForgetPath { path, scope } => {
                if path.len() > PathTable::MAX_PATH_LEN || !scope.within_bounds() {
                    return Err(FrameReader::malformed(
                        "forget path: past path table bounds",
                    ));
                }
                self.retire_starts(Some(&path), scope.as_ref());
                self.cache.forget_path(&path, scope.as_ref());
                Ok(())
            }
            ClientFrame::ForgetAllPaths => {
                self.retire_starts(None, PathRetirement::All);
                self.cache.forget_all_paths();
                Ok(())
            }
            ClientFrame::EndRead { read } => {
                // Ended goes with the last of its inbox, its task and the buffers over its spans.
                // Drop the read's future synchronously so any unshared heap reservation or claim
                // releases immediately ahead of a pipelined `StartRead` in the same frame batch.
                let ended = self.reads.remove(&read).ok_or_else(Self::no_read)?;
                ended.abort();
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
                    .deliver(frame)?;
                Ok(())
            }
        }
    }

    // The path table fences active reads. A start in this batch has no table entry yet.
    fn retire_starts(&self, path: Option<&[u8]>, scope: PathRetirement<'_>) {
        for inbox in self.reads.values() {
            let mut frames = inbox.frames.borrow_mut();
            if let Some(start) = &mut frames.start
                && path.is_none_or(|path| path == start.path)
            {
                start.retired |= scope.matches_meta(&start.e_tag, start.size);
            }
        }
    }

    // A refused read still owns its number until EndRead.
    fn refuse(&mut self, read: u64, answer: OwnerFrame) {
        self.outbox.send(answer);
        self.reads.insert(
            read,
            ReadInbox {
                frames: Rc::default(),
                queued_inbox: Rc::clone(&self.queued_inbox),
                wait_deadline: None,
                task: None,
                _end: std::sync::Arc::new(ReadEnd {
                    read,
                    outbox: self.outbox.clone(),
                }),
            },
        );
    }

    pub(super) fn is_inbox_backpressured(&self) -> bool {
        let (frames, bytes) = self.queued_inbox.get();
        frames >= Self::MAX_QUEUED_INBOX_FRAMES / 2 || bytes >= Self::MAX_QUEUED_INBOX_BYTES / 2
    }

    fn wait_deadlines(&self) -> impl Iterator<Item = &WaitDeadline> {
        self.reads
            .values()
            .filter_map(|inbox| inbox.wait_deadline.as_deref())
    }

    pub(super) fn run(&mut self, cx: &mut Context<'_>) {
        self.cache.wake_due_wait_deadlines(self.wait_deadlines());
        while let Poll::Ready(Some(_)) = self.tasks.poll_next_unpin(cx) {}
    }

    pub(super) fn next_wait_timeout(&self) -> Option<Duration> {
        self.cache.next_wait_timeout(self.wait_deadlines())
    }

    pub(super) fn take_outgoing(&self) -> Result<Vec<OwnerFrame>> {
        self.outbox.take()
    }

    #[cfg(test)]
    pub(super) fn heap_output_bytes(&self) -> u64 {
        self.heap_output_bytes.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn queued_inbox_bytes(&self) -> u64 {
        self.queued_inbox.get().1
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

struct ReadTaskSlot<'c> {
    future: Option<LocalBoxFuture<'c, ()>>,
    waker: Option<Waker>,
    inline_waker: Option<(Waker, Waker)>,
}

struct ReadTask<'c>(Rc<RefCell<ReadTaskSlot<'c>>>);

impl Future for ReadTask<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut slot = self.0.borrow_mut();
        if slot.future.is_none() {
            slot.waker = None;
            slot.inline_waker = None;
            return Poll::Ready(());
        }
        // Wrap `FuturesUnordered`'s child task waker as inline-safe so worker threads (`t4-io-worker`,
        // `t4-disk-writer`, `t4-get-waker`) enqueue ready session tasks and ring `SessionWaker`
        // directly without an extra foreign-waker relay thread hop.
        let task_waker = match &slot.inline_waker {
            Some((raw, wrapped)) if raw.will_wake(cx.waker()) => wrapped.clone(),
            _ => {
                let wrapped = WakerRelay::inline_safe_waker(cx.waker().clone());
                slot.inline_waker = Some((cx.waker().clone(), wrapped.clone()));
                wrapped
            }
        };
        let mut inner_cx = Context::from_waker(&task_waker);
        let poll = slot
            .future
            .as_mut()
            .expect("checked Some")
            .as_mut()
            .poll(&mut inner_cx);
        match poll {
            Poll::Ready(()) => {
                slot.future = None;
                slot.waker = None;
                slot.inline_waker = None;
                Poll::Ready(())
            }
            Poll::Pending => {
                slot.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

struct QueuedFrameCharge {
    used: Rc<Cell<(usize, u64)>>,
    bytes: u64,
}

impl QueuedFrameCharge {
    fn reserve(used: &Rc<Cell<(usize, u64)>>, frame: &ClientFrame) -> Result<Self> {
        let bytes = Self::payload_bytes(frame);
        let (frames, cur_bytes) = used.get();
        let next_frames = frames
            .checked_add(1)
            .filter(|&n| n <= ClientReads::MAX_QUEUED_INBOX_FRAMES)
            .ok_or_else(|| FrameReader::malformed("read inbox: too many frames queued"))?;
        let next_bytes = cur_bytes
            .checked_add(bytes)
            .filter(|&b| b <= ClientReads::MAX_QUEUED_INBOX_BYTES)
            .ok_or_else(|| FrameReader::malformed("read inbox: too many bytes queued"))?;
        used.set((next_frames, next_bytes));
        Ok(Self {
            used: Rc::clone(used),
            bytes,
        })
    }

    fn payload_bytes(frame: &ClientFrame) -> u64 {
        match frame {
            ClientFrame::Land { bytes, .. } => bytes.len() as u64,
            ClientFrame::TakeGets { plan, .. } => size_of_val(plan.gets()) as u64,
            _ => 0,
        }
    }
}

impl Drop for QueuedFrameCharge {
    fn drop(&mut self) {
        let (frames, cur_bytes) = self.used.get();
        debug_assert!(frames >= 1 && cur_bytes >= self.bytes);
        self.used.set((frames - 1, cur_bytes - self.bytes));
    }
}

struct QueuedClientFrame {
    frame: ClientFrame,
    _charge: QueuedFrameCharge,
}

struct ReadInbox<'c> {
    frames: Rc<RefCell<ReadFrames>>,
    queued_inbox: Rc<Cell<(usize, u64)>>,
    wait_deadline: Option<Rc<WaitDeadline>>,
    task: Option<Rc<RefCell<ReadTaskSlot<'c>>>>,
    _end: std::sync::Arc<ReadEnd>,
}

impl ReadInbox<'_> {
    /// Drops `frame` if the task ended, the read served or failed before the client knew.
    fn deliver(&self, frame: ClientFrame) -> Result<()> {
        // The task holds the other handle on its frames as long as it runs.
        if Rc::strong_count(&self.frames) == 1 {
            return Ok(());
        }
        let charge = QueuedFrameCharge::reserve(&self.queued_inbox, &frame)?;
        let mut frames = self.frames.borrow_mut();
        frames.queued.push_back(QueuedClientFrame {
            frame,
            _charge: charge,
        });
        if let Some(waker) = frames.waker.take() {
            waker.wake();
        }
        Ok(())
    }

    fn abort(&self) {
        let Some(task) = &self.task else {
            return;
        };
        let (future, waker) = {
            let mut slot = task.borrow_mut();
            slot.inline_waker = None;
            (slot.future.take(), slot.waker.take())
        };
        drop(future);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

#[derive(Default)]
struct ReadFrames {
    start: Option<ReadStart>,
    queued: VecDeque<QueuedClientFrame>,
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
    read: u64,
    outbox: Outbox,
}

impl ReadPolicy for ForwardedDiskReads {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        FetchRuns::default().plan(read)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if let Io::DiskRead { drive, bytes } = *event.io() {
            self.outbox.send(OwnerFrame::DiskRead {
                read: self.read,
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
    retired: bool,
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
    async fn serve(mut self) {
        let ReadStart {
            call,
            path,
            e_tag,
            size,
            retired,
            range,
            intent,
            output,
        } = self
            .frames
            .borrow_mut()
            .start
            .take()
            .expect("one start per read");
        if retired {
            self.outbox.send(OwnerFrame::Uncacheable { call });
            return;
        }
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
            read: self.end.read,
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
            // A tier error cancels landing and drops its claims before we wait for Finish.
            // A successful round still needs every fetch to commit.
            let ended = fetching.ended_for_session(self.wait_deadline.as_deref());
            let landed = self.land(fetches, &mut finish, output_span);
            let end = match try_join(ended, landed.map(Ok)).await {
                Ok((end, Some(true))) => end,
                Ok((_, None)) => return, // Protocol error.
                Ok((_, Some(false))) | Err(_) => {
                    self.fail_finish(finish).await;
                    return;
                }
            };
            let call = finish.expect("a landed round includes Finish");
            match end {
                RoundEnd::Served(read) => {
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
                RoundEnd::Retry(next) => {
                    round = next;
                    answer = StepAnswer::Retry { call };
                }
            }
        }
    }

    /// A failed Finish cancels pending Commit calls. A failed Commit signals a length error.
    async fn fail_finish(&self, finish: Option<u64>) {
        let call = match finish {
            Some(call) => call,
            None => loop {
                match self.next_frame().await {
                    ClientFrame::Finish { call, .. } => break call,
                    ClientFrame::Land { .. }
                    | ClientFrame::LandStaged { .. }
                    | ClientFrame::Commit { .. }
                    | ClientFrame::Abandon { .. } => {}
                    _ => {
                        self.outbox.break_protocol("frame: the finish was due");
                        return;
                    }
                }
            },
        };
        self.outbox.send(OwnerFrame::Failed { call });
    }

    /// The answer the round's fetches go in: a run's GETs are taken in a call of their own.
    async fn plan(
        &self,
        round: &mut InProcessRound<'_>,
        mut answer: StepAnswer,
        finish: &mut Option<u64>,
    ) -> Option<StepAnswer> {
        loop {
            let held = match round.locate() {
                Ok(Some(held)) => held,
                Ok(None) => return Some(answer),
                Err(_) => {
                    self.fail(answer, *finish);
                    return None;
                }
            };
            self.outbox
                .send(answer.with(NextStep::Plan(held.run().clone())));
            let (call, plan) = self.run_gets(finish).await?;
            round.take_gets(held, &plan);
            answer = StepAnswer::Next { call };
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
        finish: &mut Option<u64>,
        output: Option<SpanName>,
    ) -> Option<bool> {
        let mut fetches: Vec<_> = fetches
            .into_iter()
            .map(|blocks| LandingFetch::Landing(Box::new(blocks)))
            .collect();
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
                    *finish = Some(call);
                    Ok(())
                }
                _ => Err("frame: a fetch's or the finish was due"),
            };
            if let Err(misuse) = landed {
                self.outbox.break_protocol(misuse);
                return None;
            }
        }
        Some(all_committed)
    }

    /// The read's task is dropped if the client ends the read first.
    async fn next_frame(&self) -> ClientFrame {
        poll_fn(|cx| {
            let mut frames = self.frames.borrow_mut();
            match frames.queued.pop_front() {
                Some(QueuedClientFrame { frame, _charge }) => {
                    drop(frames);
                    drop(_charge);
                    Poll::Ready(frame)
                }
                None => {
                    frames.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

impl Drop for ServedRead<'_> {
    fn drop(&mut self) {
        self.frames.borrow_mut().queued.clear();
    }
}

enum LandingFetch<'c> {
    Landing(Box<FetchedBlocks<'c>>),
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
            Self::Landing(blocks) => Ok((*blocks).finish().await.is_ok()),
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
