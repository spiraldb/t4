use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::future::Future;
use std::future::poll_fn;
use std::ops::Range;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::PoisonError;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use bytes::Buf;
use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::future::LocalBoxFuture;
use futures_util::future::try_join;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt;

use super::session_waker::SessionWaker;
use crate::cache::FileVersionId;
use crate::cache::cache_stores::InProcessRound;
use crate::cache::cache_stores::RoundEnd;
use crate::cache::cache_stores::shared::protocol::ClientFrame;
use crate::cache::cache_stores::shared::protocol::FetchSpec;
use crate::cache::cache_stores::shared::protocol::FrameReader;
use crate::cache::cache_stores::shared::protocol::MAX_OPEN_READS;
use crate::cache::cache_stores::shared::protocol::MOST_READ_BYTES;
use crate::cache::cache_stores::shared::protocol::NextStep;
use crate::cache::cache_stores::shared::protocol::OwnerFrame;
use crate::cache::cache_stores::shared::protocol::OwnerRegion;
use crate::cache::cache_stores::shared::protocol::SpanName;
use crate::cache::policy::FetchRuns;
use crate::cache::policy::Io;
use crate::cache::policy::IoEvent;
use crate::cache::policy::LocatedRead;
use crate::cache::policy::ReadIntent;
use crate::cache::policy::ReadPlan;
use crate::cache::policy::ReadPolicy;
use crate::cache::read_output::ReadOutput;
use crate::cache::storage::FetchedBlocks;
use crate::cache::storage::FileVersion;
use crate::cache::storage::ObjectCache;
use crate::cache::storage::PathRetirement;
use crate::cache::storage::PathTable;
use crate::cache::storage::WaitDeadline;
use crate::io::error as io_error;
use crate::io::error::Result;
use crate::io::sync::Mutex;
use crate::io::sync::MutexGuard;
use crate::io::sync::atomic::AtomicU64;
use crate::io::sync::atomic::Ordering;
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
                let Some(region) = &self.region else {
                    if output.is_some() {
                        return Err(FrameReader::malformed("output: a span of no region"));
                    }
                    self.refuse(read, OwnerFrame::Uncacheable { call });
                    return Ok(());
                };
                if PathTable::cacheable(&path, Some(&e_tag), size).is_err() {
                    self.refuse(read, OwnerFrame::Uncacheable { call });
                    return Ok(());
                }
                let (output, heap_lease) = match output {
                    Some(span) => (Some((std::sync::Arc::clone(region), span)), None),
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
                    region: std::sync::Arc::clone(region),
                    outbox: self.outbox.clone(),
                    frames: Rc::clone(&frames),
                    wait_deadline: wait_deadline.clone(),
                    heap_guard: heap_lease,
                    end: std::sync::Arc::clone(&end),
                };
                let slot = Rc::new(RefCell::new(ReadTaskSlot {
                    future: Some(served.serve().boxed_local()),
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
            ClientFrame::KnownSize { call, path, e_tag } => {
                let size = self.cache.known_size(&path, e_tag.as_deref());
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
            ClientFrame::Oversized { call, read } => {
                let inbox = self.reads.get(&read).ok_or_else(Self::no_read)?;
                // Drop the suspended landing and all queued spans before retirement.
                // EndRead still owns the final release of the read number and spans.
                inbox.abort();
                if let Some((id, path)) = inbox.frames.borrow_mut().version.take() {
                    self.cache.retire_oversized_fetch(id, &path);
                }
                self.outbox.send(OwnerFrame::Failed { call });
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

    fn no_read() -> io_error::Error {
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
    inline_waker: Option<(Waker, Waker)>,
}

struct ReadTask<'c>(Rc<RefCell<ReadTaskSlot<'c>>>);

impl Future for ReadTask<'_> {
    type Output = ();

    #[expect(
        clippy::expect_used,
        reason = "The task registers its waker before this poll."
    )]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut slot = self.0.borrow_mut();
        let ReadTaskSlot {
            future,
            inline_waker,
        } = &mut *slot;
        let Some(task) = future else {
            return Poll::Ready(());
        };
        // The raw waker also wakes an aborted task. Workers can use the wrapper
        // to signal the session directly through the internal task queue.
        if inline_waker
            .as_ref()
            .is_none_or(|(raw, _)| !raw.will_wake(cx.waker()))
        {
            *inline_waker = Some((
                cx.waker().clone(),
                WakerRelay::inline_safe_waker(cx.waker().clone()),
            ));
        }
        let (_, wrapped) = inline_waker.as_ref().expect("registered task waker");
        let poll = task.as_mut().poll(&mut Context::from_waker(wrapped));
        if poll.is_ready() {
            *future = None;
            *inline_waker = None;
        }
        poll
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
    /// Drops `frame` if the task ended with its round open, the read failed before the client
    /// knew. Refuses it once the round has its last frame, whether the task still runs or not.
    fn deliver(&self, frame: ClientFrame) -> Result<()> {
        let mut frames = self.frames.borrow_mut();
        // The task takes no frame while it waits for the round's claims. A queued frame
        // would hold its charge, and enough of them would stall the whole session.
        if frames.round_closed {
            return Err(FrameReader::malformed(ReadFrames::AFTER_ROUND));
        }
        // The task holds the other handle on its frames as long as it runs.
        if Rc::strong_count(&self.frames) == 1 {
            return Ok(());
        }
        let charge = QueuedFrameCharge::reserve(&self.queued_inbox, &frame)?;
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
            (
                slot.future.take(),
                slot.inline_waker.take().map(|(raw, _)| raw),
            )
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
    version: Option<(FileVersionId, Bytes)>,
    /// Set from the round's last frame until its retry: the client owes none in between.
    round_closed: bool,
    queued: VecDeque<QueuedClientFrame>,
    waker: Option<Waker>,
}

impl ReadFrames {
    const AFTER_ROUND: &str = "frame: after the round's last";

    /// False if the client sent more than the round takes.
    fn close_round(&mut self) -> bool {
        self.round_closed = true;
        let complete = self.queued.is_empty();
        self.queued.clear();
        complete
    }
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

    fn frames(&self) -> MutexGuard<'_, OutboxFrames> {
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
    region: std::sync::Arc<OwnerRegion>,
    outbox: Outbox,
    frames: Rc<RefCell<ReadFrames>>,
    wait_deadline: Option<Rc<WaitDeadline>>,
    heap_guard: Option<HeapOutputGuard>,
    end: std::sync::Arc<ReadEnd>,
}

impl<'c> ServedRead<'c> {
    #[expect(
        clippy::expect_used,
        reason = "A live read owns its start, output reservation and final reply."
    )]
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
        // Of a version of any size the client names: planned, its blocks alone would take the
        // owner's memory, then its output more.
        let in_span = output.is_some();
        let end = range.end.min(size);
        if end - range.start.min(end) > MOST_READ_BYTES {
            match in_span {
                true => self
                    .outbox
                    .break_protocol("output: a span that can't hold it"),
                false => self.outbox.send(OwnerFrame::Failed { call }),
            }
            return;
        }
        let (file, provisional) =
            match self
                .cache
                .resolve_for_read(&path, Some(&e_tag), size, &range, intent)
            {
                Ok(Some(resolved)) => resolved,
                Ok(None) => {
                    self.outbox.send(OwnerFrame::Bypass { call });
                    return;
                }
                Err(_) => {
                    self.outbox.send(OwnerFrame::Uncacheable { call });
                    return;
                }
            };
        self.frames.borrow_mut().version = Some((file.version().id(), path.clone()));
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
                    self.frames.borrow_mut().round_closed = false;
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
        let mut open_fetches = fetches.len();
        let mut scratch = Vec::new();
        while finish.is_none() || open_fetches != 0 {
            let frame = self.next_frame().await;
            let landed = match frame {
                ClientFrame::Land { fetch, bytes, .. } => match fetches.get_mut(fetch as usize) {
                    Some(landing) => landing.land(bytes).await,
                    None => Err("fetch number: of no fetch"),
                },
                ClientFrame::LandStaged { fetch, staged, .. } => {
                    match fetches.get_mut(fetch as usize) {
                        _ if output.is_some_and(|output| output.overlaps(staged)) => {
                            Err("staged bytes: in the read's output")
                        }
                        Some(landing) => {
                            landing
                                .land_staged(&self.region, staged, &mut scratch)
                                .await
                        }
                        None => Err("fetch number: of no fetch"),
                    }
                }
                ClientFrame::Commit { call, fetch, .. } => match fetches.get_mut(fetch as usize) {
                    Some(landing) => match landing.commit().await {
                        Ok(committed) => {
                            open_fetches -= 1;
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
                        landing.abandon().map(|()| open_fetches -= 1)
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
        if !self.frames.borrow_mut().close_round() {
            self.outbox.break_protocol(ReadFrames::AFTER_ROUND);
            return None;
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
                    if frames
                        .waker
                        .as_ref()
                        .is_none_or(|old| !old.will_wake(cx.waker()))
                    {
                        frames.waker = Some(cx.waker().clone());
                    }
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

    /// Storage needs a stable slice for both the output and the tier.
    /// Reuse one small snapshot across all staged pieces of the round.
    async fn land_staged(
        &mut self,
        region: &OwnerRegion,
        staged: SpanName,
        scratch: &mut Vec<u8>,
    ) -> std::result::Result<(), &'static str> {
        let mut source = region
            .borrow_staged(staged)
            .map_err(|_| "staged bytes: unusable span")?;
        let blocks = match self {
            Self::Landing(blocks) => blocks,
            Self::Overflowed => return Ok(()),
            Self::Settled => return Err("land: after its fetch was settled"),
        };
        if staged.len() > blocks.remaining_bytes() {
            blocks.abort_oversized(false);
            *self = Self::Overflowed;
            return Ok(());
        }
        while let Some(piece) = source.copy_staged_into(scratch) {
            if blocks.land(piece).await.is_err() {
                *self = Self::Overflowed;
                return Ok(());
            }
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

#[cfg(test)]
mod tests;
