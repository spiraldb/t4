use std::future::{Future, poll_fn};
use std::num::NonZeroU32;
use std::task::{Context, Poll, Wake, Waker};

use super::Tiers;
use crate::cache::policy::Tier;
use crate::cache::{BlockKey, ChunkId};
use crate::io::error::Result;
use crate::io::sync::thread::{self, Thread, ThreadId};
use crate::io::sync::{Arc, Condvar, Mutex, mpsc};

mod landed_block;

pub(in crate::cache) use landed_block::LandedBlock;

pub(super) struct PendingDisk {
    max_batch: usize,
    batch_size: usize,
    queue: Mutex<DiskQueue>,
    changed: Condvar,
    waker_tx: Mutex<Option<mpsc::Sender<Vec<Waker>>>>,
    #[cfg(feature = "simulation")]
    sim: Option<crate::sim::Simulation>,
}

#[derive(Default)]
struct WakerSlots {
    next_id: u64,
    entries: Vec<(u64, Waker)>,
}

impl WakerSlots {
    /// Inserts or updates `slot`, returning any displaced `Waker` so callers drop it outside the
    /// `DiskQueue` mutex.
    fn register(&mut self, slot: &mut Option<u64>, waker: Waker) -> Option<Waker> {
        if let Some(id) = *slot
            && let Some((_, existing)) = self
                .entries
                .iter_mut()
                .find(|(entry_id, _)| *entry_id == id)
        {
            return Some(std::mem::replace(existing, waker));
        }
        self.next_id += 1;
        let id = self.next_id;
        *slot = Some(id);
        self.entries.push((id, waker));
        None
    }

    fn remove(&mut self, id: u64) -> Option<Waker> {
        self.entries
            .iter()
            .position(|(entry_id, _)| *entry_id == id)
            .map(|idx| self.entries.swap_remove(idx).1)
    }

    fn take_all(&mut self) -> Vec<Waker> {
        std::mem::take(&mut self.entries)
            .into_iter()
            .map(|(_, waker)| waker)
            .collect()
    }
}

enum WaiterKind {
    Landing,
    Shutdown,
}

struct QueueWaiter<'a> {
    pending: &'a PendingDisk,
    kind: WaiterKind,
    slot: Option<u64>,
}

impl<'a> QueueWaiter<'a> {
    fn new(pending: &'a PendingDisk, kind: WaiterKind) -> Self {
        Self {
            pending,
            kind,
            slot: None,
        }
    }
}

impl Drop for QueueWaiter<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.slot.take() {
            let removed = {
                let mut queue = self.pending.queue.lock().unwrap();
                match self.kind {
                    WaiterKind::Landing => queue.waiting_landings.remove(id),
                    WaiterKind::Shutdown => queue.shutdown_wakers.remove(id),
                }
            };
            drop(removed);
        }
    }
}

#[derive(Default)]
struct DiskQueue {
    blocks: Vec<PendingWrite>,
    active: bool,
    stopping: bool,
    /// Landings waiting for room in the queue; removed on future cancellation.
    waiting_landings: WakerSlots,
    writer_finished: bool,
    writer_panicked: bool,
    shutdown_wakers: WakerSlots,
}

pub(super) enum PendingWrite {
    /// Picked by the policy, read from its memory chunk.
    Victim {
        chunk: ChunkId,
        block: BlockKey,
    },
    Landed(LandedBlock),
}

impl PendingWrite {
    fn is_landed(&self) -> bool {
        matches!(self, Self::Landed(_))
    }
}

enum QueueBatch {
    Ready {
        blocks: Vec<PendingWrite>,
        waiting_landings: Vec<Waker>,
    },
    Stopped,
    Empty,
}

enum EnqueueOutcome {
    Enqueued,
    Stopped(LandedBlock),
    Full(LandedBlock),
}

impl DiskQueue {
    fn try_push_landed(&mut self, block: LandedBlock, max_batch: usize) -> EnqueueOutcome {
        if self.stopping {
            return EnqueueOutcome::Stopped(block);
        }
        if self.blocks.len() < max_batch {
            self.blocks.push(PendingWrite::Landed(block));
            return EnqueueOutcome::Enqueued;
        }
        EnqueueOutcome::Full(block)
    }

    fn try_take_batch(&mut self, batch_size: usize, max_batch: usize) -> QueueBatch {
        if self.stopping && self.blocks.is_empty() {
            return QueueBatch::Stopped;
        }
        let landed = self.blocks.iter().any(PendingWrite::is_landed);
        if self.stopping || self.blocks.len() >= batch_size || landed {
            self.active = true;
            let most = if landed || self.stopping {
                max_batch
            } else {
                batch_size
            };
            let size = self.blocks.len().min(most);
            let blocks = self.blocks.drain(..size).collect();
            let waiting_landings = self.waiting_landings.take_all();
            return QueueBatch::Ready {
                blocks,
                waiting_landings,
            };
        }
        QueueBatch::Empty
    }

    #[cfg(feature = "simulation")]
    fn has_ready_work(&self, batch_size: usize) -> bool {
        !self.writer_finished
            && (self.stopping
                || self.blocks.len() >= batch_size
                || self.blocks.iter().any(PendingWrite::is_landed))
    }
}

#[cfg(feature = "simulation")]
enum BatchPoll {
    Batch(Vec<PendingWrite>),
    Stopped,
    Empty,
}

impl PendingDisk {
    /// A batch, and the most blocks that wait behind the one being written.
    const BATCH: usize = 16;

    /// A memory tier smaller than a batch keeps its budget and writes its victims a block at a
    /// time. Batches never exceed the worker's queue depth.
    pub(super) fn new(
        memory_chunks: u32,
        queue_depth: NonZeroU32,
        #[cfg(feature = "simulation")] sim: Option<crate::sim::Simulation>,
    ) -> Self {
        let max_batch = Self::BATCH.min(queue_depth.get() as usize);
        let batch_size = if (memory_chunks as usize) < Self::BATCH {
            1
        } else {
            max_batch
        };
        Self {
            max_batch,
            batch_size,
            queue: Mutex::default(),
            changed: Condvar::new(),
            waker_tx: Mutex::new(None),
            #[cfg(feature = "simulation")]
            sim,
        }
    }

    /// Invokes every waker with individual panic isolation. In threaded OS mode, dispatches
    /// non-empty batches on a lazily spawned `t4-disk-waker` helper so an external `Waker::wake()`
    /// blocked on an executor task mutex can never prevent `t4-disk-writer` from reaching
    /// `writer_finished` during cancellation or final `Drop`.
    fn wake_all(&self, wakers: Vec<Waker>) {
        if wakers.is_empty() {
            return;
        }
        #[cfg(feature = "simulation")]
        if self.sim.is_some() {
            Self::wake_batch(wakers);
            return;
        }
        let sender = {
            let mut guard = self
                .waker_tx
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.is_none() {
                let (tx, rx) = mpsc::channel::<Vec<Waker>>();
                if thread::Builder::new()
                    .name("t4-disk-waker".into())
                    .spawn(move || {
                        while let Ok(batch) = rx.recv() {
                            Self::wake_batch(batch);
                        }
                    })
                    .is_ok()
                {
                    *guard = Some(tx);
                }
            }
            guard.clone()
        };
        match sender {
            Some(tx) => {
                if let Err(err) = tx.send(wakers) {
                    Self::wake_batch(err.0);
                }
            }
            None => Self::wake_batch(wakers),
        }
    }

    fn wake_batch(wakers: Vec<Waker>) {
        for waker in wakers {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()));
            }))
            .map_err(std::mem::forget);
        }
    }

    pub(super) fn auto_step_if_enabled(&self) -> usize {
        #[cfg(feature = "simulation")]
        {
            self.sim
                .as_ref()
                .map_or(0, |sim| sim.core().auto_step_if_enabled())
        }
        #[cfg(not(feature = "simulation"))]
        {
            0
        }
    }

    /// A victim is queued once: the policy that picked it forgets it until it is admitted again.
    pub(super) fn enqueue(&self, chunk: ChunkId, block: BlockKey) -> bool {
        let mut queue = self.queue.lock().unwrap();
        if queue.stopping || queue.blocks.len() >= self.max_batch {
            return false;
        }
        queue.blocks.push(PendingWrite::Victim { chunk, block });
        self.changed.notify_all();
        true
    }

    fn try_push_landed(&self, block: LandedBlock) -> EnqueueOutcome {
        let mut queue = self.queue.lock().unwrap();
        let outcome = queue.try_push_landed(block, self.max_batch);
        if matches!(outcome, EnqueueOutcome::Enqueued) {
            self.changed.notify_all();
        }
        outcome
    }

    /// Waits while the queue is full, as the writer always empties it a batch at a time; gives
    /// the block back if the writer stops.
    pub(super) async fn enqueue_landed(
        &self,
        landed: LandedBlock,
    ) -> std::result::Result<(), LandedBlock> {
        let mut landed = Some(landed);
        let mut waiter = QueueWaiter::new(self, WaiterKind::Landing);
        let result = poll_fn(|context| {
            loop {
                let block = landed.take().expect("polled until ready, once");
                match self.try_push_landed(block) {
                    EnqueueOutcome::Enqueued => return Poll::Ready(Ok(())),
                    EnqueueOutcome::Stopped(block) => return Poll::Ready(Err(block)),
                    EnqueueOutcome::Full(block) => landed = Some(block),
                }
                if self.auto_step_if_enabled() > 0 {
                    continue;
                }
                // Clone outside `self.queue` so custom `RawWaker` vtables cannot deadlock.
                let waker = context.waker().clone();
                let (outcome, displaced_waker) = {
                    let mut queue = self.queue.lock().unwrap();
                    let block = landed.take().expect("polled until ready, once");
                    match queue.try_push_landed(block, self.max_batch) {
                        EnqueueOutcome::Enqueued => {
                            self.changed.notify_all();
                            (Poll::Ready(Ok(())), Some(waker))
                        }
                        EnqueueOutcome::Stopped(block) => (Poll::Ready(Err(block)), Some(waker)),
                        EnqueueOutcome::Full(block) => {
                            landed = Some(block);
                            let old = queue.waiting_landings.register(&mut waiter.slot, waker);
                            (Poll::Pending, old)
                        }
                    }
                };
                drop(displaced_waker);
                return outcome;
            }
        })
        .await;
        drop(waiter);
        if result.is_ok() {
            let _ = self.auto_step_if_enabled();
        }
        result
    }

    /// A landed block goes at once, with whatever else waits: reads find it meanwhile, but a kill
    /// loses it. Victims wait for a full batch, or for the writer to stop: a drop writes all.
    fn take_batch(&self) -> Option<Vec<PendingWrite>> {
        let mut queue = self.queue.lock().unwrap();
        loop {
            match queue.try_take_batch(self.batch_size, self.max_batch) {
                QueueBatch::Ready {
                    blocks,
                    waiting_landings,
                } => {
                    drop(queue);
                    self.wake_all(waiting_landings);
                    return Some(blocks);
                }
                QueueBatch::Stopped => return None,
                QueueBatch::Empty => queue = self.changed.wait(queue).unwrap(),
            }
        }
    }

    #[cfg(feature = "simulation")]
    fn has_ready_batch(&self) -> bool {
        self.queue.lock().unwrap().has_ready_work(self.batch_size)
    }

    #[cfg(feature = "simulation")]
    fn try_take_batch(&self) -> BatchPoll {
        let batch = self
            .queue
            .lock()
            .unwrap()
            .try_take_batch(self.batch_size, self.max_batch);
        match batch {
            QueueBatch::Ready {
                blocks,
                waiting_landings,
            } => {
                self.wake_all(waiting_landings);
                BatchPoll::Batch(blocks)
            }
            QueueBatch::Stopped => BatchPoll::Stopped,
            QueueBatch::Empty => BatchPoll::Empty,
        }
    }

    fn mark_stopping(&self) {
        let mut queue = self.queue.lock().unwrap();
        queue.stopping = true;
        self.changed.notify_all();
    }

    fn stop_and_wait_for_writer_finished(&self) {
        let mut queue = self.queue.lock().unwrap();
        queue.stopping = true;
        self.changed.notify_all();
        while !queue.writer_finished {
            queue = self.changed.wait(queue).unwrap();
        }
    }

    fn finish_writer(&self, panicked: bool) {
        let wakers = {
            let mut queue = self.queue.lock().unwrap();
            queue.active = false;
            queue.stopping = true;
            if panicked {
                queue.writer_panicked = true;
            }
            queue.writer_finished = true;
            self.changed.notify_all();
            let mut wakers = queue.waiting_landings.take_all();
            wakers.extend(queue.shutdown_wakers.take_all());
            wakers
        };
        self.wake_all(wakers);
    }

    fn take_abandoned_on_panic(&self) -> Vec<PendingWrite> {
        let mut queue = self.queue.lock().unwrap();
        queue.active = false;
        queue.stopping = true;
        std::mem::take(&mut queue.blocks)
    }

    pub(in crate::cache) fn has_panicked(&self) -> bool {
        self.queue.lock().unwrap().writer_panicked
    }

    #[cfg(feature = "simulation")]
    fn abort_for_crash(&self) -> Vec<PendingWrite> {
        let (blocks, wakers) = {
            let mut queue = self.queue.lock().unwrap();
            queue.active = false;
            queue.stopping = true;
            queue.writer_finished = true;
            self.changed.notify_all();
            let blocks = std::mem::take(&mut queue.blocks);
            let mut wakers = queue.waiting_landings.take_all();
            wakers.extend(queue.shutdown_wakers.take_all());
            (blocks, wakers)
        };
        self.wake_all(wakers);
        blocks
    }

    async fn wait_for_writer_finished(&self) -> bool {
        let mut waiter = QueueWaiter::new(self, WaiterKind::Shutdown);
        poll_fn(|context| {
            loop {
                {
                    let queue = self.queue.lock().unwrap();
                    if queue.writer_finished {
                        return Poll::Ready(queue.writer_panicked);
                    }
                }
                if self.auto_step_if_enabled() > 0 {
                    continue;
                }
                // Clone outside `self.queue` so custom `RawWaker` vtables cannot deadlock.
                let waker = context.waker().clone();
                let (ready_panicked, displaced_waker) = {
                    let mut queue = self.queue.lock().unwrap();
                    if queue.writer_finished {
                        (Some(queue.writer_panicked), Some(waker))
                    } else {
                        let old = queue.shutdown_wakers.register(&mut waiter.slot, waker);
                        (None, old)
                    }
                };
                drop(displaced_waker);
                if let Some(panicked) = ready_panicked {
                    return Poll::Ready(panicked);
                }
                return Poll::Pending;
            }
        })
        .await
    }

    fn completed(&self) {
        let mut queue = self.queue.lock().unwrap();
        queue.active = false;
        self.changed.notify_all();
    }

    fn abandon(&self) -> Vec<PendingWrite> {
        let (blocks, waiting) = {
            let mut queue = self.queue.lock().unwrap();
            self.changed.notify_all();
            let blocks = std::mem::take(&mut queue.blocks);
            (blocks, queue.waiting_landings.take_all())
        };
        self.wake_all(waiting);
        blocks
    }

    #[cfg(any(all(unix, test), all(test, feature = "shuttle"), feature = "__fuzz"))]
    pub(in crate::cache) fn wait_for_idle(&self) {
        let mut queue = self.queue.lock().unwrap();
        while queue.active
            || queue.blocks.len() >= self.batch_size
            || queue.blocks.iter().any(PendingWrite::is_landed)
        {
            queue = self.changed.wait(queue).unwrap();
        }
    }
}

pub(super) struct DiskWriter {
    tiers: Arc<Tiers>,
    mode: DiskWriterMode,
}

enum DiskWriterMode {
    Threaded(ThreadId),
    #[cfg(feature = "simulation")]
    Simulated {
        sim: crate::sim::Simulation,
        writer_id: u64,
        epoch: u64,
    },
}

impl DiskWriter {
    pub(super) fn start(tiers: Arc<Tiers>) -> std::io::Result<Self> {
        let writing = Arc::clone(&tiers);
        let thread = thread::Builder::new()
            .name("t4-disk-writer".into())
            .spawn(move || Tiers::run_writer_thread(writing))?;
        let writer_thread = thread.thread().id();
        Ok(Self {
            tiers,
            mode: DiskWriterMode::Threaded(writer_thread),
        })
    }

    #[cfg(feature = "simulation")]
    pub(super) fn start_simulated(tiers: Arc<Tiers>, sim: crate::sim::Simulation) -> Self {
        let task = Box::new(SimDiskWriter::new(Arc::clone(&tiers)));
        let (writer_id, epoch) = sim.core().register_writer(task);
        Self {
            tiers,
            mode: DiskWriterMode::Simulated {
                sim,
                writer_id,
                epoch,
            },
        }
    }

    #[cfg(feature = "simulation")]
    pub(super) fn is_simulated(&self) -> bool {
        matches!(self.mode, DiskWriterMode::Simulated { .. })
    }

    #[cfg(feature = "simulation")]
    pub(super) fn abort_simulated(&self) {
        if let DiskWriterMode::Simulated { sim, writer_id, .. } = &self.mode {
            sim.core().unregister_writer(*writer_id);
        }
    }

    pub(super) fn stop(&self) {
        match &self.mode {
            DiskWriterMode::Threaded(writer_thread) => {
                // `run_writer_thread` drops its `Arc<Tiers>` before setting `writer_finished` and
                // invoking `shutdown_wakers`, so `writer_finished` is the completion boundary:
                // avoiding `JoinHandle::join` prevents cross-thread deadlocks with executor task
                // locks held across `shutdown()` polls or final `Drop`, and skipping the wait on
                // `t4-disk-writer` prevents self-deadlock when a waker drops the last handle.
                let pending = &self.tiers.disk().pending;
                if thread::current().id() == *writer_thread {
                    pending.mark_stopping();
                } else {
                    pending.stop_and_wait_for_writer_finished();
                }
            }
            #[cfg(feature = "simulation")]
            DiskWriterMode::Simulated { .. } => {
                self.abort_simulated();
            }
        }
    }

    pub(super) async fn shutdown(&self) -> Result<()> {
        match &self.mode {
            DiskWriterMode::Threaded(_) => {
                let pending = &self.tiers.disk().pending;
                pending.mark_stopping();
                if pending.wait_for_writer_finished().await {
                    return Err(crate::Error::Io(std::io::Error::other(
                        "the disk writer panicked",
                    )));
                }
                Ok(())
            }
            #[cfg(feature = "simulation")]
            DiskWriterMode::Simulated {
                sim,
                writer_id,
                epoch,
            } => {
                let crashed_error = || {
                    crate::Error::Io(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "simulated process crashed",
                    ))
                };
                if !sim.core().is_epoch_alive(*epoch) {
                    return Err(crashed_error());
                }
                let pending = &self.tiers.disk().pending;
                pending.mark_stopping();
                let panicked = pending.wait_for_writer_finished().await;
                if !sim.core().is_epoch_alive(*epoch) {
                    return Err(crashed_error());
                }
                sim.core().unregister_writer(*writer_id);
                if panicked {
                    return Err(crate::Error::Io(std::io::Error::other(
                        "the disk writer panicked",
                    )));
                }
                Ok(())
            }
        }
    }
}

#[cfg(feature = "simulation")]
struct SimWriterWakeFlag(std::sync::atomic::AtomicBool);

#[cfg(feature = "simulation")]
impl Wake for SimWriterWakeFlag {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }
}

#[cfg(feature = "simulation")]
struct SimDiskWriter {
    tiers: Arc<Tiers>,
    active_batch: Option<futures_util::future::BoxFuture<'static, Vec<(ChunkId, BlockKey)>>>,
    wake_flag: std::sync::Arc<SimWriterWakeFlag>,
    finished: bool,
}

#[cfg(feature = "simulation")]
impl SimDiskWriter {
    fn new(tiers: Arc<Tiers>) -> Self {
        Self {
            tiers,
            active_batch: None,
            wake_flag: std::sync::Arc::new(SimWriterWakeFlag(std::sync::atomic::AtomicBool::new(
                false,
            ))),
            finished: false,
        }
    }
}

#[cfg(feature = "simulation")]
impl crate::sim::SimWriterTask for SimDiskWriter {
    fn has_runnable_work(&self) -> bool {
        if self.finished {
            return false;
        }
        if self.active_batch.is_some() {
            return self.wake_flag.0.load(std::sync::atomic::Ordering::Acquire);
        }
        self.tiers.disk().pending.has_ready_batch()
    }

    fn step(&mut self) -> bool {
        if self.finished {
            return false;
        }
        if self.active_batch.is_none() {
            let pending = &self.tiers.disk().pending;
            match pending.try_take_batch() {
                BatchPoll::Empty => return false,
                BatchPoll::Stopped => {
                    for write in pending.abandon() {
                        match write {
                            PendingWrite::Victim { chunk, block } => {
                                self.tiers.keep_in_memory(chunk, block);
                            }
                            PendingWrite::Landed(landed) => self.tiers.leave_uncached(landed),
                        }
                    }
                    self.finished = true;
                    pending.finish_writer(false);
                    return true;
                }
                BatchPoll::Batch(batch) => {
                    let tiers = Arc::clone(&self.tiers);
                    self.active_batch =
                        Some(Box::pin(async move { tiers.write_disk_batch(batch).await }));
                    self.wake_flag
                        .0
                        .store(true, std::sync::atomic::Ordering::Release);
                }
            }
        }

        let Some(flush) = self.active_batch.as_mut() else {
            return false;
        };
        self.wake_flag
            .0
            .store(false, std::sync::atomic::Ordering::Release);
        let waker = Waker::from(std::sync::Arc::clone(&self.wake_flag));
        let mut context = Context::from_waker(&waker);
        match flush.as_mut().poll(&mut context) {
            Poll::Ready(kept) => {
                self.active_batch = None;
                for (chunk, block) in kept {
                    self.tiers.keep_in_memory(chunk, block);
                }
                self.tiers.disk().pending.completed();
                true
            }
            Poll::Pending => true,
        }
    }

    fn abort(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.active_batch = None;
        for write in self.tiers.disk().pending.abort_for_crash() {
            if let PendingWrite::Landed(landed) = write {
                self.tiers.leave_uncached(landed);
            }
        }
    }

    fn on_panic(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.active_batch = None;
        let pending = &self.tiers.disk().pending;
        for write in pending.take_abandoned_on_panic() {
            if let PendingWrite::Landed(landed) = write {
                self.tiers.leave_uncached(landed);
            }
        }
        pending.finish_writer(true);
    }
}

impl Tiers {
    fn run_writer_thread(tiers: Arc<Self>) {
        struct FinishGuard {
            tiers: Option<Arc<Tiers>>,
            pending: Arc<PendingDisk>,
            completed_normally: bool,
        }

        impl Drop for FinishGuard {
            fn drop(&mut self) {
                if !self.completed_normally {
                    let abandoned = self.pending.take_abandoned_on_panic();
                    if let Some(tiers) = self.tiers.take() {
                        for write in abandoned {
                            if let PendingWrite::Landed(landed) = write {
                                tiers.leave_uncached(landed);
                            }
                        }
                        drop(tiers);
                    }
                }
                debug_assert!(self.tiers.is_none());
                self.pending.finish_writer(!self.completed_normally);
            }
        }

        // Release the writer's `Arc<Tiers>` before publishing `writer_finished` (both on normal
        // completion and on unwind): if a waker drops the last `ObjectCache` inline on
        // `t4-disk-writer`, `CacheFiles` and its file locks drop synchronously inside that `Drop`.
        let pending = Arc::clone(&tiers.disk().pending);
        let mut guard = FinishGuard {
            tiers: Some(tiers),
            pending,
            completed_normally: false,
        };
        guard
            .tiers
            .as_ref()
            .expect("held while writer runs")
            .write_batches_until_stopped();
        drop(guard.tiers.take());
        guard.completed_normally = true;
    }

    fn write_batches_until_stopped(&self) {
        let wake = Waker::from(std::sync::Arc::new(WriterWake(thread::current())));
        let pending = &self.disk().pending;
        while let Some(batch) = pending.take_batch() {
            let mut flush = std::pin::pin!(self.write_disk_batch(batch));
            let mut context = Context::from_waker(&wake);
            let kept = loop {
                match flush.as_mut().poll(&mut context) {
                    Poll::Ready(kept) => break kept,
                    Poll::Pending => thread::park(),
                }
            };
            for (chunk, block) in kept {
                self.keep_in_memory(chunk, block);
            }
            pending.completed();
        }
        for write in pending.abandon() {
            match write {
                PendingWrite::Victim { chunk, block } => self.keep_in_memory(chunk, block),
                PendingWrite::Landed(landed) => self.leave_uncached(landed),
            }
        }
    }

    /// The policy forgot the chunk when it picked it as a victim: give it back.
    pub(super) fn keep_in_memory(&self, chunk: ChunkId, block: BlockKey) {
        if self.memory.read(chunk, block).is_some() {
            self.placement.on_admit(Tier::Memory, chunk, block);
        }
    }

    /// Unwritten: its fetch ends where another fetch cached it, if one did.
    pub(super) fn leave_uncached(&self, landed: LandedBlock) {
        let location = self.blocks.get(landed.block());
        landed.ended(location);
    }
}

struct WriterWake(Thread);

impl Wake for WriterWake {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        self.0.unpark();
    }
}
