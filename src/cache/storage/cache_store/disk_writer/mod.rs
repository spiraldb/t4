use std::future::poll_fn;
use std::num::NonZeroU32;
use std::task::{Context, Poll, Wake, Waker};

use super::Tiers;
use super::publication::Victim;
use crate::cache::storage::disk::CacheFiles;
use crate::cache::storage::in_flight::WakerSlots;
use crate::cache::{BlockKey, ChunkId};
use crate::io::error::Result;
#[cfg(test)]
use crate::io::sync::atomic::Ordering;
#[cfg(test)]
use crate::io::sync::mpsc;
use crate::io::sync::thread::{self, Thread, ThreadId};
use crate::io::sync::{Arc, Condvar, Mutex};
use crate::io::waker_relay::WakerRelay;

mod batch;
mod landed_block;

pub(super) use landed_block::LandedBlock;

pub(super) struct DiskTier {
    pub(super) files: CacheFiles,
    pending: Arc<PendingDisk>,
}

impl DiskTier {
    pub(super) fn new(
        files: CacheFiles,
        memory_chunks: u32,
        #[cfg(feature = "simulation")] sim: Option<crate::sim::Simulation>,
    ) -> Self {
        let pending = PendingDisk::new(
            memory_chunks,
            files.queue_depth(),
            #[cfg(feature = "simulation")]
            sim,
        );
        Self {
            files,
            pending: Arc::new(pending),
        }
    }

    pub(super) fn request_compaction(&self, changes: super::ChangesGuard<'_>) {
        self.pending.request_compaction();
        drop(changes);
        self.pending.auto_step_if_enabled();
    }

    pub(super) fn enqueue_victim(&self, chunk: ChunkId, block: BlockKey) -> VictimEnqueue {
        self.pending.enqueue_victim(chunk, block)
    }

    #[cfg(feature = "simulation")]
    pub(super) fn step_writer(&self) {
        self.pending.auto_step_if_enabled();
    }

    #[cfg(any(all(unix, test), all(test, feature = "shuttle"), feature = "__fuzz"))]
    pub(super) fn wait_for_idle(&self) {
        self.pending.wait_for_idle();
    }

    /// A victim is queued once: the policy that picked it forgets it until it is admitted again.
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn enqueue(&self, chunk: ChunkId, block: BlockKey) -> bool {
        matches!(self.enqueue_victim(chunk, block), VictimEnqueue::Queued)
    }
}

struct PendingDisk {
    max_batch: usize,
    batch_size: usize,
    queue: Mutex<DiskQueue>,
    changed: Condvar,
    waker: WakerRelay,
    #[cfg(feature = "simulation")]
    sim: Option<crate::sim::Simulation>,
}

struct SlotGuard<'a> {
    pending: &'a PendingDisk,
    slot: Option<u64>,
    landing: bool,
}

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        let landing = self.landing;
        WakerSlots::clear_locked(
            &mut self.slot,
            || self.pending.queue.lock().unwrap(),
            |queue| {
                if landing {
                    &mut queue.waiting_landings
                } else {
                    &mut queue.shutdown_wakers
                }
            },
        );
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum WriterLifecycle {
    #[default]
    Running,
    Stopping,
    Finished,
    Panicked,
}

impl WriterLifecycle {
    fn finished_panicked(self) -> Option<bool> {
        match self {
            Self::Running | Self::Stopping => None,
            Self::Finished => Some(false),
            Self::Panicked => Some(true),
        }
    }
}

#[derive(Default)]
struct DiskQueue {
    #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
    on_wait: Option<mpsc::Sender<()>>,
    blocks: Vec<QueuedWrite>,
    active: bool,
    flush_partial: bool,
    compaction_requested: bool,
    finalize_on_exit: bool,
    lifecycle: WriterLifecycle,
    /// Landings waiting for room in the queue; removed on future cancellation.
    waiting_landings: WakerSlots,
    shutdown_wakers: WakerSlots,
}

// The queue owns no pin or reference back to the cache.
enum QueuedWrite {
    Victim(ChunkId, BlockKey),
    Landed(LandedBlock),
}

impl QueuedWrite {
    fn dequeue(self, tiers: &Tiers) -> PendingWrite<'_> {
        match self {
            Self::Victim(chunk, block) => PendingWrite::Victim(Victim::new(tiers, chunk, block)),
            Self::Landed(landed) => PendingWrite::Landed(landed),
        }
    }
}

pub(super) enum PendingWrite<'a> {
    Victim(Victim<'a>),
    Landed(LandedBlock),
}

enum QueueBatch<T> {
    Ready(T),
    Stopped,
    Empty,
}

enum EnqueueOutcome {
    Enqueued,
    Stopped(LandedBlock),
    Full(LandedBlock),
}

impl DiskQueue {
    #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
    fn signal_wait(&mut self) {
        if let Some(signal) = self.on_wait.take() {
            signal.send(()).unwrap();
        }
    }

    fn request_stop(&mut self) {
        if self.lifecycle == WriterLifecycle::Running {
            self.lifecycle = WriterLifecycle::Stopping;
        }
    }

    fn try_push_landed(&mut self, block: LandedBlock, max_batch: usize) -> EnqueueOutcome {
        if self.lifecycle != WriterLifecycle::Running {
            return EnqueueOutcome::Stopped(block);
        }
        if self.blocks.len() < max_batch {
            self.blocks.push(QueuedWrite::Landed(block));
            return EnqueueOutcome::Enqueued;
        }
        EnqueueOutcome::Full(block)
    }

    fn drain<'a>(&mut self, tiers: &'a Tiers, count: usize) -> Vec<PendingWrite<'a>> {
        self.blocks
            .drain(..count)
            .map(|entry| entry.dequeue(tiers))
            .collect()
    }

    fn try_take_batch<'a>(
        &mut self,
        tiers: &'a Tiers,
        batch_size: usize,
        max_batch: usize,
    ) -> (QueueBatch<Vec<PendingWrite<'a>>>, Vec<Waker>) {
        let stopping = self.lifecycle != WriterLifecycle::Running;
        if self.blocks.is_empty() && !self.compaction_requested {
            return if stopping {
                (QueueBatch::Stopped, Vec::new())
            } else {
                (QueueBatch::Empty, Vec::new())
            };
        }
        let drain = std::mem::take(&mut self.compaction_requested)
            || stopping
            || self.needs_partial_batch();
        if drain || self.blocks.len() >= batch_size {
            self.active = true;
            let most = if drain { max_batch } else { batch_size };
            let size = self.blocks.len().min(most);
            let blocks = self.drain(tiers, size);
            if self.blocks.is_empty() {
                self.flush_partial = false;
            }
            return (QueueBatch::Ready(blocks), self.waiting_landings.take_all());
        }
        (QueueBatch::Empty, Vec::new())
    }

    fn needs_partial_batch(&self) -> bool {
        (self.flush_partial && !self.blocks.is_empty())
            || self
                .blocks
                .iter()
                .any(|entry| matches!(entry, QueuedWrite::Landed(_)))
    }

    #[cfg(feature = "simulation")]
    fn has_ready_work(&self, batch_size: usize) -> bool {
        match self.lifecycle {
            WriterLifecycle::Running => {
                self.compaction_requested
                    || self.blocks.len() >= batch_size
                    || self.needs_partial_batch()
            }
            WriterLifecycle::Stopping => true,
            WriterLifecycle::Finished | WriterLifecycle::Panicked => false,
        }
    }
}

pub(super) enum VictimEnqueue {
    Queued,
    Full,
    Closed,
}

impl PendingDisk {
    /// A batch, and the most blocks that wait behind the one being written.
    const BATCH: usize = 16;

    /// A memory tier smaller than a batch keeps its budget and writes its victims a block at a
    /// time. Batches never exceed the worker's queue depth.
    fn new(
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
        let waker = {
            #[cfg(feature = "simulation")]
            if sim.is_some() {
                WakerRelay::inline()
            } else {
                WakerRelay::new("t4-disk-waker")
            }
            #[cfg(not(feature = "simulation"))]
            {
                WakerRelay::new("t4-disk-waker")
            }
        };
        Self {
            max_batch,
            batch_size,
            queue: Mutex::default(),
            changed: Condvar::new(),
            waker,
            #[cfg(feature = "simulation")]
            sim,
        }
    }

    #[cfg(test)]
    fn set_fail_waker_spawn(&self, fail: bool) {
        self.waker.set_fail_spawn(fail);
    }

    #[cfg(test)]
    fn has_waker_thread(&self) -> bool {
        self.waker.has_thread()
    }

    /// Lazily starts `t4-disk-waker` on the caller side before registering a landing waiter so
    /// caches that never park in `waiting_landings` spawn zero extra threads and `t4-disk-writer`
    /// never calls `Waker::wake()` inline. Returns `false` if OS thread creation fails (`EAGAIN`)
    /// or teardown has already closed the waker; callers then decline to register a landing waiter
    /// rather than risking a writer deadlock.
    fn ensure_waker(&self) -> bool {
        self.waker.try_start().unwrap_or(false)
    }

    /// Takes and drops the `t4-disk-waker` sender without blocking so the helper drains queued
    /// waker batches and exits naturally without risking deadlock on foreign TLS destructors.
    fn close_waker(&self) {
        self.waker.close();
    }

    /// Invokes every waker with individual panic isolation via `WakerRelay`.
    fn wake_all(&self, wakers: Vec<Waker>) {
        self.waker.wake_all(wakers);
    }

    fn auto_step_if_enabled(&self) -> usize {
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

    fn enqueue_victim(&self, chunk: ChunkId, block: BlockKey) -> VictimEnqueue {
        let mut queue = self.queue.lock().unwrap();
        if queue.lifecycle != WriterLifecycle::Running {
            return VictimEnqueue::Closed;
        }
        if queue.blocks.len() >= self.max_batch {
            return VictimEnqueue::Full;
        }
        queue.blocks.push(QueuedWrite::Victim(chunk, block));
        self.changed.notify_all();
        VictimEnqueue::Queued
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
    async fn enqueue_landed(&self, landed: LandedBlock) -> std::result::Result<(), LandedBlock> {
        let mut landed = Some(landed);
        let mut slot = SlotGuard {
            pending: self,
            slot: None,
            landing: true,
        };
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
                if !self.ensure_waker() {
                    let block = landed.take().expect("polled until ready, once");
                    return Poll::Ready(Err(block));
                }
                return WakerSlots::poll_locked(
                    &mut slot.slot,
                    context,
                    || self.queue.lock().unwrap(),
                    |queue| {
                        let block = landed.take().expect("polled until ready, once");
                        let ready = match queue.try_push_landed(block, self.max_batch) {
                            EnqueueOutcome::Enqueued => {
                                self.changed.notify_all();
                                Some(Ok(()))
                            }
                            EnqueueOutcome::Stopped(block) => Some(Err(block)),
                            EnqueueOutcome::Full(block) => {
                                landed = Some(block);
                                None
                            }
                        };
                        (ready, &mut queue.waiting_landings)
                    },
                );
            }
        })
        .await;
        drop(slot);
        if result.is_ok() {
            let _ = self.auto_step_if_enabled();
        }
        result
    }

    /// A landed block goes at once, with whatever else waits: reads find it meanwhile, but a kill
    /// loses it. Victims wait for a full batch, a compaction hand-off, or for the writer to stop:
    /// a drop writes all.
    fn take_batch<'a>(&self, tiers: &'a Tiers) -> Option<Vec<PendingWrite<'a>>> {
        let mut queue = self.queue.lock().unwrap();
        loop {
            match queue.try_take_batch(tiers, self.batch_size, self.max_batch) {
                (QueueBatch::Ready(blocks), waiting_landings) => {
                    drop(queue);
                    self.wake_all(waiting_landings);
                    return Some(blocks);
                }
                (QueueBatch::Stopped, _) => return None,
                (QueueBatch::Empty, _) => {
                    #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
                    queue.signal_wait();
                    queue = self.changed.wait(queue).unwrap();
                }
            }
        }
    }

    #[cfg(feature = "simulation")]
    fn has_ready_batch(&self) -> bool {
        self.queue.lock().unwrap().has_ready_work(self.batch_size)
    }

    #[cfg(feature = "simulation")]
    fn try_take_batch<'a>(&self, tiers: &'a Tiers) -> QueueBatch<Vec<PendingWrite<'a>>> {
        let (batch, waiting_landings) =
            self.queue
                .lock()
                .unwrap()
                .try_take_batch(tiers, self.batch_size, self.max_batch);
        self.wake_all(waiting_landings);
        batch
    }

    fn mark_stopping(&self) {
        let mut queue = self.queue.lock().unwrap();
        queue.request_stop();
        self.changed.notify_all();
    }

    fn stop_from_writer_thread(&self) -> Option<bool> {
        let mut queue = self.queue.lock().unwrap();
        let panicked = queue.lifecycle.finished_panicked();
        if panicked.is_none() {
            queue.request_stop();
            queue.finalize_on_exit = true;
        }
        panicked
    }

    fn should_finalize_on_exit(&self) -> bool {
        self.queue.lock().unwrap().finalize_on_exit
    }

    fn stop_and_wait_for_writer_finished(&self) -> bool {
        let mut queue = self.queue.lock().unwrap();
        queue.request_stop();
        self.changed.notify_all();
        loop {
            if let Some(panicked) = queue.lifecycle.finished_panicked() {
                return panicked;
            }
            queue = self.changed.wait(queue).unwrap();
        }
    }

    fn finish_writer(&self, panicked: bool) {
        let landing_wakers = {
            let mut queue = self.queue.lock().unwrap();
            queue.active = false;
            queue.request_stop();
            queue.waiting_landings.take_all()
        };
        // Dispatch landing wakers and close the waker channel before publishing terminal
        // lifecycle so `shutdown()` / `stop()` never close `t4-disk-waker` ahead of this send,
        // while keeping `t4-disk-writer` non-blocking so blocked landing wakers cannot stall
        // `shutdown_wakers`.
        self.wake_all(landing_wakers);
        self.close_waker();
        let shutdown_wakers = {
            let mut queue = self.queue.lock().unwrap();
            queue.lifecycle = if panicked {
                WriterLifecycle::Panicked
            } else {
                WriterLifecycle::Finished
            };
            self.changed.notify_all();
            queue.shutdown_wakers.take_all()
        };
        WakerRelay::wake_inline(shutdown_wakers);
    }

    fn take_abandoned_on_panic<'a>(&self, tiers: &'a Tiers) -> Vec<PendingWrite<'a>> {
        let mut queue = self.queue.lock().unwrap();
        queue.active = false;
        queue.request_stop();
        let count = queue.blocks.len();
        queue.drain(tiers, count)
    }

    #[cfg(feature = "simulation")]
    fn abort_for_crash<'a>(&self, tiers: &'a Tiers) -> Vec<PendingWrite<'a>> {
        let (blocks, wakers) = {
            let mut queue = self.queue.lock().unwrap();
            queue.active = false;
            queue.lifecycle = WriterLifecycle::Finished;
            self.changed.notify_all();
            let mut wakers = queue.waiting_landings.take_all();
            wakers.extend(queue.shutdown_wakers.take_all());
            let count = queue.blocks.len();
            (queue.drain(tiers, count), wakers)
        };
        self.wake_all(wakers);
        blocks
    }

    async fn wait_for_writer_finished(&self) -> bool {
        let mut slot = SlotGuard {
            pending: self,
            slot: None,
            landing: false,
        };
        let panicked = poll_fn(|context| {
            loop {
                if let Some(panicked) = self.queue.lock().unwrap().lifecycle.finished_panicked() {
                    return Poll::Ready(panicked);
                }
                if self.auto_step_if_enabled() > 0 {
                    continue;
                }
                return WakerSlots::poll_locked(
                    &mut slot.slot,
                    context,
                    || self.queue.lock().unwrap(),
                    |queue| {
                        (
                            queue.lifecycle.finished_panicked(),
                            &mut queue.shutdown_wakers,
                        )
                    },
                );
            }
        })
        .await;
        drop(slot);
        panicked
    }

    /// A request drains parked victims or starts an empty maintenance batch.
    fn request_compaction(&self) {
        let mut queue = self.queue.lock().unwrap();
        if matches!(
            queue.lifecycle,
            WriterLifecycle::Running | WriterLifecycle::Stopping
        ) {
            queue.compaction_requested = true;
            self.changed.notify_all();
        }
    }

    fn completed(&self) {
        let mut queue = self.queue.lock().unwrap();
        queue.active = false;
        self.changed.notify_all();
    }

    /// Flushes any parked partial victim batch and blocks until no batch is active or queued (or
    /// the writer has terminated).
    #[cfg(any(all(unix, test), all(test, feature = "shuttle"), feature = "__fuzz"))]
    fn wait_for_idle(&self) {
        {
            let mut queue = self.queue.lock().unwrap();
            if !queue.blocks.is_empty() && queue.lifecycle == WriterLifecycle::Running {
                queue.flush_partial = true;
                self.changed.notify_all();
            }
        }
        #[cfg(feature = "simulation")]
        self.auto_step_if_enabled();
        let mut queue = self.queue.lock().unwrap();
        while queue.active
            || (queue.lifecycle != WriterLifecycle::Finished
                && queue.lifecycle != WriterLifecycle::Panicked
                && (queue.compaction_requested || !queue.blocks.is_empty()))
        {
            #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
            queue.signal_wait();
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
    pub(super) fn start_simulated(
        tiers: Arc<Tiers>,
        sim: crate::sim::Simulation,
        expected_epoch: u64,
    ) -> std::io::Result<Self> {
        let task = Box::new(SimDiskWriter::new(Arc::clone(&tiers)));
        let writer_id = sim.core().register_writer(task, expected_epoch)?;
        Ok(Self {
            tiers,
            mode: DiskWriterMode::Simulated {
                sim,
                writer_id,
                epoch: expected_epoch,
            },
        })
    }

    /// Signals the writer to stop without waiting for `t4-disk-writer`, used when `ObjectCache`
    /// drops inline on `t4-io-worker`.
    fn stop_without_waiting(&self) {
        match &self.mode {
            DiskWriterMode::Threaded(_) => {
                self.tiers.disk().pending.mark_stopping();
            }
            #[cfg(feature = "simulation")]
            DiskWriterMode::Simulated { sim, writer_id, .. } => {
                sim.core().unregister_writer(*writer_id);
            }
        }
    }

    pub(super) fn stop(&self) {
        let files = &self.tiers.disk().files;
        if files.is_io_worker_thread() {
            // The writer can wait for this worker. It retains the file locks until exit.
            files.fail();
            self.stop_without_waiting();
            return;
        }
        let pending = &self.tiers.disk().pending;
        let panicked = match &self.mode {
            DiskWriterMode::Threaded(writer_thread) if thread::current().id() == *writer_thread => {
                // A shutdown waker can drop the cache after the guard publishes completion.
                // An earlier callback must leave the files open for the remaining batches.
                let Some(panicked) = pending.stop_from_writer_thread() else {
                    return;
                };
                panicked
            }
            // A join can deadlock if a shutdown waker needs a lock that the caller holds.
            DiskWriterMode::Threaded(_) => pending.stop_and_wait_for_writer_finished(),
            #[cfg(feature = "simulation")]
            DiskWriterMode::Simulated { sim, writer_id, .. } => {
                // Only explicit shutdown drains a simulated writer; Drop abandons unflushed
                // entries while preserving already-committed `<log>` records.
                sim.core().unregister_writer(*writer_id);
                files.abandon_unflushed();
                return;
            }
        };
        // A writer panic already failed the files before publishing completion.
        if !panicked {
            let _ = files.seal();
        }
    }

    #[cfg(feature = "simulation")]
    fn check_simulated_epoch(&self) -> Result<()> {
        if let DiskWriterMode::Simulated { sim, epoch, .. } = &self.mode
            && !sim.core().is_epoch_alive(*epoch)
        {
            self.tiers.disk().files.abandon_unflushed();
            return Err(crate::Error::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "simulated process crashed",
            )));
        }
        Ok(())
    }

    pub(super) async fn shutdown(&self) -> Result<()> {
        #[cfg(feature = "simulation")]
        self.check_simulated_epoch()?;

        let pending = &self.tiers.disk().pending;
        pending.mark_stopping();
        let panicked = pending.wait_for_writer_finished().await;

        #[cfg(feature = "simulation")]
        if let DiskWriterMode::Simulated { sim, writer_id, .. } = &self.mode {
            self.check_simulated_epoch()?;
            sim.core().unregister_writer(*writer_id);
        }

        if panicked {
            return Err(crate::Error::Io(std::io::Error::other(
                "the disk writer panicked",
            )));
        }
        Ok(())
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
    active_batch: Option<futures_util::future::BoxFuture<'static, QueueBatch<()>>>,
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
        // The future owns the Arc. Victims borrow it from dequeue through completion.
        let flush = self.active_batch.get_or_insert_with(|| {
            let tiers = Arc::clone(&self.tiers);
            Box::pin(async move {
                match tiers.disk().pending.try_take_batch(&tiers) {
                    QueueBatch::Ready(batch) => {
                        tiers.write_disk_batch(batch).await;
                        QueueBatch::Ready(())
                    }
                    QueueBatch::Empty => QueueBatch::Empty,
                    QueueBatch::Stopped => QueueBatch::Stopped,
                }
            })
        });
        self.wake_flag
            .0
            .store(false, std::sync::atomic::Ordering::Release);
        let waker = Waker::from(std::sync::Arc::clone(&self.wake_flag));
        let mut context = Context::from_waker(&waker);
        let Poll::Ready(outcome) = flush.as_mut().poll(&mut context) else {
            return true;
        };
        self.active_batch = None;
        match outcome {
            QueueBatch::Empty => return false,
            QueueBatch::Stopped => {
                self.finished = true;
                self.tiers.disk().pending.finish_writer(false);
            }
            QueueBatch::Ready(()) => self.tiers.disk().pending.completed(),
        }
        true
    }

    fn abort(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.active_batch = None;
        self.tiers.disk().files.abandon_unflushed();
        self.tiers
            .release_unwritten(self.tiers.disk().pending.abort_for_crash(&self.tiers));
    }

    fn on_panic(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.active_batch = None;
        self.tiers.writer_panicked();
        self.tiers.disk().pending.finish_writer(true);
    }
}

impl Tiers {
    fn writer_panicked(&self) {
        // Invalidate the log before waiters can observe an idle writer.
        self.disk().files.fail();
        self.release_unwritten(self.disk().pending.take_abandoned_on_panic(self));
    }

    fn run_writer_thread(tiers: Arc<Self>) {
        struct FinishGuard {
            tiers: Option<Arc<Tiers>>,
            pending: Arc<PendingDisk>,
            completed_normally: bool,
        }

        impl Drop for FinishGuard {
            fn drop(&mut self) {
                if let Some(tiers) = self.tiers.take() {
                    tiers.writer_panicked();
                }
                self.pending.finish_writer(!self.completed_normally);
            }
        }

        // Release the writer's `Arc<Tiers>` before publishing terminal lifecycle (both on normal
        // completion and on unwind): if a waker drops the last `ObjectCache` inline on
        // `t4-disk-writer`, `CacheFiles` and its file locks drop synchronously inside that `Drop`.
        let pending = Arc::clone(&tiers.disk().pending);
        let mut guard = FinishGuard {
            tiers: Some(tiers),
            pending,
            completed_normally: false,
        };
        let tiers = guard.tiers.as_ref().expect("held while writer runs");
        tiers.write_batches_until_stopped();
        if guard.pending.should_finalize_on_exit() {
            let _ = tiers.disk().files.seal();
        }
        drop(guard.tiers.take());
        guard.completed_normally = true;
    }

    fn write_batches_until_stopped(&self) {
        let wake = Waker::from(std::sync::Arc::new(WriterWake(thread::current())));
        let pending = &self.disk().pending;
        while let Some(batch) = pending.take_batch(self) {
            let mut flush = std::pin::pin!(self.write_disk_batch(batch));
            let mut context = Context::from_waker(&wake);
            loop {
                match flush.as_mut().poll(&mut context) {
                    Poll::Ready(()) => break,
                    Poll::Pending => thread::park(),
                }
            }
            pending.completed();
        }
    }

    fn release_unwritten(&self, writes: Vec<PendingWrite<'_>>) {
        for write in writes {
            match write {
                PendingWrite::Victim(victim) => victim.evict(),
                PendingWrite::Landed(landed) => self.leave_uncached(landed),
            }
        }
    }

    pub(super) async fn enqueue_landed(&self, landed: LandedBlock) {
        if let Err(landed) = self.disk().pending.enqueue_landed(landed).await {
            self.leave_uncached(landed);
        }
    }

    /// An unwritten fetch ends where another fetch cached it, if one did.
    fn leave_uncached(&self, landed: LandedBlock) {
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

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::pin::pin;
    use std::task::{Context, Poll, Wake, Waker};

    use super::*;
    use crate::cache::FileVersionId;
    use crate::cache::read_output::ReadOutput;

    fn memory_cache() -> super::super::ObjectCache {
        super::super::ObjectCache::open(
            NonZeroU32::MIN,
            None,
            Arc::new(crate::cache::policy::ClockPolicy::new(
                NonZeroU32::MIN,
                None,
            )),
            None,
            crate::io::time::Clock::default(),
            #[cfg(feature = "simulation")]
            None,
        )
        .unwrap()
    }

    fn landed_block(index: u32) -> LandedBlock {
        let key = BlockKey::new(FileVersionId::new(1), index);
        let mut pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
        pages.copy_in(0, &[0xAB; 4096]);
        LandedBlock::new(key, pages, None).expect("fresh landing has no lent slices")
    }

    struct RecordThreadWaker(mpsc::Sender<Option<String>>);

    impl Wake for RecordThreadWaker {
        fn wake(self: std::sync::Arc<Self>) {
            let _ = self.0.send(thread::current().name().map(str::to_owned));
        }
    }

    #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
    #[test]
    fn compaction_wakes_a_partial_batch_and_keeps_it_active_until_complete() {
        let pending = Arc::new(PendingDisk::new(
            16,
            NonZeroU32::new(2).unwrap(),
            #[cfg(feature = "simulation")]
            None,
        ));
        let key = BlockKey::new(FileVersionId::new(1), 0);
        assert!(matches!(
            pending.enqueue_victim(ChunkId::new(0), key),
            VictimEnqueue::Queued
        ));
        let timeout = std::time::Duration::from_secs(5);
        // The signal under the queue lock prevents hand-off before the worker waits.
        let (parked, wait) = mpsc::channel();
        pending.queue.lock().unwrap().on_wait = Some(parked.clone());
        let worker = Arc::clone(&pending);
        let (taken, ready) = mpsc::channel();
        let writer = thread::spawn(move || {
            let cache = memory_cache();
            let batch = worker.take_batch(&cache.tiers).unwrap();
            taken.send(batch.len()).unwrap();
        });
        wait.recv_timeout(timeout).unwrap();
        pending.request_compaction();
        assert_eq!(ready.recv_timeout(timeout).unwrap(), 1);
        writer.join().unwrap();

        pending.request_compaction();
        pending.completed();
        {
            let mut queue = pending.queue.lock().unwrap();
            assert!(!queue.active && queue.compaction_requested);
            queue.on_wait = Some(parked);
        }
        let observer = Arc::clone(&pending);
        let (idle, done) = mpsc::channel();
        let waiter = thread::spawn(move || {
            observer.wait_for_idle();
            idle.send(()).unwrap();
        });
        wait.recv_timeout(timeout).unwrap();
        assert!(done.is_empty());
        assert!(
            pending
                .take_batch(&memory_cache().tiers)
                .unwrap()
                .is_empty()
        );
        pending.completed();
        done.recv_timeout(timeout).unwrap();
        waiter.join().unwrap();
        assert!(!pending.queue.lock().unwrap().active);
    }

    #[test]
    fn lazy_waker_stays_unspawned_until_full_and_declines_cleanly_on_spawn_failure() {
        crate::io::test_schedule::TestSchedule::once(|| {
            let pending = PendingDisk::new(
                2,
                NonZeroU32::MIN,
                #[cfg(feature = "simulation")]
                None,
            );
            let noop = futures_util::task::noop_waker();
            let mut noop_cx = Context::from_waker(&noop);

            // 1. Enqueuing when `PendingDisk` has room spawns zero `t4-disk-waker` threads.
            assert!(matches!(
                pin!(pending.enqueue_landed(landed_block(0)))
                    .as_mut()
                    .poll(&mut noop_cx),
                Poll::Ready(Ok(()))
            ));
            assert!(!pending.has_waker_thread());

            // 2. If `t4-disk-waker` thread creation fails on a full queue, `enqueue_landed`
            //    returns `Err(block)` without registering a waiter that could run inline.
            pending.set_fail_waker_spawn(true);
            let returned = match pin!(pending.enqueue_landed(landed_block(1)))
                .as_mut()
                .poll(&mut noop_cx)
            {
                Poll::Ready(Err(block)) => block,
                other => panic!("expected declined Err(block), got {:?}", other.is_ready()),
            };
            returned.ended(None);
            assert!(!pending.has_waker_thread());
            assert!(pending.queue.lock().unwrap().waiting_landings.is_empty());

            // 3. Once thread creation succeeds, polling a full queue lazily starts
            //    `t4-disk-waker` and dispatches wakeups on that helper thread.
            pending.set_fail_waker_spawn(false);
            let (tx, rx) = mpsc::channel();
            let waker = Waker::from(std::sync::Arc::new(RecordThreadWaker(tx)));
            let mut wake_cx = Context::from_waker(&waker);
            let mut parked = pin!(pending.enqueue_landed(landed_block(2)));
            assert!(parked.as_mut().poll(&mut wake_cx).is_pending());
            assert!(pending.has_waker_thread());

            let cache = memory_cache();
            let batch = pending.take_batch(&cache.tiers).expect("queued block 0");
            assert_eq!(batch.len(), 1);
            assert_eq!(rx.recv().unwrap().as_deref(), Some("t4-disk-waker"));
            assert!(matches!(
                parked.as_mut().poll(&mut wake_cx),
                Poll::Ready(Ok(()))
            ));
        });
    }

    #[test]
    fn waker_channel_closes_on_finish_and_drop_without_blocking() {
        struct DropOwnerOnWake {
            owner: Mutex<Option<Arc<PendingDisk>>>,
            done: mpsc::Sender<Option<String>>,
        }

        impl Wake for DropOwnerOnWake {
            fn wake(self: std::sync::Arc<Self>) {
                let owner = self.owner.lock().unwrap().take();
                drop(owner);
                let _ = self.done.send(thread::current().name().map(str::to_owned));
            }
        }

        crate::io::test_schedule::TestSchedule::once(|| {
            let noop = futures_util::task::noop_waker();
            let mut noop_cx = Context::from_waker(&noop);

            // 1. `finish_writer` closes the waker channel so `t4-disk-waker` exits naturally and
            //    never respawns afterwards.
            {
                let pending = PendingDisk::new(
                    2,
                    NonZeroU32::MIN,
                    #[cfg(feature = "simulation")]
                    None,
                );
                let exited = pending.waker.exited_flag();
                assert!(matches!(
                    pin!(pending.enqueue_landed(landed_block(0)))
                        .as_mut()
                        .poll(&mut noop_cx),
                    Poll::Ready(Ok(()))
                ));
                {
                    let mut parked = pin!(pending.enqueue_landed(landed_block(1)));
                    assert!(parked.as_mut().poll(&mut noop_cx).is_pending());
                    assert!(pending.has_waker_thread());
                }

                pending.finish_writer(false);
                assert!(!pending.has_waker_thread());
                assert!(!pending.ensure_waker(), "closed waker must not respawn");
                while !exited.load(Ordering::Acquire) {
                    thread::yield_now();
                }
            }

            // 2. Dropping `PendingDisk` directly closes the channel so `t4-disk-waker` exits.
            {
                let pending = PendingDisk::new(
                    2,
                    NonZeroU32::MIN,
                    #[cfg(feature = "simulation")]
                    None,
                );
                let exited = pending.waker.exited_flag();
                assert!(matches!(
                    pin!(pending.enqueue_landed(landed_block(0)))
                        .as_mut()
                        .poll(&mut noop_cx),
                    Poll::Ready(Ok(()))
                ));
                {
                    let mut parked = pin!(pending.enqueue_landed(landed_block(1)));
                    assert!(parked.as_mut().poll(&mut noop_cx).is_pending());
                    assert!(pending.has_waker_thread());
                }

                drop(pending);
                while !exited.load(Ordering::Acquire) {
                    thread::yield_now();
                }
            }

            // 3. Dropping the last `Arc<PendingDisk>` inline on `t4-disk-waker` closes the
            //    channel cleanly without blocking or self-joining.
            {
                let pending = Arc::new(PendingDisk::new(
                    2,
                    NonZeroU32::MIN,
                    #[cfg(feature = "simulation")]
                    None,
                ));
                let exited = pending.waker.exited_flag();
                assert!(matches!(
                    pin!(pending.enqueue_landed(landed_block(0)))
                        .as_mut()
                        .poll(&mut noop_cx),
                    Poll::Ready(Ok(()))
                ));
                let (done_tx, done_rx) = mpsc::channel();
                let waker = Waker::from(std::sync::Arc::new(DropOwnerOnWake {
                    owner: Mutex::new(Some(Arc::clone(&pending))),
                    done: done_tx,
                }));
                let mut wake_cx = Context::from_waker(&waker);
                let wakers = {
                    let mut parked = pin!(pending.enqueue_landed(landed_block(1)));
                    assert!(parked.as_mut().poll(&mut wake_cx).is_pending());
                    assert!(pending.has_waker_thread());

                    let mut queue = pending.queue.lock().unwrap();
                    queue.waiting_landings.take_all()
                };
                pending.wake_all(wakers);
                drop(pending);

                assert_eq!(done_rx.recv().unwrap().as_deref(), Some("t4-disk-waker"));
                while !exited.load(Ordering::Acquire) {
                    thread::yield_now();
                }
            }
        });
    }

    #[cfg(all(unix, not(feature = "shuttle")))]
    #[test]
    fn dropping_final_cache_from_io_worker_waker_with_queued_write_batch_releases_flock() {
        use std::time::{Duration, Instant};

        use crate::cache::policy::{Admit, FixedPlacementPolicy, PlacementPolicy, TierSizes};
        use crate::cache::storage::{CacheFiles, DiskFile, ObjectCache};
        use crate::io::aligned_buf::AlignedBuf;
        use crate::io::file_system::FileSystem;

        struct DropCacheOnIoWorkerWake {
            cache: Mutex<Option<Arc<ObjectCache>>>,
            entered: mpsc::Sender<()>,
            go: Mutex<mpsc::Receiver<()>>,
            done: mpsc::Sender<(String, bool)>,
        }

        impl Wake for DropCacheOnIoWorkerWake {
            fn wake(self: std::sync::Arc<Self>) {
                let _ = self.entered.send(());
                let _ = self.go.lock().unwrap().recv();
                drop(self.cache.lock().unwrap().take());
                let name = std::thread::current().name().unwrap_or("").to_owned();
                let _ = self.done.send((name, std::thread::panicking()));
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let cache_path = dir.path().join("io-worker-drop.cache");
        let log_path = dir.path().join("io-worker-drop.log");
        let fs = FileSystem::default();
        let mib = crate::cache::BLOCK_SIZE_U64;
        // `queue_depth = 1` sets `max_batch = 1`, so two landed blocks form an active batch plus
        // a second queued batch waiting in `PendingDisk`.
        let disk = CacheFiles::open(
            &fs,
            &[DiskFile::new(cache_path.clone(), 4 * mib)],
            Some(&log_path),
            NonZeroU32::MIN,
            false,
        )
        .unwrap();
        let placement: Arc<dyn PlacementPolicy> = Arc::new(FixedPlacementPolicy::new(
            TierSizes::new(NonZeroU32::MIN, NonZeroU32::new(4)),
            Admit::Disk,
        ));
        let cache = Arc::new(
            ObjectCache::open(
                NonZeroU32::MIN,
                Some(disk),
                placement,
                None,
                crate::io::time::Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap(),
        );

        // Seed block 0 on disk so we can read it back via `t4-io-worker`.
        let file = cache.resolve(b"seed", Some("v1"), mib).unwrap();
        let block0_key = BlockKey::new(file.version().id(), 0);
        let mut seed_pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
        seed_pages.copy_in(0, &[0x55; 4096]);
        let seed_landed = LandedBlock::new(block0_key, seed_pages, None).unwrap();
        assert!(pollster::block_on(cache.tiers.disk().pending.enqueue_landed(seed_landed)).is_ok());
        cache.wait_for_disk_writes();

        let disk_chunk = match cache.tiers.blocks.get(block0_key) {
            Some(crate::cache::storage::index::Location::Disk(chunk)) => chunk,
            other => panic!("expected seed block on disk, got {other:?}"),
        };

        // Start a disk read whose waker runs on `t4-io-waker` and pauses before dropping `cache`.
        let (entered_tx, entered_rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let waker_state = std::sync::Arc::new(DropCacheOnIoWorkerWake {
            cache: Mutex::new(Some(Arc::clone(&cache))),
            entered: entered_tx,
            go: Mutex::new(go_rx),
            done: done_tx,
        });
        let waker = Waker::from(waker_state);
        let mut cx = Context::from_waker(&waker);
        {
            let reader = cache
                .tiers
                .disk()
                .files
                .read_chunk_handle(disk_chunk, block0_key)
                .unwrap();
            let buf = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
            let pause = cache.tiers.disk().files.pausing_next_read();
            let mut read_fut =
                Box::pin(cache.tiers.disk().files.read_into(&reader, 0, buf).unwrap());
            pause.wait_until_started();
            assert!(read_fut.as_mut().poll(&mut cx).is_pending());
            pause.resume();
            entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("t4-io-waker must invoke disk-read waker");
            drop(read_fut);
        }

        // Pause `t4-io-worker` on a second read so `t4-disk-writer` takes batch 1 and blocks on
        // `t4-io-worker` while batch 2 queues behind it in `PendingDisk`.
        let second_reader = cache
            .tiers
            .disk()
            .files
            .read_chunk_handle(disk_chunk, block0_key)
            .unwrap();
        let second_buf = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
        let hold_io_worker = cache.tiers.disk().files.pausing_next_read();
        let _second_read = cache
            .tiers
            .disk()
            .files
            .read_into(&second_reader, 0, second_buf)
            .unwrap();
        hold_io_worker.wait_until_started();
        drop(second_reader);

        let make_landed = |idx: u32| {
            let key = BlockKey::new(file.version().id(), idx);
            let mut pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
            pages.copy_in(0, &[idx as u8; 4096]);
            LandedBlock::new(key, pages, None).unwrap()
        };
        let pending = Arc::clone(&cache.tiers.disk().pending);
        assert!(pollster::block_on(pending.enqueue_landed(make_landed(1))).is_ok());
        let deadline = Instant::now() + Duration::from_secs(5);
        while !pending.queue.lock().unwrap().active && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            pending.queue.lock().unwrap().active,
            "t4-disk-writer must take batch 1 and block on paused t4-io-worker"
        );
        assert!(pollster::block_on(pending.enqueue_landed(make_landed(2))).is_ok());
        assert_eq!(pending.queue.lock().unwrap().blocks.len(), 1);
        drop(pending);

        // Drop the caller's handle and release `t4-io-worker` + `t4-io-waker` so the waker drops
        // the final cache cleanly.
        drop(cache);
        hold_io_worker.resume();
        go_tx.send(()).unwrap();
        assert_eq!(
            done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("ObjectCache::drop on t4-io-waker must not deadlock"),
            ("t4-io-waker".into(), false)
        );

        let probe = fs.open_existing(&cache_path, true).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while matches!(probe.try_lock(), Err(crate::Error::Busy)) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        probe
            .try_lock()
            .expect("flock must release after t4-disk-writer and t4-io-worker both finish");
    }

    #[cfg(all(unix, not(feature = "shuttle")))]
    #[test]
    fn dropping_final_cache_on_io_worker_thread_fails_files_without_deadlocking_writer() {
        use std::ptr::NonNull;
        use std::time::{Duration, Instant};

        use crate::cache::policy::{Admit, FixedPlacementPolicy, PlacementPolicy, TierSizes};
        use crate::cache::storage::index::PathTable;
        use crate::cache::storage::{CacheFiles, DiskFile, ObjectCache};
        use crate::io::aligned_buf::AlignedBuf;
        use crate::io::file_system::FileSystem;
        use crate::io::io_task::{FilePosition, PageWrite};

        struct DropOnIoWorker {
            _backing: Mutex<AlignedBuf>,
            cache: Mutex<Option<Arc<ObjectCache>>>,
            done: mpsc::Sender<(String, bool, bool)>,
        }

        impl Drop for DropOnIoWorker {
            fn drop(&mut self) {
                let Some(cache) = self.cache.lock().unwrap().take() else {
                    return;
                };
                let on_worker = cache.tiers.disk().files.is_io_worker_thread();
                drop(cache);
                let name = std::thread::current().name().unwrap_or("").to_owned();
                let _ = self.done.send((name, on_worker, std::thread::panicking()));
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let cache_path = dir.path().join("io-worker-inline-drop.cache");
        let log_path = dir.path().join("io-worker-inline-drop.log");
        let fs = FileSystem::default();
        let mib = crate::cache::BLOCK_SIZE_U64;
        let disk = CacheFiles::open(
            &fs,
            &[DiskFile::new(cache_path.clone(), 4 * mib)],
            Some(&log_path),
            NonZeroU32::MIN,
            false,
        )
        .unwrap();
        let placement: Arc<dyn PlacementPolicy> = Arc::new(FixedPlacementPolicy::new(
            TierSizes::new(NonZeroU32::MIN, NonZeroU32::new(4)),
            Admit::Disk,
        ));
        let cache = Arc::new(
            ObjectCache::open(
                NonZeroU32::MIN,
                Some(disk),
                placement,
                None,
                crate::io::time::Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap(),
        );

        // Seed block 0 on disk (leaving its `Add` entry buffered/unflushed in `<log>`).
        let file = cache.resolve(b"seed", Some("v1"), 3 * mib).unwrap();
        let block0_key = BlockKey::new(file.version().id(), 0);
        let mut seed_pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
        seed_pages.copy_in(0, &[0x55; 4096]);
        let seed_landed = LandedBlock::new(block0_key, seed_pages, None).unwrap();
        assert!(pollster::block_on(cache.tiers.disk().pending.enqueue_landed(seed_landed)).is_ok());
        cache.wait_for_disk_writes();

        let disk_chunk = match cache.tiers.blocks.get(block0_key) {
            Some(crate::cache::storage::index::Location::Disk(chunk)) => chunk,
            other => panic!("expected seed block on disk, got {other:?}"),
        };

        // Pause `t4-io-worker` on a read so we can queue `_trigger_write` (whose buffer guard
        // holds the final `Arc<ObjectCache>` and drops inline on `t4-io-worker`) ahead of
        // `t4-disk-writer`'s active batch 1.
        let reader = cache
            .tiers
            .disk()
            .files
            .read_chunk_handle(disk_chunk, block0_key)
            .unwrap();
        let read_buf = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
        let hold_io_worker = cache.tiers.disk().files.pausing_next_read();
        let _paused_read = cache
            .tiers
            .disk()
            .files
            .read_into(&reader, 0, read_buf)
            .unwrap();
        hold_io_worker.wait_until_started();
        drop(reader);

        let (done_tx, done_rx) = mpsc::channel();
        let mut backing = AlignedBuf::new_zeroed(crate::PAGE_SIZE_NZ_U32).unwrap();
        let ptr = NonNull::new(backing.as_mut_ptr()).unwrap();
        let guard = std::sync::Arc::new(DropOnIoWorker {
            _backing: Mutex::new(backing),
            cache: Mutex::new(Some(Arc::clone(&cache))),
            done: done_tx,
        });
        // SAFETY: `ptr` points to `_backing`, which stays valid for `PAGE_SIZE` bytes until
        // `guard` drops after the write completes.
        let lent = unsafe { AlignedBuf::lent(ptr, crate::PAGE_SIZE_NZ_U32, guard) };
        {
            let noop = Waker::noop();
            let mut cx = Context::from_waker(noop);
            let mut trigger = Box::pin(cache.tiers.disk().files.write_batch(vec![PageWrite {
                buf: lent,
                at: FilePosition::new(0, 3 * mib + crate::PAGE_SIZE_U64),
            }]));
            assert!(trigger.as_mut().poll(&mut cx).is_pending());
        }

        let make_landed = |idx: u32| {
            let key = BlockKey::new(file.version().id(), idx);
            let mut pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
            pages.copy_in(0, &[idx as u8; 4096]);
            LandedBlock::new(key, pages, None).unwrap()
        };
        let pending = Arc::clone(&cache.tiers.disk().pending);
        assert!(pollster::block_on(pending.enqueue_landed(make_landed(1))).is_ok());
        let deadline = Instant::now() + Duration::from_secs(5);
        while !pending.queue.lock().unwrap().active && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            pending.queue.lock().unwrap().active,
            "t4-disk-writer must take batch 1 and block on paused t4-io-worker"
        );
        assert!(pollster::block_on(pending.enqueue_landed(make_landed(2))).is_ok());
        drop(pending);

        drop(cache);
        hold_io_worker.resume();
        assert_eq!(
            done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("dropping final ObjectCache inline on t4-io-worker must not deadlock"),
            ("t4-io-worker".into(), true, false)
        );

        let mut reopened = CacheFiles::open(
            &fs,
            &[DiskFile::new(cache_path, 4 * mib)],
            Some(&log_path),
            NonZeroU32::MIN,
            false,
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while matches!(reopened, Err(crate::Error::Busy)) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
            reopened = CacheFiles::open(
                &fs,
                &[DiskFile::new(
                    dir.path().join("io-worker-inline-drop.cache"),
                    4 * mib,
                )],
                Some(&log_path),
                NonZeroU32::MIN,
                false,
            );
        }
        let mut reopened = reopened.expect("flock must release after writer and io-worker exit");
        let paths = PathTable::with_capacity(
            std::num::NonZeroUsize::new(PathTable::DEFAULT_MIN_CAPACITY).unwrap(),
        );
        assert!(
            reopened.restore_paths(&paths).is_empty(),
            "inline t4-io-worker drop must fail files rather than sealing unflushed Add entries"
        );
    }
}

#[cfg(all(test, unix, feature = "object-store", not(feature = "shuttle")))]
mod restart_tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Duration;

    use bytes::Bytes;
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
    use pollster::block_on;

    use crate::cache::BLOCK_SIZE_U64 as MIB;
    use crate::cache::T4Caching;
    use crate::cache::policy::{
        Admit, BlockKey, BlockRead, ChunkId, ClockPolicy, DiskHit, MemoryVictim, PlacementPolicy,
        Tier,
    };

    struct DiskAdmission<F> {
        clock: ClockPolicy,
        on_disk: F,
    }

    impl<F: Fn() + Send + Sync> PlacementPolicy for DiskAdmission<F> {
        fn on_memory_hit(&self, _: ChunkId, _: &BlockRead<'_>) {}
        fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
            DiskHit::Stay
        }
        fn on_remote_read(&self, _: &BlockRead<'_>) -> Admit {
            Admit::Disk
        }
        fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
            self.clock.on_admit(tier, chunk, block);
            if tier == Tier::Disk {
                (self.on_disk)();
            }
        }
        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            self.clock.pick_memory_victims(count)
        }
        fn pick_disk_victims(&self, _: usize) -> Vec<ChunkId> {
            Vec::new()
        }
    }

    fn open(
        dir: &tempfile::TempDir,
        backend: &Arc<InMemory>,
        on_admit: impl Fn() + Send + Sync + 'static,
    ) -> T4Caching {
        T4Caching::builder(backend.clone())
            .with_memory_capacity(MIB)
            .with_disk_file(dir.path().join("data"), 4 * MIB)
            .with_log_file(dir.path().join("log"))
            .with_queue_depth(1)
            .with_direct_io(false)
            .with_placement_policy(move |sizes| DiskAdmission {
                clock: ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks()),
                on_disk: on_admit,
            })
            .build()
            .unwrap()
    }

    #[test]
    fn writer_panic_evicts_victims_still_in_the_queue() {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(InMemory::new());
        let path = Path::from("disk");
        block_on(backend.put(&path, Bytes::from_static(b"disk").into())).unwrap();
        let (entered, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let wait = Mutex::new(wait);
        let timeout = Duration::from_secs(5);
        let cache = open(&dir, &backend, move || {
            entered.send(()).unwrap();
            wait.lock().unwrap().recv_timeout(timeout).unwrap();
            panic!("disk admission failed");
        });
        let store = cache.cache_store();
        let owner = store.owned().unwrap();
        let tiers = &owner.tiers;
        let file = owner.resolve(b"memory", Some("v1"), 64).unwrap();
        let block = BlockKey::new(file.version().id(), 0);
        tiers.publish_memory(&tiers.memory.allocate().unwrap().publish(block), None);

        block_on(cache.get_range(&path, 0..4)).unwrap();
        ready.recv_timeout(timeout).unwrap();
        assert!(tiers.allocate_memory().is_none());
        let pending = &tiers.disk().pending;
        assert_eq!(pending.queue.lock().unwrap().blocks.len(), 1);
        assert!(tiers.placement.pick_memory_victims(1).is_empty());
        release.send(()).unwrap();
        assert!(block_on(pending.wait_for_writer_finished()));
        assert!(tiers.disk().files.is_closed());

        assert_eq!(tiers.blocks.get(block), None);
        assert_eq!(tiers.memory.free_count(), 1);
        assert!(tiers.placement.pick_memory_victims(1).is_empty());
    }

    #[test]
    fn writer_self_drop_with_second_queued_batch() {
        self_drop(false);
    }

    #[test]
    fn panic_after_writer_self_drop_invalidates_the_log() {
        self_drop(true);
    }

    fn self_drop(panic_after_drop: bool) {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(InMemory::new());
        let path = Path::from("two-blocks");
        block_on(backend.put(&path, Bytes::from(vec![7; 2 * MIB as usize]).into())).unwrap();
        let meta = block_on(backend.head(&path)).unwrap();
        let (send, receive) = mpsc::channel::<T4Caching>();
        // The first callback takes the final handle only after the second batch enters the queue.
        let first = Mutex::new(Some(receive));
        let cache = open(&dir, &backend, move || {
            if let Some(rx) = first.lock().unwrap().take() {
                drop(rx.recv_timeout(Duration::from_secs(5)).unwrap());
                assert!(!panic_after_drop, "panic after final drop");
            }
        });
        let pending = Arc::clone(&cache.cache_store().owned().unwrap().tiers.disk().pending);
        block_on(cache.get_range(&path, 0..MIB)).unwrap();
        block_on(cache.get_range(&path, MIB..2 * MIB)).unwrap();
        assert_eq!(pending.queue.lock().unwrap().blocks.len(), 1);
        send.send(cache).unwrap();
        assert_eq!(
            block_on(pending.wait_for_writer_finished()),
            panic_after_drop
        );
        if panic_after_drop {
            assert_eq!(std::fs::metadata(dir.path().join("log")).unwrap().len(), 0);
            return;
        }

        let reopened = open(&dir, &backend, || {});
        block_on(backend.delete(&path)).unwrap();
        let file = reopened.open_listed(meta);
        assert_eq!(block_on(file.read(0..1, None)).unwrap()[0], 7);
        assert_eq!(block_on(file.read(MIB..MIB + 1, None)).unwrap()[0], 7);
    }

    #[test]
    fn failed_log_overwrite_restart_does_not_resurrect_old_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(InMemory::new());
        let path = Path::from("target");
        let other = Path::from("other");
        for key in [&path, &other] {
            block_on(backend.put(key, Bytes::from_static(b"old").into())).unwrap();
        }
        let stale = block_on(backend.head(&path)).unwrap();
        let first = AtomicBool::new(true);
        let cache = open(&dir, &backend, move || {
            assert!(first.swap(false, Ordering::Relaxed), "writer panic");
        });
        block_on(cache.get_range(&path, 0..3)).unwrap();
        cache.cache_store().owned().unwrap().wait_for_disk_writes();
        block_on(cache.get_range(&other, 0..3)).unwrap();
        assert!(block_on(cache.shutdown()).is_err());
        block_on(cache.put(&path, Bytes::from_static(b"new").into())).unwrap();
        drop(cache);

        let reopened = open(&dir, &backend, || {});
        let result = block_on(reopened.open_listed(stale).read(0..3, None));
        assert!(
            matches!(result, Err(object_store::Error::Precondition { .. })),
            "{result:?}"
        );
    }

    #[cfg(feature = "simulation")]
    #[test]
    fn simulated_drop_and_crash_abandon_unflushed_log_add_while_shutdown_persists_it() {
        #[derive(Clone, Copy)]
        enum Exit {
            UngracefulDrop,
            CrashedProcess,
            CleanShutdown,
        }

        for exit in [
            Exit::UngracefulDrop,
            Exit::CrashedProcess,
            Exit::CleanShutdown,
        ] {
            let sim = crate::sim::Simulation::new(7);
            let backend = Arc::new(InMemory::new());
            let path = Path::from("persisted");
            block_on(backend.put(&path, Bytes::from_static(b"hello").into())).unwrap();
            let meta = block_on(backend.head(&path)).unwrap();

            let build = || {
                T4Caching::builder(backend.clone())
                    .with_simulation(&sim)
                    .with_memory_capacity(MIB)
                    .with_disk_file("sim.cache", 2 * MIB)
                    .with_log_file("sim.log")
                    .with_placement_policy(|sizes| {
                        crate::cache::policy::FixedPlacementPolicy::new(sizes, Admit::Disk)
                    })
                    .build()
                    .unwrap()
            };

            let cache = build();
            assert_eq!(
                block_on(cache.get_range(&path, 0..5)).unwrap(),
                Bytes::from_static(b"hello")
            );
            sim.run_until_idle();
            match exit {
                Exit::UngracefulDrop => {}
                Exit::CrashedProcess => {
                    sim.crash_process();
                    assert!(
                        cache
                            .cache_store()
                            .local_cache()
                            .unwrap()
                            .tiers
                            .disk()
                            .files
                            .is_closed(),
                        "simulated process crash must close CacheFiles immediately before Drop"
                    );
                    assert!(block_on(cache.shutdown()).is_err());
                }
                Exit::CleanShutdown => block_on(cache.shutdown()).unwrap(),
            }
            drop(cache);

            block_on(backend.delete(&path)).unwrap();
            let reopened = build();
            // Re-read using the original version metadata: clean `shutdown()` sealed the buffered
            // `LogEntry::Add` so disk serves warm without touching `backend`; ungraceful `Drop`
            // and `crash_process()` called `abandon_unflushed()`, so `backend` returns NotFound.
            let read_after_reboot = block_on(reopened.open_listed(meta).read(0..5, None));
            if matches!(exit, Exit::CleanShutdown) {
                assert_eq!(read_after_reboot.unwrap(), Bytes::from_static(b"hello"));
            } else {
                assert!(
                    matches!(read_after_reboot, Err(object_store::Error::NotFound { .. })),
                    "simulated exit must abandon unflushed LogEntry::Add instead of sealing: {read_after_reboot:?}"
                );
            }
        }
    }
}
