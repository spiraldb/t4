use std::future::poll_fn;
use std::num::NonZeroU32;
#[cfg(feature = "simulation")]
use std::sync::atomic::AtomicBool;
#[cfg(feature = "simulation")]
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use super::Tiers;
use super::publication::Victim;
use crate::cache::BlockKey;
use crate::cache::ChunkId;
use crate::cache::storage::disk::CacheFiles;
use crate::cache::storage::in_flight::WakerSlots;
use crate::io::error::Result;
use crate::io::sync::Arc;
use crate::io::sync::Condvar;
use crate::io::sync::Mutex;
#[cfg(test)]
use crate::io::sync::mpsc;
use crate::io::sync::thread::Thread;
use crate::io::sync::thread::ThreadId;
use crate::io::sync::thread::{self};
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

    pub(super) fn request_partial_flush(&self) {
        self.pending.request_partial_flush();
    }

    #[cfg(feature = "simulation")]
    pub(super) fn step_writer(&self) {
        self.pending.auto_step_if_enabled();
    }

    #[cfg(any(
        all(unix, test),
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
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
    #[expect(
        clippy::unwrap_used,
        reason = "A poisoned lock invalidates the protected state."
    )]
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
    /// The last cache handle dropped on the writer thread. The writer must seal the files.
    Finalizing,
    Finished,
    Panicked,
}

impl WriterLifecycle {
    fn finished_panicked(self) -> Option<bool> {
        match self {
            Self::Running | Self::Stopping | Self::Finalizing => None,
            Self::Finished => Some(false),
            Self::Panicked => Some(true),
        }
    }
}

#[derive(Default, PartialEq, Eq)]
enum FlushRequest {
    #[default]
    None,
    Partial,
    Compact,
}

#[derive(Default)]
struct DiskQueue {
    #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
    on_wait: Option<mpsc::Sender<()>>,
    blocks: Vec<QueuedWrite>,
    active: bool,
    flush: FlushRequest,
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

#[must_use = "Guard the victims before the first wake."]
struct Dequeued {
    blocks: Vec<QueuedWrite>,
    wakers: Vec<Waker>,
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
    #[expect(clippy::unwrap_used, reason = "The test waits for this signal.")]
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
            self.request_flush();
            return EnqueueOutcome::Enqueued;
        }
        EnqueueOutcome::Full(block)
    }

    fn request_flush(&mut self) {
        if self.flush == FlushRequest::None {
            self.flush = FlushRequest::Partial;
        }
    }

    fn try_take_batch(&mut self, batch_size: usize) -> QueueBatch<Dequeued> {
        let stopping = self.lifecycle != WriterLifecycle::Running;
        if self.blocks.is_empty() && self.flush != FlushRequest::Compact {
            return if stopping {
                QueueBatch::Stopped
            } else {
                QueueBatch::Empty
            };
        }
        let drain = stopping || self.flush != FlushRequest::None;
        if !drain && self.blocks.len() < batch_size {
            return QueueBatch::Empty;
        }
        self.active = true;
        self.flush = FlushRequest::None;
        let count = if drain { self.blocks.len() } else { batch_size };
        QueueBatch::Ready(Dequeued {
            wakers: self.waiting_landings.take_all(),
            blocks: self.blocks.drain(..count).collect(),
        })
    }

    #[cfg(feature = "simulation")]
    fn has_ready_work(&self, batch_size: usize) -> bool {
        match self.lifecycle {
            WriterLifecycle::Running => {
                self.flush != FlushRequest::None || self.blocks.len() >= batch_size
            }
            WriterLifecycle::Stopping | WriterLifecycle::Finalizing => true,
            WriterLifecycle::Finished | WriterLifecycle::Panicked => false,
        }
    }
}

pub(super) enum VictimEnqueue {
    Queued,
    Full,
    Closed,
}

#[expect(
    clippy::unwrap_used,
    reason = "A poisoned lock invalidates the queue state."
)]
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
    #[expect(
        clippy::expect_used,
        reason = "Only the final poll consumes the block."
    )]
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
    /// loses it. Victims wait for a full batch, an exhausted memory-eviction flush, a compaction
    /// hand-off, or for the writer to stop: a drop writes all.
    fn take_batch(&self) -> Option<Dequeued> {
        let mut queue = self.queue.lock().unwrap();
        loop {
            match queue.try_take_batch(self.batch_size) {
                QueueBatch::Ready(batch) => return Some(batch),
                QueueBatch::Stopped => return None,
                QueueBatch::Empty => {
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
    fn try_take_batch(&self) -> QueueBatch<Dequeued> {
        self.queue.lock().unwrap().try_take_batch(self.batch_size)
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
            queue.lifecycle = WriterLifecycle::Finalizing;
        }
        panicked
    }

    fn should_finalize_on_exit(&self) -> bool {
        self.queue.lock().unwrap().lifecycle == WriterLifecycle::Finalizing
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

    fn take_abandoned_on_panic(&self) -> Dequeued {
        let mut queue = self.queue.lock().unwrap();
        queue.active = false;
        queue.request_stop();
        Dequeued {
            blocks: std::mem::take(&mut queue.blocks),
            wakers: Vec::new(),
        }
    }

    #[cfg(feature = "simulation")]
    fn abort_for_crash(&self) -> Dequeued {
        let mut queue = self.queue.lock().unwrap();
        queue.active = false;
        queue.lifecycle = WriterLifecycle::Finished;
        self.changed.notify_all();
        let mut wakers = queue.waiting_landings.take_all();
        wakers.extend(queue.shutdown_wakers.take_all());
        Dequeued {
            blocks: std::mem::take(&mut queue.blocks),
            wakers,
        }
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
        if queue.lifecycle.finished_panicked().is_none() {
            queue.flush = FlushRequest::Compact;
            self.changed.notify_all();
        }
    }

    fn completed(&self) {
        let mut queue = self.queue.lock().unwrap();
        queue.active = false;
        self.changed.notify_all();
    }

    fn request_partial_flush(&self) {
        {
            let mut queue = self.queue.lock().unwrap();
            if !queue.blocks.is_empty() && queue.lifecycle == WriterLifecycle::Running {
                queue.request_flush();
                self.changed.notify_all();
            }
        }
        #[cfg(feature = "simulation")]
        self.auto_step_if_enabled();
    }

    /// Flushes any parked partial victim batch and blocks until no batch is active or queued (or
    /// the writer has terminated).
    #[cfg(any(
        all(unix, test),
        all(test, feature = "shuttle"),
        feature = "__fuzz",
        feature = "simulation"
    ))]
    fn wait_for_idle(&self) {
        self.request_partial_flush();
        let mut queue = self.queue.lock().unwrap();
        while queue.active
            || (queue.lifecycle.finished_panicked().is_none()
                && (queue.flush == FlushRequest::Compact || !queue.blocks.is_empty()))
        {
            #[cfg(feature = "simulation")]
            if let Some(sim) = &self.sim {
                drop(queue);
                if sim.step() {
                    queue = self.queue.lock().unwrap();
                    continue;
                }
                break;
            }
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
            .spawn(move || Self::run_writer_thread(writing))?;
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
            drop(files.seal());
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
struct SimWriterWakeFlag(AtomicBool);

#[cfg(feature = "simulation")]
impl Wake for SimWriterWakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[cfg(feature = "simulation")]
struct SimDiskWriter {
    tiers: Arc<Tiers>,
    active_batch: Option<futures_util::future::BoxFuture<'static, QueueBatch<()>>>,
    wake_flag: Arc<SimWriterWakeFlag>,
    finished: bool,
}

#[cfg(feature = "simulation")]
impl SimDiskWriter {
    fn new(tiers: Arc<Tiers>) -> Self {
        Self {
            tiers,
            active_batch: None,
            wake_flag: Arc::new(SimWriterWakeFlag(AtomicBool::new(false))),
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
            return self.wake_flag.0.load(Ordering::Acquire);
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
                match tiers.disk().pending.try_take_batch() {
                    QueueBatch::Ready(batch) => {
                        tiers.write_disk_batch(tiers.guard_batch(batch)).await;
                        QueueBatch::Ready(())
                    }
                    QueueBatch::Empty => QueueBatch::Empty,
                    QueueBatch::Stopped => QueueBatch::Stopped,
                }
            })
        });
        self.wake_flag.0.store(false, Ordering::Release);
        let waker = Waker::from(Arc::clone(&self.wake_flag));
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
            .release_unwritten(self.tiers.disk().pending.abort_for_crash());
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

impl DiskWriter {
    #[expect(
        clippy::expect_used,
        reason = "The guard retains the tiers until the writer exits."
    )]
    fn run_writer_thread(tiers: Arc<Tiers>) {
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
            drop(tiers.disk().files.seal());
        }
        drop(guard.tiers.take());
        guard.completed_normally = true;
    }
}

impl Tiers {
    fn writer_panicked(&self) {
        // Invalidate the log before waiters can observe an idle writer.
        self.disk().files.fail();
        self.retire_unreachable();
        self.release_unwritten(self.disk().pending.take_abandoned_on_panic());
    }

    fn write_batches_until_stopped(&self) {
        let wake = Waker::from(Arc::new(WriterWake(thread::current())));
        let pending = &self.disk().pending;
        while let Some(batch) = pending.take_batch() {
            let mut flush = std::pin::pin!(self.write_disk_batch(self.guard_batch(batch)));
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

    /// The mutex is free. Guard every victim before a waker can run.
    fn guard_batch(&self, batch: Dequeued) -> Vec<PendingWrite<'_>> {
        let writes = batch
            .blocks
            .into_iter()
            .map(|entry| match entry {
                QueuedWrite::Victim(chunk, block) => {
                    PendingWrite::Victim(self.memory_placement().victim(chunk, block))
                }
                QueuedWrite::Landed(landed) => PendingWrite::Landed(landed),
            })
            .collect();
        self.disk().pending.wake_all(batch.wakers);
        writes
    }

    fn release_unwritten(&self, batch: Dequeued) {
        for write in self.guard_batch(batch) {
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
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[cfg(all(unix, feature = "object-store", not(feature = "shuttle")))]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod restart_tests {
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::sync::mpsc;
    use std::time::Duration;

    use bytes::Bytes;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use pollster::block_on;

    use crate::cache::BLOCK_SIZE_U64 as MIB;
    use crate::cache::T4Caching;
    use crate::cache::policy::Admit;
    use crate::cache::policy::BlockKey;
    use crate::cache::policy::BlockRead;
    use crate::cache::policy::ChunkId;
    use crate::cache::policy::ClockPolicy;
    use crate::cache::policy::DiskHit;
    #[cfg(feature = "simulation")]
    use crate::cache::policy::FixedPlacementPolicy;
    use crate::cache::policy::MemoryVictim;
    use crate::cache::policy::PlacementPolicy;
    use crate::cache::policy::Tier;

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
        T4Caching::builder(Arc::<InMemory>::clone(backend))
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
        let owner = store.local_cache().unwrap();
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
        let pending = Arc::clone(
            &cache
                .cache_store()
                .local_cache()
                .unwrap()
                .tiers
                .disk()
                .pending,
        );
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
        cache
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();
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
                T4Caching::builder(Arc::<InMemory>::clone(&backend))
                    .with_simulation(&sim)
                    .with_memory_capacity(MIB)
                    .with_disk_file("sim.cache", 2 * MIB)
                    .with_log_file("sim.log")
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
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
