use std::future::poll_fn;
use std::num::NonZeroU32;
use std::sync::PoisonError;
use std::task::{Context, Poll, Wake, Waker};

use super::Tiers;
use crate::cache::policy::Tier;
use crate::cache::storage::in_flight::WakerSlots;
use crate::cache::{BlockKey, ChunkId};
use crate::io::error::Result;
#[cfg(test)]
use crate::io::sync::atomic::Ordering;
#[cfg(test)]
use crate::io::sync::mpsc;
use crate::io::sync::thread::{self, Thread, ThreadId};
use crate::io::sync::{Arc, Condvar, Mutex, MutexGuard, catch_foreign_unwind};
use crate::io::waker_relay::WakerRelay;

mod landed_block;

pub(super) use landed_block::LandedBlock;

pub(super) struct PendingDisk {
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
            || self.pending.lock_queue(),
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
    /// The writer left the queue but still owes shutdown notifications.
    Drained,
    Finished,
    Panicked,
}

impl WriterLifecycle {
    fn finished_panicked(self) -> Option<bool> {
        match self {
            Self::Running | Self::Stopping | Self::Drained => None,
            Self::Finished => Some(false),
            Self::Panicked => Some(true),
        }
    }
}

#[derive(Default)]
struct DiskQueue {
    #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
    on_wait: Option<mpsc::Sender<()>>,
    blocks: Vec<PendingWrite>,
    active: bool,
    flush_partial: bool,
    compact_after_batch: bool,
    finalize_on_exit: bool,
    lifecycle: WriterLifecycle,
    /// Landings waiting for room in the queue; removed on future cancellation.
    waiting_landings: WakerSlots,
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
    Ready(Vec<PendingWrite>),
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
            self.blocks.push(PendingWrite::Landed(block));
            return EnqueueOutcome::Enqueued;
        }
        EnqueueOutcome::Full(block)
    }

    fn try_take_batch(&mut self, batch_size: usize, max_batch: usize) -> (QueueBatch, Vec<Waker>) {
        let stopping = self.lifecycle != WriterLifecycle::Running;
        if self.blocks.is_empty() && !self.compact_after_batch {
            return if stopping {
                self.lifecycle = WriterLifecycle::Drained;
                (QueueBatch::Stopped, Vec::new())
            } else {
                (QueueBatch::Empty, Vec::new())
            };
        }
        let drain = stopping || self.needs_partial_batch();
        if drain || self.blocks.len() >= batch_size {
            self.active = true;
            self.compact_after_batch = false;
            let most = if drain { max_batch } else { batch_size };
            let size = self.blocks.len().min(most);
            let blocks = self.blocks.drain(..size).collect();
            if self.blocks.is_empty() {
                self.flush_partial = false;
            }
            return (QueueBatch::Ready(blocks), self.waiting_landings.take_all());
        }
        (QueueBatch::Empty, Vec::new())
    }

    fn needs_partial_batch(&self) -> bool {
        self.compact_after_batch
            || (self.flush_partial && !self.blocks.is_empty())
            || self.blocks.iter().any(PendingWrite::is_landed)
    }

    #[cfg(feature = "simulation")]
    fn has_ready_work(&self, batch_size: usize) -> bool {
        match self.lifecycle {
            WriterLifecycle::Running => {
                self.blocks.len() >= batch_size || self.needs_partial_batch()
            }
            WriterLifecycle::Stopping => true,
            WriterLifecycle::Drained | WriterLifecycle::Finished | WriterLifecycle::Panicked => {
                false
            }
        }
    }
}

pub(super) enum VictimEnqueue {
    Queued,
    Full,
    Closed,
}

pub(super) enum CompactionHandOff {
    /// The writer exited. The caller compacts the log.
    Inline,
    /// An active or stopping batch will compact `<log>` before going idle.
    Deferred,
    /// The writer woke for compaction.
    WokeWriter,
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

    fn lock_queue(&self) -> MutexGuard<'_, DiskQueue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait_for_change<'a>(&self, queue: MutexGuard<'a, DiskQueue>) -> MutexGuard<'a, DiskQueue> {
        self.changed
            .wait(queue)
            .unwrap_or_else(PoisonError::into_inner)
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
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn enqueue(&self, chunk: ChunkId, block: BlockKey) -> bool {
        matches!(self.enqueue_victim(chunk, block), VictimEnqueue::Queued)
    }

    pub(super) fn enqueue_victim(&self, chunk: ChunkId, block: BlockKey) -> VictimEnqueue {
        let mut queue = self.lock_queue();
        if queue.lifecycle != WriterLifecycle::Running {
            return VictimEnqueue::Closed;
        }
        if queue.blocks.len() >= self.max_batch {
            return VictimEnqueue::Full;
        }
        queue.blocks.push(PendingWrite::Victim { chunk, block });
        self.changed.notify_all();
        VictimEnqueue::Queued
    }

    fn try_push_landed(&self, block: LandedBlock) -> EnqueueOutcome {
        let mut queue = self.lock_queue();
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
                    || self.lock_queue(),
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
    fn take_batch(&self) -> Option<Vec<PendingWrite>> {
        let mut queue = self.lock_queue();
        loop {
            match queue.try_take_batch(self.batch_size, self.max_batch) {
                (QueueBatch::Ready(blocks), waiting_landings) => {
                    drop(queue);
                    self.wake_all(waiting_landings);
                    return Some(blocks);
                }
                (QueueBatch::Stopped, _) => return None,
                (QueueBatch::Empty, _) => {
                    #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
                    queue.signal_wait();
                    queue = self.wait_for_change(queue);
                }
            }
        }
    }

    #[cfg(feature = "simulation")]
    fn has_ready_batch(&self) -> bool {
        self.lock_queue().has_ready_work(self.batch_size)
    }

    #[cfg(feature = "simulation")]
    fn try_take_batch(&self) -> QueueBatch {
        let (batch, waiting_landings) = self
            .lock_queue()
            .try_take_batch(self.batch_size, self.max_batch);
        self.wake_all(waiting_landings);
        batch
    }

    fn mark_stopping(&self) {
        let mut queue = self.lock_queue();
        queue.request_stop();
        self.changed.notify_all();
    }

    fn stop_and_wait_for_writer_finished(&self) -> bool {
        let mut queue = self.lock_queue();
        queue.request_stop();
        self.changed.notify_all();
        loop {
            if let Some(panicked) = queue.lifecycle.finished_panicked() {
                return panicked;
            }
            queue = self.wait_for_change(queue);
        }
    }

    fn finish_writer(&self, panicked: bool) {
        let landing_wakers = {
            let mut queue = self.lock_queue();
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
            let mut queue = self.lock_queue();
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

    fn take_abandoned_on_panic(&self) -> Vec<PendingWrite> {
        let mut queue = self.lock_queue();
        queue.active = false;
        queue.request_stop();
        std::mem::take(&mut queue.blocks)
    }

    #[cfg(feature = "simulation")]
    fn abort_for_crash(&self) -> Vec<PendingWrite> {
        let (blocks, wakers) = {
            let mut queue = self.lock_queue();
            queue.active = false;
            queue.lifecycle = WriterLifecycle::Finished;
            self.changed.notify_all();
            let mut wakers = queue.waiting_landings.take_all();
            wakers.extend(queue.shutdown_wakers.take_all());
            (std::mem::take(&mut queue.blocks), wakers)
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
                if let Some(panicked) = self.lock_queue().lifecycle.finished_panicked() {
                    return Poll::Ready(panicked);
                }
                if self.auto_step_if_enabled() > 0 {
                    continue;
                }
                return WakerSlots::poll_locked(
                    &mut slot.slot,
                    context,
                    || self.lock_queue(),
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

    /// An idle writer takes an empty batch for compaction alone.
    pub(super) fn hand_off_compaction(&self) -> CompactionHandOff {
        let mut queue = self.lock_queue();
        if matches!(
            queue.lifecycle,
            WriterLifecycle::Drained | WriterLifecycle::Finished | WriterLifecycle::Panicked
        ) {
            return CompactionHandOff::Inline;
        }
        if std::mem::replace(&mut queue.compact_after_batch, true) || queue.active {
            return CompactionHandOff::Deferred;
        }
        self.changed.notify_all();
        CompactionHandOff::WokeWriter
    }

    fn completed(&self) -> bool {
        let mut queue = self.lock_queue();
        if std::mem::take(&mut queue.compact_after_batch) {
            return false;
        }
        queue.active = false;
        self.changed.notify_all();
        true
    }

    /// Flushes any parked partial victim batch and blocks until no batch is active or queued (or
    /// the writer has terminated).
    #[cfg(any(all(unix, test), all(test, feature = "shuttle"), feature = "__fuzz"))]
    pub(in crate::cache) fn wait_for_idle(&self) {
        {
            let mut queue = self.lock_queue();
            if !queue.blocks.is_empty() && queue.lifecycle == WriterLifecycle::Running {
                queue.flush_partial = true;
                self.changed.notify_all();
            }
        }
        #[cfg(feature = "simulation")]
        self.auto_step_if_enabled();
        let mut queue = self.lock_queue();
        while queue.active
            || (queue.lifecycle != WriterLifecycle::Finished
                && queue.lifecycle != WriterLifecycle::Panicked
                && (!queue.blocks.is_empty() || queue.compact_after_batch))
        {
            #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
            queue.signal_wait();
            queue = self.wait_for_change(queue);
        }
    }
}

pub(super) struct DiskWriter {
    tiers: Arc<Tiers>,
    mode: DiskWriterMode,
}

pub(super) enum StopDisposition {
    SealNow,
    MarkFailedNow,
    #[cfg(feature = "simulation")]
    AbandonUnflushedNow,
    DeferredToWriterExit,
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
    pub(super) fn stop_without_waiting(&self) {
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

    pub(super) fn stop(&self) -> StopDisposition {
        let pending = &self.tiers.disk().pending;
        let panicked = match &self.mode {
            DiskWriterMode::Threaded(writer_thread) if thread::current().id() == *writer_thread => {
                // A shutdown waker can drop the cache after the guard publishes completion.
                // An earlier callback must leave the files open for the remaining batches.
                let mut queue = pending.lock_queue();
                let Some(panicked) = queue.lifecycle.finished_panicked() else {
                    queue.request_stop();
                    queue.finalize_on_exit = true;
                    return StopDisposition::DeferredToWriterExit;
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
                return StopDisposition::AbandonUnflushedNow;
            }
        };
        if panicked {
            StopDisposition::MarkFailedNow
        } else {
            StopDisposition::SealNow
        }
    }

    #[cfg(feature = "simulation")]
    fn check_simulated_epoch(&self) -> Result<()> {
        if let DiskWriterMode::Simulated { sim, epoch, .. } = &self.mode
            && !sim.core().is_epoch_alive(*epoch)
        {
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
    active_batch: Option<futures_util::future::BoxFuture<'static, ()>>,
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
                QueueBatch::Empty => return false,
                QueueBatch::Stopped => {
                    self.finished = true;
                    pending.finish_writer(false);
                    return true;
                }
                QueueBatch::Ready(batch) => {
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
            Poll::Ready(()) => {
                self.active_batch = None;
                while !self.tiers.disk().pending.completed() {
                    self.tiers.compact_log_if_needed();
                }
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

impl Tiers {
    fn writer_panicked(&self) {
        // Invalidate the log before waiters can observe an idle writer.
        self.fail_disk();
        self.release_unwritten(self.disk().pending.take_abandoned_on_panic());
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
        if guard.pending.lock_queue().finalize_on_exit {
            let _ = tiers.seal_disk();
        }
        drop(guard.tiers.take());
        guard.completed_normally = true;
    }

    fn write_batches_until_stopped(&self) {
        let wake = Waker::from(std::sync::Arc::new(WriterWake(thread::current())));
        let pending = &self.disk().pending;
        while let Some(batch) = pending.take_batch() {
            let mut flush = std::pin::pin!(self.write_disk_batch(batch));
            let mut context = Context::from_waker(&wake);
            loop {
                match flush.as_mut().poll(&mut context) {
                    Poll::Ready(()) => break,
                    Poll::Pending => thread::park(),
                }
            }
            while !pending.completed() {
                self.compact_log_if_needed();
            }
        }
    }

    fn release_unwritten(&self, writes: Vec<PendingWrite>) {
        for write in writes {
            match write {
                PendingWrite::Victim { chunk, block } => {
                    self.keep_in_memory_on_unwind(chunk, block);
                }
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

    pub(super) fn keep_in_memory_on_unwind(&self, chunk: ChunkId, block: BlockKey) {
        if catch_foreign_unwind(|| self.keep_in_memory(chunk, block)).is_none() {
            self.drop_memory_block(chunk, block);
        }
    }

    /// Unwritten: its fetch ends where another fetch cached it, if one did.
    pub(super) fn leave_uncached(&self, landed: LandedBlock) {
        let location = self.blocks.get(landed.block());
        landed.ended(location);
    }
}

pub(super) struct UnwindVictims<'a> {
    tiers: &'a Tiers,
    victims: Vec<(ChunkId, BlockKey)>,
}

impl<'a> UnwindVictims<'a> {
    pub(super) fn new(tiers: &'a Tiers, batch: &[PendingWrite]) -> Self {
        let victims = batch
            .iter()
            .filter_map(|write| match *write {
                PendingWrite::Victim { chunk, block } => Some((chunk, block)),
                PendingWrite::Landed(_) => None,
            })
            .collect();
        Self { tiers, victims }
    }

    pub(super) fn return_kept(&mut self, kept: Vec<(ChunkId, BlockKey)>) {
        self.victims = kept;
        while let Some(&(chunk, block)) = self.victims.last() {
            self.tiers.keep_in_memory(chunk, block);
            self.victims.pop();
        }
    }
}

impl Drop for UnwindVictims<'_> {
    fn drop(&mut self) {
        for (chunk, block) in self.victims.drain(..) {
            self.tiers.keep_in_memory_on_unwind(chunk, block);
        }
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
    fn poisoned_queue_still_accepts_shutdown() {
        let pending = PendingDisk::new(
            1,
            NonZeroU32::MIN,
            #[cfg(feature = "simulation")]
            None,
        );
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _queue = pending.lock_queue();
            panic!("poison the disk queue");
        }));
        assert!(poisoned.is_err());
        pending.mark_stopping();
        assert!(pending.take_batch().is_none());
        pending.finish_writer(true);
        assert!(pending.stop_and_wait_for_writer_finished());
    }

    #[cfg(all(unix, test, not(any(loom, feature = "shuttle"))))]
    #[test]
    fn compaction_wakes_idle_and_partial_batches_and_waits_for_completion() {
        for victims in 0..=1 {
            let pending = Arc::new(PendingDisk::new(
                16,
                NonZeroU32::new(2).unwrap(),
                #[cfg(feature = "simulation")]
                None,
            ));
            if victims == 1 {
                let key = BlockKey::new(FileVersionId::new(1), 0);
                assert!(matches!(
                    pending.enqueue_victim(ChunkId::new(0), key),
                    VictimEnqueue::Queued
                ));
            }
            let timeout = std::time::Duration::from_secs(5);
            // The signal under the queue lock prevents hand-off before the worker waits.
            let (parked, wait) = mpsc::channel();
            pending.lock_queue().on_wait = Some(parked.clone());
            let worker = Arc::clone(&pending);
            let (taken, ready) = mpsc::channel();
            let writer = thread::spawn(move || {
                let batch = worker.take_batch().unwrap();
                taken.send(batch.len()).unwrap();
            });
            wait.recv_timeout(timeout).unwrap();
            assert!(matches!(
                pending.hand_off_compaction(),
                CompactionHandOff::WokeWriter
            ));
            assert_eq!(ready.recv_timeout(timeout).unwrap(), victims);
            writer.join().unwrap();

            assert!(matches!(
                pending.hand_off_compaction(),
                CompactionHandOff::Deferred
            ));
            assert!(!pending.completed());
            {
                let mut queue = pending.lock_queue();
                assert!(queue.active);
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
            assert!(pending.completed());
            done.recv_timeout(timeout).unwrap();
            waiter.join().unwrap();
            assert!(!pending.lock_queue().active);
        }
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
            assert!(pending.lock_queue().waiting_landings.is_empty());

            // 3. Once thread creation succeeds, polling a full queue lazily starts
            //    `t4-disk-waker` and dispatches wakeups on that helper thread.
            pending.set_fail_waker_spawn(false);
            let (tx, rx) = mpsc::channel();
            let waker = Waker::from(std::sync::Arc::new(RecordThreadWaker(tx)));
            let mut wake_cx = Context::from_waker(&waker);
            let mut parked = pin!(pending.enqueue_landed(landed_block(2)));
            assert!(parked.as_mut().poll(&mut wake_cx).is_pending());
            assert!(pending.has_waker_thread());

            let batch = pending.take_batch().expect("queued block 0");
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

                    let mut queue = pending.lock_queue();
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
                .chunks()
                .read(disk_chunk, block0_key)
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
            .chunks()
            .read(disk_chunk, block0_key)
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
        while !pending.lock_queue().active && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            pending.lock_queue().active,
            "t4-disk-writer must take batch 1 and block on paused t4-io-worker"
        );
        assert!(pollster::block_on(pending.enqueue_landed(make_landed(2))).is_ok());
        assert_eq!(pending.lock_queue().blocks.len(), 1);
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
        Admit, BlockKey, BlockRead, ChunkId, DiskHit, MemoryVictim, PlacementPolicy, Tier,
    };

    struct DiskAdmission<F>(F);

    impl<F: Fn() + Send + Sync> PlacementPolicy for DiskAdmission<F> {
        fn on_memory_hit(&self, _: ChunkId, _: &BlockRead<'_>) {}
        fn on_disk_hit(&self, _: ChunkId, _: &BlockRead<'_>) -> DiskHit {
            DiskHit::Stay
        }
        fn on_remote_read(&self, _: &BlockRead<'_>) -> Admit {
            Admit::Disk
        }
        fn on_admit(&self, tier: Tier, _: ChunkId, _: BlockKey) {
            assert_eq!(tier, Tier::Disk);
            (self.0)();
        }
        fn pick_memory_victims(&self, _: usize) -> Vec<MemoryVictim> {
            Vec::new()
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
            .with_placement_policy(move |_| DiskAdmission(on_admit))
            .build()
            .unwrap()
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
        assert_eq!(pending.lock_queue().blocks.len(), 1);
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
}
