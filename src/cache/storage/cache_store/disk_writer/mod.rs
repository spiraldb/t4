use std::future::{Future, poll_fn};
use std::num::NonZeroU32;
use std::sync::OnceLock;
use std::task::{Context, Poll, Wake, Waker};

use super::Tiers;
use crate::cache::policy::Tier;
use crate::cache::{BlockKey, ChunkId};
use crate::io::error::Result;
#[cfg(all(test, any(unix, feature = "shuttle")))]
use crate::io::sync::atomic::{AtomicBool, Ordering};
use crate::io::sync::thread::{self, Thread, ThreadId};
use crate::io::sync::{Arc, Condvar, Mutex, catch_foreign_unwind, mpsc};

mod landed_block;

pub(in crate::cache) use landed_block::LandedBlock;

pub(super) struct PendingDisk {
    max_batch: usize,
    batch_size: usize,
    queue: Mutex<DiskQueue>,
    changed: Condvar,
    waker_spawn: Mutex<()>,
    waker_tx: OnceLock<mpsc::Sender<Vec<Waker>>>,
    #[cfg(all(test, any(unix, feature = "shuttle")))]
    fail_waker_spawn: AtomicBool,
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

#[derive(Clone, Copy)]
enum WaiterKind {
    Landing,
    Shutdown,
}

impl WaiterKind {
    fn slots(self, queue: &mut DiskQueue) -> &mut WakerSlots {
        match self {
            Self::Landing => &mut queue.waiting_landings,
            Self::Shutdown => &mut queue.shutdown_wakers,
        }
    }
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

    fn register(&mut self, queue: &mut DiskQueue, waker: Waker) -> Option<Waker> {
        self.kind.slots(queue).register(&mut self.slot, waker)
    }
}

impl Drop for QueueWaiter<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.slot.take() {
            let removed = self
                .kind
                .slots(&mut self.pending.queue.lock().unwrap())
                .remove(id);
            drop(removed);
        }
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
    blocks: Vec<PendingWrite>,
    active: bool,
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
        if stopping && self.blocks.is_empty() {
            return (QueueBatch::Stopped, Vec::new());
        }
        let landed = self.blocks.iter().any(PendingWrite::is_landed);
        if stopping || self.blocks.len() >= batch_size || landed {
            self.active = true;
            let most = if landed || stopping {
                max_batch
            } else {
                batch_size
            };
            let size = self.blocks.len().min(most);
            let blocks = self.blocks.drain(..size).collect();
            return (QueueBatch::Ready(blocks), self.waiting_landings.take_all());
        }
        (QueueBatch::Empty, Vec::new())
    }

    #[cfg(feature = "simulation")]
    fn has_ready_work(&self, batch_size: usize) -> bool {
        match self.lifecycle {
            WriterLifecycle::Running => {
                self.blocks.len() >= batch_size || self.blocks.iter().any(PendingWrite::is_landed)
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
            waker_spawn: Mutex::new(()),
            waker_tx: OnceLock::new(),
            #[cfg(all(test, any(unix, feature = "shuttle")))]
            fail_waker_spawn: AtomicBool::new(false),
            #[cfg(feature = "simulation")]
            sim,
        }
    }

    #[cfg(all(test, any(unix, feature = "shuttle")))]
    fn set_fail_waker_spawn(&self, fail: bool) {
        self.fail_waker_spawn.store(fail, Ordering::Release);
    }

    #[cfg(all(test, any(unix, feature = "shuttle")))]
    fn has_waker_thread(&self) -> bool {
        self.waker_tx.get().is_some()
    }

    /// Lazily starts `t4-disk-waker` on the caller side before registering a landing waiter so
    /// caches that never park in `waiting_landings` spawn zero extra threads and `t4-disk-writer`
    /// never calls `Waker::wake()` inline. Returns `false` if OS thread creation fails (`EAGAIN`);
    /// callers then decline to register a landing waiter rather than risking a writer deadlock.
    fn ensure_waker(&self) -> bool {
        #[cfg(feature = "simulation")]
        if self.sim.is_some() {
            return true;
        }
        if self.waker_tx.get().is_some() {
            return true;
        }
        let _spawn_guard = self.waker_spawn.lock().unwrap();
        if self.waker_tx.get().is_some() {
            return true;
        }
        #[cfg(all(test, any(unix, feature = "shuttle")))]
        if self.fail_waker_spawn.load(Ordering::Acquire) {
            return false;
        }
        let (tx, rx) = mpsc::channel::<Vec<Waker>>();
        if thread::Builder::new()
            .name("t4-disk-waker".into())
            .spawn(move || {
                while let Ok(batch) = rx.recv() {
                    Self::wake_batch(batch);
                }
            })
            .is_err()
        {
            return false;
        }
        let _ = self.waker_tx.set(tx);
        true
    }

    /// Invokes every waker with individual panic isolation. In threaded OS mode, dispatches
    /// non-empty batches on the lazily-spawned `t4-disk-waker` helper (started by
    /// `enqueue_landed` before registering any landing waiter) so an external `Waker::wake()`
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
        debug_assert!(
            self.waker_tx.get().is_some(),
            "landing wakers cannot exist before ensure_waker initializes waker_tx"
        );
        if let Some(tx) = self.waker_tx.get() {
            let _ = tx.send(wakers);
        }
    }

    fn wake_batch(wakers: Vec<Waker>) {
        for waker in wakers {
            catch_foreign_unwind(|| waker.wake());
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
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn enqueue(&self, chunk: ChunkId, block: BlockKey) -> bool {
        matches!(self.enqueue_victim(chunk, block), VictimEnqueue::Queued)
    }

    pub(super) fn enqueue_victim(&self, chunk: ChunkId, block: BlockKey) -> VictimEnqueue {
        let mut queue = self.queue.lock().unwrap();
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
                if !self.ensure_waker() {
                    let block = landed.take().expect("polled until ready, once");
                    return Poll::Ready(Err(block));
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
                            let old = waiter.register(&mut queue, waker);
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
                (QueueBatch::Ready(blocks), waiting_landings) => {
                    drop(queue);
                    self.wake_all(waiting_landings);
                    return Some(blocks);
                }
                (QueueBatch::Stopped, _) => return None,
                (QueueBatch::Empty, _) => queue = self.changed.wait(queue).unwrap(),
            }
        }
    }

    #[cfg(feature = "simulation")]
    fn has_ready_batch(&self) -> bool {
        self.queue.lock().unwrap().has_ready_work(self.batch_size)
    }

    #[cfg(feature = "simulation")]
    fn try_take_batch(&self) -> QueueBatch {
        let (batch, waiting_landings) = self
            .queue
            .lock()
            .unwrap()
            .try_take_batch(self.batch_size, self.max_batch);
        self.wake_all(waiting_landings);
        batch
    }

    fn mark_stopping(&self) {
        let mut queue = self.queue.lock().unwrap();
        queue.request_stop();
        self.changed.notify_all();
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
        let (landing_wakers, shutdown_wakers) = {
            let mut queue = self.queue.lock().unwrap();
            queue.active = false;
            queue.lifecycle = if panicked {
                WriterLifecycle::Panicked
            } else {
                WriterLifecycle::Finished
            };
            self.changed.notify_all();
            (
                queue.waiting_landings.take_all(),
                queue.shutdown_wakers.take_all(),
            )
        };
        // Dispatch landing wakers to `t4-disk-waker` and invoke shutdown wakers independently on
        // the exiting writer thread so a blocked read waker can never stall `shutdown()`.
        self.wake_all(landing_wakers);
        Self::wake_batch(shutdown_wakers);
    }

    fn take_abandoned_on_panic(&self) -> Vec<PendingWrite> {
        let mut queue = self.queue.lock().unwrap();
        queue.active = false;
        queue.request_stop();
        std::mem::take(&mut queue.blocks)
    }

    fn has_panicked(&self) -> bool {
        self.queue.lock().unwrap().lifecycle == WriterLifecycle::Panicked
    }

    #[cfg(feature = "simulation")]
    fn abort_for_crash(&self) -> Vec<PendingWrite> {
        let (blocks, wakers) = {
            let mut queue = self.queue.lock().unwrap();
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
        let mut waiter = QueueWaiter::new(self, WaiterKind::Shutdown);
        poll_fn(|context| {
            loop {
                let finished = self.queue.lock().unwrap().lifecycle.finished_panicked();
                if let Some(panicked) = finished {
                    return Poll::Ready(panicked);
                }
                if self.auto_step_if_enabled() > 0 {
                    continue;
                }
                // Clone outside `self.queue` so custom `RawWaker` vtables cannot deadlock.
                let waker = context.waker().clone();
                let (ready_panicked, displaced_waker) = {
                    let mut queue = self.queue.lock().unwrap();
                    if let Some(panicked) = queue.lifecycle.finished_panicked() {
                        (Some(panicked), Some(waker))
                    } else {
                        (None, waiter.register(&mut queue, waker))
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

    /// Stops the writer synchronously on `Drop` and returns whether the persistence log should be
    /// flushed on exit (`true` when a threaded writer finished without panicking).
    pub(super) fn stop(&self) -> bool {
        match &self.mode {
            DiskWriterMode::Threaded(writer_thread) => {
                // `run_writer_thread` drops its `Arc<Tiers>` before publishing terminal lifecycle
                // and invoking `shutdown_wakers`: avoiding `JoinHandle::join` prevents cross-thread
                // deadlocks with executor task locks held across `shutdown()` polls or final `Drop`,
                // and skipping the wait on `t4-disk-writer` prevents self-deadlock.
                let pending = &self.tiers.disk().pending;
                if thread::current().id() == *writer_thread {
                    pending.mark_stopping();
                    !pending.has_panicked()
                } else {
                    !pending.stop_and_wait_for_writer_finished()
                }
            }
            #[cfg(feature = "simulation")]
            DiskWriterMode::Simulated { sim, writer_id, .. } => {
                // Never block or flush un-awaited writes/log tail on synchronous Drop in
                // simulation mode; callers perform clean shutdown via `shutdown().await`.
                sim.core().unregister_writer(*writer_id);
                false
            }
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
        self.tiers
            .release_unwritten(self.tiers.disk().pending.abort_for_crash());
    }

    fn on_panic(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.active_batch = None;
        let pending = &self.tiers.disk().pending;
        self.tiers
            .release_unwritten(pending.take_abandoned_on_panic());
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
                        tiers.release_unwritten(abandoned);
                        drop(tiers);
                    }
                }
                debug_assert!(self.tiers.is_none());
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
            loop {
                match flush.as_mut().poll(&mut context) {
                    Poll::Ready(()) => break,
                    Poll::Pending => thread::park(),
                }
            }
            pending.completed();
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

#[cfg(all(test, any(unix, feature = "shuttle")))]
mod tests {
    use std::num::NonZeroU32;
    use std::pin::pin;
    use std::task::{Context, Poll, Wake, Waker};

    use super::*;
    use crate::cache::FileVersionId;
    use crate::cache::policy::{
        Admit, BlockRead, DiskHit, FixedPlacementPolicy, MemoryVictim, PlacementPolicy,
    };
    use crate::cache::read_output::ReadOutput;
    use crate::cache::storage::CacheFiles;
    use crate::cache::storage::cache_store::ObjectCache;

    struct Gate {
        open: Mutex<bool>,
        changed: Condvar,
    }

    impl Gate {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                open: Mutex::new(false),
                changed: Condvar::new(),
            })
        }

        fn open(&self) {
            *self.open.lock().unwrap() = true;
            self.changed.notify_all();
        }

        fn wait(&self) {
            let mut open = self.open.lock().unwrap();
            while !*open {
                open = self.changed.wait(open).unwrap();
            }
        }
    }

    struct HoldFirstDiskAdmit {
        inner: FixedPlacementPolicy,
        held: AtomicBool,
        entered: Arc<Gate>,
        release: Arc<Gate>,
    }

    impl HoldFirstDiskAdmit {
        fn new(inner: FixedPlacementPolicy, entered: Arc<Gate>, release: Arc<Gate>) -> Arc<Self> {
            Arc::new(Self {
                inner,
                held: AtomicBool::new(false),
                entered,
                release,
            })
        }
    }

    impl PlacementPolicy for HoldFirstDiskAdmit {
        fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
            self.inner.on_memory_hit(chunk, read);
        }

        fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
            self.inner.on_disk_hit(chunk, read)
        }

        fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
            self.inner.on_remote_read(read)
        }

        fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
            self.inner.on_admit(tier, chunk, block);
            if tier == Tier::Disk && !self.held.swap(true, Ordering::AcqRel) {
                self.entered.open();
                self.release.wait();
            }
        }

        fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
            self.inner.pick_memory_victims(count)
        }

        fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
            self.inner.pick_disk_victims(count)
        }
    }

    struct LockingWaker {
        task_mutex: Arc<Mutex<()>>,
        entered: Arc<Gate>,
        woken: AtomicBool,
    }

    impl LockingWaker {
        fn new(task_mutex: Arc<Mutex<()>>, entered: Arc<Gate>) -> std::sync::Arc<Self> {
            std::sync::Arc::new(Self {
                task_mutex,
                entered,
                woken: AtomicBool::new(false),
            })
        }

        fn was_woken(&self) -> bool {
            self.woken.load(Ordering::Acquire)
        }
    }

    impl Wake for LockingWaker {
        fn wake(self: std::sync::Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.entered.open();
            let _guard = self.task_mutex.lock().unwrap();
            self.woken.store(true, Ordering::Release);
        }
    }

    struct TestDisk {
        #[cfg(not(feature = "shuttle"))]
        _dir: tempfile::TempDir,
        files: Option<CacheFiles>,
    }

    impl TestDisk {
        fn open(queue_depth: NonZeroU32, chunks: u32) -> Self {
            #[cfg(feature = "shuttle")]
            {
                let files = CacheFiles::in_memory(queue_depth, NonZeroU32::MIN, chunks).unwrap();
                Self { files: Some(files) }
            }
            #[cfg(not(feature = "shuttle"))]
            {
                let dir = tempfile::tempdir().unwrap();
                let disk_file = crate::cache::storage::DiskFile::new(
                    dir.path().join("disk.cache"),
                    u64::from(chunks) * crate::cache::BLOCK_SIZE_U64,
                );
                let files = CacheFiles::open(
                    &crate::io::file_system::FileSystem::default(),
                    &[disk_file],
                    None,
                    queue_depth,
                    false,
                )
                .unwrap();
                Self {
                    _dir: dir,
                    files: Some(files),
                }
            }
        }

        fn open_cache(
            memory: NonZeroU32,
            disk: Option<CacheFiles>,
            policy: Arc<dyn PlacementPolicy>,
        ) -> ObjectCache {
            ObjectCache::open(
                memory,
                disk,
                policy,
                None,
                crate::io::time::Clock::default(),
                #[cfg(feature = "simulation")]
                None,
            )
            .unwrap()
        }

        fn take_files(&mut self) -> CacheFiles {
            self.files.take().expect("disk files taken once")
        }
    }

    fn landed_block(index: u32) -> LandedBlock {
        let key = BlockKey::new(FileVersionId::new(1), index);
        let mut pages = ReadOutput::new_zeroed_padding(0..4096).unwrap();
        pages.copy_in(0, &[0xAB; 4096]);
        LandedBlock::new(key, pages, None).expect("fresh landing has no lent slices")
    }

    fn noop_waker() -> Waker {
        futures_util::task::noop_waker()
    }

    #[test]
    fn memory_only_and_non_waiting_disk_caches_spawn_zero_waker_threads() {
        let run = || {
            let memory = NonZeroU32::new(2).unwrap();
            let policy = Arc::new(FixedPlacementPolicy::new(
                crate::cache::policy::TierSizes::new(memory, None),
                Admit::Memory,
            ));
            let mem_cache = TestDisk::open_cache(memory, None, policy);
            assert!(mem_cache.tiers.disk.is_none());
            assert!(mem_cache.writer.is_none());
            drop(mem_cache);

            let mut disk = TestDisk::open(NonZeroU32::new(4).unwrap(), 2);
            let policy = Arc::new(FixedPlacementPolicy::new(
                crate::cache::policy::TierSizes::new(memory, NonZeroU32::new(2)),
                Admit::Disk,
            ));
            let disk_cache = TestDisk::open_cache(memory, Some(disk.take_files()), policy);
            let pending = Arc::clone(&disk_cache.tiers.disk().pending);
            assert!(!pending.has_waker_thread());

            // Enqueuing a landed block when the queue has room never parks in `waiting_landings`
            // and must spawn zero `t4-disk-waker` threads.
            let waker = noop_waker();
            let mut cx = Context::from_waker(&waker);
            assert!(matches!(
                pin!(pending.enqueue_landed(landed_block(0)))
                    .as_mut()
                    .poll(&mut cx),
                Poll::Ready(Ok(()))
            ));
            disk_cache.wait_for_disk_writes();
            assert!(
                !pending.has_waker_thread(),
                "disk cache that never registers a landing waiter must spawn 0 t4-disk-waker threads"
            );
            drop((pending, disk_cache));
        };
        #[cfg(feature = "shuttle")]
        crate::io::test_schedule::TestSchedule::once(run);
        #[cfg(not(feature = "shuttle"))]
        run();
    }

    struct FullQueueHarness {
        _disk: TestDisk,
        cache: ObjectCache,
        pending: Arc<PendingDisk>,
        writer_release: Arc<Gate>,
        task_mutex: Arc<Mutex<()>>,
        waker_entered: Arc<Gate>,
        locking_waker_state: std::sync::Arc<LockingWaker>,
    }

    impl FullQueueHarness {
        fn new(fail_waker_spawn: bool) -> Self {
            let memory = NonZeroU32::new(2).unwrap();
            let mut disk = TestDisk::open(NonZeroU32::MIN, 2);
            let writer_entered = Gate::new();
            let writer_release = Gate::new();
            let policy = HoldFirstDiskAdmit::new(
                FixedPlacementPolicy::new(
                    crate::cache::policy::TierSizes::new(memory, NonZeroU32::new(2)),
                    Admit::Disk,
                ),
                Arc::clone(&writer_entered),
                Arc::clone(&writer_release),
            );
            let cache = TestDisk::open_cache(memory, Some(disk.take_files()), policy);
            let pending = Arc::clone(&cache.tiers.disk().pending);
            pending.set_fail_waker_spawn(fail_waker_spawn);

            // Block 0 enters `t4-disk-writer` and pauses inside `on_admit(Tier::Disk, ...)`.
            let noop = noop_waker();
            let mut noop_cx = Context::from_waker(&noop);
            assert!(matches!(
                pin!(pending.enqueue_landed(landed_block(0)))
                    .as_mut()
                    .poll(&mut noop_cx),
                Poll::Ready(Ok(()))
            ));
            writer_entered.wait();

            // Block 1 fills the 1-slot queue while `t4-disk-writer` is busy with block 0.
            assert!(matches!(
                pin!(pending.enqueue_landed(landed_block(1)))
                    .as_mut()
                    .poll(&mut noop_cx),
                Poll::Ready(Ok(()))
            ));
            assert!(!pending.has_waker_thread());

            let task_mutex = Arc::new(Mutex::new(()));
            let waker_entered = Gate::new();
            let locking_waker_state =
                LockingWaker::new(Arc::clone(&task_mutex), Arc::clone(&waker_entered));

            Self {
                _disk: disk,
                cache,
                pending,
                writer_release,
                task_mutex,
                waker_entered,
                locking_waker_state,
            }
        }
    }

    #[test]
    fn waker_spawn_failure_declines_waiter_and_avoids_drop_deadlock() {
        let run = || {
            let FullQueueHarness {
                _disk,
                cache,
                pending,
                writer_release,
                task_mutex,
                locking_waker_state,
                ..
            } = FullQueueHarness::new(true);

            // Simulate an executor holding its task mutex across both polling the full-queue
            // landing and dropping the last `ObjectCache` handle (`DiskWriter::stop`).
            let locking_waker = Waker::from(std::sync::Arc::clone(&locking_waker_state));
            let mut lock_cx = Context::from_waker(&locking_waker);

            let task_guard = task_mutex.lock().unwrap();
            let returned = match pin!(pending.enqueue_landed(landed_block(2)))
                .as_mut()
                .poll(&mut lock_cx)
            {
                Poll::Ready(Err(returned)) => returned,
                Poll::Ready(Ok(())) => panic!("full 1-slot queue cannot accept a third block"),
                Poll::Pending => {
                    panic!("enqueue_landed must not park a waiter when t4-disk-waker spawn fails")
                }
            };
            assert!(!pending.has_waker_thread());
            assert!(
                pending
                    .queue
                    .lock()
                    .unwrap()
                    .waiting_landings
                    .entries
                    .is_empty()
            );

            // Release the writer and drop the cache while STILL holding `task_mutex`:
            // `DiskWriter::stop()` must complete cleanly with zero deadlock.
            writer_release.open();
            drop(cache);
            assert!(
                !locking_waker_state.was_woken(),
                "declined waiter must never be invoked on t4-disk-writer"
            );
            drop(task_guard);
            returned.ended(None);
            drop(pending);
        };
        #[cfg(feature = "shuttle")]
        crate::io::test_schedule::TestSchedule::once(run);
        #[cfg(not(feature = "shuttle"))]
        run();
    }

    #[test]
    fn lazy_waker_spawns_on_full_queue_and_offloads_blocked_wake_across_drop() {
        let run = || {
            let FullQueueHarness {
                _disk,
                cache,
                pending,
                writer_release,
                task_mutex,
                waker_entered,
                locking_waker_state,
            } = FullQueueHarness::new(false);

            // Polling a full-queue landing spawns `t4-disk-waker` lazily and registers the waiter.
            let locking_waker = Waker::from(std::sync::Arc::clone(&locking_waker_state));
            let mut lock_cx = Context::from_waker(&locking_waker);

            let mut third = Box::pin(pending.enqueue_landed(landed_block(2)));
            assert!(third.as_mut().poll(&mut lock_cx).is_pending());
            assert!(pending.has_waker_thread());

            // Hold `task_mutex` while releasing `t4-disk-writer`: `t4-disk-waker` blocks on
            // `task_mutex`, yet `drop(cache)` (`DiskWriter::stop`) completes without deadlocking.
            let task_guard = task_mutex.lock().unwrap();
            writer_release.open();
            waker_entered.wait();
            drop(third);
            drop(cache);
            drop(task_guard);

            // Drop `pending` so `waker_tx` closes after `t4-disk-waker` finishes waking.
            drop(pending);
        };
        #[cfg(feature = "shuttle")]
        crate::io::test_schedule::TestSchedule::once(run);
        #[cfg(not(feature = "shuttle"))]
        run();
    }
}
