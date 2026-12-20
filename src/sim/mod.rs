//! Deterministic Simulation Testing (DST) engine and fault-injecting disk/I/O simulator.
//!
//! Construct a [`Simulation`] with a fixed seed and pass it to
//! [`crate::CacheBuilder::with_simulation`] to run [`crate::RemoteCache`] or
//! (with `object-store`) `T4Caching` with zero background OS threads, a virtual clock and timer
//! queue, deterministic file identities and boot IDs, and injectable disk/log faults.
//!
//! By default, [`Simulation::new`] executes submitted simulated I/O and disk-writer batches
//! cooperatively when awaited so single-task `block_on` callers never deadlock. For full
//! host-controlled scheduling, completion reordering, and mid-flight crash testing on a
//! single-threaded executor, construct [`Simulation::manual`] (or call
//! [`Simulation::set_manual_stepping`]) and drive progress explicitly with [`Simulation::step`],
//! [`Simulation::run_until_idle`], and [`Simulation::advance_time`].

mod clock;
mod disk;
mod driver;
mod faults;
mod rng;

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures_util::future::BoxFuture;

pub(crate) use clock::SimClock;
pub(crate) use disk::{SimFileSystem, SimOpenFile};
pub(crate) use driver::SimDriver;
pub use faults::{DiskFaults, IoCompletionOrder, SimIoStats};

use disk::SimDisk;
use faults::{ChunkReadFault, FaultQueue, LogAppendFault};
use rng::SimRng;

use crate::io::common::{BackendLoop, DeferredCompletion};
use crate::io::error::Error;
use crate::io::file_system::FileSystem;
use crate::io::time::Clock;

/// Cooperative background writer task hosted by a [`Simulation`] without an OS thread.
pub(crate) trait SimWriterTask: Send {
    fn has_runnable_work(&self) -> bool;
    fn step(&mut self) -> bool;
    fn abort(&mut self);
    fn on_panic(&mut self);
}

/// Deterministic simulated environment driving virtual time, in-memory disk storage,
/// cooperative zero-thread async I/O, fault injection, and crash/reboot lifecycles.
#[derive(Clone)]
pub struct Simulation {
    core: Arc<SimCore>,
}

impl fmt::Debug for Simulation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Simulation")
            .field("seed", &self.core.seed)
            .field("now", &self.now())
            .field("manual_stepping", &self.is_manual_stepping())
            .field("pending_io_count", &self.pending_io_count())
            .finish_non_exhaustive()
    }
}

impl Simulation {
    /// Creates a deterministic simulation seeded with `seed` in cooperative auto-stepping mode.
    ///
    /// In auto-stepping mode, awaiting disk reads, disk writes, or `shutdown()` cooperatively
    /// advances simulated I/O and writer batches without spawning background OS threads.
    pub fn new(seed: u64) -> Self {
        Self::with_mode(seed, false)
    }

    /// Creates a deterministic simulation seeded with `seed` in manual-stepping mode.
    ///
    /// In manual-stepping mode, submitted async disk I/Os and `DiskWriter` batches remain queued
    /// until the host explicitly advances them via [`Self::step`] or [`Self::run_until_idle`].
    pub fn manual(seed: u64) -> Self {
        Self::with_mode(seed, true)
    }

    fn with_mode(seed: u64, manual_stepping: bool) -> Self {
        let mut rng = SimRng::new(seed);
        let initial_boot_id = rng.next_uuid();
        let core = Arc::new(SimCore {
            seed,
            clock: SimClock::default(),
            disk: Mutex::new(SimDisk::new(seed, initial_boot_id)),
            faults: Mutex::new(FaultQueue::default()),
            manual_stepping: AtomicBool::new(manual_stepping),
            next_submission_seq: AtomicU64::new(1),
            scheduler: Mutex::new(SimScheduler::new(rng)),
        });
        Self { core }
    }

    /// Returns the seed used to initialize this simulation.
    pub fn seed(&self) -> u64 {
        self.core.seed
    }

    /// Switches between manual-stepping mode (`true`) and cooperative auto-stepping mode (`false`).
    pub fn set_manual_stepping(&self, manual: bool) {
        self.core.manual_stepping.store(manual, Ordering::Release);
    }

    /// Returns `true` if simulated I/O and disk-writer batches wait for explicit [`Self::step`] calls.
    pub fn is_manual_stepping(&self) -> bool {
        self.core.is_manual_stepping()
    }

    /// Returns the current virtual clock timestamp.
    pub fn now(&self) -> Duration {
        self.core.clock.now()
    }

    /// Advances the virtual clock by `delta`, wakes all expired [`Self::sleep`] futures in
    /// deterministic `(deadline, id)` order, and returns the number of timers expired.
    pub fn advance_time(&self, delta: Duration) -> usize {
        self.core.clock.advance_time(delta)
    }

    /// Returns the earliest deadline among currently pending [`Self::sleep`] timers, if any.
    pub fn next_timer_deadline(&self) -> Option<Duration> {
        self.core.clock.next_timer_deadline()
    }

    /// Returns a deterministic sleep future driven by [`Self::advance_time`].
    pub fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        self.core.clock.sleep(duration)
    }

    /// Returns the number of in-flight simulated async disk read/write operations waiting to run.
    pub fn pending_io_count(&self) -> usize {
        self.core.pending_io_count()
    }

    /// Returns `true` if there is any pending simulated disk I/O, ready `DiskWriter` batch,
    /// or runnable `DiskWriter` batch future waiting to be stepped.
    pub fn has_pending_work(&self) -> bool {
        self.core.has_pending_work()
    }

    /// Deterministically advances one unit of pending simulated background work (polling a
    /// runnable cooperative `DiskWriter` batch or executing one pending disk I/O according to the
    /// configured [`IoCompletionOrder`]). Returns `true` if progress was made.
    pub fn step(&self) -> bool {
        self.core.step()
    }

    /// Repeatedly calls [`Self::step`] until [`Self::has_pending_work`] is `false`, returning
    /// the number of steps executed.
    pub fn run_until_idle(&self) -> usize {
        self.core.run_until_idle()
    }

    /// Configures how [`Self::step`] chooses which pending simulated async disk I/O completes next.
    pub fn set_completion_order(&self, order: IoCompletionOrder) {
        self.core.scheduler().completion_order = order;
    }

    /// Overrides the simulated free disk space (`None` restores the default 1 TiB virtual drive;
    /// `Some(bytes)` simulates low disk headroom and `ENOSPC` once exhausted).
    pub fn set_free_space(&self, bytes: Option<u64>) {
        self.core.disk().set_free_space_override(bytes);
    }

    /// Applies a [`DiskFaults`] configuration snapshot to this simulation.
    pub fn apply_faults(&self, faults: DiskFaults) {
        self.set_completion_order(faults.completion_order());
        self.set_free_space(faults.free_space());
    }

    /// Returns the current [`DiskFaults`] configuration snapshot.
    pub fn faults(&self) -> DiskFaults {
        let order = self.core.scheduler().completion_order;
        let free_space = self.core.disk().free_space_override();
        DiskFaults::new()
            .with_completion_order(order)
            .with_free_space(free_space)
    }

    /// Injects an error of `kind` into the next simulated async chunk read.
    pub fn fail_next_chunk_read(&self, kind: io::ErrorKind) {
        self.core
            .faults()
            .push_chunk_read(ChunkReadFault::Error(kind));
    }

    /// Truncates the next simulated async chunk read to at most `max_bytes`.
    pub fn short_read_next_chunk(&self, max_bytes: usize) {
        self.core
            .faults()
            .push_chunk_read(ChunkReadFault::ShortRead(max_bytes));
    }

    /// Injects an error of `kind` into the next simulated async chunk write.
    pub fn fail_next_chunk_write(&self, kind: io::ErrorKind) {
        self.core.faults().push_chunk_write(kind);
    }

    /// Injects an error of `kind` into the next simulated persistence log append without writing.
    pub fn fail_next_log_append(&self, kind: io::ErrorKind) {
        self.core
            .faults()
            .push_log_append(LogAppendFault::Error(kind));
    }

    /// Writes only `keep_bytes` of the next persistence log append to disk and fails with
    /// [`io::ErrorKind::WriteZero`], leaving a torn tail on the simulated disk.
    pub fn tear_next_log_append(&self, keep_bytes: usize) {
        self.core
            .faults()
            .push_log_append(LogAppendFault::Tear(keep_bytes));
    }

    /// Truncates (or zero-extends) a file on the simulated disk.
    pub fn truncate_file(&self, path: impl AsRef<Path>, size: u64) -> io::Result<()> {
        self.core.disk().truncate_file(path.as_ref(), size)
    }

    /// Returns the size in bytes of a file on the simulated disk.
    pub fn file_size(&self, path: impl AsRef<Path>) -> io::Result<u64> {
        self.core.disk().file_size(path.as_ref())
    }

    /// Reads the entire contents of a file on the simulated disk.
    pub fn read_file(&self, path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
        self.core.disk().read_file(path.as_ref())
    }

    /// Returns the deterministic virtual `boot_id` UUID currently exposed by this simulation.
    pub fn boot_id(&self) -> String {
        self.core.disk().boot_id().to_owned()
    }

    /// Returns cumulative deterministic I/O counters observed in this simulation.
    pub fn io_stats(&self) -> SimIoStats {
        self.core.faults().stats()
    }

    /// Simulates an abrupt `SIGKILL` process crash: immediately aborts all live simulated
    /// I/O workers and disk writers in the current process epoch, discards unlanded in-flight
    /// I/Os and unflushed log records, and releases all `flock` file locks while preserving
    /// `boot_id` and already-landed disk/log bytes.
    pub fn crash_process(&self) {
        self.core.crash_process();
    }

    /// Simulates a host reboot: crashes the current process via [`Self::crash_process`] and
    /// rotates the virtual `boot_id` UUID so the next cache built on this simulation starts cold.
    pub fn reboot_host(&self) {
        self.core.reboot_host();
    }

    pub(crate) fn core(&self) -> &Arc<SimCore> {
        &self.core
    }

    pub(crate) fn clock(&self) -> Clock {
        Clock::from_sim(self.core.clock.clone())
    }

    pub(crate) fn file_system(&self) -> FileSystem {
        FileSystem::from_sim(SimFileSystem::new(Arc::clone(&self.core)))
    }
}

pub(crate) struct SimCore {
    seed: u64,
    clock: SimClock,
    disk: Mutex<SimDisk>,
    faults: Mutex<FaultQueue>,
    manual_stepping: AtomicBool,
    next_submission_seq: AtomicU64,
    scheduler: Mutex<SimScheduler>,
}

struct SimScheduler {
    rng: SimRng,
    completion_order: IoCompletionOrder,
    next_worker_id: u64,
    next_writer_id: u64,
    workers: BTreeMap<u64, Arc<SimIoWorkerSlot>>,
    writers: BTreeMap<u64, Arc<SimWriterSlot>>,
}

impl SimScheduler {
    fn new(rng: SimRng) -> Self {
        Self {
            rng,
            completion_order: IoCompletionOrder::Fifo,
            next_worker_id: 0,
            next_writer_id: 0,
            workers: BTreeMap::new(),
            writers: BTreeMap::new(),
        }
    }
}

struct SimIoWorkerSlot {
    epoch: u64,
    queued_in_channel: Arc<AtomicUsize>,
    inflight_ops: AtomicUsize,
    aborted: AtomicBool,
    backend: Mutex<Option<BackendLoop<SimDriver>>>,
}

impl SimIoWorkerSlot {
    fn checkout(&self) -> Option<BackendLoop<SimDriver>> {
        let mut guard = self.backend.lock().unwrap_or_else(PoisonError::into_inner);
        if self.aborted.load(Ordering::Acquire) {
            return None;
        }
        guard.take()
    }

    fn checkin(&self, backend: BackendLoop<SimDriver>) {
        let to_abort = {
            let mut guard = self.backend.lock().unwrap_or_else(PoisonError::into_inner);
            if self.aborted.load(Ordering::Acquire) {
                Some(backend)
            } else {
                *guard = Some(backend);
                None
            }
        };
        if let Some(backend) = to_abort {
            Self::abort_backend(backend);
        }
    }

    fn abort_backend(mut backend: BackendLoop<SimDriver>) {
        let _ = backend.driver_mut().discard_all();
        let err = Error::Io(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "simulated process crashed",
        ));
        let mut deferred = Vec::new();
        backend.abort_all(err, &mut deferred);
        // Drop the backend (closing its receiver) before running user wakers and dropping buffers.
        drop(backend);
        Self::complete_deferred(deferred);
    }

    fn complete_deferred(deferred: Vec<DeferredCompletion>) {
        for completion in deferred {
            completion.complete();
        }
    }

    fn intake(&self) {
        let Some(mut backend) = self.checkout() else {
            if self.aborted.load(Ordering::Acquire) {
                self.inflight_ops.store(0, Ordering::Release);
            }
            return;
        };
        let mut deferred = Vec::new();
        let popped = backend.intake_submissions(&mut deferred);
        if popped > 0 {
            self.queued_in_channel.fetch_sub(popped, Ordering::AcqRel);
        }
        let _ = backend.poll_ready_completions(&mut deferred);
        self.inflight_ops
            .store(backend.total_pending_ops(), Ordering::Release);
        self.checkin(backend);
        Self::complete_deferred(deferred);
    }

    fn inflight_seqs(&self) -> Vec<u64> {
        let guard = self.backend.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .as_ref()
            .map_or_else(Vec::new, |b| b.driver().inflight_seqs())
    }

    fn execute_at(&self, index: usize) -> bool {
        let Some(mut backend) = self.checkout() else {
            return false;
        };
        let mut deferred = Vec::new();
        let ran = backend.driver_mut().execute_at(index);
        if ran {
            let _ = backend.poll_ready_completions(&mut deferred);
            let popped = backend.intake_submissions(&mut deferred);
            if popped > 0 {
                self.queued_in_channel.fetch_sub(popped, Ordering::AcqRel);
            }
            self.inflight_ops
                .store(backend.total_pending_ops(), Ordering::Release);
        }
        self.checkin(backend);
        Self::complete_deferred(deferred);
        ran
    }

    fn abort(&self) {
        let taken = {
            let mut guard = self.backend.lock().unwrap_or_else(PoisonError::into_inner);
            self.aborted.store(true, Ordering::Release);
            guard.take()
        };
        self.queued_in_channel.store(0, Ordering::Release);
        self.inflight_ops.store(0, Ordering::Release);
        if let Some(backend) = taken {
            Self::abort_backend(backend);
        }
    }

    fn pending_count(&self) -> usize {
        self.inflight_ops.load(Ordering::Acquire) + self.queued_in_channel.load(Ordering::Acquire)
    }
}

struct SimWriterSlot {
    epoch: u64,
    aborted: AtomicBool,
    task: Mutex<Option<Box<dyn SimWriterTask>>>,
}

impl SimWriterSlot {
    fn checkout(&self) -> Option<Box<dyn SimWriterTask>> {
        let mut guard = self.task.lock().unwrap_or_else(PoisonError::into_inner);
        if self.aborted.load(Ordering::Acquire) {
            return None;
        }
        guard.take()
    }

    fn checkin(&self, task: Box<dyn SimWriterTask>) {
        let to_abort = {
            let mut guard = self.task.lock().unwrap_or_else(PoisonError::into_inner);
            if self.aborted.load(Ordering::Acquire) {
                Some(task)
            } else {
                *guard = Some(task);
                None
            }
        };
        if let Some(mut task) = to_abort {
            task.abort();
        }
    }

    fn has_runnable_work(&self) -> bool {
        let Some(task) = self.checkout() else {
            return false;
        };
        let runnable = task.has_runnable_work();
        self.checkin(task);
        runnable
    }

    fn step(&self) -> bool {
        let Some(mut task) = self.checkout() else {
            return false;
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            task.has_runnable_work() && task.step()
        }));
        match result {
            Ok(progressed) => {
                self.checkin(task);
                progressed
            }
            Err(payload) => {
                task.on_panic();
                self.checkin(task);
                std::panic::resume_unwind(payload)
            }
        }
    }

    fn abort(&self) {
        let taken = {
            let mut guard = self.task.lock().unwrap_or_else(PoisonError::into_inner);
            self.aborted.store(true, Ordering::Release);
            guard.take()
        };
        if let Some(mut task) = taken {
            task.abort();
        }
    }
}

#[derive(Clone)]
pub(crate) struct SimWorkerNotify {
    core: Arc<SimCore>,
    queued_in_channel: Arc<AtomicUsize>,
}

impl SimWorkerNotify {
    pub(crate) fn reserve_submission_seqs(&self, op_count: usize) -> u64 {
        self.core.reserve_submission_seqs(op_count)
    }

    pub(crate) fn on_send(&self, op_count: usize) {
        self.queued_in_channel.fetch_add(op_count, Ordering::AcqRel);
    }

    pub(crate) fn auto_drain_io_if_enabled(&self) {
        if !self.core.is_manual_stepping() {
            self.core.drain_io_workers();
        }
    }
}

pub(crate) struct SimIoWorkerRegistration {
    core: Arc<SimCore>,
    worker_id: u64,
}

impl Drop for SimIoWorkerRegistration {
    fn drop(&mut self) {
        self.core.unregister_io_worker(self.worker_id);
    }
}

impl SimCore {
    pub(crate) fn is_manual_stepping(&self) -> bool {
        self.manual_stepping.load(Ordering::Acquire)
    }

    pub(crate) fn process_epoch(&self) -> u64 {
        self.disk().process_epoch()
    }

    pub(crate) fn is_epoch_alive(&self, epoch: u64) -> bool {
        self.disk().process_epoch() == epoch
    }

    pub(crate) fn reserve_submission_seqs(&self, count: usize) -> u64 {
        self.next_submission_seq
            .fetch_add(count as u64, Ordering::AcqRel)
    }

    pub(crate) fn register_io_worker(
        self: &Arc<Self>,
        epoch: u64,
        backend: BackendLoop<SimDriver>,
    ) -> (SimIoWorkerRegistration, SimWorkerNotify) {
        let queued_in_channel = Arc::new(AtomicUsize::new(0));
        let slot = Arc::new(SimIoWorkerSlot {
            epoch,
            queued_in_channel: Arc::clone(&queued_in_channel),
            inflight_ops: AtomicUsize::new(0),
            aborted: AtomicBool::new(false),
            backend: Mutex::new(Some(backend)),
        });
        let worker_id = {
            let mut scheduler = self.scheduler();
            scheduler.next_worker_id = scheduler.next_worker_id.wrapping_add(1);
            let id = scheduler.next_worker_id;
            scheduler.workers.insert(id, slot);
            id
        };
        let registration = SimIoWorkerRegistration {
            core: Arc::clone(self),
            worker_id,
        };
        let notify = SimWorkerNotify {
            core: Arc::clone(self),
            queued_in_channel,
        };
        (registration, notify)
    }

    fn unregister_io_worker(&self, worker_id: u64) {
        let removed = self.scheduler().workers.remove(&worker_id);
        if let Some(slot) = removed {
            slot.abort();
        }
    }

    pub(crate) fn register_writer(&self, task: Box<dyn SimWriterTask>) -> (u64, u64) {
        let epoch = self.process_epoch();
        let slot = Arc::new(SimWriterSlot {
            epoch,
            aborted: AtomicBool::new(false),
            task: Mutex::new(Some(task)),
        });
        let mut scheduler = self.scheduler();
        scheduler.next_writer_id = scheduler.next_writer_id.wrapping_add(1);
        let id = scheduler.next_writer_id;
        scheduler.writers.insert(id, slot);
        (id, epoch)
    }

    pub(crate) fn unregister_writer(&self, writer_id: u64) {
        let removed = self.scheduler().writers.remove(&writer_id);
        if let Some(slot) = removed {
            slot.abort();
        }
    }

    pub(crate) fn pending_io_count(&self) -> usize {
        self.intake_all_workers();
        let workers = self.snapshot_workers();
        workers.iter().map(|slot| slot.pending_count()).sum()
    }

    pub(crate) fn has_pending_work(&self) -> bool {
        if self.pending_io_count() > 0 {
            return true;
        }
        let writers = self.snapshot_writers();
        for slot in writers {
            if slot.has_runnable_work() {
                return true;
            }
        }
        false
    }

    pub(crate) fn step(&self) -> bool {
        self.intake_all_workers();

        // Advance a cooperative DiskWriter first when it has a ready batch or a woken batch future,
        // so its write submissions enter SimDriver before I/O completion ordering runs.
        let writers = self.snapshot_writers();
        for slot in writers {
            if slot.step() {
                self.intake_all_workers();
                return true;
            }
        }

        self.step_one_io()
    }

    pub(crate) fn run_until_idle(&self) -> usize {
        const MAX_STEPS: usize = 1_000_000;
        let mut steps = 0;
        while steps < MAX_STEPS && self.step() {
            steps += 1;
        }
        assert!(
            steps < MAX_STEPS,
            "Simulation::run_until_idle exceeded {MAX_STEPS} steps (possible infinite loop)"
        );
        steps
    }

    pub(crate) fn auto_step_if_enabled(&self) -> usize {
        if !self.is_manual_stepping() {
            self.run_until_idle()
        } else {
            0
        }
    }

    /// Drains all live simulated `IoWorker`s without touching `DiskWriter` locks.
    /// Safe to invoke from inside `FileReadTask::poll` / `FileWriteTask::poll` in auto mode.
    pub(crate) fn drain_io_workers(&self) {
        const MAX_IO_STEPS: usize = 1_000_000;
        let mut steps = 0;
        while steps < MAX_IO_STEPS {
            self.intake_all_workers();
            if !self.step_one_io() {
                break;
            }
            steps += 1;
        }
        assert!(
            steps < MAX_IO_STEPS,
            "Simulation::drain_io_workers exceeded {MAX_IO_STEPS} steps"
        );
    }

    fn step_one_io(&self) -> bool {
        let workers = self.snapshot_workers();
        let ready: Vec<(Arc<SimIoWorkerSlot>, Vec<u64>)> = workers
            .into_iter()
            .filter_map(|slot| {
                let seqs = slot.inflight_seqs();
                (!seqs.is_empty()).then_some((slot, seqs))
            })
            .collect();
        if ready.is_empty() {
            return false;
        }

        let (chosen_slot, chosen_index) = {
            let mut scheduler = self.scheduler();
            match scheduler.completion_order {
                IoCompletionOrder::Fifo => {
                    let (slot, op_index, _) = ready
                        .iter()
                        .flat_map(|(slot, seqs)| {
                            seqs.iter()
                                .enumerate()
                                .map(move |(op_index, &seq)| (slot, op_index, seq))
                        })
                        .min_by_key(|&(_, _, seq)| seq)
                        .expect("ready is non-empty");
                    (Arc::clone(slot), op_index)
                }
                IoCompletionOrder::Lifo => {
                    let (slot, op_index, _) = ready
                        .iter()
                        .flat_map(|(slot, seqs)| {
                            seqs.iter()
                                .enumerate()
                                .map(move |(op_index, &seq)| (slot, op_index, seq))
                        })
                        .max_by_key(|&(_, _, seq)| seq)
                        .expect("ready is non-empty");
                    (Arc::clone(slot), op_index)
                }
                IoCompletionOrder::SeededRandom => {
                    let total: usize = ready.iter().map(|(_, seqs)| seqs.len()).sum();
                    let mut target = scheduler.rng.next_usize(total);
                    let mut picked = None;
                    for (slot, seqs) in &ready {
                        if target < seqs.len() {
                            picked = Some((Arc::clone(slot), target));
                            break;
                        }
                        target -= seqs.len();
                    }
                    picked.expect("target < total")
                }
            }
        };

        chosen_slot.execute_at(chosen_index)
    }

    fn intake_all_workers(&self) {
        for slot in self.snapshot_workers() {
            slot.intake();
        }
    }

    fn snapshot_workers(&self) -> Vec<Arc<SimIoWorkerSlot>> {
        self.scheduler().workers.values().cloned().collect()
    }

    fn snapshot_writers(&self) -> Vec<Arc<SimWriterSlot>> {
        self.scheduler().writers.values().cloned().collect()
    }

    fn crash_process(&self) {
        self.crash_process_inner(false);
    }

    fn reboot_host(&self) {
        self.crash_process_inner(true);
    }

    fn crash_process_inner(&self, rotate_boot_id: bool) {
        // Rotate boot_id (when rebooting), advance process_epoch, release simulated flocks,
        // and detach dead writers/workers BEFORE any abort callback or waker executes.
        let next_boot_id = rotate_boot_id.then(|| self.scheduler().rng.next_uuid());
        let crashed_epoch = {
            let mut disk = self.disk();
            let crashed_epoch = disk.crash_process();
            if let Some(boot_id) = next_boot_id {
                disk.set_boot_id(boot_id);
            }
            crashed_epoch
        };

        let (dead_writers, dead_workers) = {
            let mut scheduler = self.scheduler();
            let dead_writer_ids: Vec<u64> = scheduler
                .writers
                .iter()
                .filter_map(|(&id, slot)| (slot.epoch == crashed_epoch).then_some(id))
                .collect();
            let dead_writers: Vec<_> = dead_writer_ids
                .into_iter()
                .filter_map(|id| scheduler.writers.remove(&id))
                .collect();

            let dead_worker_ids: Vec<u64> = scheduler
                .workers
                .iter()
                .filter_map(|(&id, slot)| (slot.epoch == crashed_epoch).then_some(id))
                .collect();
            let dead_workers: Vec<_> = dead_worker_ids
                .into_iter()
                .filter_map(|id| scheduler.workers.remove(&id))
                .collect();

            (dead_writers, dead_workers)
        };

        for writer in dead_writers {
            writer.abort();
        }
        for worker in dead_workers {
            worker.abort();
        }
    }

    pub(super) fn disk(&self) -> MutexGuard<'_, SimDisk> {
        self.disk.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn faults(&self) -> MutexGuard<'_, FaultQueue> {
        self.faults.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn scheduler(&self) -> MutexGuard<'_, SimScheduler> {
        self.scheduler
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn take_chunk_read_fault(&self) -> Option<ChunkReadFault> {
        self.faults().take_chunk_read()
    }

    pub(super) fn take_chunk_write_fault(&self) -> Option<io::ErrorKind> {
        self.faults().take_chunk_write()
    }

    pub(super) fn take_log_append_fault(&self) -> Option<LogAppendFault> {
        self.faults().take_log_append()
    }

    pub(super) fn record_chunk_read(&self, bytes: usize) {
        self.faults().record_chunk_read(bytes);
    }

    pub(super) fn record_chunk_write(&self, bytes: usize) {
        self.faults().record_chunk_write(bytes);
    }

    pub(super) fn record_log_append(&self) {
        self.faults().record_log_append();
    }
}
