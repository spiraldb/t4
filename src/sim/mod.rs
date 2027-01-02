//! A deterministic clock and in-memory disk for cache tests.
//!
//! Construct a [`Simulation`] with a fixed seed.
//! Pass it to [`crate::CacheBuilder::with_simulation`].
//!
//! [`crate::RemoteCache`] and `T4Caching` (with `object-store`) then run without background OS threads.
//! The seed determines file identities and boot IDs.
//!
//! With [`Simulation::new`], cache operations advance disk I/O automatically.
//! With [`Simulation::manual`], the host controls disk progress through [`Simulation::step`] and [`Simulation::run_until_idle`].
//! Both modes require explicit calls to [`Simulation::advance_time`] for virtual timers.
//!
//! Simulation leaves late GET races off by default.
//! With `.with_straggler_quantile(Some(0.9))`, the cache uses virtual time for late GET races
//! unless [`crate::CacheBuilder::with_sleep`] supplies a different timer.
//!
//! The `unstable-sim` feature adds fault injection, device controls, and I/O statistics.
//! These APIs can change in minor releases without SemVer guarantees.

mod driver;
mod faults;
mod rng;

use std::collections::BTreeMap;
use std::fmt;
use std::io;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use driver::SimDriver;
use driver::SimIoState;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use faults::ChunkReadFault;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use faults::ChunkWriteFault;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use faults::FaultQueue;
pub use faults::IoCompletionOrder;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
pub use faults::SimIoStats;
use futures_util::future::BoxFuture;
#[cfg(any(test, feature = "__verify"))]
#[doc(hidden)]
pub use rng::SimRng;

#[cfg(not(any(test, feature = "__verify")))]
use self::rng::SimRng;
use crate::io::backend_loop::BackendLoop;
use crate::io::backend_loop::DeferredCompletion;
use crate::io::error::Error;
use crate::io::file_system::FileSystem;
use crate::io::file_system::InMemoryDisk;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use crate::io::file_system::LogAppendFault;
use crate::io::file_system::SimHost;
use crate::io::file_system::SimOpenFile;
use crate::io::io_task::SimTaskHandle;
use crate::io::io_task::SimTaskNotify;
use crate::io::io_task::WorkerRequest;
use crate::io::sync::mpsc;
use crate::io::time::Clock;
use crate::io::time::SimClock;

/// Cooperative background writer task hosted by a [`Simulation`] without an OS thread.
pub(crate) trait SimWriterTask: Send {
    fn has_runnable_work(&self) -> bool;
    fn step(&mut self) -> bool;
    fn abort(&mut self);
    fn on_panic(&mut self);
}

/// Controls virtual time and disk I/O across process crashes and host reboots.
#[derive(Clone)]
pub struct Simulation {
    core: Arc<SimCore>,
}

impl fmt::Debug for Simulation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Simulation")
            .field("seed", &self.core.seed)
            .field("now", &self.now())
            .field("manual_stepping", &self.core.is_manual_stepping())
            .field("pending_io_count", &self.core.pending_io_count())
            .finish_non_exhaustive()
    }
}

impl Simulation {
    /// Creates a deterministic simulation seeded with `seed` in cooperative auto-stepping mode.
    ///
    /// In auto-stepping mode, awaiting disk reads, disk writes, or `shutdown()` cooperatively
    /// advances simulated I/O and writer batches without spawning background OS threads.
    /// Virtual timers still wait for explicit [`Self::advance_time`] calls.
    pub fn new(seed: u64) -> Self {
        Self::with_mode(seed, false)
    }

    /// Creates a deterministic simulation seeded with `seed` in manual-stepping mode.
    ///
    /// The host advances disk I/O and disk-writer batches with [`Self::step`] or [`Self::run_until_idle`].
    /// A clean shutdown also drains the final requests for each worker that closes.
    pub fn manual(seed: u64) -> Self {
        Self::with_mode(seed, true)
    }

    fn with_mode(seed: u64, manual_stepping: bool) -> Self {
        let mut rng = SimRng::new(seed);
        let initial_boot_id = rng.next_uuid();
        let core = Arc::new(SimCore {
            seed,
            clock: SimClock::default(),
            disk: Arc::new(Mutex::new(InMemoryDisk::new(seed, initial_boot_id))),
            io: Arc::new(SimIoState::new()),
            manual_stepping: AtomicBool::new(manual_stepping),
            scheduler: Mutex::new(SimScheduler::new(rng)),
        });
        Self { core }
    }

    /// Returns the seed used to initialize this simulation.
    pub fn seed(&self) -> u64 {
        self.core.seed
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

    /// Returns `true` if the simulation has any pending disk I/O or runnable disk-writer batch.
    pub fn has_pending_work(&self) -> bool {
        self.core.has_pending_work()
    }

    /// Advances one unit of pending simulated background work deterministically.
    /// Each step polls a runnable disk-writer batch or runs one pending disk I/O in the
    /// configured [`IoCompletionOrder`].
    /// Returns `true` if the step made progress.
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

    /// Returns the current [`IoCompletionOrder`] used by [`Self::step`].
    pub fn completion_order(&self) -> IoCompletionOrder {
        self.core.scheduler().completion_order
    }

    /// Simulates an abrupt `SIGKILL` process crash.
    /// This aborts live simulated I/O workers and disk writers in the current process epoch and
    /// discards unlanded I/Os and unflushed log records.
    /// It releases all `flock` file locks and preserves `boot_id` and already-landed disk and
    /// log bytes.
    pub fn crash_process(&self) {
        self.core.crash_process(false);
    }

    /// Simulates a host reboot.
    /// This crashes the simulated process, releases all `flock` file locks, and discards pending
    /// disk writes.
    /// It also rotates the virtual `boot_id` UUID so the next cache starts cold.
    pub fn reboot_host(&self) {
        self.core.crash_process(true);
    }

    pub(crate) fn core(&self) -> &Arc<SimCore> {
        &self.core
    }

    pub(crate) fn clock(&self) -> Clock {
        Clock::from_sim(self.core.clock.clone())
    }

    pub(crate) fn file_system(&self) -> FileSystem {
        FileSystem::with_host(
            Arc::clone(&self.core.disk),
            Arc::clone(&self.core) as Arc<dyn SimHost>,
        )
    }
}

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
/// The `unstable-sim` feature exposes these methods.
/// They can change in minor releases without SemVer guarantees.
impl Simulation {
    /// If `manual` is `true`, the host controls disk progress with [`Self::step`].
    /// If `manual` is `false`, cache operations advance disk I/O automatically.
    pub fn set_manual_stepping(&self, manual: bool) {
        self.core.manual_stepping.store(manual, Ordering::Release);
    }

    /// This method returns `true` if disk operations wait for explicit [`Self::step`] calls.
    pub fn is_manual_stepping(&self) -> bool {
        self.core.is_manual_stepping()
    }

    /// This method counts queued and in-flight disk operations without a change to the schedule.
    pub fn pending_io_count(&self) -> usize {
        self.core.pending_io_count()
    }

    /// This method sets the free space in bytes on the default device (`0`).
    /// `None` restores the default capacity of 1 TiB.
    /// If a write needs more space than the device can allocate, the write fails with a storage error.
    pub fn set_free_space(&self, bytes: Option<u64>) {
        self.core.disk().set_free_space_override(bytes);
    }

    /// This method returns the free space override in bytes for device `0`, or `None` for the default capacity.
    pub fn free_space(&self) -> Option<u64> {
        self.core.disk().free_space_override()
    }

    /// This method sets the overwrite mode for device `0`.
    /// With copy-on-write, the device allocates new blocks before it releases the old blocks.
    /// By default, the device overwrites blocks in place.
    ///
    /// # Panics
    ///
    /// This method panics if a file is open on device `0`.
    pub fn set_overwrites_allocate_blocks(&self, enabled: bool) {
        self.core.disk().set_overwrites_allocate_blocks(enabled);
    }

    /// This method returns `true` if device `0` uses copy-on-write.
    pub fn overwrites_allocate_blocks(&self) -> bool {
        self.core.disk().overwrites_allocate_blocks()
    }

    /// This method selects copy-on-write (`true`) or in-place writes (`false`, the default) for `device`.
    ///
    /// # Panics
    ///
    /// This method panics if a file is open on `device`.
    pub fn set_device_overwrites_allocate_blocks(&self, device: u64, enabled: bool) {
        self.core
            .disk()
            .set_device_overwrites_allocate_blocks(device, enabled);
    }

    /// This method returns `true` if `device` uses copy-on-write.
    pub fn device_overwrites_allocate_blocks(&self, device: u64) -> bool {
        self.core.disk().is_cow_device(device)
    }

    /// This method assigns the exact file path to `device`.
    /// An exact path takes precedence over a prefix.
    ///
    /// # Panics
    ///
    /// This method panics if the change moves an open file or a file with allocated blocks to another device.
    pub fn set_path_device(&self, path: impl AsRef<Path>, device: u64) {
        self.core.disk().set_path_device(path.as_ref(), device);
    }

    /// This method assigns files with the specified prefix to `device`.
    /// A prefix such as `"drive1/*"` matches any path that starts with `"drive1/"`.
    /// The longest prefix takes precedence.
    ///
    /// # Panics
    ///
    /// This method panics if the change moves an open file or a file with allocated blocks to another device.
    pub fn set_prefix_device(&self, prefix: impl AsRef<str>, device: u64) {
        self.core.disk().set_prefix_device(prefix.as_ref(), device);
    }

    /// This method returns the device ID for the file at `path`.
    pub fn file_device(&self, path: impl AsRef<Path>) -> io::Result<u64> {
        self.core.disk().file_device(path.as_ref())
    }

    /// This method sets the free space in bytes on `device`.
    /// `None` restores the default capacity of 1 TiB.
    pub fn set_device_free_space(&self, device: u64, bytes: Option<u64>) {
        self.core
            .disk()
            .set_device_free_space_override(device, bytes);
    }

    /// This method returns the free space override in bytes for `device`, or `None` for the default capacity.
    pub fn device_free_space(&self, device: u64) -> Option<u64> {
        self.core.disk().device_free_space_override(device)
    }

    /// The next asynchronous chunk read fails with an error of type `kind`.
    pub fn fail_next_chunk_read(&self, kind: io::ErrorKind) {
        self.core
            .faults()
            .push_chunk_read(ChunkReadFault::Error(kind));
    }

    /// The next asynchronous chunk read returns at most `max_bytes` bytes.
    pub fn short_read_next_chunk(&self, max_bytes: usize) {
        self.core
            .faults()
            .push_chunk_read(ChunkReadFault::ShortRead(max_bytes));
    }

    /// The next asynchronous chunk write fails with an error of type `kind`.
    pub fn fail_next_chunk_write(&self, kind: io::ErrorKind) {
        self.core
            .faults()
            .push_chunk_write(ChunkWriteFault::Error(kind));
    }

    /// The next asynchronous chunk write transfers at most `max_bytes` bytes.
    /// The writer can resume a partial write.
    /// If `max_bytes` is zero, the write fails with [`io::ErrorKind::WriteZero`].
    pub fn short_write_next_chunk(&self, max_bytes: usize) {
        self.core
            .faults()
            .push_chunk_write(ChunkWriteFault::ShortWrite(max_bytes));
    }

    /// The next log append fails with an error of type `kind` before it writes any bytes.
    pub fn fail_next_log_append(&self, kind: io::ErrorKind) {
        self.core
            .faults()
            .push_log_append(LogAppendFault::Error(kind));
    }

    /// The next log append writes at most the first `keep_bytes` bytes.
    /// It then fails with [`io::ErrorKind::WriteZero`].
    pub fn tear_next_log_append(&self, keep_bytes: usize) {
        self.core
            .faults()
            .push_log_append(LogAppendFault::Tear(keep_bytes));
    }

    /// This method truncates the file or extends it with zeros to `size` bytes.
    /// If `size` exceeds [`i64::MAX`], this method returns [`io::ErrorKind::InvalidInput`].
    pub fn truncate_file(&self, path: impl AsRef<Path>, size: u64) -> io::Result<()> {
        self.core.disk().truncate_file(path.as_ref(), size)
    }

    /// This method returns the size of the file in bytes.
    pub fn file_size(&self, path: impl AsRef<Path>) -> io::Result<u64> {
        self.core.disk().file_size(path.as_ref())
    }

    /// This method reads the entire file from the simulated disk.
    /// If the file exceeds 1 GiB or the buffer allocation fails, this method returns [`io::ErrorKind::OutOfMemory`].
    pub fn read_file(&self, path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
        self.core.disk().read_file(path.as_ref())
    }

    /// This method returns the UUID for the current simulated boot.
    pub fn boot_id(&self) -> String {
        self.core.disk().boot_id().to_owned()
    }

    /// This method returns the cumulative I/O counters for this simulation.
    pub fn io_stats(&self) -> SimIoStats {
        self.core.faults().stats()
    }
}

pub(crate) struct SimCore {
    seed: u64,
    clock: SimClock,
    disk: Arc<Mutex<InMemoryDisk>>,
    io: Arc<SimIoState>,
    manual_stepping: AtomicBool,
    scheduler: Mutex<SimScheduler>,
}

struct SlotRegistry<S> {
    next_id: u64,
    slots: BTreeMap<u64, Arc<S>>,
}

impl<S> SlotRegistry<S> {
    fn new() -> Self {
        Self {
            next_id: 0,
            slots: BTreeMap::new(),
        }
    }

    fn insert(&mut self, slot: Arc<S>) -> u64 {
        self.next_id = self.next_id.wrapping_add(1);
        let id = self.next_id;
        self.slots.insert(id, slot);
        id
    }

    fn remove(&mut self, id: u64) -> Option<Arc<S>> {
        self.slots.remove(&id)
    }

    fn snapshot(&self) -> Vec<Arc<S>> {
        self.slots.values().cloned().collect()
    }

    fn drain_epoch(&mut self, epoch: u64, epoch_of: impl Fn(&S) -> u64) -> Vec<Arc<S>> {
        self.slots
            .extract_if(.., |_, slot| epoch_of(slot) == epoch)
            .map(|(_, slot)| slot)
            .collect()
    }
}

struct SimScheduler {
    rng: SimRng,
    arbitration: SimRng,
    completion_order: IoCompletionOrder,
    workers: SlotRegistry<SimIoWorkerSlot>,
    writers: SlotRegistry<SimWriterSlot>,
}

impl SimScheduler {
    fn new(mut rng: SimRng) -> Self {
        Self {
            // Completion order and reboots must not change the stream of writer choices.
            arbitration: SimRng::new(rng.next_u64()),
            rng,
            completion_order: IoCompletionOrder::Fifo,
            workers: SlotRegistry::new(),
            writers: SlotRegistry::new(),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The scheduler selects from a nonempty set."
    )]
    fn select_io<'a, T>(&mut self, ready: &'a [(T, Vec<u64>)]) -> (&'a T, usize) {
        let mut candidates = ready.iter().flat_map(|(slot, seqs)| {
            seqs.iter()
                .enumerate()
                .map(move |(op_index, &seq)| (slot, op_index, seq))
        });
        let (slot, op_index, _) = match self.completion_order {
            IoCompletionOrder::Fifo => candidates.min_by_key(|&(_, _, seq)| seq),
            IoCompletionOrder::Lifo => candidates.max_by_key(|&(_, _, seq)| seq),
            IoCompletionOrder::SeededRandom => {
                let total = ready.iter().map(|(_, seqs)| seqs.len()).sum();
                let target = self.rng.next_usize(total);
                candidates.nth(target)
            }
        }
        .expect("ready is non-empty");
        (slot, op_index)
    }
}

struct SimSlot<T> {
    epoch: u64,
    state: Mutex<SimSlotState<T>>,
}

struct SimSlotState<T> {
    on_return: Option<Box<dyn FnOnce(T) + Send>>,
    item: Option<T>,
}

impl<T> SimSlot<T> {
    fn new(epoch: u64, item: T) -> Self {
        Self {
            epoch,
            state: Mutex::new(SimSlotState {
                on_return: None,
                item: Some(item),
            }),
        }
    }

    fn checkout(&self) -> Option<T> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .item
            .take()
    }

    fn checkin(&self, item: T) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(close) = state.on_return.take() {
            drop(state);
            close(item);
        } else {
            state.item = Some(item);
        }
    }

    fn inspect<R>(&self, f: impl FnOnce(Option<&T>) -> R) -> R {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        f(state.item.as_ref())
    }

    // A step can own the item when its registration drops. Let that step close it
    // on return. Neither path holds the slot lock across callbacks.
    fn close(&self, close: impl FnOnce(T) + Send + 'static) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(item) = state.item.take() {
            drop(state);
            close(item);
        } else {
            state.on_return = Some(Box::new(close));
        }
    }
}

impl BackendLoop<SimDriver> {
    // The last sender dropped before the registration. Drain only this worker,
    // even in manual mode. A completion callback can crash the process.
    fn drain_worker(mut self, is_live: impl Fn() -> bool, select: impl Fn(Vec<u64>) -> usize) {
        while is_live() {
            let mut deferred = Vec::new();
            self.poll_ready_completions(&mut deferred);
            self.intake_submissions(&mut deferred);
            DeferredCompletion::complete_all(deferred);
            let driver = self.driver_mut();
            let seqs = driver.inflight_seqs();
            if seqs.is_empty() {
                return;
            }
            if !is_live() {
                break;
            }
            driver.execute_at(select(seqs));
        }
        self.abort_crashed();
    }

    fn abort_crashed(mut self) {
        let mut deferred = Vec::new();
        self.abort_all(
            || {
                Error::Io(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "simulated process crashed",
                ))
            },
            &mut deferred,
        );
        // Drop the backend (closing its receiver) before running user wakers and dropping buffers.
        drop(self);
        DeferredCompletion::complete_all(deferred);
    }
}

struct SimIoWorkerSlot {
    queued_in_channel: Arc<AtomicUsize>,
    inflight_ops: AtomicUsize,
    slot: SimSlot<BackendLoop<SimDriver>>,
}

impl SimIoWorkerSlot {
    fn sync_backend(
        &self,
        backend: &mut BackendLoop<SimDriver>,
        deferred: &mut Vec<DeferredCompletion>,
    ) {
        backend.poll_ready_completions(deferred);
        let popped = backend.intake_submissions(deferred);
        if popped > 0 {
            self.queued_in_channel.fetch_sub(popped, Ordering::AcqRel);
        }
        self.inflight_ops
            .store(backend.total_pending_ops(), Ordering::Release);
    }

    fn intake(&self) -> bool {
        let Some(mut backend) = self.slot.checkout() else {
            return false;
        };
        let mut deferred = Vec::new();
        self.sync_backend(&mut backend, &mut deferred);
        self.slot.checkin(backend);
        let completed = !deferred.is_empty();
        DeferredCompletion::complete_all(deferred);
        completed
    }

    fn inflight_seqs(&self) -> Vec<u64> {
        self.slot
            .inspect(|b| b.map_or_else(Vec::new, |b| b.driver().inflight_seqs()))
    }

    fn execute_at(&self, index: usize) -> bool {
        let Some(mut backend) = self.slot.checkout() else {
            return false;
        };
        let mut deferred = Vec::new();
        let ran = backend.driver_mut().execute_at(index);
        if ran {
            self.sync_backend(&mut backend, &mut deferred);
        }
        self.slot.checkin(backend);
        DeferredCompletion::complete_all(deferred);
        ran
    }

    fn abort(&self) {
        // The scheduler already detached this slot. Concurrent sends and intake still own
        // their count adjustments, so a reset here can cause subtraction from zero.
        self.slot.close(BackendLoop::abort_crashed);
    }

    fn pending_count(&self) -> usize {
        self.inflight_ops.load(Ordering::Acquire) + self.queued_in_channel.load(Ordering::Acquire)
    }
}

type SimWriterSlot = SimSlot<Box<dyn SimWriterTask>>;

impl SimWriterSlot {
    fn abort(&self) {
        self.close(|mut writer| writer.abort());
    }

    fn has_runnable_work(&self) -> bool {
        self.inspect(|task| task.is_some_and(|task| task.has_runnable_work()))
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
}

struct SimWorkerNotify {
    core: Arc<SimCore>,
    queued_in_channel: Arc<AtomicUsize>,
}

impl SimTaskNotify for SimWorkerNotify {
    fn reserve_send(&self, op_count: usize) -> u64 {
        // Intake can subtract the count as soon as the channel publishes the request.
        self.queued_in_channel.fetch_add(op_count, Ordering::AcqRel);
        self.core.reserve_submission_seqs(op_count)
    }

    fn cancel_send(&self, op_count: usize) {
        self.queued_in_channel.fetch_sub(op_count, Ordering::AcqRel);
    }

    fn auto_drain_io_if_enabled(&self) {
        if !self.core.is_manual_stepping() {
            self.core.drain_io_workers();
        }
    }
}

struct SimIoWorkerRegistration {
    core: Arc<SimCore>,
    worker_id: u64,
}

impl Drop for SimIoWorkerRegistration {
    fn drop(&mut self) {
        self.core.unregister_io_worker(self.worker_id);
    }
}

impl SimHost for SimCore {
    fn clock_now(&self) -> Duration {
        self.clock.now()
    }

    #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
    fn take_log_append_fault(&self) -> Option<LogAppendFault> {
        self.faults().take_log_append()
    }

    fn start_io_worker(
        self: Arc<Self>,
        files: Vec<SimOpenFile>,
        queue_depth: usize,
        rx: mpsc::Receiver<WorkerRequest>,
    ) -> io::Result<(Box<dyn Send + Sync>, SimTaskHandle)> {
        let host = Arc::clone(&self) as Arc<dyn SimHost>;
        let epoch = self.process_epoch();
        for file in &files {
            if !Arc::ptr_eq(file.host(), &host) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cannot mix simulated hosts",
                ));
            }
            if file.process_epoch() != epoch {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "stale simulated file",
                ));
            }
        }
        let driver = SimDriver::new(Arc::clone(&self.io), files, queue_depth);
        let backend = BackendLoop::new(queue_depth, rx, driver);
        let (registration, notify) = self.register_io_worker(epoch, backend)?;
        Ok((Box::new(registration), Arc::new(notify)))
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

    fn reserve_submission_seqs(&self, count: usize) -> u64 {
        self.io.reserve_submission_seqs(count)
    }

    fn check_open_epoch(&self, expected_epoch: u64) -> io::Result<()> {
        if !self.is_epoch_alive(expected_epoch) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "simulated process crashed or rebooted during cache open",
            ));
        }
        Ok(())
    }

    fn register_io_worker(
        self: &Arc<Self>,
        epoch: u64,
        backend: BackendLoop<SimDriver>,
    ) -> io::Result<(SimIoWorkerRegistration, SimWorkerNotify)> {
        self.check_open_epoch(epoch)?;
        let queued_in_channel = Arc::new(AtomicUsize::new(0));
        let slot = Arc::new(SimIoWorkerSlot {
            queued_in_channel: Arc::clone(&queued_in_channel),
            inflight_ops: AtomicUsize::new(0),
            slot: SimSlot::new(epoch, backend),
        });
        let worker_id = self.scheduler().workers.insert(slot);
        let registration = SimIoWorkerRegistration {
            core: Arc::clone(self),
            worker_id,
        };
        // If a crash raced the insertion, the guard removes the stale slot.
        self.check_open_epoch(epoch)?;
        let notify = SimWorkerNotify {
            core: Arc::clone(self),
            queued_in_channel,
        };
        Ok((registration, notify))
    }

    fn unregister_io_worker(self: &Arc<Self>, worker_id: u64) {
        let removed = self.scheduler().workers.remove(worker_id);
        if let Some(slot) = removed {
            let core = Arc::clone(self);
            let epoch = slot.slot.epoch;
            slot.slot.close(move |backend| {
                backend.drain_worker(
                    || core.is_epoch_alive(epoch),
                    |seqs| core.scheduler().select_io(&[((), seqs)]).1,
                )
            });
        }
    }

    pub(crate) fn register_writer(
        &self,
        task: Box<dyn SimWriterTask>,
        expected_epoch: u64,
    ) -> io::Result<u64> {
        self.check_open_epoch(expected_epoch)?;
        let slot = Arc::new(SimSlot::new(expected_epoch, task));
        let id = self.scheduler().writers.insert(slot);
        if let Err(err) = self.check_open_epoch(expected_epoch) {
            self.unregister_writer(id);
            return Err(err);
        }
        Ok(id)
    }

    pub(crate) fn unregister_writer(&self, writer_id: u64) {
        let removed = self.scheduler().writers.remove(writer_id);
        if let Some(slot) = removed {
            slot.abort();
        }
    }

    pub(crate) fn pending_io_count(&self) -> usize {
        self.snapshot_workers()
            .iter()
            .map(|slot| slot.pending_count())
            .sum()
    }

    pub(crate) fn has_pending_work(&self) -> bool {
        self.pending_io_count() > 0
            || self
                .snapshot_writers()
                .iter()
                .any(|slot| slot.has_runnable_work())
    }

    pub(crate) fn step(&self) -> bool {
        let intaked_completions = self.intake_all_workers();

        let writers = self.snapshot_writers();
        if writers.iter().any(|slot| slot.has_runnable_work())
            && self.pending_io_count() != 0
            && self.scheduler().arbitration.next_usize(2) == 1
            && self.step_one_io()
        {
            return true;
        }
        for slot in writers {
            if slot.step() {
                self.intake_all_workers();
                return true;
            }
        }

        self.step_one_io() || intaked_completions
    }

    pub(crate) fn run_until_idle(&self) -> usize {
        self.run_bounded("run_until_idle", || self.step())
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
        self.run_bounded("drain_io_workers", || {
            let intaked_completions = self.intake_all_workers();
            self.step_one_io() || intaked_completions
        });
    }

    fn run_bounded(&self, caller: &str, mut step: impl FnMut() -> bool) -> usize {
        const MAX_STEPS: usize = 1_000_000;
        let mut steps = 0;
        while steps < MAX_STEPS && step() {
            steps += 1;
        }
        assert!(
            steps < MAX_STEPS,
            "Simulation::{caller} exceeded {MAX_STEPS} steps (possible infinite loop)"
        );
        steps
    }

    fn step_one_io(&self) -> bool {
        let ready: Vec<(Arc<SimIoWorkerSlot>, Vec<u64>)> = self
            .snapshot_workers()
            .into_iter()
            .filter_map(|slot| {
                let seqs = slot.inflight_seqs();
                (!seqs.is_empty()).then_some((slot, seqs))
            })
            .collect();
        if ready.is_empty() {
            return false;
        }
        let (chosen_slot, chosen_index) = self.scheduler().select_io(&ready);
        chosen_slot.execute_at(chosen_index)
    }

    fn intake_all_workers(&self) -> bool {
        let mut completed = false;
        for slot in self.snapshot_workers() {
            completed |= slot.intake();
        }
        completed
    }

    fn snapshot_workers(&self) -> Vec<Arc<SimIoWorkerSlot>> {
        self.scheduler().workers.snapshot()
    }

    fn snapshot_writers(&self) -> Vec<Arc<SimWriterSlot>> {
        self.scheduler().writers.snapshot()
    }

    fn crash_process(&self, rotate_boot_id: bool) {
        // Rotate boot_id (when rebooting), advance process_epoch, release simulated flocks,
        // and detach dead writers/workers BEFORE any abort callback or waker executes.
        let next_boot_id = rotate_boot_id.then(|| self.scheduler().rng.next_uuid());
        let crashed_epoch = self.disk().crash_process(next_boot_id);

        let (dead_writers, dead_workers) = {
            let mut scheduler = self.scheduler();
            (
                scheduler.writers.drain_epoch(crashed_epoch, |s| s.epoch),
                scheduler
                    .workers
                    .drain_epoch(crashed_epoch, |s| s.slot.epoch),
            )
        };

        for writer in dead_writers {
            writer.abort();
        }
        for worker in dead_workers {
            worker.abort();
        }
    }

    fn disk(&self) -> MutexGuard<'_, InMemoryDisk> {
        self.disk.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
    fn faults(&self) -> MutexGuard<'_, FaultQueue> {
        self.io.faults()
    }

    fn scheduler(&self) -> MutexGuard<'_, SimScheduler> {
        self.scheduler
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::task::Context;
    use std::task::Waker;
    use std::time::Duration;

    use super::Simulation;

    #[test]
    fn virtual_clock_and_timers_advance_deterministically() {
        let sim = Simulation::new(1);
        assert_eq!(sim.now(), Duration::ZERO);
        assert_eq!(sim.next_timer_deadline(), None);

        let mut sleep = sim.sleep(Duration::from_millis(50));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(sleep.as_mut().poll(&mut cx).is_pending());
        assert_eq!(sim.next_timer_deadline(), Some(Duration::from_millis(50)));

        assert_eq!(sim.advance_time(Duration::from_millis(49)), 0);
        assert!(sleep.as_mut().poll(&mut cx).is_pending());

        assert_eq!(sim.advance_time(Duration::from_millis(1)), 1);
        assert!(sleep.as_mut().poll(&mut cx).is_ready());
        assert_eq!(sim.now(), Duration::from_millis(50));
        assert_eq!(sim.next_timer_deadline(), None);
    }

    #[cfg(not(feature = "shuttle"))]
    mod cache_seams {
        use std::ops::Range;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::task::Context;
        use std::task::Poll;
        use std::task::Waker;

        use async_trait::async_trait;
        use bytes::Bytes;
        use futures_util::stream;

        use crate::RemoteByteStream;
        use crate::RemoteCache;
        use crate::RemoteResult;
        use crate::RemoteStorage;
        use crate::cache::policy::RaceStragglers;
        use crate::sim::Simulation;

        const BLOCK: u64 = 1 << 20;

        struct MemoryRemote {
            data: Bytes,
            gets: AtomicUsize,
            stall_next: AtomicBool,
        }

        impl MemoryRemote {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "The test data fits in memory and uses the low byte of each sample."
            )]
            fn new(len: usize) -> Arc<Self> {
                let bytes: Vec<u8> = (0..len)
                    .map(|i| (i.wrapping_mul(31) ^ (i >> 7)) as u8)
                    .collect();
                Arc::new(Self {
                    data: Bytes::from(bytes),
                    gets: AtomicUsize::new(0),
                    stall_next: AtomicBool::new(false),
                })
            }

            fn gets(&self) -> usize {
                self.gets.load(Ordering::Acquire)
            }
        }

        #[async_trait]
        impl RemoteStorage for MemoryRemote {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "The test data fits in memory and uses the low byte of each sample."
            )]
            async fn get(
                &self,
                _path: &str,
                _version: Option<&str>,
                range: Range<u64>,
            ) -> RemoteResult<RemoteByteStream> {
                self.gets.fetch_add(1, Ordering::AcqRel);
                if self.stall_next.swap(false, Ordering::Relaxed) {
                    return Ok(Box::pin(stream::pending()));
                }
                let slice = self.data.slice(range.start as usize..range.end as usize);
                Ok(Box::pin(stream::iter([Ok(slice)])))
            }
        }

        #[test]
        fn simulation_supplies_a_timer_without_enabling_late_races() {
            let sim = Simulation::new(7);
            let store = MemoryRemote::new(4096);
            let builder = || {
                RemoteCache::builder(Arc::<MemoryRemote>::clone(&store))
                    .with_memory_capacity(BLOCK)
                    .with_simulation(&sim)
            };
            let with_sleep = || {
                let clock = sim.clone();
                builder().with_sleep(move |delay| clock.sleep(delay))
            };
            for (builder, expect_race) in [
                (builder(), false),
                (with_sleep(), true),
                (with_sleep().with_straggler_quantile(None), false),
                (builder().with_read_policy(RaceStragglers::default()), true),
            ] {
                let samples = store.gets() + RaceStragglers::HEARD;
                let cache = builder.build().unwrap();
                for i in 0..RaceStragglers::HEARD {
                    let file = cache.open(format!("sample-{i}"), "v1", 4096);
                    pollster::block_on(file.read(0..4096, None)).unwrap();
                }
                assert_eq!(store.gets(), samples);

                store.stall_next.store(true, Ordering::Relaxed);
                let file = cache.open("stalled", "v1", 4096);
                let mut read = std::pin::pin!(file.read(0..4096, None));
                let mut cx = Context::from_waker(Waker::noop());
                assert!(read.as_mut().poll(&mut cx).is_pending());
                assert_eq!(store.gets(), samples + 1);
                sim.advance_time(RaceStragglers::START);
                let result = read.as_mut().poll(&mut cx);
                if expect_race {
                    assert_eq!(store.gets(), samples + 2);
                    assert!(matches!(result, Poll::Ready(Ok(data)) if data == store.data));
                } else {
                    assert_eq!(store.gets(), samples + 1);
                    assert!(result.is_pending());
                }
            }
        }

        #[test]
        fn simulation_races_only_the_last_two_mib_of_columnar_files() {
            let sim = Simulation::new(7);
            let store = MemoryRemote::new(4 << 20);
            let cache = RemoteCache::builder(store)
                .with_memory_capacity(BLOCK)
                .with_simulation(&sim)
                .with_footer_racing(true)
                .build()
                .unwrap();

            for path in ["data.vortex", "data.parquet", "data.bin"] {
                let file = cache.open(path, "v1", 4 * BLOCK);
                for offset in [2 * BLOCK - 1, 2 * BLOCK, 4 * BLOCK - 1] {
                    // The first response can cancel the second GET before the source sees it.
                    let before = cache.stats().remote_gets();
                    pollster::block_on(file.read(offset..offset + 1, None)).unwrap();
                    let footer = path != "data.bin" && offset >= 2 * BLOCK;
                    assert_eq!(
                        cache.stats().remote_gets() - before,
                        if footer { 2 } else { 1 },
                        "{path} at {offset}"
                    );
                }
            }
        }

        #[test]
        #[expect(
            clippy::cast_possible_truncation,
            reason = "The test fixtures use bounded ranges and low bytes for data patterns."
        )]
        fn manual_mode_defers_disk_io_until_stepped() {
            let sim = Simulation::manual(7);
            let store = MemoryRemote::new((2 * BLOCK) as usize);
            let cache = RemoteCache::builder(Arc::<MemoryRemote>::clone(&store))
                .with_memory_capacity(BLOCK)
                .with_disk_file("nvme0.cache", 4 * BLOCK)
                .with_simulation(&sim)
                .build()
                .unwrap();

            let file = cache.open("beta", "v1", store.data.len() as u64);
            // Block 0 fills memory; block 1 spills block 0 to simulated disk.
            let mut cx = Context::from_waker(Waker::noop());
            let mut first = std::pin::pin!(file.read(0..4096, None));
            assert!(matches!(first.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));

            let mut second = std::pin::pin!(file.read(BLOCK..BLOCK + 4096, None));
            assert!(matches!(second.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
            assert!(
                sim.has_pending_work(),
                "manual mode must queue disk spill work"
            );
            assert!(sim.run_until_idle() > 0);

            // Re-reading block 0 now hits simulated disk and stays Pending until stepped.
            let gets_before = store.gets();
            let mut disk_read = std::pin::pin!(file.read(0..4096, None));
            assert!(disk_read.as_mut().poll(&mut cx).is_pending());
            assert!(sim.pending_io_count() > 0);
            assert!(sim.run_until_idle() > 0);
            let Poll::Ready(Ok(got)) = disk_read.as_mut().poll(&mut cx) else {
                panic!("simulated disk read must resolve after run_until_idle");
            };
            assert_eq!(got, store.data.slice(0..4096));
            assert_eq!(store.gets(), gets_before);
        }
    }
}
