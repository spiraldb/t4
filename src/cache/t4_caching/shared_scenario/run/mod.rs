mod actions;
mod fetch_counts;
mod operations;
#[cfg(test)]
mod retirement_tests;

use std::collections::BTreeMap;
use std::ops::Range;
use std::pin::pin;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use bytes::Bytes;
use fetch_counts::FetchCount;
use fetch_counts::LogFault;
use fetch_counts::Outbox;
use object_store::GetOptions;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use shuttle::future::block_on;

use super::Outcome;
use super::PinnedFile;
use super::ScenarioRead;
use super::ScriptedReads;
use super::SharedOperation;
use super::SharedSettings;
use super::SpawnAction;
use super::WideGets;
use super::fetches::PendingRead;
use super::model::Answer;
use super::model::Content;
use super::model::Model;
use super::model::ReadBounds;
use super::model::Version;
use super::remote::ProcessStore;
use super::remote::Remote;
use super::ticker::Ticker;
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::FileHandle;
use crate::cache::cache_stores::TestTransport;
use crate::cache::policy::Admit;
use crate::cache::policy::FixedPlacementPolicy;
use crate::cache::t4_caching::T4Caching;
use crate::cache::t4_caching::known_files::KnownFiles;
use crate::cache::test_waker::HostileExecutor;
use crate::io::file_system::FileSystem;
use crate::io::sync::Arc;
use crate::io::sync::thread::JoinHandle;
use crate::io::sync::thread::{self};

pub(super) struct ScenarioRun<'s> {
    settings: &'s SharedSettings,
    file_system: FileSystem,
    /// Each process's cache files, by number, in order.
    files: Vec<usize>,
    transport: TestTransport,
    remote: Remote,
    // Sample this before the worker releases the cache. A Shuttle lock can yield to a later write.
    script_step: Arc<AtomicUsize>,
    model: Model,
    slots: Vec<Slot>,
    spawned: Vec<Spawned>,
    #[cfg(test)]
    before_spawn: Option<Box<dyn FnOnce() + Send>>,
    held: bool,
    slices: Vec<HeldSlice>,
    short_reads: Vec<Bytes>,
    last_kill: usize,
    counted_chunk_failures: usize,
    read_fault: Option<usize>,
    log_fault: Option<LogFault>,
    outboxes: BTreeMap<(usize, usize), Outbox>,
    /// Each disruption permits one refetch per block of each affected file.
    disruptions: Vec<(usize, [bool; Model::FILES])>,
    /// Reads since the last quiet step. A spawned read can run until Join.
    reads: Vec<PendingRead>,
    /// Extra GETs for individual blocks outside a stable cache lifetime.
    fetch_history: BTreeMap<(Content, u64), FetchCount>,
    wide_gets: Option<WideGets>,
    /// Canceled reads and write-through puts can occupy chunks without a counted GET.
    /// These totals span rebuilds because the remote counts span them too.
    other_chunks: u64,
    written_paths: [bool; Model::FILES],
    // A path eviction can hide a warm disk version from known_size.
    cold_write: [Option<usize>; Model::FILES],
    ticker: Ticker,
}

/// A process's place in the script: its store, and its cache while it lives.
struct Slot {
    store: Arc<ProcessStore>,
    process: Option<Process>,
}

impl Slot {
    fn live_process(&mut self) -> &mut Process {
        self.process.as_mut().expect("live process")
    }
}

struct HeldSlice {
    region: Option<(usize, usize)>,
    bytes: Bytes,
    expected: Bytes,
}

struct Process {
    cache: T4Caching,
    retained: [Option<(Version, FileHandle)>; Model::FILES],
    built: usize,
    witnessed: [usize; Model::FILES],
    pending: [usize; Model::FILES],
    unsynced: bool,
    region_unsettled: bool,
    shutdown: bool,
    expected_owner: Option<(usize, usize)>,
    // A client can take ownership inside shutdown, before the log closes.
    shutdown_started: bool,
    retirement_after_shutdown: bool,
}

impl Process {
    const LOG_CLOSED: &str = "the persistence log failed; disk writes are closed";

    fn cache(&self) -> &T4Caching {
        &self.cache
    }

    fn retained(&self, file: usize) -> Option<(Version, PinnedFile)> {
        let (version, handle) = self.retained[file].clone()?;
        Some((version, PinnedFile::Retained(handle)))
    }

    fn retain(&mut self, file: usize, pin: Option<(Version, FileHandle)>) {
        self.retained[file] = pin;
    }

    fn can_lose_log(&self, fs: &FileSystem) -> bool {
        self.retirement_after_shutdown || fs.append_failed()
    }

    fn check_shutdown(&self, result: crate::Result<()>, fs: &FileSystem) {
        if let Err(error) = result {
            assert!(
                self.can_lose_log(fs)
                    && self.cache.cache_store().local_cache().is_some()
                    && matches!(&error, crate::Error::Io(io)
                        if io.to_string() == Process::LOG_CLOSED
                        || (io.kind() == std::io::ErrorKind::StorageFull
                            && fs.append_failed())),
                "unexpected shutdown error: {error}"
            );
        }
    }

    // None denotes a conflict. An absent or evicted entry proves no retirement.
    fn list_entry(&self, meta: ObjectMeta, uncontested: bool) -> Option<bool> {
        let Some(file) = self.cache.verified_file(&meta.location) else {
            return Some(false);
        };
        if KnownFiles::single_etag(meta.e_tag.as_deref()).is_some() || file.strong_etag().is_some()
        {
            return file.has_bytes_of(&meta).then_some(true);
        }
        if meta.e_tag.is_some() {
            return file.matches_untagged(&meta).then_some(true);
        }
        // An untagged hint cannot distinguish an older verified entry.
        uncontested.then_some(true)
    }

    fn verified_step(&self, remote: &Remote, file: usize) -> Option<usize> {
        let known = self.cache.verified_file(&Remote::path(file))?;
        // Identical untagged metadata proves only the earliest compatible write.
        let (_, step) = remote.metadata_step(known.meta(), &[0; Model::FILES]);
        Some(step)
    }

    fn connected(&self) -> bool {
        super::connected(&self.cache.cache_store())
    }

    fn is_closed_client(&self) -> bool {
        let store = self.cache.cache_store();
        store.local_cache().is_none()
            && store.shared_role().is_some_and(|role| role.client_closed())
    }

    fn unconfirmed(&self) -> usize {
        self.cache
            .cache_store()
            .shared_role()
            .unwrap()
            .unconfirmed_retirements()
    }
}

struct Spawned {
    start: ActionStart,
    thread: JoinHandle<(Outcome, usize)>,
}

struct ShutdownBarrier {
    built: usize,
    target_generation: Option<u64>,
    owner: Option<(usize, usize)>,
    pending: [usize; Model::FILES],
    overlapped: bool,
}

enum Retirement {
    None,
    Mutation,
    Forget,
}

struct ActionStart {
    first_kill: Option<usize>,
    flush: Flush,
    current: [usize; Model::FILES],
    floor: usize,
    size_pending: [usize; Model::FILES],
    strong_before_list: [Option<String>; Model::FILES],
    connected: bool,
    owner: Option<(usize, usize)>,
    barrier: Option<ShutdownBarrier>,
    retirement: Retirement,
    concurrent: bool,
    witnessed: usize,
    started: usize,
}

#[derive(Clone, Copy)]
struct Flush {
    slot: usize,
    built: usize,
    was_client: bool,
    had_unconfirmed: bool,
    can_flush: bool,
    before_observations: Option<usize>,
}

impl Flush {
    fn observed_store(&self, slots: &[Slot]) -> bool {
        self.before_observations
            .is_some_and(|before| slots[self.slot].store.observations() != before)
    }
}

impl<'s> ScenarioRun<'s> {
    /// Safety cap covering multi-window (`> 2 * T4Caching::WINDOW = 64 MiB`) scenario tests while
    /// `generate.rs` still bounds fuzzed sizes to `<= 8 MiB`.
    const MOST_FILE_BYTES: u64 = 72 * BLOCK_SIZE_U64;

    /// Rounds that settle the processes' threads; a wait past them hangs.
    const SETTLE_ROUNDS: usize = 2_048;
    /// PCT runs the others while the script's thread yields, as it lowers the yielder's
    /// priority below theirs.
    const SETTLE_STEPS: usize = 32;

    /// Cache file n is `cache<n>`; all configured files share `settings.disk_blocks` capacity.
    const CACHE_FILES: usize = 3;

    pub(super) fn start(settings: &'s SharedSettings) -> Self {
        let mut transport = TestTransport::default();
        if settings.loses_wakeups {
            transport = transport.losing_shutdown_wakeups();
        }
        if let Some(bytes) = settings.region_bytes() {
            transport = transport.with_region_bytes(bytes);
        }
        if settings.coalesces_frames() {
            transport = transport.coalescing_frames();
        }
        if settings.is_congested_ipc() {
            transport = transport
                .with_partial_direct_sends()
                .with_sender_limits(64, 2 * crate::cache::BLOCK_SIZE + 65_536);
        }
        let remote = Remote::new(settings.list);
        let slots = (0..settings.processes)
            .map(|_| Slot {
                store: Arc::new(remote.process_store()),
                process: None,
            })
            .collect();
        let mut run = Self {
            settings,
            file_system: FileSystem::default(),
            files: vec![0],
            ticker: Ticker::start(transport.clock().clone()),
            transport,
            remote,
            script_step: Default::default(),
            model: Model::default(),
            slots,
            spawned: Vec::new(),
            #[cfg(test)]
            before_spawn: None,
            held: false,
            slices: Vec::new(),
            short_reads: Vec::new(),
            last_kill: 0,
            counted_chunk_failures: 0,
            read_fault: None,
            log_fault: None,
            outboxes: BTreeMap::new(),
            disruptions: Vec::new(),
            reads: Vec::new(),
            fetch_history: BTreeMap::new(),
            wide_gets: settings.uses_custom_reads().then(WideGets::default),
            other_chunks: 0,
            written_paths: [false; Model::FILES],
            cold_write: [None; Model::FILES],
        };
        for slot in 0..run.slots.len() {
            run.build(slot, 0);
        }
        run
    }

    pub(super) fn apply(&mut self, step: usize, operation: &SharedOperation) {
        self.check_log_fault();
        self.ticker.progressed();
        if !matches!(
            operation,
            SharedOperation::Spawn { .. }
                | SharedOperation::HoldHandshakes
                | SharedOperation::Settle
                | SharedOperation::Tick
                | SharedOperation::CancelShutdown { .. }
                | SharedOperation::GiveUp { .. }
        ) {
            self.release_handshakes();
        }
        // Shutdown preserves disk hits but closes allocation. CLOCK can still admit to memory.
        let owner_disk_closed = self.settings.admits_only_to_disk()
            && (self.local_owner().is_some_and(|(slot, _)| {
                self.process(slot)
                    .is_some_and(|owner| owner.shutdown_started)
            }) || self.spawned.iter().any(|task| task.start.barrier.is_some()));
        let admission_closed = self.file_system.space_constrained()
            || self.file_system.append_failed()
            || owner_disk_closed;

        self.carry_out(step, operation);
        self.refresh_outboxes(step, false);
        self.check_log_fault();
        if admission_closed {
            self.allow_uncached(step, |_| true);
        }
        for slice in &self.slices {
            assert_eq!(slice.bytes, slice.expected, "after {operation:?}");
        }
        if !self.held && self.spawned.is_empty() {
            self.check_quiet(step, operation);
        }
    }

    #[cfg(test)]
    pub(super) fn before_next_spawn(&mut self, wait: impl FnOnce(&FileSystem) + Send + 'static) {
        let fs = self.file_system.clone();
        self.before_spawn = Some(Box::new(move || wait(&fs)));
    }

    #[cfg(test)]
    pub(super) fn process_store(&self, slot: usize) -> &ProcessStore {
        &self.slots[slot].store
    }

    #[cfg(test)]
    pub(super) fn wait_for_held_gets(&self, process: usize, count: usize) {
        let store = &self.slots[self.slot(process)].store;
        for _ in 0..Self::SETTLE_ROUNDS {
            if store.held_gets() >= count {
                return;
            }
            thread::yield_now();
        }
        panic!("process {process} never held {count} GETs");
    }

    #[cfg(test)]
    pub(super) fn floor(&self, file: usize) -> usize {
        self.model.floor(file)
    }

    #[cfg(test)]
    pub(super) fn last_slice(&mut self) -> &mut Bytes {
        &mut self.slices.last_mut().unwrap().bytes
    }

    #[cfg(test)]
    pub(super) fn witnessed(&self, process: usize, file: usize) -> usize {
        self.process(process).unwrap().witnessed[file]
    }

    #[expect(
        clippy::unwrap_in_result,
        reason = "The test requires a live process. Only the file size can be unknown."
    )]
    pub(super) fn known_size(&self, process: usize, file: usize) -> Option<u64> {
        let cache = &self.process(process).unwrap().cache;
        block_on(cache.known_size(&Remote::path(file)))
    }

    #[cfg(test)]
    pub(super) fn retirement_after_shutdown(&self, process: usize) -> bool {
        self.process(process).unwrap().retirement_after_shutdown
    }

    #[cfg(test)]
    pub(super) fn append_failed(&self) -> bool {
        self.file_system.append_failed()
    }

    #[cfg(test)]
    pub(super) fn log_fault_armed(&self) -> bool {
        self.log_fault.is_some()
    }

    #[cfg(test)]
    pub(super) fn assert_log_closed(&self, process: usize) {
        let cache = &self.process(process).unwrap().cache;
        let error = block_on(cache.shutdown()).unwrap_err();
        assert!(
            matches!(&error, crate::Error::Io(io)
            if io.to_string() == Process::LOG_CLOSED),
            "unexpected shutdown error: {error}"
        );
    }

    #[cfg(test)]
    pub(super) fn fail_rebase(&self) {
        let path = std::path::PathBuf::from(format!("cache{}.log.tmp", self.files[0]));
        self.file_system.fail_writes_to(&path);
        let result = self.try_build(0);
        self.file_system.allow_writes_to(&path);
        assert!(
            matches!(result, Err(crate::Error::Io(e)) if e.kind() == std::io::ErrorKind::StorageFull)
        );
    }

    #[cfg(test)]
    pub(super) fn fetched_blocks(&self) -> u32 {
        self.fetch_counts().into_iter().sum()
    }

    #[cfg(test)]
    pub(super) fn fetch_counts(&self) -> Vec<u32> {
        self.remote
            .fetched(self.written_paths)
            .1
            .into_values()
            .collect()
    }

    #[cfg(test)]
    pub(super) fn flush_across(&mut self, slot: usize, takeover: impl FnOnce(&mut Self)) {
        assert_eq!(self.local_owner(), None);
        let flush = self.begin_read(slot).unwrap();
        takeover(self);
        block_on(
            self.process(slot)
                .unwrap()
                .cache
                .cache_store()
                .sync_forgets(),
        );
        assert!(!self.finish_flush(&flush));
        assert_eq!(self.process(slot).unwrap().unconfirmed(), 0);
    }

    pub(super) fn finish(mut self, step: usize) {
        self.release_handshakes();
        self.join_spawned();
        for slot in 0..self.slots.len() {
            self.sync(slot);
        }
        self.check_held();
        self.check_quiet(step, &SharedOperation::Join);
        // Shuttle fails the schedule if a thread is left blocked once these drop.
        for slot in &mut self.slots {
            slot.process = None;
        }
    }

    fn build(&mut self, slot: usize, step: usize) {
        // A fresh temporary log clears the failure flag from the old writer.
        self.check_log_fault();
        let cache = match self.try_build(slot) {
            Err(crate::Error::Io(e)) if e.kind() == std::io::ErrorKind::AddrInUse => {
                self.try_build(slot)
            }
            other => other,
        }
        .unwrap_or_else(|error| panic!("process {slot} built at step {step}: {error}"));
        if cache.cache_store().local_cache().is_none() {
            self.outboxes.insert((slot, step), Outbox::default());
        }
        self.slots[slot].process = Some(Process {
            cache,
            retained: Default::default(),
            built: step,
            witnessed: [0; Model::FILES],
            pending: [0; Model::FILES],
            unsynced: false,
            region_unsettled: false,
            shutdown: false,
            expected_owner: self.local_owner(),
            shutdown_started: false,
            retirement_after_shutdown: false,
        });
    }

    fn try_build(&self, slot: usize) -> crate::Result<T4Caching> {
        let settings = self.settings;
        let store = Arc::clone(&self.slots[slot].store) as Arc<dyn ObjectStore>;
        let builder = (self.files.iter()).fold(T4Caching::builder(store), |builder, &file| {
            let blocks = settings.disk_blocks;
            builder.with_disk_file(format!("cache{file}"), blocks * BLOCK_SIZE_U64)
        });
        let builder = builder
            .with_log_file(format!("cache{}.log", self.files[0]))
            .with_memory_capacity(settings.memory_blocks(slot) * BLOCK_SIZE_U64)
            .with_zero_copy_min_bytes(settings.zero_copy_min_bytes)
            .with_network_bytes_in_flight(settings.network_blocks * BLOCK_SIZE_U64)
            .with_waiting_gets_merged(settings.merged_up_to)
            .with_multiprocess_sharing()
            .with_test_transport(self.transport.clone())
            .with_test_file_system(self.file_system.clone());
        let builder = match settings.max_tracked_paths {
            Some(limit) => builder.with_max_tracked_paths(limit),
            None => builder,
        };
        let builder = match settings.on_disk {
            true => {
                builder.with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            }
            false => builder.with_bypass_below(settings.bypass_below),
        };
        let mut builder = builder.with_read_policy(ScriptedReads::new(self.wide_gets.clone()));
        if settings.is_write_through() {
            builder = builder.with_write_through(64 << 20);
        }
        if let Some(timeout) = settings.in_flight_wait_timeout() {
            let clock = self.transport.clock().clone();
            builder = builder
                .with_sleep(move |delay| Box::pin(Remote::sleep(clock.clone(), delay)))
                .with_in_flight_wait_timeout(timeout);
        }
        builder.build()
    }

    fn slot(&self, process: usize) -> usize {
        process % self.slots.len()
    }

    fn process(&self, process: usize) -> Option<&Process> {
        self.slots[self.slot(process)].process.as_ref()
    }

    fn retain_short(&mut self, bytes: &Bytes) {
        if bytes.len() < self.settings.zero_copy_min_bytes {
            self.short_reads.push(bytes.clone());
        }
    }

    fn check_held(&mut self) {
        for slice in self.slices.drain(..) {
            assert_eq!(slice.bytes, slice.expected, "retained bytes changed");
        }
    }

    fn drop_process(&mut self, process: usize, step: usize) {
        drop(self.take_process(self.slot(process), step));
    }

    fn take_process(&mut self, slot: usize, step: usize) -> Option<Process> {
        self.check_log_fault();
        let dropped = self.slots[slot].process.take()?;
        self.disruptions.push((step, Self::ALL_FILES));
        if dropped.cache.cache_store().local_cache().is_some() {
            self.allow_direct(step, None);
        }
        Some(dropped)
    }

    fn cancel<F: Future>(&self, slot: usize, future: F, polls: u8) -> Option<F::Output> {
        if self.settings.uses_poll_lock_executor() && slot == 1 {
            return HostileExecutor::new().cancel_after_polls(future, polls.into());
        }
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        for poll in 0..polls {
            // Match the poll-lock executor. A shutdown can need a peer's reply.
            if poll > 0 {
                thread::yield_now();
            }
            if let Poll::Ready(result) = future.as_mut().poll(&mut context) {
                return Some(result);
            }
        }
        None
    }

    /// A read the script waits on must not wait on a GET it holds.
    fn release_gets(&self) {
        for slot in &self.slots {
            slot.store.release();
        }
    }

    fn read_bounds(&self, slot: usize, file: usize, step: usize) -> ReadBounds {
        let proc = self.process(slot).unwrap();
        ReadBounds {
            since: proc.built.max(proc.witnessed[file]),
            retired: self.model.floor(file),
            started: step,
            completed: step,
        }
    }

    // Resolve and check the answer against the same snapshot, even if Join runs much later.
    fn check_and_record_answer(
        &mut self,
        flush: &Flush,
        read: &ScenarioRead,
        mut bounds: ReadBounds,
        answer: &Answer,
        concurrent: bool,
    ) {
        let Flush { slot, built, .. } = *flush;
        if let Answer::Bytes { bytes, .. } = answer {
            self.retain_short(bytes);
        }
        let observed = answer.e_tag().map(|e_tag| {
            self.remote
                .step_of_etag(read.file(), e_tag)
                .unwrap_or_else(|| {
                    panic!(
                        "{read:?} returned unknown ETag {e_tag} for file {}",
                        read.file()
                    )
                })
        });
        let file = read.file();
        // A pin fixes the version at open. The retirement floor still applies at read start.
        if let Some(pin) = read.pin() {
            assert_eq!(observed, Some(pin), "handle changed its pinned ETag");
            bounds.since = pin;
        }
        let step = self
            .model
            .check_read(file, bounds, read.range(), answer, observed)
            .unwrap_or_else(|| {
                panic!(
                    "{read:?} by a process built at step {built}, {bounds:?}, answered {answer:?}. Model {:?}",
                    self.model
                )
            });
        // A failed pinned GET can retire the path even if the client exits before Join.
        let retired = matches!(answer, Answer::StreamPrecondition { .. });
        if retired {
            self.note_owner_retirement();
        }
        if let Some(proc) = &mut self.slots[slot].process
            && proc.built == built
        {
            // A detached hint can read its own bytes without a change to the path snapshot.
            proc.unsynced |= retired || read.pin().is_some();
            // A fence can leave an older verified entry available to the next open.
            let witnessed = match answer {
                Answer::Bytes { .. } | Answer::StreamPrecondition { .. } if !concurrent => true,
                Answer::NotFound => true,
                Answer::StreamPrecondition { .. } => proc
                    .verified_step(&self.remote, file)
                    .is_none_or(|verified| verified >= step),
                Answer::Bytes { .. } | Answer::InvalidRange | Answer::Other => {
                    proc.verified_step(&self.remote, file) == Some(step)
                }
            };
            if read.pin().is_none() && witnessed {
                proc.witnessed[file] = proc.witnessed[file].max(step);
            }
        }
        let forget = match answer {
            Answer::NotFound | Answer::StreamPrecondition { .. } => true,
            Answer::Bytes { e_tag, .. } => KnownFiles::single_etag(e_tag.as_deref()).is_none(),
            Answer::InvalidRange => self.model.tagged_step_at(file, step).is_none(),
            _ => false,
        };
        self.note_client_paths(
            flush,
            bounds.started,
            bounds.completed,
            concurrent,
            [file],
            forget,
        );
    }

    /// Once no read is in flight: every claim and call ended, every span of a live connection
    /// free, a session for each client, and each block fetched no more often than the script
    /// explains.
    fn check_quiet(&mut self, step: usize, after: &SharedOperation) {
        self.check_model();
        self.ticker.progressed();
        // Eager forgets and canceled reads can outlive the last client call.
        // Require consecutive quiet samples without a barrier that confirms the outbox.
        let drain = self
            .slots
            .iter()
            .filter_map(|s| s.process.as_ref())
            .any(|p| p.unsynced && p.cache.cache_store().owner_connection().is_some());
        let required = if drain { Self::SETTLE_STEPS } else { 1 };
        let mut quiet = 0;
        let mut last_reason = String::new();
        for _ in 0..Self::SETTLE_ROUNDS {
            if let Some(reason) = self.unsettled() {
                last_reason = reason;
                quiet = 0;
            } else {
                quiet += 1;
            }
            if quiet == required {
                break;
            }
            thread::yield_now();
        }
        assert_eq!(
            quiet, required,
            "after step {step}, {after:?}, the processes never settle: {last_reason}"
        );
        // A canceled read can release chunks after the last call. The scan also
        // spans several locks and can see half of a retirement. Retry only on error.
        for (slot, entry) in self.slots.iter().enumerate() {
            let Some(process) = &entry.process else {
                continue;
            };
            let store = process.cache.cache_store();
            let Some(cache) = store.local_cache() else {
                continue;
            };
            const RETRIES: usize = 16;
            for attempt in 0..=RETRIES {
                let Err(error) = cache.check_at_rest() else {
                    break;
                };
                assert!(
                    attempt < RETRIES,
                    "after step {step}, {after:?}, owner {slot}: {error}"
                );
                thread::yield_now();
            }
        }
        self.short_reads.clear();
        self.refresh_outboxes(step, true);
        let owner = self.local_owner();
        for (slot, entry) in self.slots.iter_mut().enumerate() {
            let Some(process) = &mut entry.process else {
                continue;
            };
            process.expected_owner = owner.filter(|_| process.connected());
            // A held slice exempts the whole region from the free-span check.
            process.region_unsettled = self
                .slices
                .iter()
                .any(|slice| slice.region == Some((slot, process.built)));
        }
        // Both read EIO and write failure increment failed_chunks at consumption.
        // The writer can also consume a log fault as it drains.
        self.check_log_fault();
        let failures = self.file_system.failed_chunks();
        self.disruptions
            .extend((self.counted_chunk_failures..failures).map(|_| (step, Self::ALL_FILES)));
        self.counted_chunk_failures = failures;
        let armed = self.file_system.set_read_fault(false);
        self.check_read_fault(armed);
        self.check_fetches(step, after);
        self.check_what_a_kill_keeps(step, after);
        self.file_system.set_read_fault(armed);
    }

    /// Each block the owner's log names, as a kill now would leave it, is the block's own.
    fn check_what_a_kill_keeps(&self, step: usize, after: &SharedOperation) {
        let expected = |path: &[u8], e_tag: &str, size: u64, range: Range<u64>| {
            self.remote.bytes_of(&self.model, path, e_tag, size, range)
        };
        for slot in &self.slots {
            let Some(process) = &slot.process else {
                continue;
            };
            let store = process.cache.cache_store();
            let Some(owner) = store.local_cache() else {
                continue;
            };
            if let Err(error) = block_on(owner.check_what_a_kill_keeps(&expected)) {
                if process.can_lose_log(&self.file_system)
                    && error == "the log no longer replays: a build after a kill would start cold"
                {
                    continue;
                }
                panic!("after step {step}, {after:?}, a build after a kill: {error}");
            }
        }
    }

    /// In order, each once; file 0 if none.
    fn cache_files(named: &[usize]) -> Vec<usize> {
        let mut files: Vec<usize> = Vec::new();
        for file in named.iter().map(|file| file % Self::CACHE_FILES) {
            if !files.contains(&file) {
                files.push(file);
            }
        }
        if files.is_empty() {
            files.push(0);
        }
        files
    }

    /// The harness's own check, so any other failure is the cache's.
    fn check_model(&self) {
        for file in 0..Model::FILES {
            let size = block_on(self.remote.size(file));
            let expected = self.model.current(file).map(Content::size);
            assert_eq!(size, expected, "file {file}");
        }
    }

    pub(super) fn unsettled(&self) -> Option<String> {
        let live = || {
            (self.slots.iter().enumerate())
                .filter_map(|(slot, held)| Some((slot, held.process.as_ref()?)))
        };
        let local = live().find(|(_, process)| process.cache.cache_store().local_cache().is_some());
        let mut clients = 0;
        for (slot, process) in live() {
            let memory_blocks = self.settings.memory_blocks(slot);
            let store = process.cache.cache_store();
            let stats = process.cache.stats();
            let local_blocks = if stats.mode() == crate::CacheMode::SharedOwner {
                memory_blocks
            } else {
                0
            };
            assert_eq!(stats.memory_capacity_bytes(), local_blocks * BLOCK_SIZE_U64);
            if local_blocks == 0 {
                assert_eq!(stats.memory_used_bytes(), 0);
                assert_eq!(stats.memory_pinned_bytes(), 0);
            }
            let owner = store.local_cache();
            if owner.is_some_and(|owner| owner.in_flight_blocks() != 0) {
                return Some(format!("process {slot} still has blocks in flight"));
            }
            #[cfg(test)]
            {
                let expected_capacity = self.settings.max_tracked_paths.unwrap_or_else(|| {
                    let blocks =
                        memory_blocks + self.settings.disk_blocks * self.files.len() as u64;
                    usize::try_from(4 * blocks).unwrap().max(65_536)
                });
                assert_eq!(
                    process.cache.known_files_capacity(),
                    expected_capacity,
                    "process {slot}"
                );
                assert!(process.cache.known_files_len() <= expected_capacity);
                assert_eq!(
                    store.shared_role().map(|role| role.retirement_capacity()),
                    Some(expected_capacity),
                    "process {slot}"
                );
                if let Some(owner) = owner {
                    // Test builds yield inside retirement under the log lock.
                    // Wait for that critical section before we sample the chunks.
                    let _ = owner.pending_log_metadata_counts();
                    assert_eq!(owner.tracked_paths_capacity(), expected_capacity);
                    assert!(owner.tracked_paths_len() <= expected_capacity);
                }
            }
            let Some(owner) = store.owner_connection() else {
                continue;
            };
            let calls = owner.calls_waiting();
            if !calls.is_empty() {
                return Some(format!("process {slot}'s calls {calls:?} wait"));
            }
            if owner.open_read_count() != 0 {
                return Some(format!("process {slot} still has open reads"));
            }
            if owner.owner_gone() {
                if !process.shutdown
                    && let Some((owner_slot, owner)) = local
                    && process.expected_owner == Some((owner_slot, owner.built))
                {
                    return Some(format!("process {slot} lost its live owner"));
                }
                continue;
            }
            assert!(
                !process.shutdown,
                "process {slot} reconnected after shutdown"
            );
            if !process.unsynced && process.unconfirmed() != 0 {
                return Some(format!("process {slot} still has unconfirmed retirements"));
            }
            let holds_span = self.slices.iter().any(|slice| {
                #[cfg(test)]
                if !owner.region_holds(&slice.bytes) {
                    return false;
                }
                slice.region == Some((slot, process.built))
            });
            if !holds_span && !owner.region_all_free() {
                return Some(format!("process {slot} has spans lent or held"));
            }
            clients += 1;
        }
        let serving = local.map(|(_, process)| process.cache.cache_store().live_sessions());
        if let Some(serving) = serving
            && serving != clients
        {
            return Some(format!(
                "the owner serves {serving} sessions, for {clients} clients"
            ));
        }
        None
    }
}

impl ScenarioRun<'_> {
    fn release_handshakes(&mut self) {
        if self.held {
            self.transport.release_handshakes();
            self.held = false;
        }
    }

    // A client can take ownership during a read, even as another process exits.
    // The slot and build step identify one incarnation across restarts.
    fn local_owner(&self) -> Option<(usize, usize)> {
        self.slots.iter().enumerate().find_map(|(slot, held)| {
            let process = held.process.as_ref()?;
            process.cache.cache_store().local_cache()?;
            Some((slot, process.built))
        })
    }

    fn drive<F: Future>(&self, slot: usize, future: F) -> F::Output {
        if self.settings.uses_poll_lock_executor() && slot == 1 {
            HostileExecutor::new().drive(future)
        } else {
            block_on(future)
        }
    }

    fn note_owner_retirement(&mut self) {
        if let Some((owner, _)) = self.local_owner() {
            let proc = self.slots[owner].process.as_mut().unwrap();
            proc.retirement_after_shutdown |= proc.shutdown_started;
        }
    }

    // Only a call on the same client incarnation can flush its outbox.
    fn spawned_can_flush(&self, owner: (usize, usize)) -> bool {
        self.spawned.iter().any(|task| {
            let start = &task.start;
            let flush = &start.flush;
            let live = self.process(flush.slot).filter(|p| p.built == flush.built);
            // An unsynced forget can send its own frame on a new connection,
            // even if the outbox was empty at spawn.
            if matches!(start.retirement, Retirement::Forget) {
                return start.connected || live.is_some_and(Process::connected);
            }
            (flush.slot, flush.built) != owner
                && flush.can_flush
                && (flush.had_unconfirmed || live.is_some_and(|p| p.unconfirmed() != 0))
        })
    }

    fn begin_flush(&mut self, slot: usize) -> Option<Flush> {
        self.begin_flush_with(slot, true)
    }

    fn begin_flush_with(&mut self, slot: usize, can_flush: bool) -> Option<Flush> {
        let proc = self.process(slot)?;
        let flush = Flush {
            slot,
            built: proc.built,
            was_client: proc.cache.cache_store().local_cache().is_none(),
            had_unconfirmed: proc.unconfirmed() != 0,
            can_flush,
            before_observations: None,
        };
        self.note_peer_flush(&flush);
        Some(flush)
    }

    // A read or mutation on the same handle can queue work after a spawned barrier.
    fn note_shutdown_overlap(&mut self, slot: usize) {
        let Some(built) = self.process(slot).map(|proc| proc.built) else {
            return;
        };
        for task in &mut self.spawned {
            if task.start.flush.slot == slot
                && task.start.flush.built == built
                && let Some(barrier) = &mut task.start.barrier
            {
                barrier.overlapped = true;
            }
        }
    }

    fn begin_read(&mut self, slot: usize) -> Option<Flush> {
        self.note_shutdown_overlap(slot);
        let mut flush = self.begin_flush(slot)?;
        flush.before_observations = Some(self.slots[slot].store.observations());
        Some(flush)
    }

    // A peer can take ownership and seal its log during the call. A local
    // takeover always applies its own outbox before it seals the log.
    fn note_peer_flush(&mut self, flush: &Flush) {
        if flush.can_flush
            && flush.had_unconfirmed
            && self.local_owner() != Some((flush.slot, flush.built))
        {
            self.note_owner_retirement();
        }
    }

    fn finish_flush(&mut self, flush: &Flush) -> bool {
        self.note_peer_flush(flush);
        // A request can still reach the owner after the client drops its slot.
        let observed = flush.observed_store(&self.slots);
        if observed {
            self.note_owner_retirement();
        }
        observed
    }

    fn barrier(&self, slot: usize) -> ShutdownBarrier {
        let proc = self.process(slot).unwrap();
        ShutdownBarrier {
            built: proc.built,
            target_generation: proc
                .cache
                .cache_store()
                .shared_role()
                .unwrap()
                .unconfirmed_generation(),
            owner: self.local_owner(),
            pending: proc.pending,
            overlapped: self
                .spawned
                .iter()
                .any(|s| s.start.flush.slot == slot && s.start.flush.built == proc.built),
        }
    }

    fn finish_shutdown(
        &mut self,
        slot: usize,
        barrier: ShutdownBarrier,
        result: crate::Result<()>,
        closed_client: Option<T4Caching>,
    ) {
        let ShutdownBarrier {
            built,
            target_generation,
            owner,
            pending,
            overlapped,
        } = barrier;
        let current_owner = self.local_owner();
        let sealed_here = current_owner == Some((slot, built));
        let same_owner = sealed_here || (owner.is_some() && owner == current_owner);
        // The owner can report a closed log before Join delivers a racing action's outcome.
        if result.is_err()
            && sealed_here
            && (self.spawned_can_flush((slot, built))
                || self.spawned.iter().any(|task| {
                    matches!(task.start.retirement, Retirement::Mutation)
                        || task.start.flush.observed_store(&self.slots)
                }))
        {
            self.note_owner_retirement();
        }
        let proc = self.slots[slot]
            .process
            .as_mut()
            .filter(|proc| proc.built == built);
        let cache = match &proc {
            Some(proc) => {
                proc.check_shutdown(result, &self.file_system);
                &proc.cache
            }
            None if same_owner => {
                result.expect("a dropped client must finish shutdown");
                closed_client
                    .as_ref()
                    .expect("shutdown must close the original client")
            }
            None => return,
        };
        if same_owner {
            let store = cache.cache_store();
            let role = store.shared_role().unwrap();
            // Join can follow a new forget on the same handle. Shutdown covers only
            // the retirements that preceded its barrier.
            if let Some(target) = target_generation {
                assert!(
                    store.confirmed_generation() >= target,
                    "shutdown of slot {slot} missed retirement generation {target}"
                );
            }
            if !overlapped {
                assert_eq!(role.unconfirmed_retirements(), 0, "shutdown of slot {slot}");
            }
            self.model.retire(pending);
        }
        let Some(proc) = proc else { return };
        if same_owner {
            for (floor, confirmed) in proc.pending.iter_mut().zip(pending) {
                if *floor <= confirmed {
                    *floor = 0;
                }
            }
            if !overlapped {
                proc.unsynced = false;
            }
        }
        proc.shutdown = true;
    }

    fn cancel_metadata(&mut self, slot: usize, file: usize, step: usize) {
        // A concurrent action can evict the entry before the warm HEAD.
        if !self.spawned.is_empty() || self.model.current(file).is_none() {
            return;
        }
        let Some(proc) = self.process(slot).filter(|p| !p.shutdown && p.connected()) else {
            return;
        };
        let path = Remote::path(file);
        let expected = block_on(self.slots[slot].store.head(&path)).unwrap();
        // A HEAD adds attributes to a LIST snapshot. Only a strong tag preserves
        // the old barrier across that upgrade.
        let strong = KnownFiles::single_etag(expected.e_tag.as_deref()).is_some();
        let duplicate = proc.cache.verified_file(&path).is_some_and(|file| {
            file.has_bytes_of(&expected)
                || (file.attributes().is_some() && file.matches_untagged(&expected))
        });
        let cache = proc.cache.clone();
        let flush = self.begin_read(slot).unwrap();
        let store = &self.slots[slot].store;
        let options = GetOptions::new()
            .with_head(true)
            .with_if_none_match(Some("absent"));
        // The inner HEAD completes in one poll. Drop the future at the first barrier wait.
        if let Some(result) = self.cancel(slot, cache.get_opts(&path, options), 1) {
            assert_eq!(result.unwrap().meta, expected);
        }
        let observations = store.observations();
        if !duplicate && strong && step.is_multiple_of(2) {
            // This snapshot owns the latest retirement. An unrelated warm hit
            // need not flush a different path's outstanding requests.
            let size = expected.size;
            let handle = cache.open_listed(expected.clone());
            match step % 3 {
                0 => assert!(block_on(handle.read_ranges(&[], None)).unwrap().is_empty()),
                kind => {
                    let error = if kind == 1 {
                        block_on(handle.read_ranges(&[0..1, size..u64::MAX], None)).unwrap_err()
                    } else {
                        block_on(handle.read(size..size + 1, None)).unwrap_err()
                    };
                    assert_eq!(Answer::classify_error(&error), Answer::InvalidRange);
                }
            }
            let proc = self.process(slot).unwrap();
            if proc.connected() {
                assert_eq!(proc.unconfirmed(), 0);
            }
        }
        assert_eq!(block_on(cache.head(&path)).unwrap(), expected);
        assert_eq!(
            store.observations(),
            observations,
            "HEAD missed the warm entry"
        );
        self.finish_flush(&flush);
        let version = self.model.current_steps()[file];
        self.slots[slot].process.as_mut().unwrap().witnessed[file] = version;
        self.note_client_paths(&flush, step, step, false, [file], !strong);
        // A warm HEAD only waits for its own snapshot. A duplicate can skip an unrelated forget.
        if !flush.was_client || !duplicate {
            self.slots[slot].process.as_mut().unwrap().pending[file] = version;
            self.confirm(slot);
        }
    }

    fn finish_invalidation(
        &mut self,
        start: &ActionStart,
        completed: usize,
        floors: [usize; Model::FILES],
        confirmed: bool,
    ) {
        let slot = start.flush.slot;
        // A receipt before Kill survives the owner. A call across Kill can reach
        // an abandoned log, so its receipt alone proves no durable floor.
        if confirmed && start.first_kill.is_none_or(|kill| completed < kill) {
            self.model.retire(floors);
        }
        let Some(proc) = self.slots[slot]
            .process
            .as_mut()
            .filter(|p| p.built == start.flush.built)
        else {
            return;
        };
        for (file, floor) in floors.into_iter().enumerate() {
            proc.witnessed[file] = proc.witnessed[file].max(floor);
            // A sibling can refill the outbox after the old owner replies.
            // Its next receipt proves nothing about a call across Kill.
            if !confirmed && start.first_kill.is_none() {
                proc.pending[file] = proc.pending[file].max(floor);
            }
        }
        if !start.concurrent {
            self.confirm(slot);
        }
    }

    fn confirm(&mut self, slot: usize) {
        let owner = self.local_owner();
        if let Some(proc) = &mut self.slots[slot].process {
            if !self.spawned.is_empty()
                || (!proc.connected()
                    && !(proc.shutdown && owner.is_some() && proc.unconfirmed() == 0))
            {
                proc.unsynced = true;
                return;
            }
            proc.unsynced = false;
            self.model.retire(std::mem::take(&mut proc.pending));
            assert_eq!(proc.unconfirmed(), 0, "slot {slot}");
        }
    }

    fn sync(&mut self, process: usize) {
        let slot = self.slot(process);
        if let Some(flush) = self.begin_flush(slot) {
            let proc = self.process(slot).unwrap();
            block_on(proc.cache.cache_store().sync_forgets());
            self.finish_flush(&flush);
            self.confirm(slot);
        }
    }

    #[cfg(test)]
    pub(super) fn process_cache(&self, process: usize) -> T4Caching {
        let slot = self.slot(process);
        self.process(slot).expect("live process").cache.clone()
    }

    #[cfg(test)]
    pub(super) fn remote_bytes(&self, process: usize, file: usize) -> Bytes {
        let slot = self.slot(process);
        let path = Remote::path(file);
        block_on(async { self.slots[slot].store.get(&path).await?.bytes().await }).unwrap()
    }
}
