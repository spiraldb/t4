use std::collections::BTreeMap;
use std::ops::Range;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::future::join_all;
use object_store::{GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt};
use shuttle::future::block_on;

use super::model::{Answer, Content, Model};
use super::remote::{ConditionalOutcome, ProcessStore, Remote};
use super::ticker::Ticker;
use super::{
    Outcome, ScenarioRead, ScriptedReads, SharedDiskFault, SharedOperation, SharedSettings,
    SpawnAction,
};
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::cache_stores::TestTransport;
use crate::cache::policy::{Admit, FixedPlacementPolicy};
use crate::cache::t4_caching::T4Caching;
use crate::cache::test_waker::HostileExecutor;
use crate::io::file_system::FileSystem;
use crate::io::sync::Arc;
use crate::io::sync::thread::{self, JoinHandle};

#[path = "fetches.rs"]
mod fetches;
use fetches::{FetchCount, LogFault, Outbox, PendingRead, ReadRequest};

pub(super) struct ScenarioRun<'s> {
    settings: &'s SharedSettings,
    file_system: FileSystem,
    /// Each process's cache files, by number, in order.
    files: Vec<usize>,
    transport: TestTransport,
    remote: Remote,
    model: Model,
    slots: Vec<Slot>,
    spawned: Vec<Spawned>,
    #[cfg(test)]
    before_spawn: Option<Box<dyn FnOnce() + Send>>,
    held: bool,
    slices: Vec<HeldSlice>,
    last_kill: usize,
    counted_chunk_failures: usize,
    read_fault: Option<usize>,
    log_fault: Option<LogFault>,
    outboxes: BTreeMap<(usize, usize), Outbox>,
    /// Each step permits a refetch of one content or, for a global disruption, all contents.
    disruptions: Vec<(usize, Option<Content>)>,
    /// Reads since the last quiet step. A spawned read can run until Join.
    reads: Vec<PendingRead>,
    /// Extra GETs for individual blocks outside a stable cache lifetime.
    fetch_history: BTreeMap<(Content, u64), FetchCount>,
    /// Canceled reads and write-through puts can occupy chunks without a counted GET.
    /// These totals span rebuilds because the remote counts span them too.
    other_chunks: u64,
    written_paths: [bool; Model::FILES],
    ticker: Ticker,
}

/// A process's place in the script: its store, and its cache while it lives.
struct Slot {
    store: Arc<ProcessStore>,
    process: Option<Process>,
}

struct HeldSlice {
    region: Option<(usize, usize)>,
    bytes: Bytes,
    expected: Bytes,
}

struct Process {
    cache: T4Caching,
    built: usize,
    witnessed: [usize; Model::FILES],
    pending: [usize; Model::FILES],
    unsynced: bool,
    shutdown: bool,
    expected_owner: Option<(usize, usize)>,
    // A client can take ownership inside shutdown, before the log closes.
    shutdown_started: bool,
    retirement_after_shutdown: bool,
}

impl Process {
    const LOG_CLOSED: &str = "the persistence log failed; disk writes are closed";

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

    // An absent entry accepts any hint. A verified entry accepts the listed
    // version and rejects an untagged hint for the same path.
    fn verified_list_entry(&self, mut meta: ObjectMeta) -> bool {
        let cache = self.cache.handle_backend();
        if meta.e_tag.is_none() {
            return !cache.can_read_cache(&meta);
        }
        if !cache.can_read_cache(&meta) {
            return false;
        }
        meta.e_tag = None;
        !cache.can_read_cache(&meta)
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
    thread: JoinHandle<Outcome>,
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
    flush: Flush,
    current: [usize; Model::FILES],
    floor: usize,
    size_pending: [usize; Model::FILES],
    connected: bool,
    owner: Option<(usize, usize)>,
    barrier: Option<ShutdownBarrier>,
    retirement: Retirement,
    concurrent: bool,
    witnessed: usize,
    started: usize,
}

struct Flush {
    slot: usize,
    built: usize,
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
    const SETTLE_ROUNDS: usize = 10_000;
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
        let remote = Remote::default();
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
            model: Model::default(),
            slots,
            spawned: Vec::new(),
            #[cfg(test)]
            before_spawn: None,
            held: false,
            slices: Vec::new(),
            last_kill: 0,
            counted_chunk_failures: 0,
            read_fault: None,
            log_fault: None,
            outboxes: BTreeMap::new(),
            disruptions: Vec::new(),
            reads: Vec::new(),
            fetch_history: BTreeMap::new(),
            other_chunks: 0,
            written_paths: [false; Model::FILES],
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
        let owner_disk_closed = self.settings.on_disk
            && (self.local_owner().is_some_and(|(slot, _)| {
                self.process(slot)
                    .is_some_and(|owner| owner.shutdown_started)
            }) || self.spawned.iter().any(|task| task.start.barrier.is_some()));
        let admission_closed = self.file_system.space_constrained()
            || self.file_system.append_failed()
            || owner_disk_closed;

        self.carry_out(step, operation);
        self.refresh_outboxes(false);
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
    pub(super) fn wait_for_held_get(&self, process: usize) {
        let store = &self.slots[self.slot(process)].store;
        for _ in 0..Self::SETTLE_ROUNDS {
            if store.has_held_get() {
                return;
            }
            thread::yield_now();
        }
        panic!("process {process} never reached the GET gate");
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

    #[cfg(test)]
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
        self.join_spawned(step);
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
            Err(crate::Error::Io(ref e)) if e.kind() == std::io::ErrorKind::AddrInUse => {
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
            built: step,
            witnessed: [0; Model::FILES],
            pending: [0; Model::FILES],
            unsynced: false,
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
            .with_memory_capacity(settings.memory_blocks * BLOCK_SIZE_U64)
            .with_network_rate(
                settings.network_blocks * BLOCK_SIZE_U64,
                Duration::from_secs(1),
            )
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
            false => builder,
        };
        let mut builder = builder.with_read_policy(ScriptedReads {
            custom: settings.uses_custom_reads(),
            next: Default::default(),
        });
        if settings.is_write_through() {
            builder = builder.with_write_through();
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

    fn check_held(&mut self) {
        for slice in self.slices.drain(..) {
            assert_eq!(slice.bytes, slice.expected, "retained bytes changed");
        }
    }

    fn carry_out(&mut self, step: usize, operation: &SharedOperation) {
        match *operation {
            SharedOperation::CheckHeld => self.check_held(),
            SharedOperation::CancelMetadata { process, file } => {
                self.cancel_metadata(self.slot(process), file % Model::FILES, step);
            }
            SharedOperation::Read { process, ref read }
            | SharedOperation::Hold { process, ref read } => {
                self.release_gets();
                let slot = self.slot(process);
                let Some(flush) = self.begin_read(slot) else {
                    return;
                };
                self.note_read(slot, read, step, step);
                let proc = self.process(slot).unwrap();
                let witnessed = proc.witnessed[read.file()];
                let retain = matches!(operation, SharedOperation::Hold { .. })
                    && proc.cache.cache_store().owner_connection().is_some();
                let answer = self.drive(slot, read.answer(&proc.cache));
                let observed = self.finish_flush(&flush);
                self.check_and_record_answer(slot, read, flush.built, witnessed, step, &answer);
                if retain
                    && let Answer::Bytes { bytes, .. } = &answer
                    && !bytes.is_empty()
                {
                    // An oversized answer or an already free region proves a detached copy,
                    // even in the fuzz build without access to the region address range.
                    let fits = self
                        .settings
                        .region_bytes()
                        .is_none_or(|limit| bytes.len() as u64 <= limit);
                    let region = self
                        .process(slot)
                        .unwrap()
                        .cache
                        .cache_store()
                        .owner_connection()
                        .filter(|owner| fits && !owner.region_all_free())
                        .map(|_| (slot, flush.built));
                    let bytes = bytes.slice(bytes.len() / 3..);
                    self.slices.push(HeldSlice {
                        region,
                        expected: Bytes::copy_from_slice(&bytes),
                        bytes,
                    });
                }
                // A GET or HEAD can publish another retirement after StartRead.
                if !self.spawned.is_empty()
                    || !matches!(answer, Answer::Bytes {ref bytes, ..} if !bytes.is_empty())
                {
                    self.slots[slot].process.as_mut().unwrap().unsynced = true;
                } else if observed {
                    self.sync(slot);
                } else {
                    self.confirm(slot);
                }
            }
            SharedOperation::ReadAtOnce { process, ref reads } => {
                self.release_gets();
                let slot = self.slot(process);
                let Some(flush) = self.begin_read(slot) else {
                    return;
                };
                for read in reads {
                    self.note_read(slot, read, step, step);
                }
                let proc = self.process(slot).unwrap();
                let before_witnessed = proc.witnessed;
                let answers = self.drive(
                    slot,
                    join_all(reads.iter().map(|read| read.answer(&proc.cache))),
                );
                self.finish_flush(&flush);
                for (read, answer) in reads.iter().zip(&answers) {
                    self.check_and_record_answer(
                        slot,
                        read,
                        flush.built,
                        before_witnessed[read.file()],
                        step,
                        answer,
                    );
                }
                // A concurrent attributes refresh can follow the last StartRead.
                if self.spawned.is_empty() {
                    self.sync(slot);
                } else {
                    self.slots[slot].process.as_mut().unwrap().unsynced = true;
                }
            }
            SharedOperation::Spawn {
                process,
                ref action,
            } => self.action(step, process, action.clone(), true),
            SharedOperation::KnownSize { process, file } => {
                self.action(step, process, SpawnAction::KnownSize { file }, false)
            }
            SharedOperation::List { process, delimiter } => {
                self.action(step, process, SpawnAction::List { delimiter }, false)
            }
            SharedOperation::ReadListed {
                process,
                file,
                stale,
                ref range,
            } => self.action(
                step,
                process,
                SpawnAction::ReadListed {
                    file,
                    stale,
                    range: range.clone(),
                },
                false,
            ),
            SharedOperation::ForgetUnsynced { process, file, all } => self.action(
                step,
                process,
                SpawnAction::ForgetUnsynced { file, all },
                false,
            ),
            SharedOperation::Shutdown { process } => {
                self.action(step, process, SpawnAction::Shutdown, false)
            }
            SharedOperation::ConditionalRead {
                process,
                file,
                kind,
                head,
            } => {
                self.release_gets();
                let slot = self.slot(process);
                let file = file % Model::FILES;
                let Some(flush) = self.begin_read(slot) else {
                    return;
                };
                let current_step = self.model.current_steps()[file];
                let cache = self.process(slot).unwrap().cache.clone();
                let outcome = self.drive(slot, self.remote.conditional(&cache, file, kind, head));
                self.finish_flush(&flush);
                let witnessed_step = match &outcome {
                    ConditionalOutcome::Matched {
                        e_tag: Some(tag), ..
                    }
                    | ConditionalOutcome::NotModified { e_tag: tag } => {
                        self.remote.step_of_etag(file, tag).unwrap_or(current_step)
                    }
                    ConditionalOutcome::Matched { e_tag: None, .. }
                    | ConditionalOutcome::NotFound
                    | ConditionalOutcome::Precondition { retired_all: true } => current_step,
                    ConditionalOutcome::Precondition { retired_all: false } => 0,
                };
                match outcome {
                    ConditionalOutcome::Matched { forwarded, .. }
                        if !forwarded || !self.spawned.is_empty() =>
                    {
                        self.note_paths(slot, step, [file], false);
                        // A concurrent metadata update can fence out remember_answer.
                        // The caller still saw this version, even if the owner did not.
                        let proc = self.slots[slot].process.as_mut().unwrap();
                        proc.witnessed[file] = proc.witnessed[file].max(witnessed_step);
                        if forwarded {
                            self.record_mutation_outcome(slot, step, &[]);
                        } else {
                            proc.unsynced = true;
                        }
                    }
                    ConditionalOutcome::Precondition { retired_all: false } => {
                        self.note_paths(slot, step, [file], false);
                        self.record_mutation_outcome(slot, step, &[]);
                    }
                    _ => self.record_mutation_outcome(slot, step, &[(file, witnessed_step)]),
                }
                self.disruptions.push((step, None));
            }
            SharedOperation::CancelShutdown { process, polls } => {
                let slot = self.slot(process);
                if polls == 0 || self.process(slot).is_none() {
                    return;
                }
                let barrier = self.barrier(slot);
                let flush = self.begin_flush(slot).unwrap();
                let proc = self.slots[slot].process.as_mut().unwrap();
                let cache = proc.cache.clone();
                let mut shutdown = pin!(cache.shutdown());
                let mut cx = Context::from_waker(Waker::noop());
                let mut ready = None;
                for _ in 0..polls {
                    if let Poll::Ready(result) = shutdown.as_mut().poll(&mut cx) {
                        ready = Some(result);
                        break;
                    }
                    thread::yield_now();
                }
                let is_owner = cache.cache_store().local_cache().is_some();
                proc.shutdown_started |= is_owner;
                if !is_owner {
                    self.allow_direct(step, Some(slot));
                } else if self.settings.on_disk {
                    self.allow_uncached(step, |_| true);
                }
                self.finish_flush(&flush);
                if is_owner && self.spawned_can_flush((slot, flush.built)) {
                    self.note_owner_retirement();
                }
                if let Some(result) = ready {
                    self.finish_shutdown(slot, barrier, result, None);
                } else {
                    let proc = self.slots[slot].process.as_mut().unwrap();
                    proc.shutdown |= cache.cache_store().shared_role().unwrap().client_closed();
                }
                self.disruptions.push((step, None));
            }
            SharedOperation::FailNextListen => self.transport.fail_next_listen(),
            SharedOperation::HoldHandshakes => {
                self.transport.hold_handshakes();
                self.held = true;
            }
            SharedOperation::Join => self.join_spawned(step),
            SharedOperation::GiveUp {
                process,
                ref read,
                polls,
            } => {
                let slot = self.slot(process);
                let Some(flush) = self.begin_read(slot) else {
                    return;
                };
                self.note_canceled_read(slot, read, step, polls);
                let proc = self.process(slot).unwrap();
                let witnessed = proc.witnessed[read.file()];
                let result = self.cancel(slot, read.answer(&proc.cache), polls);
                self.finish_flush(&flush);
                if let Some(answer) = result {
                    self.check_and_record_answer(slot, read, flush.built, witnessed, step, &answer);
                }
                self.slots[slot].process.as_mut().unwrap().unsynced = true;
                self.note_given_up(read, step);
            }
            SharedOperation::WriteBehind { file, size } => {
                let file = file % Model::FILES;
                let size = size.map(|size| size.min(Self::MOST_FILE_BYTES));
                let version = self.model.write(file, step, size);
                block_on(self.remote.write(file, version));
            }
            SharedOperation::WriteBehindUntagged { file, size } => {
                let file = file % Model::FILES;
                let size = size.min(Self::MOST_FILE_BYTES);
                let version = self.model.write_untagged(file, step, size);
                self.remote.write_untagged(file, version);
            }
            SharedOperation::Write {
                process,
                file,
                size,
            } => self.action(step, process, SpawnAction::Write { file, size }, false),
            SharedOperation::Copy {
                process,
                from,
                to,
                if_not_exists,
            } => self.copy_or_rename(step, process, from, to, if_not_exists, false),
            SharedOperation::Rename {
                process,
                from,
                to,
                if_not_exists,
            } => self.copy_or_rename(step, process, from, to, if_not_exists, true),
            SharedOperation::DeleteStream { process, ref files } => {
                self.delete_stream(step, process, files)
            }
            SharedOperation::PutMultipart {
                process,
                file,
                size,
                abort,
            } => self.put_multipart(step, process, file, size, abort),
            SharedOperation::Forget { process, file } => {
                self.action(
                    step,
                    process,
                    SpawnAction::ForgetUnsynced { file, all: false },
                    false,
                );
                self.sync(process);
            }
            SharedOperation::Drop { process } => self.drop_process(process, step),
            SharedOperation::Kill { process } => {
                if let Some(process) = self.process(process)
                    && let Some(owner) = process.cache.cache_store().local_cache()
                {
                    owner.abandon_persistence();
                    self.model.abandon();
                    self.last_kill = step;
                }
                self.drop_process(process, step);
            }
            SharedOperation::DropMidRead {
                process,
                ref read,
                polls,
            } => {
                let slot = self.slot(process);
                let Some(flush) = self.begin_read(slot) else {
                    return;
                };
                self.note_canceled_read(slot, read, step, polls);
                let process = self.take_process(slot, step).unwrap();
                let witnessed = process.witnessed[read.file()];
                let cache = process.cache.clone();
                let mut process = Some(process);
                let mut answer = Box::pin(async move { read.answer(&cache).await });
                let mut remaining = polls;
                let poll = std::future::poll_fn(move |cx| {
                    let result = answer.as_mut().poll(cx);
                    remaining -= 1;
                    if remaining == 0 || result.is_ready() {
                        // Drop the process before the executor drops the registered future.
                        drop(process.take());
                    }
                    result
                });
                let result = self.cancel(slot, poll, polls);
                self.finish_flush(&flush);
                if let Some(answer) = result {
                    self.check_and_record_answer(slot, read, flush.built, witnessed, step, &answer);
                }
                self.note_given_up(read, step);
            }
            SharedOperation::Restart { process } => {
                self.drop_process(process, step);
                self.build(self.slot(process), step);
            }
            SharedOperation::DiskFault(fault) => match fault {
                SharedDiskFault::Read => {
                    let armed = self.file_system.set_read_fault(true);
                    self.check_read_fault(armed);
                    self.read_fault.get_or_insert(step);
                }
                SharedDiskFault::Write => self.file_system.fail_next_chunk_write(),
                SharedDiskFault::Log => self.arm_log_fault(step),
                SharedDiskFault::LowSpace => {
                    // Stay below the 66 MiB reserve. A batch with an earlier space
                    // sample still needs room for its chunks beside the log and owner pages.
                    self.file_system.set_free_bytes(Some(48 * BLOCK_SIZE_U64));
                    self.allow_uncached(step, |_| true);
                    self.disruptions.push((step, None));
                }
                SharedDiskFault::RestoreSpace => self.file_system.set_free_bytes(None),
            },
            SharedOperation::MoveFiles { .. } | SharedOperation::RebootHost => {
                // A read on a thread of its own holds its process, and that process's files,
                // which the group on other files would find owned.
                self.join_spawned(step);
                if matches!(operation, SharedOperation::RebootHost) {
                    for process in self.slots.iter().filter_map(|s| s.process.as_ref()) {
                        if let Some(owner) = process.cache.cache_store().local_cache() {
                            owner.abandon_persistence();
                        }
                    }
                }
                for slot in &mut self.slots {
                    slot.process = None;
                }
                self.disruptions.push((step, None));
                if let SharedOperation::MoveFiles { files } = operation {
                    let next = Self::cache_files(files);
                    self.model.move_files(&self.files, &next);
                    self.files = next;
                } else {
                    for _ in 0..Self::SETTLE_ROUNDS {
                        if !self.file_system.has_open_files() {
                            break;
                        }
                        thread::yield_now();
                    }
                    assert!(
                        !self.file_system.has_open_files(),
                        "processes before RebootHost never closed their files"
                    );
                    // DiskLog rejects the old boot. A cold cache cannot serve retired bytes.
                    // Keep confirmed floors. The old processes took pending floors with them.
                    self.model.reboot();
                    self.file_system.rotate_boot_id();
                }
                for slot in 0..self.slots.len() {
                    self.build(slot, step);
                }
            }
            SharedOperation::HoldGets { process } => self.slots[self.slot(process)].store.hold(),
            SharedOperation::ReleaseGets => self.release_gets(),
            SharedOperation::Tick => self.transport.advance_clock(Ticker::TICK),
            SharedOperation::Settle => (0..Self::SETTLE_STEPS).for_each(|_| thread::yield_now()),
        }
    }

    fn drop_process(&mut self, process: usize, step: usize) {
        let slot = self.slot(process);
        if self.take_process(slot, step).is_some() {
            self.disruptions.push((step, None));
        }
    }

    fn take_process(&mut self, slot: usize, step: usize) -> Option<Process> {
        self.check_log_fault();
        let dropped = self.slots[slot].process.take()?;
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
        for _ in 0..polls {
            if let Poll::Ready(result) = future.as_mut().poll(&mut context) {
                return Some(result);
            }
        }
        None
    }

    /// A read given up abandons its claims, and leaves its writes in flight.
    fn note_given_up(&mut self, read: &ScenarioRead, step: usize) {
        self.disruptions.push((step, None));
        self.other_chunks += self.model.most_blocks(read.file());
    }

    /// A read the script waits on must not wait on a GET it holds.
    fn release_gets(&self) {
        for slot in &self.slots {
            slot.store.release();
        }
    }

    fn join_spawned(&mut self, step: usize) {
        self.release_gets();
        // Keep later actions visible to a shutdown that completes before them.
        self.spawned.reverse();
        while let Some(spawned) = self.spawned.pop() {
            let outcome = spawned.thread.join().expect("a spawned action panicked");
            self.complete(spawned.start, outcome, step);
        }
        self.check_log_fault();
    }

    // Resolve and check the answer against the same snapshot, even if Join runs much later.
    fn check_and_record_answer(
        &mut self,
        slot: usize,
        read: &ScenarioRead,
        built: usize,
        witnessed: usize,
        started: usize,
        answer: &Answer,
    ) {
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
        let step = self
            .model
            .witnessed_step(
                file,
                built,
                witnessed,
                started,
                read.range(),
                answer,
                observed,
            )
            .unwrap_or_else(|| {
                panic!(
                    "{read:?} by a process built at step {built} (witnessed={witnessed}), \
                     started at step {started}, answered {answer:?}. Model {:?}",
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
            proc.unsynced |= retired;
            proc.witnessed[file] = proc.witnessed[file].max(step);
        }
    }

    /// Once no read is in flight: every claim and call ended, every span of a live connection
    /// free, a session for each client, and each block fetched no more often than the script
    /// explains.
    fn check_quiet(&mut self, step: usize, after: &SharedOperation) {
        self.check_model();
        let mut unsettled = None;
        self.ticker.progressed();
        for _ in 0..Self::SETTLE_ROUNDS {
            unsettled = self.unsettled();
            if unsettled.is_none() {
                break;
            }
            thread::yield_now();
        }
        if let Some(unsettled) = unsettled {
            panic!("after step {step}, {after:?}, the processes never settle: {unsettled}");
        }
        self.refresh_outboxes(true);
        let owner = self.local_owner();
        for process in self
            .slots
            .iter_mut()
            .filter_map(|slot| slot.process.as_mut())
        {
            process.expected_owner = owner.filter(|_| process.connected());
        }
        // Both read EIO and write failure increment failed_chunks at consumption.
        // The writer can also consume a log fault as it drains.
        self.check_log_fault();
        let failures = self.file_system.failed_chunks();
        self.disruptions
            .extend((self.counted_chunk_failures..failures).map(|_| (step, None)));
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
            self.remote.bytes_of(path, e_tag, size, range)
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
            let store = process.cache.cache_store();
            #[cfg(test)]
            if let Some(limit) = self.settings.max_tracked_paths {
                assert_eq!(process.cache.known_files_capacity(), limit);
                assert!(process.cache.known_files_len() <= limit);
                if let Some(owner) = store.local_cache() {
                    assert_eq!(owner.tracked_paths_capacity(), limit);
                    assert!(owner.tracked_paths_len() <= limit);
                }
            }
            if let Some(cache) = store.local_cache()
                && let Err(error) = cache.check_at_rest()
            {
                return Some(format!("the owner, process {slot}: {error}"));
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
        match serving {
            Some(serving) if serving != clients => Some(format!(
                "the owner serves {serving} sessions, for {clients} clients"
            )),
            _ => None,
        }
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
        let cache = proc.cache.clone();
        let flush = self.begin_read(slot).unwrap();
        self.note_paths(slot, step, [file], false);
        let store = &self.slots[slot].store;
        let options = GetOptions::new()
            .with_head(true)
            .with_if_none_match(Some("absent"));
        // The inner HEAD completes in one poll. Drop the future at the first barrier wait.
        if let Some(result) = self.cancel(slot, cache.get_opts(&path, options), 1) {
            assert_eq!(result.unwrap().meta, expected);
        }
        let observations = store.observations();
        assert_eq!(block_on(cache.head(&path)).unwrap(), expected);
        assert_eq!(
            store.observations(),
            observations,
            "HEAD missed the warm entry"
        );
        self.finish_flush(&flush);
        let step = self.model.current_steps()[file];
        let proc = self.slots[slot].process.as_mut().unwrap();
        proc.witnessed[file] = step;
        proc.pending[file] = step;
        self.confirm(slot);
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

    // Synchronous mutations keep the same slot until they return. Only results
    // that run a retirement barrier can affect the owner or confirm the outbox.
    fn record_mutation_outcome(&mut self, slot: usize, step: usize, floors: &[(usize, usize)]) {
        self.note_shutdown_overlap(slot);
        self.note_paths(slot, step, floors.iter().map(|&(file, _)| file), false);
        let proc = self.slots[slot].process.as_mut().unwrap();
        for &(file, floor) in floors {
            proc.witnessed[file] = proc.witnessed[file].max(floor);
            if step > self.last_kill {
                proc.pending[file] = proc.pending[file].max(floor);
            }
        }
        self.note_owner_retirement();
        self.confirm(slot);
    }

    fn copy_or_rename(
        &mut self,
        step: usize,
        process: usize,
        from: usize,
        to: usize,
        if_not_exists: bool,
        rename: bool,
    ) {
        let slot = self.slot(process);
        let (from, to) = (from % Model::FILES, to % Model::FILES);
        let Some(proc) = self.process(slot) else {
            return;
        };
        let cache = &proc.cache;
        let (src_path, dst_path) = (Remote::path(from), Remote::path(to));
        let src_exists = self.model.current(from).is_some();
        let dst_exists = self.model.current(to).is_some();
        let current = self.model.current_steps();
        let result = self.drive(slot, async {
            match (rename, if_not_exists) {
                (false, false) => cache.copy(&src_path, &dst_path).await,
                (false, true) => cache.copy_if_not_exists(&src_path, &dst_path).await,
                (true, false) => cache.rename(&src_path, &dst_path).await,
                (true, true) => cache.rename_if_not_exists(&src_path, &dst_path).await,
            }
        });
        match result {
            Ok(()) => {
                assert!(src_exists && (!if_not_exists || !dst_exists));
                // A self-rename leaves only a deletion at this step.
                if !rename || from != to {
                    let copied = self.model.copy_from(from, to, step);
                    block_on(self.remote.record(to, copied));
                }
                if rename {
                    self.model.write(from, step, None);
                    self.record_mutation_outcome(slot, step, &[(to, step), (from, step)]);
                } else {
                    self.record_mutation_outcome(slot, step, &[(to, step)]);
                }
            }
            Err(object_store::Error::AlreadyExists { .. }) => {
                assert!(if_not_exists && src_exists && dst_exists);
            }
            Err(object_store::Error::NotFound { .. }) => {
                assert!(!src_exists);
                // Both operations retire the destination even when the source is absent.
                if let Some(content) = self.model.current(to) {
                    self.allow_uncached(step, |read| read.file == to);
                    self.disruptions.push((step, Some(content)));
                }
                self.record_mutation_outcome(
                    slot,
                    step,
                    &[(from, current[from]), (to, current[to])],
                );
            }
            Err(other) => panic!("unexpected copy/rename error: {other:?}"),
        }
    }

    fn delete_stream(&mut self, step: usize, process: usize, files: &[usize]) {
        let slot = self.slot(process);
        let Some(proc) = self.process(slot) else {
            return;
        };
        let targets: Vec<usize> = if files.is_empty() {
            vec![0]
        } else {
            files.iter().map(|f| f % Model::FILES).collect()
        };
        let cache = &proc.cache;
        let paths: Vec<_> = targets.iter().map(|&f| Ok(Remote::path(f))).collect();
        let input = futures_util::stream::iter(paths).boxed();
        let deleted: Vec<_> = self.drive(slot, cache.delete_stream(input).collect());
        assert_eq!(deleted.len(), targets.len());
        let mut floors = Vec::with_capacity(targets.len());
        for (&file, res) in targets.iter().zip(deleted) {
            assert_eq!(
                res.expect("InMemory delete_stream succeeds"),
                Remote::path(file)
            );
            let _ = self.model.write(file, step, None);
            floors.push((file, step));
        }
        self.record_mutation_outcome(slot, step, &floors);
    }

    fn put_multipart(&mut self, step: usize, process: usize, file: usize, size: u64, abort: bool) {
        let slot = self.slot(process);
        let file = file % Model::FILES;
        let size = size.min(Self::MOST_FILE_BYTES);
        let Some(proc) = self.process(slot) else {
            return;
        };
        let cache = proc.cache.clone();
        let path = Remote::path(file);
        if abort {
            let payload = Bytes::from(vec![0x5Au8; (size as usize).clamp(1, 8192)]);
            let mid = payload.len() / 2;
            self.drive(slot, async {
                let mut upload = cache.put_multipart(&path).await.unwrap();
                upload.put_part(payload.slice(..mid).into()).await.unwrap();
                upload.abort().await.unwrap();
            });
            return;
        }
        let version = self
            .model
            .write(file, step, Some(size))
            .expect("Some(size) produces Version");
        let bytes = version.bytes().clone();
        let mid = bytes.len() / 2;
        self.drive(slot, async {
            let mut upload = cache.put_multipart(&path).await.unwrap();
            upload.put_part(bytes.slice(..mid).into()).await.unwrap();
            upload.put_part(bytes.slice(mid..).into()).await.unwrap();
            upload.complete().await.unwrap();
        });
        block_on(self.remote.record(file, Some(version)));
        if self.settings.is_write_through() && cache.cache_store().local_cache().is_some() {
            self.written_paths[file] = true;
            self.other_chunks += size.div_ceil(BLOCK_SIZE_U64);
        }
        self.record_mutation_outcome(slot, step, &[(file, step)]);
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

    fn action(&mut self, step: usize, process: usize, action: SpawnAction, spawn: bool) {
        if !spawn
            && matches!(
                action,
                SpawnAction::ReadListed { .. } | SpawnAction::Shutdown
            )
        {
            self.release_gets();
        }
        let slot = self.slot(process);
        let Some(proc_snapshot) = self.process(slot) else {
            return;
        };
        let current = self.model.current_steps();
        let mut floor = 0;
        let mut listed = None;
        if let SpawnAction::ReadListed { file, stale, .. } = &action {
            let file = file % Model::FILES;
            floor = self.model.floor(file);
            listed = self.remote.listed(file, current[file], floor, *stale);
            // Without a listed version there is no call that can flush retirements.
            if listed.is_none() {
                return;
            }
        }
        let connected = proc_snapshot.connected();
        let closed_client = proc_snapshot.is_closed_client();
        let through = if spawn { usize::MAX } else { step };
        if let SpawnAction::Read(read) = &action {
            self.note_read(slot, read, step, through);
        } else if let (SpawnAction::ReadListed { file, range, .. }, Some((version, _))) =
            (&action, &listed)
        {
            let content = version.content();
            let range = super::listed_range(range, content.size());
            self.note_fetch(
                slot,
                file % Model::FILES,
                ReadRequest::Listed(content, range),
                step,
                through,
            );
        }
        let barrier = matches!(action, SpawnAction::Shutdown).then(|| self.barrier(slot));
        let flush = match action {
            SpawnAction::Read(_) | SpawnAction::ReadListed { .. } => self.begin_read(slot),
            SpawnAction::ForgetUnsynced { .. } => self.begin_flush_with(slot, connected),
            SpawnAction::KnownSize { .. } => self.begin_flush_with(slot, !closed_client),
            _ => self.begin_flush(slot),
        }
        .unwrap();
        let retirement = match &action {
            SpawnAction::ForgetUnsynced { file, all } => {
                let files = (0..Model::FILES).filter(|&index| *all || index == file % Model::FILES);
                self.note_paths(slot, step, files, true);
                Retirement::Forget
            }
            SpawnAction::Write { file, .. } => {
                self.note_paths(slot, step, [file % Model::FILES], false);
                Retirement::Mutation
            }
            // Only the returned objects identify which paths this LIST can retire.
            SpawnAction::List { .. } => Retirement::Mutation,
            _ => Retirement::None,
        };
        if !matches!(retirement, Retirement::None) {
            self.note_shutdown_overlap(slot);
        }
        let peer_can_flush = barrier.is_some() && self.spawned_can_flush((slot, flush.built));
        let owner = self.local_owner();
        let held = &mut self.slots[slot];
        let proc = held.process.as_mut().unwrap();
        let is_owner = proc.cache.cache_store().local_cache().is_some();
        if matches!(action, SpawnAction::Shutdown) {
            proc.shutdown_started = true;
            if is_owner && peer_can_flush {
                proc.retirement_after_shutdown = true;
            }
        }
        let cache = proc.cache.clone();
        let mut version = None;
        let mut applied = None;
        let mut size_pending = [0; Model::FILES];
        let mut witnessed = 0;
        match &action {
            SpawnAction::Write { file, size } => {
                let file = file % Model::FILES;
                version = self
                    .model
                    .write(file, step, size.map(|n| n.min(Self::MOST_FILE_BYTES)));
                if spawn {
                    applied = Some((file, held.store.next_mutation()));
                }
            }
            SpawnAction::Read(read) => witnessed = proc.witnessed[read.file()],
            SpawnAction::KnownSize { file } => {
                floor = self.model.floor(file % Model::FILES);
                if !is_owner && connected {
                    size_pending = proc.pending;
                }
            }
            _ => {}
        }
        let start = ActionStart {
            concurrent: spawn || !self.spawned.is_empty(),
            flush,
            started: step,
            witnessed,
            current,
            floor,
            size_pending,
            connected,
            owner,
            retirement,
            barrier,
        };
        let written = version.clone();
        let future = async move { action.execute(&cache, listed, version, floor).await };
        if spawn {
            self.slots[slot].process.as_mut().unwrap().unsynced = true;
            #[cfg(test)]
            let before = self.before_spawn.take();
            let thread = thread::spawn(move || {
                #[cfg(test)]
                if let Some(wait) = before {
                    wait();
                }
                block_on(future)
            });
            self.spawned.push(Spawned { start, thread });
            if let Some((file, applied)) = applied {
                applied.recv().unwrap();
                self.record_write(slot, file, written, is_owner);
            }
        } else {
            let outcome = self.drive(slot, future);
            if let Outcome::Write(file) = outcome {
                self.record_write(slot, file, written, is_owner);
            }
            self.complete(start, outcome, step);
        }
    }

    fn record_write(
        &mut self,
        slot: usize,
        file: usize,
        version: Option<super::model::Version>,
        is_owner: bool,
    ) {
        // A peer read can promote this handle before put_opts stages the payload.
        let cache = &self.process(slot).unwrap().cache;
        if self.settings.is_write_through()
            && (is_owner || cache.cache_store().local_cache().is_some())
            && let Some(version) = &version
        {
            self.written_paths[file] = true;
            self.other_chunks += version.content().size().div_ceil(BLOCK_SIZE_U64);
        }
        block_on(self.remote.record(file, version));
    }

    fn complete(&mut self, start: ActionStart, outcome: Outcome, step: usize) {
        self.finish_flush(&start.flush);
        if matches!(outcome, Outcome::Listed(Some(_)) | Outcome::Write(_))
            || matches!(outcome, Outcome::Forget { connected, .. } if connected || start.connected)
            || matches!(&outcome, Outcome::List(objects) if !objects.is_empty())
        {
            // A live sender can reconnect, disconnect, or drop before Join observes its result.
            self.note_owner_retirement();
        }
        let ActionStart {
            concurrent,
            flush: Flush { slot, built, .. },
            started,
            witnessed,
            current,
            floor,
            size_pending,
            connected,
            owner,
            barrier,
            ..
        } = start;
        if let Outcome::Read(read, answer) = outcome {
            self.check_and_record_answer(slot, &read, built, witnessed, started, &answer);
            return;
        }
        if let Outcome::Size(file, Some(size)) = outcome {
            // The owner processes earlier forgets before the size request. A later
            // mutation can precede Join but cannot constrain this answer.
            if started > self.last_kill {
                self.model.retire(size_pending);
            }
            self.model.check_size(file, floor, size_pending[file], size);
        }
        if let Outcome::Shutdown(result, client) = outcome {
            if client.is_some() {
                self.allow_direct(started, Some(slot));
            } else if self.settings.on_disk {
                self.allow_uncached(started, |_| true);
            }
            self.finish_shutdown(slot, barrier.unwrap(), result, client);
            self.disruptions.push((started, None));
            return;
        }
        // A dropped sender can still retire the owner's blocks before Join.
        if let Outcome::Forget { file, all, .. } = outcome {
            self.allow_uncached(started, |read| all || file == read.file);
            self.disruptions.push((started, None));
        }
        // LIST can see new paths after spawn, even after the script drops its client.
        let mut listed = Vec::new();
        if let Outcome::List(objects) = &outcome {
            for meta in objects {
                let (file, version) = self.remote.listed_step(meta, &current);
                assert!(version >= current[file]);
                listed.push((file, version));
            }
            if owner != Some((slot, built)) {
                self.note_client_paths(
                    (slot, built),
                    started,
                    step,
                    listed.iter().map(|&(file, _)| file),
                    false,
                );
            }
        }
        if self.process(slot).is_none_or(|proc| proc.built != built) {
            return;
        }
        let same_owner = owner.is_some() && owner == self.local_owner();
        let proc = self.slots[slot].process.as_mut().unwrap();
        let mut retired = [0; Model::FILES];
        match outcome {
            Outcome::Read(..) => unreachable!(),
            Outcome::Listed(rejected) => {
                if let Some((file, step)) = rejected {
                    assert!(
                        step < self.model.current_steps()[file],
                        "rejected the current listed version of file {file}"
                    );
                }
                proc.unsynced = true;
                return;
            }
            Outcome::Size(_, size) => {
                if !concurrent && proc.shutdown && proc.cache.cache_store().local_cache().is_none()
                {
                    assert_eq!(size, None);
                }
            }
            Outcome::Forget { file, all, .. } => {
                proc.unsynced = true;
                for (index, step) in current.into_iter().enumerate() {
                    if all || file == index {
                        proc.pending[index] = proc.pending[index].max(step);
                    }
                }
                return;
            }
            Outcome::List(objects) => {
                let can_evict = self
                    .settings
                    .max_tracked_paths
                    .is_some_and(|n| n < Model::FILES);
                for (meta, (file, step)) in objects.into_iter().zip(listed) {
                    proc.witnessed[file] = proc.witnessed[file].max(step);
                    // FIFO eviction can fence out a later LIST result, or evict an earlier
                    // entry before LIST returns. Post-LIST inspection skips both: the caller
                    // sees every listed version, while only entries still verified at the end
                    // are required to have retired on the owner.
                    if !can_evict || proc.verified_list_entry(meta) {
                        retired[file] = step;
                    }
                }
            }
            Outcome::Write(file) => {
                if !concurrent && same_owner {
                    assert_eq!(
                        proc.unconfirmed(),
                        0,
                        "write from slot {slot} missed the owner"
                    );
                }
                proc.witnessed[file] = proc.witnessed[file].max(started);
                retired[file] = started;
            }
            Outcome::Shutdown(..) => unreachable!(),
        }
        // Retain queued retirements in `proc.pending` whenever a post-shutdown or disconnected
        // client's `deliver_once` had no live owner to reach, retiring once a barrier confirms.
        if started > self.last_kill {
            let proc = self.slots[slot].process.as_mut().unwrap();
            for (pending, floor) in proc.pending.iter_mut().zip(retired) {
                *pending = (*pending).max(floor);
            }
            let owner_now = self.local_owner();
            let proc = self.slots[slot].process.as_mut().unwrap();
            let delivered = proc.connected()
                || (proc.shutdown
                    && (connected
                        || (same_owner && proc.unconfirmed() == 0)
                        || (owner_now.is_some() && !concurrent && proc.unconfirmed() == 0)));
            if delivered {
                self.model.retire(retired);
                if !concurrent {
                    self.model.retire(std::mem::take(&mut proc.pending));
                    proc.unsynced = false;
                }
            } else {
                proc.unsynced = true;
            }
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

#[cfg(test)]
#[path = "retirement_tests.rs"]
mod retirement_tests;
