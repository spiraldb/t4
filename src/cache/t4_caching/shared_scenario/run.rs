use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::future::join_all;
use object_store::{ObjectMeta, ObjectStore};
use shuttle::future::block_on;

use super::model::{Answer, Content, Model};
use super::remote::{ProcessStore, Remote};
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
    held: bool,
    last_kill: usize,
    counted_chunk_failures: usize,
    /// Steps that may make a block fetched again: an owner gone takes its tiers, a client gone
    /// or a read given up abandons its claims.
    disruptions: Vec<usize>,
    /// Chunks the reads given up may hold: a read's writes go on after it, each holding its
    /// chunk till done, and a tier with no other room caches nothing meanwhile.
    given_up_chunks: u64,
    ticker: Ticker,
}

/// A process's place in the script: its store, and its cache while it lives.
struct Slot {
    store: Arc<ProcessStore>,
    process: Option<Process>,
}

struct Process {
    cache: T4Caching,
    built: usize,
    witnessed: [usize; Model::FILES],
    pending: [usize; Model::FILES],
    unsynced: bool,
    shutdown: bool,
    expected_owner: Option<(usize, usize)>,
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
        if !cache.can_read_cache(&meta) {
            return false;
        }
        meta.e_tag = None;
        !cache.can_read_cache(&meta)
    }

    fn connected(&self) -> bool {
        let store = self.cache.cache_store();
        store.local_cache().is_some() || store.owner_connection().is_some_and(|o| !o.owner_gone())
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

struct ActionStart {
    slot: usize,
    current: [usize; Model::FILES],
    floor: usize,
    connected: bool,
    concurrent: bool,
    built: usize,
    witnessed: usize,
    started: usize,
}

impl<'s> ScenarioRun<'s> {
    /// A file is eight blocks at most: whole reads of two make a disk batch, which a memory tier
    /// of 16 chunks or more writes only once full.
    const MOST_FILE_BYTES: u64 = 8 * BLOCK_SIZE_U64;

    /// Rounds that settle the processes' threads; a wait past them hangs.
    const SETTLE_ROUNDS: usize = 10_000;
    /// PCT runs the others while the script's thread yields, as it lowers the yielder's
    /// priority below theirs.
    const SETTLE_STEPS: usize = 32;

    /// Cache file n is `cache<n>`, n blocks larger than file 0: room a tier on a smaller file
    /// leaves unused.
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
            held: false,
            last_kill: 0,
            counted_chunk_failures: 0,
            disruptions: Vec::new(),
            given_up_chunks: 0,
        };
        for slot in 0..run.slots.len() {
            run.build(slot, 0);
        }
        run
    }

    pub(super) fn apply(&mut self, step: usize, operation: &SharedOperation) {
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
        // A local owner still serves requests after shutdown. A retirement of
        // persisted data invalidates its sealed log, even for a client request.
        if matches!(
            operation,
            SharedOperation::Read { .. }
                | SharedOperation::ReadAtOnce { .. }
                | SharedOperation::Spawn { .. }
                | SharedOperation::List { .. }
                | SharedOperation::ConditionalRead { .. }
                | SharedOperation::ReadListed { .. }
                | SharedOperation::Forget { .. }
                | SharedOperation::ForgetUnsynced { .. }
                | SharedOperation::GiveUp { .. }
                | SharedOperation::DropMidRead { .. }
                | SharedOperation::Write { .. }
                | SharedOperation::KnownSize { .. }
        ) {
            for proc in self.slots.iter_mut().filter_map(|s| s.process.as_mut()) {
                proc.retirement_after_shutdown |= proc.shutdown_started;
            }
        }
        // A constrained drive or a closed log can reject each new admission.
        if (self.file_system.space_constrained() || self.file_system.append_failed())
            && matches!(
                operation,
                SharedOperation::Read { .. }
                    | SharedOperation::ReadAtOnce { .. }
                    | SharedOperation::ReadListed { .. }
                    | SharedOperation::Spawn { .. }
            )
        {
            self.disruptions.push(step);
        }
        self.carry_out(step, operation);
        if !self.held && self.spawned.is_empty() {
            self.check_quiet(step, operation);
        }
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
    pub(super) fn append_failed(&self) -> bool {
        self.file_system.append_failed()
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
        self.remote.fetched().1.values().sum()
    }

    pub(super) fn finish(mut self, step: usize) {
        self.release_handshakes();
        self.join_spawned();
        for slot in 0..self.slots.len() {
            self.sync(slot);
        }
        self.check_quiet(step, &SharedOperation::Join);
        // Shuttle fails the schedule if a thread is left blocked once these drop.
        for slot in &mut self.slots {
            slot.process = None;
        }
    }

    fn build(&mut self, slot: usize, step: usize) {
        let cache = match self.try_build(slot) {
            Err(crate::Error::Io(ref e)) if e.kind() == std::io::ErrorKind::AddrInUse => {
                self.try_build(slot)
            }
            other => other,
        }
        .unwrap_or_else(|error| panic!("process {slot} built at step {step}: {error}"));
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
            let blocks = settings.disk_blocks + file as u64;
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

    fn carry_out(&mut self, step: usize, operation: &SharedOperation) {
        match *operation {
            SharedOperation::Read { process, ref read } => {
                self.release_gets();
                let slot = self.slot(process);
                let Some(proc) = self.slots[slot].process.as_ref() else {
                    return;
                };
                let (built, witnessed) = (proc.built, proc.witnessed[read.file()]);
                let observations = self.slots[slot].store.observations();
                let answer = self.drive(slot, read.answer(&proc.cache));
                self.check_answer(read, built, witnessed, step, &answer);
                self.record_witnessed(slot, built, read, step, &answer);
                // A GET or HEAD can publish another retirement after StartRead.
                if !self.spawned.is_empty()
                    || !matches!(answer, Answer::Bytes {ref bytes, ..} if !bytes.is_empty())
                {
                    self.slots[slot].process.as_mut().unwrap().unsynced = true;
                } else if self.slots[slot].store.observations() != observations {
                    self.sync(slot);
                } else {
                    self.confirm(slot);
                }
            }
            SharedOperation::ReadAtOnce { process, ref reads } => {
                self.release_gets();
                let slot = self.slot(process);
                let Some(proc) = self.slots[slot].process.as_ref() else {
                    return;
                };
                let (built, before_witnessed) = (proc.built, proc.witnessed);
                let answers = self.drive(
                    slot,
                    join_all(reads.iter().map(|read| read.answer(&proc.cache))),
                );
                for (read, answer) in reads.iter().zip(&answers) {
                    self.check_answer(read, built, before_witnessed[read.file()], step, answer);
                }
                for (read, answer) in reads.iter().zip(&answers) {
                    self.record_witnessed(slot, built, read, step, answer);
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
                if let Some(proc) = &mut self.slots[slot].process {
                    block_on(
                        self.remote
                            .conditional(&proc.cache, file % Model::FILES, kind, head),
                    );
                    proc.unsynced = true;
                    self.disruptions.push(step);
                }
            }
            SharedOperation::CancelShutdown { process, polls } => {
                let slot = self.slot(process);
                if let Some(proc) = &mut self.slots[slot].process {
                    let was_local = proc.cache.cache_store().local_cache().is_some();
                    let was_connected = proc.connected();
                    let mut shutdown = pin!(proc.cache.shutdown());
                    let mut cx = Context::from_waker(Waker::noop());
                    for _ in 0..polls {
                        if let Poll::Ready(result) = shutdown.as_mut().poll(&mut cx) {
                            proc.check_shutdown(result, &self.file_system);
                            proc.shutdown = true;
                            break;
                        }
                        thread::yield_now();
                    }
                    let local_shutdown_polled = polls > 0
                        && (was_local || proc.cache.cache_store().local_cache().is_some());
                    proc.shutdown_started |= local_shutdown_polled;
                    proc.retirement_after_shutdown |=
                        local_shutdown_polled && !self.spawned.is_empty();
                    proc.shutdown |= was_connected
                        && !proc.connected()
                        && proc.cache.cache_store().owner_connection().is_none();
                    self.disruptions.push(step);
                }
            }
            SharedOperation::FailNextListen => self.transport.fail_next_listen(),
            SharedOperation::HoldHandshakes => {
                self.transport.hold_handshakes();
                self.held = true;
            }
            SharedOperation::Join => self.join_spawned(),
            SharedOperation::GiveUp {
                process,
                ref read,
                polls,
            } => {
                let slot = self.slot(process);
                let Some((cache, built, witnessed)) = self.slots[slot]
                    .process
                    .as_ref()
                    .map(|p| (p.cache.clone(), p.built, p.witnessed[read.file()]))
                else {
                    return;
                };
                if let Some(answer) = self.cancel(slot, read.answer(&cache), polls) {
                    self.check_answer(read, built, witnessed, step, &answer);
                    self.record_witnessed(slot, built, read, step, &answer);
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
            SharedOperation::Write {
                process,
                file,
                size,
            } => self.action(step, process, SpawnAction::Write { file, size }, false),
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
                let Some(process) = self.slots[slot].process.take() else {
                    return;
                };
                let built = process.built;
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
                if let Some(answer) = result {
                    self.check_answer(read, built, witnessed, step, &answer);
                }
                self.note_given_up(read, step);
            }
            SharedOperation::Restart { process } => {
                self.drop_process(process, step);
                self.build(self.slot(process), step);
            }
            SharedOperation::DiskFault(fault) => match fault {
                SharedDiskFault::Read => {
                    self.file_system.set_read_fault(true);
                }
                SharedDiskFault::Write => self.file_system.fail_next_chunk_write(),
                SharedDiskFault::Log => {
                    self.file_system.fail_next_log_append();
                    self.disruptions.push(step);
                }
                SharedDiskFault::LowSpace => {
                    // Stay below the 66 MiB reserve. A batch with an earlier space
                    // sample still needs room for its chunks beside the log and owner pages.
                    self.file_system.set_free_bytes(Some(48 * BLOCK_SIZE_U64));
                    self.disruptions.push(step);
                }
                SharedDiskFault::RestoreSpace => self.file_system.set_free_bytes(None),
            },
            SharedOperation::MoveFiles { .. } | SharedOperation::RebootHost => {
                // A read on a thread of its own holds its process, and that process's files,
                // which the group on other files would find owned.
                self.release_handshakes();
                self.join_spawned();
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
                self.disruptions.push(step);
                self.given_up_chunks = 0;
                if let SharedOperation::MoveFiles { files } = operation {
                    self.model.abandon();
                    self.files = Self::cache_files(files);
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
        if self.slots[slot].process.take().is_some() {
            self.disruptions.push(step);
        }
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
        self.disruptions.push(step);
        self.given_up_chunks += self.model.most_blocks(read.file());
    }

    /// A read the script waits on must not wait on a GET it holds.
    fn release_gets(&self) {
        for slot in &self.slots {
            slot.store.release();
        }
    }

    fn join_spawned(&mut self) {
        self.release_gets();
        for spawned in std::mem::take(&mut self.spawned) {
            let outcome = spawned.thread.join().expect("a spawned action panicked");
            self.complete(spawned.start, outcome);
        }
    }

    fn observed_content(&self, read: &ScenarioRead, answer: &Answer) -> Option<Content> {
        let e_tag = answer.e_tag()?;
        self.remote.content_of_etag(read.file(), e_tag)
    }

    fn observed_step(&self, read: &ScenarioRead, started: usize, answer: &Answer) -> Option<usize> {
        let observed = self.observed_content(read, answer);
        self.model
            .witnessed_step(read.file(), started, answer, observed)
    }

    fn record_witnessed(
        &mut self,
        slot: usize,
        built: usize,
        read: &ScenarioRead,
        started: usize,
        answer: &Answer,
    ) {
        let file = read.file();
        // Each read uses its start floor. A late answer cannot lower the floor for new reads.
        if let Some(step) = self.observed_step(read, started, answer)
            && let Some(proc) = self.slots[slot].process.as_mut()
            && proc.built == built
        {
            proc.witnessed[file] = proc.witnessed[file].max(step);
        }
    }

    fn check_answer(
        &self,
        read: &ScenarioRead,
        built: usize,
        witnessed: usize,
        started: usize,
        answer: &Answer,
    ) {
        let observed = answer.e_tag().map(|e_tag| {
            self.remote
                .content_of_etag(read.file(), e_tag)
                .unwrap_or_else(|| {
                    panic!(
                        "{read:?} returned unknown ETag {e_tag} for file {}",
                        read.file()
                    )
                })
        });
        assert!(
            self.model.allows(
                read.file(),
                built,
                witnessed,
                started,
                read.range(),
                answer,
                observed,
            ),
            "{read:?} by a process built at step {built} (witnessed={witnessed}), \
             started at step {started}, answered {answer:?}; the model: {:?}",
            self.model
        );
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
        let owner = self.local_owner();
        for process in self
            .slots
            .iter_mut()
            .filter_map(|slot| slot.process.as_mut())
        {
            process.expected_owner = owner.filter(|_| process.connected());
        }
        // The writer can consume a fault as it drains. Count it after all I/O settles.
        let failures = self.file_system.failed_chunks();
        self.disruptions
            .extend((self.counted_chunk_failures..failures).map(|_| step));
        self.counted_chunk_failures = failures;
        self.check_fetches(step, after);
        let armed = self.file_system.set_read_fault(false);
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

    fn unsettled(&self) -> Option<String> {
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
            let region_free = owner.region_all_free();
            if !region_free {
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

    /// A block of a file written once is fetched once, and once more for each step since that
    /// could drop it or abandon its fetch; unless more blocks were fetched than the tier holds
    /// beside the chunks reads given up may still write, when eviction or want of room explains
    /// any count.
    fn check_fetches(&self, step: usize, after: &SharedOperation) {
        let (paths, fetched) = self.remote.fetched();
        let evicted = fetched.len() as u64 + self.given_up_chunks > self.settings.tier_blocks();
        // A path eviction also permits a fresh fetch under a new version ID.
        let paths_full = self
            .settings
            .max_tracked_paths
            .is_some_and(|limit| paths > limit);
        if evicted
            || paths_full
            || self.settings.uses_custom_reads()
            || self.settings.in_flight_wait_timeout().is_some()
        {
            return;
        }
        for (&(content, block), &count) in &fetched {
            let Some(written) = self.model.written_once(content) else {
                continue;
            };
            let disruptions = self.disruptions.iter().filter(|&&at| at > written).count();
            assert!(
                count as usize <= 1 + disruptions,
                "after step {step}, {after:?}: block {block} of {content:?} fetched {count} \
                 times, {disruptions} disruptions since it was written at step {written}; \
                 every block fetched: {}",
                FetchedBlocks(&fetched)
            );
        }
    }
}

struct FetchedBlocks<'f>(&'f BTreeMap<(Content, u64), u32>);

impl fmt::Display for FetchedBlocks<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.0.iter()).finish()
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

    fn confirm(&mut self, slot: usize) {
        if let Some(proc) = &mut self.slots[slot].process
            && !proc.shutdown
        {
            if !self.spawned.is_empty() || !proc.connected() {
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
        if let Some(proc) = &mut self.slots[slot].process
            && !proc.shutdown
        {
            block_on(proc.cache.cache_store().sync_forgets());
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
        let held = &mut self.slots[slot];
        let Some(proc) = held.process.as_mut() else {
            return;
        };
        if matches!(action, SpawnAction::Shutdown) {
            proc.shutdown_started = true;
            proc.retirement_after_shutdown |= !self.spawned.is_empty();
        }
        let cache = proc.cache.clone();
        let current = self.model.current_steps();
        let mut version = None;
        let mut listed = None;
        let mut applied = None;
        let mut floor = 0;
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
            SpawnAction::ReadListed { file, stale, .. } => {
                let file = file % Model::FILES;
                floor = self.model.floor(file);
                listed = self.remote.listed(file, current[file], floor, *stale);
            }
            SpawnAction::KnownSize { file } => floor = self.model.floor(file % Model::FILES),
            _ => {}
        }
        let start = ActionStart {
            concurrent: spawn || !self.spawned.is_empty(),
            slot,
            built: proc.built,
            started: step,
            witnessed,
            current,
            floor,
            connected: proc.connected(),
        };
        let written = version.clone();
        let future = async move { action.execute(&cache, listed, version, floor).await };
        if spawn {
            self.slots[slot].process.as_mut().unwrap().unsynced = true;
            let thread = thread::spawn(move || block_on(future));
            self.spawned.push(Spawned { start, thread });
            if let Some((file, applied)) = applied {
                applied.recv().unwrap();
                block_on(self.remote.record(file, written));
            }
        } else {
            let outcome = self.drive(slot, future);
            if let Outcome::Write(file) = outcome {
                block_on(self.remote.record(file, written));
            }
            self.complete(start, outcome);
        }
    }

    fn complete(&mut self, start: ActionStart, outcome: Outcome) {
        let ActionStart {
            concurrent,
            slot,
            built,
            started,
            witnessed,
            current,
            floor,
            connected,
        } = start;
        if let Outcome::Read(read, answer) = outcome {
            self.check_answer(&read, built, witnessed, started, &answer);
            self.record_witnessed(slot, built, &read, started, &answer);
            return;
        }
        if let Outcome::Size(file, Some(size)) = outcome {
            self.model.check_size(file, floor, size);
        }
        let Some(proc) = self.slots[slot]
            .process
            .as_mut()
            .filter(|p| p.built == built)
        else {
            return;
        };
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
            Outcome::Forget(file, all) => {
                self.disruptions.push(started);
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
                for meta in objects {
                    let (file, step) = self.remote.listed_step(&meta);
                    assert!(step >= current[file]);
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
                proc.witnessed[file] = proc.witnessed[file].max(started);
                retired[file] = started;
            }
            Outcome::Shutdown(result) => {
                proc.check_shutdown(result, &self.file_system);
                proc.shutdown = true;
                self.disruptions.push(started);
            }
        }
        if started > self.last_kill && (proc.connected() || (proc.shutdown && connected)) {
            self.model.retire(retired);
            if !concurrent {
                self.model.retire(std::mem::take(&mut proc.pending));
                proc.unsynced = false;
            }
        }
    }
}

#[cfg(test)]
#[test]
fn completed_read_advances_the_floor_before_join() {
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(1);
        let mut run = ScenarioRun::start(&settings);
        let read = ScenarioRead::new(0, None);
        let write = |size| SharedOperation::WriteBehind {
            file: 0,
            size: Some(size),
        };
        run.carry_out(1, &write(64));
        let source = run.remote.process_store();
        let old = block_on(read.answer(&source));
        run.slots[0].store.hold();
        run.carry_out(
            2,
            &SharedOperation::Spawn {
                process: 0,
                action: SpawnAction::Read(read.clone()),
            },
        );
        run.carry_out(3, &write(128));
        let new = block_on(read.answer(&source));
        run.check_answer(&read, 0, 0, 4, &new);
        run.record_witnessed(0, 0, &read, 4, &new);

        let floor = run.process(0).unwrap().witnessed[0];
        let regression = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run.check_answer(&read, 0, floor, 5, &old);
        }));
        assert!(regression.is_err());
        let earlier = &run.spawned[0].start;
        let (earlier_built, earlier_started) = (earlier.built, earlier.started);
        run.check_answer(
            &read,
            earlier_built,
            earlier.witnessed,
            earlier_started,
            &old,
        );
        run.record_witnessed(0, earlier_built, &read, earlier_started, &old);
        assert_eq!(run.process(0).unwrap().witnessed[0], 3);
        run.join_spawned();
        assert_eq!(run.process(0).unwrap().witnessed[0], 3);
    });
}
