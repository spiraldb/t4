use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::join_all;
use object_store::{GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt};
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
    slices: Vec<HeldSlice>,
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

struct ShutdownBarrier {
    built: usize,
    target_generation: Option<u64>,
    owner: Option<(usize, usize)>,
    pending: [usize; Model::FILES],
    overlapped: bool,
}

struct ActionStart {
    slot: usize,
    current: [usize; Model::FILES],
    floor: usize,
    size_pending: [usize; Model::FILES],
    connected: bool,
    owner: Option<(usize, usize)>,
    had_unconfirmed: bool,
    barrier: Option<ShutdownBarrier>,
    before_observations: Option<usize>,
    may_retire: bool,
    concurrent: bool,
    built: usize,
    witnessed: usize,
    started: usize,
}

impl ActionStart {
    fn observed_store(&self, slots: &[Slot]) -> bool {
        self.before_observations
            .is_some_and(|before| slots[self.slot].store.observations() != before)
    }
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
            held: false,
            slices: Vec::new(),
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
        // Shutdown preserves disk hits but closes allocation. CLOCK can still admit to memory.
        let owner_disk_closed = self.settings.on_disk
            && (self.local_owner().is_some_and(|(slot, _)| {
                self.process(slot)
                    .is_some_and(|owner| owner.shutdown_started)
            }) || self.spawned.iter().any(|task| task.start.barrier.is_some()));
        if (self.file_system.space_constrained()
            || self.file_system.append_failed()
            || owner_disk_closed)
            && matches!(
                operation,
                SharedOperation::Read { .. }
                    | SharedOperation::Hold { .. }
                    | SharedOperation::ReadAtOnce { .. }
                    | SharedOperation::ReadListed { .. }
                    | SharedOperation::Spawn { .. }
            )
        {
            self.disruptions.push(step);
        }
        // Another operation on the same handle can queue work after a spawned barrier.
        if let SharedOperation::Read { process, .. }
        | SharedOperation::Hold { process, .. }
        | SharedOperation::ReadAtOnce { process, .. }
        | SharedOperation::ReadListed { process, .. }
        | SharedOperation::GiveUp { process, .. }
        | SharedOperation::ConditionalRead { process, .. }
        | SharedOperation::List { process, .. }
        | SharedOperation::Write { process, .. }
        | SharedOperation::Forget { process, .. }
        | SharedOperation::ForgetUnsynced { process, .. }
        | SharedOperation::Spawn { process, .. } = *operation
        {
            let slot = self.slot(process);
            let built = self.process(slot).map(|proc| proc.built);
            for task in &mut self.spawned {
                if task.start.slot == slot
                    && Some(task.start.built) == built
                    && let Some(barrier) = &mut task.start.barrier
                {
                    barrier.overlapped = true;
                }
            }
        }
        self.carry_out(step, operation);
        for slice in &self.slices {
            assert_eq!(slice.bytes, slice.expected, "after {operation:?}");
        }
        if !self.held && self.spawned.is_empty() {
            self.check_quiet(step, operation);
        }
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

    #[cfg(test)]
    pub(super) fn fetch_counts(&self) -> Vec<u32> {
        self.remote.fetched().1.into_values().collect()
    }

    #[cfg(test)]
    pub(super) fn flush_across(&mut self, slot: usize, takeover: impl FnOnce(&mut Self)) {
        assert_eq!(self.local_owner(), None);
        let sender = self.begin_flush(slot);
        takeover(self);
        let before = self.slots[slot].store.observations();
        block_on(
            self.process(slot)
                .unwrap()
                .cache
                .cache_store()
                .sync_forgets(),
        );
        self.note_peer_flush(sender);
        assert_eq!(self.slots[slot].store.observations(), before);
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
                self.cancel_metadata(self.slot(process), file % Model::FILES);
            }
            SharedOperation::Read { process, ref read }
            | SharedOperation::Hold { process, ref read } => {
                self.release_gets();
                let slot = self.slot(process);
                let sender = self.begin_flush(slot);
                let Some(proc) = self.slots[slot].process.as_ref() else {
                    return;
                };
                let (built, witnessed) = (proc.built, proc.witnessed[read.file()]);
                let retain = matches!(operation, SharedOperation::Hold { .. })
                    && proc.cache.cache_store().owner_connection().is_some();
                let before_observations = self.slots[slot].store.observations();
                let answer = self.drive(slot, read.answer(&proc.cache));
                self.note_peer_flush(sender);
                self.check_answer(read, built, witnessed, step, &answer);
                self.record_witnessed(slot, built, read, step, &answer);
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
                        .map(|_| (slot, built));
                    let bytes = bytes.slice(bytes.len() / 3..);
                    self.slices.push(HeldSlice {
                        region,
                        expected: Bytes::copy_from_slice(&bytes),
                        bytes,
                    });
                }
                let observed = self.slots[slot].store.observations() != before_observations;
                if observed {
                    self.note_owner_retirement();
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
                let sender = self.begin_flush(slot);
                let Some(proc) = self.slots[slot].process.as_ref() else {
                    return;
                };
                let (built, before_witnessed) = (proc.built, proc.witnessed);
                let before_observations = self.slots[slot].store.observations();
                let answers = self.drive(
                    slot,
                    join_all(reads.iter().map(|read| read.answer(&proc.cache))),
                );
                self.note_peer_flush(sender);
                for (read, answer) in reads.iter().zip(&answers) {
                    self.check_answer(read, built, before_witnessed[read.file()], step, answer);
                }
                for (read, answer) in reads.iter().zip(&answers) {
                    self.record_witnessed(slot, built, read, step, answer);
                }
                if self.slots[slot].store.observations() != before_observations {
                    self.note_owner_retirement();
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
                    self.note_owner_retirement();
                    self.disruptions.push(step);
                }
            }
            SharedOperation::CancelShutdown { process, polls } => {
                let slot = self.slot(process);
                if polls == 0 || self.process(slot).is_none() {
                    return;
                }
                let barrier = self.barrier(slot);
                let sender = self.begin_flush(slot);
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
                self.note_peer_flush(sender);
                if is_owner && !self.spawned.is_empty() && self.any_unconfirmed() {
                    self.note_owner_retirement();
                }
                if let Some(result) = ready {
                    self.finish_shutdown(slot, barrier, result, None);
                } else {
                    let proc = self.slots[slot].process.as_mut().unwrap();
                    proc.shutdown |= cache.cache_store().shared_role().unwrap().client_closed();
                }
                self.disruptions.push(step);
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
                let sender = self.begin_flush(slot);
                let Some((cache, built, witnessed)) = self.slots[slot]
                    .process
                    .as_ref()
                    .map(|p| (p.cache.clone(), p.built, p.witnessed[read.file()]))
                else {
                    return;
                };
                let before_observations = self.slots[slot].store.observations();
                let result = self.cancel(slot, read.answer(&cache), polls);
                self.note_peer_flush(sender);
                if let Some(answer) = result {
                    self.check_answer(read, built, witnessed, step, &answer);
                    self.record_witnessed(slot, built, read, step, &answer);
                }
                if self.slots[slot].store.observations() != before_observations {
                    self.note_owner_retirement();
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
                let sender = self.begin_flush(slot);
                let Some(process) = self.slots[slot].process.take() else {
                    return;
                };
                let built = process.built;
                let before_observations = self.slots[slot].store.observations();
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
                self.note_peer_flush(sender);
                if self.slots[slot].store.observations() != before_observations {
                    // The client slot is empty, but its request can still reach the owner.
                    self.note_owner_retirement();
                }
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
        // Keep later actions visible to a shutdown that completes before them.
        self.spawned.reverse();
        while let Some(spawned) = self.spawned.pop() {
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

    fn note_owner_retirement(&mut self) {
        if let Some((owner, _)) = self.local_owner() {
            let proc = self.slots[owner].process.as_mut().unwrap();
            proc.retirement_after_shutdown |= proc.shutdown_started;
        }
    }

    fn any_unconfirmed(&self) -> bool {
        self.slots
            .iter()
            .filter_map(|s| s.process.as_ref())
            .any(|p| p.unconfirmed() != 0)
    }

    fn begin_flush(&mut self, slot: usize) -> Option<(usize, usize)> {
        let proc = self.process(slot)?;
        let sender = (proc.unconfirmed() != 0).then_some((slot, proc.built));
        self.note_peer_flush(sender);
        sender
    }

    // A peer can take ownership and seal its log during the call. A local
    // takeover always applies its own outbox before it seals the log.
    fn note_peer_flush(&mut self, sender: Option<(usize, usize)>) {
        if sender.is_some() && sender != self.local_owner() {
            self.note_owner_retirement();
        }
    }

    // An explicit barrier requires a delivery attempt. A successor can start
    // before the last failed attempt's retry deadline.
    fn prepare_barrier(&self, proc: &Process) -> Option<u64> {
        let store = proc.cache.cache_store();
        let role = store.shared_role().unwrap();
        let target = role.unconfirmed_generation()?;
        let delay = role.closed_retry_delay(target);
        if !delay.is_zero() {
            self.transport.advance_clock(delay);
        }
        Some(target)
    }

    fn barrier(&self, slot: usize) -> ShutdownBarrier {
        let proc = self.process(slot).unwrap();
        ShutdownBarrier {
            built: proc.built,
            target_generation: self.prepare_barrier(proc),
            owner: self.local_owner(),
            pending: proc.pending,
            overlapped: self
                .spawned
                .iter()
                .any(|s| s.start.slot == slot && s.start.built == proc.built),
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
            && self.spawned.iter().any(|task| {
                let start = &task.start;
                start.had_unconfirmed || start.may_retire || start.observed_store(&self.slots)
            })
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

    fn cancel_metadata(&mut self, slot: usize, file: usize) {
        // A concurrent action can evict the entry before the warm HEAD.
        if !self.spawned.is_empty() || self.model.current(file).is_none() {
            return;
        }
        let Some(proc) = self.process(slot).filter(|p| !p.shutdown && p.connected()) else {
            return;
        };
        let path = Remote::path(file);
        let store = &self.slots[slot].store;
        let expected = block_on(store.head(&path)).unwrap();
        let options = GetOptions::new()
            .with_head(true)
            .with_if_none_match(Some("absent"));
        // The inner HEAD completes in one poll. Drop the future at the first barrier wait.
        if let Some(result) = self.cancel(slot, proc.cache.get_opts(&path, options), 1) {
            assert_eq!(result.unwrap().meta, expected);
        }
        let observations = store.observations();
        assert_eq!(block_on(proc.cache.head(&path)).unwrap(), expected);
        assert_eq!(
            store.observations(),
            observations,
            "HEAD missed the warm entry"
        );
        self.note_owner_retirement();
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
                || (!proc.connected() && !(proc.shutdown && owner.is_some()))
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
        let sender = self.begin_flush(slot);
        if let Some(proc) = &self.slots[slot].process {
            if sender.is_some() {
                self.prepare_barrier(proc);
            }
            block_on(proc.cache.cache_store().sync_forgets());
            self.note_peer_flush(sender);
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
        if self.process(slot).is_none() {
            return;
        }
        let barrier = matches!(action, SpawnAction::Shutdown).then(|| self.barrier(slot));
        let before_observations = matches!(
            action,
            SpawnAction::Read(_) | SpawnAction::ReadListed { .. }
        )
        .then(|| self.slots[slot].store.observations());
        let may_retire = matches!(
            action,
            SpawnAction::Write { .. }
                | SpawnAction::ForgetUnsynced { .. }
                | SpawnAction::List { .. }
        );
        let sender = self.begin_flush(slot);
        let unconfirmed_elsewhere = !self.spawned.is_empty() && self.any_unconfirmed();
        let owner = self.local_owner();
        let held = &mut self.slots[slot];
        let proc = held.process.as_mut().unwrap();
        let is_owner = proc.cache.cache_store().local_cache().is_some();
        if matches!(action, SpawnAction::Shutdown) {
            proc.shutdown_started = true;
            if is_owner && unconfirmed_elsewhere {
                proc.retirement_after_shutdown = true;
            }
        }
        let had_unconfirmed = sender.is_some();
        let cache = proc.cache.clone();
        let current = self.model.current_steps();
        let mut version = None;
        let mut listed = None;
        let mut applied = None;
        let mut floor = 0;
        let connected = proc.connected();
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
            SpawnAction::ReadListed { file, stale, .. } => {
                let file = file % Model::FILES;
                floor = self.model.floor(file);
                listed = self.remote.listed(file, current[file], floor, *stale);
            }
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
            slot,
            built: proc.built,
            started: step,
            witnessed,
            current,
            floor,
            size_pending,
            connected,
            owner,
            had_unconfirmed,
            before_observations,
            may_retire,
            barrier,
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
        self.note_peer_flush(start.had_unconfirmed.then_some((start.slot, start.built)));
        if start.observed_store(&self.slots)
            || matches!(
                outcome,
                Outcome::Listed(Some(_)) | Outcome::Write(_) | Outcome::Forget(..)
            )
            || matches!(&outcome, Outcome::List(objects) if !objects.is_empty())
        {
            // A live sender can reconnect, disconnect, or drop before Join observes its result.
            self.note_owner_retirement();
        }
        let ActionStart {
            concurrent,
            slot,
            built,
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
            self.check_answer(&read, built, witnessed, started, &answer);
            self.record_witnessed(slot, built, &read, started, &answer);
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
            self.finish_shutdown(slot, barrier.unwrap(), result, client);
            self.disruptions.push(started);
            return;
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
        // Only a barrier can reach an owner after client shutdown. A size probe cannot.
        if started > self.last_kill
            && (proc.connected()
                || (proc.shutdown && (connected || (same_owner && proc.unconfirmed() == 0))))
        {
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

#[cfg(test)]
#[test]
fn only_a_client_barrier_after_shutdown_can_excuse_log_loss() {
    use SharedOperation::*;
    for barrier in [
        Shutdown { process: 1 },
        Spawn {
            process: 1,
            action: SpawnAction::Shutdown,
        },
        CancelShutdown {
            process: 1,
            polls: 255,
        },
    ] {
        crate::io::test_schedule::TestSchedule::once(move || {
            let settings = SharedSettings::new(3).on_disk();
            let mut run = ScenarioRun::start(&settings);
            let read = Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            };
            run.apply(
                1,
                &WriteBehind {
                    file: 0,
                    size: Some(64),
                },
            );
            run.apply(2, &read);
            run.apply(
                3,
                &WriteBehind {
                    file: 1,
                    size: Some(100),
                },
            );
            run.apply(
                4,
                &ForgetUnsynced {
                    process: 1,
                    file: 1,
                    all: false,
                },
            );
            run.apply(5, &Shutdown { process: 0 });
            run.apply(6, &read);
            run.apply(
                7,
                &KnownSize {
                    process: 2,
                    file: 0,
                },
            );
            run.apply(8, &Drop { process: 2 });
            run.apply(
                9,
                &Forget {
                    process: 2,
                    file: 0,
                },
            );
            assert!(!run.process(0).unwrap().can_lose_log(&run.file_system));
            assert_ne!(run.process(1).unwrap().unconfirmed(), 0);
            assert_eq!(run.model.floor(1), 0);
            run.apply(10, &barrier);
            run.apply(11, &Join);
            assert!(run.process(0).unwrap().retirement_after_shutdown);
            let client = run.process(1).unwrap();
            assert!(!client.retirement_after_shutdown);
            assert!(client.shutdown);
            assert_eq!(run.model.floor(1), 3);
            assert_eq!(client.unconfirmed(), 0);
            run.finish(12);
        });
    }
}

#[cfg(test)]
#[test]
fn held_client_slices_leave_a_transport_reserve_across_owner_rounds() {
    use SharedOperation::*;
    crate::io::test_schedule::TestSchedule::once(|| {
        let page = crate::PAGE_SIZE_U64;
        let settings = SharedSettings::new(2).with_region_bytes(16 * page);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(BLOCK_SIZE_U64),
            },
        );
        run.apply(
            2,
            &Read {
                process: 0,
                read: ScenarioRead::new(0, None),
            },
        );
        for i in 0..18 {
            let range = i * page + 19..(i + 1) * page;
            run.apply(
                i as usize + 3,
                &Hold {
                    process: 1,
                    read: ScenarioRead::new(0, Some(object_store::GetRange::Bounded(range))),
                },
            );
            let owner = run
                .process(1)
                .unwrap()
                .cache
                .cache_store()
                .owner_connection()
                .unwrap();
            assert_eq!(
                owner.region_holds(&run.slices.last().unwrap().bytes),
                i < 14
            );
        }
        assert_eq!(run.slices.len(), 18);
        run.apply(21, &Drop { process: 0 });
        run.apply(22, &Drop { process: 1 });
        run.apply(23, &CheckHeld);
        run.finish(24);
    });
}

#[cfg(test)]
#[test]
fn overlapping_shutdown_requires_the_earlier_retirement_receipt() {
    use SharedOperation::*;
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(64),
            },
        );
        let forget = ForgetUnsynced {
            process: 1,
            file: 0,
            all: false,
        };
        run.apply(2, &forget);
        let mut missing = run.barrier(1);
        missing.overlapped = true;
        // Coalesce a second forget on the same path. The count alone cannot distinguish them.
        run.apply(3, &forget);
        let rejected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run.finish_shutdown(1, missing, Ok(()), None);
        }));
        assert!(
            rejected.is_err(),
            "accepted a shutdown without the first receipt"
        );

        // A real shutdown confirms both. Another forget after disconnect stays in the outbox.
        let mut barrier = run.barrier(1);
        barrier.overlapped = true;
        let result = block_on(run.process(1).unwrap().cache.shutdown());
        run.apply(4, &forget);
        assert_ne!(run.process(1).unwrap().unconfirmed(), 0);
        run.finish_shutdown(1, barrier, result, None);
        assert_eq!(run.model.floor(0), 1);
        run.finish(5);
    });
}

#[cfg(test)]
#[test]
fn closed_client_retries_compatible_conditional_retirements_on_warm_metadata() {
    use SharedOperation::*;
    for not_modified in [false, true] {
        crate::io::test_schedule::TestSchedule::once(move || {
            let settings = SharedSettings::new(2);
            let mut run = ScenarioRun::start(&settings);
            run.apply(
                1,
                &WriteBehind {
                    file: 0,
                    size: Some(64),
                },
            );
            let path = Remote::path(0);
            let client = run.process(1).unwrap().cache.clone();
            let meta = block_on(client.head(&path)).unwrap();
            run.apply(2, &Shutdown { process: 1 });
            run.apply(3, &Drop { process: 0 });
            let options = GetOptions::new().with_head(true);
            let options = if not_modified {
                options.with_if_none_match(meta.e_tag.clone())
            } else {
                options.with_if_match(Some("wrong"))
            };
            let error = block_on(client.get_opts(&path, options)).unwrap_err();
            assert!(matches!(
                (not_modified, error),
                (true, object_store::Error::NotModified { .. })
                    | (false, object_store::Error::Precondition { .. })
            ));
            let store = client.cache_store();
            assert!(store.shared_role().unwrap().client_closed());
            let target = store
                .shared_role()
                .unwrap()
                .unconfirmed_generation()
                .unwrap();
            run.apply(4, &Restart { process: 0 });
            run.transport.advance_clock(Ticker::TICK);
            let before = run.slots[1].store.observations();
            if not_modified {
                assert_eq!(block_on(client.head(&path)).unwrap(), meta);
            } else {
                assert_eq!(block_on(client.open(&path)).unwrap().meta(), &meta);
            }
            assert_eq!(before, run.slots[1].store.observations());
            assert_eq!(store.confirmed_generation(), target);
            assert!(store.owner_connection().is_none());
            run.finish(5);
        });
    }
}

#[cfg(test)]
#[test]
fn adapter_reads_confirm_the_snapshot_before_return() {
    use SharedOperation::*;
    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &WriteBehind {
                file: 0,
                size: Some(5),
            },
        );
        run.apply(2, &Shutdown { process: 1 });
        let client = &run.process(1).unwrap().cache;
        let store = client.cache_store();
        let path = Remote::path(0);
        let remote = &run.slots[1].store;
        let meta = block_on(remote.head(&path)).unwrap();
        // The first successful pinned GET promotes a hint and queues its own retirement.
        let listed = client.open_listed(meta.clone());
        assert_eq!(block_on(listed.read(0..5, None)).unwrap().len(), 5);
        assert_ne!(store.confirmed_generation(), 0);
        assert_eq!(store.unconfirmed_retirements(), 0);

        let mut answer = block_on(remote.get(&path)).unwrap();
        // No body poll or StartRead can confirm these metadata-only paths.
        let before = remote.observations();
        answer.meta.e_tag = None;
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        assert_eq!(block_on(client.head(&path)).unwrap(), answer.meta);
        assert_eq!(store.unconfirmed_retirements(), 0);

        answer.meta = meta.clone();
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        let options = GetOptions::new()
            .with_if_match(meta.e_tag.clone())
            .with_range(Some(meta.size..meta.size + 1));
        assert!(matches!(
            block_on(client.get_opts(&path, options)),
            Err(object_store::Error::Generic { .. })
        ));
        assert_eq!(store.unconfirmed_retirements(), 0);

        answer.meta.e_tag = None;
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        assert_eq!(block_on(client.open(&path)).unwrap().meta(), &answer.meta);
        assert_eq!(store.unconfirmed_retirements(), 0);

        answer.meta = meta;
        client.remember_without_sync(&path, &answer);
        assert_eq!(store.unconfirmed_retirements(), 1);
        assert!(block_on(client.get_ranges(&path, &[0..0, 1..2])).is_err());
        assert_eq!(store.unconfirmed_retirements(), 0);
        assert_eq!(remote.observations(), before);
        assert!(store.shared_role().unwrap().client_closed());
        run.finish(3);
    });
}

#[cfg(test)]
#[test]
fn a_stream_error_confirms_the_same_generation_as_a_warm_read() {
    use crate::cache::storage::PathRetirement;
    use crate::cache::t4_caching::known_files::KnownFiles;
    use futures_util::StreamExt;
    use std::num::NonZeroUsize;

    crate::io::test_schedule::TestSchedule::once(|| {
        let settings = SharedSettings::new(2);
        let mut run = ScenarioRun::start(&settings);
        run.apply(
            1,
            &SharedOperation::WriteBehind {
                file: 0,
                size: Some(5),
            },
        );
        let store = run.process(1).unwrap().cache.cache_store();
        let known = Arc::new(KnownFiles::new(NonZeroUsize::MIN, Arc::downgrade(&store)));
        let path = Remote::path(0);
        let remote = &run.slots[1].store;
        let mut answer = block_on(remote.get(&path)).unwrap();
        let file = known.remember_answer(&path, &answer, &known.before(&path));
        block_on(file.sync_retirement(&store));
        let before = store.confirmed_generation();
        let conditions = GetOptions::new().with_if_match(Some("wrong"));
        let error = block_on(remote.get_opts(&path, conditions.clone())).unwrap_err();
        answer.payload = object_store::GetResultPayload::Stream(
            futures_util::stream::once(async move { Err(error) }).boxed(),
        );
        let observed = known.observe_answer_stream(&path, conditions, answer);
        assert!(matches!(
            block_on(observed.bytes()),
            Err(object_store::Error::Precondition { .. })
        ));
        assert_eq!(store.confirmed_generation(), before + 1);

        // A second barrier also drains this unrelated path.
        let later = store.forget_path(b"other", PathRetirement::All);
        block_on(file.sync_retirement(&store));
        assert_eq!(store.confirmed_generation(), later - 1);
        assert_eq!(store.unconfirmed_retirements(), 1);
        run.finish(2);
    });
}
