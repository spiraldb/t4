use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::future::join_all;
use object_store::ObjectStore;
use shuttle::future::block_on;

use super::model::{Answer, Content, Model};
use super::remote::{ProcessStore, Remote};
use super::ticker::Ticker;
use super::{ScenarioRead, SharedOperation, SharedSettings};
use crate::cache::BLOCK_SIZE_U64;
use crate::cache::cache_stores::TestTransport;
use crate::cache::policy::{Admit, FixedPlacementPolicy};
use crate::cache::t4_caching::T4Caching;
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
    spawned: Vec<SpawnedRead>,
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
    in_flight_spawns: [usize; Model::FILES],
    overlap_min: [Option<usize>; Model::FILES],
    tainted_overlap: [bool; Model::FILES],
}

struct SpawnedRead {
    slot: usize,
    read: ScenarioRead,
    built: usize,
    witnessed: usize,
    started: usize,
    thread: JoinHandle<Answer>,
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
        self.carry_out(step, operation);
        if self.spawned.is_empty() {
            self.check_quiet(step, operation);
        }
    }

    pub(super) fn finish(mut self, step: usize) {
        self.join_spawned();
        self.check_quiet(step, &SharedOperation::Join);
        // Shuttle fails the schedule if a thread is left blocked once these drop.
        for slot in &mut self.slots {
            slot.process = None;
        }
    }

    fn build(&mut self, slot: usize, step: usize) {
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
        let cache = builder
            .build()
            .unwrap_or_else(|error| panic!("process {slot} built at step {step}: {error}"));
        self.slots[slot].process = Some(Process {
            cache,
            built: step,
            witnessed: [0; Model::FILES],
            in_flight_spawns: [0; Model::FILES],
            overlap_min: [None; Model::FILES],
            tainted_overlap: [false; Model::FILES],
        });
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
                let answer = block_on(read.answer(&proc.cache));
                self.check_answer(read, built, witnessed, step, &answer);
                self.record_witnessed(slot, built, read, step, &answer);
            }
            SharedOperation::ReadAtOnce { process, ref reads } => {
                self.release_gets();
                let slot = self.slot(process);
                let Some(proc) = self.slots[slot].process.as_ref() else {
                    return;
                };
                let (built, before_witnessed) = (proc.built, proc.witnessed);
                let answers = block_on(join_all(reads.iter().map(|read| read.answer(&proc.cache))));
                for (read, answer) in reads.iter().zip(&answers) {
                    self.check_answer(read, built, before_witnessed[read.file()], step, answer);
                }
                for (read, answer) in reads.iter().zip(&answers) {
                    self.record_witnessed(slot, built, read, step, answer);
                }
            }
            SharedOperation::Spawn { process, ref read } => {
                let slot = self.slot(process);
                let Some(proc) = self.slots[slot].process.as_mut() else {
                    return;
                };
                let file = read.file();
                if proc.in_flight_spawns[file] == 0 {
                    proc.overlap_min[file] = None;
                    proc.tainted_overlap[file] = false;
                }
                proc.in_flight_spawns[file] += 1;
                let (cache, built, witnessed, asked) = (
                    proc.cache.clone(),
                    proc.built,
                    proc.witnessed[file],
                    read.clone(),
                );
                let thread = thread::spawn(move || block_on(asked.answer(&cache)));
                self.spawned.push(SpawnedRead {
                    slot,
                    read: read.clone(),
                    built,
                    witnessed,
                    started: step,
                    thread,
                });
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
                if let Some(answer) = self.give_up(&cache, read, polls, built, witnessed, step) {
                    self.record_witnessed(slot, built, read, step, &answer);
                } else if let Some(proc) = self.slots[slot].process.as_mut()
                    && proc.in_flight_spawns[read.file()] > 0
                {
                    proc.tainted_overlap[read.file()] = true;
                }
                self.note_given_up(read, step);
            }
            SharedOperation::WriteBehind { file, size } => {
                let file = file % Model::FILES;
                let size = size.map(|size| size.min(Self::MOST_FILE_BYTES));
                let version = self.model.write(file, step, size);
                block_on(self.remote.write(None, file, version));
            }
            SharedOperation::Write {
                process,
                file,
                size,
            } => {
                let slot = self.slot(process);
                let Some(proc) = self.slots[slot].process.as_mut() else {
                    return;
                };
                let file = file % Model::FILES;
                let size = size.map(|size| size.min(Self::MOST_FILE_BYTES));
                let version = self.model.write(file, step, size);
                block_on(self.remote.write(Some(&proc.cache), file, version));
                proc.witnessed[file] = step;
            }
            SharedOperation::Forget { process, file } => {
                let Some(proc) = self.process(process) else {
                    return;
                };
                let path = Remote::path(file % Model::FILES);
                let store = proc.cache.cache_store();
                store.forget_path(
                    path.as_ref().as_bytes(),
                    crate::cache::storage::PathRetirement::All,
                );
                block_on(store.sync_forgets());
                self.disruptions.push(step);
            }
            SharedOperation::Drop { process } => self.drop_process(process, step),
            SharedOperation::Kill { process } => {
                if let Some(process) = self.process(process)
                    && let Some(owner) = process.cache.cache_store().local_cache()
                {
                    owner.abandon_persistence();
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
                let _ = self.give_up(
                    &process.cache,
                    read,
                    polls,
                    process.built,
                    process.witnessed[read.file()],
                    step,
                );
                drop(process);
                self.note_given_up(read, step);
            }
            SharedOperation::Restart { process } => {
                self.drop_process(process, step);
                self.build(self.slot(process), step);
            }
            SharedOperation::MoveFiles { ref files } => {
                // A read on a thread of its own holds its process, and that process's files,
                // which the group on other files would find owned.
                self.join_spawned();
                for slot in 0..self.slots.len() {
                    self.drop_process(slot, step);
                }
                self.files = Self::cache_files(files);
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

    fn give_up(
        &self,
        cache: &T4Caching,
        read: &ScenarioRead,
        polls: u8,
        built: usize,
        witnessed: usize,
        step: usize,
    ) -> Option<Answer> {
        let mut answer = pin!(read.answer(cache));
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..polls {
            if let Poll::Ready(answer) = answer.as_mut().poll(&mut context) {
                self.check_answer(read, built, witnessed, step, &answer);
                return Some(answer);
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
            let answer = spawned.thread.join().expect("a spawned read panicked");
            self.check_answer(
                &spawned.read,
                spawned.built,
                spawned.witnessed,
                spawned.started,
                &answer,
            );
            let file = spawned.read.file();
            let observed = self.observed_step(&spawned.read, spawned.started, &answer);
            if let Some(proc) = self.slots[spawned.slot].process.as_mut()
                && proc.built == spawned.built
            {
                if let Some(obs_step) = observed {
                    proc.overlap_min[file] =
                        Some(proc.overlap_min[file].map_or(obs_step, |m| m.min(obs_step)));
                } else {
                    proc.tainted_overlap[file] = true;
                }
                proc.in_flight_spawns[file] -= 1;
                if proc.in_flight_spawns[file] == 0 {
                    if !proc.tainted_overlap[file]
                        && let Some(min_obs) = proc.overlap_min[file].take()
                    {
                        proc.witnessed[file] = proc.witnessed[file].max(min_obs);
                    }
                    proc.overlap_min[file] = None;
                    proc.tainted_overlap[file] = false;
                }
            }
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
        let observed = self.observed_step(read, started, answer);
        let Some(proc) = self.slots[slot].process.as_mut() else {
            return;
        };
        if proc.built != built {
            return;
        }
        if proc.in_flight_spawns[file] == 0 {
            if let Some(obs_step) = observed {
                proc.witnessed[file] = proc.witnessed[file].max(obs_step);
            }
        } else if let Some(obs_step) = observed {
            proc.overlap_min[file] =
                Some(proc.overlap_min[file].map_or(obs_step, |m| m.min(obs_step)));
        } else {
            proc.tainted_overlap[file] = true;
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
    fn check_quiet(&self, step: usize, after: &SharedOperation) {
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
        self.check_fetches(step, after);
        self.check_what_a_kill_keeps(step, after);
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
            // Spans lent to an owner gone stay taken.
            if owner.owner_gone() {
                continue;
            }
            #[cfg(test)]
            let region_free = match self.settings.region_bytes() {
                Some(bytes) => owner
                    .region_free_pages()
                    .is_none_or(|free| free == bytes / crate::PAGE_SIZE_U64),
                None => owner.region_all_free(),
            };
            #[cfg(not(test))]
            let region_free = owner.region_all_free();
            if !region_free {
                return Some(format!("process {slot} has spans lent or held"));
            }
            clients += 1;
        }
        let owner = live().find(|(_, process)| process.cache.cache_store().local_cache().is_some());
        let serving = owner.map(|(_, process)| process.cache.cache_store().live_sessions());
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
        if evicted || paths_full {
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
