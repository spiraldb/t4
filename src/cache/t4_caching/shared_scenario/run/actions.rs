use object_store::GetRange;
use shuttle::future::block_on;

use super::super::fetches::ReadRequest;
use super::super::model;
use super::ActionStart;
use super::Flush;
use super::KnownFiles;
use super::Model;
use super::Outcome;
use super::PinnedFile;
use super::Remote;
use super::Retirement;
use super::ScenarioRun;
use super::SpawnAction;
use super::Spawned;
use crate::cache::BLOCK_SIZE_U64;
use crate::io::sync::Arc;
use crate::io::sync::thread;

impl ScenarioRun<'_> {
    pub(super) fn join_spawned(&mut self) {
        self.release_gets();
        // Keep later actions visible to a shutdown that completes before them.
        self.spawned.reverse();
        while let Some(spawned) = self.spawned.pop() {
            let (outcome, completed) = spawned.thread.join().expect("a spawned action panicked");
            self.complete(spawned.start, outcome, completed);
        }
        self.check_log_fault();
    }

    pub(super) fn action(&mut self, step: usize, process: usize, action: SpawnAction, spawn: bool) {
        if !spawn
            && matches!(
                action,
                SpawnAction::ReadListed { .. }
                    | SpawnAction::ReadRetained { .. }
                    | SpawnAction::Shutdown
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
        let pin = match &action {
            SpawnAction::ReadListed { file, stale, .. } => {
                let file = file % Model::FILES;
                floor = self.model.floor(file);
                let Some((version, meta)) = self.remote.listed(file, current[file], floor, *stale)
                else {
                    return;
                };
                Some((version, PinnedFile::Listed(meta)))
            }
            SpawnAction::ReadRetained { file, .. } => {
                let file = file % Model::FILES;
                floor = self.model.floor(file);
                let Some(pin) = proc_snapshot.retained(file) else {
                    return;
                };
                Some(pin)
            }
            _ => None,
        };
        let connected = proc_snapshot.connected();
        let closed_client = proc_snapshot.is_closed_client();
        let through = if spawn { usize::MAX } else { step };
        if let SpawnAction::GetRanges { file, gap, .. } = &action {
            // A spawned read can see its first strong write before Join.
            // The fetch oracle counts only unique, single-write content.
            let tagged = spawn || self.model.tagged_step(file % Model::FILES).is_some();
            let mut span = |range| {
                self.note_fetch(
                    slot,
                    file % Model::FILES,
                    ReadRequest::Ranges(GetRange::Bounded(range)),
                    step,
                    through,
                );
            };
            if (tagged && *gap >= 2 * crate::PAGE_SIZE_U64)
                || gap.saturating_sub(1) > object_store::OBJECT_STORE_COALESCE_DEFAULT
            {
                span(0..1);
                span(*gap..gap + 1);
            } else {
                span(0..gap + 1);
            }
        } else if let SpawnAction::Read(read) = &action {
            self.note_read(slot, read, step, through);
        } else if let (
            SpawnAction::ReadListed { file, range, .. } | SpawnAction::ReadRetained { file, range },
            Some((version, _)),
        ) = (&action, &pin)
            && let Ok(range) = GetRange::Bounded(range.clone()).as_range(version.content().size())
        {
            let content = version.content();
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
            SpawnAction::Read(_)
            | SpawnAction::Head { .. }
            | SpawnAction::GetRanges { .. }
            | SpawnAction::ReadListed { .. }
            | SpawnAction::ReadRetained { .. } => self.begin_read(slot),
            SpawnAction::ForgetUnsynced { .. } => self.begin_flush_with(slot, connected),
            SpawnAction::KnownSize { .. } => self.begin_flush_with(slot, !closed_client),
            // A streamed LIST only flushes once it yields an object.
            SpawnAction::List { delimiter } => self.begin_flush_with(slot, delimiter),
            _ => self.begin_flush(slot),
        }
        .unwrap();
        let retirement = match &action {
            SpawnAction::ForgetUnsynced { .. } => Retirement::Forget,
            SpawnAction::Invalidate { .. }
            | SpawnAction::InvalidateAll
            | SpawnAction::Write { .. }
            | SpawnAction::List { .. } => Retirement::Mutation,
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
                self.cold_write[file] =
                    (!spawn && self.spawned.is_empty() && !self.settings.is_write_through())
                        .then_some(step);
                if spawn {
                    applied = Some((file, held.store.next_mutation()));
                }
            }
            SpawnAction::Read(read) => {
                witnessed = proc.witnessed[read.file()];
                floor = self.model.floor(read.file());
            }
            SpawnAction::Head { file } | SpawnAction::GetRanges { file, .. } => {
                witnessed = proc.witnessed[file % Model::FILES];
                floor = self.model.floor(file % Model::FILES);
            }
            SpawnAction::KnownSize { file } => {
                floor = self.model.floor(file % Model::FILES);
                if !is_owner && connected {
                    size_pending = proc.pending;
                }
            }
            _ => {}
        }
        let concurrent = spawn || !self.spawned.is_empty();
        // A faulty LIST can erase a strong snapshot. Its result cannot justify that loss.
        let strong_before_list = if matches!(action, SpawnAction::List { .. }) {
            std::array::from_fn(|file| {
                cache
                    .verified_file(&Remote::path(file))
                    .and_then(|known| known.strong_etag().map(str::to_owned))
            })
        } else {
            Default::default()
        };
        let start = ActionStart {
            concurrent,
            strong_before_list,
            flush,
            started: step,
            first_kill: None,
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
        let store = Arc::clone(&held.store);
        let clock = Arc::clone(&self.script_step);
        let future = async move {
            let outcome = action.execute(&cache, &store, pin, version).await;
            let completed = clock.load(super::Ordering::Relaxed);
            (outcome, completed)
        };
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
            let (outcome, completed) = self.drive(slot, future);
            if let Outcome::Write(file) = outcome {
                self.record_write(slot, file, written, is_owner);
            }
            self.complete(start, outcome, completed);
        }
    }

    fn record_write(
        &mut self,
        slot: usize,
        file: usize,
        version: Option<model::Version>,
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

    #[expect(
        clippy::cognitive_complexity,
        reason = "The assertions follow one scenario in execution order."
    )]
    fn complete(&mut self, mut start: ActionStart, outcome: Outcome, completed: usize) {
        if let Outcome::List(objects) = &outcome {
            start.flush.can_flush |= !objects.is_empty();
        }
        self.finish_flush(&start.flush);
        if matches!(
            outcome,
            Outcome::Rejected { .. } | Outcome::Write(_) | Outcome::Invalidate { .. }
        ) || matches!(outcome, Outcome::Forget { connected, .. } if connected || start.connected)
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
            ..
        } = start;
        // One invalid span rejects all of get_ranges. An unpinned handle reads directly.
        if matches!(
            outcome,
            Outcome::Ranges(_, _, Err(_)) | Outcome::Unpinned(..)
        ) {
            for read in self.reads.iter_mut().filter(|read| read.started == started) {
                read.can_fill = false;
            }
        }
        if let Outcome::Read(read, answer) = outcome {
            let bounds = model::ReadBounds {
                since: built.max(witnessed),
                retired: floor,
                started,
                completed,
            };
            self.check_and_record_answer(&start.flush, &read, bounds, &answer, concurrent);
            return;
        }
        let probe = match &outcome {
            Outcome::Head(file, result) => {
                match result {
                    Ok(meta) => {
                        let earliest = self.model.steps_at(built.max(witnessed));
                        let (index, step) = self.remote.metadata_step(meta, &earliest);
                        assert_eq!(index, *file);
                        assert!((earliest[*file]..=completed).contains(&step));
                    }
                    Err(object_store::Error::NotFound { .. }) => {
                        self.model.check_absence(*file, started, completed)
                    }
                    Err(error) => panic!("HEAD failed: {error}"),
                }
                let forget = result
                    .as_ref()
                    .ok()
                    .is_none_or(|meta| KnownFiles::single_etag(meta.e_tag.as_deref()).is_none());
                Some((*file, forget))
            }
            Outcome::Ranges(file, gap, result) => {
                self.model.check_ranges(
                    *file,
                    model::ReadBounds {
                        started,
                        completed,
                        since: built.max(witnessed),
                        retired: floor,
                    },
                    *gap,
                    result,
                    concurrent,
                );
                if let Ok(parts) = result {
                    for bytes in parts {
                        self.retain_short(bytes);
                    }
                }
                Some((*file, self.model.can_forget_path(*file, started, completed)))
            }
            Outcome::Unpinned(file, span, result) => {
                self.model
                    .check_unpinned(*file, started, completed, span, result);
                if let Ok(bytes) = result {
                    self.retain_short(bytes);
                }
                Some((*file, self.model.can_forget_path(*file, started, completed)))
            }
            _ => None,
        };
        if let Some((file, forget)) = probe {
            self.note_client_paths(&start.flush, started, completed, concurrent, [file], forget);
            if let Some(proc) = &mut self.slots[slot].process
                && proc.built == built
            {
                proc.unsynced = true;
            }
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
            } else if self.settings.admits_only_to_disk() {
                self.allow_uncached(started, |_| true);
            }
            self.finish_shutdown(slot, start.barrier.unwrap(), result, client);
            self.disruptions.push((started, Self::ALL_FILES));
            return;
        }
        // A dropped sender can still retire the owner's blocks before Join.
        let flush = &start.flush;
        let mut listed = Vec::new();
        let mut warm = [false; Model::FILES];
        let all_paths_fit = self
            .settings
            .max_tracked_paths
            .is_none_or(|limit| limit >= Model::FILES);
        match &outcome {
            Outcome::Invalidate { affected, .. } | Outcome::Forget { affected, .. } => {
                if flush.was_client {
                    let files = (0..Model::FILES).filter(|&index| affected[index]);
                    self.note_client_paths(flush, started, completed, concurrent, files, true);
                } else {
                    self.allow_uncached(started, |read| affected[read.file]);
                    self.disruptions
                        .push((completed + usize::from(concurrent), *affected));
                }
            }
            Outcome::Write(file) => {
                if flush.was_client {
                    self.note_client_paths(flush, started, completed, concurrent, [*file], true);
                } else if concurrent {
                    // A reader can cache the new version between put_opts and forget_write.
                    self.disrupt_file(completed + 1, *file);
                    self.allow_uncached(started, |read| read.file == *file);
                }
            }
            Outcome::Rejected { file, version } => {
                assert!(
                    *version < self.model.steps_at(completed)[*file],
                    "rejected the current pinned version of file {file}"
                );
                self.note_client_paths(flush, started, completed, concurrent, [*file], true);
            }
            Outcome::List(objects) => {
                listed = self
                    .remote
                    .check_list(&self.model, objects, &current, completed);
                if !flush.can_flush {
                    // An empty stream leaves earlier retirements in the outbox.
                    return;
                }
                // A concurrent fill or an earlier cold entry in this LIST can evict
                // a strong snapshot before the store processes its path.
                let mut eviction_possible = concurrent && !all_paths_fit;
                for (meta, &(file, step)) in objects.iter().zip(&listed) {
                    let disrupted = self
                        .disruptions
                        .iter()
                        .any(|&(at, mask)| at >= started && mask[file])
                        || self.process(slot).is_none_or(|proc| {
                            proc.built != built || proc.unsynced || proc.pending[file] != 0
                        });
                    warm[file] = !eviction_possible
                        && (!concurrent || (current[file] == step && !disrupted))
                        && start.strong_before_list[file]
                            .as_deref()
                            .is_some_and(|tag| self.remote.step_of_etag(file, tag) == Some(step));
                    eviction_possible |= !all_paths_fit && !warm[file];
                    let forget = meta.e_tag.is_none() && !warm[file];
                    self.note_client_paths(flush, started, completed, concurrent, [file], forget);
                    if forget && !flush.was_client {
                        self.disrupt_file(completed, file);
                        self.allow_uncached(started, |read| read.file == file);
                    }
                }
            }
            _ => {}
        }
        if let Outcome::Invalidate {
            affected,
            confirmed,
        } = outcome
        {
            self.finish_invalidation(
                &start,
                completed,
                Model::invalidation_floors(current, affected),
                confirmed,
            );
            return;
        }
        if self.process(slot).is_none_or(|proc| proc.built != built) {
            return;
        }
        let same_owner = owner.is_some() && owner == self.local_owner();
        let proc = self.slots[slot].process.as_mut().unwrap();
        let mut retired = [0; Model::FILES];
        match outcome {
            Outcome::Head(..)
            | Outcome::Ranges(..)
            | Outcome::Unpinned(..)
            | Outcome::Read(..)
            | Outcome::Invalidate { .. } => unreachable!(),
            Outcome::InvalidPinnedRange => return,
            Outcome::Rejected { .. } => {
                proc.unsynced = true;
                return;
            }
            Outcome::Size(_, size) => {
                if !concurrent && proc.shutdown && proc.cache.cache_store().local_cache().is_none()
                {
                    assert_eq!(size, None);
                }
            }
            Outcome::Forget { affected, .. } => {
                proc.unsynced = true;
                for (index, step) in current.into_iter().enumerate() {
                    if affected[index] {
                        proc.pending[index] = proc.pending[index].max(step);
                    }
                }
                return;
            }
            Outcome::List(objects) => {
                for (meta, (file, step)) in objects.into_iter().zip(listed) {
                    if !concurrent && warm[file] {
                        let entry = proc.cache.verified_file(&meta.location);
                        let kept = if all_paths_fit {
                            entry.is_some_and(|known| known.strong_etag().is_some())
                        } else {
                            entry.is_none_or(|known| known.strong_etag().is_some())
                        };
                        assert!(kept, "LIST degraded warm strong snapshot for file {file}");
                    }
                    let uncontested = !concurrent && all_paths_fit;
                    let Some(verified) = proc.list_entry(meta, uncontested) else {
                        continue;
                    };
                    if !concurrent || verified {
                        proc.witnessed[file] = proc.witnessed[file].max(step);
                    }
                    if verified {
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
}
