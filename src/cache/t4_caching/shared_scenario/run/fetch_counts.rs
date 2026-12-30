use super::super::fetches::Allowance;
use super::super::fetches::PendingRead;
use super::super::fetches::ReadRequest;
use super::super::fetches::ReadWindow;
use super::Model;
use super::Retirement;
use super::ScenarioRead;
use super::ScenarioRun;
use super::SharedOperation;

#[derive(Default)]
pub(super) struct FetchCount {
    observed: usize,
    extra: usize,
}

#[derive(Default)]
pub(super) struct Outbox {
    paths: [bool; Model::FILES],
    forget: [bool; Model::FILES],
}

pub(super) struct LogFault {
    step: usize,
    stale_failure: bool,
    owner: Option<(usize, usize)>,
}

impl ScenarioRun<'_> {
    #[cfg(test)]
    pub(in super::super) fn extra_gets(&self) -> usize {
        self.fetch_history.values().map(|count| count.extra).sum()
    }

    #[cfg(test)]
    pub(in super::super) fn uncached_reads(&self, file: usize, block: u64) -> usize {
        self.read_windows(&self.reads)
            .iter()
            .filter(|r| r.read.file == file && r.uncached.contains(&block))
            .count()
    }

    // A disk error evicts the chunk. A direct GET does not refill it.
    pub(super) fn check_read_fault(&mut self, still_armed: bool) {
        if !still_armed && let Some(started) = self.read_fault.take() {
            for read in &mut self.reads {
                if read.through >= started {
                    read.allow_direct();
                }
            }
        }
    }

    pub(super) fn arm_log_fault(&mut self, step: usize) {
        self.check_log_fault();
        self.log_fault = Some(LogFault {
            step,
            stale_failure: self.file_system.append_failed(),
            owner: self.local_owner(),
        });
        self.file_system.fail_next_log_append();
    }

    pub(super) fn check_log_fault(&mut self) {
        let Some(mut fault) = self.log_fault.take() else {
            return;
        };
        let owner = self.local_owner();
        let failed = self.file_system.append_failed();
        let changed = fault.owner != owner;
        // A new owner rebases the log. A failure on that owner is fresh even
        // if the previous writer also failed and we missed the reset.
        let consumed = failed && (!fault.stale_failure || (changed && owner.is_some()));
        if changed || consumed {
            self.allow_uncached(fault.step, |_| true);
        }
        // The old writer can exit before its next append.
        if !consumed {
            fault.owner = owner;
            fault.stale_failure = failed;
            self.log_fault = Some(fault);
        }
    }

    // A spawned read or mutation can queue paths after an earlier barrier.
    // Calls on other handles do not extend this client's retirement interval.
    pub(super) fn refresh_outboxes(&mut self, quiet: bool) {
        self.outboxes.retain(|&(slot, built), outbox| {
            let Some(proc) = self.slots[slot]
                .process
                .as_ref()
                .filter(|p| p.built == built)
            else {
                // The owner can receive frames from a closed socket until it settles.
                return !quiet;
            };
            if outbox.paths.contains(&true)
                && !self.spawned.iter().any(|task| {
                    let start = &task.start;
                    start.flush.slot == slot
                        && start.flush.built == built
                        && (start.flush.before_observations.is_some()
                            || !matches!(start.retirement, Retirement::None))
                })
                && proc.unconfirmed() == 0
            {
                *outbox = Outbox::default();
            }
            true
        });
    }

    // The real outbox collapses overflow to one ForgetAllPaths. Its length
    // after a barrier cannot distinguish overflow from a single path.
    pub(super) fn note_paths(
        &mut self,
        slot: usize,
        step: usize,
        files: impl IntoIterator<Item = usize>,
        forget: bool,
    ) {
        let proc = self.process(slot).unwrap();
        if proc.cache.cache_store().local_cache().is_none() {
            self.note_client_paths((slot, proc.built), step, step, files, forget);
        }
    }

    pub(super) fn note_client_paths(
        &mut self,
        client: (usize, usize),
        started: usize,
        step: usize,
        files: impl IntoIterator<Item = usize>,
        forget: bool,
    ) {
        let limit = self.settings.max_tracked_paths.unwrap_or(Model::FILES);
        if !forget && limit >= Model::FILES {
            return;
        }
        let Some(outbox) = self.outboxes.get_mut(&client) else {
            return;
        };
        // One queued ForgetAllPaths already covers each later path.
        if !outbox.forget.contains(&false) {
            return;
        }
        for file in files {
            outbox.paths[file] = true;
            outbox.forget[file] |= forget;
        }
        if outbox.paths.iter().filter(|&&queued| queued).count() > limit {
            outbox.forget.fill(true);
            // Outcome::Forget already counts its disruption at this step.
            if !forget {
                self.disruptions.push((step, None));
            }
            self.allow_uncached(started, |_| true);
        }
    }

    pub(in super::super) fn note_read(
        &mut self,
        slot: usize,
        read: &ScenarioRead,
        step: usize,
        through: usize,
    ) {
        self.note_fetch(
            slot,
            read.file(),
            ReadRequest::Path(read.range().cloned()),
            step,
            through,
        );
    }

    pub(super) fn note_canceled_read(
        &mut self,
        slot: usize,
        read: &ScenarioRead,
        step: usize,
        polls: u8,
    ) {
        // Owner work can retain the heap output after the client cancels.
        if polls > 0 {
            self.note_fetch(
                slot,
                read.file(),
                ReadRequest::Canceled(read.range().cloned()),
                step,
                usize::MAX,
            );
        } else {
            self.note_paths(slot, step, [read.file()], false);
        }
    }

    pub(super) fn note_fetch(
        &mut self,
        slot: usize,
        file: usize,
        request: ReadRequest,
        started: usize,
        through: usize,
    ) {
        self.note_paths(slot, started, [file], false);
        let proc = self.process(slot).unwrap();
        let mut read = PendingRead {
            file,
            request,
            started,
            through,
            client: None,
            allowance: Allowance::Cached,
        };
        if self.outboxes.values().any(|o| o.forget[file]) {
            read.allow_uncached();
        }
        if proc.cache.cache_store().local_cache().is_none() {
            read.client = Some((slot, proc.built));
            if !proc.connected() || proc.is_closed_client() || proc.shutdown_started {
                read.allow_direct();
            }
        }
        self.reads.push(read);
    }

    fn read_windows<'a>(&self, reads: &'a [PendingRead]) -> Vec<ReadWindow<'a>> {
        let mut windows = Vec::new();
        for mut window in reads.iter().filter_map(|r| r.resolve(&self.model)) {
            if self.settings.region_bytes().is_some() {
                window.check_heap_output(&mut windows);
            }
            windows.push(window);
        }
        windows
    }

    pub(super) fn allow_direct(&mut self, started: usize, slot: Option<usize>) {
        for read in &mut self.reads {
            if read.through >= started && read.on_client(slot) {
                read.allow_direct();
            }
        }
    }

    pub(super) fn allow_uncached(
        &mut self,
        started: usize,
        affected: impl Fn(&PendingRead) -> bool,
    ) {
        for read in &mut self.reads {
            if read.through >= started && affected(read) {
                read.allow_uncached();
            }
        }
    }

    /// One GET fills each stable block until a disruption. A read that loses its
    /// cache can issue one extra GET per block. Eviction removes this bound.
    pub(super) fn check_fetches(&mut self, step: usize, after: &SharedOperation) {
        let reads = std::mem::take(&mut self.reads);
        let (paths, fetched) = self.remote.fetched(self.written_paths);
        let evicted = fetched.len() as u64 + self.other_chunks > self.settings.tier_blocks();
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
        let windows = self.read_windows(&reads);
        for (&(content, _, block), &count) in &fetched {
            let Some(written) = self.model.written_once(content) else {
                continue;
            };
            let disruptions = self
                .disruptions
                .iter()
                .filter(|&&(at, affected)| at > written && affected.is_none_or(|c| c == content))
                .count();
            // Unused allowances cannot excuse later GETs after the readers finish.
            let previous = self.fetch_history.entry((content, block)).or_default();
            let uncached = windows
                .iter()
                .filter(|read| read.permits_get(content, block))
                .count();
            previous.extra += uncached.min(count as usize - previous.observed);
            previous.observed = count as usize;
            let extra = previous.extra;
            assert!(
                count as usize <= 1 + disruptions + extra,
                "after step {step}, {after:?}: block {block} of {content:?} fetched {count} \
                 times, {extra} extra GETs and {disruptions} disruptions since it was written at step {written}; \
                 every block fetched: {fetched:?}"
            );
        }
    }
}
