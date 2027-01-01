use super::super::fetches::Allowance;
use super::super::fetches::PendingRead;
use super::super::fetches::ReadRequest;
use super::super::fetches::ReadWindow;
use super::Flush;
use super::Model;
use super::Remote;
use super::ScenarioRead;
use super::ScenarioRun;
use super::SharedOperation;
use super::WideGets;

#[derive(Default)]
pub(super) struct FetchCount {
    observed: usize,
    extra: usize,
    // Disruption count and fills already spent at the last quiet cached read.
    settled: Option<(usize, usize)>,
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
    pub(super) const ALL_FILES: [bool; Model::FILES] = [true; Model::FILES];

    pub(super) fn disrupt_file(&mut self, step: usize, file: usize) {
        self.disruptions
            .push((step, std::array::from_fn(|i| i == file)));
    }

    #[cfg(test)]
    pub(in super::super) fn extra_gets(&self) -> usize {
        self.fetch_history.values().map(|count| count.extra).sum()
    }

    #[cfg(test)]
    pub(in super::super) fn uncached_reads(&self, file: usize, block: u64) -> usize {
        self.read_windows(&self.reads)
            .iter()
            .filter(|r| r.read.file == file && r.uncached(block))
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

    // Only work on this client can queue more paths after a barrier.
    pub(super) fn refresh_outboxes(&mut self, step: usize, quiet: bool) {
        self.outboxes.retain(|&(slot, built), outbox| {
            if self.spawned.iter().any(|task| {
                let flush = &task.start.flush;
                flush.was_client && (flush.slot, flush.built) == (slot, built)
            }) {
                return true;
            }
            let live = self.slots[slot]
                .process
                .as_ref()
                .filter(|p| p.built == built);
            // The owner can receive frames from a closed socket until it settles.
            if live.is_none() && !quiet {
                return true;
            }
            let client = live.filter(|p| p.cache.cache_store().local_cache().is_none());
            if client.is_none_or(|proc| outbox.paths.contains(&true) && proc.unconfirmed() == 0) {
                // Delivery can follow a WriteBehind that created the file.
                if outbox.forget.contains(&true) {
                    self.disruptions.push((step, outbox.forget));
                }
                *outbox = Outbox::default();
            }
            client.is_some()
        });
    }

    // For a file with one write, all tagged observations preserve the same version.
    // Only a forget or path overflow can retire that version.
    pub(super) fn note_client_paths(
        &mut self,
        flush: &Flush,
        started: usize,
        step: usize,
        concurrent: bool,
        files: impl IntoIterator<Item = usize>,
        forget: bool,
    ) {
        let limit = self.settings.max_tracked_paths.unwrap_or(Model::FILES);
        if !flush.was_client || (!forget && limit >= Model::FILES) {
            return;
        }
        let outbox = self.outboxes.get_mut(&(flush.slot, flush.built)).unwrap();
        let mut affected = [false; Model::FILES];
        for file in files {
            outbox.paths[file] = true;
            outbox.forget[file] |= forget;
            affected[file] = forget;
        }
        if outbox.forget.contains(&false)
            && outbox.paths.iter().filter(|&&queued| queued).count() > limit
        {
            outbox.forget.fill(true);
            affected.fill(true);
        }
        if affected.contains(&true) {
            self.allow_uncached(started, |read| affected[read.file]);
            self.disruptions
                .push((step + usize::from(concurrent), affected));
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
            ReadRequest::Path(read.range().cloned(), read.intent),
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
            // A canceled read can leave writes in flight.
            self.other_chunks += self.model.most_blocks(read.file());
            self.note_fetch(
                slot,
                read.file(),
                ReadRequest::Canceled(read.range().cloned(), read.intent),
                step,
                usize::MAX,
            );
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
        let proc = self.process(slot).unwrap();
        // A path read after a cold tagless LIST can forward the entire request.
        // That GET supplies bytes without a fill, even on a connected client.
        let can_fill = match request {
            ReadRequest::Canceled(..) | ReadRequest::Conditional(_) => false,
            ReadRequest::Listed(..) => true,
            ReadRequest::Path(..) | ReadRequest::Ranges(_) => {
                !self.settings.list.omit_tag
                    || proc
                        .cache
                        .verified_file(&Remote::path(file))
                        .is_none_or(|known| known.strong_etag().is_some())
            }
        };
        let mut read = PendingRead {
            can_fill,
            file,
            request,
            started,
            through,
            process: (slot, proc.built),
            was_client: proc.cache.cache_store().local_cache().is_none(),
            allowance: Allowance::Cached,
            held_region: false,
            earliest_timeout: self
                .settings
                .in_flight_wait_timeout()
                .map(|delay| self.ticker.now().saturating_add(delay)),
        };
        if self.outboxes.values().any(|o| o.forget[file]) {
            read.allow_uncached();
        }
        if read.was_client {
            read.held_region = proc.region_unsettled
                || self
                    .slices
                    .iter()
                    .any(|slice| slice.region == Some(read.process));
            if self.settings.region_bytes() == Some(0)
                || !proc.connected()
                || proc.is_closed_client()
                || proc.shutdown_started
                // A spawned call can hold the old owner past Drop or Kill.
                // The client still sees a connection until that call returns.
                || proc.expected_owner.is_some_and(|(slot, built)| {
                    self.process(slot).is_none_or(|owner| owner.built != built)
                })
            {
                read.allow_direct();
            }
        }
        self.cold_write[file] = None;
        self.reads.push(read);
    }

    fn read_windows<'a>(&self, reads: &'a [PendingRead]) -> Vec<ReadWindow<'a>> {
        let mut windows = Vec::new();
        for mut window in reads.iter().filter_map(|r| r.resolve(&self.model)) {
            if !self.settings.on_disk {
                window.apply_bypass(self.settings.bypass_below);
            }
            window.check_heap_output(
                &mut windows,
                self.settings.region_bytes().unwrap_or(1 << 30),
            );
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

    /// One plan fills each stable block until a disruption. Each plan can race its GETs.
    /// An uncached read or an expired wait can require another plan. Eviction removes this bound.
    pub(super) fn check_fetches(&mut self, step: usize, after: &SharedOperation) {
        let reads = std::mem::take(&mut self.reads);
        let (paths, fetched) = self.remote.fetched(self.written_paths);
        let evicted = fetched.len() as u64 + self.other_chunks > self.settings.tier_blocks();
        // A path eviction also permits a fresh fetch under a new version ID.
        let paths_full = self
            .settings
            .max_tracked_paths
            .is_some_and(|limit| paths > limit);
        if evicted || paths_full {
            return;
        }
        let wide = self
            .wide_gets
            .as_ref()
            .map(WideGets::take)
            .unwrap_or_default();
        let now = self
            .settings
            .in_flight_wait_timeout()
            .map(|_| self.ticker.now());
        let max_merge_blocks = self.settings.max_merge_blocks();
        let windows = self.read_windows(&reads);
        for (&(content, written, block), &count) in &fetched {
            let Some(file) = self.model.single_write_file(content) else {
                continue;
            };
            let mut latest = written;
            let mut total = 0;
            for &(at, affected) in &self.disruptions {
                if at > written && affected[file] {
                    latest = latest.max(at);
                    total += 1;
                }
            }
            // Unused allowances cannot excuse later GETs after the readers finish.
            let previous = self.fetch_history.entry((content, block)).or_default();
            let uncached = windows
                .iter()
                .map(|read| read.permitted_gets(content, block))
                .sum::<usize>();
            let retries = now.map_or(0, |now| {
                let claims = ReadWindow::timeout_retries(&windows, content, block, now);
                let merges = ReadWindow::merge_timeout_retries(
                    &windows,
                    content,
                    block,
                    now,
                    max_merge_blocks,
                );
                claims + merges
            });
            let widened = wide.get(&(file, block)).copied().unwrap_or_default();
            let new_gets = count as usize - previous.observed;
            previous.extra += uncached.min(new_gets);
            // A cold outer block consumes its initial fill, even in a wide plan.
            let (watermark, spent) = previous.settled.unwrap_or((0, 1));
            let disruptions = total - watermark;
            let fills = spent + disruptions;
            let excess = (count as usize).saturating_sub(fills + previous.extra);
            // A timeout replaces a GET in this window. A later disruption
            // (such as a reboot after Join) still permits the next fill.
            let repeats = new_gets.saturating_sub(uncached + 1);
            previous.extra += (widened + retries).min(excess.max(repeats));
            previous.observed = count as usize;
            let extra = previous.extra;
            assert!(
                count as usize <= fills + extra,
                "after step {step}, {after:?}: block {block} of {content:?} fetched {count} \
                 times, {extra} extra GETs and {disruptions} disruptions after the watermark (write step {written}); \
                 every block fetched: {fetched:?}"
            );
            // A disruption during or after the read can discard its fill before Join.
            if windows
                .iter()
                .any(|window| window.read.started > latest && window.cached(content, block))
            {
                previous.settled = Some((total, previous.observed - extra));
            }
        }
    }
}
