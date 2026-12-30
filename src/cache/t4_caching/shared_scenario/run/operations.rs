use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::future::join_all;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use shuttle::future::block_on;

use super::super::Condition;
use super::super::SharedDiskFault;
use super::super::fetches::ReadRequest;
use super::super::remote::ConditionalOutcome;
use super::Answer;
use super::Flush;
use super::HeldSlice;
use super::Model;
use super::Remote;
use super::ScenarioRun;
use super::SharedOperation;
use super::SpawnAction;
use super::Ticker;
use crate::cache::BLOCK_SIZE_U64;
use crate::io::sync::thread;

impl ScenarioRun<'_> {
    #[expect(
        clippy::cognitive_complexity,
        reason = "The match covers every operation in the scenario."
    )]
    pub(super) fn carry_out(&mut self, step: usize, operation: &SharedOperation) {
        self.script_step.store(step, super::Ordering::Relaxed);
        let concurrent = !self.spawned.is_empty();
        match operation {
            &SharedOperation::CheckHeld => self.check_held(),
            &SharedOperation::CancelMetadata { process, file } => {
                self.cancel_metadata(self.slot(process), file % Model::FILES, step);
            }
            SharedOperation::Read { process, read } | SharedOperation::Hold { process, read } => {
                self.release_gets();
                let slot = self.slot(*process);
                let Some(flush) = self.begin_read(slot) else {
                    return;
                };
                self.note_read(slot, read, step, step);
                let proc = self.process(slot).unwrap();
                let bounds = self.read_bounds(slot, read.file(), step);
                let retain = matches!(operation, SharedOperation::Hold { .. })
                    && proc.cache.cache_store().owner_connection().is_some();
                let answer = self.drive(slot, read.answer(&proc.cache));
                let observed = self.finish_flush(&flush);
                self.check_and_record_answer(&flush, read, bounds, &answer, concurrent);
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
                if concurrent || !matches!(&answer, Answer::Bytes {bytes, ..} if !bytes.is_empty())
                {
                    self.slots[slot].process.as_mut().unwrap().unsynced = true;
                } else if observed {
                    self.sync(slot);
                } else {
                    self.confirm(slot);
                }
            }
            SharedOperation::ReadAtOnce { process, reads } => {
                self.release_gets();
                let slot = self.slot(*process);
                let Some(flush) = self.begin_read(slot) else {
                    return;
                };
                for read in reads {
                    self.note_read(slot, read, step, step);
                }
                let proc = self.process(slot).unwrap();
                let bounds: [_; Model::FILES] =
                    std::array::from_fn(|file| self.read_bounds(slot, file, step));
                let answers = self.drive(
                    slot,
                    join_all(reads.iter().map(|read| read.answer(&proc.cache))),
                );
                self.finish_flush(&flush);
                for (read, answer) in reads.iter().zip(&answers) {
                    self.check_and_record_answer(
                        &flush,
                        read,
                        bounds[read.file()],
                        answer,
                        concurrent,
                    );
                }
                // A concurrent attributes refresh can follow the last StartRead.
                if self.spawned.is_empty() {
                    self.sync(slot);
                } else {
                    self.slots[slot].process.as_mut().unwrap().unsynced = true;
                }
            }
            SharedOperation::Spawn { process, action } => {
                self.action(step, *process, action.clone(), true)
            }
            &SharedOperation::KnownSize { process, file } => {
                self.action(step, process, SpawnAction::KnownSize { file }, false)
            }
            &SharedOperation::List { process, delimiter } => {
                self.action(step, process, SpawnAction::List { delimiter }, false)
            }
            SharedOperation::ReadListed {
                process,
                file,
                stale,
                range,
            } => self.action(
                step,
                *process,
                SpawnAction::ReadListed {
                    file: *file,
                    stale: *stale,
                    range: range.clone(),
                },
                false,
            ),
            &SharedOperation::ForgetUnsynced { process, file, all } => self.action(
                step,
                process,
                SpawnAction::ForgetUnsynced { file, all },
                false,
            ),
            &SharedOperation::Shutdown { process } => {
                self.action(step, process, SpawnAction::Shutdown, false)
            }
            &SharedOperation::ConditionalRead {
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
                // A refused StartRead also falls back to a forwarded answer.
                if !head
                    && matches!(kind, Condition::Match)
                    && self.model.tagged_step(file).is_some()
                    && let Some(content) = self.model.current(file)
                {
                    self.note_fetch(slot, file, ReadRequest::Conditional(content), step, step);
                }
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
                let forget = !matches!(outcome, ConditionalOutcome::Matched { e_tag: Some(_), .. });
                self.note_client_paths(&flush, step, step, concurrent, [file], forget);
                match outcome {
                    ConditionalOutcome::Matched { forwarded, .. } if !forwarded || concurrent => {
                        // A concurrent metadata update can fence out remember_answer.
                        // The caller still saw this version, even if the owner did not.
                        let proc = self.slots[slot].process.as_mut().unwrap();
                        proc.witnessed[file] = proc.witnessed[file].max(witnessed_step);
                        if forwarded {
                            self.confirm_mutation(slot, step, &[]);
                        } else {
                            proc.unsynced = true;
                        }
                    }
                    ConditionalOutcome::Precondition { retired_all: false } => {
                        self.confirm_mutation(slot, step, &[]);
                    }
                    _ => self.confirm_mutation(slot, step, &[(file, witnessed_step)]),
                }
                if !(flush.was_client && forget)
                    && let Some(content) = self.model.current(file)
                {
                    self.disruptions.push((step, Some(content)));
                }
            }
            &SharedOperation::CancelShutdown { process, polls } => {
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
            &SharedOperation::FailNextListen => self.transport.fail_next_listen(),
            &SharedOperation::HoldHandshakes => {
                self.transport.hold_handshakes();
                self.held = true;
            }
            &SharedOperation::Join => self.join_spawned(),
            &SharedOperation::GiveUp { polls: 0, .. } => {}
            &SharedOperation::WriteBehind { file, size } => {
                let file = file % Model::FILES;
                let size = size.map(|size| size.min(Self::MOST_FILE_BYTES));
                let version = self.model.write(file, step, size);
                block_on(self.remote.write(file, version));
            }
            &SharedOperation::WriteBehindUntagged { file, size } => {
                let file = file % Model::FILES;
                let size = size.min(Self::MOST_FILE_BYTES);
                let version = self.model.write_untagged(file, step, size);
                self.remote.write_untagged(file, version);
            }
            &SharedOperation::Write {
                process,
                file,
                size,
            } => self.action(step, process, SpawnAction::Write { file, size }, false),
            &SharedOperation::Copy {
                process,
                from,
                to,
                if_not_exists,
            } => self.copy_or_rename(step, process, from, to, if_not_exists, false),
            &SharedOperation::Rename {
                process,
                from,
                to,
                if_not_exists,
            } => self.copy_or_rename(step, process, from, to, if_not_exists, true),
            SharedOperation::DeleteStream { process, files } => {
                self.delete_stream(step, *process, files)
            }
            &SharedOperation::PutMultipart {
                process,
                file,
                size,
                abort,
            } => self.put_multipart(step, process, file, size, abort),
            &SharedOperation::Forget { process, file } => {
                self.action(
                    step,
                    process,
                    SpawnAction::ForgetUnsynced { file, all: false },
                    false,
                );
                self.sync(process);
            }
            &SharedOperation::Drop { process } => self.drop_process(process, step),
            &SharedOperation::Kill { process } => {
                if let Some(process) = self.process(process)
                    && let Some(owner) = process.cache.cache_store().local_cache()
                {
                    owner.abandon_persistence();
                    self.model.abandon();
                    self.last_kill = step;
                }
                self.drop_process(process, step);
            }
            SharedOperation::GiveUp {
                process,
                read,
                polls,
            }
            | SharedOperation::DropMidRead {
                process,
                read,
                polls,
            } => {
                let slot = self.slot(*process);
                let Some(flush) = self.begin_read(slot) else {
                    return;
                };
                let polls = *polls;
                self.note_canceled_read(slot, read, step, polls);
                let bounds = self.read_bounds(slot, read.file(), step);
                let result = if matches!(operation, SharedOperation::DropMidRead { .. }) {
                    let process = self.take_process(slot, step).unwrap();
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
                    self.cancel(slot, poll, polls)
                } else {
                    let proc = self.process(slot).unwrap();
                    let result = self.cancel(slot, read.answer(&proc.cache), polls);
                    self.slots[slot].process.as_mut().unwrap().unsynced = true;
                    result
                };
                self.finish_flush(&flush);
                if let Some(answer) = result {
                    self.check_and_record_answer(&flush, read, bounds, &answer, concurrent);
                } else if polls > 0 {
                    let forget = self.model.tagged_step(read.file()).is_none();
                    self.note_client_paths(&flush, step, step, concurrent, [read.file()], forget);
                }
                self.note_given_up(read, step);
            }
            &SharedOperation::Restart { process } => {
                self.drop_process(process, step);
                self.build(self.slot(process), step);
            }
            &SharedOperation::DiskFault(fault) => match fault {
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
            &SharedOperation::MoveFiles { .. } | &SharedOperation::RebootHost => {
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
            &SharedOperation::HoldGets { process } => self.slots[self.slot(process)].store.hold(),
            &SharedOperation::ReleaseGets => self.release_gets(),
            &SharedOperation::Tick => self.transport.advance_clock(Ticker::TICK),
            &SharedOperation::Settle => (0..Self::SETTLE_STEPS).for_each(|_| thread::yield_now()),
        }
    }

    // Synchronous mutations keep the same slot until they return. Only results
    // that run a retirement barrier can affect the owner or confirm the outbox.
    fn record_mutation_outcome(&mut self, flush: Flush, step: usize, floors: &[(usize, usize)]) {
        let concurrent = !self.spawned.is_empty();
        if flush.was_client {
            self.note_client_paths(
                &flush,
                step,
                step,
                concurrent,
                floors.iter().map(|&(file, _)| file),
                true,
            );
        } else if concurrent {
            self.disruptions.push((step + 1, None));
            self.allow_uncached(step, |read| {
                floors.iter().any(|&(file, _)| read.file == file)
            });
        }
        self.confirm_mutation(flush.slot, step, floors);
    }

    fn confirm_mutation(&mut self, slot: usize, step: usize, floors: &[(usize, usize)]) {
        self.note_shutdown_overlap(slot);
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
        let Some(flush) = self.begin_flush_with(slot, false) else {
            return;
        };
        let cache = &self.process(slot).unwrap().cache;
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
                    self.record_mutation_outcome(flush, step, &[(to, step), (from, step)]);
                } else {
                    self.record_mutation_outcome(flush, step, &[(to, step)]);
                }
            }
            Err(object_store::Error::AlreadyExists { .. }) => {
                assert!(if_not_exists && src_exists && dst_exists);
            }
            Err(object_store::Error::NotFound { .. }) => {
                assert!(!src_exists);
                // Both operations retire the destination even when the source is absent.
                if flush.was_client {
                    self.note_client_paths(
                        &flush,
                        step,
                        step,
                        !self.spawned.is_empty(),
                        [from, to],
                        true,
                    );
                } else if let Some(content) = self.model.current(to) {
                    self.allow_uncached(step, |read| read.file == to);
                    self.disruptions.push((step, Some(content)));
                }
                self.confirm_mutation(slot, step, &[(from, current[from]), (to, current[to])]);
            }
            Err(other) => panic!("unexpected copy/rename error: {other:?}"),
        }
    }

    fn delete_stream(&mut self, step: usize, process: usize, files: &[usize]) {
        let slot = self.slot(process);
        let Some(flush) = self.begin_flush_with(slot, false) else {
            return;
        };
        let targets: Vec<usize> = if files.is_empty() {
            vec![0]
        } else {
            files.iter().map(|f| f % Model::FILES).collect()
        };
        let cache = &self.process(slot).unwrap().cache;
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
            drop(self.model.write(file, step, None));
            floors.push((file, step));
        }
        self.record_mutation_outcome(flush, step, &floors);
    }

    fn put_multipart(&mut self, step: usize, process: usize, file: usize, size: u64, abort: bool) {
        let slot = self.slot(process);
        let file = file % Model::FILES;
        let size = size.min(Self::MOST_FILE_BYTES);
        let Some(flush) = self.begin_flush_with(slot, false) else {
            return;
        };
        let cache = self.process(slot).unwrap().cache.clone();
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
        self.record_mutation_outcome(flush, step, &[(file, step)]);
    }
}
