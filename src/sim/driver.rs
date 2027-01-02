//! Cooperative zero-thread `IoDriver` executing simulated async chunk reads and writes
//! with configurable completion ordering and fault injection.

use std::collections::VecDeque;
use std::sync::Arc;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use std::sync::Mutex;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use std::sync::MutexGuard;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use std::sync::PoisonError;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use super::faults::ChunkReadFault;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use super::faults::ChunkWriteFault;
#[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
use super::faults::FaultQueue;
use crate::io::backend_loop::AbortableDriver;
use crate::io::backend_loop::CompletionEvent;
use crate::io::backend_loop::IoDriver;
use crate::io::backend_loop::SubmissionEntry;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::file_system::SimOpenFile;
use crate::io::io_task::FilePosition;
use crate::io::io_task::WorkerRequest;
use crate::io::sync::mpsc;

/// All drivers on one host share a fault queue and a submission sequence.
pub(super) struct SimIoState {
    #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
    faults: Mutex<FaultQueue>,
    next_submission_seq: AtomicU64,
}

impl SimIoState {
    pub(super) fn new() -> Self {
        Self {
            #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
            faults: Mutex::new(FaultQueue::default()),
            next_submission_seq: AtomicU64::new(1),
        }
    }

    pub(super) fn reserve_submission_seqs(&self, count: usize) -> u64 {
        self.next_submission_seq
            .fetch_add(count as u64, Ordering::AcqRel)
    }

    #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
    pub(super) fn faults(&self) -> MutexGuard<'_, FaultQueue> {
        self.faults.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(super) struct SimDriver {
    io: Arc<SimIoState>,
    files: Vec<SimOpenFile>,
    queue_depth: usize,
    inflight: Vec<SimInflightOp>,
    completions: VecDeque<CompletionEvent>,
}

struct SimInflightOp {
    submission_seq: u64,
    entry: SubmissionEntry,
}

impl SimDriver {
    pub(super) fn new(io: Arc<SimIoState>, files: Vec<SimOpenFile>, queue_depth: usize) -> Self {
        Self {
            io,
            files,
            queue_depth,
            inflight: Vec::new(),
            completions: VecDeque::new(),
        }
    }

    pub(super) fn inflight_seqs(&self) -> Vec<u64> {
        self.inflight.iter().map(|op| op.submission_seq).collect()
    }

    /// Executes the single in-flight operation at `index` and queues its completion event.
    pub(super) fn execute_at(&mut self, index: usize) -> bool {
        if index >= self.inflight.len() {
            return false;
        }
        let op = self.inflight.remove(index);
        let result = self.complete_op(&op.entry);
        self.completions.push_back(CompletionEvent {
            user_data: op.entry.user_data(),
            result,
        });
        true
    }

    fn complete_op(&self, entry: &SubmissionEntry) -> i32 {
        let file = &self.files[entry.position().file() as usize];
        if let Err(err) = file.check_active() {
            return CompletionEvent::encode_io_result(Err(err));
        }
        #[cfg(not(any(test, feature = "unstable-sim", feature = "__verify")))]
        // SAFETY: `BackendLoop` owns the buffer until it reaps the completion.
        return CompletionEvent::encode_io_result(unsafe { entry.execute_in_memory(file, None) });

        #[cfg(any(test, feature = "unstable-sim", feature = "__verify"))]
        match *entry {
            SubmissionEntry::Read { buf_len, .. } => {
                let max_bytes = match self.io.faults().take_chunk_read() {
                    Some(ChunkReadFault::Error(kind)) => {
                        return -Error::raw_os_error(kind);
                    }
                    Some(ChunkReadFault::ShortRead(max_bytes)) => max_bytes,
                    None => buf_len as usize,
                };
                // SAFETY: `BackendLoop` owns the read buffer until this completion is reaped.
                let done = unsafe { entry.execute_in_memory(file, Some(max_bytes)) };
                self.io
                    .faults()
                    .record_chunk_read(done.as_ref().copied().unwrap_or(0));
                CompletionEvent::encode_io_result(done)
            }
            SubmissionEntry::Write {
                buf_ptr,
                buf_len,
                at,
                ..
            } => {
                let done = match self.io.faults().take_chunk_write() {
                    Some(ChunkWriteFault::Error(kind)) => {
                        return -Error::raw_os_error(kind);
                    }
                    Some(ChunkWriteFault::ShortWrite(max_bytes)) => {
                        // SAFETY: `BackendLoop` owns the write buffer until this completion is reaped.
                        unsafe {
                            file.write_at_ptr_capped(
                                buf_ptr,
                                buf_len as usize,
                                at.offset(),
                                max_bytes,
                            )
                        }
                    }
                    None => {
                        // SAFETY: `BackendLoop` owns the write buffer until this completion is reaped.
                        unsafe { entry.execute_in_memory(file, None) }
                    }
                };
                self.io
                    .faults()
                    .record_chunk_write(done.as_ref().copied().unwrap_or(0));
                CompletionEvent::encode_io_result(done)
            }
        }
    }

    fn file(&self, at: FilePosition) -> Result<&SimOpenFile> {
        self.files
            .get(at.file() as usize)
            .ok_or(Error::InvalidArgument(
                "an I/O names a file the worker hasn't",
            ))
    }
}

impl AbortableDriver for SimDriver {
    fn discard_all(&mut self) {
        self.completions.clear();
        self.inflight.clear();
    }
}

impl IoDriver for SimDriver {
    fn available_submission_slots(&mut self) -> usize {
        self.queue_depth.saturating_sub(self.inflight.len())
    }

    fn is_direct_io(&self, file_index: u32) -> bool {
        self.files
            .get(file_index as usize)
            .is_some_and(SimOpenFile::is_direct_io)
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        self.push_with_seq(entry, 0)
    }

    fn push_with_seq(&mut self, entry: SubmissionEntry, submission_seq: u64) -> Result<()> {
        self.file(entry.position())?;
        let submission_seq = if submission_seq != 0 {
            submission_seq
        } else {
            self.io.reserve_submission_seqs(1)
        };
        self.inflight.push(SimInflightOp {
            submission_seq,
            entry,
        });
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        Ok(())
    }

    // Only execute_at takes an operation. All other entries can still be discarded.
    fn unsubmitted(&mut self) -> usize {
        self.inflight.len()
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        self.completions.pop_front()
    }

    fn wait_for_progress(
        &mut self,
        _request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
    ) -> Result<()> {
        let _ = self.execute_at(0);
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    not(feature = "shuttle"),
    expect(
        clippy::cast_possible_truncation,
        reason = "The test fixtures use bounded ranges and low bytes for data patterns."
    )
)]
mod tests {
    use std::io;
    use std::num::NonZeroU32;
    use std::path::Path;
    use std::sync::Arc;

    use futures_util::FutureExt;

    use super::*;
    use crate::PAGE_SIZE;
    use crate::PAGE_SIZE_NZ_U32;
    use crate::PAGE_SIZE_U32;
    use crate::PAGE_SIZE_U64;
    use crate::io::aligned_buf::AlignedBuf;
    use crate::io::backend_loop::BackendLoop;
    use crate::io::io_task::FileWriteTask;
    use crate::io::io_task::PageWrite;
    use crate::io::io_worker::IoWorker;
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;
    use crate::sim::Simulation;

    fn page(offset: u64) -> PageWrite {
        PageWrite {
            buf: AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
            at: FilePosition::new(0, offset),
        }
    }

    #[test]
    fn worker_registration_checks_each_host_and_process_epoch() {
        TestSchedule::once(|| {
            let sim = Simulation::manual(17);
            let other = Simulation::manual(17);
            let open = |sim: &Simulation| {
                sim.file_system()
                    .open_cache_file(Path::new("epoch"), false)
                    .unwrap()
            };
            let depth = NonZeroU32::MIN;
            assert!(matches!(
                IoWorker::new(depth, vec![open(&sim), open(&other)]),
                Err(Error::Io(err)) if err.kind() == io::ErrorKind::InvalidInput
            ));
            for crash in [Simulation::crash_process, Simulation::reboot_host] {
                let stale = open(&sim);
                let second = open(&sim);
                crash(&sim);
                for files in [vec![stale], vec![open(&sim), second]] {
                    assert!(matches!(
                        IoWorker::new(depth, files),
                        Err(Error::Io(err)) if err.kind() == io::ErrorKind::Interrupted
                    ));
                }
                assert!(sim.core().snapshot_workers().is_empty());
                let worker = IoWorker::new(depth, vec![open(&sim), open(&sim)]).unwrap();
                assert_eq!(sim.core().snapshot_workers().len(), 1);
                drop(worker);
            }
        });
    }

    #[test]
    fn failed_reads_count_one_attempt_and_no_bytes() {
        TestSchedule::once(|| {
            let sim = Simulation::new(72);
            let file = sim
                .file_system()
                .open_cache_file(Path::new("failed"), true)
                .unwrap();
            let worker = IoWorker::new(NonZeroU32::MIN, vec![file]).unwrap();
            sim.fail_next_chunk_read(io::ErrorKind::PermissionDenied);
            for (offset, kind) in [
                (0, io::ErrorKind::PermissionDenied),
                (1, io::ErrorKind::InvalidInput),
            ] {
                let before = sim.io_stats();
                let buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
                let task = worker.read_at(buf, FilePosition::new(0, offset)).unwrap();
                assert!(matches!(task.now_or_never(), Some(Err(Error::Io(e))) if e.kind() == kind));
                assert_eq!(sim.io_stats().chunk_reads(), before.chunk_reads() + 1);
                assert_eq!(sim.io_stats().bytes_read(), before.bytes_read());
            }
        });
    }

    #[test]
    fn last_handle_drains_only_its_worker_across_short_transfers() {
        TestSchedule::once(|| {
            for stepped in [false, true] {
                for sim in [Simulation::new(23), Simulation::manual(23)] {
                    let open = |path: &str| {
                        let file = sim
                            .file_system()
                            .open_cache_file(Path::new(path), false)
                            .unwrap();
                        IoWorker::new(NonZeroU32::MIN, vec![file]).unwrap()
                    };
                    let worker = open("drain");
                    let last = worker.clone();
                    sim.short_write_next_chunk(37);
                    sim.short_read_next_chunk(53);
                    let mut data = page(0);
                    data.buf.as_mut_slice().fill(0x42);
                    let write = worker.write(vec![data]).unwrap();
                    let read = worker
                        .read_at(page(0).buf, FilePosition::new(0, 0))
                        .unwrap();
                    drop(worker);
                    assert_eq!(sim.pending_io_count(), 2);
                    if stepped {
                        assert!(sim.step());
                    }
                    let other = open("other");
                    drop(other.write(vec![page(0)]).unwrap());
                    drop(last);
                    assert_eq!(sim.pending_io_count(), 1);
                    write.now_or_never().unwrap().unwrap();
                    let (buf, len) = read.now_or_never().unwrap().unwrap();
                    assert_eq!(len, PAGE_SIZE);
                    assert_eq!(buf.as_slice(), &[0x42; PAGE_SIZE]);
                    assert_eq!(sim.read_file("other").unwrap().len(), 0);
                    drop(other);
                    assert_eq!(sim.pending_io_count(), 0);
                    assert_eq!(sim.read_file("other").unwrap().len(), PAGE_SIZE);
                }
            }
        });
    }

    #[test]
    fn drop_and_a_concurrent_step_preserve_lifo_order() {
        TestSchedule::check(|| {
            let sim = Simulation::manual(67);
            sim.set_completion_order(crate::sim::IoCompletionOrder::Lifo);
            let file = sim
                .file_system()
                .open_cache_file(Path::new("race"), false)
                .unwrap();
            let worker = IoWorker::new(NonZeroU32::new(2).unwrap(), vec![file]).unwrap();
            let writes = [1, 2].map(|byte| {
                let mut data = page(0);
                data.buf.as_mut_slice().fill(byte);
                worker.write(vec![data]).unwrap()
            });
            let stepper = sim.clone();
            let step = thread::spawn(move || stepper.step());
            drop(worker);
            step.join().unwrap();
            for write in writes {
                write.now_or_never().unwrap().unwrap();
            }
            assert_eq!(sim.io_stats().chunk_writes(), 2);
            assert_eq!(sim.read_file("race").unwrap(), vec![1; PAGE_SIZE]);
        });
    }

    #[test]
    fn checked_out_worker_drains_on_return_unless_the_process_died() {
        TestSchedule::once(|| {
            for crash in [
                None,
                Some(Simulation::crash_process as fn(&Simulation)),
                Some(Simulation::reboot_host),
            ] {
                for drop_first in [false, true] {
                    let sim = Simulation::manual(72);
                    let file = sim
                        .file_system()
                        .open_cache_file(Path::new("busy"), false)
                        .unwrap();
                    let worker = IoWorker::new(NonZeroU32::MIN, vec![file]).unwrap();
                    let write = worker.write(vec![page(0)]).unwrap();
                    let read = worker
                        .read_at(page(0).buf, FilePosition::new(0, 0))
                        .unwrap();
                    let slot = sim.core().snapshot_workers().pop().unwrap();
                    slot.intake();
                    let backend = slot.slot.checkout().unwrap();
                    if drop_first {
                        drop(worker);
                        if let Some(crash) = crash {
                            crash(&sim);
                        }
                    } else {
                        if let Some(crash) = crash {
                            crash(&sim);
                        }
                        drop(worker);
                    }
                    slot.slot.checkin(backend);
                    let write = write.now_or_never().unwrap();
                    let read = read.now_or_never().unwrap();
                    if crash.is_some() {
                        for err in [write.unwrap_err(), read.unwrap_err()] {
                            assert!(
                                matches!(err, Error::Io(err) if err.kind() == io::ErrorKind::BrokenPipe && err.to_string() == "simulated process crashed")
                            );
                        }
                        assert_eq!(sim.io_stats().chunk_writes(), 0);
                    } else {
                        write.unwrap();
                        assert_eq!(read.unwrap().1, PAGE_SIZE);
                    }
                    assert_eq!(sim.pending_io_count(), 0);
                }
            }
        });
    }

    #[test]
    fn drop_reaps_ready_writes_and_discards_unexecuted_writes() {
        let sim = Simulation::manual(17);
        let fs = sim.file_system();
        let file = fs.open_cache_file(Path::new("mixed.cache"), false).unwrap();
        let driver = SimDriver::new(
            Arc::clone(&sim.core().io),
            vec![file.into_sim().unwrap()],
            3,
        );
        let (tx, rx) = mpsc::channel();
        let mut backend = BackendLoop::new(3, rx, driver);
        assert_eq!(backend.driver_mut().unsubmitted(), 0);
        let pending = FileWriteTask::submit(
            &tx,
            None,
            vec![page(PAGE_SIZE_U64), page(2 * PAGE_SIZE_U64)],
        )
        .unwrap();
        let ready = FileWriteTask::submit(&tx, None, vec![page(0)]).unwrap();
        let mut deferred = Vec::new();
        assert_eq!(backend.intake_submissions(&mut deferred), 3);
        assert!(deferred.is_empty());
        assert_eq!(backend.driver_mut().unsubmitted(), 3);
        assert!(backend.driver_mut().execute_at(2));
        assert_eq!(backend.driver_mut().unsubmitted(), 2);

        drop(backend);
        pollster::block_on(ready).unwrap();
        assert!(pollster::block_on(pending).is_err());
        assert_eq!(sim.io_stats().chunk_writes(), 1);
        assert_eq!(sim.read_file("mixed.cache").unwrap().len(), PAGE_SIZE);
    }

    #[test]
    fn inspection_does_not_deliver_a_queued_rejection() {
        use std::future::Future;
        use std::task::Context;
        use std::task::Poll;
        use std::task::Waker;

        let sim = Simulation::manual(18);
        let fs = sim.file_system();
        let file = fs.open_cache_file(Path::new("queue.cache"), false).unwrap();
        let worker = IoWorker::new(NonZeroU32::MIN, vec![file]).unwrap();
        let mut write = std::pin::pin!(worker.write(vec![page(0), page(PAGE_SIZE_U64)]).unwrap());
        let mut cx = Context::from_waker(Waker::noop());
        drop(format!("{sim:?}"));
        assert_eq!(sim.pending_io_count(), 2);
        assert!(sim.has_pending_work());
        assert!(write.as_mut().poll(&mut cx).is_pending());
        assert!(sim.step());
        assert!(matches!(write.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
        assert_eq!(sim.pending_io_count(), 0);
        assert!(!sim.has_pending_work());
    }

    #[test]
    fn raw_pointer_writes_short_transfers_sparse_reads_and_discard_are_sound() {
        let sim = Simulation::manual(31);
        let fs = sim.file_system();
        let file = fs
            .open_cache_file(Path::new("driver.cache"), true)
            .unwrap()
            .into_sim()
            .unwrap();
        let mut driver = SimDriver::new(Arc::clone(&sim.core().io), vec![file], 4);
        assert!(driver.is_direct_io(0));
        assert!(!driver.is_direct_io(9));
        assert_eq!(driver.available_submission_slots(), 4);

        let two_pages = NonZeroU32::new(2 * PAGE_SIZE_U32).unwrap();
        let mut write_full = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        write_full.as_mut_slice().fill(0xA5);
        let mut write_short = AlignedBuf::new_zeroed(two_pages).unwrap();
        write_short.as_mut_slice()[..PAGE_SIZE].fill(0x3C);
        write_short.as_mut_slice()[PAGE_SIZE..].fill(0x7E);

        // Full write at page 2 (leaving pages 0..2 sparse) and short write at page 0.
        driver
            .push(SubmissionEntry::Write {
                buf_ptr: write_full.as_ptr(),
                buf_len: write_full.len_u32(),
                at: FilePosition::new(0, 2 * PAGE_SIZE_U64),
                user_data: 10,
            })
            .unwrap();
        driver
            .push(SubmissionEntry::Write {
                buf_ptr: write_short.as_ptr(),
                buf_len: write_short.len_u32(),
                at: FilePosition::new(0, 0),
                user_data: 11,
            })
            .unwrap();
        assert_eq!(driver.available_submission_slots(), 2);

        // Complete out-of-order: index 1 with a 1-page short write fault, then index 0 full write.
        sim.short_write_next_chunk(PAGE_SIZE);
        assert!(driver.execute_at(1));
        assert!(driver.execute_at(0));
        assert!(!driver.execute_at(0));

        let c0 = driver.pop_completion().unwrap();
        assert_eq!((c0.user_data, c0.result as usize), (11, PAGE_SIZE));
        let c1 = driver.pop_completion().unwrap();
        assert_eq!((c1.user_data, c1.result as usize), (10, PAGE_SIZE));
        assert!(driver.pop_completion().is_none());

        // Read 3 pages (`0..3*PAGE_SIZE`): page 0 written (`0x3C`), page 1 sparse hole (`0x00`),
        // page 2 written (`0xA5`). Pre-fill destination with `0xFF` to verify sparse zeroing.
        let three_pages = NonZeroU32::new(3 * PAGE_SIZE_U32).unwrap();
        let mut read_buf = AlignedBuf::new_zeroed(three_pages).unwrap();
        read_buf.as_mut_slice().fill(0xFF);
        driver
            .push(SubmissionEntry::Read {
                buf_ptr: read_buf.as_mut_ptr(),
                buf_len: read_buf.len_u32(),
                at: FilePosition::new(0, 0),
                user_data: 20,
            })
            .unwrap();
        driver.wait_for_progress(None).unwrap();
        let c_read = driver.pop_completion().unwrap();
        assert_eq!(
            (c_read.user_data, c_read.result as usize),
            (20, 3 * PAGE_SIZE)
        );
        assert!(read_buf.as_slice()[..PAGE_SIZE].iter().all(|&b| b == 0x3C));
        assert!(
            read_buf.as_slice()[PAGE_SIZE..2 * PAGE_SIZE]
                .iter()
                .all(|&b| b == 0x00)
        );
        assert!(
            read_buf.as_slice()[2 * PAGE_SIZE..]
                .iter()
                .all(|&b| b == 0xA5)
        );

        // Capped short read + injected EIO + `discard_all`.
        let mut short_read_buf = AlignedBuf::new_zeroed(two_pages).unwrap();
        short_read_buf.as_mut_slice().fill(0xEE);
        sim.short_read_next_chunk(PAGE_SIZE);
        driver
            .push(SubmissionEntry::Read {
                buf_ptr: short_read_buf.as_mut_ptr(),
                buf_len: short_read_buf.len_u32(),
                at: FilePosition::new(0, PAGE_SIZE_U64),
                user_data: 21,
            })
            .unwrap();
        assert!(driver.execute_at(0));
        let c_short = driver.pop_completion().unwrap();
        assert_eq!(
            (c_short.user_data, c_short.result as usize),
            (21, PAGE_SIZE)
        );
        assert!(
            short_read_buf.as_slice()[..PAGE_SIZE]
                .iter()
                .all(|&b| b == 0x00)
        );
        assert!(
            short_read_buf.as_slice()[PAGE_SIZE..]
                .iter()
                .all(|&b| b == 0xEE)
        );

        sim.fail_next_chunk_read(io::ErrorKind::Other);
        driver
            .push(SubmissionEntry::Read {
                buf_ptr: short_read_buf.as_mut_ptr(),
                buf_len: PAGE_SIZE_U32,
                at: FilePosition::new(0, 0),
                user_data: 22,
            })
            .unwrap();
        assert!(driver.execute_at(0));
        assert!(driver.pop_completion().unwrap().result < 0);

        driver
            .push_with_seq(
                SubmissionEntry::Write {
                    buf_ptr: write_full.as_ptr(),
                    buf_len: write_full.len_u32(),
                    at: FilePosition::new(0, 0),
                    user_data: 31,
                },
                9,
            )
            .unwrap();
        driver
            .push_with_seq(
                SubmissionEntry::Write {
                    buf_ptr: write_full.as_ptr(),
                    buf_len: write_full.len_u32(),
                    at: FilePosition::new(0, 0),
                    user_data: 30,
                },
                4,
            )
            .unwrap();
        assert!(driver.execute_at(0));
        driver.discard_all();
        assert!(driver.pop_completion().is_none());
        assert!(!driver.execute_at(0));
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn unaligned_direct_io_short_read_returns_eof_instead_of_einval() {
        use pollster::block_on;

        let sim = Simulation::new(42);
        let fs = sim.file_system();

        // 1. 137-byte direct-I/O file read with 4096-byte page returns 137 bytes / UnexpectedEof.
        let short_path = Path::new("cr-d-42-direct-137");
        drop(
            fs.write_and_open_read_append(short_path, &[0x5a; 137])
                .unwrap(),
        );
        let short_file = fs.open_cache_file(short_path, true).unwrap();

        // 2. 4233-byte (4096 + 137) direct-I/O file read with 8192-byte buffer resumes the
        //    first aligned page and stops cleanly after the 137-byte unaligned tail.
        let tail_path = Path::new("cr-d-42-direct-4233");
        let tail_expected: Vec<u8> = (0..(PAGE_SIZE + 137)).map(|i| (i % 251) as u8).collect();
        drop(
            fs.write_and_open_read_append(tail_path, &tail_expected)
                .unwrap(),
        );
        let tail_file = fs.open_cache_file(tail_path, true).unwrap();

        let worker =
            IoWorker::new(NonZeroU32::new(2).unwrap(), vec![short_file, tail_file]).unwrap();

        let buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let (read_buf, n) = block_on(worker.read_at(buf, FilePosition::new(0, 0)).unwrap())
            .expect("direct read at unaligned EOF must return byte count, not EINVAL");
        assert_eq!(n, 137);
        assert_eq!(&read_buf.as_slice()[..137], &[0x5a; 137]);

        let exact_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let err = block_on(worker.read_exact_at(exact_buf, FilePosition::new(0, 0))).unwrap_err();
        assert!(
            matches!(&err, Error::Io(io_err) if io_err.kind() == io::ErrorKind::UnexpectedEof),
            "expected UnexpectedEof, got {err:?}"
        );

        let two_pages = NonZeroU32::new(2 * PAGE_SIZE as u32).unwrap();
        let multi_buf = AlignedBuf::new_zeroed(two_pages).unwrap();
        let (multi_buf, multi_n) =
            block_on(worker.read_at(multi_buf, FilePosition::new(1, 0)).unwrap()).unwrap();
        assert_eq!(multi_n, PAGE_SIZE + 137);
        assert_eq!(&multi_buf.as_slice()[..multi_n], tail_expected.as_slice());
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn short_transfers_respect_buffered_vs_direct_io_file_mode() {
        use pollster::block_on;

        let sim = Simulation::new(60);
        let fs = sim.file_system();
        let buffered_path = Path::new("cr-d-60-buffered");
        drop(
            fs.write_and_open_read_append(buffered_path, &[0x5a; PAGE_SIZE])
                .unwrap(),
        );
        let buffered = fs.open_cache_file(buffered_path, false).unwrap();
        let direct_path = Path::new("cr-d-60-direct");
        let direct = fs.open_cache_file(direct_path, true).unwrap();
        let worker = IoWorker::new(NonZeroU32::new(2).unwrap(), vec![buffered, direct]).unwrap();

        // 1. A positive unaligned short read on a buffered (`direct_io = false`) file must
        //    resubmit and finish reading the remaining bytes instead of returning `UnexpectedEof`.
        sim.short_read_next_chunk(137);
        let buf = block_on(worker.read_exact_at(
            AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
            FilePosition::new(0, 0),
        ))
        .expect("buffered short read must resume to full 4 KiB page");
        assert_eq!(buf.as_slice(), &[0x5a; PAGE_SIZE]);

        // 2. A positive unaligned short write on a direct (`direct_io = true`) file cannot
        //    resubmit an unaligned tail under `O_DIRECT` and must fail with `WriteZero` rather
        //    than submitting an invalid unaligned SQE (`EINVAL`).
        sim.short_write_next_chunk(137);
        let mut page = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        page.as_mut_slice().fill(0x42);
        let err = block_on(
            worker
                .write(vec![PageWrite {
                    buf: page,
                    at: FilePosition::new(1, PAGE_SIZE as u64),
                }])
                .unwrap(),
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::Io(io_err) if io_err.kind() == io::ErrorKind::WriteZero),
            "expected WriteZero on unaligned O_DIRECT short write, got {err:?}"
        );
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn miri_simulated_cache_unaligned_disk_read_and_partial_failure() {
        use bytes::Bytes;
        use pollster::block_on;

        use crate::RemoteByteStream;
        use crate::RemoteCache;
        use crate::RemoteFile;
        use crate::RemoteResult;
        use crate::RemoteStorage;
        use crate::cache::policy::Admit;
        use crate::cache::policy::FixedPlacementPolicy;

        struct Offline;

        #[async_trait::async_trait]
        impl RemoteStorage for Offline {
            async fn get(
                &self,
                _: &str,
                _: Option<&str>,
                _: std::ops::Range<u64>,
            ) -> RemoteResult<RemoteByteStream> {
                Err(io::Error::from(io::ErrorKind::NotConnected).into())
            }
        }

        let sim = Simulation::manual(73);
        let build = || {
            RemoteCache::builder(Arc::new(Offline))
                .with_memory_capacity(1 << 20)
                .with_disk_file("miri.cache", 2 << 20)
                .with_log_file("miri.log")
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };
        let mut data = vec![0x3c; 2 * PAGE_SIZE];
        data[137] = 0x11;
        data[PAGE_SIZE..].fill(0xa5);
        let data = Bytes::from(data);
        let range = 137..PAGE_SIZE_U64 + 29;
        let check_hit = |file: &RemoteFile| {
            let before = sim.io_stats().bytes_read();
            let bytes = block_on(file.read(range.clone(), None)).unwrap();
            assert_eq!(sim.io_stats().bytes_read() - before, 2 * PAGE_SIZE_U64);
            assert_eq!(bytes.as_ptr() as usize % PAGE_SIZE, 137);
            assert_eq!(bytes, data[137..PAGE_SIZE + 29]);
        };

        let cache = build();
        let file = block_on(cache.admit_committed("a", "v1", [data.clone()]));
        assert!(sim.run_until_idle() > 0);
        sim.set_manual_stepping(false);
        check_hit(&file);

        drop(file);
        block_on(cache.shutdown()).unwrap();
        drop(cache);

        let warm = build();
        let file = warm.open("a", "v1", data.len() as u64);
        check_hit(&file);

        // A failed second page must discard the partial output and fall back to the offline source.
        let before = sim.io_stats();
        sim.short_read_next_chunk(PAGE_SIZE);
        sim.fail_next_chunk_read(io::ErrorKind::Other);
        let error = block_on(file.read(range, None)).unwrap_err();
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::NotConnected
        );
        assert_eq!(
            sim.io_stats().bytes_read() - before.bytes_read(),
            PAGE_SIZE_U64
        );
        assert_eq!(sim.io_stats().chunk_reads() - before.chunk_reads(), 2);
        block_on(warm.shutdown()).unwrap();
    }

    #[test]
    fn multi_page_write_reserves_disjoint_submission_sequences_under_lifo() {
        use std::future::Future;
        use std::task::Context;
        use std::task::Poll;
        use std::task::Waker;

        let sim = Simulation::manual(88);
        sim.set_completion_order(crate::sim::IoCompletionOrder::Lifo);
        let fs = sim.file_system();
        let file = fs.open_cache_file(Path::new("seq.cache"), false).unwrap();
        let worker = IoWorker::new(NonZeroU32::new(4).unwrap(), vec![file]).unwrap();

        let mut first = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        first.as_mut_slice().fill(0x11);
        let mut first_b = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        first_b.as_mut_slice().fill(0x22);
        let mut second = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        second.as_mut_slice().fill(0x33);

        // Two-page write reserves seqs `(1, 2)`, so the subsequent single-page write at the
        // overlapping offset `PAGE_SIZE_U64` must receive seq `3 > 2` (completing first under Lifo,
        // leaving `0x22` as the final byte value once seq `2` runs last).
        let mut w1 = std::pin::pin!(
            worker
                .write(vec![
                    PageWrite {
                        buf: first,
                        at: FilePosition::new(0, 0),
                    },
                    PageWrite {
                        buf: first_b,
                        at: FilePosition::new(0, PAGE_SIZE_U64),
                    },
                ])
                .unwrap()
        );
        let mut w2 = std::pin::pin!(
            worker
                .write(vec![PageWrite {
                    buf: second,
                    at: FilePosition::new(0, PAGE_SIZE_U64),
                }])
                .unwrap()
        );
        let mut cx = Context::from_waker(Waker::noop());
        assert!(w1.as_mut().poll(&mut cx).is_pending());
        assert!(w2.as_mut().poll(&mut cx).is_pending());

        // Step 1 under Lifo executes seq 3 (`w2`), completing `w2` while `w1` remains pending.
        assert!(sim.step());
        assert!(matches!(w2.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        assert!(w1.as_mut().poll(&mut cx).is_pending());

        assert_eq!(sim.run_until_idle(), 2);
        assert!(matches!(w1.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        let on_disk = sim.read_file("seq.cache").unwrap();
        assert_eq!(&on_disk[PAGE_SIZE..2 * PAGE_SIZE], &[0x22; PAGE_SIZE]);
    }
}
