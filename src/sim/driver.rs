//! Cooperative zero-thread `IoDriver` executing simulated async chunk reads and writes
//! with configurable completion ordering and fault injection.

use std::collections::VecDeque;
use std::sync::Arc;

use super::SimCore;
use super::faults::{ChunkReadFault, ChunkWriteFault};
use crate::io::backend_loop::{CompletionEvent, IoDriver, SubmissionEntry};
use crate::io::error::{Error, Result};
use crate::io::file_system::SimOpenFile;
use crate::io::io_task::{FilePosition, WorkerRequest};
use crate::io::sync::mpsc;

pub(crate) struct SimDriver {
    core: Arc<SimCore>,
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
    pub(crate) fn new(core: Arc<SimCore>, files: Vec<SimOpenFile>, queue_depth: usize) -> Self {
        Self {
            core,
            files,
            queue_depth,
            inflight: Vec::new(),
            completions: VecDeque::new(),
        }
    }

    pub(crate) fn inflight_seqs(&self) -> Vec<u64> {
        self.inflight.iter().map(|op| op.submission_seq).collect()
    }

    /// Executes the single in-flight operation at `index` and queues its completion event.
    pub(crate) fn execute_at(&mut self, index: usize) -> bool {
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

    /// Discards all unexecuted operations and returns their `user_data` tags ordered by
    /// `submission_seq` so `BackendLoop::abort_all` fails in-flight requests deterministically.
    pub(crate) fn discard_all(&mut self) -> Vec<u64> {
        self.completions.clear();
        let mut ops = std::mem::take(&mut self.inflight);
        ops.sort_unstable_by_key(|op| op.submission_seq);
        ops.into_iter().map(|op| op.entry.user_data()).collect()
    }

    fn complete_op(&self, entry: &SubmissionEntry) -> i32 {
        let file = &self.files[entry.position().file() as usize];
        if let Err(err) = file.check_active() {
            return CompletionEvent::encode_io_result(Err(err));
        }
        match *entry {
            SubmissionEntry::Read { buf_len, .. } => {
                let max_bytes = match self.core.faults().take_chunk_read() {
                    Some(ChunkReadFault::Error(kind)) => {
                        return -CompletionEvent::raw_os_error(kind);
                    }
                    Some(ChunkReadFault::ShortRead(max_bytes)) => max_bytes,
                    None => buf_len as usize,
                };
                // SAFETY: `BackendLoop` owns the read buffer until this completion is reaped.
                let done = unsafe { entry.execute_in_memory(file, Some(max_bytes)) };
                if let Ok(n) = done {
                    self.core.faults().record_chunk_read(n);
                }
                CompletionEvent::encode_io_result(done)
            }
            SubmissionEntry::Write {
                buf_ptr,
                buf_len,
                at,
                ..
            } => {
                let done = match self.core.faults().take_chunk_write() {
                    Some(ChunkWriteFault::Error(kind)) => {
                        return -CompletionEvent::raw_os_error(kind);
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
                if let Ok(n) = done {
                    self.core.faults().record_chunk_write(n);
                }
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
            self.core.reserve_submission_seqs(1)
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

    fn wait_for_progress(&mut self, _request_rx: Option<&mpsc::Receiver<WorkerRequest>>) {
        let _ = self.execute_at(0);
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::num::NonZeroU32;
    use std::path::Path;
    use std::sync::Arc;

    use super::*;
    use crate::io::aligned_buf::AlignedBuf;
    use crate::io::backend_loop::BackendLoop;
    use crate::io::file_system::FileSystem;
    use crate::io::io_task::{FileWriteTask, PageWrite};
    use crate::io::io_worker::IoWorker;
    use crate::sim::Simulation;
    use crate::{PAGE_SIZE, PAGE_SIZE_NZ_U32, PAGE_SIZE_U32, PAGE_SIZE_U64};

    fn page(offset: u64) -> PageWrite {
        PageWrite {
            buf: AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
            at: FilePosition::new(0, offset),
        }
    }

    #[test]
    fn drop_reaps_ready_writes_and_discards_unexecuted_writes() {
        let sim = Simulation::manual(17);
        let fs = sim.file_system();
        let file = fs.open_cache_file(Path::new("mixed.cache"), false).unwrap();
        let driver = SimDriver::new(Arc::clone(sim.core()), vec![file.into_sim().unwrap()], 3);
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
        use std::task::{Context, Poll, Waker};

        let sim = Simulation::manual(18);
        let fs = sim.file_system();
        let file = fs.open_cache_file(Path::new("queue.cache"), false).unwrap();
        let worker = IoWorker::new(NonZeroU32::MIN, vec![file]).unwrap();
        let mut write = std::pin::pin!(worker.write(vec![page(0), page(PAGE_SIZE_U64)]).unwrap());
        let mut cx = Context::from_waker(Waker::noop());
        let _ = format!("{sim:?}");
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
        let fs = FileSystem::from_sim(Arc::clone(sim.core().disk_arc()), Arc::clone(sim.core()));
        let file = fs
            .open_cache_file(Path::new("driver.cache"), true)
            .unwrap()
            .into_sim()
            .unwrap();
        let mut driver = SimDriver::new(Arc::clone(sim.core()), vec![file], 4);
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
        driver.wait_for_progress(None);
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

        // Capped short read + injected EIO + `discard_all` ordering.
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
        assert_eq!(driver.discard_all(), vec![30, 31]);
    }
}
