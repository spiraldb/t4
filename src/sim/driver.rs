//! Cooperative zero-thread `IoDriver` executing simulated async chunk reads and writes
//! with configurable completion ordering and fault injection.

use std::collections::VecDeque;
use std::mem::MaybeUninit;
use std::sync::Arc;

use super::SimCore;
use super::disk::SimOpenFile;
use super::faults::{ChunkReadFault, FaultQueue};
use crate::io::common::{CompletionEvent, IoDriver, SubmissionEntry};
use crate::io::error::{Error, Result};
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
    op: SimOp,
    user_data: u64,
}

enum SimOp {
    Read {
        buf_ptr: *mut u8,
        buf_len: u32,
        at: FilePosition,
    },
    Write {
        buf_ptr: *const u8,
        buf_len: u32,
        at: FilePosition,
    },
}

// SAFETY: `SimDriver` is owned behind a mutex inside `SimCore`, and `BackendLoop` keeps
// all read/write buffers alive until their completion events are reaped or aborted.
unsafe impl Send for SimOp {}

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
        let result = op.op.complete(&self.core, &self.files);
        self.completions.push_back(CompletionEvent {
            user_data: op.user_data,
            result,
        });
        true
    }

    /// Discards all unexecuted operations (used on process crash or abrupt teardown).
    pub(crate) fn discard_all(&mut self) -> usize {
        let count = self.inflight.len();
        self.inflight.clear();
        self.completions.clear();
        count
    }

    fn file(&self, at: FilePosition) -> Result<&SimOpenFile> {
        self.files
            .get(at.file() as usize)
            .ok_or(Error::InvalidArgument(
                "an I/O names a file the worker hasn't",
            ))
    }
}

impl SimOp {
    fn complete(&self, core: &SimCore, files: &[SimOpenFile]) -> i32 {
        match *self {
            Self::Read {
                buf_ptr,
                buf_len,
                at,
            } => {
                let fault = core.take_chunk_read_fault();
                match fault {
                    Some(ChunkReadFault::Error(kind)) => {
                        core.record_chunk_read(0);
                        -FaultQueue::raw_os_error(kind)
                    }
                    Some(ChunkReadFault::ShortRead(max_bytes)) => {
                        // SAFETY: `BackendLoop` owns the read buffer until this completion is reaped.
                        let buf = unsafe {
                            std::slice::from_raw_parts_mut(
                                buf_ptr.cast::<MaybeUninit<u8>>(),
                                buf_len as usize,
                            )
                        };
                        match files[at.file() as usize].read_at_uninit_capped(
                            buf,
                            at.offset(),
                            max_bytes,
                        ) {
                            Ok(n) => {
                                core.record_chunk_read(n);
                                n as i32
                            }
                            Err(err) => -err
                                .raw_os_error()
                                .unwrap_or_else(|| FaultQueue::raw_os_error(err.kind())),
                        }
                    }
                    None => {
                        // SAFETY: `BackendLoop` owns the read buffer until this completion is reaped.
                        let buf = unsafe {
                            std::slice::from_raw_parts_mut(
                                buf_ptr.cast::<MaybeUninit<u8>>(),
                                buf_len as usize,
                            )
                        };
                        match files[at.file() as usize].read_at_uninit_capped(
                            buf,
                            at.offset(),
                            buf_len as usize,
                        ) {
                            Ok(n) => {
                                core.record_chunk_read(n);
                                n as i32
                            }
                            Err(err) => -err
                                .raw_os_error()
                                .unwrap_or_else(|| FaultQueue::raw_os_error(err.kind())),
                        }
                    }
                }
            }
            Self::Write {
                buf_ptr,
                buf_len,
                at,
            } => {
                if let Some(kind) = core.take_chunk_write_fault() {
                    core.record_chunk_write(0);
                    return -FaultQueue::raw_os_error(kind);
                }
                // SAFETY: `BackendLoop` owns the write buffer until this completion is reaped.
                let bytes = unsafe { std::slice::from_raw_parts(buf_ptr, buf_len as usize) };
                match files[at.file() as usize].write_at(bytes, at.offset()) {
                    Ok(n) => {
                        core.record_chunk_write(n);
                        n as i32
                    }
                    Err(err) => -err
                        .raw_os_error()
                        .unwrap_or_else(|| FaultQueue::raw_os_error(err.kind())),
                }
            }
        }
    }
}

impl IoDriver for SimDriver {
    fn available_submission_slots(&mut self) -> usize {
        self.queue_depth.saturating_sub(self.inflight.len())
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        self.push_with_seq(entry, 0)
    }

    fn push_with_seq(&mut self, entry: SubmissionEntry, submission_seq: u64) -> Result<()> {
        let (op, user_data) = match entry {
            SubmissionEntry::Read {
                buf_ptr,
                buf_len,
                at,
                user_data,
            } => {
                self.file(at)?;
                (
                    SimOp::Read {
                        buf_ptr,
                        buf_len,
                        at,
                    },
                    user_data,
                )
            }
            SubmissionEntry::Write {
                buf_ptr,
                buf_len,
                at,
                user_data,
            } => {
                self.file(at)?;
                (
                    SimOp::Write {
                        buf_ptr,
                        buf_len,
                        at,
                    },
                    user_data,
                )
            }
        };
        let submission_seq = if submission_seq != 0 {
            submission_seq
        } else {
            self.core.reserve_submission_seqs(1)
        };
        self.inflight.push(SimInflightOp {
            submission_seq,
            op,
            user_data,
        });
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        Ok(())
    }

    /// No OS kernel DMA is ever active on simulated buffers, so `BackendLoop::drop`
    /// never blocks waiting on unexecuted operations.
    fn unsubmitted(&mut self) -> usize {
        usize::MAX
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        self.completions.pop_front()
    }

    fn wait_for_progress(&mut self, _request_rx: &mpsc::Receiver<WorkerRequest>) {
        let _ = self.execute_at(0);
    }
}
