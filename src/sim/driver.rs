//! Cooperative zero-thread `IoDriver` executing simulated async chunk reads and writes
//! with configurable completion ordering and fault injection.

use std::collections::VecDeque;
use std::io;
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
        match *entry {
            SubmissionEntry::Read {
                buf_ptr,
                buf_len,
                at,
                ..
            } => {
                if let Err(err) = self.files[at.file() as usize].check_active() {
                    return Self::encode_io_error(&err);
                }
                let fault = self.core.faults().take_chunk_read();
                let max_bytes = match fault {
                    Some(ChunkReadFault::Error(kind)) => return -FaultQueue::raw_os_error(kind),
                    Some(ChunkReadFault::ShortRead(max_bytes)) => max_bytes,
                    None => buf_len as usize,
                };
                // SAFETY: `BackendLoop` owns the read buffer until this completion is reaped.
                let buf = unsafe {
                    std::slice::from_raw_parts_mut(
                        buf_ptr.cast::<MaybeUninit<u8>>(),
                        buf_len as usize,
                    )
                };
                match self.files[at.file() as usize].read_at_uninit_capped(
                    buf,
                    at.offset(),
                    max_bytes,
                ) {
                    Ok(n) => {
                        self.core.faults().record_chunk_read(n);
                        n as i32
                    }
                    Err(err) => Self::encode_io_error(&err),
                }
            }
            SubmissionEntry::Write {
                buf_ptr,
                buf_len,
                at,
                ..
            } => {
                if let Err(err) = self.files[at.file() as usize].check_active() {
                    return Self::encode_io_error(&err);
                }
                let fault = self.core.faults().take_chunk_write();
                if let Some(kind) = fault {
                    return -FaultQueue::raw_os_error(kind);
                }
                // SAFETY: `BackendLoop` owns the write buffer until this completion is reaped.
                let bytes = unsafe { std::slice::from_raw_parts(buf_ptr, buf_len as usize) };
                match self.files[at.file() as usize].write_at(bytes, at.offset()) {
                    Ok(n) => {
                        self.core.faults().record_chunk_write(n);
                        n as i32
                    }
                    Err(err) => Self::encode_io_error(&err),
                }
            }
        }
    }

    fn encode_io_error(err: &io::Error) -> i32 {
        -err.raw_os_error()
            .unwrap_or_else(|| FaultQueue::raw_os_error(err.kind()))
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
