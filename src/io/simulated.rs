//! An operation reaches the disk only when it completes, so reads see writes in completion order.

use std::collections::VecDeque;

use shuttle::rand::Rng;
use shuttle::rand::thread_rng;

use crate::io::backend_loop::BackendLoop;
use crate::io::backend_loop::CompletionEvent;
use crate::io::backend_loop::IoDriver;
use crate::io::backend_loop::SubmissionEntry;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::file_system::OpenFile;
use crate::io::io_task::FilePosition;
use crate::io::io_task::WorkerRequest;
use crate::io::sync::mpsc;

const MAX_WAITS: u32 = 8;

pub(crate) struct SimulatedDriver {
    files: Vec<OpenFile>,
    queue_depth: usize,
    inflight: Vec<InflightOp>,
    completions: VecDeque<CompletionEvent>,
}

struct InflightOp {
    entry: SubmissionEntry,
    waits_left: u32,
}

impl IoDriver for SimulatedDriver {
    fn available_submission_slots(&mut self) -> usize {
        self.queue_depth - self.inflight.len()
    }

    fn is_direct_io(&self, file_index: u32) -> bool {
        self.files
            .get(file_index as usize)
            .is_some_and(OpenFile::is_direct_io)
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        self.file(entry.position())?;
        let waits_left = thread_rng().gen_range(0..=MAX_WAITS);
        self.inflight.push(InflightOp { entry, waits_left });
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        Ok(())
    }

    fn unsubmitted(&mut self) -> usize {
        0
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        self.completions.pop_front()
    }

    fn wait_for_progress(
        &mut self,
        _request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
    ) -> Result<()> {
        shuttle::thread::yield_now();
        let files = &self.files;
        let completions = &mut self.completions;
        self.inflight.retain_mut(|inflight| {
            if inflight.waits_left > 0 {
                inflight.waits_left -= 1;
                return true;
            }
            let file = &files[inflight.entry.position().file() as usize];
            // SAFETY: `BackendLoop` keeps the buffer alive and untouched until this completes.
            let done = unsafe { inflight.entry.execute_in_memory(file, None) };
            completions.push_back(CompletionEvent {
                user_data: inflight.entry.user_data(),
                result: CompletionEvent::encode_io_result(done),
            });
            false
        });
        Ok(())
    }
}

impl SimulatedDriver {
    fn file(&self, at: FilePosition) -> Result<&OpenFile> {
        self.files
            .get(at.file() as usize)
            .ok_or(Error::InvalidArgument(
                "an I/O names a file the worker hasn't",
            ))
    }
}

/// Files are read and written on the simulated disk at the scheduled completion.
pub(crate) fn new_backend(
    files: Vec<OpenFile>,
    queue_depth: u32,
    rx: mpsc::Receiver<WorkerRequest>,
) -> Result<BackendLoop<SimulatedDriver>> {
    let queue_depth = queue_depth as usize;
    let driver = SimulatedDriver {
        files,
        queue_depth,
        inflight: Vec::new(),
        completions: VecDeque::new(),
    };
    Ok(BackendLoop::new(queue_depth, rx, driver))
}
