use std::fs::File;
use std::sync::Arc;
use std::thread::JoinHandle;

use crossbeam_channel::{Receiver, Select, Sender, unbounded};

use crate::io::common::{BackendLoop, CompletionEvent, IoDriver, SubmissionEntry};
use crate::io::error::{Error, Result};
use crate::io::file_system::OpenFile;
use crate::io::io_task::{WorkerRequest, worker_disconnected_error};
use crate::io::sync::mpsc;

struct IoJob {
    files: Arc<[File]>,
    entry: SubmissionEntry,
}

unsafe impl Send for IoJob {}

pub(crate) struct GenericIoDriver {
    files: Arc<[File]>,
    queue_size: usize,
    inflight: usize,
    // Before `_pool`, so it drops first: the threads see the channel close before the join.
    job_tx: Sender<IoJob>,
    completion_rx: Receiver<CompletionEvent>,
    _pool: IoThreadPool,
}

impl GenericIoDriver {
    fn new(files: Vec<File>, queue_size: usize) -> Result<Self> {
        let num_threads = std::thread::available_parallelism()
            .map(|n| n.get())?
            .min(queue_size.max(1));
        Self::with_spawner(files, queue_size, num_threads, |work| {
            std::thread::Builder::new()
                .name("t4-io-pool".into())
                .spawn(work)
        })
    }

    fn with_spawner(
        files: Vec<File>,
        queue_size: usize,
        num_threads: usize,
        mut spawn: impl FnMut(Box<dyn FnOnce() + Send>) -> std::io::Result<JoinHandle<()>>,
    ) -> Result<Self> {
        // Declared before `job_tx` so even an unwind drops `job_tx` before joining `pool`.
        let mut pool = IoThreadPool(Vec::with_capacity(num_threads));
        let (job_tx, job_rx) = unbounded::<IoJob>();
        let (completion_tx, completion_rx) = unbounded::<CompletionEvent>();

        for _ in 0..num_threads {
            let job_rx = job_rx.clone();
            let completion_tx = completion_tx.clone();
            match spawn(Box::new(move || worker_loop(job_rx, completion_tx))) {
                Ok(handle) => pool.0.push(handle),
                Err(err) => {
                    drop(job_tx);
                    drop(pool);
                    return Err(Error::Io(err));
                }
            }
        }

        Ok(Self {
            files: files.into(),
            queue_size,
            inflight: 0,
            job_tx,
            completion_rx,
            _pool: pool,
        })
    }
}

/// Joined on drop: a thread holds the files, and their locks, a moment past its last completion.
struct IoThreadPool(Vec<JoinHandle<()>>);

impl Drop for IoThreadPool {
    fn drop(&mut self) {
        for thread in self.0.drain(..) {
            // A panic on a pool thread was reported where it happened.
            let _ = thread.join();
        }
    }
}

impl IoDriver for GenericIoDriver {
    fn available_submission_slots(&mut self) -> usize {
        self.queue_size.saturating_sub(self.inflight)
    }

    fn push(&mut self, entry: SubmissionEntry) -> Result<()> {
        if self.inflight >= self.queue_size {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "submission queue is full",
            )));
        }
        let job = IoJob {
            files: Arc::clone(&self.files),
            entry,
        };
        self.job_tx
            .send(job)
            .map_err(|_| worker_disconnected_error())?;
        self.inflight += 1;
        Ok(())
    }

    fn submit(&mut self) -> Result<()> {
        Ok(())
    }

    fn unsubmitted(&mut self) -> usize {
        0
    }

    fn pop_completion(&mut self) -> Option<CompletionEvent> {
        match self.completion_rx.try_recv() {
            Ok(event) => {
                self.inflight = self.inflight.saturating_sub(1);
                Some(event)
            }
            Err(_) => None,
        }
    }

    fn wait_for_progress(&mut self, request_rx: Option<&mpsc::Receiver<WorkerRequest>>) {
        let mut sel = Select::new();
        if let Some(rx) = request_rx {
            sel.recv(rx);
        }
        sel.recv(&self.completion_rx);
        sel.ready();
    }
}

fn worker_loop(job_rx: Receiver<IoJob>, completion_tx: Sender<CompletionEvent>) {
    while let Ok(job) = job_rx.recv() {
        if completion_tx.send(job.entry.execute(&job.files)).is_err() {
            return;
        }
    }
}

pub(crate) fn new_backend(
    files: Vec<OpenFile>,
    queue_depth: u32,
    rx: mpsc::Receiver<WorkerRequest>,
) -> Result<BackendLoop<GenericIoDriver>> {
    let queue_depth = queue_depth as usize;
    let driver = GenericIoDriver::new(files.into_iter().map(File::from).collect(), queue_depth)?;
    Ok(BackendLoop::new(queue_depth, rx, driver))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn pool_spawn_failure_joins_started_threads_and_returns_os_error() {
        let exited = Arc::new(AtomicUsize::new(0));
        let mut attempts = 0usize;
        let Err(err) =
            GenericIoDriver::with_spawner(vec![tempfile::tempfile().unwrap()], 4, 4, |work| {
                attempts += 1;
                if attempts == 3 {
                    return Err(std::io::Error::from_raw_os_error(libc::EAGAIN));
                }
                let exited = Arc::clone(&exited);
                std::thread::Builder::new()
                    .name("t4-io-pool".into())
                    .spawn(move || {
                        work();
                        exited.fetch_add(1, Ordering::AcqRel);
                    })
            })
        else {
            panic!("third pool thread refusal must fail driver creation");
        };
        assert!(matches!(err, Error::Io(ref e) if e.raw_os_error() == Some(libc::EAGAIN)));
        assert_eq!(exited.load(Ordering::Acquire), 2);
    }
}
