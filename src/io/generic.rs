use std::sync::Arc;
use std::thread::JoinHandle;

use crossbeam_channel::Receiver;
use crossbeam_channel::Select;
use crossbeam_channel::Sender;
use crossbeam_channel::TryRecvError;
use crossbeam_channel::unbounded;

use crate::io::backend_loop::CompletionEvent;
use crate::io::backend_loop::IoDriver;
use crate::io::backend_loop::SubmissionEntry;
use crate::io::error::Error;
use crate::io::error::Result;
use crate::io::file_system::OpenFile;
use crate::io::io_task::WorkerRequest;
use crate::io::sync::catch_foreign_unwind;

struct IoJob {
    files: Arc<[OpenFile]>,
    entry: SubmissionEntry,
}

pub(super) struct GenericIoDriver {
    files: Arc<[OpenFile]>,
    queue_size: usize,
    inflight: usize,
    // Before `_pool`, so it drops first: the threads see the channel close before the join.
    job_tx: Sender<IoJob>,
    completion_rx: Receiver<CompletionEvent>,
    ready: Option<CompletionEvent>,
    _pool: IoThreadPool,
}

impl GenericIoDriver {
    pub(super) fn new(files: Vec<OpenFile>, queue_size: usize) -> Result<Self> {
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
        files: Vec<OpenFile>,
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
            match spawn(Box::new(move || IoJob::run_worker(job_rx, completion_tx))) {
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
            ready: None,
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
            drop(thread.join());
        }
    }
}

impl IoDriver for GenericIoDriver {
    fn available_submission_slots(&mut self) -> usize {
        self.queue_size.saturating_sub(self.inflight)
    }

    fn is_direct_io(&self, file_index: u32) -> bool {
        self.files
            .get(file_index as usize)
            .is_some_and(OpenFile::is_direct_io)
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
            .map_err(|_| Error::worker_disconnected())?;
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
        let event = self
            .ready
            .take()
            .or_else(|| self.completion_rx.try_recv().ok())?;
        self.inflight -= 1;
        Some(event)
    }

    fn wait_for_progress(&mut self, request_rx: Option<&Receiver<WorkerRequest>>) -> Result<()> {
        if self.ready.is_some() || self.inflight == 0 {
            return Ok(());
        }
        let mut sel = Select::new();
        if let Some(rx) = request_rx {
            sel.recv(rx);
        }
        let completion = sel.recv(&self.completion_rx);
        if sel.ready() == completion {
            // Select can report spurious readiness. Only try_recv proves a disconnect.
            match self.completion_rx.try_recv() {
                Ok(event) => self.ready = Some(event),
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => return Err(Error::worker_disconnected()),
            }
        }
        Ok(())
    }
}

impl IoJob {
    fn execute_with(&self, run: impl FnOnce(&Self) -> CompletionEvent) -> CompletionEvent {
        let user_data = self.entry.user_data();
        catch_foreign_unwind(|| run(self)).unwrap_or(CompletionEvent {
            user_data,
            result: -libc::EIO,
        })
    }

    fn run_worker(job_rx: Receiver<Self>, completion_tx: Sender<CompletionEvent>) {
        while let Ok(job) = job_rx.recv() {
            let event = job.execute_with(|job| job.entry.execute(&job.files));
            if completion_tx.send(event).is_err() {
                return;
            }
        }
    }
}

#[cfg(not(all(feature = "io-uring", target_os = "linux")))]
pub(super) fn new_backend(
    files: Vec<OpenFile>,
    queue_depth: u32,
    rx: Receiver<WorkerRequest>,
) -> Result<super::backend_loop::BackendLoop<GenericIoDriver>> {
    let queue_depth = queue_depth as usize;
    let driver = GenericIoDriver::new(files, queue_depth)?;
    Ok(super::backend_loop::BackendLoop::new(
        queue_depth,
        rx,
        driver,
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::io::io_task::FilePosition;

    #[test]
    fn disconnect_delivers_buffered_completions_then_fails_the_lost_job() {
        let mut driver = GenericIoDriver::with_spawner(vec![], 2, 0, |_| unreachable!()).unwrap();
        let (tx, rx) = unbounded();
        driver.completion_rx = rx;
        driver.inflight = 2;
        tx.send(CompletionEvent {
            user_data: 42,
            result: 0,
        })
        .unwrap();
        drop(tx);
        let (_tx, requests) = unbounded();
        driver.wait_for_progress(Some(&requests)).unwrap();
        assert_eq!(driver.pop_completion().unwrap().user_data, 42);
        assert_eq!(driver.available_submission_slots(), 1);
        for request_rx in [Some(&requests), None] {
            assert!(matches!(
                driver.wait_for_progress(request_rx),
                Err(Error::Io(err)) if err.kind() == std::io::ErrorKind::BrokenPipe
            ));
        }
    }

    #[test]
    fn pool_spawn_failure_joins_started_threads_and_returns_os_error() {
        let exited = Arc::new(AtomicUsize::new(0));
        let mut attempts = 0usize;
        let Err(err) = GenericIoDriver::with_spawner(
            vec![tempfile::tempfile().unwrap().into()],
            4,
            4,
            |work| {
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
            },
        ) else {
            panic!("third pool thread refusal must fail driver creation");
        };
        assert!(matches!(&err, Error::Io(e) if e.raw_os_error() == Some(libc::EAGAIN)));
        assert_eq!(exited.load(Ordering::Acquire), 2);
    }

    #[test]
    fn panicking_pool_job_returns_eio_completion_instead_of_dropping_inflight_cqe() {
        let job = IoJob {
            files: Vec::<OpenFile>::new().into(),
            entry: SubmissionEntry::Read {
                buf_ptr: std::ptr::null_mut(),
                buf_len: 0,
                at: FilePosition::new(0, 0),
                user_data: 0xDEAD_BEEF,
            },
        };
        let event = job.execute_with(|_| panic!("unexpected pool worker panic"));
        assert_eq!(event.user_data, 0xDEAD_BEEF);
        assert_eq!(event.result, -libc::EIO);
    }
}
