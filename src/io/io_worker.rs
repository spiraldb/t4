use crate::io::aligned_buf::AlignedBuf;
#[cfg(any(
    unix,
    feature = "simulation",
    all(feature = "shuttle", any(test, t4_simulated))
))]
use crate::io::common::BackendLoop;
#[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
use crate::io::common::IoDriver;
#[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
use crate::io::io_task::worker_disconnected_error;
use crate::io::io_task::{FilePosition, FileReadTask, FileWriteTask, PageWrite, WorkerRequest};
use crate::io::sync::Arc;
use crate::io::sync::mpsc;
use crate::io::sync::thread::{self, JoinHandle};
use crate::{Error, Result};
use core::fmt;
use std::num::NonZeroU32;

use crate::io::file_system::OpenFile;
#[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
use crate::io::new_backend;

/// The last clone's drop joins the thread, so its files are closed once the drop returns.
#[derive(Clone)]
pub struct IoWorker {
    // Before `_thread`, so it drops first: the worker sees its channel close before the join.
    tx: mpsc::Sender<WorkerRequest>,
    queue_depth: NonZeroU32,
    #[cfg(feature = "simulation")]
    sim: Option<crate::sim::SimWorkerNotify>,
    _thread: Arc<WorkerThread>,
}

/// Releases open-file-description `flock`s once BOTH the last `IoWorker` handle and
/// `t4-io-worker` (after `BackendLoop` finishes draining and drops its ring/files) have dropped.
/// Without an explicit `unlock()`, both Linux `io-wq` (`cq.tail` published nanoseconds before
/// `fput`) and concurrent subprocess spawns (`fork`/`posix_spawn` transiently duplicating
/// descriptors before `CLOEXEC`) can keep the kernel file reference above zero briefly after
/// userspace closes them.
#[derive(Default)]
struct UnlockOnDrop {
    #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
    files: Vec<OpenFile>,
}

impl UnlockOnDrop {
    #[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
    fn share(files: &[OpenFile]) -> std::io::Result<Self> {
        #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
        let files = files
            .iter()
            .map(OpenFile::try_clone)
            .collect::<std::io::Result<Vec<_>>>()?;
        #[cfg(not(all(unix, not(all(feature = "shuttle", any(test, t4_simulated))))))]
        let _ = files;
        Ok(Self {
            #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
            files,
        })
    }
}

impl Drop for UnlockOnDrop {
    fn drop(&mut self) {
        #[cfg(all(unix, not(all(feature = "shuttle", any(test, t4_simulated)))))]
        for file in &self.files {
            let _ = file.unlock();
        }
    }
}

/// Tracks the worker thread and file locks released once both the owner and `t4-io-worker` finish.
/// A foreign `Waker` can hold the final `IoWorker` clone and drop it inline on `t4-io-worker`, so
/// `Drop` joins only when called from another thread; the worker closure's own `Arc<UnlockOnDrop>`
/// keeps `flock`s held until `BackendLoop` finishes draining and drops.
struct WorkerThread {
    thread: Option<JoinHandle<()>>,
    _unlock: Arc<UnlockOnDrop>,
    #[cfg(all(unix, test, not(feature = "shuttle")))]
    read_gate: Option<Arc<crate::io::common::ReadGate>>,
    #[cfg(feature = "simulation")]
    _sim_worker: Option<crate::sim::SimIoWorkerRegistration>,
}

impl Drop for WorkerThread {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take()
            && thread.thread().id() != thread::current().id()
        {
            let _ = thread.join();
        }
    }
}

impl fmt::Debug for IoWorker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoWorker").finish_non_exhaustive()
    }
}

impl IoWorker {
    #[cfg(not(any(
        unix,
        feature = "simulation",
        all(feature = "shuttle", any(test, t4_simulated))
    )))]
    pub fn new(_queue_depth: NonZeroU32, _files: Vec<OpenFile>) -> Result<Self> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into())
    }

    #[cfg(any(
        unix,
        feature = "simulation",
        all(feature = "shuttle", any(test, t4_simulated))
    ))]
    pub fn new(queue_depth: NonZeroU32, files: Vec<OpenFile>) -> Result<Self> {
        if files.is_empty() {
            return Err(Error::InvalidArgument("an I/O worker needs a file"));
        }
        #[cfg(feature = "simulation")]
        if files[0].is_simulated() {
            return Self::start_simulated(queue_depth, files);
        }
        #[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
        {
            let unlock_on_drop = UnlockOnDrop::share(&files)?;
            Self::start(queue_depth, unlock_on_drop, move |rx| {
                new_backend(files, queue_depth.get(), rx)
            })
        }
        #[cfg(not(any(unix, all(feature = "shuttle", any(test, t4_simulated)))))]
        {
            let _ = (queue_depth, files);
            Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into())
        }
    }

    #[cfg(feature = "simulation")]
    fn start_simulated(queue_depth: NonZeroU32, files: Vec<OpenFile>) -> Result<Self> {
        let sim_files = files
            .into_iter()
            .map(|file| {
                file.into_sim()
                    .map_err(|_| Error::InvalidArgument("cannot mix simulated and OS files"))
            })
            .collect::<Result<Vec<_>>>()?;
        let core = std::sync::Arc::clone(sim_files[0].core());
        let epoch = sim_files[0].process_epoch();
        let (tx, rx) = mpsc::channel();
        let driver = crate::sim::SimDriver::new(
            std::sync::Arc::clone(&core),
            sim_files,
            queue_depth.get() as usize,
        );
        let backend = BackendLoop::new(queue_depth.get() as usize, rx, driver);
        let (registration, notify) = core.register_io_worker(epoch, backend);
        Ok(Self {
            tx,
            queue_depth,
            sim: Some(notify),
            _thread: Arc::new(WorkerThread {
                thread: None,
                _unlock: Arc::new(UnlockOnDrop::default()),
                #[cfg(all(unix, test, not(feature = "shuttle")))]
                read_gate: None,
                _sim_worker: Some(registration),
            }),
        })
    }

    pub(crate) fn queue_depth(&self) -> NonZeroU32 {
        self.queue_depth
    }

    pub(crate) fn is_current_thread(&self) -> bool {
        self._thread
            .thread
            .as_ref()
            .is_some_and(|thread| thread.thread().id() == thread::current().id())
    }

    #[cfg(all(unix, test, not(feature = "shuttle")))]
    pub(crate) fn pausing_next_read(&self) -> crate::io::common::ReadPause {
        self._thread
            .read_gate
            .as_ref()
            .expect("simulated IoWorker does not use ReadGate")
            .pause_next()
    }

    #[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
    fn start<D: IoDriver>(
        queue_depth: NonZeroU32,
        unlock_on_drop: UnlockOnDrop,
        backend: impl FnOnce(mpsc::Receiver<WorkerRequest>) -> Result<BackendLoop<D>> + Send + 'static,
    ) -> Result<Self> {
        let (tx, rx) = mpsc::channel::<WorkerRequest>();
        let (init_tx, init_rx) = mpsc::channel::<Result<()>>();
        let unlock = Arc::new(unlock_on_drop);
        let worker_unlock = Arc::clone(&unlock);
        #[cfg(all(unix, test, not(feature = "shuttle")))]
        let read_gate = Arc::new(crate::io::common::ReadGate::default());
        #[cfg(all(unix, test, not(feature = "shuttle")))]
        let worker_read_gate = Arc::clone(&read_gate);

        let thread = thread::Builder::new()
            .name("t4-io-worker".into())
            .spawn(move || {
                // Declared before `backend` so `backend` (and its files/ring) drops completely
                // before `worker_unlock` drops.
                let _unlock = worker_unlock;
                #[cfg_attr(not(all(unix, test, not(feature = "shuttle"))), allow(unused_mut))]
                let mut backend = match backend(rx) {
                    Ok(backend) => {
                        let _ = init_tx.send(Ok(()));
                        backend
                    }
                    Err(err) => {
                        let _ = init_tx.send(Err(err));
                        return;
                    }
                };
                #[cfg(all(unix, test, not(feature = "shuttle")))]
                backend.set_read_gate(worker_read_gate);
                backend.run();
            })?;

        match init_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                tx,
                queue_depth,
                #[cfg(feature = "simulation")]
                sim: None,
                _thread: Arc::new(WorkerThread {
                    thread: Some(thread),
                    _unlock: unlock,
                    #[cfg(all(unix, test, not(feature = "shuttle")))]
                    read_gate: Some(read_gate),
                    #[cfg(feature = "simulation")]
                    _sim_worker: None,
                }),
            }),
            Ok(Err(err)) => {
                let _ = thread.join();
                Err(err)
            }
            Err(_) => {
                let _ = thread.join();
                Err(worker_disconnected_error())
            }
        }
    }

    pub fn read_at(&self, buf: AlignedBuf, at: FilePosition) -> Result<FileReadTask> {
        FileReadTask::submit(
            &self.tx,
            #[cfg(feature = "simulation")]
            self.sim.clone(),
            buf,
            at,
        )
    }

    pub fn write(&self, writes: Vec<PageWrite>) -> Result<FileWriteTask> {
        if writes.is_empty() {
            return Ok(FileWriteTask::ready(Ok(())));
        }
        FileWriteTask::submit(
            &self.tx,
            #[cfg(feature = "simulation")]
            self.sim.clone(),
            writes,
        )
    }

    pub async fn read_exact_at(&self, buf: AlignedBuf, at: FilePosition) -> Result<AlignedBuf> {
        let expected = buf.len();
        let (buf, n) = self.read_at(buf, at)?.await?;
        if n != expected {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("short read: expected {expected}, got {n}"),
            )));
        }
        Ok(buf)
    }
}

#[cfg(all(test, any(unix, feature = "shuttle")))]
mod test {
    use std::cell::UnsafeCell;
    use std::mem::MaybeUninit;
    use std::num::NonZero;
    #[cfg(feature = "shuttle")]
    use std::path::Path;
    use std::ptr::NonNull;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[cfg(not(feature = "shuttle"))]
    use pollster::block_on;
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    use crate::io::aligned_buf::AlignedBuf;
    #[cfg(feature = "shuttle")]
    use crate::io::file_system::FileSystem;
    use crate::io::file_system::OpenFile;
    use crate::io::io_task::{FilePosition, PageWrite};
    use crate::{Error, PAGE_SIZE, PAGE_SIZE_NZ_U32, PAGE_SIZE_U64};

    use super::IoWorker;

    #[repr(C, align(4096))]
    struct UninitPage {
        bytes: UnsafeCell<[MaybeUninit<u8>; PAGE_SIZE]>,
        lent: AtomicBool,
    }

    // SAFETY: `lend` hands out at most one `AlignedBuf`, and `into_bytes` requires exclusive `Arc` ownership.
    unsafe impl Sync for UninitPage {}

    impl UninitPage {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                bytes: UnsafeCell::new([MaybeUninit::uninit(); PAGE_SIZE]),
                lent: AtomicBool::new(false),
            })
        }

        fn lend(self: &Arc<Self>) -> AlignedBuf {
            assert!(
                !self.lent.swap(true, Ordering::AcqRel),
                "an UninitPage may be lent only once"
            );
            let ptr = NonNull::new(self.bytes.get().cast::<u8>()).unwrap();
            // SAFETY: `ptr` is page-aligned and stays valid for `PAGE_SIZE` bytes while `self` lives.
            unsafe { AlignedBuf::lent(ptr, PAGE_SIZE_NZ_U32, Arc::clone(self) as _) }
        }

        /// # Safety
        /// The first `len` bytes must have been initialized by a completed read.
        unsafe fn into_bytes(self: Arc<Self>, len: usize) -> Vec<u8> {
            let page = Arc::into_inner(self).expect("lent buffer dropped before reading");
            let bytes = page.bytes.into_inner();
            bytes[..len]
                .iter()
                // SAFETY: caller guarantees `bytes[..len]` was initialized.
                .map(|b| unsafe { b.assume_init() })
                .collect()
        }
    }

    fn page_of(text: &str) -> AlignedBuf {
        let mut buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        buf.as_mut_slice()[..text.len()].copy_from_slice(text.as_bytes());
        buf
    }

    /// On the simulated disk under shuttle, else files the OS removes once closed.
    fn scratch_files(count: usize) -> Vec<OpenFile> {
        #[cfg(feature = "shuttle")]
        let open = {
            let file_system = FileSystem::default();
            move |file: usize| {
                let path = file.to_string();
                file_system
                    .open_cache_file(Path::new(&path), false)
                    .unwrap()
            }
        };
        #[cfg(not(feature = "shuttle"))]
        let open = |_| OpenFile::from(tempfile::tempfile().unwrap());
        (0..count).map(open).collect()
    }

    #[test]
    fn basic_io_worker_test() {
        crate::io::test_schedule::TestSchedule::check(|| {
            let io_worker = IoWorker::new(NonZero::new(12).unwrap(), scratch_files(1)).unwrap();
            let start = FilePosition::new(0, 0);

            block_on(
                io_worker
                    .write(vec![PageWrite {
                        buf: page_of("hello"),
                        at: start,
                    }])
                    .unwrap(),
            )
            .unwrap();

            let read_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            let read_buf = block_on(io_worker.read_exact_at(read_buf, start)).unwrap();

            assert_eq!(&read_buf.as_slice()[..5], b"hello");
        });
    }

    #[test]
    fn one_worker_reads_and_writes_several_files() {
        crate::io::test_schedule::TestSchedule::check(|| {
            let io_worker = IoWorker::new(NonZero::new(4).unwrap(), scratch_files(2)).unwrap();
            let writes = ["zero", "one"]
                .iter()
                .enumerate()
                .map(|(file, text)| PageWrite {
                    buf: page_of(text),
                    at: FilePosition::new(file as u32, PAGE_SIZE_U64),
                })
                .collect();
            block_on(io_worker.write(writes).unwrap()).unwrap();

            for (file, text) in ["zero", "one"].iter().enumerate() {
                let at = FilePosition::new(file as u32, PAGE_SIZE_U64);
                let buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
                let buf = block_on(io_worker.read_exact_at(buf, at)).unwrap();
                assert_eq!(&buf.as_slice()[..text.len()], text.as_bytes());
            }
            let buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            assert!(block_on(io_worker.read_exact_at(buf, FilePosition::new(2, 0))).is_err());
            assert!(IoWorker::new(NonZero::new(4).unwrap(), Vec::new()).is_err());
        });
    }

    #[test]
    fn reads_into_uninitialized_lent_buffer() {
        crate::io::test_schedule::TestSchedule::check(|| {
            const HALF: usize = PAGE_SIZE / 2;
            let expected: Vec<u8> = (0..PAGE_SIZE).map(|i| (i % 251) as u8).collect();
            let files = scratch_files(2);
            files[1].write_at(&expected[..HALF], 0).unwrap();

            let io_worker = IoWorker::new(NonZero::new(4).unwrap(), files).unwrap();
            let start = FilePosition::new(0, 0);

            let mut write_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            write_buf.as_mut_slice().copy_from_slice(&expected);
            block_on(
                io_worker
                    .write(vec![PageWrite {
                        buf: write_buf,
                        at: start,
                    }])
                    .unwrap(),
            )
            .unwrap();

            let page = UninitPage::new();
            let read_buf = block_on(io_worker.read_exact_at(page.lend(), start)).unwrap();
            drop(read_buf);
            // SAFETY: `read_exact_at` initialized all `PAGE_SIZE` bytes.
            assert_eq!(unsafe { page.into_bytes(PAGE_SIZE) }, expected);

            let eof = FilePosition::new(0, PAGE_SIZE_U64);
            let eof_page = UninitPage::new();
            let err = block_on(io_worker.read_exact_at(eof_page.lend(), eof)).unwrap_err();
            assert!(
                matches!(err, Error::Io(ref io_err) if io_err.kind() == std::io::ErrorKind::UnexpectedEof),
                "expected UnexpectedEof, got {err:?}"
            );

            let short_page = UninitPage::new();
            let (_, read_len) =
                block_on(io_worker.read_at(short_page.lend(), eof).unwrap()).unwrap();
            assert_eq!(read_len, 0);

            let partial_page = UninitPage::new();
            let (partial_buf, read_len) = block_on(
                io_worker
                    .read_at(partial_page.lend(), FilePosition::new(1, 0))
                    .unwrap(),
            )
            .unwrap();
            drop(partial_buf);
            assert_eq!(read_len, HALF);
            // SAFETY: `read_at` initialized the first `HALF` bytes.
            assert_eq!(unsafe { partial_page.into_bytes(HALF) }, expected[..HALF]);
        });
    }

    #[cfg(any(
        feature = "shuttle",
        not(all(feature = "io-uring", target_os = "linux"))
    ))]
    #[test]
    fn large_queue_depth_reads_and_writes_without_preallocating() {
        crate::io::test_schedule::TestSchedule::check(|| {
            let io_worker =
                IoWorker::new(NonZero::new(u32::MAX).unwrap(), scratch_files(1)).unwrap();
            let start = FilePosition::new(0, 0);

            block_on(
                io_worker
                    .write(vec![PageWrite {
                        buf: page_of("large-qd"),
                        at: start,
                    }])
                    .unwrap(),
            )
            .unwrap();

            let read_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            let read_buf = block_on(io_worker.read_exact_at(read_buf, start)).unwrap();

            assert_eq!(&read_buf.as_slice()[..8], b"large-qd");
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn pool_io_worker_test() {
        crate::io::test_schedule::TestSchedule::check(|| {
            const THREADS: u64 = 4;
            const PAGES_PER_THREAD: u64 = 8;
            const QUEUE_DEPTH: u32 = 32;

            let io_worker =
                IoWorker::new(NonZero::new(QUEUE_DEPTH).unwrap(), scratch_files(1)).unwrap();

            let marker = |t: u64, i: u64| format!("t{t}-p{i}");

            let mut handles = Vec::with_capacity(THREADS as usize);
            for t in 0..THREADS {
                let worker = io_worker.clone();
                handles.push(crate::io::sync::thread::spawn(move || {
                    let base = t * PAGES_PER_THREAD;

                    let mut writes = Vec::with_capacity(PAGES_PER_THREAD as usize);
                    for i in 0..PAGES_PER_THREAD {
                        let mut buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
                        let bytes = marker(t, i);
                        buf.as_mut_slice()[..bytes.len()].copy_from_slice(bytes.as_bytes());
                        writes.push(PageWrite {
                            buf,
                            at: FilePosition::new(0, (base + i) * PAGE_SIZE_U64),
                        });
                    }
                    block_on(worker.write(writes).unwrap()).unwrap();

                    for i in 0..PAGES_PER_THREAD {
                        let read_buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
                        let at = FilePosition::new(0, (base + i) * PAGE_SIZE_U64);
                        let read_buf = block_on(worker.read_exact_at(read_buf, at)).unwrap();
                        let expected = marker(t, i);
                        assert_eq!(&read_buf.as_slice()[..expected.len()], expected.as_bytes(),);
                    }
                }));
            }

            for h in handles {
                h.join().unwrap();
            }
        });
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn dropping_the_worker_finishes_its_reads_and_closes_its_files() {
        crate::io::test_schedule::TestSchedule::check(|| {
            const READS: u32 = 64;
            const MIB: u32 = 1 << 20;
            let file_system = FileSystem::default();
            let path = Path::new("file");
            let file = file_system.open_cache_file(path, false).unwrap();
            file.set_size(u64::from(READS * MIB)).unwrap();
            file.try_lock().unwrap();
            let io_worker = IoWorker::new(NonZero::new(READS).unwrap(), vec![file]).unwrap();
            let reads: Vec<_> = (0..READS)
                .map(|index| {
                    let buf = AlignedBuf::new_zeroed(NonZero::new(MIB).unwrap()).unwrap();
                    let at = FilePosition::new(0, u64::from(index * MIB));
                    io_worker.read_at(buf, at).unwrap()
                })
                .collect();

            drop(io_worker);

            let reopened = file_system.open_existing(path, false).unwrap();
            reopened
                .try_lock()
                .expect("the worker's file is closed once it drops");
            // Shuttle detects a deadlock if a read was dropped unanswered.
            let (done_tx, done_rx) = crate::io::sync::mpsc::channel();
            crate::io::sync::thread::spawn(move || {
                for read in reads {
                    let (buf, read_len) = block_on(read).unwrap();
                    assert_eq!(read_len, buf.len());
                }
                done_tx.send(()).unwrap();
            });
            done_rx.recv().expect("every read in flight completes");
        });
    }

    #[cfg(unix)]
    #[test]
    fn early_worker_exit_keeps_file_lock_until_owner_drops() {
        use crate::io::common::{BackendLoop, CompletionEvent, IoDriver, SubmissionEntry};
        use crate::io::file_system::FileSystem;
        use crate::io::io_task::WorkerRequest;
        use crate::io::sync::mpsc;

        struct FailingSubmitDriver {
            _file: OpenFile,
            dropped_tx: Option<mpsc::Sender<()>>,
        }

        impl Drop for FailingSubmitDriver {
            fn drop(&mut self) {
                if let Some(tx) = self.dropped_tx.take() {
                    let _ = tx.send(());
                }
            }
        }

        impl IoDriver for FailingSubmitDriver {
            fn available_submission_slots(&mut self) -> usize {
                1
            }

            fn push(&mut self, _entry: SubmissionEntry) -> crate::Result<()> {
                Ok(())
            }

            fn submit(&mut self) -> crate::Result<()> {
                Err(Error::Io(std::io::Error::other("submit failed")))
            }

            fn unsubmitted(&mut self) -> usize {
                1
            }

            fn pop_completion(&mut self) -> Option<CompletionEvent> {
                None
            }

            fn wait_for_progress(&mut self, _request_rx: Option<&mpsc::Receiver<WorkerRequest>>) {}
        }

        crate::io::test_schedule::TestSchedule::once(|| {
            let fs = FileSystem::default();
            #[cfg(not(feature = "shuttle"))]
            let _dir = tempfile::tempdir().unwrap();
            #[cfg(not(feature = "shuttle"))]
            let path_buf = _dir.path().join("locked.cache");
            #[cfg(not(feature = "shuttle"))]
            let path: &std::path::Path = &path_buf;
            #[cfg(feature = "shuttle")]
            let path: &std::path::Path = std::path::Path::new("locked.cache");

            let file = fs.open_cache_file(path, false).unwrap();
            file.try_lock().unwrap();
            let headroom_file = file.try_clone().unwrap();
            let unlock_on_drop = super::UnlockOnDrop::share(std::slice::from_ref(&file)).unwrap();

            let (dropped_tx, dropped_rx) = mpsc::channel();
            let worker = IoWorker::start(NonZero::new(4).unwrap(), unlock_on_drop, move |rx| {
                Ok(BackendLoop::new(
                    4,
                    rx,
                    FailingSubmitDriver {
                        _file: file,
                        dropped_tx: Some(dropped_tx),
                    },
                ))
            })
            .unwrap();

            let buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
            assert!(block_on(worker.read_at(buf, FilePosition::new(0, 0)).unwrap()).is_err());
            dropped_rx.recv().unwrap();

            let probe = fs.open_existing(path, true).unwrap();
            assert!(
                matches!(probe.try_lock(), Err(Error::Busy)),
                "file lock must stay held after early worker exit while owner is alive"
            );

            drop(headroom_file);
            drop(worker);

            probe
                .try_lock()
                .expect("file lock must be released once cloned descriptor and IoWorker drop");
        });
    }

    #[test]
    fn empty_write_completes_immediately_without_panicking_worker() {
        crate::io::test_schedule::TestSchedule::check(|| {
            let io_worker = IoWorker::new(NonZero::new(4).unwrap(), scratch_files(1)).unwrap();
            block_on(io_worker.write(Vec::new()).unwrap()).unwrap();
            let start = FilePosition::new(0, 0);
            block_on(
                io_worker
                    .write(vec![PageWrite {
                        buf: page_of("ok"),
                        at: start,
                    }])
                    .unwrap(),
            )
            .unwrap();
            let buf = block_on(
                io_worker.read_exact_at(AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(), start),
            )
            .unwrap();
            assert_eq!(&buf.as_slice()[..2], b"ok");
        });
    }

    #[cfg(all(unix, not(feature = "shuttle")))]
    #[test]
    fn self_drop_in_waker_completes_callback_and_releases_flock() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::Mutex as StdMutex;
        use std::task::{Context, Poll, Wake, Waker};
        use std::time::{Duration, Instant};

        use crate::io::common::{BackendLoop, CompletionEvent, IoDriver, SubmissionEntry};
        use crate::io::file_system::FileSystem;
        use crate::io::io_task::WorkerRequest;
        use crate::io::sync::mpsc;

        struct GatedDriver {
            _file: OpenFile,
            inflight: Option<(u64, u32)>,
            completed: Option<CompletionEvent>,
            release_rx: mpsc::Receiver<()>,
        }
        impl IoDriver for GatedDriver {
            fn available_submission_slots(&mut self) -> usize {
                usize::from(self.inflight.is_none())
            }
            fn push(&mut self, entry: SubmissionEntry) -> crate::Result<()> {
                let SubmissionEntry::Read {
                    buf_len, user_data, ..
                } = entry
                else {
                    unreachable!()
                };
                self.inflight = Some((user_data, buf_len));
                Ok(())
            }
            fn submit(&mut self) -> crate::Result<()> {
                Ok(())
            }
            fn unsubmitted(&mut self) -> usize {
                0
            }
            fn pop_completion(&mut self) -> Option<CompletionEvent> {
                self.completed.take()
            }
            fn wait_for_progress(&mut self, _: Option<&mpsc::Receiver<WorkerRequest>>) {
                if self.release_rx.recv().is_ok()
                    && let Some((user_data, len)) = self.inflight.take()
                {
                    self.completed = Some(CompletionEvent {
                        user_data,
                        result: len as i32,
                    });
                }
            }
        }

        struct SelfDropWaker(StdMutex<Option<IoWorker>>, mpsc::Sender<(String, bool)>);
        impl Wake for SelfDropWaker {
            fn wake(self: Arc<Self>) {
                drop(self.0.lock().unwrap().take());
                let name = std::thread::current().name().unwrap_or("").to_owned();
                let _ = self.1.send((name, std::thread::panicking()));
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("self-drop.cache");
        let fs = FileSystem::default();
        let file = fs.open_cache_file(&path, false).unwrap();
        file.try_lock().unwrap();
        let unlock = super::UnlockOnDrop::share(std::slice::from_ref(&file)).unwrap();
        let (release_tx, release_rx) = mpsc::channel();
        let worker = IoWorker::start(NonZero::new(2).unwrap(), unlock, move |rx| {
            Ok(BackendLoop::new(
                2,
                rx,
                GatedDriver {
                    _file: file,
                    inflight: None,
                    completed: None,
                    release_rx,
                },
            ))
        })
        .unwrap();

        let (done_tx, done_rx) = mpsc::channel();
        let waker = Waker::from(Arc::new(SelfDropWaker(
            StdMutex::new(Some(worker.clone())),
            done_tx,
        )));
        let mut task = worker
            .read_at(
                AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap(),
                FilePosition::new(0, 0),
            )
            .unwrap();
        assert!(matches!(
            Pin::new(&mut task).poll(&mut Context::from_waker(&waker)),
            Poll::Pending
        ));
        drop((waker, worker));

        release_tx.send(()).unwrap();
        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            ("t4-io-worker".into(), false)
        );
        drop(task);

        let probe = fs.open_existing(&path, true).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while matches!(probe.try_lock(), Err(Error::Busy)) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        probe
            .try_lock()
            .expect("flock must release after self-drop teardown");
    }
}
