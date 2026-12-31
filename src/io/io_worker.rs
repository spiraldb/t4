use core::fmt;
use std::num::NonZeroU32;

use crate::Error;
use crate::Result;
use crate::io::aligned_buf::AlignedBuf;
#[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
use crate::io::backend_loop::BackendLoop;
#[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
use crate::io::backend_loop::IoDriver;
#[cfg(all(unix, test))]
use crate::io::backend_loop::ReadGate;
#[cfg(all(unix, test))]
use crate::io::backend_loop::ReadPause;
use crate::io::file_system::OpenFile;
use crate::io::file_system::UnlockOnDrop;
use crate::io::io_task::FilePosition;
use crate::io::io_task::FileReadTask;
use crate::io::io_task::FileWriteTask;
use crate::io::io_task::PageWrite;
#[cfg(feature = "simulation")]
use crate::io::io_task::SimTaskHandle;
use crate::io::io_task::WorkerRequest;
#[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
use crate::io::new_backend;
use crate::io::sync::Arc;
use crate::io::sync::mpsc;
use crate::io::sync::thread::JoinHandle;
use crate::io::sync::thread::{self};
use crate::io::waker_relay::WakerRelay;

cfg_if::cfg_if! {
    if #[cfg(all(target_os = "linux", feature = "io-uring", not(all(feature = "shuttle", any(test, t4_simulated)))))] {
        use super::io_uring::SubmissionBell;

        #[cfg(test)]
        impl IoWorker {
            pub(super) fn submission_bell(&self) -> Arc<SubmissionBell> {
                Arc::clone(self._thread.wake.0.as_ref().expect("io_uring driver"))
            }
        }

        #[derive(Default)]
        pub(super) struct SubmissionWake(Option<Arc<SubmissionBell>>);

        impl SubmissionWake {
            pub(super) fn new(bell: Arc<SubmissionBell>) -> Self {
                Self(Some(bell))
            }

            fn notify(&self) {
                if let Some(bell) = &self.0 {
                    bell.notify();
                }
            }

            fn close(&self) {
                if let Some(bell) = &self.0 {
                    bell.close();
                }
            }
        }
    } else {
        #[derive(Default)]
        struct SubmissionWake;

        impl SubmissionWake {
            fn notify(&self) {}
            fn close(&self) {}
        }
    }
}

/// The last clone joins the worker unless the worker itself drops that clone.
#[derive(Clone)]
pub(crate) struct IoWorker {
    // Before `_thread`, so it drops first: the worker sees its channel close before the join.
    tx: mpsc::Sender<WorkerRequest>,
    queue_depth: NonZeroU32,
    read_waker: Arc<WakerRelay>,
    #[cfg(feature = "simulation")]
    sim: Option<SimTaskHandle>,
    _thread: Arc<WorkerThread>,
}

/// A foreign waker can drop the final handle on the worker thread.
/// The worker keeps its own lock guard until the backend drops.
struct WorkerThread {
    wake: SubmissionWake,
    thread: Option<JoinHandle<()>>,
    _unlock: Arc<UnlockOnDrop>,
    #[cfg(all(unix, test))]
    read_gate: Option<Arc<ReadGate>>,
    #[cfg(feature = "simulation")]
    _sim_worker: Option<Box<dyn Send + Sync>>,
}

impl Drop for WorkerThread {
    fn drop(&mut self) {
        // Every IoWorker drops its sender before its WorkerThread reference.
        // Wake the kernel wait after disconnect and before the final join.
        self.wake.close();
        if let Some(thread) = self.thread.take()
            && thread.thread().id() != thread::current().id()
        {
            drop(thread.join());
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
    pub(crate) fn new(_queue_depth: NonZeroU32, _files: Vec<OpenFile>) -> Result<Self> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into())
    }

    #[cfg(any(
        unix,
        feature = "simulation",
        all(feature = "shuttle", any(test, t4_simulated))
    ))]
    pub(crate) fn new(queue_depth: NonZeroU32, files: Vec<OpenFile>) -> Result<Self> {
        if files.is_empty() {
            return Err(Error::InvalidArgument("an I/O worker needs a file"));
        }
        #[cfg(feature = "simulation")]
        if files.iter().any(OpenFile::is_simulated) {
            return Self::start_simulated(queue_depth, files);
        }
        #[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
        {
            let unlock_on_drop = UnlockOnDrop::share(&files)?;
            Self::start(unlock_on_drop, move |rx| {
                let backend = new_backend(files, queue_depth.get(), rx)?;
                #[cfg(not(all(
                    target_os = "linux",
                    feature = "io-uring",
                    not(all(feature = "shuttle", any(test, t4_simulated)))
                )))]
                let backend = (backend, SubmissionWake);
                Ok(backend)
            })
        }
        #[cfg(not(any(unix, all(feature = "shuttle", any(test, t4_simulated)))))]
        {
            drop((queue_depth, files));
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
        let host = Arc::clone(sim_files[0].host());
        let (tx, rx) = mpsc::channel();
        let (registration, notify) =
            host.start_io_worker(sim_files, queue_depth.get() as usize, rx)?;
        Ok(Self {
            tx,
            queue_depth,
            read_waker: Arc::new(WakerRelay::inline()),
            sim: Some(notify),
            _thread: Arc::new(WorkerThread {
                wake: Default::default(),
                thread: None,
                _unlock: Arc::new(UnlockOnDrop::default()),
                #[cfg(all(unix, test))]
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

    #[cfg(all(unix, test))]
    #[expect(clippy::expect_used, reason = "Only an OS worker can pause a read.")]
    pub(crate) fn pausing_next_read(&self) -> ReadPause {
        self._thread
            .read_gate
            .as_ref()
            .expect("simulated IoWorker does not use ReadGate")
            .pause_next()
    }

    #[cfg(all(unix, test))]
    pub(crate) fn relayed_read_wakes(&self) -> usize {
        self.read_waker.relayed_count()
    }

    #[cfg(any(unix, all(feature = "shuttle", any(test, t4_simulated))))]
    fn start<D: IoDriver>(
        unlock_on_drop: UnlockOnDrop,
        backend: impl FnOnce(mpsc::Receiver<WorkerRequest>) -> Result<(BackendLoop<D>, SubmissionWake)>
        + Send
        + 'static,
    ) -> Result<Self> {
        struct CloseRelayOnDrop(Arc<WakerRelay>);

        impl Drop for CloseRelayOnDrop {
            fn drop(&mut self) {
                self.0.close();
            }
        }

        let (tx, rx) = mpsc::channel::<WorkerRequest>();
        let (init_tx, init_rx) = mpsc::channel::<Result<(NonZeroU32, SubmissionWake)>>();
        let unlock = Arc::new(unlock_on_drop);
        let worker_unlock = Arc::clone(&unlock);
        let read_waker = Arc::new(WakerRelay::new("t4-io-waker"));
        let worker_waker = Arc::clone(&read_waker);
        #[cfg(all(unix, test))]
        let read_gate = Arc::new(ReadGate::default());
        #[cfg(all(unix, test))]
        let worker_read_gate = Arc::clone(&read_gate);

        let thread = thread::Builder::new()
            .name("t4-io-worker".into())
            .spawn(move || {
                // The backend posts completions before the relay closes. The worker
                // drops its lock guard last. An unreaped write retains a separate clone.
                let unlock = worker_unlock;
                let backend_waker = Arc::clone(&worker_waker);
                let _close_waker = CloseRelayOnDrop(worker_waker);
                let mut backend = match backend(rx) {
                    Ok((backend, wake)) => {
                        drop(init_tx.send(Ok((backend.queue_depth(), wake))));
                        backend
                    }
                    Err(err) => {
                        drop(init_tx.send(Err(err)));
                        return;
                    }
                };
                backend.set_unlock(Arc::clone(&unlock));
                backend.set_read_waker(backend_waker);
                #[cfg(all(unix, test))]
                backend.set_read_gate(worker_read_gate);
                backend.run();
            })?;

        match init_rx.recv() {
            Ok(Ok((queue_depth, wake))) => Ok(Self {
                tx,
                queue_depth,
                read_waker,
                #[cfg(feature = "simulation")]
                sim: None,
                _thread: Arc::new(WorkerThread {
                    wake,
                    thread: Some(thread),
                    _unlock: unlock,
                    #[cfg(all(unix, test))]
                    read_gate: Some(read_gate),
                    #[cfg(feature = "simulation")]
                    _sim_worker: None,
                }),
            }),
            Ok(Err(err)) => {
                drop(thread.join());
                read_waker.close();
                Err(err)
            }
            Err(_) => {
                drop(thread.join());
                read_waker.close();
                Err(Error::worker_disconnected())
            }
        }
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(crate) fn fail_read_relay_start(&self) {
        self.read_waker.set_fail_spawn(true);
    }

    pub(crate) fn read_at(&self, buf: AlignedBuf, at: FilePosition) -> Result<FileReadTask> {
        match self.read_waker.try_start() {
            Ok(true) => {}
            Ok(false) => return Err(Error::worker_disconnected()),
            Err(err) => return Err(Error::Io(err)),
        }
        let task = FileReadTask::submit(
            &self.tx,
            Some(Arc::clone(&self.read_waker)),
            #[cfg(feature = "simulation")]
            self.sim.clone(),
            buf,
            at,
        )?;
        self._thread.wake.notify();
        Ok(task)
    }

    pub(crate) fn write(&self, writes: Vec<PageWrite>) -> Result<FileWriteTask> {
        if writes.is_empty() {
            return Ok(FileWriteTask::ready(Ok(())));
        }
        let task = FileWriteTask::submit(
            &self.tx,
            #[cfg(feature = "simulation")]
            self.sim.clone(),
            writes,
        )?;
        self._thread.wake.notify();
        Ok(task)
    }

    pub(crate) async fn read_exact_at(
        &self,
        buf: AlignedBuf,
        at: FilePosition,
    ) -> Result<AlignedBuf> {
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

#[cfg(test)]
#[cfg(feature = "simulation")]
mod simulation_tests {
    use std::num::NonZeroU32;
    use std::path::Path;

    use super::IoWorker;
    use crate::Error;
    #[cfg(feature = "shuttle")]
    use crate::io::file_system::FileSystem;
    use crate::io::test_schedule::TestSchedule;
    use crate::sim::Simulation;

    #[test]
    fn worker_rejects_os_and_simulated_files_in_either_order() {
        TestSchedule::once(|| {
            let sim = Simulation::manual(17);
            let fs = sim.file_system();
            let path = Path::new("mixed");
            for os_first in [false, true] {
                let file = fs.open_cache_file(path, false).unwrap();
                file.try_lock().unwrap();
                // Shuttle uses its own disk for files outside the simulation.
                #[cfg(feature = "shuttle")]
                let other = FileSystem::default().open_cache_file(path, false).unwrap();
                #[cfg(not(feature = "shuttle"))]
                let other = tempfile::tempfile().unwrap().into();
                let mut files = vec![file, other];
                if os_first {
                    files.reverse();
                }
                assert!(matches!(
                    IoWorker::new(NonZeroU32::MIN, files),
                    Err(Error::InvalidArgument("cannot mix simulated and OS files"))
                ));
                fs.open_cache_file(path, false).unwrap().try_lock().unwrap();
            }
        });
    }
}

#[cfg(test)]
#[cfg(any(unix, feature = "shuttle"))]
#[expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
mod test {
    use std::cell::UnsafeCell;
    use std::mem::MaybeUninit;
    use std::num::NonZero;
    #[cfg(feature = "shuttle")]
    use std::path::Path;
    use std::ptr::NonNull;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    #[cfg(not(feature = "shuttle"))]
    use pollster::block_on;
    #[cfg(feature = "shuttle")]
    use shuttle::future::block_on;

    use super::IoWorker;
    use crate::Error;
    use crate::PAGE_SIZE;
    use crate::PAGE_SIZE_NZ_U32;
    use crate::PAGE_SIZE_U64;
    use crate::io::aligned_buf::AlignedBuf;
    #[cfg(feature = "shuttle")]
    use crate::io::file_system::FileSystem;
    use crate::io::file_system::OpenFile;
    use crate::io::io_task::FilePosition;
    use crate::io::io_task::PageWrite;
    use crate::io::sync::mpsc;
    #[cfg(feature = "shuttle")]
    use crate::io::sync::thread;
    use crate::io::test_schedule::TestSchedule;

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

    #[cfg(all(unix, not(feature = "shuttle")))]
    mod fatal_drain {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::Mutex;
        use std::sync::atomic::AtomicUsize;
        use std::task::Context;
        use std::task::Poll;
        use std::task::Wake;
        use std::task::Waker;

        use super::*;
        use crate::Result;
        use crate::io::backend_loop::BackendLoop;
        use crate::io::backend_loop::CompletionEvent;
        use crate::io::backend_loop::IoDriver;
        use crate::io::backend_loop::SubmissionEntry;
        use crate::io::file_system::FileSystem;
        use crate::io::file_system::UnlockOnDrop;
        use crate::io::io_task::FileReadTask;
        use crate::io::io_task::FileWriteTask;
        use crate::io::io_task::WorkerRequest;
        use crate::io::sync::mpsc;
        use crate::io::waker_relay::WakerRelay;

        struct FatalWaitDriver {
            slots: usize,
            untaken: usize,
            waits: Arc<AtomicUsize>,
        }

        impl IoDriver for FatalWaitDriver {
            fn available_submission_slots(&mut self) -> usize {
                self.slots
            }

            fn push(&mut self, _: SubmissionEntry) -> Result<()> {
                self.slots -= 1;
                Ok(())
            }

            fn submit(&mut self) -> Result<()> {
                if self.untaken != 0 {
                    return Err(Error::Io(std::io::Error::other("partial submit")));
                }
                Ok(())
            }

            fn unsubmitted(&mut self) -> usize {
                self.untaken
            }

            fn pop_completion(&mut self) -> Option<CompletionEvent> {
                None
            }

            fn wait_for_progress(
                &mut self,
                rx: Option<&mpsc::Receiver<WorkerRequest>>,
            ) -> Result<()> {
                assert!(rx.is_none());
                self.waits.fetch_add(1, Ordering::Relaxed);
                Err(Error::Io(std::io::Error::from_raw_os_error(libc::EBADF)))
            }
        }

        struct RetryingWriteWaker {
            tx: mpsc::Sender<WorkerRequest>,
            wakes: AtomicUsize,
            queued_at_wake: AtomicUsize,
            retry: Mutex<Option<FileWriteTask>>,
        }

        impl UninitPage {
            fn write(self: &Arc<Self>, tx: &mpsc::Sender<WorkerRequest>) -> FileWriteTask {
                let mut buf = self.lend();
                buf.copy_in(0, &[1; PAGE_SIZE]);
                FileWriteTask::submit(
                    tx,
                    #[cfg(feature = "simulation")]
                    None,
                    vec![PageWrite {
                        buf,
                        at: FilePosition::new(0, 0),
                    }],
                )
                .unwrap()
            }
        }

        impl Wake for RetryingWriteWaker {
            fn wake(self: Arc<Self>) {
                if self.wakes.fetch_add(1, Ordering::Relaxed) == 0 {
                    self.queued_at_wake.store(self.tx.len(), Ordering::Relaxed);
                    let mut retry = UninitPage::new().write(&self.tx);
                    let waker = Waker::from(Arc::clone(&self));
                    assert!(
                        Pin::new(&mut retry)
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    *self.retry.lock().unwrap() = Some(retry);
                }
            }
        }

        #[test]
        fn fatal_wait_snapshots_the_channel_before_the_active_write_retries() {
            let (tx, rx) = mpsc::channel();
            let retry = Arc::new(RetryingWriteWaker {
                tx,
                wakes: AtomicUsize::new(0),
                queued_at_wake: AtomicUsize::new(usize::MAX),
                retry: Mutex::new(None),
            });
            let pages = [UninitPage::new(), UninitPage::new(), UninitPage::new()];
            let [mut active, pending, queued] = pages.each_ref().map(|page| page.write(&retry.tx));
            let waker = Waker::from(Arc::clone(&retry));
            assert!(
                Pin::new(&mut active)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            let waits = Arc::new(AtomicUsize::new(0));
            let driver = FatalWaitDriver {
                slots: 1,
                untaken: 0,
                waits: Arc::clone(&waits),
            };
            let mut backend = BackendLoop::new(1, rx, driver);
            backend.set_read_waker(Arc::new(WakerRelay::inline()));
            backend.run();

            assert_eq!(waits.load(Ordering::Relaxed), 2);
            assert_eq!(retry.queued_at_wake.load(Ordering::Relaxed), 0);
            assert_eq!(retry.wakes.load(Ordering::Relaxed), 2);
            assert_eq!(pages.each_ref().map(Arc::strong_count), [2, 1, 1]);
            let mut cx = Context::from_waker(Waker::noop());
            for mut task in [active, pending, queued] {
                assert!(matches!(
                    Pin::new(&mut task).poll(&mut cx),
                    Poll::Ready(Err(_))
                ));
            }
            // The retry missed the snapshot. Only receiver disconnect can answer it.
            let mut task = retry.retry.lock().unwrap().take().unwrap();
            assert!(matches!(Pin::new(&mut task).poll(&mut cx),
                Poll::Ready(Err(Error::Io(err))) if err.kind() == std::io::ErrorKind::BrokenPipe
            ));
        }

        #[test]
        fn fatal_read_drain_releases_an_unsubmitted_write_and_its_lock() {
            let (tx, rx) = mpsc::channel();
            let read_page = UninitPage::new();
            let write_page = UninitPage::new();
            let read =
                FileReadTask::new(tx.clone(), read_page.lend(), FilePosition::new(0, 0)).unwrap();
            let write = write_page.write(&tx);
            let driver = FatalWaitDriver {
                slots: 2,
                untaken: 1,
                waits: Arc::default(),
            };
            let mut backend = BackendLoop::new(2, rx, driver);
            let unlock = Arc::new(UnlockOnDrop::default());
            backend.set_unlock(Arc::clone(&unlock));
            backend.run();
            assert!(block_on(read).is_err());
            assert!(block_on(write).is_err());
            assert_eq!(Arc::strong_count(&read_page), 2);
            assert_eq!(Arc::strong_count(&write_page), 1);
            assert_eq!(Arc::strong_count(&unlock), 1);
        }

        #[test]
        fn unreaped_write_keeps_the_file_locked_after_the_worker_drops() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("unreaped.cache");
            let fs = FileSystem::default();
            let file = fs.open_cache_file(&path, false).unwrap();
            file.try_lock().unwrap();
            let unlock = UnlockOnDrop::share(&[file]).unwrap();
            let worker = IoWorker::start(unlock, |rx| {
                let driver = FatalWaitDriver {
                    slots: 1,
                    untaken: 0,
                    waits: Arc::default(),
                };
                Ok((BackendLoop::new(1, rx, driver), Default::default()))
            })
            .unwrap();
            let task = worker
                .write(vec![PageWrite {
                    buf: page_of("write"),
                    at: FilePosition::new(0, 0),
                }])
                .unwrap();
            assert!(block_on(task).is_err());
            drop(worker);
            let probe = fs.open_existing(&path, true).unwrap();
            assert!(matches!(probe.try_lock(), Err(Error::Busy)));
        }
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

    #[cfg(feature = "simulation")]
    #[test]
    fn simulation_drains_cancelled_reads_and_executes_abandoned_writes() {
        TestSchedule::once(|| {
            let sim = crate::sim::Simulation::manual(23);
            let file = sim
                .file_system()
                .open_cache_file("cache".as_ref(), false)
                .unwrap();
            let worker = IoWorker::new(NonZero::<u32>::MIN, vec![file]).unwrap();
            let at = FilePosition::new(0, 0);
            let cancel_read = || drop(worker.read_at(page_of(""), at).unwrap());
            cancel_read();
            cancel_read();
            assert_eq!(sim.pending_io_count(), 2);
            assert_eq!(sim.run_until_idle(), 0);
            assert!(!sim.has_pending_work());

            cancel_read();
            drop(
                worker
                    .write(vec![PageWrite {
                        buf: page_of("data"),
                        at,
                    }])
                    .unwrap(),
            );
            cancel_read();
            assert_eq!(sim.pending_io_count(), 3);
            assert_eq!(sim.run_until_idle(), 1);
            assert!(!sim.has_pending_work());
            assert_eq!(sim.io_stats().chunk_reads(), 0);
            assert_eq!(sim.io_stats().chunk_writes(), 1);
            assert_eq!(&sim.read_file("cache").unwrap()[..4], b"data");
        });
    }

    #[test]
    fn basic_io_worker_test() {
        TestSchedule::check(|| {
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
        TestSchedule::check(|| {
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
        TestSchedule::check(|| {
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
                matches!(&err, Error::Io(io_err) if io_err.kind() == std::io::ErrorKind::UnexpectedEof),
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
        TestSchedule::check(|| {
            let io_worker =
                IoWorker::new(NonZero::new(u32::MAX).unwrap(), scratch_files(1)).unwrap();
            assert_eq!(io_worker.queue_depth().get(), u32::MAX);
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
        TestSchedule::check(|| {
            const THREADS: u64 = 4;
            const PAGES_PER_THREAD: u64 = 8;
            const QUEUE_DEPTH: u32 = 32;

            let io_worker =
                IoWorker::new(NonZero::new(QUEUE_DEPTH).unwrap(), scratch_files(1)).unwrap();

            let marker = |t: u64, i: u64| format!("t{t}-p{i}");

            let mut handles = Vec::with_capacity(THREADS as usize);
            for t in 0..THREADS {
                let worker = io_worker.clone();
                handles.push(thread::spawn(move || {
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
        TestSchedule::check(|| {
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
            let (done_tx, done_rx) = mpsc::channel();
            thread::spawn(move || {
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
        use crate::io::backend_loop::BackendLoop;
        use crate::io::backend_loop::CompletionEvent;
        use crate::io::backend_loop::IoDriver;
        use crate::io::backend_loop::SubmissionEntry;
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

            fn wait_for_progress(
                &mut self,
                _request_rx: Option<&mpsc::Receiver<WorkerRequest>>,
            ) -> crate::Result<()> {
                Ok(())
            }
        }

        TestSchedule::once(|| {
            let fs = FileSystem::default();
            #[cfg(not(feature = "shuttle"))]
            let _dir = tempfile::tempdir().unwrap();
            #[cfg(not(feature = "shuttle"))]
            let path_buf = _dir.path().join("locked.cache");
            #[cfg(not(feature = "shuttle"))]
            let path: &std::path::Path = &path_buf;
            #[cfg(feature = "shuttle")]
            let path: &Path = Path::new("locked.cache");

            let file = fs.open_cache_file(path, false).unwrap();
            file.try_lock().unwrap();
            let headroom_file = file.try_clone().unwrap();
            let unlock_on_drop = super::UnlockOnDrop::share(std::slice::from_ref(&file)).unwrap();

            let (dropped_tx, dropped_rx) = mpsc::channel();
            let worker = IoWorker::start(unlock_on_drop, move |rx| {
                Ok((
                    BackendLoop::new(
                        4,
                        rx,
                        FailingSubmitDriver {
                            _file: file,
                            dropped_tx: Some(dropped_tx),
                        },
                    ),
                    Default::default(),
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
        TestSchedule::check(|| {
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
        use std::task::Context;
        use std::task::Poll;
        use std::task::Wake;
        use std::task::Waker;
        use std::time::Duration;
        use std::time::Instant;

        use crate::io::backend_loop::BackendLoop;
        use crate::io::backend_loop::CompletionEvent;
        use crate::io::backend_loop::IoDriver;
        use crate::io::backend_loop::SubmissionEntry;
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
            fn wait_for_progress(
                &mut self,
                _: Option<&mpsc::Receiver<WorkerRequest>>,
            ) -> crate::Result<()> {
                if self.release_rx.recv().is_ok()
                    && let Some((user_data, len)) = self.inflight.take()
                {
                    self.completed = Some(CompletionEvent {
                        user_data,
                        result: len as i32,
                    });
                }
                Ok(())
            }
        }

        struct SelfDropWaker(StdMutex<Option<IoWorker>>, mpsc::Sender<(String, bool)>);
        impl Wake for SelfDropWaker {
            fn wake(self: Arc<Self>) {
                drop(self.0.lock().unwrap().take());
                let name = std::thread::current().name().unwrap_or("").to_owned();
                drop(self.1.send((name, std::thread::panicking())));
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("self-drop.cache");
        let fs = FileSystem::default();
        let file = fs.open_cache_file(&path, false).unwrap();
        file.try_lock().unwrap();
        let unlock = super::UnlockOnDrop::share(std::slice::from_ref(&file)).unwrap();
        let (release_tx, release_rx) = mpsc::channel();
        let worker = IoWorker::start(unlock, move |rx| {
            Ok((
                BackendLoop::new(
                    2,
                    rx,
                    GatedDriver {
                        _file: file,
                        inflight: None,
                        completed: None,
                        release_rx,
                    },
                ),
                Default::default(),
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
            ("t4-io-waker".into(), false)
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

    #[cfg(all(unix, not(feature = "shuttle")))]
    #[test]
    fn final_worker_drop_under_executor_lock_never_deadlocks_with_inflight_read_waker() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::Mutex as StdMutex;
        use std::sync::mpsc as std_mpsc;
        use std::task::Context;
        use std::task::Wake;
        use std::task::Waker;
        use std::time::Duration;

        use crate::io::file_system::FileSystem;

        struct LockingWake {
            lock: Arc<StdMutex<()>>,
            entered: std_mpsc::Sender<()>,
            finished: std_mpsc::Sender<()>,
        }

        impl Wake for LockingWake {
            fn wake(self: Arc<Self>) {
                self.entered.send(()).unwrap();
                let _guard = self.lock.lock().unwrap();
                self.finished.send(()).unwrap();
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mc6.cache");
        let fs = FileSystem::default();
        let file = fs.open_cache_file(&path, false).unwrap();
        file.set_size(PAGE_SIZE_U64).unwrap();
        file.try_lock().unwrap();
        let worker = IoWorker::new(std::num::NonZeroU32::MIN, vec![file]).unwrap();
        let pause = worker.pausing_next_read();
        let buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let mut read = Box::pin(worker.read_at(buf, FilePosition::new(0, 0)).unwrap());
        pause.wait_until_started();

        let lock = Arc::new(StdMutex::new(()));
        let (entered_tx, entered_rx) = std_mpsc::channel();
        let (finished_tx, finished_rx) = std_mpsc::channel();
        let waker = Waker::from(Arc::new(LockingWake {
            lock: Arc::clone(&lock),
            entered: entered_tx,
            finished: finished_tx,
        }));
        assert!(
            Pin::as_mut(&mut read)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);

        // Hold the executor task mutex while dropping the final `IoWorker` handle, releasing the
        // paused read so `t4-io-waker` enters `LockingWake::wake` and blocks on `lock`.
        let (locked_tx, locked_rx) = std_mpsc::channel();
        let (drop_done_tx, drop_done_rx) = std_mpsc::channel();
        let (unlock_lock_tx, unlock_lock_rx) = std_mpsc::channel();
        let lock_for_dropper = Arc::clone(&lock);
        let dropper = std::thread::spawn(move || {
            let guard = lock_for_dropper.lock().unwrap();
            locked_tx.send(()).unwrap();
            drop(worker);
            drop_done_tx.send(()).unwrap();
            unlock_lock_rx.recv().unwrap();
            drop(guard);
        });

        locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        pause.resume();
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("t4-io-waker must enter foreign waker");

        // Even while `LockingWake` is blocked on `lock`, `drop(worker)` must return promptly and
        // `UnlockOnDrop` must already have unlocked the cache file.
        drop_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("final IoWorker drop must not deadlock on blocked foreign waker");
        let probe = fs.open_existing(&path, true).unwrap();
        probe
            .try_lock()
            .expect("cache file flock must be unlocked before caller releases executor lock");

        unlock_lock_tx.send(()).unwrap();
        finished_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("relay thread finishes wake once executor lock releases");
        dropper.join().unwrap();

        let (completed_buf, read_len) = block_on(read).unwrap();
        assert_eq!(read_len, completed_buf.len());
    }

    #[cfg(all(unix, not(feature = "shuttle")))]
    #[test]
    fn orphaned_channel_read_dropped_with_receiver_dispatches_foreign_waker_on_relay() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::Mutex as StdMutex;
        use std::sync::mpsc as std_mpsc;
        use std::task::Context;
        use std::task::Wake;
        use std::task::Waker;
        use std::time::Duration;

        use crate::io::io_task::FileReadTask;
        use crate::io::waker_relay::WakerRelay;

        struct LockingWake {
            lock: Arc<StdMutex<()>>,
            thread_name: std_mpsc::Sender<Option<String>>,
        }

        impl Wake for LockingWake {
            fn wake(self: Arc<Self>) {
                let _guard = self.lock.lock().unwrap();
                drop(
                    self.thread_name
                        .send(std::thread::current().name().map(str::to_owned)),
                );
            }
        }

        let relay = Arc::new(WakerRelay::new("t4-orphan-read-relay"));
        assert!(relay.try_start().unwrap());
        let exited = relay.exited_flag();
        let (tx, rx) = mpsc::channel();
        let buf = AlignedBuf::new_zeroed(PAGE_SIZE_NZ_U32).unwrap();
        let mut read = Box::pin(
            FileReadTask::submit(
                &tx,
                Some(Arc::clone(&relay)),
                #[cfg(feature = "simulation")]
                None,
                buf,
                FilePosition::new(0, 0),
            )
            .unwrap(),
        );
        drop(tx);

        let lock = Arc::new(StdMutex::new(()));
        let (name_tx, name_rx) = std_mpsc::channel();
        let waker = Waker::from(Arc::new(LockingWake {
            lock: Arc::clone(&lock),
            thread_name: name_tx,
        }));
        assert!(
            Pin::as_mut(&mut read)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);

        // Hold `lock` while dropping `rx` on the current thread (modeling a late request queued
        // after `BackendLoop::fail_remaining_with` and dropped inside `Receiver::drop`).
        let guard = lock.lock().unwrap();
        drop(rx);
        drop(guard);

        assert_eq!(
            name_rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .as_deref(),
            Some("t4-orphan-read-relay")
        );
        assert!(block_on(read).is_err());
        relay.close();
        while !exited.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
    }
}
