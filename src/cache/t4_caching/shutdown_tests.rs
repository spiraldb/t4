#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
//! Extended multi-waker and writer-panic teardown verification for [`RemoteCache::shutdown`].

use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::time::Duration;

use pollster::block_on;

use super::tests::TestStorage;
use super::*;
use crate::cache::ChunkId;
use crate::cache::policy::Admit;
use crate::cache::policy::BlockRead;
use crate::cache::policy::ClockPolicy;
use crate::cache::policy::DiskHit;
use crate::cache::policy::FixedPlacementPolicy;
use crate::cache::policy::MemoryVictim;
use crate::cache::policy::PlacementPolicy;
use crate::cache::policy::Tier;

struct SignalWake(mpsc::Sender<()>);

impl Wake for SignalWake {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
}

struct TaskMutexWaker {
    task_mutex: Mutex<()>,
    woke_on_writer: AtomicBool,
    wake_entered_tx: Mutex<Option<mpsc::Sender<()>>>,
    wake_done_tx: Mutex<Option<mpsc::Sender<()>>>,
}

impl TaskMutexWaker {
    fn new() -> (Arc<Self>, Waker, mpsc::Receiver<()>, mpsc::Receiver<()>) {
        let (wake_entered_tx, wake_entered_rx) = mpsc::channel();
        let (wake_done_tx, wake_done_rx) = mpsc::channel();
        let state = Arc::new(Self {
            task_mutex: Mutex::new(()),
            woke_on_writer: AtomicBool::new(false),
            wake_entered_tx: Mutex::new(Some(wake_entered_tx)),
            wake_done_tx: Mutex::new(Some(wake_done_tx)),
        });
        let waker = Waker::from(Arc::clone(&state));
        (state, waker, wake_entered_rx, wake_done_rx)
    }
}

impl Wake for TaskMutexWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !matches!(
            std::thread::current().name(),
            Some("t4-disk-writer" | "t4-disk-waker")
        ) {
            return;
        }
        self.woke_on_writer.store(true, Ordering::Release);
        if let Some(tx) = self.wake_entered_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
        let _task_guard = self.task_mutex.lock().unwrap();
        if let Some(tx) = self.wake_done_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
    }
}

type EvictGate = Arc<Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>>;
type RemoteReadHook = Box<dyn Fn(&BlockRead<'_>) -> Option<Admit> + Send + Sync>;
type AdmitHook = Box<dyn Fn(Tier, ChunkId, crate::cache::BlockKey) + Send + Sync>;
type EvictHook = Box<dyn Fn(usize) + Send + Sync>;

/// Reusable passthrough [`PlacementPolicy`] wrapper for shutdown and writer-panic tests.
struct HookedPlacement<P> {
    inner: P,
    on_remote_read: Option<RemoteReadHook>,
    on_admit: Option<AdmitHook>,
    on_disk_evict: Option<EvictHook>,
    force_spill: bool,
}

impl<P: PlacementPolicy> HookedPlacement<P> {
    fn new(inner: P) -> Self {
        Self {
            inner,
            on_remote_read: None,
            on_admit: None,
            on_disk_evict: None,
            force_spill: false,
        }
    }

    fn with_remote_read(
        mut self,
        hook: impl Fn(&BlockRead<'_>) -> Option<Admit> + Send + Sync + 'static,
    ) -> Self {
        self.on_remote_read = Some(Box::new(hook));
        self
    }

    fn with_on_admit(
        mut self,
        hook: impl Fn(Tier, ChunkId, crate::cache::BlockKey) + Send + Sync + 'static,
    ) -> Self {
        self.on_admit = Some(Box::new(hook));
        self
    }

    fn with_disk_evict(mut self, hook: impl Fn(usize) + Send + Sync + 'static) -> Self {
        self.on_disk_evict = Some(Box::new(hook));
        self
    }

    fn with_evict_gate(self, gate: EvictGate) -> Self {
        self.with_disk_evict(move |_| {
            let maybe_gate = gate.lock().unwrap().take();
            if let Some((entered_tx, release_rx)) = maybe_gate {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            }
        })
    }

    fn forcing_spill(mut self) -> Self {
        self.force_spill = true;
        self
    }
}

impl<P: PlacementPolicy> PlacementPolicy for HookedPlacement<P> {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.inner.on_memory_hit(chunk, read);
    }
    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.inner.on_disk_hit(chunk, read)
    }
    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        self.on_remote_read
            .as_ref()
            .and_then(|hook| hook(read))
            .unwrap_or_else(|| self.inner.on_remote_read(read))
    }
    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: crate::cache::BlockKey) {
        if let Some(hook) = &self.on_admit {
            hook(tier, chunk, block);
        }
        self.inner.on_admit(tier, chunk, block);
    }
    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.inner.pick_memory_victims(count)
    }
    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        if let Some(hook) = &self.on_disk_evict {
            hook(count);
        }
        self.inner.pick_disk_victims(count)
    }
    fn spill_to_disk_when_memory_full(&self) -> bool {
        self.force_spill || self.inner.spill_to_disk_when_memory_full()
    }
}

struct GatedDiskEvict;

impl GatedDiskEvict {
    /// Polls a single-poll `UniformSource` read to `Ready`, enqueuing `key` into `DiskQueue`
    /// without blocking on an executor.
    fn poll_ready_read(cache: &RemoteCache, key: &str) {
        use std::task::Context;
        use std::task::Poll;
        use std::task::Waker;

        let file = cache.open(key, Some("v1".into()), crate::cache::BLOCK_SIZE_U64);
        let mut cx = Context::from_waker(Waker::noop());
        let mut fut = std::pin::pin!(file.read(0..4096, None));
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    }

    /// Builds a 1-chunk disk cache with `queue_depth = 1`, warms its sole disk chunk, and
    /// parks `t4-disk-writer` inside `pick_disk_victims` on an `"in-flight"` landing.
    fn build_and_park(
        dir: &std::path::Path,
        name: &str,
        source: Arc<TestStorage>,
    ) -> (RemoteCache, mpsc::Sender<()>) {
        let (cache, _, _, release_tx, _) = Self::build_and_park_with_gate(dir, name, source);
        (cache, release_tx)
    }

    /// Parks `t4-disk-writer` on `"q-0"` and fills the sole `DiskQueue` slot with `"q-1"` so
    /// the next landing deterministically enters `waiting_landings`.
    fn build_and_fill_queue(
        dir: &std::path::Path,
        name: &str,
        source: Arc<TestStorage>,
    ) -> (RemoteCache, mpsc::Sender<()>) {
        let (cache, release_tx) = Self::build_and_park(dir, name, source);
        Self::poll_ready_read(&cache, "q-1");
        (cache, release_tx)
    }

    fn build_and_park_with_gate(
        dir: &std::path::Path,
        name: &str,
        source: Arc<TestStorage>,
    ) -> (
        RemoteCache,
        std::path::PathBuf,
        std::path::PathBuf,
        mpsc::Sender<()>,
        EvictGate,
    ) {
        use std::sync::mpsc;
        use std::time::Duration;

        let mib = crate::cache::BLOCK_SIZE_U64;
        let cache_path = dir.join(format!("{name}.cache"));
        let log_path = dir.join(format!("{name}.log"));
        let gate: EvictGate = Arc::new(Mutex::new(None));
        let gate_for_policy = Arc::clone(&gate);
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 * mib)
            .with_disk_file(&cache_path, mib)
            .with_log_file(&log_path)
            .with_queue_depth(1)
            .with_direct_io(false)
            .with_placement_policy(move |sizes| {
                HookedPlacement::new(FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .with_evict_gate(Arc::clone(&gate_for_policy))
            })
            .build()
            .unwrap();

        let warm = cache.open("warm", Some("v1".into()), mib);
        assert_eq!(block_on(warm.read(0..4096, None)).unwrap().len(), 4096);
        drop(warm);
        cache
            .inner
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *gate.lock().unwrap() = Some((entered_tx, release_rx));

        Self::poll_ready_read(&cache, "q-0");
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("t4-disk-writer enters pick_disk_victims for q-0");

        (cache, cache_path, log_path, release_tx, gate)
    }
}

#[test]
fn threaded_os_shutdown_polled_from_disk_queue_waiter_and_dropping_last_cache_does_not_self_join() {
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Wake;
    use std::task::Waker;
    use std::time::Duration;

    struct ShutdownOnWake {
        live_read: Mutex<Option<BoxFuture<'static, ()>>>,
        shutdown_fut: Mutex<Option<BoxFuture<'static, crate::Result<()>>>>,
        q1_release_tx: Mutex<Option<mpsc::Sender<()>>>,
        saw_pending_on_waker_thread: AtomicBool,
        completed_on_writer_thread: AtomicBool,
        panicked: AtomicBool,
        done_tx: mpsc::Sender<()>,
        writer_exit_rx: Mutex<Option<mpsc::Receiver<()>>>,
    }

    impl Wake for ShutdownOnWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let thread_name = std::thread::current().name().map(str::to_owned);
            if !matches!(
                thread_name.as_deref(),
                Some("t4-disk-writer" | "t4-disk-waker")
            ) {
                return;
            }
            // Drop the live `waiting_landings` read once woken so `shutdown_fut` becomes the
            // sole remaining `RemoteCache` owner before `finish_writer` runs.
            *self.live_read.lock().unwrap() = None;
            let wait_before_exit = {
                let mut guard = self.shutdown_fut.lock().unwrap();
                let Some(fut) = guard.as_mut() else {
                    return;
                };
                let waker = Waker::from(Arc::clone(self));
                let mut cx = Context::from_waker(&waker);
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    fut.as_mut().poll(&mut cx)
                })) {
                    Ok(Poll::Ready(res)) => {
                        res.unwrap();
                        // Dropping `*guard = None` here drops the LAST `RemoteCache` handle
                        // inline on `t4-disk-writer`.
                        *guard = None;
                        if thread_name.as_deref() == Some("t4-disk-writer") {
                            self.completed_on_writer_thread
                                .store(true, Ordering::Release);
                        }
                        let _ = self.done_tx.send(());
                        true
                    }
                    Ok(Poll::Pending) => {
                        if thread_name.as_deref() == Some("t4-disk-waker") {
                            self.saw_pending_on_waker_thread
                                .store(true, Ordering::Release);
                        }
                        if let Some(tx) = self.q1_release_tx.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        false
                    }
                    Err(_) => {
                        *guard = None;
                        self.panicked.store(true, Ordering::Release);
                        let _ = self.done_tx.send(());
                        false
                    }
                }
            };
            if wait_before_exit && let Some(rx) = self.writer_exit_rx.lock().unwrap().take() {
                let _ = rx.recv();
            }
        }
    }

    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::bytes(Bytes::from(vec![0x5Au8; mib as usize]));
    let (cache, cache_path, log_path, release_tx, gate) =
        GatedDiskEvict::build_and_park_with_gate(dir.path(), "threaded", Arc::clone(&source));

    // Fill the 1-slot `DiskQueue` while `t4-disk-writer` is parked on `q-0`.
    GatedDiskEvict::poll_ready_read(&cache, "q-1");

    let (done_tx, done_rx) = mpsc::channel();
    let (writer_exit_tx, writer_exit_rx) = mpsc::channel();
    let (q1_entered_tx, _q1_entered_rx) = mpsc::channel();
    let (q1_release_tx, q1_release_rx) = mpsc::channel();
    let f2 = cache.open("q-2", Some("v1".into()), mib);
    let mut fut2: BoxFuture<'static, ()> = Box::pin(async move {
        drop(f2.read(0..4096, None).await);
    });
    let shutdown_cache = cache.clone();
    let probe = Arc::new(ShutdownOnWake {
        live_read: Mutex::new(None),
        shutdown_fut: Mutex::new(Some(Box::pin(
            async move { shutdown_cache.shutdown().await },
        ))),
        q1_release_tx: Mutex::new(Some(q1_release_tx)),
        saw_pending_on_waker_thread: AtomicBool::new(false),
        completed_on_writer_thread: AtomicBool::new(false),
        panicked: AtomicBool::new(false),
        done_tx,
        writer_exit_rx: Mutex::new(Some(writer_exit_rx)),
    });

    // With the 1-slot queue full, `q-2` deterministically parks in `waiting_landings` with
    // `probe` as its waker; keep `fut2` alive inside `probe` until `waiting_landings` wakes.
    let probe_waker = Waker::from(Arc::clone(&probe));
    let mut probe_cx = Context::from_waker(&probe_waker);
    assert!(fut2.as_mut().poll(&mut probe_cx).is_pending());
    *probe.live_read.lock().unwrap() = Some(fut2);

    // Hold `q-1` inside `pick_disk_victims` until `probe`'s first poll on `t4-disk-waker`
    // registers its waiter in `shutdown_wakers`.
    *gate.lock().unwrap() = Some((q1_entered_tx, q1_release_rx));

    // Drop every test-thread cache handle before unblocking `t4-disk-writer` so once `probe`
    // drops `live_read` on its first wake, `probe.shutdown_fut` holds the last `RemoteCache`.
    drop(cache);

    release_tx.send(()).unwrap();
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("shutdown future completes on t4-disk-writer");

    assert!(
        !probe.panicked.load(Ordering::Acquire),
        "shutdown and last-handle Drop on t4-disk-writer must not self-join panic"
    );
    assert!(
        probe.saw_pending_on_waker_thread.load(Ordering::Acquire),
        "probe must be woken from waiting_landings on t4-disk-waker while writer is active"
    );
    assert!(
        probe.completed_on_writer_thread.load(Ordering::Acquire),
        "probe must finish shutdown and drop the last RemoteCache on t4-disk-writer"
    );

    // Reopen BEFORE letting `t4-disk-writer` unwind out of `wake_by_ref`: proves `CacheFiles`
    // and its exclusive `flock` dropped synchronously when `*guard = None` ran.
    let reopened = RemoteCache::builder(source)
        .with_memory_capacity(4 * mib)
        .with_disk_file(&cache_path, mib)
        .with_log_file(&log_path)
        .with_direct_io(false)
        .build()
        .unwrap();
    writer_exit_tx.send(()).unwrap();
    block_on(reopened.shutdown()).unwrap();
}

#[test]
fn threaded_os_concurrent_shutdown_poll_and_drop_under_task_mutex_does_not_deadlock() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::bytes(Bytes::from(vec![0x3Cu8; mib as usize]));

    // Sub-case A: executor holds `task_mutex` across first `shutdown()` poll (`Pending`),
    // `t4-disk-writer` reaches `writer_finished` and blocks inside `Waker::wake` waiting for
    // `task_mutex`, and the executor re-polls `shutdown()` to `Ready` AND drops the last
    // `RemoteCache` while still holding `task_mutex`.
    {
        let (cache, release_tx) =
            GatedDiskEvict::build_and_park(dir.path(), "task-mutex-repoll", Arc::clone(&source));
        let (state, waker, wake_entered_rx, wake_done_rx) = TaskMutexWaker::new();
        let mut cx = Context::from_waker(&waker);

        let task_guard = state.task_mutex.lock().unwrap();
        let shutdown_cache = cache.clone();
        let mut shutdown_fut = Box::pin(async move { shutdown_cache.shutdown().await });
        assert!(shutdown_fut.as_mut().poll(&mut cx).is_pending());

        release_tx.send(()).unwrap();
        wake_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("t4-disk-writer enters Waker::wake after setting writer_finished");

        assert!(matches!(
            shutdown_fut.as_mut().poll(&mut cx),
            Poll::Ready(Ok(()))
        ));
        drop(shutdown_fut);
        drop(cache);
        drop(task_guard);

        wake_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("t4-disk-writer finishes Waker::wake once task_mutex releases");
    }

    // Sub-case B: executor polls `shutdown()` (`Pending`), cancels `shutdown_fut`, and enters
    // `drop(cache)` (`DiskWriter::stop()`) while holding `task_mutex` BEFORE `t4-disk-writer`
    // is released; cancelling `shutdown_fut` removes its waker and `Drop` finishes cleanly.
    {
        let (cache, release_tx) = GatedDiskEvict::build_and_park(
            dir.path(),
            "task-mutex-cancel-shutdown",
            Arc::clone(&source),
        );
        let (state, waker, ..) = TaskMutexWaker::new();
        let mut cx = Context::from_waker(&waker);

        let task_guard = state.task_mutex.lock().unwrap();
        let shutdown_cache = cache.clone();
        let mut shutdown_fut = Box::pin(async move { shutdown_cache.shutdown().await });
        assert!(shutdown_fut.as_mut().poll(&mut cx).is_pending());
        drop(shutdown_fut);

        release_tx.send(()).unwrap();
        drop(cache);
        drop(task_guard);
        assert!(
            !state.woke_on_writer.load(Ordering::Acquire),
            "cancelled shutdown future must remove its waker from shutdown_wakers"
        );
    }

    // Sub-case C: executor polls a queue-full read (`waiting_landings` -> `Pending`) under
    // `task_mutex`, cancels the read future, and drops the last `RemoteCache` while still
    // holding `task_mutex` BEFORE `t4-disk-writer` pops the next batch.
    {
        let (cache, release_tx) = GatedDiskEvict::build_and_fill_queue(
            dir.path(),
            "task-mutex-cancel-read",
            Arc::clone(&source),
        );
        let (state, waker, ..) = TaskMutexWaker::new();
        let mut cx = Context::from_waker(&waker);

        let task_guard = state.task_mutex.lock().unwrap();
        let f2 = cache.open("q-2", Some("v1".into()), mib);
        let mut fut2 = Box::pin(f2.read(0..4096, None));
        assert!(fut2.as_mut().poll(&mut cx).is_pending());
        drop(fut2);
        drop(f2);

        release_tx.send(()).unwrap();
        drop(cache);
        drop(task_guard);
        assert!(
            !state.woke_on_writer.load(Ordering::Acquire),
            "cancelled waiting_landings read must remove its waker before batch drain"
        );
    }

    // Sub-case D: `take_all()` transfers the `waiting_landings` waker and blocks inside
    // `Waker::wake()` waiting for `task_mutex` BEFORE the executor cancels the read and drops
    // the last `RemoteCache` under `task_mutex`. Because `t4-disk-waker` dispatches wakers off
    // `t4-disk-writer`, `drop(cache)` finishes without deadlocking while `task_mutex` is held.
    {
        let (cache, release_tx) =
            GatedDiskEvict::build_and_fill_queue(dir.path(), "task-mutex-post-take-cancel", source);
        let (state, waker, wake_entered_rx, wake_done_rx) = TaskMutexWaker::new();
        let mut cx = Context::from_waker(&waker);

        let task_guard = state.task_mutex.lock().unwrap();
        let f2 = cache.open("q-2", Some("v1".into()), mib);
        let mut fut2 = Box::pin(f2.read(0..4096, None));
        assert!(fut2.as_mut().poll(&mut cx).is_pending());

        // Unblock `t4-disk-writer` while holding `task_guard`: `take_all()` transfers `waker`
        // to `t4-disk-waker`, which enters `wake_by_ref` and blocks on `task_mutex`.
        release_tx.send(()).unwrap();
        wake_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("waker entered after take_all() while executor holds task_mutex");

        // Cancel `fut2` and drop the final `RemoteCache` handle under `task_mutex`.
        drop(fut2);
        drop(f2);
        drop(cache);
        drop(task_guard);

        wake_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("t4-disk-waker completes wake once task_mutex releases");
    }
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "Older Clippy versions count the assertions in this scenario."
)]
fn threaded_os_writer_panic_unblocks_waiting_read_shutdown_and_drop() {
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Wake;
    use std::task::Waker;
    use std::time::Duration;

    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let data = Bytes::from(vec![0x6Bu8; mib as usize]);
    let source = TestStorage::bytes(data.clone());

    // 1. Writer panics while both a `waiting_landings` read and `shutdown()` are pending:
    // both waiters wake, the read finishes with correct bytes, `shutdown().await` returns an
    // error, and dropping `cache` returns without hanging or panicking.
    {
        let gate: EvictGate = Arc::new(Mutex::new(None));
        let gate_for_policy = Arc::clone(&gate);
        let panic_flag = Arc::new(AtomicBool::new(false));
        let panic_for_policy = Arc::clone(&panic_flag);
        let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
            .with_memory_capacity(4 * mib)
            .with_disk_file(dir.path().join("panic-async.cache"), mib)
            .with_log_file(dir.path().join("panic-async.log"))
            .with_queue_depth(1)
            .with_direct_io(false)
            .with_placement_policy(move |sizes| {
                let panic_flag = Arc::clone(&panic_for_policy);
                HookedPlacement::new(FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .with_evict_gate(Arc::clone(&gate_for_policy))
                    .with_on_admit(move |tier, _, _| {
                        assert!(
                            !(tier == Tier::Disk && panic_flag.load(Ordering::Acquire)),
                            "injected disk on_admit panic"
                        );
                    })
            })
            .build()
            .unwrap();

        let warm = cache.open("warm", Some("v1".into()), mib);
        assert_eq!(block_on(warm.read(0..4096, None)).unwrap().len(), 4096);
        drop(warm);
        cache
            .inner
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *gate.lock().unwrap() = Some((entered_tx, release_rx));
        panic_flag.store(true, Ordering::Release);

        GatedDiskEvict::poll_ready_read(&cache, "q-0");
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        GatedDiskEvict::poll_ready_read(&cache, "q-1");

        let (read_wake_tx, read_wake_rx) = mpsc::channel();
        let read_waker = Waker::from(Arc::new(SignalWake(read_wake_tx)));
        let mut read_cx = Context::from_waker(&read_waker);
        let f2 = cache.open("q-2", Some("v1".into()), mib);
        let mut fut2 = Box::pin(f2.read(0..4096, None));
        assert!(fut2.as_mut().poll(&mut read_cx).is_pending());

        let (shut_wake_tx, shut_wake_rx) = mpsc::channel();
        let shut_waker = Waker::from(Arc::new(SignalWake(shut_wake_tx)));
        let mut shut_cx = Context::from_waker(&shut_waker);
        let mut shut_fut = Box::pin(cache.shutdown());
        assert!(shut_fut.as_mut().poll(&mut shut_cx).is_pending());

        release_tx.send(()).unwrap();
        read_wake_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        shut_wake_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        assert_eq!(
            match fut2.as_mut().poll(&mut read_cx) {
                Poll::Ready(Ok(bytes)) => bytes,
                other => panic!("expected waiting read to finish after writer panic: {other:?}"),
            },
            data.slice(0..4096)
        );
        let shut_res = match shut_fut.as_mut().poll(&mut shut_cx) {
            Poll::Ready(res) => res,
            Poll::Pending => panic!("shutdown must finish after writer panic"),
        };
        assert!(
            matches!(shut_res, Err(crate::Error::Io(_))),
            "shutdown must report writer panic error, got {shut_res:?}"
        );
        let log_after_panic_shutdown = std::fs::read(dir.path().join("panic-async.log")).unwrap();

        // Reading a brand-new path after `on_admit` panicked must succeed without encountering
        // a poisoned `PersistenceLog` mutex.
        let post_panic = cache.open("after-on-admit-panic", Some("v1".into()), mib);
        assert_eq!(
            block_on(post_panic.read(0..4096, None)).unwrap(),
            data.slice(0..4096)
        );
        drop(post_panic);
        #[cfg(feature = "object-store")]
        assert_eq!(
            cache
                .inner
                .cache_store()
                .local_cache()
                .unwrap()
                .pending_log_metadata_counts(),
            (0, 0)
        );
        assert!(matches!(
            block_on(cache.shutdown()),
            Err(crate::Error::Io(_))
        ));

        drop(shut_fut);
        drop(fut2);
        drop(f2);
        drop(cache);
        assert_eq!(
            std::fs::read(dir.path().join("panic-async.log")).unwrap(),
            log_after_panic_shutdown
        );
    }

    // 3. A panicking waker registered in `waiting_landings` or `shutdown_wakers` during normal
    // operation is isolated per waker so sibling waiters still receive their wakeups.
    {
        struct PanicWake(AtomicBool);
        impl Wake for PanicWake {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Release);
                panic!("injected waiting_landings / shutdown waker panic");
            }
        }

        let (cache, release_tx) = GatedDiskEvict::build_and_fill_queue(
            dir.path(),
            "panicking-sibling-waker",
            Arc::clone(&source),
        );

        let panic_read_flag = Arc::new(PanicWake(AtomicBool::new(false)));
        let panic_read_waker = Waker::from(Arc::clone(&panic_read_flag));
        let mut panic_read_cx = Context::from_waker(&panic_read_waker);
        let f2 = cache.open("q-2", Some("v1".into()), mib);
        let mut fut2 = std::pin::pin!(f2.read(0..4096, None));
        assert!(fut2.as_mut().poll(&mut panic_read_cx).is_pending());

        let (sibling_read_tx, sibling_read_rx) = mpsc::channel();
        let sibling_read_waker = Waker::from(Arc::new(SignalWake(sibling_read_tx)));
        let mut sibling_read_cx = Context::from_waker(&sibling_read_waker);
        let f3 = cache.open("q-3", Some("v1".into()), mib);
        let mut fut3 = std::pin::pin!(f3.read(0..4096, None));
        assert!(fut3.as_mut().poll(&mut sibling_read_cx).is_pending());

        let panic_shut_flag = Arc::new(PanicWake(AtomicBool::new(false)));
        let panic_shut_waker = Waker::from(Arc::clone(&panic_shut_flag));
        let mut panic_shut_cx = Context::from_waker(&panic_shut_waker);
        let mut shut1 = std::pin::pin!(cache.shutdown());
        assert!(shut1.as_mut().poll(&mut panic_shut_cx).is_pending());

        let (sibling_shut_tx, sibling_shut_rx) = mpsc::channel();
        let sibling_shut_waker = Waker::from(Arc::new(SignalWake(sibling_shut_tx)));
        let mut sibling_shut_cx = Context::from_waker(&sibling_shut_waker);
        let mut shut2 = std::pin::pin!(cache.shutdown());
        assert!(shut2.as_mut().poll(&mut sibling_shut_cx).is_pending());

        release_tx.send(()).unwrap();
        sibling_read_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("sibling waiting_landings waker must fire despite panicking waker");
        sibling_shut_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("sibling shutdown waker must fire despite panicking waker");
        assert!(panic_read_flag.0.load(Ordering::Acquire));
        assert!(panic_shut_flag.0.load(Ordering::Acquire));

        assert_eq!(block_on(fut2).unwrap(), data.slice(0..4096));
        assert_eq!(block_on(fut3).unwrap(), data.slice(0..4096));
        assert!(block_on(shut1).is_ok());
        assert!(block_on(shut2).is_ok());
    }

    // 2. Synchronous `Drop` without `shutdown()` also unblocks when the writer panics and never
    // flushes post-panic pending `Path` entries to `<log>`.
    {
        let panic_flag = Arc::new(AtomicBool::new(false));
        let panic_for_policy = Arc::clone(&panic_flag);
        let sync_log_path = dir.path().join("panic-sync.log");
        let cache = RemoteCache::builder(source)
            .with_memory_capacity(4 * mib)
            .with_disk_file(dir.path().join("panic-sync.cache"), mib)
            .with_log_file(&sync_log_path)
            .with_direct_io(false)
            .with_placement_policy(move |sizes| {
                let panic_flag = Arc::clone(&panic_for_policy);
                HookedPlacement::new(FixedPlacementPolicy::new(sizes, Admit::Disk)).with_on_admit(
                    move |tier, _, _| {
                        assert!(
                            !(tier == Tier::Disk && panic_flag.load(Ordering::Acquire)),
                            "injected disk on_admit panic"
                        );
                    },
                )
            })
            .build()
            .unwrap();

        let warm = cache.open("warm-sync", Some("v1".into()), mib);
        assert_eq!(
            block_on(warm.read(0..4096, None)).unwrap(),
            data.slice(0..4096)
        );
        drop(warm);
        cache
            .inner
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();

        panic_flag.store(true, Ordering::Release);
        let f = cache.open("boom", Some("v1".into()), mib);
        assert_eq!(
            block_on(f.read(0..4096, None)).unwrap(),
            data.slice(0..4096)
        );
        drop(f);
        cache
            .inner
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();
        let log_after_panic = std::fs::read(&sync_log_path).unwrap();

        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let post = cache.open("after-boom-before-drop", Some("v1".into()), mib);
            drop(block_on(post.read(0..4096, None)).unwrap());
            drop(post);
            drop(cache);
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("synchronous Drop must not hang after writer panic");
        assert_eq!(
            std::fs::read(&sync_log_path).unwrap(),
            log_after_panic,
            "synchronous Drop after writer panic must not flush unverified pending tail entries"
        );
    }
}

#[test]
fn disk_writer_panic_returns_memory_victims_to_policy_without_double_panic() {
    use std::sync::atomic::AtomicBool;

    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let data = Bytes::from(vec![0x99u8; mib as usize]);
    let source = TestStorage::bytes(data.clone());

    for panic_readmit in [false, true] {
        let gate_panic_evict = Arc::new(AtomicBool::new(false));
        let gate_panic_readmit = Arc::new(AtomicBool::new(false));
        let pe = Arc::clone(&gate_panic_evict);
        let pr = Arc::clone(&gate_panic_readmit);
        let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
            .with_memory_capacity(mib)
            .with_disk_file(dir.path().join(format!("armed-{panic_readmit}.cache")), mib)
            .with_direct_io(false)
            .with_placement_policy(move |sizes| {
                let pe = Arc::clone(&pe);
                let pr = Arc::clone(&pr);
                HookedPlacement::new(ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks()))
                    .with_remote_read(|read| (read.path() == b"a").then_some(Admit::Disk))
                    .with_on_admit(move |tier, _, _| {
                        assert!(
                            !(tier == Tier::Memory && pr.swap(false, Ordering::AcqRel)),
                            "injected memory re-admit panic before policy records chunk"
                        );
                    })
                    .with_disk_evict(move |_| {
                        assert!(
                            !pe.swap(false, Ordering::AcqRel),
                            "injected disk eviction panic"
                        );
                    })
                    .forcing_spill()
            })
            .build()
            .unwrap();

        // 1. Place `"a"` explicitly on the sole disk chunk (`Admit::Disk`) and `"b"` on the
        // sole memory chunk (`Admit::Memory`), so both 1-chunk tiers are deterministically full.
        for key in ["a", "b"] {
            let f = cache.open(key, Some("v1".into()), mib);
            assert_eq!(
                block_on(f.read(0..4096, None)).unwrap(),
                data.slice(0..4096)
            );
            cache
                .inner
                .cache_store()
                .local_cache()
                .unwrap()
                .wait_for_disk_writes();
        }

        gate_panic_evict.store(true, Ordering::Release);
        gate_panic_readmit.store(panic_readmit, Ordering::Release);

        // Reading `c` picks memory victim `b` into `PendingDisk`; `write_disk_batch` panics in
        // `pick_disk_victims` and returns `b` to `ClockPolicy` without double-panicking!
        let fc = cache.open("c", Some("v1".into()), mib);
        assert_eq!(
            block_on(fc.read(0..4096, None)).unwrap(),
            data.slice(0..4096)
        );
        assert!(block_on(cache.shutdown()).is_err());

        // Now with the disk writer panicked, reading `d` must still evict the returned memory
        // chunk and admit `d` into memory!
        let fd = cache.open("d", Some("v1".into()), mib);
        assert_eq!(
            block_on(fd.read(0..4096, None)).unwrap(),
            data.slice(0..4096)
        );
        assert_eq!(
            fd.try_read_memory(0..4096).as_deref(),
            Some(&data[..4096]),
            "cache with 1 memory chunk must still evict and admit into memory after writer panic"
        );
    }
}

#[test]
fn blocked_landing_waker_does_not_stall_independent_shutdown() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let source = TestStorage::bytes(Bytes::from(vec![0x42u8; mib as usize]));
    let (cache, release_tx) =
        GatedDiskEvict::build_and_fill_queue(dir.path(), "blocked-landing", source);

    let (landing_state, landing_waker, entered_rx, _done_rx) = TaskMutexWaker::new();
    let hold_guard = landing_state.task_mutex.lock().unwrap();
    let mut landing_cx = Context::from_waker(&landing_waker);

    let f2 = cache.open("q-2", Some("v1".into()), mib);
    let mut fut2 = Box::pin(f2.read(0..4096, None));
    assert!(fut2.as_mut().poll(&mut landing_cx).is_pending());

    // Register an independent `shutdown()` waiter BEFORE releasing the writer.
    let (shutdown_woke_tx, shutdown_woke_rx) = mpsc::channel();
    let shutdown_waker = Waker::from(Arc::new(SignalWake(shutdown_woke_tx)));
    let mut shutdown_cx = Context::from_waker(&shutdown_waker);
    let mut shutdown_fut = std::pin::pin!(cache.shutdown());
    assert!(shutdown_fut.as_mut().poll(&mut shutdown_cx).is_pending());

    // Release `t4-disk-writer`: `t4-disk-waker` blocks on `hold_guard`, while `shutdown()`
    // must still receive its wake and complete BEFORE `hold_guard` is released!
    release_tx.send(()).unwrap();
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("landing waker blocks on t4-disk-waker");
    shutdown_woke_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("shutdown waiter wakes independently while landing waker is blocked");
    assert!(matches!(
        shutdown_fut.as_mut().poll(&mut shutdown_cx),
        Poll::Ready(Ok(()))
    ));

    drop(fut2);
    drop(hold_guard);
}

#[test]
fn post_shutdown_reads_serve_hits_without_growing_sealed_persistence_log() {
    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("sealed.cache");
    let log_path = dir.path().join("sealed.log");
    let data = Bytes::from(vec![0x7Du8; mib as usize]);
    let source = TestStorage::bytes(data.clone());

    let cache = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 * mib)
        .with_disk_file(&cache_path, 4 * mib)
        .with_log_file(&log_path)
        .with_direct_io(false)
        .with_placement_policy(|sizes| {
            HookedPlacement::new(FixedPlacementPolicy::new(sizes, Admit::Memory))
                .with_remote_read(|read| (read.path() == b"disk-file").then_some(Admit::Disk))
        })
        .build()
        .unwrap();

    let ram = cache.open("ram-file", Some("v1".into()), mib);
    let disk = cache.open("disk-file", Some("v1".into()), mib);
    assert_eq!(
        block_on(ram.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    assert_eq!(
        block_on(disk.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    assert_eq!(
        source.get_count(),
        2,
        "cold RAM and disk reads each fetch once"
    );
    cache
        .inner
        .cache_store()
        .local_cache()
        .unwrap()
        .wait_for_disk_writes();

    // Shutdown drains writes and seals the persistence log.
    block_on(cache.shutdown()).unwrap();
    let log_after_shutdown = std::fs::read(&log_path).unwrap();

    // Post-shutdown reads still serve RAM hits and disk hits with zero remote fetches,
    // and brand-new remote misses do not append new `Path` records to the sealed log file.
    let gets_before_post_shutdown_hits = source.get_count();
    assert_eq!(
        block_on(ram.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    assert_eq!(
        block_on(disk.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    assert_eq!(
        source.get_count(),
        gets_before_post_shutdown_hits,
        "post-shutdown RAM and disk hits must trigger 0 remote fetches"
    );
    for i in 0..16u32 {
        let fresh = cache.open(format!("post-shutdown-{i}"), Some("v1".into()), mib);
        assert_eq!(
            block_on(fresh.read(0..4096, None)).unwrap(),
            data.slice(0..4096)
        );
    }
    assert_eq!(
        source.get_count(),
        gets_before_post_shutdown_hits + 16,
        "brand-new post-shutdown keys miss to remote storage"
    );
    assert_eq!(
        std::fs::read(&log_path).unwrap(),
        log_after_shutdown,
        "sealed log must not grow during post-shutdown reads"
    );

    // Second shutdown and final Drop must remain idempotent and leave log bytes identical.
    block_on(cache.shutdown()).unwrap();
    drop((ram, disk, cache));
    assert_eq!(
        std::fs::read(&log_path).unwrap(),
        log_after_shutdown,
        "Drop after sealed shutdown must not append post-shutdown Path records"
    );

    // Reopening replays `disk-file` cleanly from the sealed log with zero remote fetches.
    let gets_before_reopen_hit = source.get_count();
    let reopened = RemoteCache::builder(Arc::<TestStorage>::clone(&source))
        .with_memory_capacity(4 * mib)
        .with_disk_file(&cache_path, 4 * mib)
        .with_log_file(&log_path)
        .with_direct_io(false)
        .build()
        .unwrap();
    let warmed = reopened.open("disk-file", Some("v1".into()), mib);
    assert_eq!(
        block_on(warmed.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    assert_eq!(
        source.get_count(),
        gets_before_reopen_hit,
        "warm-reopened disk hit must trigger 0 remote fetches"
    );
    block_on(reopened.shutdown()).unwrap();
}

#[cfg(feature = "object-store")]
#[test]
fn post_shutdown_mutation_after_fifo_eviction_invalidates_sealed_log_across_larger_reopen() {
    use object_store::ObjectStore;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;

    use crate::T4Caching;

    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("mc39.cache");
    let log_path = dir.path().join("mc39.log");
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    let path_a = Path::from("mc39-a.bin");
    let path_b = Path::from("mc39-b.bin");
    let data_a = Bytes::from(vec![0xA1u8; mib as usize]);
    let data_b = Bytes::from(vec![0xB2u8; mib as usize]);
    block_on(inner.put(&path_a, data_a.clone().into())).unwrap();
    block_on(inner.put(&path_b, data_b.clone().into())).unwrap();
    let stale_meta_a = block_on(inner.head(&path_a)).unwrap();

    let build = |max_paths: usize| {
        T4Caching::builder(Arc::clone(&inner))
            .with_memory_capacity(2 * mib)
            .with_disk_file(&cache_path, 4 * mib)
            .with_log_file(&log_path)
            .with_max_tracked_paths(max_paths)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };

    {
        let store = build(1);
        assert_eq!(
            block_on(store.get_range(&path_a, 0..4096)).unwrap(),
            data_a.slice(0..4096)
        );
        store
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();
        // Reading `path_b` with `max_tracked_paths = 1` FIFO-evicts `path_a` from `PathTable`
        // while `path_a`'s `Add` record remains in `<log>`.
        assert_eq!(
            block_on(store.get_range(&path_b, 0..4096)).unwrap(),
            data_b.slice(0..4096)
        );
        store
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();
        block_on(store.shutdown()).unwrap();
        assert!(std::fs::metadata(&log_path).unwrap().len() > 0);

        // Post-shutdown `delete(&path_a)` must still invalidate the sealed `<log>` (`MC-39`).
        block_on(store.delete(&path_a)).unwrap();
    }

    let reopened = build(2);
    assert_eq!(block_on(reopened.known_size(&path_a)), None);
    let err = block_on(reopened.open_listed(stale_meta_a).read(0..4096, None))
        .expect_err("deleted FIFO-evicted path must not replay from sealed log on larger reopen");
    assert!(matches!(err, object_store::Error::NotFound { .. }));
}

#[cfg(feature = "object-store")]
#[test]
fn post_shutdown_uncached_object_store_reads_preserve_sealed_log_and_idempotency() {
    use object_store::ObjectStore;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;

    use crate::T4Caching;

    let mib = crate::cache::BLOCK_SIZE_U64;
    let dir = tempfile::tempdir().unwrap();
    let cache_path = dir.path().join("sealed-idempotent.cache");
    let log_path = dir.path().join("sealed-idempotent.log");
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    let cached_path = Path::from("cached-a.bin");
    let uncached_path = Path::from("uncached-b.bin");
    let missing_path = Path::from("missing-c.bin");
    let data_a = Bytes::from(vec![0x5Au8; mib as usize]);
    let data_b = Bytes::from(vec![0x6Bu8; 4096]);
    block_on(inner.put(&cached_path, data_a.clone().into())).unwrap();
    block_on(inner.put(&uncached_path, data_b.clone().into())).unwrap();

    let build = || {
        T4Caching::builder(Arc::clone(&inner))
            .with_memory_capacity(2 * mib)
            .with_disk_file(&cache_path, 4 * mib)
            .with_log_file(&log_path)
            .with_direct_io(false)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .build()
            .unwrap()
    };

    let sealed_log_bytes = {
        let store = build();
        assert_eq!(
            block_on(store.get_range(&cached_path, 0..4096)).unwrap(),
            data_a.slice(0..4096)
        );
        store
            .cache_store()
            .local_cache()
            .unwrap()
            .wait_for_disk_writes();
        block_on(store.shutdown()).unwrap();
        let bytes_before = std::fs::read(&log_path).unwrap();
        assert!(!bytes_before.is_empty());

        // Post-shutdown metadata probes and reads on uncached or missing paths must not truncate
        // the sealed `<log>` or break `shutdown()` idempotency.
        assert_eq!(block_on(store.head(&uncached_path)).unwrap().size, 4096);
        assert!(matches!(
            block_on(store.head(&missing_path)),
            Err(object_store::Error::NotFound { .. })
        ));
        assert_eq!(
            block_on(store.get_range(&uncached_path, 0..4096)).unwrap(),
            data_b
        );
        block_on(store.shutdown()).unwrap();
        bytes_before
    };

    assert_eq!(std::fs::read(&log_path).unwrap(), sealed_log_bytes);
    block_on(inner.delete(&cached_path)).unwrap();
    let reopened = build();
    assert_eq!(block_on(reopened.known_size(&cached_path)), Some(mib));
    block_on(reopened.shutdown()).unwrap();
}
