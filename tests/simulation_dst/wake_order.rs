#![expect(
    clippy::cast_possible_truncation,
    reason = "The test fixtures use bounded ranges and low bytes for data patterns."
)]
use std::sync::atomic::AtomicBool;
use std::task::Wake;

use t4::__internal::policy::FetchRuns;
use t4::__internal::policy::Io;
use t4::__internal::policy::IoEvent;
use t4::__internal::policy::IoPhase;
use t4::__internal::policy::LocatedRead;
use t4::__internal::policy::ReadPlan;
use t4::__internal::policy::ReadPolicy;

use super::*;

#[test]
fn auto_drained_disk_io_completes_without_a_self_wake() {
    let sim = Simulation::new(100);
    let data = PatternBuilder::bytes(60, BLOCK as usize);
    let store = ReferenceStore::new([("obj".into(), Some("v1".into()), data.clone())]);
    let cache = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("auto.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();
    let file = cache.open("obj", "v1", BLOCK);
    // The miss writes the block. The next read hits the disk.
    for reads in [0, 1] {
        let (flag, waker) = TestWaker::flag();
        let mut read = std::pin::pin!(file.read(0..PAGE_SIZE as u64, None));
        let Poll::Ready(result) = read.as_mut().poll(&mut Context::from_waker(&waker)) else {
            panic!("automatic I/O must finish on the first poll");
        };
        assert_eq!(result.unwrap(), data.slice(..PAGE_SIZE));
        assert_eq!(sim.io_stats().chunk_writes(), 1);
        assert_eq!(sim.io_stats().chunk_reads(), reads);
        assert!(!flag.is_woken());
    }
}

#[test]
fn reentrant_io_completion_waker_does_not_deadlock() {
    let sim = Simulation::manual(101);
    let data = PatternBuilder::bytes(61, BLOCK as usize);
    let store = ReferenceStore::new([("r".into(), Some("v1".into()), data.clone())]);

    let cache = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("reentrant_io.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    let exec = LocalExecutor::new(sim.clone());
    let file = cache.open("r", "v1", BLOCK);
    assert_eq!(
        exec.drive(file.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    sim.run_until_idle();

    let mut read_fut = Box::pin(file.read(0..4096, None));
    let fired = Arc::new(AtomicBool::new(false));
    let fired_cb = Arc::clone(&fired);
    let sim_cb = sim.clone();
    let (_state, waker) = TestWaker::with_callback(move || {
        if !fired_cb.swap(true, Ordering::AcqRel) {
            let _ = sim_cb.now();
            sim_cb.crash_process();
            let _ = sim_cb.step();
        }
    });
    let mut cx = Context::from_waker(&waker);
    assert!(read_fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sim.pending_io_count(), 1);

    assert!(sim.step());
    assert!(
        fired.load(Ordering::Acquire),
        "I/O completion waker must have fired and invoked sim methods re-entrantly"
    );
    assert_eq!(sim.pending_io_count(), 0);
    let Poll::Ready(res) = read_fut
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("completed read future should be ready");
    };
    assert_eq!(res.unwrap(), data.slice(0..4096));
    drop(read_fut);
    drop(file);
    drop(cache);
}

#[test]
fn reentrant_writer_shutdown_waker_does_not_deadlock() {
    let sim = Simulation::manual(102);
    let data = PatternBuilder::bytes(62, BLOCK as usize);
    let store = ReferenceStore::new([("w".into(), Some("v1".into()), data.clone())]);

    let cache = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("reentrant_writer.cache", 4 * BLOCK)
        .with_log_file("reentrant_writer.log")
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    let exec = LocalExecutor::new(sim.clone());
    let file = cache.open("w", "v1", BLOCK);
    assert_eq!(
        exec.drive(file.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    sim.run_until_idle();

    let mut shutdown_fut = Box::pin(cache.shutdown());
    let fired = Arc::new(AtomicBool::new(false));
    let fired_cb = Arc::clone(&fired);
    let sim_cb = sim.clone();
    let (_state, waker) = TestWaker::with_callback(move || {
        if !fired_cb.swap(true, Ordering::AcqRel) {
            sim_cb.crash_process();
        }
    });
    let mut cx = Context::from_waker(&waker);
    assert!(shutdown_fut.as_mut().poll(&mut cx).is_pending());

    // Step the cooperative writer until it finishes and wakes `shutdown_fut`, which
    // re-entrantly invokes `sim.crash_process()` without deadlocking.
    sim.run_until_idle();
    assert!(
        fired.load(Ordering::Acquire),
        "shutdown completion waker must have fired and called sim.crash_process()"
    );
    let Poll::Ready(res) = shutdown_fut
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("shutdown future should resolve after writer finishes and crashes");
    };
    assert!(res.is_err());
    drop(shutdown_fut);
    drop(file);
    drop(cache);
}

#[test]
fn crash_process_wakes_pending_reads_in_deterministic_order() {
    let run_once = || -> Vec<usize> {
        let sim = Simulation::manual(777);
        let files_data: Vec<(String, Bytes)> = (0..6u8)
            .map(|i| {
                (
                    format!("k_{i}"),
                    PatternBuilder::bytes(70 + i, BLOCK as usize),
                )
            })
            .collect();
        let store = ReferenceStore::new(
            files_data
                .iter()
                .map(|(p, b)| (p.clone(), Some("v1".into()), b.clone())),
        );
        let cache = RemoteCache::builder(store)
            .with_memory_capacity(BLOCK)
            .with_disk_file("det_abort.cache", 8 * BLOCK)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();
        let exec = LocalExecutor::new(sim.clone());
        let warm_futs: Vec<BoxFuture<'_, Bytes>> = files_data
            .iter()
            .map(|(path, _)| {
                let handle = cache.open(path, "v1", BLOCK);
                Box::pin(async move { handle.read(0..4096, None).await.unwrap() })
                    as BoxFuture<'_, Bytes>
            })
            .collect();
        drop(exec.drive_all(warm_futs));
        sim.run_until_idle();

        let wakes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut pending_reads: Vec<BoxFuture<'_, RemoteResult<Bytes>>> = files_data
            .iter()
            .map(|(path, _)| {
                let handle = cache.open(path, "v1", BLOCK);
                Box::pin(async move { handle.read(0..4096, None).await })
                    as BoxFuture<'_, RemoteResult<Bytes>>
            })
            .collect();
        for (id, fut) in pending_reads.iter_mut().enumerate() {
            let (_flag, waker) = TestWaker::recording(id, Arc::clone(&wakes));
            let mut cx = Context::from_waker(&waker);
            assert!(fut.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(sim.pending_io_count(), 6);

        sim.crash_process();
        let order = std::mem::take(&mut *wakes.lock().unwrap());
        drop(pending_reads);
        drop(cache);
        order
    };

    let expected = run_once();
    assert_eq!(expected, vec![0, 1, 2, 3, 4, 5]);
    for _ in 1..8 {
        assert_eq!(run_once(), expected);
    }
}

struct DiskFailures(Arc<AtomicUsize>);

impl ReadPolicy for DiskFailures {
    fn plan(&self, read: &LocatedRead<'_>) -> ReadPlan {
        FetchRuns::default().plan(read)
    }

    fn on_io(&self, event: &IoEvent<'_>) {
        if let (Io::DiskRead { .. }, IoPhase::Failed { .. }) = (event.io(), event.phase()) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

struct CrashReads {
    sim: Simulation,
    wakes: Arc<std::sync::Mutex<Vec<usize>>>,
    failures: Arc<AtomicUsize>,
}

impl CrashReads {
    fn new() -> Self {
        Self {
            sim: Simulation::manual(778),
            wakes: Arc::default(),
            failures: Arc::default(),
        }
    }

    fn warm_file(&self, path: &str) -> t4::RemoteFile {
        let build = |store: Arc<ReferenceStore>| {
            RemoteCache::builder(store)
                .with_memory_capacity(BLOCK)
                .with_disk_file(format!("{path}.cache"), BLOCK)
                .with_log_file(format!("{path}.log"))
                .with_disk_queue_depth(2)
                .with_read_policy(DiskFailures(Arc::clone(&self.failures)))
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&self.sim)
                .build()
                .unwrap()
        };
        let data = Bytes::from(vec![7; BLOCK as usize]);
        let exec = LocalExecutor::new(self.sim.clone());
        {
            let cache = build(ReferenceStore::new([(path.into(), None, data.clone())]));
            let file = cache.open(path, t4::ObjectVersion::Immutable, BLOCK);
            assert_eq!(exec.drive(file.read(0..BLOCK, None)).unwrap(), data);
            exec.drive(cache.shutdown()).unwrap();
        }
        // The public read retries a failed disk read against the remote store.
        // With an empty store after restart, the fallback also fails.
        let cache = build(ReferenceStore::new([]));
        assert_eq!(
            CacheVerifier::check_remote_at_rest(&cache).unwrap().len(),
            1
        );
        cache.open(path, t4::ObjectVersion::Immutable, BLOCK)
    }

    fn submit<'a>(
        &self,
        file: &'a t4::RemoteFile,
        id: usize,
    ) -> BoxFuture<'a, RemoteResult<Bytes>> {
        let (_, waker) = TestWaker::recording(id, Arc::clone(&self.wakes));
        let mut read = Box::pin(file.read(0..2 * PAGE_SIZE as u64, None));
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        read
    }

    fn crash<const N: usize>(
        &self,
        live: [BoxFuture<'_, RemoteResult<Bytes>>; N],
        order: [usize; N],
    ) {
        let before = self.sim.io_stats();
        assert!(self.wakes.lock().unwrap().is_empty());
        self.sim.crash_process();
        assert_eq!(*self.wakes.lock().unwrap(), order);
        assert_eq!(self.sim.pending_io_count(), 0);
        assert_eq!(self.failures.load(Ordering::Relaxed), 0);
        for (index, mut read) in live.into_iter().enumerate() {
            let mut cx = Context::from_waker(Waker::noop());
            let Poll::Ready(Err(error)) = read.as_mut().poll(&mut cx) else {
                panic!("read {index} did not fail on the abort wake");
            };
            let error = error
                .downcast::<io::Error>()
                .expect("the remote store returns an I/O error");
            assert_eq!(error.kind(), io::ErrorKind::NotFound);
            assert_eq!(self.failures.load(Ordering::Relaxed), index + 1);
        }
        assert_eq!(self.sim.run_until_idle(), 0);
        assert_eq!(self.sim.io_stats(), before);
        assert_eq!(*self.wakes.lock().unwrap(), order);
    }
}

#[test]
fn crash_aborts_workers_in_registration_order_then_reads_in_submission_order() {
    let test = CrashReads::new();
    let a = test.warm_file("a");
    let b = test.warm_file("b");
    let reads = [
        test.submit(&b, 0),
        test.submit(&a, 1),
        test.submit(&b, 2),
        test.submit(&a, 3),
    ];
    assert_eq!(test.sim.pending_io_count(), 4);
    test.crash(reads, [1, 3, 0, 2]);
}

#[test]
fn crash_aborts_the_short_read_tail_before_later_queued_reads() {
    let test = CrashReads::new();
    let file = test.warm_file("retry");
    let sim = &test.sim;
    let [first, second, cancelled, queued] = [0, 1, 2, 3].map(|id| test.submit(&file, id));
    sim.short_read_next_chunk(PAGE_SIZE);
    assert!(sim.step());
    assert_eq!(sim.io_stats().chunk_reads(), 1);
    assert_eq!(sim.io_stats().bytes_read(), PAGE_SIZE as u64);
    // The retry and second read fill both driver slots. The others still wait.
    assert_eq!(sim.pending_io_count(), 4);
    drop(cancelled);
    let last = test.submit(&file, 4);
    assert_eq!(sim.pending_io_count(), 5);
    test.crash([first, second, queued, last], [0, 1, 3, 4]);
}

#[test]
fn reboot_host_rotates_boot_id_before_abort_wakers_reopen_cache() {
    let sim = Simulation::manual(303);
    let data = PatternBuilder::bytes(88, BLOCK as usize);
    let store = ReferenceStore::new([("boot_obj".into(), Some("v1".into()), data.clone())]);

    let build = || {
        RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("reboot_reopen.cache", 4 * BLOCK)
            .with_log_file("reboot_reopen.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let exec = LocalExecutor::new(sim.clone());

    // Persist `boot_obj` cleanly in boot 1.
    {
        let warm = build();
        let file = warm.open("boot_obj", "v1", BLOCK);
        assert_eq!(
            exec.drive(file.read(0..4096, None)).unwrap(),
            data.slice(0..4096)
        );
        exec.drive(warm.shutdown()).unwrap();
    }

    // Reopen in boot 1 (warm), start an in-flight disk read, and register the reopen waker.
    store.reset_gets();
    let live = build();
    let file = live.open("boot_obj", "v1", BLOCK);
    let mut read_fut = Box::pin(file.read(0..4096, None));
    let observed_boot_id = Arc::new(std::sync::Mutex::new(None));
    let reopened_slot = Arc::new(std::sync::Mutex::new(None));
    let observed_cb = Arc::clone(&observed_boot_id);
    let reopened_cb = Arc::clone(&reopened_slot);
    let sim_cb = sim.clone();
    let store_cb = Arc::clone(&store);
    let (_state, waker) = TestWaker::with_callback(move || {
        let mut slot = reopened_cb.lock().unwrap();
        if slot.is_some() {
            return;
        }
        *observed_cb.lock().unwrap() = Some(sim_cb.boot_id());
        let cache = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store_cb))
            .with_memory_capacity(BLOCK)
            .with_disk_file("reboot_reopen.cache", 4 * BLOCK)
            .with_log_file("reboot_reopen.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim_cb)
            .build()
            .unwrap();
        *slot = Some(cache);
    });
    let mut cx = Context::from_waker(&waker);
    assert!(read_fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sim.pending_io_count(), 1);

    let boot_before = sim.boot_id();
    sim.reboot_host();
    let boot_after = sim.boot_id();
    assert_ne!(boot_after, boot_before);
    assert_eq!(
        observed_boot_id.lock().unwrap().as_deref(),
        Some(boot_after.as_str()),
        "abort waker inside reboot_host must already observe the rotated boot_id"
    );

    let reopened = reopened_slot
        .lock()
        .unwrap()
        .take()
        .expect("abort waker must have reopened the cache");
    drop(read_fut);
    drop(file);
    drop(live);

    // The cache reopened inside `reboot_host()` must start cold (re-fetching from remote).
    store.reset_gets();
    let fresh_file = reopened.open("boot_obj", "v1", BLOCK);
    assert_eq!(
        exec.drive(fresh_file.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    assert_eq!(
        store.gets(),
        1,
        "reopened cache after reboot_host must start cold with 0 stale warm hits"
    );
    exec.drive(reopened.shutdown()).unwrap();
}

#[test]
fn sim_sleep_drops_displaced_and_cancelled_wakers_outside_clock_lock() {
    struct DropProbingWaker {
        sim: Simulation,
        drops: Arc<AtomicUsize>,
    }

    impl Wake for DropProbingWaker {
        fn wake(self: Arc<Self>) {
            let _ = self.sim.now();
        }
    }

    impl Drop for DropProbingWaker {
        fn drop(&mut self) {
            let _ = self.sim.now();
            let _ = self.sim.next_timer_deadline();
            self.drops.fetch_add(1, Ordering::AcqRel);
        }
    }

    let sim = Simulation::manual(404);
    let drops = Arc::new(AtomicUsize::new(0));
    let mut sleep = sim.sleep(Duration::from_millis(50));

    // Register first waker and release our local clone so SimClock owns the last reference.
    {
        let waker1 = Waker::from(Arc::new(DropProbingWaker {
            sim: sim.clone(),
            drops: Arc::clone(&drops),
        }));
        let mut cx = Context::from_waker(&waker1);
        assert!(sleep.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(drops.load(Ordering::Acquire), 0);

    // Replace first waker with a second distinct waker: dropping `waker1` must not deadlock.
    {
        let waker2 = Waker::from(Arc::new(DropProbingWaker {
            sim: sim.clone(),
            drops: Arc::clone(&drops),
        }));
        let mut cx = Context::from_waker(&waker2);
        assert!(sleep.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(
        drops.load(Ordering::Acquire),
        1,
        "displaced waker must drop cleanly outside SimClock lock"
    );

    // Cancel `SimSleep` via drop: dropping `waker2` must not deadlock either.
    drop(sleep);
    assert_eq!(
        drops.load(Ordering::Acquire),
        2,
        "cancelled timer waker must drop cleanly outside SimClock lock"
    );
    assert_eq!(sim.next_timer_deadline(), None);
}

#[test]
fn global_submission_sequence_orders_fifo_and_lifo_across_caches() {
    let run_order = |order: IoCompletionOrder| -> Vec<usize> {
        let sim = Simulation::manual(505);
        sim.set_completion_order(order);

        let data_a = PatternBuilder::bytes(91, BLOCK as usize);
        let data_b = PatternBuilder::bytes(92, BLOCK as usize);
        let store = ReferenceStore::new([
            ("a".into(), Some("v1".into()), data_a.clone()),
            ("b".into(), Some("v1".into()), data_b.clone()),
        ]);

        // Construct cache A first (lower worker_id), then cache B (higher worker_id).
        let cache_a = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("cache_a.dat", 4 * BLOCK)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();
        let cache_b = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("cache_b.dat", 4 * BLOCK)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();

        let exec = LocalExecutor::new(sim.clone());
        let fa = cache_a.open("a", "v1", BLOCK);
        let fb = cache_b.open("b", "v1", BLOCK);
        assert_eq!(
            exec.drive(fa.read(0..4096, None)).unwrap(),
            data_a.slice(0..4096)
        );
        assert_eq!(
            exec.drive(fb.read(0..4096, None)).unwrap(),
            data_b.slice(0..4096)
        );
        sim.run_until_idle();
        store.reset_gets();

        // Submit B's disk read BEFORE A's disk read without calling `intake` in between.
        let wakes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (flag_b, waker_b) = TestWaker::recording(1, Arc::clone(&wakes));
        let (flag_a, waker_a) = TestWaker::recording(0, Arc::clone(&wakes));
        let mut fut_b = std::pin::pin!(fb.read(0..4096, None));
        let mut fut_a = std::pin::pin!(fa.read(0..4096, None));
        assert!(
            fut_b
                .as_mut()
                .poll(&mut Context::from_waker(&waker_b))
                .is_pending()
        );
        assert!(
            fut_a
                .as_mut()
                .poll(&mut Context::from_waker(&waker_a))
                .is_pending()
        );
        assert_eq!(sim.pending_io_count(), 2);

        // Step one I/O at a time and verify both complete from disk with zero remote GETs.
        assert!(sim.step());
        assert!(sim.step());
        assert!(flag_a.is_woken());
        assert!(flag_b.is_woken());
        let Poll::Ready(res_a) = fut_a.as_mut().poll(&mut Context::from_waker(&waker_a)) else {
            panic!("cache A read should be ready");
        };
        let Poll::Ready(res_b) = fut_b.as_mut().poll(&mut Context::from_waker(&waker_b)) else {
            panic!("cache B read should be ready");
        };
        assert_eq!(res_a.unwrap(), data_a.slice(0..4096));
        assert_eq!(res_b.unwrap(), data_b.slice(0..4096));
        assert_eq!(store.gets(), 0);

        let order_seen = std::mem::take(&mut *wakes.lock().unwrap());
        exec.drive(cache_a.shutdown()).unwrap();
        exec.drive(cache_b.shutdown()).unwrap();
        order_seen
    };

    // B (id=1) was submitted before A (id=0): Fifo completes B then A; Lifo completes A then B.
    assert_eq!(run_order(IoCompletionOrder::Fifo), vec![1, 0]);
    assert_eq!(run_order(IoCompletionOrder::Lifo), vec![0, 1]);
}

#[test]
fn reentrant_shutdown_from_read_waker_in_auto_mode_does_not_spin() {
    let sim = Simulation::manual(601);
    let data_a = PatternBuilder::bytes(111, BLOCK as usize);
    let data_b = PatternBuilder::bytes(112, BLOCK as usize);
    let store = ReferenceStore::new([
        ("a".into(), Some("v1".into()), data_a.clone()),
        ("b".into(), Some("v1".into()), data_b.clone()),
    ]);

    let cache = Arc::new(
        RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
            .with_memory_capacity(BLOCK)
            .with_disk_file("reentrant_shutdown_auto.cache", 4 * BLOCK)
            .with_log_file("reentrant_shutdown_auto.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap(),
    );

    // Warm block `a` onto disk in manual mode.
    let exec = LocalExecutor::new(sim.clone());
    let fa = cache.open("a", "v1", BLOCK);
    assert_eq!(
        exec.drive(fa.read(0..4096, None)).unwrap(),
        data_a.slice(0..4096)
    );
    sim.run_until_idle();
    store.reset_gets();

    // Queue a disk read of `a` with a waker that will poll `cache.shutdown()` once.
    let (shutdown_woken, shutdown_waker) = TestWaker::flag();
    let shutdown_cache = Arc::clone(&cache);
    let shutdown_slot: Arc<std::sync::Mutex<Option<BoxFuture<'static, t4::Result<()>>>>> =
        Arc::new(std::sync::Mutex::new(Some(Box::pin(async move {
            shutdown_cache.shutdown().await
        }))));
    let polled_pending = Arc::new(AtomicBool::new(false));
    let slot_cb = Arc::clone(&shutdown_slot);
    let pending_cb = Arc::clone(&polled_pending);
    let (_state, read_waker) = TestWaker::with_callback(move || {
        let mut slot = slot_cb.lock().unwrap();
        if let Some(fut) = slot.as_mut() {
            let mut cx = Context::from_waker(&shutdown_waker);
            if fut.as_mut().poll(&mut cx).is_pending() {
                pending_cb.store(true, Ordering::Release);
            }
        }
    });
    let mut read_a = Box::pin(fa.read(0..4096, None));
    assert!(
        read_a
            .as_mut()
            .poll(&mut Context::from_waker(&read_waker))
            .is_pending()
    );
    assert_eq!(sim.pending_io_count(), 1);

    // Re-enable automatic progress and trigger another disk write (`b`).
    // While `DiskWriter` is checked out writing `b`, draining I/O completes `a` first (FIFO),
    // which re-entrantly polls `shutdown()` once without spinning.
    sim.set_manual_stepping(false);
    let fb = cache.open("b", "v1", BLOCK);
    assert_eq!(
        pollster::block_on(fb.read(0..4096, None)).unwrap(),
        data_b.slice(0..4096)
    );

    assert!(
        polled_pending.load(Ordering::Acquire),
        "re-entrant shutdown poll while writer is checked out must return Pending promptly"
    );
    assert!(
        shutdown_woken.is_woken(),
        "checking the writer back in must finish shutdown and wake the registered shutdown waker"
    );

    let shutdown_fut = shutdown_slot.lock().unwrap().take().unwrap();
    pollster::block_on(shutdown_fut).unwrap();
    assert_eq!(pollster::block_on(read_a).unwrap(), data_a.slice(0..4096));
    assert_eq!(store.gets(), 1, "a was a disk hit, only b fetched remotely");
}

#[test]
fn reentrant_full_queue_enqueue_landed_from_read_waker_in_auto_mode_does_not_spin() {
    let sim = Simulation::manual(602);
    let data_a = PatternBuilder::bytes(120, BLOCK as usize);
    let data_b = PatternBuilder::bytes(121, BLOCK as usize);
    let data_c0 = PatternBuilder::bytes(122, BLOCK as usize);
    let data_c1 = PatternBuilder::bytes(123, BLOCK as usize);
    let data_c2 = PatternBuilder::bytes(124, BLOCK as usize);
    let store = ReferenceStore::new([
        ("a".into(), Some("v1".into()), data_a.clone()),
        ("b".into(), Some("v1".into()), data_b.clone()),
        ("c0".into(), Some("v1".into()), data_c0),
        ("c1".into(), Some("v1".into()), data_c1),
        ("c2".into(), Some("v1".into()), data_c2.clone()),
    ]);

    let cache = Arc::new(
        RemoteCache::builder(store)
            .with_memory_capacity(BLOCK)
            .with_disk_file("reentrant_full_queue.cache", 8 * BLOCK)
            .with_disk_queue_depth(2)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap(),
    );

    let exec = LocalExecutor::new(sim.clone());
    let fa = cache.open("a", "v1", BLOCK);
    assert_eq!(
        exec.drive(fa.read(0..4096, None)).unwrap(),
        data_a.slice(0..4096)
    );
    sim.run_until_idle();

    let (waiting_woken, waiting_waker) = TestWaker::flag();
    let waiting_slot: Arc<std::sync::Mutex<Option<BoxFuture<'static, RemoteResult<Bytes>>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let polled_pending = Arc::new(AtomicBool::new(false));
    let cache_cb = Arc::clone(&cache);
    let slot_cb = Arc::clone(&waiting_slot);
    let pending_cb = Arc::clone(&polled_pending);
    let (_state, read_waker) = TestWaker::with_callback(move || {
        let mut slot = slot_cb.lock().unwrap();
        if slot.is_some() {
            return;
        }
        // With `queue_depth == 2`, `max_batch == 2`. Enqueue two landed blocks (`c0`, `c1`)
        // while the writer is checked out so the queue is completely full.
        for name in ["c0", "c1"] {
            let file = cache_cb.open(name, "v1", BLOCK);
            let mut fut = std::pin::pin!(file.read(0..4096, None));
            let Poll::Ready(Ok(_)) = fut.as_mut().poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("{name} should enqueue into available queue slot without blocking");
            };
        }
        // Now the queue is full (2/2) AND the writer is still checked out: polling `c2`
        // enters full-queue `enqueue_landed`, must see 0 auto-steps, register its waker,
        // and return `Poll::Pending` promptly without spinning.
        let fc2 = cache_cb.open("c2", "v1", BLOCK);
        let mut fut_c2: BoxFuture<'static, RemoteResult<Bytes>> =
            Box::pin(async move { fc2.read(0..4096, None).await });
        let mut cx = Context::from_waker(&waiting_waker);
        if fut_c2.as_mut().poll(&mut cx).is_pending() {
            pending_cb.store(true, Ordering::Release);
        }
        *slot = Some(fut_c2);
    });
    let mut read_a = Box::pin(fa.read(0..4096, None));
    assert!(
        read_a
            .as_mut()
            .poll(&mut Context::from_waker(&read_waker))
            .is_pending()
    );
    assert_eq!(sim.pending_io_count(), 1);

    // Re-enable automatic progress and trigger disk write `b`.
    sim.set_manual_stepping(false);
    let fb = cache.open("b", "v1", BLOCK);
    assert_eq!(
        pollster::block_on(fb.read(0..4096, None)).unwrap(),
        data_b.slice(0..4096)
    );

    assert!(
        polled_pending.load(Ordering::Acquire),
        "full-queue enqueue_landed polled while writer is checked out must return Pending promptly"
    );
    assert!(
        waiting_woken.is_woken(),
        "draining the next batch after writer check-in must wake waiting_landings"
    );

    let fut_c2 = waiting_slot.lock().unwrap().take().unwrap();
    assert_eq!(pollster::block_on(fut_c2).unwrap(), data_c2.slice(0..4096));
    assert_eq!(pollster::block_on(read_a).unwrap(), data_a.slice(0..4096));
    pollster::block_on(cache.shutdown()).unwrap();
}

#[test]
fn custom_raw_waker_clone_and_drop_reentering_sim_never_deadlock() {
    use std::task::RawWaker;
    use std::task::RawWakerVTable;

    struct RawProbeState {
        sim: Simulation,
        clones: AtomicUsize,
        drops: AtomicUsize,
        wakes: AtomicUsize,
    }

    unsafe fn raw_clone(ptr: *const ()) -> RawWaker {
        // SAFETY: `ptr` came from `Arc::into_raw` on `Arc<RawProbeState>`.
        unsafe { Arc::increment_strong_count(ptr.cast::<RawProbeState>()) };
        let state = unsafe { &*ptr.cast::<RawProbeState>() };
        let _ = state.sim.now();
        let _ = state.sim.pending_io_count();
        state.clones.fetch_add(1, Ordering::AcqRel);
        RawWaker::new(ptr, vtable())
    }

    unsafe fn raw_wake(ptr: *const ()) {
        // SAFETY: consumes one `Arc<RawProbeState>` reference.
        let state = unsafe { Arc::from_raw(ptr.cast::<RawProbeState>()) };
        let _ = state.sim.now();
        let _ = state.sim.pending_io_count();
        state.wakes.fetch_add(1, Ordering::AcqRel);
    }

    unsafe fn raw_wake_by_ref(ptr: *const ()) {
        // SAFETY: borrows live `Arc<RawProbeState>` reference.
        let state = unsafe { &*ptr.cast::<RawProbeState>() };
        let _ = state.sim.now();
        let _ = state.sim.pending_io_count();
        state.wakes.fetch_add(1, Ordering::AcqRel);
    }

    unsafe fn raw_drop(ptr: *const ()) {
        // SAFETY: consumes one `Arc<RawProbeState>` reference.
        let state = unsafe { Arc::from_raw(ptr.cast::<RawProbeState>()) };
        let _ = state.sim.now();
        let _ = state.sim.pending_io_count();
        state.drops.fetch_add(1, Ordering::AcqRel);
    }

    #[inline(never)]
    fn vtable() -> &'static RawWakerVTable {
        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(raw_clone, raw_wake, raw_wake_by_ref, raw_drop);
        &VTABLE
    }

    let make_waker = |state: &Arc<RawProbeState>| -> Waker {
        let ptr = Arc::into_raw(Arc::clone(state)).cast::<()>();
        // SAFETY: `VTABLE` upholds `RawWaker` refcount invariants for `Arc<RawProbeState>`.
        unsafe { Waker::from_raw(RawWaker::new(ptr, vtable())) }
    };

    let sim = Simulation::manual(603);
    let state = Arc::new(RawProbeState {
        sim: sim.clone(),
        clones: AtomicUsize::new(0),
        drops: AtomicUsize::new(0),
        wakes: AtomicUsize::new(0),
    });

    // 1) SimSleep: poll twice (clone + drop displaced waker), then cancel on drop.
    let mut sleep = sim.sleep(Duration::from_millis(25));
    {
        let w1 = make_waker(&state);
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(&w1))
                .is_pending()
        );
        let w2 = make_waker(&state);
        assert!(
            sleep
                .as_mut()
                .poll(&mut Context::from_waker(&w2))
                .is_pending()
        );
    }
    drop(sleep);

    // 2) Chunk I/O TaskCompletion & 3) DiskWriter::shutdown().
    let data = PatternBuilder::bytes(130, BLOCK as usize);
    let store = ReferenceStore::new([("p".into(), Some("v1".into()), data.clone())]);
    let cache = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("raw_waker_probe.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    let exec = LocalExecutor::new(sim.clone());
    let file = cache.open("p", "v1", BLOCK);
    assert_eq!(
        exec.drive(file.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    sim.run_until_idle();

    let mut read_fut = std::pin::pin!(file.read(0..4096, None));
    let displacing = Arc::new(RawProbeState {
        sim: sim.clone(),
        clones: AtomicUsize::new(0),
        drops: AtomicUsize::new(0),
        wakes: AtomicUsize::new(0),
    });
    {
        let w1 = make_waker(&state);
        assert!(
            read_fut
                .as_mut()
                .poll(&mut Context::from_waker(&w1))
                .is_pending()
        );
        // Use a distinct `RawWaker` data pointer so `will_wake` is false and `TaskCompletion`
        // exercises cloning the replacement and dropping the displaced waker outside its lock.
        let w2 = make_waker(&displacing);
        assert!(
            read_fut
                .as_mut()
                .poll(&mut Context::from_waker(&w2))
                .is_pending()
        );
    }
    assert_eq!(sim.pending_io_count(), 1);
    assert!(sim.step());
    {
        let w3 = make_waker(&state);
        let Poll::Ready(res) = read_fut.as_mut().poll(&mut Context::from_waker(&w3)) else {
            panic!("disk read should be ready after step");
        };
        assert_eq!(res.unwrap(), data.slice(0..4096));
    }

    let mut shutdown_fut = std::pin::pin!(cache.shutdown());
    {
        let w1 = make_waker(&state);
        assert!(
            shutdown_fut
                .as_mut()
                .poll(&mut Context::from_waker(&w1))
                .is_pending()
        );
    }
    sim.run_until_idle();
    {
        let w2 = make_waker(&state);
        let Poll::Ready(res) = shutdown_fut.as_mut().poll(&mut Context::from_waker(&w2)) else {
            panic!("shutdown should be ready after run_until_idle");
        };
        res.unwrap();
    }

    let total_clones =
        state.clones.load(Ordering::Acquire) + displacing.clones.load(Ordering::Acquire);
    let total_drops =
        state.drops.load(Ordering::Acquire) + displacing.drops.load(Ordering::Acquire);
    let total_wakes =
        state.wakes.load(Ordering::Acquire) + displacing.wakes.load(Ordering::Acquire);
    assert!(total_clones >= 5);
    assert!(total_drops >= 3);
    assert!(total_wakes >= 2);
}
