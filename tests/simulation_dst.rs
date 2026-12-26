#![cfg(feature = "simulation")]

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream;
use t4::policy::{Admit, FixedPlacementPolicy, RaceStragglers, ReadIntent};
use t4::sim::{IoCompletionOrder, Simulation};
use t4::{Error, PAGE_SIZE, RemoteByteStream, RemoteCache, RemoteResult, RemoteStorage};

const BLOCK: u64 = 1 << 20;

/// Minimal deterministic single-threaded cooperative executor (zero OS threads).
struct LocalExecutor {
    sim: Simulation,
}

/// Reusable test waker tracking wake notifications and running an optional callback on wake.
struct TestWaker {
    woken: AtomicBool,
    on_wake: Box<dyn Fn() + Send + Sync>,
}

impl TestWaker {
    fn flag() -> (Arc<Self>, Waker) {
        Self::with_callback(|| {})
    }

    fn with_callback(on_wake: impl Fn() + Send + Sync + 'static) -> (Arc<Self>, Waker) {
        let state = Arc::new(Self {
            woken: AtomicBool::new(false),
            on_wake: Box::new(on_wake),
        });
        let waker = Waker::from(Arc::clone(&state));
        (state, waker)
    }

    fn recording(id: usize, wakes: Arc<std::sync::Mutex<Vec<usize>>>) -> (Arc<Self>, Waker) {
        Self::with_callback(move || wakes.lock().unwrap().push(id))
    }

    fn is_woken(&self) -> bool {
        self.woken.load(Ordering::Acquire)
    }

    fn take_woken(&self) -> bool {
        self.woken.swap(false, Ordering::AcqRel)
    }

    fn set_woken(&self) {
        self.woken.store(true, Ordering::Release);
    }
}

impl Wake for TestWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        (self.on_wake)();
    }
}

impl LocalExecutor {
    fn new(sim: Simulation) -> Self {
        Self { sim }
    }

    /// Drives a single future to completion strictly via wake notifications (never issuing an
    /// unsolicited poll when the wake flag is clear).
    fn drive<F: Future + Send>(&self, future: F) -> F::Output {
        self.drive_all(vec![Box::pin(future)])
            .into_iter()
            .next()
            .expect("single future returned one output")
    }

    /// Polls all futures round-robin until all return `Poll::Pending`, then advances `sim.step()`
    /// one operation at a time so concurrent I/Os overlap in `SimDriver`.
    fn drive_all<'a, T>(&self, futures: Vec<BoxFuture<'a, T>>) -> Vec<T> {
        self.drive_all_recording(futures).0
    }

    /// Like [`Self::drive_all`], also returning the exact task-index wake order observed.
    fn drive_all_recording<'a, T>(&self, futures: Vec<BoxFuture<'a, T>>) -> (Vec<T>, Vec<usize>) {
        let count = futures.len();
        let mut slots: Vec<Option<BoxFuture<'a, T>>> = futures.into_iter().map(Some).collect();
        let mut results: Vec<Option<T>> = (0..count).map(|_| None).collect();
        let mut remaining = count;
        let wakes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut states = Vec::with_capacity(count);
        let mut wakers = Vec::with_capacity(count);
        for id in 0..count {
            let (state, waker) = TestWaker::recording(id, Arc::clone(&wakes));
            state.set_woken();
            states.push(state);
            wakers.push(waker);
        }

        for _ in 0..500_000 {
            let mut polled_any = false;
            for idx in 0..count {
                if slots[idx].is_none() || !states[idx].take_woken() {
                    continue;
                }
                polled_any = true;
                let mut cx = Context::from_waker(&wakers[idx]);
                if let Poll::Ready(out) = slots[idx].as_mut().unwrap().as_mut().poll(&mut cx) {
                    slots[idx] = None;
                    results[idx] = Some(out);
                    remaining -= 1;
                }
            }
            if remaining == 0 {
                let order = std::mem::take(&mut *wakes.lock().unwrap());
                return (results.into_iter().map(Option::unwrap).collect(), order);
            }
            if polled_any {
                continue;
            }
            if self.sim.step() {
                continue;
            }
            if let Some(deadline) = self.sim.next_timer_deadline() {
                self.sim
                    .advance_time(deadline.saturating_sub(self.sim.now()));
                continue;
            }
            panic!(
                "LocalExecutor stalled with {remaining} tasks left (pending_io={}, next_timer={:?})",
                self.sim.pending_io_count(),
                self.sim.next_timer_deadline()
            );
        }
        panic!("LocalExecutor exceeded step budget");
    }
}

/// Deterministic reference store for verifying byte-exact equivalence and counting remote GETs.
struct ReferenceStore {
    files: BTreeMap<(String, Option<String>), Bytes>,
    gets: AtomicUsize,
    yield_on_get: bool,
}

impl ReferenceStore {
    fn new(entries: impl IntoIterator<Item = (String, Option<String>, Bytes)>) -> Arc<Self> {
        let mut files = BTreeMap::new();
        for (path, version, data) in entries {
            files.insert((path, version), data);
        }
        Arc::new(Self {
            files,
            gets: AtomicUsize::new(0),
            yield_on_get: false,
        })
    }

    fn expected(&self, path: &str, version: Option<&str>, range: Range<u64>) -> Bytes {
        let data = &self.files[&(path.to_owned(), version.map(str::to_owned))];
        let end = range.end.min(data.len() as u64) as usize;
        data.slice(range.start as usize..end)
    }

    fn gets(&self) -> usize {
        self.gets.load(Ordering::Acquire)
    }

    fn reset_gets(&self) {
        self.gets.store(0, Ordering::Release);
    }
}

#[async_trait]
impl RemoteStorage for ReferenceStore {
    async fn get(
        &self,
        path: &str,
        version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        self.gets.fetch_add(1, Ordering::AcqRel);
        if self.yield_on_get {
            let mut first = true;
            std::future::poll_fn(|cx| {
                if std::mem::take(&mut first) {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
        }
        let key = (path.to_owned(), version.map(str::to_owned));
        let Some(data) = self.files.get(&key) else {
            return Err("missing object".into());
        };
        let slice = data.slice(range.start as usize..range.end as usize);
        Ok(Box::pin(stream::iter([Ok(slice)])))
    }
}

struct PatternBuilder;

/// Resolves DST seed lists from `T4_DST_SEED_START` / `T4_DST_SEED_COUNT` for scheduled extended
/// sweeps while keeping the fast checked-in seed lists on PR and merge-queue runs.
struct DstSeedRange;

impl DstSeedRange {
    const START_ENV: &'static str = "T4_DST_SEED_START";
    const COUNT_ENV: &'static str = "T4_DST_SEED_COUNT";

    fn resolve(default_seeds: &[u64]) -> Vec<u64> {
        let start = Self::parse_env(Self::START_ENV);
        let count = Self::parse_env(Self::COUNT_ENV);
        match (start, count) {
            (None, None) => default_seeds.to_vec(),
            (start, count) => {
                let start = start.unwrap_or(0);
                let count = count.unwrap_or(default_seeds.len() as u64);
                assert!(count > 0, "{} must be > 0", Self::COUNT_ENV);
                eprintln!("simulation_dst: seed_start={start:#x}, seed_count={count}");
                (0..count)
                    .map(|offset| start.wrapping_add(offset))
                    .collect()
            }
        }
    }

    #[cfg(feature = "object-store")]
    fn resolve_with_orders(default_seeds: &[u64]) -> Vec<(u64, IoCompletionOrder)> {
        Self::resolve(default_seeds)
            .into_iter()
            .map(|seed| {
                let order = if seed.is_multiple_of(4) {
                    IoCompletionOrder::Lifo
                } else {
                    IoCompletionOrder::SeededRandom
                };
                (seed, order)
            })
            .collect()
    }

    fn announce(seed: u64) {
        eprintln!(
            "simulation_dst: {}={seed:#x} {}=1",
            Self::START_ENV,
            Self::COUNT_ENV
        );
    }

    fn parse_env(name: &str) -> Option<u64> {
        let raw = std::env::var(name).ok()?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        let parsed = if let Some(hex) = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
        {
            u64::from_str_radix(hex, 16)
        } else {
            trimmed.parse::<u64>()
        };
        Some(parsed.unwrap_or_else(|_| panic!("{name}={raw}: expected decimal or 0x hex u64")))
    }
}

impl PatternBuilder {
    fn bytes(tag: u8, len: usize) -> Bytes {
        let mut out = vec![0u8; len];
        for (i, byte) in out.iter_mut().enumerate() {
            // Mix all 64 offset bits (SplitMix64) so distinct 1 MiB blocks never share contents.
            let mut mixed = (i as u64)
                .wrapping_add(u64::from(tag).wrapping_mul(0x9e37_79b9_7f4a_7c15))
                .wrapping_mul(0xbf58_476d_1ce4_e5b9);
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0x94d0_49bb_1331_11eb);
            *byte = (mixed ^ (mixed >> 31)) as u8;
        }
        Bytes::from(out)
    }
}

/// Inspects live OS thread names in the current process to assert zero `t4-*` background threads.
struct ThreadInspector;

impl ThreadInspector {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn assert_not_t4_thread(name: &str) {
        assert!(
            !matches!(name, "t4-io-worker" | "t4-disk-writer" | "t4-disk-waker"),
            "found unexpected t4 background thread: {name}"
        );
    }

    #[cfg(target_os = "linux")]
    fn assert_no_t4_background_threads() {
        let entries = std::fs::read_dir("/proc/self/task").expect("read /proc/self/task");
        for entry in entries.flatten() {
            let comm = entry.path().join("comm");
            if let Ok(name) = std::fs::read_to_string(comm) {
                Self::assert_not_t4_thread(name.trim());
            }
        }
    }

    #[cfg(target_os = "macos")]
    fn assert_no_t4_background_threads() {
        unsafe extern "C" {
            fn mach_task_self() -> u32;
            fn task_threads(
                target_task: u32,
                act_list: *mut *mut u32,
                act_list_cnt: *mut u32,
            ) -> i32;
            fn vm_deallocate(target_task: u32, address: usize, size: usize) -> i32;
            fn pthread_from_mach_thread_np(thread: u32) -> libc::pthread_t;
            fn pthread_getname_np(
                thread: libc::pthread_t,
                name: *mut libc::c_char,
                len: libc::size_t,
            ) -> libc::c_int;
        }

        let mut list: *mut u32 = std::ptr::null_mut();
        let mut count: u32 = 0;
        // SAFETY: `task_threads` populates `list` and `count` for the current task.
        let kr = unsafe { task_threads(mach_task_self(), &mut list, &mut count) };
        assert_eq!(kr, 0, "task_threads failed");
        // SAFETY: `list` holds `count` Mach thread ports owned by this call.
        let threads = unsafe { std::slice::from_raw_parts(list, count as usize) };
        for &mach_thread in threads {
            // SAFETY: converts valid Mach thread port to pthread handle.
            let pthread = unsafe { pthread_from_mach_thread_np(mach_thread) };
            if pthread == 0 {
                continue;
            }
            let mut buf = [0 as libc::c_char; 64];
            // SAFETY: valid pthread handle and buffer.
            if unsafe { pthread_getname_np(pthread, buf.as_mut_ptr(), buf.len()) } == 0 {
                // SAFETY: `pthread_getname_np` NUL-terminates `buf`.
                let name = unsafe { std::ffi::CStr::from_ptr(buf.as_ptr()) }.to_string_lossy();
                Self::assert_not_t4_thread(&name);
            }
        }
        // SAFETY: deallocates the Mach thread array returned by `task_threads`.
        unsafe {
            vm_deallocate(
                mach_task_self(),
                list as usize,
                count as usize * std::mem::size_of::<u32>(),
            );
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    fn assert_no_t4_background_threads() {}
}

#[test]
fn rejects_multiprocess_sharing_in_simulation_mode() {
    let sim = Simulation::new(1);
    let store = ReferenceStore::new([]);
    let err = RemoteCache::builder(store)
        .with_memory_capacity(2 * BLOCK)
        .with_disk_file("cache.dat", 4 * BLOCK)
        .with_multiprocess_sharing()
        .with_simulation(&sim)
        .build()
        .unwrap_err();
    assert!(
        matches!(err, Error::InvalidArgument(msg) if msg.contains("multiprocess sharing")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn zero_background_threads_across_full_lifecycle_auto_mode() {
    let sim = Simulation::new(42);
    let data = PatternBuilder::bytes(7, (3 * BLOCK) as usize);
    let store = ReferenceStore::new([("alpha".into(), Some("v1".into()), data.clone())]);

    let cache = RemoteCache::builder(store.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("nvme0.cache", 4 * BLOCK)
        .with_log_file("t4.log")
        .with_simulation(&sim)
        .build()
        .unwrap();

    ThreadInspector::assert_no_t4_background_threads();

    pollster::block_on(async {
        let file = cache.open("alpha", Some("v1".into()), data.len() as u64);
        // Fill block 0 into memory, then block 1 spills block 0 to disk, then block 2 spills block 1.
        for block_idx in 0..3u64 {
            let range = block_idx * BLOCK + 19..block_idx * BLOCK + 4096 + 19;
            let got = file.read(range.clone(), None).await.unwrap();
            assert_eq!(got, store.expected("alpha", Some("v1"), range));
            ThreadInspector::assert_no_t4_background_threads();
        }
        // Re-read block 0 from disk (triggers disk read / promotion) with zero new remote GETs.
        let gets_before = store.gets();
        let range0 = 13..5000;
        let promoted = file.read(range0.clone(), None).await.unwrap();
        assert_eq!(promoted, store.expected("alpha", Some("v1"), range0));
        assert_eq!(store.gets(), gets_before);
        ThreadInspector::assert_no_t4_background_threads();

        cache.shutdown().await.unwrap();
        ThreadInspector::assert_no_t4_background_threads();
    });
    drop(cache);
    ThreadInspector::assert_no_t4_background_threads();
    assert!(sim.io_stats().chunk_writes() > 0);
    assert!(sim.io_stats().chunk_reads() > 0);
}

#[test]
fn manual_stepping_reorders_concurrent_disk_io_lifo_and_seeded_random() {
    let run_order = |order: IoCompletionOrder| -> Vec<usize> {
        let sim = Simulation::manual(99);
        sim.set_completion_order(order);
        assert_eq!(sim.completion_order(), order);

        let files_data: Vec<(String, Bytes)> = (0..4u8)
            .map(|i| {
                (
                    format!("file_{i}"),
                    PatternBuilder::bytes(i + 1, (2 * BLOCK) as usize),
                )
            })
            .collect();
        let store = ReferenceStore::new(
            files_data
                .iter()
                .map(|(p, b)| (p.clone(), Some("v1".into()), b.clone())),
        );

        let cache = RemoteCache::builder(store.clone())
            .with_memory_capacity(2 * BLOCK)
            .with_disk_file("nvme0.cache", 8 * BLOCK)
            .with_disk_file("nvme1.cache", 8 * BLOCK)
            .with_log_file("t4.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();

        let exec = LocalExecutor::new(sim.clone());

        // Populate all 8 blocks straight to disk via manual stepping.
        let warm_futs: Vec<BoxFuture<'_, Bytes>> = files_data
            .iter()
            .flat_map(|(path, bytes)| {
                let f = cache.open(path, Some("v1".into()), bytes.len() as u64);
                (0..2u64).map(move |b| {
                    let file = f.clone();
                    Box::pin(
                        async move { file.read(b * BLOCK..b * BLOCK + 4096, None).await.unwrap() },
                    ) as BoxFuture<'_, Bytes>
                })
            })
            .collect();
        let warmed = exec.drive_all(warm_futs);
        assert_eq!(warmed.len(), 8);
        assert!(sim.run_until_idle() > 0 || !sim.has_pending_work());
        assert!(!sim.has_pending_work());
        assert_eq!(store.gets(), 8);

        // Now issue 8 concurrent disk reads with manual stepping and record actual wake order.
        store.reset_gets();
        let mut pending_reads: Vec<BoxFuture<'_, (String, Range<u64>, Bytes)>> = files_data
            .iter()
            .flat_map(|(path, bytes)| {
                let f = cache.open(path, Some("v1".into()), bytes.len() as u64);
                (0..2u64).map(move |b| {
                    let file = f.clone();
                    let name = path.clone();
                    let range = b * BLOCK + 73..b * BLOCK + 8192 + 73;
                    Box::pin(async move {
                        let out = file.read(range.clone(), None).await.unwrap();
                        (name, range, out)
                    }) as BoxFuture<'_, (String, Range<u64>, Bytes)>
                })
            })
            .collect();

        // Poll each future once so all 8 disk reads enter SimDriver concurrently before stepping.
        let mut cx = Context::from_waker(Waker::noop());
        for fut in &mut pending_reads {
            assert!(fut.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(
            sim.pending_io_count(),
            8,
            "expected all 8 concurrent in-flight disk reads"
        );

        let (answers, wake_order) = exec.drive_all_recording(pending_reads);
        assert_eq!(store.gets(), 0, "all concurrent reads must be disk hits");
        for (path, range, bytes) in answers {
            assert_eq!(bytes, store.expected(&path, Some("v1"), range.clone()));
            assert_eq!(
                bytes.as_ptr() as usize % PAGE_SIZE,
                (range.start as usize) % PAGE_SIZE
            );
        }

        exec.drive(cache.shutdown()).unwrap();
        wake_order
    };

    let fifo = run_order(IoCompletionOrder::Fifo);
    assert_eq!(fifo, vec![0, 1, 2, 3, 4, 5, 6, 7]);

    let lifo = run_order(IoCompletionOrder::Lifo);
    assert_eq!(lifo, vec![7, 6, 5, 4, 3, 2, 1, 0]);

    let random_a = run_order(IoCompletionOrder::SeededRandom);
    let random_b = run_order(IoCompletionOrder::SeededRandom);
    assert_eq!(random_a, random_b, "SeededRandom wake order must replay");
    assert_ne!(
        random_a, fifo,
        "SeededRandom with seed 99 must reorder concurrent reads"
    );
    let mut sorted = random_a.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, vec![0, 1, 2, 3, 4, 5, 6, 7]);
}

/// Remote storage where the first GET for a stalled path stalls forever,
/// while the second GET (the late straggler racer) returns immediately.
struct StragglerSource {
    sim: Simulation,
    data: Bytes,
    stalled_path: String,
    gets_started: AtomicUsize,
}

impl StragglerSource {
    fn new(sim: Simulation, data: Bytes, stalled_path: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            sim,
            data,
            stalled_path: stalled_path.into(),
            gets_started: AtomicUsize::new(0),
        })
    }

    fn gets_started(&self) -> usize {
        self.gets_started.load(Ordering::Acquire)
    }
}

#[async_trait]
impl RemoteStorage for StragglerSource {
    async fn get(
        &self,
        path: &str,
        _version: Option<&str>,
        range: Range<u64>,
    ) -> RemoteResult<RemoteByteStream> {
        let n = self.gets_started.fetch_add(1, Ordering::AcqRel);
        if path == self.stalled_path && n == 0 {
            futures_util::future::pending::<()>().await;
        }
        // Advance virtual clock by 10ms on warm-up requests so RaceStragglers learns a 10ms p90.
        if path != self.stalled_path {
            self.sim.advance_time(Duration::from_millis(10));
        }
        let slice = self.data.slice(range.start as usize..range.end as usize);
        Ok(Box::pin(stream::iter([Ok(slice)])))
    }
}

#[test]
fn virtual_clock_drives_race_stragglers_late_racer_without_wall_clock_wait() {
    let sim = Simulation::new(7);
    let data = PatternBuilder::bytes(3, BLOCK as usize);
    let source = StragglerSource::new(sim.clone(), data.clone(), "slow_object");

    // Note: `.with_sleep(...)` is intentionally NOT called; `.with_simulation(&sim)` wires it.
    let cache = RemoteCache::builder(source.clone())
        .with_memory_capacity(4 * BLOCK)
        .with_read_policy(RaceStragglers::at(0.9))
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
        .with_simulation(&sim)
        .build()
        .unwrap();

    // Warm up 64 GETs of 10ms virtual duration each so RaceStragglers learns trigger == 10ms.
    for i in 0..RaceStragglers::HEARD {
        let file = cache.open(format!("warm_{i}"), Some("v1".into()), data.len() as u64);
        let got = pollster::block_on(file.read(0..4096, Some(ReadIntent::Latency))).unwrap();
        assert_eq!(got, data.slice(0..4096));
    }
    assert_eq!(
        sim.now(),
        Duration::from_millis(10 * RaceStragglers::HEARD as u64)
    );
    source.gets_started.store(0, Ordering::Release);

    // Issue read on stalled_path: primary GET stalls, late racer must trigger ONLY at +10ms.
    let slow_file = cache.open("slow_object", Some("v1".into()), data.len() as u64);
    let mut read_fut = std::pin::pin!(slow_file.read(0..8192, Some(ReadIntent::Latency)));
    let (woken, waker) = TestWaker::flag();
    let mut cx = Context::from_waker(&waker);

    assert!(read_fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        source.gets_started(),
        1,
        "only primary GET should have started"
    );
    let expected_deadline = sim.now() + Duration::from_millis(10);
    assert_eq!(sim.next_timer_deadline(), Some(expected_deadline));

    // Advance 5ms (< 10ms threshold): timer must NOT fire yet.
    assert_eq!(sim.advance_time(Duration::from_millis(5)), 0);
    assert!(!woken.is_woken());
    assert!(read_fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(source.gets_started(), 1);

    // Advance remaining 5ms (reaches 10ms threshold): timer fires and late racer completes the read.
    assert_eq!(sim.advance_time(Duration::from_millis(5)), 1);
    assert!(woken.is_woken());
    let Poll::Ready(result) = read_fut.as_mut().poll(&mut cx) else {
        panic!("late racer should resolve the read immediately once timer expires");
    };
    assert_eq!(result.unwrap(), data.slice(0..8192));
    assert_eq!(source.gets_started(), 2, "late racer GET must have fired");
    assert_eq!(sim.now(), expected_deadline);
    assert_eq!(sim.next_timer_deadline(), None);
}

#[test]
fn fault_injection_chunk_read_eio_and_short_read_fall_back_to_remote() {
    let sim = Simulation::new(11);
    let data = PatternBuilder::bytes(11, BLOCK as usize);
    let store = ReferenceStore::new([("obj".into(), Some("v1".into()), data.clone())]);

    let cache = RemoteCache::builder(store.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("disk.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    pollster::block_on(async {
        let file = cache.open("obj", Some("v1".into()), data.len() as u64);
        let range = 4096..12288;
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 1);

        // Clean disk hit first.
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 1);

        // Inject EIO on next disk chunk read -> evicts the failed chunk, falls back to remote,
        // and returns exact bytes without quarantining the disk tier.
        sim.fail_next_chunk_read(io::ErrorKind::Other);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 2);

        // Next read refills the evicted block to disk, and the following read hits disk cleanly.
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 3);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 3);

        // Inject a page-aligned partial positive read (`PAGE_SIZE` of `2 * PAGE_SIZE` bytes):
        // BackendLoop resumes the remaining tail bytes from disk transparently with 0 extra GETs.
        sim.short_read_next_chunk(PAGE_SIZE);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 3);

        // Inject partial read followed by 0-byte EOF (`UnexpectedEof`): must evict only the failed
        // disk chunk and fall back to remote without quarantining the disk tier.
        sim.short_read_next_chunk(PAGE_SIZE);
        sim.short_read_next_chunk(0);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 4);

        // Subsequent read refills the evicted block to disk, and the following read hits disk.
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range.clone())
        );
        assert_eq!(store.gets(), 5);
        assert_eq!(
            file.read(range.clone(), None).await.unwrap(),
            store.expected("obj", Some("v1"), range)
        );
        assert_eq!(store.gets(), 5);

        cache.shutdown().await.unwrap();
    });
}

#[test]
fn sparse_batch_reservations_preserve_drive_headroom_reserve() {
    for striped_files in [1usize, 2usize] {
        let sim = Simulation::manual(17 + striped_files as u64);
        let bytes = PatternBuilder::bytes(90 + striped_files as u8, BLOCK as usize);
        let store = ReferenceStore::new(
            ["a", "b", "c"].map(|k| (k.into(), Some("v1".into()), bytes.clone())),
        );
        let mut builder = RemoteCache::builder(store)
            .with_memory_capacity(BLOCK)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim);
        for idx in 0..striped_files {
            builder = builder.with_disk_file(format!("reserve-{idx}.cache"), 4 * BLOCK);
        }
        let cache = builder.build().unwrap();
        let exec = LocalExecutor::new(sim.clone());

        sim.set_free_space(Some(66 * BLOCK));
        exec.drive(async {
            let [a, b, c] = ["a", "b", "c"].map(|k| cache.open(k, Some("v1".into()), BLOCK));
            let (ra, rb, rc) = futures_util::future::join3(
                a.read(0..BLOCK, None),
                b.read(0..BLOCK, None),
                c.read(0..BLOCK, None),
            )
            .await;
            assert_eq!(
                (ra.unwrap(), rb.unwrap(), rc.unwrap()),
                (bytes.clone(), bytes.clone(), bytes)
            );
            cache.shutdown().await.unwrap();
        });
        assert_eq!(sim.free_space(), Some(65 * BLOCK));
    }
}

#[test]
fn fault_injection_chunk_write_eio_and_enospc_preserve_correctness() {
    let sim = Simulation::new(13);
    let data_a = PatternBuilder::bytes(21, BLOCK as usize);
    let data_b = PatternBuilder::bytes(22, BLOCK as usize);
    let data_c = PatternBuilder::bytes(23, BLOCK as usize);
    let store = ReferenceStore::new([
        ("a".into(), Some("v1".into()), data_a.clone()),
        ("b".into(), Some("v1".into()), data_b.clone()),
        ("c".into(), Some("v1".into()), data_c.clone()),
    ]);

    let cache = RemoteCache::builder(store.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("disk.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    pollster::block_on(async {
        // Inject EIO on chunk write for `a`: read still returns true bytes, block stays uncached.
        sim.fail_next_chunk_write(io::ErrorKind::Other);
        let fa = cache.open("a", Some("v1".into()), BLOCK);
        assert_eq!(fa.read(0..8192, None).await.unwrap(), data_a.slice(0..8192));
        assert_eq!(store.gets(), 1);
        // Because write failed, next read fetches again (never serves stale/zero chunk).
        assert_eq!(fa.read(0..8192, None).await.unwrap(), data_a.slice(0..8192));
        assert_eq!(store.gets(), 2);
        // Second attempt succeeded (no more fault), so third read is a disk hit!
        assert_eq!(fa.read(0..8192, None).await.unwrap(), data_a.slice(0..8192));
        assert_eq!(store.gets(), 2);

        // Simulate low disk free space (< 66 MiB headroom) -> `b` is served cleanly without disk caching.
        sim.set_free_space(Some(1 << 20));
        let fb = cache.open("b", Some("v1".into()), BLOCK);
        assert_eq!(fb.read(0..4096, None).await.unwrap(), data_b.slice(0..4096));
        assert_eq!(fb.read(0..4096, None).await.unwrap(), data_b.slice(0..4096));
        assert_eq!(
            store.gets(),
            4,
            "b should not be admitted while headroom is low"
        );

        // Restore free space -> `c` caches cleanly on disk.
        sim.set_free_space(None);
        let fc = cache.open("c", Some("v1".into()), BLOCK);
        assert_eq!(fc.read(0..4096, None).await.unwrap(), data_c.slice(0..4096));
        assert_eq!(fc.read(0..4096, None).await.unwrap(), data_c.slice(0..4096));
        assert_eq!(
            store.gets(),
            5,
            "c should cache on disk once free space returns"
        );

        // Existing cached block `a` remains intact.
        assert_eq!(fa.read(0..8192, None).await.unwrap(), data_a.slice(0..8192));
        assert_eq!(store.gets(), 5);

        cache.shutdown().await.unwrap();
    });

    // Also verify retiring a newly-logged version while its first chunk PageWrite is in flight
    // (`pending_io_count() > 0`) discards the completed write on post-IO recheck and never
    // resurrects it across `<log>` replay.
    {
        let sim_race = Simulation::manual(15);
        let data_v2 = PatternBuilder::bytes(99, BLOCK as usize);
        let store_race = ReferenceStore::new([
            ("r".into(), Some("v1".into()), data_a.clone()),
            ("r".into(), Some("v2".into()), data_v2.clone()),
        ]);
        let build_race = || {
            RemoteCache::builder(store_race.clone())
                .with_memory_capacity(BLOCK)
                .with_disk_file("race.cache", 4 * BLOCK)
                .with_log_file("race.log")
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim_race)
                .build()
                .unwrap()
        };
        let cache = build_race();
        let exec = LocalExecutor::new(sim_race.clone());
        let fr_v1 = cache.open("r", Some("v1".into()), BLOCK);
        assert_eq!(
            exec.drive(fr_v1.read(0..4096, None)).unwrap(),
            data_a.slice(0..4096)
        );
        assert!(sim_race.step());
        assert_eq!(
            sim_race.pending_io_count(),
            1,
            "v1's first chunk PageWrite must be in flight after pre-IO ensure_path + flush"
        );
        // Settle v2 from synchronous ReferenceStore (0 sim steps), committing v2 and retiring v1
        // while v1's PageWrite is still in flight in SimDriver.
        let fr_v2 = cache.open("r", Some("v2".into()), BLOCK);
        assert_eq!(
            exec.drive(fr_v2.read(0..4096, None)).unwrap(),
            data_v2.slice(0..4096)
        );
        assert_eq!(
            sim_race.pending_io_count(),
            1,
            "v1's PageWrite must still be in flight after v2 retires v1"
        );
        sim_race.run_until_idle();
        #[cfg(feature = "__fuzz")]
        cache.check_at_rest().unwrap();
        exec.drive(cache.shutdown()).unwrap();
        drop((fr_v1, fr_v2, cache));
        sim_race.run_until_idle();

        let reopened = build_race();
        let exec_reopened = LocalExecutor::new(sim_race.clone());
        let reopened_v2 = reopened.open("r", Some("v2".into()), BLOCK);
        assert_eq!(
            exec_reopened
                .drive(reopened_v2.read(0..4096, None))
                .unwrap(),
            data_v2.slice(0..4096)
        );
        assert_eq!(store_race.gets(), 2, "v2 must recover warm from <log>");
        let reopened_v1 = reopened.open("r", Some("v1".into()), BLOCK);
        assert_eq!(
            exec_reopened
                .drive(reopened_v1.read(0..4096, None))
                .unwrap(),
            data_a.slice(0..4096)
        );
        assert_eq!(
            store_race.gets(),
            3,
            "retired in-flight first disk write of v1 must not survive <log> replay"
        );
        sim_race.run_until_idle();
        #[cfg(feature = "__fuzz")]
        reopened.check_at_rest().unwrap();
        exec_reopened.drive(reopened.shutdown()).unwrap();
    }

    // Also verify true mid-flight ENOSPC (free_space drops to 0 after write submission).
    let sim_enospc = Simulation::manual(14);
    let store_enospc = ReferenceStore::new([("d".into(), Some("v1".into()), data_a.clone())]);
    let cache = RemoteCache::builder(store_enospc.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("disk.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim_enospc)
        .build()
        .unwrap();
    let exec = LocalExecutor::new(sim_enospc.clone());
    let fd = cache.open("d", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(fd.read(0..4096, None)).unwrap(),
        data_a.slice(0..4096)
    );
    // Step DiskWriter so PageWrite is submitted into SimDriver, then drop free_space to 0.
    assert!(sim_enospc.step());
    assert!(sim_enospc.pending_io_count() > 0);
    sim_enospc.set_free_space(Some(0));
    sim_enospc.run_until_idle();
    // Write failed with ENOSPC, so block stayed uncached and next read refetches cleanly.
    sim_enospc.set_free_space(None);
    assert_eq!(
        exec.drive(fd.read(0..4096, None)).unwrap(),
        data_a.slice(0..4096)
    );
    assert_eq!(store_enospc.gets(), 2);
    exec.drive(cache.shutdown()).unwrap();
}

#[test]
fn log_append_eio_and_torn_tail_invalidate_the_entire_log() {
    for tear_mode in [false, true] {
        let sim = Simulation::new(17 + u64::from(tear_mode));
        let data0 = PatternBuilder::bytes(30, BLOCK as usize);
        let data1 = PatternBuilder::bytes(31, BLOCK as usize);
        let data2 = PatternBuilder::bytes(32, BLOCK as usize);
        let store = ReferenceStore::new([
            ("f0".into(), Some("v1".into()), data0.clone()),
            ("f1".into(), Some("v1".into()), data1.clone()),
            ("f2".into(), Some("v1".into()), data2.clone()),
        ]);

        let build = || {
            RemoteCache::builder(store.clone())
                .with_memory_capacity(BLOCK)
                .with_disk_file("disk.cache", 4 * BLOCK)
                .with_log_file("t4.log")
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };

        let cache = build();
        pollster::block_on(async {
            // Batch 1 (`f0`): written to disk; its Add sits in LogAppend.pending until next batch flush.
            let f0 = cache.open("f0", Some("v1".into()), BLOCK);
            assert_eq!(f0.read(0..4096, None).await.unwrap(), data0.slice(0..4096));

            // Batch 2 (`f1`): flushes `f0`'s Path+Add cleanly to `t4.log`, then writes `f1`.
            let f1 = cache.open("f1", Some("v1".into()), BLOCK);
            assert_eq!(f1.read(0..4096, None).await.unwrap(), data1.slice(0..4096));
            assert!(sim.file_size("t4.log").unwrap() > 0);

            // Inject log append fault for the next flush (when `f2` flushes `f1`'s pending Add).
            if tear_mode {
                sim.tear_next_log_append(9);
            } else {
                sim.fail_next_log_append(io::ErrorKind::Other);
            }

            let f2 = cache.open("f2", Some("v1".into()), BLOCK);
            assert_eq!(f2.read(0..4096, None).await.unwrap(), data2.slice(0..4096));

            assert_eq!(sim.file_size("t4.log").unwrap(), 0);

            // Failed persistence log must keep returning Err on repeated shutdown calls.
            assert!(
                cache.shutdown().await.is_err(),
                "first shutdown after log append failure must return Err"
            );
            assert!(
                cache.shutdown().await.is_err(),
                "repeated shutdown after log append failure must continue returning Err"
            );
        });
        drop(cache);

        // A failed log cannot record later mutations. Even f0 must start cold.
        store.reset_gets();
        let reopened = build();
        pollster::block_on(async {
            let f0 = reopened.open("f0", Some("v1".into()), BLOCK);
            assert_eq!(f0.read(0..4096, None).await.unwrap(), data0.slice(0..4096));
            assert_eq!(store.gets(), 1);
            let f1 = reopened.open("f1", Some("v1".into()), BLOCK);
            assert_eq!(f1.read(0..4096, None).await.unwrap(), data1.slice(0..4096));
            let f2 = reopened.open("f2", Some("v1".into()), BLOCK);
            assert_eq!(f2.read(0..4096, None).await.unwrap(), data2.slice(0..4096));
            reopened.shutdown().await.unwrap();
        });
    }
}

#[test]
fn kill_during_append_keeps_only_complete_records() {
    let sim = Simulation::manual(18);
    let exec = LocalExecutor::new(sim.clone());
    let store = ReferenceStore::new(["a", "b", "c"].map(|name| {
        (
            name.into(),
            Some("v1".into()),
            PatternBuilder::bytes(name.as_bytes()[0], BLOCK as usize),
        )
    }));
    let build = || {
        RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("disk.cache", 4 * BLOCK)
            .with_log_file("t4.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };
    let read = |cache: &RemoteCache, name: &str| {
        let file = cache.open(name, Some("v1".into()), BLOCK);
        assert_eq!(
            exec.drive(file.read(0..BLOCK, None)).unwrap(),
            store.expected(name, Some("v1"), 0..BLOCK)
        );
    };
    let cache = build();
    for name in ["a", "b"] {
        read(&cache, name);
        sim.run_until_idle();
    }
    // The next batch flushes B's Add. Stop before C's chunk write completes.
    let prefix = sim.file_size("t4.log").unwrap();
    read(&cache, "c");
    assert!(sim.step());
    assert!(sim.pending_io_count() > 0);
    assert!(sim.file_size("t4.log").unwrap() > prefix + 9);
    sim.truncate_file("t4.log", prefix + 9).unwrap();
    sim.crash_process();
    assert_eq!(sim.file_size("t4.log").unwrap(), prefix + 9);
    drop(cache);
    store.reset_gets();
    let cache = build();
    read(&cache, "a");
    assert_eq!(store.gets(), 0);
    read(&cache, "b");
    assert_eq!(store.gets(), 1);
}

#[test]
fn lifecycles_clean_shutdown_vs_process_crash_vs_host_reboot() {
    let sim = Simulation::manual(2025);
    let data0 = PatternBuilder::bytes(40, BLOCK as usize);
    let data1 = PatternBuilder::bytes(41, BLOCK as usize);
    let data2 = PatternBuilder::bytes(42, BLOCK as usize);
    let store = ReferenceStore::new([
        ("b0".into(), Some("v1".into()), data0.clone()),
        ("b1".into(), Some("v1".into()), data1.clone()),
        ("b2".into(), Some("v1".into()), data2.clone()),
    ]);

    let build = || {
        RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("disk.cache", 4 * BLOCK)
            .with_log_file("t4.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let exec = LocalExecutor::new(sim.clone());

    // 1) Clean shutdown lifecycle: persists b0 and b1; reopen serves both with 0 remote GETs.
    {
        let cache = build();
        let f0 = cache.open("b0", Some("v1".into()), BLOCK);
        let f1 = cache.open("b1", Some("v1".into()), BLOCK);
        assert_eq!(
            exec.drive(f0.read(0..4096, None)).unwrap(),
            data0.slice(0..4096)
        );
        assert_eq!(
            exec.drive(f1.read(0..4096, None)).unwrap(),
            data1.slice(0..4096)
        );
        exec.drive(cache.shutdown()).unwrap();
    }
    assert!(!sim.has_pending_work());

    store.reset_gets();
    let cache_before_crash = build();
    {
        let f0 = cache_before_crash.open("b0", Some("v1".into()), BLOCK);
        let f1 = cache_before_crash.open("b1", Some("v1".into()), BLOCK);
        assert_eq!(
            exec.drive(f0.read(0..4096, None)).unwrap(),
            data0.slice(0..4096)
        );
        assert_eq!(
            exec.drive(f1.read(0..4096, None)).unwrap(),
            data1.slice(0..4096)
        );
        assert_eq!(store.gets(), 0, "clean shutdown must persist b0 and b1");

        // 2) Process crash (SIGKILL) mid-flight while b2's disk write is still pending in SimDriver.
        let f2 = cache_before_crash.open("b2", Some("v1".into()), BLOCK);
        assert_eq!(
            exec.drive(f2.read(0..4096, None)).unwrap(),
            data2.slice(0..4096)
        );
        // Step once so DiskWriter submits b2's PageWrite into SimDriver without completing it.
        assert!(sim.step(), "DiskWriter should submit b2's write batch");
        assert!(
            sim.pending_io_count() > 0,
            "b2's disk write should be pending in flight before crash"
        );

        let boot_before_crash = sim.boot_id();
        sim.crash_process();
        assert_eq!(sim.boot_id(), boot_before_crash, "crash keeps boot_id");
        assert_eq!(sim.pending_io_count(), 0);
        assert!(!sim.has_pending_work());
    }

    // Reopen IMMEDIATELY while `cache_before_crash` is still alive -> locks were released on crash!
    store.reset_gets();
    let cache_after_crash = build();
    // Dropping the dead process later must NOT steal locks or mutate disk/log.
    drop(cache_before_crash);

    {
        let f0 = cache_after_crash.open("b0", Some("v1".into()), BLOCK);
        let f1 = cache_after_crash.open("b1", Some("v1".into()), BLOCK);
        let f2 = cache_after_crash.open("b2", Some("v1".into()), BLOCK);
        assert_eq!(
            exec.drive(f0.read(0..4096, None)).unwrap(),
            data0.slice(0..4096)
        );
        assert_eq!(
            exec.drive(f1.read(0..4096, None)).unwrap(),
            data1.slice(0..4096)
        );
        assert_eq!(
            store.gets(),
            0,
            "committed prefix (b0, b1) survives SIGKILL in same boot"
        );
        // b2's unlanded write was discarded by SIGKILL, so it must fetch cleanly from remote.
        assert_eq!(
            exec.drive(f2.read(0..4096, None)).unwrap(),
            data2.slice(0..4096)
        );
        assert_eq!(store.gets(), 1, "unlanded b2 must refetch from remote");
        exec.drive(cache_after_crash.shutdown()).unwrap();
    }
    drop(cache_after_crash);

    // 3) Host reboot rotates boot_id and forces cold restart.
    let boot_before_reboot = sim.boot_id();
    sim.reboot_host();
    assert_ne!(sim.boot_id(), boot_before_reboot);

    store.reset_gets();
    {
        let cache_after_reboot = build();
        let f0 = cache_after_reboot.open("b0", Some("v1".into()), BLOCK);
        assert_eq!(
            exec.drive(f0.read(0..4096, None)).unwrap(),
            data0.slice(0..4096)
        );
        assert_eq!(
            store.gets(),
            1,
            "host reboot must discard prior boot's log and start cold"
        );
        exec.drive(cache_after_reboot.shutdown()).unwrap();
    }

    // 4) Process crash while `shutdown().await` is pending in manual mode wakes shutdown cleanly
    // with BrokenPipe without corrupting or flushing the log.
    let cache_mid_shutdown = build();
    let f1 = cache_mid_shutdown.open("b1", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(f1.read(0..4096, None)).unwrap(),
        data1.slice(0..4096)
    );
    let mut shutdown_fut = Box::pin(cache_mid_shutdown.shutdown());
    let (woken, waker) = TestWaker::flag();
    let mut cx = Context::from_waker(&waker);
    assert!(shutdown_fut.as_mut().poll(&mut cx).is_pending());
    assert!(sim.step(), "writer submits shutdown flush write");
    assert!(sim.pending_io_count() > 0);
    sim.crash_process();
    assert!(woken.is_woken());
    let Poll::Ready(Err(Error::Io(io_err))) = shutdown_fut.as_mut().poll(&mut cx) else {
        panic!("crashed shutdown must return BrokenPipe");
    };
    assert_eq!(io_err.kind(), io::ErrorKind::BrokenPipe);
    drop(shutdown_fut);
    let recovered = build();
    drop(f1);
    drop(cache_mid_shutdown);
    exec.drive(recovered.shutdown()).unwrap();
}

#[derive(Debug, PartialEq, Eq)]
struct ReplayTranscript {
    reads: Vec<Bytes>,
    wake_orders: Vec<Vec<usize>>,
    v2_reads: usize,
    sweep_bytes_written: u64,
    remote_gets: usize,
    chunk_reads: u64,
    chunk_writes: u64,
    log_appends: u64,
    bytes_read: u64,
    bytes_written: u64,
    boot_id: String,
    now: Duration,
    log_bytes: Vec<u8>,
}

impl ReplayTranscript {
    fn ops(seed: u64, count: usize) -> Vec<u8> {
        let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        (0..count)
            .map(|_| {
                state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut z = state;
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                ((z ^ (z >> 31)) & 0xFF) as u8
            })
            .collect()
    }

    fn run(seed: u64, ops: &[u8], entries: &[(String, Option<String>, Bytes)]) -> Self {
        const VERSIONS: [&str; 2] = ["v1", "v2"];
        const PATH_COUNT: usize = 4;
        const BLOCKS_PER_FILE: u64 = 3;

        let sim = Simulation::manual(seed);
        sim.set_completion_order(IoCompletionOrder::SeededRandom);

        let file_len = (BLOCKS_PER_FILE * BLOCK) as usize;
        let paths: Vec<String> = (0..PATH_COUNT).map(|i| format!("obj_{i}")).collect();
        let store = ReferenceStore::new(entries.iter().cloned());

        // 1 memory block + 4 disk chunks (2 drives x 2 chunks) < 12 blocks per version,
        // so reads force disk eviction, chunk reuse, and persistence log churn/compaction.
        let build = || {
            RemoteCache::builder(store.clone())
                .with_memory_capacity(BLOCK)
                .with_disk_file("nvme0.cache", 2 * BLOCK)
                .with_disk_file("nvme1.cache", 2 * BLOCK)
                .with_log_file("t4.log")
                .with_simulation(&sim)
                .build()
                .unwrap()
        };

        let exec = LocalExecutor::new(sim.clone());
        let mut cache = build();
        let mut active_version = [0usize; PATH_COUNT];
        let mut reads = Vec::new();
        let mut wake_orders = Vec::new();
        let mut v2_reads = 0usize;

        let mut verify_read = |cache: &RemoteCache,
                               path_idx: usize,
                               ver_idx: usize,
                               block_idx: u64,
                               op: u8,
                               reads: &mut Vec<Bytes>,
                               wake_orders: &mut Vec<Vec<usize>>| {
            if ver_idx == 1 {
                v2_reads += 1;
            }
            let path = &paths[path_idx];
            let version = VERSIONS[ver_idx];
            let offset = block_idx * BLOCK + u64::from(op % 37) * 64;
            let len = 512 + u64::from(op % 13) * 512;
            let range = offset..(offset + len).min(file_len as u64);
            let handle = cache.open(path, Some(version.to_owned()), file_len as u64);
            let expected = store.expected(path, Some(version), range.clone());
            let (mut batch_reads, wakes) = exec
                .drive_all_recording(vec![Box::pin(async move {
                    handle.read(range, None).await.unwrap()
                }) as BoxFuture<'_, Bytes>]);
            let got = batch_reads.pop().unwrap();
            assert_eq!(got, expected);
            reads.push(got);
            wake_orders.push(wakes);
        };

        // Deterministic 6-block warm-up on the 1-RAM + 4-disk cache: flushing 5 evicted blocks
        // onto 4 disk chunks within one uninterrupted cache lifetime requires live disk eviction.
        for idx in 0..6usize {
            let path_idx = idx / BLOCKS_PER_FILE as usize;
            let block_idx = (idx % BLOCKS_PER_FILE as usize) as u64;
            verify_read(
                &cache,
                path_idx,
                0,
                block_idx,
                idx as u8,
                &mut reads,
                &mut wake_orders,
            );
            let _ = sim.run_until_idle();
        }
        let warmup_eviction_bytes = sim.io_stats().bytes_written();

        for &op in ops {
            match op % 14 {
                0..=3 => {
                    let path_idx = (op as usize) % PATH_COUNT;
                    let block_idx = u64::from((op >> 2) % BLOCKS_PER_FILE as u8);
                    verify_read(
                        &cache,
                        path_idx,
                        active_version[path_idx],
                        block_idx,
                        op,
                        &mut reads,
                        &mut wake_orders,
                    );
                }
                4..=5 => {
                    // Issue 3 concurrent reads across files/blocks to exercise SeededRandom reordering.
                    let mut futs: Vec<BoxFuture<'_, Bytes>> = Vec::with_capacity(3);
                    let mut expected_slices = Vec::with_capacity(3);
                    for k in 0..3usize {
                        let path_idx = (op as usize + k) % PATH_COUNT;
                        let version = VERSIONS[active_version[path_idx]];
                        let block_idx =
                            (((op >> 2) as usize + k) % BLOCKS_PER_FILE as usize) as u64;
                        let offset =
                            block_idx * BLOCK + u64::from((op.wrapping_add(k as u8)) % 37) * 64;
                        let len = 512 + u64::from(op % 13) * 512;
                        let path = &paths[path_idx];
                        let range = offset..(offset + len).min(file_len as u64);
                        expected_slices.push(store.expected(path, Some(version), range.clone()));
                        let handle = cache.open(path, Some(version.to_owned()), file_len as u64);
                        futs.push(Box::pin(
                            async move { handle.read(range, None).await.unwrap() },
                        ));
                    }
                    let (got_batch, wakes) = exec.drive_all_recording(futs);
                    assert_eq!(got_batch, expected_slices);
                    reads.extend(got_batch);
                    wake_orders.push(wakes);
                }
                6 => {
                    // Flip a path to its other ETag version and read it to exercise stale-version
                    // retirement and compaction/replay interactions.
                    let path_idx = (op as usize / 14) % PATH_COUNT;
                    active_version[path_idx] ^= 1;
                    let block_idx = u64::from((op >> 3) % BLOCKS_PER_FILE as u8);
                    verify_read(
                        &cache,
                        path_idx,
                        active_version[path_idx],
                        block_idx,
                        op,
                        &mut reads,
                        &mut wake_orders,
                    );
                }
                7 => {
                    // Inject a one-shot chunk read fault (EIO or short read).
                    if (op / 14).is_multiple_of(2) {
                        sim.fail_next_chunk_read(io::ErrorKind::Other);
                    } else {
                        sim.short_read_next_chunk(256);
                    }
                }
                8 => {
                    // Inject a one-shot chunk write EIO.
                    sim.fail_next_chunk_write(io::ErrorKind::Other);
                }
                9 => {
                    // Inject a one-shot persistence log append fault (EIO or torn tail).
                    if (op / 14).is_multiple_of(2) {
                        sim.fail_next_log_append(io::ErrorKind::Other);
                    } else {
                        sim.tear_next_log_append(9);
                    }
                }
                10 => {
                    // Advance virtual clock and step background work.
                    sim.advance_time(Duration::from_millis(u64::from(op) + 1));
                    let _ = sim.run_until_idle();
                }
                11 => {
                    // Clean shutdown, warm restart, and verify readable state.
                    let _ = exec.drive(cache.shutdown());
                    drop(cache);
                    cache = build();
                    let path_idx = (op as usize / 14) % PATH_COUNT;
                    verify_read(
                        &cache,
                        path_idx,
                        active_version[path_idx],
                        0,
                        op,
                        &mut reads,
                        &mut wake_orders,
                    );
                }
                12 => {
                    // Abrupt process crash (possibly mid-flight), same-boot restart, and verify read.
                    let _ = sim.step();
                    sim.crash_process();
                    let next = build();
                    drop(cache);
                    cache = next;
                    let path_idx = (op as usize / 14) % PATH_COUNT;
                    verify_read(
                        &cache,
                        path_idx,
                        active_version[path_idx],
                        1,
                        op,
                        &mut reads,
                        &mut wake_orders,
                    );
                }
                _ => {
                    // Host reboot, cold restart, and verify read.
                    sim.reboot_host();
                    let next = build();
                    drop(cache);
                    cache = next;
                    let path_idx = (op as usize / 14) % PATH_COUNT;
                    verify_read(
                        &cache,
                        path_idx,
                        active_version[path_idx],
                        2,
                        op,
                        &mut reads,
                        &mut wake_orders,
                    );
                }
            }
        }

        // Final shutdown + restart pass verifying every active path/version remains readable.
        let _ = exec.drive(cache.shutdown());
        drop(cache);
        let verified = build();
        for (path_idx, &ver_idx) in active_version.iter().enumerate() {
            for block_idx in 0..BLOCKS_PER_FILE {
                verify_read(
                    &verified,
                    path_idx,
                    ver_idx,
                    block_idx,
                    path_idx as u8,
                    &mut reads,
                    &mut wake_orders,
                );
            }
        }
        let _ = exec.drive(verified.shutdown());
        drop(verified);
        let _ = sim.run_until_idle();

        let stats = sim.io_stats();
        Self {
            reads,
            wake_orders,
            v2_reads,
            sweep_bytes_written: warmup_eviction_bytes,
            remote_gets: store.gets(),
            chunk_reads: stats.chunk_reads(),
            chunk_writes: stats.chunk_writes(),
            log_appends: stats.log_appends(),
            bytes_read: stats.bytes_read(),
            bytes_written: stats.bytes_written(),
            boot_id: sim.boot_id(),
            now: sim.now(),
            log_bytes: sim.read_file("t4.log").unwrap_or_default(),
        }
    }
}

#[test]
fn seeded_replay_is_bit_for_bit_deterministic_across_seeded_workloads() {
    const SEEDS: [u64; 6] = [1, 7, 42, 99, 2025, 0x5eed_cafe];
    const OPS_PER_SEED: usize = 48;

    let file_len = (3 * BLOCK) as usize;
    let entries: Vec<(String, Option<String>, Bytes)> = (0..4usize)
        .flat_map(|i| {
            let path = format!("obj_{i}");
            ["v1", "v2"]
                .into_iter()
                .enumerate()
                .map(move |(ver_idx, ver)| {
                    let tag = (100 + ver_idx * 50 + i) as u8;
                    (
                        path.clone(),
                        Some(ver.to_owned()),
                        PatternBuilder::bytes(tag, file_len),
                    )
                })
        })
        .collect();

    let mut total_chunk_writes = 0u64;
    let mut total_failed_chunk_writes = 0u64;
    let mut total_chunk_reads = 0u64;
    let mut total_log_appends = 0u64;
    let mut total_v2_reads = 0usize;

    let seeds = DstSeedRange::resolve(&SEEDS);
    for (idx, &seed) in seeds.iter().enumerate() {
        DstSeedRange::announce(seed);
        let ops = ReplayTranscript::ops(seed, OPS_PER_SEED);
        let first = ReplayTranscript::run(seed, &ops, &entries);
        if idx < SEEDS.len() {
            let second = ReplayTranscript::run(seed, &ops, &entries);
            assert_eq!(first, second, "seed {seed} produced divergent replay");
        }
        // Within `verified`'s single uninterrupted lifetime (4 disk chunks = 4 * BLOCK bytes),
        // writing > 4 * BLOCK successful bytes requires evicting and reusing disk chunks.
        assert!(
            first.sweep_bytes_written > 4 * BLOCK,
            "seed {seed} uninterrupted 12-block sweep must evict and reuse 4-chunk disk (wrote {} bytes)",
            first.sweep_bytes_written
        );
        total_chunk_writes += first.chunk_writes;
        total_failed_chunk_writes += first.chunk_writes - (first.bytes_written / BLOCK);
        total_chunk_reads += first.chunk_reads;
        total_log_appends += first.log_appends;
        total_v2_reads += first.v2_reads;
    }

    if seeds.len() >= SEEDS.len() {
        assert!(total_chunk_writes > 24);
        assert!(
            total_failed_chunk_writes > 0,
            "seeded replay must trigger injected chunk-write faults"
        );
        assert!(
            total_v2_reads > 0,
            "seeded replay must exercise v1 -> v2 version transitions"
        );
        assert!(total_chunk_reads > 0);
        assert!(total_log_appends > 0);
    }
}

#[test]
fn truncate_file_and_read_file_inspect_simulated_disk() {
    let sim = Simulation::new(55);
    let data = PatternBuilder::bytes(55, BLOCK as usize);
    let store = ReferenceStore::new([("k".into(), Some("v1".into()), data.clone())]);

    let build = || {
        RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("disk.cache", 2 * BLOCK)
            .with_log_file("t4.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let cache = build();
    pollster::block_on(async {
        let file = cache.open("k", Some("v1".into()), BLOCK);
        assert_eq!(file.read(0..4096, None).await.unwrap(), data.slice(0..4096));
        cache.shutdown().await.unwrap();
    });
    drop(cache);

    let log_len = sim.file_size("t4.log").unwrap();
    assert!(log_len > 16);
    let raw = sim.read_file("t4.log").unwrap();
    assert_eq!(raw.len() as u64, log_len);

    // Truncate log to 4 bytes (invalid header) -> next open starts cold without panicking.
    sim.truncate_file("t4.log", 4).unwrap();
    assert_eq!(sim.file_size("t4.log").unwrap(), 4);
    store.reset_gets();
    let cache = build();
    let file = cache.open("k", Some("v1".into()), BLOCK);
    assert_eq!(pollster::block_on(file.read(0..BLOCK, None)).unwrap(), data);
    assert_eq!(store.gets(), 1);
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
    let file = cache.open("r", Some("v1".into()), BLOCK);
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
    let file = cache.open("w", Some("v1".into()), BLOCK);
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
        let cache = RemoteCache::builder(store.clone())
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
                let handle = cache.open(path, Some("v1".into()), BLOCK);
                Box::pin(async move { handle.read(0..4096, None).await.unwrap() })
                    as BoxFuture<'_, Bytes>
            })
            .collect();
        let _ = exec.drive_all(warm_futs);
        sim.run_until_idle();

        let wakes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut pending_reads: Vec<BoxFuture<'_, RemoteResult<Bytes>>> = files_data
            .iter()
            .map(|(path, _)| {
                let handle = cache.open(path, Some("v1".into()), BLOCK);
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

#[test]
fn reboot_host_rotates_boot_id_before_abort_wakers_reopen_cache() {
    let sim = Simulation::manual(303);
    let data = PatternBuilder::bytes(88, BLOCK as usize);
    let store = ReferenceStore::new([("boot_obj".into(), Some("v1".into()), data.clone())]);

    let build = || {
        RemoteCache::builder(store.clone())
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
        let file = warm.open("boot_obj", Some("v1".into()), BLOCK);
        assert_eq!(
            exec.drive(file.read(0..4096, None)).unwrap(),
            data.slice(0..4096)
        );
        exec.drive(warm.shutdown()).unwrap();
    }

    // Reopen in boot 1 (warm), start an in-flight disk read, and register the reopen waker.
    store.reset_gets();
    let live = build();
    let file = live.open("boot_obj", Some("v1".into()), BLOCK);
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
        let cache = RemoteCache::builder(store_cb.clone())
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
    let fresh_file = reopened.open("boot_obj", Some("v1".into()), BLOCK);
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
        let cache_a = RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("cache_a.dat", 4 * BLOCK)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();
        let cache_b = RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("cache_b.dat", 4 * BLOCK)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();

        let exec = LocalExecutor::new(sim.clone());
        let fa = cache_a.open("a", Some("v1".into()), BLOCK);
        let fb = cache_b.open("b", Some("v1".into()), BLOCK);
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
        RemoteCache::builder(store.clone())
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
    let fa = cache.open("a", Some("v1".into()), BLOCK);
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
    let fb = cache.open("b", Some("v1".into()), BLOCK);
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
        ("c0".into(), Some("v1".into()), data_c0.clone()),
        ("c1".into(), Some("v1".into()), data_c1.clone()),
        ("c2".into(), Some("v1".into()), data_c2.clone()),
    ]);

    let cache = Arc::new(
        RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("reentrant_full_queue.cache", 8 * BLOCK)
            .with_queue_depth(2)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap(),
    );

    let exec = LocalExecutor::new(sim.clone());
    let fa = cache.open("a", Some("v1".into()), BLOCK);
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
            let file = cache_cb.open(name, Some("v1".into()), BLOCK);
            let mut fut = std::pin::pin!(file.read(0..4096, None));
            let Poll::Ready(Ok(_)) = fut.as_mut().poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("{name} should enqueue into available queue slot without blocking");
            };
        }
        // Now the queue is full (2/2) AND the writer is still checked out: polling `c2`
        // enters full-queue `enqueue_landed`, must see 0 auto-steps, register its waker,
        // and return `Poll::Pending` promptly without spinning.
        let fc2 = cache_cb.open("c2", Some("v1".into()), BLOCK);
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
    let fb = cache.open("b", Some("v1".into()), BLOCK);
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
    use std::task::{RawWaker, RawWakerVTable};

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
        RawWaker::new(ptr, &VTABLE)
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

    const VTABLE: RawWakerVTable =
        RawWakerVTable::new(raw_clone, raw_wake, raw_wake_by_ref, raw_drop);

    let make_waker = |state: &Arc<RawProbeState>| -> Waker {
        let ptr = Arc::into_raw(Arc::clone(state)).cast::<()>();
        // SAFETY: `VTABLE` upholds `RawWaker` refcount invariants for `Arc<RawProbeState>`.
        unsafe { Waker::from_raw(RawWaker::new(ptr, &VTABLE)) }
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
    let file = cache.open("p", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(file.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    sim.run_until_idle();

    let mut read_fut = std::pin::pin!(file.read(0..4096, None));
    {
        let w1 = make_waker(&state);
        assert!(
            read_fut
                .as_mut()
                .poll(&mut Context::from_waker(&w1))
                .is_pending()
        );
        let w2 = make_waker(&state);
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

    assert!(state.clones.load(Ordering::Acquire) >= 5);
    assert!(state.drops.load(Ordering::Acquire) >= 3);
    assert!(state.wakes.load(Ordering::Acquire) >= 2);
}

#[test]
fn simulated_free_space_recovers_on_file_truncation_and_log_removal() {
    let sim = Simulation::new(604);
    let budget: u64 = 100 << 20;
    let data0 = PatternBuilder::bytes(140, BLOCK as usize);
    let data1 = PatternBuilder::bytes(141, BLOCK as usize);
    let store = ReferenceStore::new([
        ("b0".into(), Some("v1".into()), data0.clone()),
        ("b1".into(), Some("v1".into()), data1.clone()),
    ]);

    let cache = RemoteCache::builder(store.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("space.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    // Owner header page is already allocated; set free space budget to 100 MiB.
    sim.set_free_space(Some(budget));
    assert_eq!(sim.free_space(), Some(budget));

    // Write 1 MiB block to disk -> free space drops by exactly 1 MiB.
    pollster::block_on(async {
        let f0 = cache.open("b0", Some("v1".into()), BLOCK);
        assert_eq!(f0.read(0..4096, None).await.unwrap(), data0.slice(0..4096));
        assert_eq!(sim.free_space(), Some(budget - BLOCK));
        cache.shutdown().await.unwrap();
    });
    drop(cache);

    // Truncate back to the 1-page leading owner header -> the 1 MiB chunk is credited back.
    sim.truncate_file("space.cache", PAGE_SIZE as u64).unwrap();
    assert_eq!(sim.free_space(), Some(budget));

    // Verify ENOSPC when free space is smaller than 1 MiB, then recovery after truncating `b0`.
    let sim_enospc = Simulation::manual(606);
    let cache_enospc = RemoteCache::builder(store.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("enospc_recover.cache", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim_enospc)
        .build()
        .unwrap();
    let exec = LocalExecutor::new(sim_enospc.clone());
    sim_enospc.set_free_space(Some(budget));
    let f0 = cache_enospc.open("b0", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(f0.read(0..4096, None)).unwrap(),
        data0.slice(0..4096)
    );
    sim_enospc.run_until_idle();
    assert_eq!(sim_enospc.free_space(), Some(budget - BLOCK));
    // Submit `b1`'s 1 MiB write, then shrink remaining free space below 1 MiB -> ENOSPC leaves free space intact.
    let f1 = cache_enospc.open("b1", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(f1.read(0..4096, None)).unwrap(),
        data1.slice(0..4096)
    );
    assert!(sim_enospc.step());
    assert!(sim_enospc.pending_io_count() > 0);
    sim_enospc.set_free_space(Some(BLOCK / 2));
    sim_enospc.run_until_idle();
    assert_eq!(sim_enospc.free_space(), Some(BLOCK / 2));
    exec.drive(cache_enospc.shutdown()).unwrap();
    drop(cache_enospc);
    // Truncating past the leading owner page recovers the 1 MiB chunk.
    sim_enospc
        .truncate_file("enospc_recover.cache", PAGE_SIZE as u64)
        .unwrap();
    assert_eq!(sim_enospc.free_space(), Some(BLOCK / 2 + BLOCK));

    // Also verify log removal on reboot recovers the log's allocated pages.
    let sim_log = Simulation::new(605);
    sim_log.set_free_space(Some(budget));
    let cache_with_log = RemoteCache::builder(store.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("space_log.cache", 4 * BLOCK)
        .with_log_file("space_log.log")
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim_log)
        .build()
        .unwrap();
    pollster::block_on(async {
        let f0 = cache_with_log.open("b0", Some("v1".into()), BLOCK);
        let f1 = cache_with_log.open("b1", Some("v1".into()), BLOCK);
        assert_eq!(f0.read(0..4096, None).await.unwrap(), data0.slice(0..4096));
        assert_eq!(f1.read(0..4096, None).await.unwrap(), data1.slice(0..4096));
        cache_with_log.shutdown().await.unwrap();
    });
    drop(cache_with_log);
    assert!(sim_log.free_space().unwrap() < budget - 2 * BLOCK);

    // Truncate cache file to 0 and reboot so cold restart removes the old log file,
    // then truncate both files to 0 after shutdown to confirm zero leaked bytes.
    sim_log.truncate_file("space_log.cache", 0).unwrap();
    sim_log.reboot_host();
    let cold = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("space_log.cache", 4 * BLOCK)
        .with_log_file("space_log.log")
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim_log)
        .build()
        .unwrap();
    pollster::block_on(cold.shutdown()).unwrap();
    drop(cold);
    sim_log.truncate_file("space_log.cache", 0).unwrap();
    sim_log.truncate_file("space_log.log", 0).unwrap();
    assert_eq!(sim_log.free_space(), Some(budget));
}

#[test]
fn reboot_retires_dead_open_handles_immediately_without_double_credit_on_drop() {
    let sim = Simulation::new(2026);
    let budget = 100 * BLOCK;
    sim.set_free_space(Some(budget));

    let data = PatternBuilder::bytes(77, BLOCK as usize);
    let store = ReferenceStore::new([("obj".into(), Some("v1".into()), data.clone())]);

    let build = || {
        RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("reboot_open.cache", 4 * BLOCK)
            .with_log_file("reboot_open.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let dead_cache = build();
    let f = dead_cache.open("obj", Some("v1".into()), BLOCK);
    assert_eq!(
        pollster::block_on(f.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    pollster::block_on(dead_cache.shutdown()).unwrap();
    let free_before_reboot = sim.free_space().unwrap();

    // Keep `dead_cache` alive across reboot and reopen the same files.
    sim.reboot_host();
    let reopened = build();
    let f2 = reopened.open("obj", Some("v1".into()), BLOCK);
    assert_eq!(
        pollster::block_on(f2.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    pollster::block_on(reopened.shutdown()).unwrap();

    let free_while_dead_held = sim.free_space().unwrap();
    assert_eq!(
        free_while_dead_held, free_before_reboot,
        "replaced log allocation from crashed epoch must be reclaimed immediately"
    );

    drop((f, dead_cache));
    assert_eq!(
        sim.free_space().unwrap(),
        free_while_dead_held,
        "dropping a post-crash handle must not credit free space a second time"
    );
}

/// Passthrough [`t4::policy::PlacementPolicy`] wrapper running a custom hook before `on_admit`.
struct OnAdmitHookPolicy<F> {
    inner: FixedPlacementPolicy,
    on_admit_hook: F,
}

impl<F> t4::policy::PlacementPolicy for OnAdmitHookPolicy<F>
where
    F: Fn(t4::policy::Tier, t4::policy::ChunkId, t4::policy::BlockKey) + Send + Sync + 'static,
{
    fn on_memory_hit(&self, chunk: t4::policy::ChunkId, read: &t4::policy::BlockRead<'_>) {
        self.inner.on_memory_hit(chunk, read);
    }
    fn on_disk_hit(
        &self,
        chunk: t4::policy::ChunkId,
        read: &t4::policy::BlockRead<'_>,
    ) -> t4::policy::DiskHit {
        self.inner.on_disk_hit(chunk, read)
    }
    fn on_remote_read(&self, read: &t4::policy::BlockRead<'_>) -> Admit {
        self.inner.on_remote_read(read)
    }
    fn on_admit(
        &self,
        tier: t4::policy::Tier,
        chunk: t4::policy::ChunkId,
        block: t4::policy::BlockKey,
    ) {
        (self.on_admit_hook)(tier, chunk, block);
        self.inner.on_admit(tier, chunk, block);
    }
    fn pick_memory_victims(&self, count: usize) -> Vec<t4::policy::MemoryVictim> {
        self.inner.pick_memory_victims(count)
    }
    fn pick_disk_victims(&self, count: usize) -> Vec<t4::policy::ChunkId> {
        self.inner.pick_disk_victims(count)
    }
}

#[test]
fn manual_simulation_writer_panic_recovers_slot_wakes_waiters_and_fails_shutdown() {
    let sim = Simulation::manual(777);
    let data = PatternBuilder::bytes(88, BLOCK as usize);
    let store = ReferenceStore::new([
        ("p0".into(), Some("v1".into()), data.clone()),
        ("p1".into(), Some("v1".into()), data.clone()),
        ("p2".into(), Some("v1".into()), data.clone()),
    ]);
    let cache = RemoteCache::builder(store)
        .with_memory_capacity(4 * BLOCK)
        .with_disk_file("sim_panic.cache", 2 * BLOCK)
        .with_log_file("sim_panic.log")
        .with_queue_depth(1)
        .with_placement_policy(|sizes| OnAdmitHookPolicy {
            inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
            on_admit_hook: |tier, _, _| {
                if tier == t4::policy::Tier::Disk {
                    panic!("simulated disk writer on_admit panic");
                }
            },
        })
        .with_simulation(&sim)
        .build()
        .unwrap();

    let mut noop_cx = Context::from_waker(Waker::noop());
    // Fill the 1-slot DiskQueue (`p0`) so `p1` parks in `waiting_landings`.
    let f0 = cache.open("p0", Some("v1".into()), BLOCK);
    let mut fut0 = Box::pin(f0.read(0..4096, None));
    assert_eq!(
        match fut0.as_mut().poll(&mut noop_cx) {
            Poll::Ready(Ok(bytes)) => bytes,
            other => panic!("p0 should complete immediately from in-memory reference: {other:?}"),
        },
        data.slice(0..4096)
    );
    drop(fut0);
    drop(f0);

    let (read_woken, read_waker) = TestWaker::flag();
    let mut read_cx = Context::from_waker(&read_waker);
    let f1 = cache.open("p1", Some("v1".into()), BLOCK);
    let mut fut1 = Box::pin(f1.read(0..4096, None));
    assert!(fut1.as_mut().poll(&mut read_cx).is_pending());

    let (shut_woken, shut_waker) = TestWaker::flag();
    let mut shut_cx = Context::from_waker(&shut_waker);
    let mut shut_fut = Box::pin(cache.shutdown());
    assert!(shut_fut.as_mut().poll(&mut shut_cx).is_pending());

    // Step until `on_admit` panics inside `SimWriterSlot::step`.
    let mut caught_panic = false;
    for _ in 0..8 {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sim.step())) {
            Ok(true) => {}
            Ok(false) => break,
            Err(_) => {
                caught_panic = true;
                break;
            }
        }
    }
    assert!(
        caught_panic,
        "expected SimDiskWriter::step to unwind on on_admit panic"
    );
    assert!(
        read_woken.is_woken(),
        "SimWriterSlot::step unwind must wake waiting_landings"
    );
    assert!(
        shut_woken.is_woken(),
        "SimWriterSlot::step unwind must wake shutdown_wakers"
    );

    assert_eq!(
        match fut1.as_mut().poll(&mut read_cx) {
            Poll::Ready(Ok(bytes)) => bytes,
            other => panic!("waiting read must complete after simulated writer panic: {other:?}"),
        },
        data.slice(0..4096)
    );
    assert!(
        matches!(
            shut_fut.as_mut().poll(&mut shut_cx),
            Poll::Ready(Err(Error::Io(_)))
        ),
        "simulated shutdown() must report writer panic error"
    );

    // Log mutex must remain unpoisoned so subsequent new-path reads still succeed.
    let exec = LocalExecutor::new(sim);
    let f2 = cache.open("p2", Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(f2.read(0..4096, None)).unwrap(),
        data.slice(0..4096)
    );
    drop(shut_fut);
    drop(fut1);
    drop(f1);
    drop(f2);
    drop(cache);
}

#[test]
fn simulated_replay_panic_releases_locks_and_panicking_timer_wakes_siblings() {
    // 1. Policy panic during persistence replay must not leak the simulated writer or file locks.
    let sim = Simulation::new(808);
    let data = PatternBuilder::bytes(99, BLOCK as usize);
    let store = ReferenceStore::new([("persisted".into(), Some("v1".into()), data.clone())]);

    {
        let first = RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("replay_panic.cache", 2 * BLOCK)
            .with_log_file("replay_panic.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();
        pollster::block_on(async {
            let f = first.open("persisted", Some("v1".into()), BLOCK);
            assert_eq!(f.read(0..4096, None).await.unwrap(), data.slice(0..4096));
            first.shutdown().await.unwrap();
        });
    }

    let panic_open = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("replay_panic.cache", 2 * BLOCK)
            .with_log_file("replay_panic.log")
            .with_placement_policy(|sizes| OnAdmitHookPolicy {
                inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
                on_admit_hook: |_, _, _| {
                    panic!("injected policy panic during startup persistence replay")
                },
            })
            .with_simulation(&sim)
            .build();
    }));
    assert!(panic_open.is_err(), "expected replay panic");

    // Reopening immediately without `crash_process()` must acquire file locks cleanly.
    let reopened = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("replay_panic.cache", 2 * BLOCK)
        .with_log_file("replay_panic.log")
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .expect("locks must be released when startup replay panics");
    pollster::block_on(async {
        let f = reopened.open("persisted", Some("v1".into()), BLOCK);
        assert_eq!(f.read(0..4096, None).await.unwrap(), data.slice(0..4096));
        reopened.shutdown().await.unwrap();
    });
    drop(reopened);

    // 2. A panicking timer waker at the same deadline must not strand sibling expired timers.
    let mut t1 = sim.sleep(Duration::from_millis(10));
    let mut t2 = sim.sleep(Duration::from_millis(10));
    let mut t3 = sim.sleep(Duration::from_millis(20));

    let (panic_flag, panic_waker) =
        TestWaker::with_callback(|| panic!("injected timer waker panic"));
    let (sibling_flag, sibling_waker) = TestWaker::flag();
    let (later_flag, later_waker) = TestWaker::flag();

    assert!(
        t1.as_mut()
            .poll(&mut Context::from_waker(&panic_waker))
            .is_pending()
    );
    assert!(
        t2.as_mut()
            .poll(&mut Context::from_waker(&sibling_waker))
            .is_pending()
    );
    assert!(
        t3.as_mut()
            .poll(&mut Context::from_waker(&later_waker))
            .is_pending()
    );

    assert_eq!(sim.advance_time(Duration::from_millis(10)), 2);
    assert!(panic_flag.is_woken());
    assert!(
        sibling_flag.is_woken(),
        "sibling timer at the same deadline must wake despite panicking timer waker"
    );
    assert!(!later_flag.is_woken());
    assert_eq!(sim.next_timer_deadline(), Some(Duration::from_millis(20)));
    assert!(
        t2.as_mut()
            .poll(&mut Context::from_waker(&sibling_waker))
            .is_ready()
    );

    assert_eq!(sim.advance_time(Duration::from_millis(10)), 1);
    assert!(later_flag.is_woken());
    assert!(
        t3.as_mut()
            .poll(&mut Context::from_waker(&later_waker))
            .is_ready()
    );
}

#[cfg(feature = "object-store")]
mod object_store_dst {
    use futures_util::{FutureExt, TryStreamExt, stream::BoxStream};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
        ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
        PutResult, RenameOptions,
    };
    use t4::T4Caching;
    use t4_models::PageAlignment;

    use super::*;

    #[derive(Debug, Clone, Copy)]
    enum ReadFault {
        BeforeBody,
        AfterPrefix,
    }

    #[derive(Debug)]
    struct NetworkStore {
        objects: InMemory,
        sim: Simulation,
        latency: Duration,
        fault: std::sync::Mutex<Option<ReadFault>>,
    }

    impl std::fmt::Display for NetworkStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.objects.fmt(f)
        }
    }

    #[async_trait]
    impl ObjectStore for NetworkStore {
        async fn get_opts(
            &self,
            path: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.sim.sleep(self.latency).await;
            let head = options.head;
            let mut result = self.objects.get_opts(path, options).await?;
            if head {
                return Ok(result);
            }
            let error = || object_store::Error::Generic {
                store: "simulation",
                source: io::Error::from(io::ErrorKind::ConnectionReset).into(),
            };
            let fault = self.fault.lock().unwrap().take();
            match fault {
                None => (),
                Some(ReadFault::BeforeBody) => return Err(error()),
                Some(ReadFault::AfterPrefix) => {
                    let prefix = self
                        .objects
                        .get_range(path, result.range.start..result.range.start + 32)
                        .await?;
                    result.payload = GetResultPayload::Stream(Box::pin(stream::iter([
                        Ok(prefix),
                        Err(error()),
                    ])));
                }
            }
            Ok(result)
        }

        async fn put_opts(
            &self,
            path: &Path,
            data: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.sim.sleep(self.latency).await;
            self.objects.put_opts(path, data, opts).await
        }

        async fn put_multipart_opts(
            &self,
            path: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.objects.put_multipart_opts(path, opts).await
        }

        fn delete_stream(
            &self,
            paths: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.objects.delete_stream(paths)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.objects.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.objects.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            opts: CopyOptions,
        ) -> object_store::Result<()> {
            self.objects.copy_opts(from, to, opts).await
        }

        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            opts: RenameOptions,
        ) -> object_store::Result<()> {
            self.objects.rename_opts(from, to, opts).await
        }
    }

    struct ObjectScenario {
        exec: LocalExecutor,
        network: Arc<NetworkStore>,
        paths: [Path; 5],
        expected: BTreeMap<Path, Bytes>,
    }

    impl ObjectScenario {
        fn build(&self) -> T4Caching {
            T4Caching::builder(self.network.clone())
                .with_memory_capacity(2 * BLOCK)
                .with_disk_file("nvme0/data", 3 * BLOCK)
                .with_disk_file("nvme1/data", 3 * BLOCK)
                .with_log_file("objects.log")
                .with_max_log_bytes(256)
                .with_max_tracked_paths(2)
                .with_write_through_limit(16 * 1024)
                // The wrapper uses the default memory policy for writes and disk for remote reads.
                .with_placement_policy(|sizes| OnAdmitHookPolicy {
                    inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
                    on_admit_hook: |_, _, _| {},
                })
                .with_simulation(&self.exec.sim)
                .build()
                .unwrap()
        }

        fn check(&self, cache: &T4Caching) {
            self.exec.drive(async {
                for path in &self.paths {
                    let Some(data) = self.expected.get(path) else {
                        assert!(matches!(
                            cache.get(path).await,
                            Err(object_store::Error::NotFound { .. })
                        ));
                        assert!(matches!(
                            cache.head(path).await,
                            Err(object_store::Error::NotFound { .. })
                        ));
                        assert!(matches!(
                            cache.open(path).await,
                            Err(object_store::Error::NotFound { .. })
                        ));
                        continue;
                    };
                    let stored = self.network.objects.get(path).await.unwrap();
                    let meta = stored.meta.clone();
                    assert_eq!(stored.bytes().await.unwrap(), *data);
                    assert_eq!(meta.size, data.len() as u64);
                    let result = cache.get(path).await.unwrap();
                    assert_eq!(result.meta.e_tag, meta.e_tag);
                    assert_eq!(result.bytes().await.unwrap(), *data);
                    assert_eq!(cache.head(path).await.unwrap(), meta);
                    let ranges = [17..4333, 4095..5100];
                    let single = cache.get_range(path, ranges[0].clone()).await.unwrap();
                    assert_eq!(single, data.slice(17..4333));
                    PageAlignment::assert_offset(&single, 17, "get_range");
                    let parts = cache.get_ranges(path, &ranges).await.unwrap();
                    assert_eq!(parts.len(), ranges.len());
                    for (part, range) in parts.iter().zip(&ranges) {
                        assert_eq!(part, &data.slice(range.start as usize..range.end as usize));
                        PageAlignment::assert_offset(part, range.start, "get_ranges");
                    }
                    for handle in [
                        cache.open(path).await.unwrap(),
                        cache.open_listed(meta.clone()),
                    ] {
                        assert_eq!(handle.meta(), &meta);
                        if let Some(mem) = handle.try_read_memory(99..5011) {
                            assert_eq!(mem, data.slice(99..5011));
                            PageAlignment::assert_offset(&mem, 99, "try_read_memory");
                        }
                        let bytes = handle.read(99..5011, None).await.unwrap();
                        assert_eq!(bytes, data.slice(99..5011));
                        PageAlignment::assert_offset(&bytes, 99, "read");
                    }
                }
                let actual: Vec<_> = cache.list(None).try_collect().await.unwrap();
                let expected: Vec<_> = self.network.objects.list(None).try_collect().await.unwrap();
                assert_eq!(actual, expected);
                assert!(actual.iter().map(|m| &m.location).eq(self.expected.keys()));
            });
            self.exec.sim.run_until_idle();
        }

        fn run(seed: u64, order: IoCompletionOrder) {
            let sim = Simulation::manual(seed);
            sim.set_completion_order(order);
            sim.set_prefix_device("nvme1/*", 1);
            let random = ReplayTranscript::ops(seed, 13);
            let mut paths = std::array::from_fn(|i| Path::from(format!("table/part-{i}")));
            paths.rotate_left(random[0] as usize % 5);
            let [a, b, c, d, e] = paths.clone();
            let network = Arc::new(NetworkStore {
                objects: InMemory::new(),
                sim: sim.clone(),
                latency: Duration::from_millis(1 + u64::from(random[1] % 7)),
                fault: Default::default(),
            });
            let mut scenario = Self {
                exec: LocalExecutor::new(sim.clone()),
                network: network.clone(),
                paths,
                expected: BTreeMap::new(),
            };
            let exec = &scenario.exec;
            let mut cache = scenario.build();
            let first = PatternBuilder::bytes(random[2], 8192);
            exec.drive(cache.put(&a, first.clone().into())).unwrap();
            scenario.expected.insert(a.clone(), first.clone());
            let handle = exec.drive(cache.open(&a)).unwrap();
            let hit = handle.try_read_memory(31..513).unwrap();
            assert_eq!(hit, first.slice(31..513));
            PageAlignment::assert_offset(&hit, 31, "write-through");
            drop(hit);
            drop(handle);
            scenario.check(&cache);

            // Cancel the overwrite before the backend timer expires.
            let second = PatternBuilder::bytes(random[3], 32768);
            assert!(
                cache
                    .put(&a, second.clone().into())
                    .now_or_never()
                    .is_none()
            );
            scenario.check(&cache);
            let mut upload = exec.drive(cache.put_multipart(&b)).unwrap();
            for part in second.chunks(16384) {
                exec.drive(upload.put_part(Bytes::copy_from_slice(part).into()))
                    .unwrap();
            }
            exec.drive(upload.complete()).unwrap();
            drop(upload);
            scenario.expected.insert(b.clone(), second.clone());
            *network.fault.lock().unwrap() = Some(ReadFault::BeforeBody);
            assert!(exec.drive(cache.get_range(&b, 13..20000)).is_err());
            assert!(network.fault.lock().unwrap().is_none());
            sim.short_write_next_chunk(PAGE_SIZE);
            let before = sim.io_stats().chunk_writes();
            scenario.check(&cache);
            assert!(sim.io_stats().chunk_writes() >= before + 2);

            // Cancel a disk read after submission and before completion.
            assert!(cache.get_range(&b, 13..88).now_or_never().is_none());
            assert!(sim.pending_io_count() > 0);
            scenario.check(&cache);

            sim.fail_next_chunk_read(io::ErrorKind::Other);
            let before = sim.io_stats().chunk_reads();
            scenario.check(&cache);
            assert!(sim.io_stats().chunk_reads() > before);

            exec.drive(cache.copy(&b, &c)).unwrap();
            scenario.expected.insert(c.clone(), second.clone());
            *network.fault.lock().unwrap() = Some(ReadFault::AfterPrefix);
            assert!(exec.drive(cache.get_range(&c, 13..20000)).is_err());
            assert!(network.fault.lock().unwrap().is_none());
            sim.fail_next_chunk_write(io::ErrorKind::Other);
            scenario.check(&cache);

            sim.set_device_free_space(1, Some(BLOCK));
            let before = sim.io_stats().chunk_writes();
            exec.drive(cache.rename(&c, &d)).unwrap();
            scenario.expected.remove(&c);
            scenario.expected.insert(d.clone(), second.clone());
            scenario.check(&cache);
            assert_eq!(sim.io_stats().chunk_writes(), before);
            sim.set_device_free_space(1, None);

            let third = PatternBuilder::bytes(random[4], 24576);
            exec.drive(cache.put(&e, third.clone().into())).unwrap();
            scenario.expected.insert(e.clone(), third.clone());
            scenario.check(&cache);
            // Warm two distinct chunks, then submit both reads before the first completion.
            for path in [&d, &e] {
                let bytes = exec.drive(cache.get_range(path, 37..8181)).unwrap();
                assert_eq!(bytes, scenario.expected[path].slice(37..8181));
                sim.run_until_idle();
            }
            let before = sim.io_stats().chunk_reads();
            let (results, wakes) = exec.drive_all_recording(vec![
                Box::pin(cache.get_range(&d, 37..8181)),
                Box::pin(cache.get_range(&e, 37..8181)),
            ]);
            assert_eq!(sim.io_stats().chunk_reads(), before + 2);
            if order == IoCompletionOrder::Lifo {
                assert_eq!(wakes.first(), Some(&1));
            }
            for (result, data) in results.into_iter().zip([second, third]) {
                let bytes = result.unwrap();
                assert_eq!(bytes, data.slice(37..8181));
                PageAlignment::assert_offset(&bytes, 37, "concurrent disk read");
            }
            exec.drive(cache.shutdown()).unwrap();
            drop(cache);
            cache = scenario.build();
            scenario.check(&cache);

            // Mix overwrites on both sides of the write-through limit with copies across FIFO eviction.
            for &op in &random[5..] {
                let path = &scenario.paths[usize::from(op) % scenario.paths.len()];
                let data = if op & 1 == 0 && path != &e {
                    exec.drive(cache.copy(&e, path)).unwrap();
                    scenario.expected[&e].clone()
                } else {
                    let size = if op & 2 == 0 { 8192 } else { 32768 };
                    let bytes = PatternBuilder::bytes(op, size);
                    exec.drive(cache.put(path, bytes.clone().into())).unwrap();
                    bytes
                };
                scenario.expected.insert(path.clone(), data);
                scenario.check(&cache);
            }

            exec.drive(cache.delete(&a)).unwrap();
            scenario.expected.remove(&a);
            scenario.check(&cache);
            let deleted = vec![b.clone(), d.clone()];
            let paths = stream::iter(deleted.clone().into_iter().map(Ok));
            assert_eq!(
                exec.drive(cache.delete_stream(Box::pin(paths)).try_collect::<Vec<_>>())
                    .unwrap(),
                deleted
            );
            scenario.expected.remove(&b);
            scenario.expected.remove(&d);
            scenario.check(&cache);

            sim.crash_process();
            drop(cache);
            cache = scenario.build();
            scenario.check(&cache);
            exec.drive(cache.shutdown()).unwrap();
        }
    }

    #[test]
    fn memory_only_mutations_leave_the_log_unchanged() {
        let sim = Simulation::manual(37038);
        let exec = LocalExecutor::new(sim.clone());
        let path = Path::from("target");
        let cache = T4Caching::builder(Arc::new(InMemory::new()))
            .with_memory_capacity(2 * BLOCK)
            .with_disk_file("data", 4 * BLOCK)
            .with_log_file("objects.log")
            .with_write_through()
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory))
            .with_simulation(&sim)
            .build()
            .unwrap();
        let base = sim.file_size("objects.log").unwrap();
        for bytes in [b"old", b"new"] {
            exec.drive(cache.put(&path, Bytes::from_static(bytes).into()))
                .unwrap();
        }
        exec.drive(cache.delete(&path)).unwrap();
        assert_eq!(sim.file_size("objects.log").unwrap(), base);
        exec.drive(cache.shutdown()).unwrap();
        assert_eq!(sim.file_size("objects.log").unwrap(), base);
    }

    #[cfg(feature = "__fuzz")]
    #[test]
    fn busy_writer_defers_retirement_compaction_until_batch_end() {
        let sim = Simulation::manual(246);
        let exec = LocalExecutor::new(sim.clone());
        let inner = Arc::new(InMemory::new());
        let queued = Path::from("queued");
        let active = Path::from("active");
        let spill = Path::from("spill");
        let build = || {
            T4Caching::builder(inner.clone())
                .with_memory_capacity(BLOCK)
                .with_disk_file("data", 4 * BLOCK)
                .with_log_file("objects.log")
                .with_max_log_bytes(1)
                .with_write_through()
                .with_simulation(&sim)
                .build()
                .unwrap()
        };
        let cache = build();
        let put = |path: &Path| {
            exec.drive(cache.put(path, Bytes::from_static(b"abc").into()))
                .unwrap();
        };
        for path in [&queued, &active, &spill] {
            put(path);
            sim.run_until_idle();
        }
        // The first pair now resides on disk. The next put queues both the RAM victim
        // and the new block. Its long path exceeds the minimum threshold (the base size).
        let pressure = Path::from("p".repeat(512));
        put(&pressure);
        assert!(sim.has_pending_work());
        assert_eq!(sim.pending_io_count(), 0);
        let log_size = || sim.file_size("objects.log").unwrap();
        let before = log_size();
        exec.drive(cache.delete(&queued)).unwrap();
        let first_free = log_size();
        assert!(
            first_free > before,
            "queued batch: {before} -> {first_free}"
        );

        // The writer drains the queue. Both writes wait for the next I/O step.
        assert!(sim.step());
        assert_eq!(sim.pending_io_count(), 2);
        let before = log_size();
        exec.drive(cache.delete(&active)).unwrap();
        let second_free = log_size();
        assert!(
            second_free > before,
            "active batch: {before} -> {second_free}"
        );
        sim.run_until_idle();
        assert!(log_size() < second_free);
        sim.crash_process();
        drop(cache);

        let reopened = build();
        assert_eq!(reopened.check_at_rest().unwrap().len(), 2);
        assert_eq!(exec.drive(reopened.known_size(&queued)), None);
        assert_eq!(exec.drive(reopened.known_size(&active)), None);
        assert_eq!(exec.drive(reopened.known_size(&spill)), Some(3));
        assert_eq!(exec.drive(reopened.known_size(&pressure)), Some(3));
        exec.drive(reopened.shutdown()).unwrap();
    }

    #[cfg(feature = "__fuzz")]
    #[test]
    fn parked_partial_victim_batch_flushes_and_compacts_on_retirement() {
        for manual in [true, false] {
            let sim = if manual {
                Simulation::manual(247)
            } else {
                Simulation::new(247)
            };
            let exec = LocalExecutor::new(sim.clone());
            let inner = Arc::new(InMemory::new());
            let build = || {
                T4Caching::builder(inner.clone())
                    .with_memory_capacity(16 * BLOCK)
                    .with_disk_file("data", 40 * BLOCK)
                    .with_log_file("objects.log")
                    // Sixteen Paths fit. The next flush adds 16 Adds and a Free.
                    .with_max_log_bytes(720)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Memory))
                    .with_simulation(&sim)
                    .build()
                    .unwrap()
            };
            let cache = build();
            let disk_path = |index: usize| Path::from(format!("disk-{index:02}"));
            let spill_probe = |index: usize| Path::from(format!("spill-{index:02}"));
            let ram_path = |index: usize| Path::from(format!("ram-{index:02}-{}", "r".repeat(256)));
            let admit = |path: &Path| {
                exec.drive(inner.put(path, Bytes::from_static(b"abc").into()))
                    .unwrap();
                assert_eq!(
                    exec.drive(cache.get_range(path, 0..3)).unwrap(),
                    Bytes::from_static(b"abc")
                );
            };
            // Fill 16 memory chunks, queue all 16 as victims, and flush that full batch to disk.
            for index in 0..16 {
                admit(&disk_path(index));
            }
            for index in 0..16 {
                admit(&spill_probe(index));
            }
            if manual {
                assert!(sim.has_pending_work());
                sim.run_until_idle();
            } else {
                assert!(!sim.has_pending_work());
            }

            // Auto mode admits the last spill probe after the full batch completes.
            // Fill the rest of RAM, then park eight victims below the batch threshold.
            let free_slots = if manual { 16 } else { 15 };
            for index in 0..free_slots + 8 {
                admit(&ram_path(index));
            }
            assert!(!sim.has_pending_work());

            let log_size = || sim.file_size("objects.log").unwrap();
            let before = log_size();
            let deleted = disk_path(0);
            exec.drive(cache.delete(&deleted)).unwrap();
            if manual {
                let after_delete = log_size();
                assert!(after_delete > before);
                assert!(sim.step(), "retirement must wake the partial batch");
                let submitted = log_size();
                assert!(submitted > after_delete);
                sim.run_until_idle();
                assert!(log_size() < submitted);
            } else {
                // Auto-stepping drains the woken partial batch after dropping the log lock.
                assert!(!sim.has_pending_work());
            }

            sim.crash_process();
            drop(cache);
            let reopened = build();
            // 15 surviving initial disk blocks + 8 flushed partial-batch victims = 23 disk blocks.
            assert_eq!(
                reopened.check_at_rest().unwrap().len(),
                23,
                "manual={manual}"
            );
            assert_eq!(exec.drive(reopened.known_size(&deleted)), None);
            assert_eq!(exec.drive(reopened.known_size(&disk_path(1))), Some(3));
            exec.drive(reopened.shutdown()).unwrap();
        }
    }

    #[cfg(feature = "__fuzz")]
    #[test]
    fn idle_retirement_promotes_a_provisional_version_before_crash() {
        // Two Paths and the first Add fit below 880 bytes. The last Add and Free cross it.
        let target = "a".repeat(512);
        let survivor = "b".repeat(256);
        let old = Bytes::from_static(b"old");
        let new = Bytes::from_static(b"new");
        for fault in [None, Some(0), Some(9)] {
            let sim = Simulation::manual(244);
            let exec = LocalExecutor::new(sim.clone());
            let source = StragglerSource::new(sim.clone(), new.clone(), &target);
            let build = || {
                RemoteCache::builder(source.clone())
                    .with_memory_capacity(BLOCK)
                    .with_disk_file("data", 4 * BLOCK)
                    .with_log_file("objects.log")
                    .with_max_log_bytes(880)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .with_simulation(&sim)
                    .build()
                    .unwrap()
            };
            let cache = build();
            exec.drive(cache.admit_committed(&target, Some("old".into()), [old.clone()]));
            sim.run_until_idle();
            let file = cache.open(&target, Some("new".into()), 3);
            let mut read = Box::pin(file.read(0..3, None));
            // Stall the read so the survivor gets a later ID than the provisional version.
            assert!(
                read.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert_eq!(source.gets_started(), 1);
            exec.drive(cache.admit_committed(&survivor, Some("live".into()), [old.clone()]));
            sim.run_until_idle();
            let before = sim.file_size("objects.log").unwrap();
            assert!(before > 512);
            match fault {
                None => {}
                Some(0) => sim.fail_next_log_append(io::ErrorKind::Other),
                Some(bytes) => sim.tear_next_log_append(bytes),
            }
            // Release the claim before promotion so the sole admission can persist the block.
            drop(read);
            drop(file);
            exec.drive(cache.admit_committed(&target, Some("new".into()), [new.clone()]));
            if fault.is_none() {
                assert!(sim.file_size("objects.log").unwrap() > before);
                assert!(sim.step());
                let before_compaction = sim.file_size("objects.log").unwrap();
                sim.run_until_idle();
                assert!(sim.file_size("objects.log").unwrap() < before_compaction);
                cache.check_at_rest().unwrap();
            } else {
                assert_eq!(sim.file_size("objects.log").unwrap(), 0);
            }
            sim.crash_process();
            drop(cache);
            let reopened = build();
            assert_eq!(
                reopened.check_at_rest().unwrap().len(),
                if fault.is_none() { 2 } else { 0 }
            );
            if fault.is_none() {
                let live = reopened.open(&survivor, Some("live".into()), 3);
                let gets = source.gets_started();
                assert_eq!(exec.drive(live.read(0..3, None)).unwrap(), old);
                let promoted = reopened.open(&target, Some("new".into()), 3);
                assert_eq!(exec.drive(promoted.read(0..3, None)).unwrap(), new);
                assert_eq!(source.gets_started(), gets);
            }
            exec.drive(reopened.shutdown()).unwrap();
        }
    }

    #[cfg(feature = "__fuzz")]
    #[test]
    fn idle_forget_wakes_writer_for_compaction_before_crash() {
        for tear in [false, true] {
            let sim = Simulation::manual(245);
            let exec = LocalExecutor::new(sim.clone());
            let inner = Arc::new(InMemory::new());
            let target = Path::from("a".repeat(512));
            let survivor = Path::from("b".repeat(256));
            let build = || {
                T4Caching::builder(inner.clone())
                    .with_memory_capacity(BLOCK)
                    .with_disk_file("data", 4 * BLOCK)
                    .with_log_file("objects.log")
                    .with_max_log_bytes(880)
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .with_simulation(&sim)
                    .build()
                    .unwrap()
            };
            let cache = build();
            for path in [&target, &survivor] {
                exec.drive(inner.put(path, Bytes::from_static(b"abc").into()))
                    .unwrap();
                exec.drive(cache.get_range(path, 0..3)).unwrap();
                sim.run_until_idle();
            }
            let before = sim.file_size("objects.log").unwrap();
            if tear {
                sim.tear_next_log_append(9);
            }
            exec.drive(cache.delete(&target)).unwrap();
            if !tear {
                assert!(sim.file_size("objects.log").unwrap() > before);
                assert!(sim.step(), "retirement must wake the idle writer");
                sim.run_until_idle();
            }
            let after = sim.file_size("objects.log").unwrap();
            assert!(after < before, "{before} -> {after}");
            assert_eq!(after == 0, tear);
            sim.crash_process();
            drop(cache);
            let reopened = build();
            assert_eq!(reopened.check_at_rest().unwrap().len(), usize::from(!tear));
            assert_eq!(exec.drive(reopened.known_size(&target)), None);
            assert_eq!(
                exec.drive(reopened.known_size(&survivor)),
                (!tear).then_some(3)
            );
            exec.drive(reopened.shutdown()).unwrap();
        }
    }

    #[test]
    fn kill_after_overwrite_and_delete() {
        let results = [false, true].map(|delete| {
            let sim = Simulation::manual(37037);
            let exec = LocalExecutor::new(sim.clone());
            let inner = Arc::new(InMemory::new());
            let path = Path::from("target");
            let old = PatternBuilder::bytes(101, BLOCK as usize);
            let build = || {
                T4Caching::builder(inner.clone())
                    .with_memory_capacity(BLOCK)
                    .with_disk_file("data", 4 * BLOCK)
                    .with_log_file("objects.log")
                    .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                    .with_simulation(&sim)
                    .build()
                    .unwrap()
            };
            let cache = build();
            // The next batch flushes the first block's Add before the mutation.
            for key in [&path, &Path::from("other")] {
                exec.drive(inner.put(key, old.clone().into())).unwrap();
                assert_eq!(
                    exec.drive(cache.get_range(key, 0..4096)).unwrap(),
                    old.slice(..4096)
                );
                sim.run_until_idle();
            }
            let stale = exec.drive(inner.head(&path)).unwrap();
            if delete {
                exec.drive(cache.delete(&path)).unwrap();
            } else {
                exec.drive(cache.put(&path, Bytes::from_static(b"new").into()))
                    .unwrap();
            }
            sim.crash_process();
            drop(cache);
            let reopened = build();
            exec.drive(reopened.open_listed(stale).read(0..4096, None))
                .map(|bytes| bytes[0])
        });
        assert!(
            matches!(
                results,
                [
                    Err(object_store::Error::Precondition { .. }),
                    Err(object_store::Error::NotFound { .. })
                ]
            ),
            "{results:?}"
        );
    }

    #[test]
    fn kill_after_promoted_disk_hit_or_unflushed_provisional_retirement() {
        for (promote_first, delete) in [(true, false), (true, true), (false, true)] {
            let sim = Simulation::manual(37038);
            let exec = LocalExecutor::new(sim.clone());
            let inner = Arc::new(InMemory::new());
            let path = Path::from("target");
            let old = PatternBuilder::bytes(101, BLOCK as usize);
            let build = || {
                T4Caching::builder(inner.clone())
                    .with_memory_capacity(BLOCK)
                    .with_disk_file("data", 8 * BLOCK)
                    .with_log_file("objects.log")
                    .with_max_tracked_paths(2)
                    .with_simulation(&sim)
                    .build()
                    .unwrap()
            };
            let cache = build();
            exec.drive(inner.put(&path, old.clone().into())).unwrap();
            let stale = exec.drive(inner.head(&path)).unwrap();
            assert_eq!(
                exec.drive(cache.get_range(&path, 0..4096)).unwrap(),
                old.slice(..4096)
            );
            // Evict `target` from the 1-block RAM tier to disk and flush its `Add` via a second
            // disk eviction batch.
            for idx in 0..3u8 {
                let filler = Path::from(format!("filler-{idx}"));
                let bytes = PatternBuilder::bytes(110 + idx, BLOCK as usize);
                exec.drive(inner.put(&filler, bytes.clone().into()))
                    .unwrap();
                for _ in 0..2 {
                    assert_eq!(
                        exec.drive(cache.get_range(&filler, 0..4096)).unwrap(),
                        bytes.slice(..4096)
                    );
                }
                sim.run_until_idle();
            }

            if promote_first {
                // Under default `ClockPolicy`, two disk hits promote `target` back to RAM and
                // queue `LogEntry::Free` in `append.pending` without flushing `<log>`.
                for _ in 0..2 {
                    assert_eq!(
                        exec.drive(cache.get_range(&path, 0..4096)).unwrap(),
                        old.slice(..4096)
                    );
                }
                sim.run_until_idle();
            } else {
                // Commit an unflushed provisional v2 in RAM over disk-persisted v1 before delete.
                let mid = PatternBuilder::bytes(202, BLOCK as usize);
                exec.drive(inner.put(&path, mid.clone().into())).unwrap();
                let mid_meta = exec.drive(inner.head(&path)).unwrap();
                assert_eq!(
                    exec.drive(cache.open_listed(mid_meta).read(0..4096, None))
                        .unwrap(),
                    mid.slice(..4096)
                );
            }

            if delete {
                exec.drive(cache.delete(&path)).unwrap();
            } else {
                exec.drive(cache.put(&path, Bytes::from_static(b"new").into()))
                    .unwrap();
            }
            sim.crash_process();
            drop(cache);

            let reopened = build();
            assert_eq!(exec.drive(reopened.known_size(&path)), None);
            let res = exec.drive(reopened.open_listed(stale).read(0..4096, None));
            if delete {
                assert!(
                    matches!(res, Err(object_store::Error::NotFound { .. })),
                    "{res:?}"
                );
            } else {
                assert!(
                    matches!(res, Err(object_store::Error::Precondition { .. })),
                    "{res:?}"
                );
            }
        }
    }

    #[test]
    fn post_shutdown_retirement_invalidates_sealed_log_and_simulated_drop_preserves_committed_log()
    {
        let sim = Simulation::manual(37039);
        let exec = LocalExecutor::new(sim.clone());
        let inner = Arc::new(InMemory::new());
        let build = || {
            T4Caching::builder(inner.clone())
                .with_memory_capacity(BLOCK)
                .with_disk_file("data", 4 * BLOCK)
                .with_log_file("objects.log")
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };

        // 1. Simulated `Drop` without `shutdown().await` or `crash_process()` preserves already
        //    flushed `<log>` entries (modeling abrupt process exit per `doc/13-persistence.md`).
        let warm = Path::from("warm");
        let warm_bytes = PatternBuilder::bytes(77, BLOCK as usize);
        let other = Path::from("other");
        let other_bytes = PatternBuilder::bytes(88, BLOCK as usize);
        let cache = build();
        exec.drive(inner.put(&warm, warm_bytes.clone().into()))
            .unwrap();
        exec.drive(inner.put(&other, other_bytes.clone().into()))
            .unwrap();
        assert_eq!(
            exec.drive(cache.get_range(&warm, 0..4096)).unwrap(),
            warm_bytes.slice(..4096)
        );
        sim.run_until_idle();
        assert_eq!(
            exec.drive(cache.get_range(&other, 0..4096)).unwrap(),
            other_bytes.slice(..4096)
        );
        sim.run_until_idle();
        drop(cache);

        let reopened = build();
        assert_eq!(exec.drive(reopened.known_size(&warm)), Some(BLOCK));

        // 2. Post-`shutdown().await` retirement invalidates the sealed log so same-boot reopen
        //    never resurrects retired disk blocks.
        let stale_warm = exec.drive(inner.head(&warm)).unwrap();
        exec.drive(reopened.shutdown()).unwrap();
        exec.drive(reopened.delete(&warm)).unwrap();
        drop(reopened);

        let after_sealed_delete = build();
        assert_eq!(exec.drive(after_sealed_delete.known_size(&warm)), None);
        assert!(matches!(
            exec.drive(
                after_sealed_delete
                    .open_listed(stale_warm)
                    .read(0..4096, None)
            ),
            Err(object_store::Error::NotFound { .. })
        ));
    }

    #[test]
    fn seeded_object_store_faults_and_restarts() {
        const DEFAULTS: [u64; 2] = [100, 202];
        for (seed, order) in DstSeedRange::resolve_with_orders(&DEFAULTS) {
            DstSeedRange::announce(seed);
            ObjectScenario::run(seed, order);
        }
    }

    #[test]
    fn t4_caching_runs_single_threaded_with_zero_threads_and_persists_on_shutdown() {
        let sim = Simulation::manual(31415);
        let exec = LocalExecutor::new(sim.clone());
        let inner = Arc::new(InMemory::new());
        let path = Path::from("parquet/part-0.parquet");
        let payload = PatternBuilder::bytes(9, (2 * BLOCK) as usize);
        pollster::block_on(inner.put(&path, payload.clone().into())).unwrap();

        let build = || {
            T4Caching::builder(inner.clone())
                .with_memory_capacity(BLOCK)
                .with_disk_file("nvme.cache", 4 * BLOCK)
                .with_log_file("t4.log")
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };

        let store = build();
        ThreadInspector::assert_no_t4_background_threads();
        let bytes = exec.drive(async {
            let result = store.get(&path).await.unwrap();
            result.bytes().await.unwrap()
        });
        assert_eq!(bytes, payload);
        exec.drive(store.shutdown()).unwrap();
        drop(store);

        // Reopen in same boot and verify known_size and warm read from disk.
        let reopened = build();
        ThreadInspector::assert_no_t4_background_threads();
        assert_eq!(
            exec.drive(reopened.known_size(&path)),
            Some(payload.len() as u64)
        );
        let again = exec.drive(async {
            let handle = reopened.open(&path).await.unwrap();
            handle.read(0..payload.len() as u64, None).await.unwrap()
        });
        assert_eq!(again, payload);
        exec.drive(reopened.shutdown()).unwrap();
        ThreadInspector::assert_no_t4_background_threads();
    }

    #[test]
    fn t4_caching_bounded_paths_online_compaction_crash_and_warm_recovery() {
        const OBJECTS: usize = 36;
        const MAX_LOG_BYTES: u64 = 1024;

        let sim = Simulation::manual(271828);
        let exec = LocalExecutor::new(sim.clone());
        let inner = Arc::new(InMemory::new());
        let mut paths = Vec::with_capacity(OBJECTS);
        let mut payloads = Vec::with_capacity(OBJECTS);
        for i in 0..OBJECTS {
            let path = Path::from(format!(
                "compact-dst/part-{i:03}-padding-for-bounded-log-compaction.parquet"
            ));
            let payload = PatternBuilder::bytes(200 + i as u8, BLOCK as usize);
            pollster::block_on(inner.put(&path, payload.clone().into())).unwrap();
            paths.push(path);
            payloads.push(payload);
        }

        let build = || {
            T4Caching::builder(inner.clone())
                .with_memory_capacity(BLOCK)
                .with_disk_file("compact_t4.cache", 4 * BLOCK)
                .with_log_file("compact_t4.log")
                .with_max_log_bytes(MAX_LOG_BYTES)
                .with_max_tracked_paths(3)
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .with_simulation(&sim)
                .build()
                .unwrap()
        };

        let store = build();
        let mut prev_log_size = sim.file_size("compact_t4.log").unwrap();
        let mut compactions = 0usize;
        for i in 0..OBJECTS {
            let got = exec.drive(async {
                let res = store.get(&paths[i]).await.unwrap();
                res.bytes().await.unwrap()
            });
            assert_eq!(got, payloads[i]);
            sim.run_until_idle();
            let log_size = sim.file_size("compact_t4.log").unwrap();
            if log_size < prev_log_size {
                compactions += 1;
            }
            prev_log_size = log_size;
        }
        assert!(
            compactions >= 2,
            "expected online log compactions under bounded paths, saw {compactions}"
        );

        // Abrupt SIGKILL crash without calling shutdown(), then reopen warm in the same boot.
        sim.crash_process();
        drop(store);

        let reopened = build();
        let known: Vec<usize> = (0..OBJECTS)
            .filter(|&i| exec.drive(reopened.known_size(&paths[i])).is_some())
            .collect();
        assert!(
            !known.is_empty() && known.len() <= 3,
            "bounded paths + compacted log must recover 1..=3 warm tracked paths, got {known:?}"
        );
        let chunk_reads_before = sim.io_stats().chunk_reads();
        for &i in &known {
            let got = exec.drive(async {
                let handle = reopened.open(&paths[i]).await.unwrap();
                handle.read(0..BLOCK, None).await.unwrap()
            });
            assert_eq!(got, payloads[i]);
        }
        assert!(
            sim.io_stats().chunk_reads() > chunk_reads_before,
            "warm recovered blocks must be served from simulated disk"
        );
        exec.drive(reopened.shutdown()).unwrap();
    }
}

#[test]
fn cache_open_rejects_reboot_during_placement_policy_construction() {
    let sim = Simulation::new(12);
    let crasher = sim.clone();
    let store = ReferenceStore::new([]);
    let res = RemoteCache::builder(store.clone())
        .with_memory_capacity(BLOCK)
        .with_disk_file("epoch.cache", 2 * BLOCK)
        .with_placement_policy(move |sizes| {
            crasher.reboot_host();
            FixedPlacementPolicy::new(sizes, Admit::Disk)
        })
        .with_simulation(&sim)
        .build();
    assert!(
        res.is_err(),
        "cache open crossing a host reboot must fail instead of spanning two epochs"
    );
    let fresh = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("epoch.cache", 2 * BLOCK)
        .with_simulation(&sim)
        .build()
        .unwrap();
    pollster::block_on(fresh.shutdown()).unwrap();
}

#[test]
fn stale_writer_resumed_across_reboot_in_queue_waker_does_not_consume_next_boot_fault() {
    let sim = Simulation::manual(777);
    let data = PatternBuilder::bytes(88, BLOCK as usize);
    let store = ReferenceStore::new([
        ("p0".into(), Some("v1".into()), data.clone()),
        ("p1".into(), Some("v1".into()), data.clone()),
    ]);
    let build = || {
        RemoteCache::builder(store.clone())
            .with_memory_capacity(4 * BLOCK)
            .with_disk_file("probe.cache", 2 * BLOCK)
            .with_log_file("probe.log")
            .with_queue_depth(1)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };
    let cache = build();
    let f0 = cache.open("p0", Some("v1".into()), BLOCK);
    assert!(
        std::pin::pin!(f0.read(0..4096, None))
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    let f1 = cache.open("p1", Some("v1".into()), BLOCK);
    let mut fut1 = std::pin::pin!(f1.read(0..4096, None));
    let sim_cb = sim.clone();
    let (_state, waker) = TestWaker::with_callback(move || {
        sim_cb.reboot_host();
        sim_cb.fail_next_log_append(io::ErrorKind::Other);
    });
    assert!(
        fut1.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let boot = sim.boot_id();
    assert!(sim.step());
    assert_ne!(boot, sim.boot_id());

    let fresh = build();
    sim.set_manual_stepping(false);
    let fresh_file = fresh.open("p0", Some("v1".into()), BLOCK);
    pollster::block_on(fresh_file.read(0..4096, None)).unwrap();
    assert!(
        pollster::block_on(fresh.shutdown()).is_err(),
        "fresh writer must observe the post-reboot injected log fault"
    );
}

#[test]
fn multi_device_asymmetric_headroom_isolates_drives_and_recovers_when_freed() {
    const KEEP_FREE: u64 = (64 << 20) + 2 * BLOCK;

    let sim = Simulation::manual(4040);
    sim.set_prefix_device("drive0/*", 0);
    sim.set_prefix_device("drive1/*", 1);

    // Both drives start with room above KEEP_FREE: drive 0 has room for its owner page + 1 block,
    // while drive 1 has 512 MiB free.
    let drive0_initial = KEEP_FREE + BLOCK + PAGE_SIZE as u64;
    let drive1_initial = 512 * BLOCK;
    sim.set_device_free_space(0, Some(drive0_initial));
    sim.set_device_free_space(1, Some(drive1_initial));

    let exec = LocalExecutor::new(sim.clone());
    let entries: Vec<(String, Option<String>, Bytes)> = (0..4u64)
        .map(|i| {
            (
                format!("stripe-{i}"),
                Some("v1".into()),
                PatternBuilder::bytes(10 + i as u8, BLOCK as usize),
            )
        })
        .collect();
    let store = ReferenceStore::new(entries.clone());

    let cache = RemoteCache::builder(store.clone())
        .with_memory_capacity(2 * BLOCK)
        .with_disk_file("drive0/cache.dat", 4 * BLOCK)
        .with_disk_file("drive1/cache.dat", 4 * BLOCK)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

    assert_eq!(sim.file_device("drive0/cache.dat").unwrap(), 0);
    assert_eq!(sim.file_device("drive1/cache.dat").unwrap(), 1);

    // Owner header page (4 KiB) was written independently to each drive.
    assert_eq!(
        sim.device_free_space(0),
        Some(drive0_initial - PAGE_SIZE as u64)
    );
    assert_eq!(
        sim.device_free_space(1),
        Some(drive1_initial - PAGE_SIZE as u64)
    );

    // First two blocks stripe across drive 0 (chunk 0) and drive 1 (chunk 1).
    for (name, _, expected) in &entries[0..2] {
        let f = cache.open(name.as_str(), Some("v1".into()), BLOCK);
        let got = exec.drive(f.read(0..BLOCK, None)).unwrap();
        assert_eq!(&got, expected);
        sim.run_until_idle();
    }
    assert_eq!(sim.io_stats().chunk_writes(), 2);
    assert_eq!(sim.device_free_space(0), Some(KEEP_FREE));
    assert_eq!(
        sim.device_free_space(1),
        Some(drive1_initial - PAGE_SIZE as u64 - BLOCK)
    );

    // Drop drive 0 strictly below 66 MiB (`KEEP_FREE - 4 KiB`) while drive 1 still has > 500 MiB.
    // `DriveHeadroom` must gate disk writes across the striped tier without underflowing drive 0,
    // while reads still serve exact bytes cleanly!
    sim.set_device_free_space(0, Some(KEEP_FREE - PAGE_SIZE as u64));
    let writes_before_low = sim.io_stats().chunk_writes();
    let drive1_before_low = sim.device_free_space(1);
    {
        let (name, _, expected) = &entries[2];
        let f = cache.open(name.as_str(), Some("v1".into()), BLOCK);
        let got = exec.drive(f.read(0..BLOCK, None)).unwrap();
        assert_eq!(&got, expected);
        sim.run_until_idle();
    }
    assert_eq!(
        sim.io_stats().chunk_writes(),
        writes_before_low,
        "asymmetric low headroom on drive 0 must gate striped disk writes"
    );
    assert_eq!(
        sim.device_free_space(0),
        Some(KEEP_FREE - PAGE_SIZE as u64),
        "drive 0 reserve must not be consumed while below KEEP_FREE"
    );
    assert_eq!(sim.device_free_space(1), drive1_before_low);

    // Drop BOTH drives below 66 MiB: reads continue succeeding from remote without stalling.
    sim.set_device_free_space(1, Some(KEEP_FREE - PAGE_SIZE as u64));
    {
        let (name, _, expected) = &entries[3];
        let f = cache.open(name.as_str(), Some("v1".into()), BLOCK);
        let got = exec.drive(f.read(0..BLOCK, None)).unwrap();
        assert_eq!(&got, expected);
        sim.run_until_idle();
    }
    assert_eq!(sim.io_stats().chunk_writes(), writes_before_low);

    // Restore headroom on both drives and verify disk admission resumes cleanly.
    sim.set_device_free_space(0, Some(KEEP_FREE + 8 * BLOCK));
    sim.set_device_free_space(1, Some(KEEP_FREE + 8 * BLOCK));
    {
        let (name, _, expected) = &entries[3];
        let f = cache.open(name.as_str(), Some("v1".into()), BLOCK);
        let got = exec.drive(f.read(0..BLOCK, None)).unwrap();
        assert_eq!(&got, expected);
        sim.run_until_idle();
    }
    assert!(
        sim.io_stats().chunk_writes() > writes_before_low,
        "disk writes must resume once both drives regain headroom"
    );
    exec.drive(cache.shutdown()).unwrap();
}

#[test]
fn positive_short_chunk_writes_resume_tail_pages_and_write_zero_recovers() {
    for order in [IoCompletionOrder::Fifo, IoCompletionOrder::Lifo] {
        let sim = Simulation::manual(5150);
        sim.set_completion_order(order);
        let exec = LocalExecutor::new(sim.clone());

        let data_ok = PatternBuilder::bytes(45, BLOCK as usize);
        let data_zero = PatternBuilder::bytes(46, BLOCK as usize);
        let store = ReferenceStore::new([
            ("short-ok".into(), Some("v1".into()), data_ok.clone()),
            ("short-zero".into(), Some("v1".into()), data_zero.clone()),
        ]);

        let cache = RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("short_write.cache", 4 * BLOCK)
            .with_log_file("short_write.log")
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap();

        // 1. Chain two positive partial writes (4 KiB, then 64 KiB) before the final 956 KiB tail.
        sim.short_write_next_chunk(PAGE_SIZE);
        sim.short_write_next_chunk(16 * PAGE_SIZE);
        let f_ok = cache.open("short-ok", Some("v1".into()), BLOCK);
        assert_eq!(exec.drive(f_ok.read(0..BLOCK, None)).unwrap(), data_ok);
        sim.run_until_idle();
        assert_eq!(
            sim.io_stats().chunk_writes(),
            3,
            "1 MiB write split across 4 KiB + 64 KiB + 956 KiB must execute 3 write SQEs"
        );
        assert_eq!(sim.io_stats().bytes_written(), BLOCK);

        // 2. Inject `short_write_next_chunk(0)` (`WriteZero`) on a second object: disk landing fails
        // cleanly without corrupting the cache or the already-persisted `short-ok` block!
        sim.short_write_next_chunk(0);
        let f_zero = cache.open("short-zero", Some("v1".into()), BLOCK);
        assert_eq!(exec.drive(f_zero.read(0..BLOCK, None)).unwrap(), data_zero);
        sim.run_until_idle();

        // Reading `short-ok` must hit simulated disk with 0 extra remote GETs and return all 1 MiB intact.
        let gets_before = store.gets();
        let reads_before = sim.io_stats().chunk_reads();
        assert_eq!(exec.drive(f_ok.read(0..BLOCK, None)).unwrap(), data_ok);
        assert_eq!(
            store.gets(),
            gets_before,
            "resumed short-written chunk must serve from disk without remote refetch"
        );
        assert_eq!(sim.io_stats().chunk_reads(), reads_before + 1);

        exec.drive(cache.shutdown()).unwrap();
    }
}

#[test]
fn bounded_paths_online_compaction_crash_and_warm_recovery() {
    const OBJECTS: usize = 36;
    const MAX_LOG_BYTES: u64 = 1024;

    let sim = Simulation::manual(6060);
    let exec = LocalExecutor::new(sim.clone());
    let entries: Vec<(String, Option<String>, Bytes)> = (0..OBJECTS)
        .map(|i| {
            (
                format!("bounded/part-{i:03}-padding-for-compaction-dst.parquet"),
                Some("v1".into()),
                PatternBuilder::bytes(150 + i as u8, BLOCK as usize),
            )
        })
        .collect();
    let store = ReferenceStore::new(entries.clone());

    let build = || {
        RemoteCache::builder(store.clone())
            .with_memory_capacity(BLOCK)
            .with_disk_file("bounded_compact.cache", 4 * BLOCK)
            .with_log_file("bounded_compact.log")
            .with_max_log_bytes(MAX_LOG_BYTES)
            .with_max_tracked_paths(3)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
            .with_simulation(&sim)
            .build()
            .unwrap()
    };

    let cache = build();
    let mut prev_log_size = sim.file_size("bounded_compact.log").unwrap();
    let mut max_log_size = prev_log_size;
    let mut compactions = 0usize;

    for (name, _, expected) in &entries {
        let f = cache.open(name.as_str(), Some("v1".into()), BLOCK);
        let got = exec.drive(f.read(0..BLOCK, None)).unwrap();
        assert_eq!(&got, expected);
        sim.run_until_idle();

        let log_size = sim.file_size("bounded_compact.log").unwrap();
        if log_size < prev_log_size {
            compactions += 1;
        }
        max_log_size = max_log_size.max(log_size);
        prev_log_size = log_size;
    }

    assert!(
        compactions >= 2,
        "expected online compactions during bounded-path churn, saw {compactions}"
    );
    assert!(
        max_log_size <= MAX_LOG_BYTES + 2048,
        "compacted log size {max_log_size} exceeded expected bound"
    );

    // Abrupt process crash without shutdown(), followed by warm reopen in the same boot.
    sim.crash_process();
    drop(cache);

    let reopened = build();
    let gets_before = store.gets();
    // `entries[OBJECTS - 1]` crashed before its `LogEntry::Add` flushed; the three preceding disk
    // blocks (`OBJECTS - 4..OBJECTS - 1`) were flushed and retained under `max_tracked_paths = 3`,
    // so reading them first must hit warm disk with 0 remote GETs.
    let mut warm_hits = 0usize;
    for (name, _, expected) in &entries[OBJECTS - 4..OBJECTS - 1] {
        let before = store.gets();
        let f = reopened.open(name.as_str(), Some("v1".into()), BLOCK);
        let got = exec.drive(f.read(0..BLOCK, None)).unwrap();
        assert_eq!(&got, expected);
        if store.gets() == before {
            warm_hits += 1;
        }
    }
    assert_eq!(
        warm_hits,
        3,
        "expected 3 warm disk hits after compaction + crash, saw {warm_hits} (extra GETs={})",
        store.gets() - gets_before
    );
    let (last_name, _, last_expected) = &entries[OBJECTS - 1];
    let f_last = reopened.open(last_name.as_str(), Some("v1".into()), BLOCK);
    assert_eq!(
        exec.drive(f_last.read(0..BLOCK, None)).unwrap(),
        *last_expected
    );
    exec.drive(reopened.shutdown()).unwrap();
}

#[derive(Debug, Default, PartialEq, Eq)]
struct TinyClockDstSummary {
    completed_reads: usize,
    degraded_ram_hits: usize,
    cancellations: usize,
    compactions: usize,
    warm_restarts: usize,
    crash_restarts: usize,
    remote_gets: usize,
    chunk_reads: u64,
    chunk_writes: u64,
}

struct TinyClockDstWorkload {
    seed: u64,
}

impl TinyClockDstWorkload {
    const KEEP_FREE: u64 = (64 << 20) + 2 * BLOCK;
    const SIZES: [u64; 4] = [0, 4097, BLOCK + 137, 2 * BLOCK + 4095];
    const PATH_COUNT: usize = 7;
    const VERSIONS: [Option<&'static str>; 3] = [Some("v1"), Some("v2"), None];

    fn new(seed: u64) -> Self {
        Self { seed }
    }

    fn next_u64(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn object_size(path_idx: usize) -> u64 {
        // Ensure index 0 is 0-byte and the remaining 6 paths cover 4097, BLOCK + 137, 2 * BLOCK + 4095.
        if path_idx == 0 {
            0
        } else {
            Self::SIZES[1 + (path_idx - 1) % 3]
        }
    }

    fn path_name(path_idx: usize) -> String {
        format!("clock-dst/part-{path_idx:03}-unaligned-default-clock-compaction.parquet")
    }

    fn spill_path(index: u8) -> String {
        format!("clock-dst/spill-{index:02}-padding-for-online-compaction.parquet")
    }

    fn build_entries() -> Vec<(String, Option<String>, Bytes)> {
        let mut entries = Vec::new();
        for path_idx in 0..Self::PATH_COUNT {
            let size = Self::object_size(path_idx) as usize;
            let path = Self::path_name(path_idx);
            for (ver_idx, version) in Self::VERSIONS.into_iter().enumerate() {
                let tag = (31 + path_idx * 7 + ver_idx * 53) as u8;
                entries.push((
                    path.clone(),
                    version.map(str::to_owned),
                    PatternBuilder::bytes(tag, size),
                ));
            }
            // Distinct paths fill RAM even when each overwrite frees the old version.
            if path_idx == 1 {
                for extra_v in 3..=39u8 {
                    entries.push((
                        Self::spill_path(extra_v),
                        Some(format!("v{extra_v}")),
                        PatternBuilder::bytes(100 + extra_v, size),
                    ));
                }
            }
        }
        entries
    }

    fn pick_range(rng: &mut u64, size: u64) -> Range<u64> {
        debug_assert!(size > 0);
        let r = Self::next_u64(rng);
        let mode = r % 5;
        match mode {
            // Whole object (unaligned tail included).
            0 => 0..size,
            // Cross-block or cross-page unaligned slice.
            1 if size > BLOCK => {
                let start = (BLOCK - 513).min(size - 1);
                let end = (BLOCK + 4111).min(size + 128);
                start..end
            }
            // Tail slice probing exact unaligned EOF and clamped over-read.
            2 => {
                let len = 1 + (r >> 8) % 8192;
                let start = size.saturating_sub(len.min(size));
                start..(size + ((r >> 24) % 64))
            }
            // Small read near page edge.
            3 => {
                let start = ((r >> 8) % size).min(size - 1);
                let len = 1 + ((r >> 20) % (2 * PAGE_SIZE as u64));
                start..(start + len)
            }
            // Arbitrary valid span.
            _ => {
                let a = (r >> 8) % size;
                let b = (Self::next_u64(rng) % size).max(a) + 1;
                a..b
            }
        }
    }

    #[cfg(feature = "__fuzz")]
    fn assert_cache_at_rest(cache: &RemoteCache) {
        cache
            .check_at_rest()
            .unwrap_or_else(|err| panic!("ClockPolicy DST check_at_rest failed: {err}"));
    }

    #[cfg(not(feature = "__fuzz"))]
    fn assert_cache_at_rest(_cache: &RemoteCache) {}

    fn apply_headroom_phase(sim: &Simulation, phase: u64) -> bool {
        let high = Some(Self::KEEP_FREE + 32 * BLOCK);
        let low = Some(Self::KEEP_FREE - PAGE_SIZE as u64);
        match phase % 4 {
            0 => {
                sim.set_device_free_space(0, high);
                sim.set_device_free_space(1, high);
                false
            }
            1 => {
                sim.set_device_free_space(0, low);
                sim.set_device_free_space(1, high);
                true
            }
            2 => {
                sim.set_device_free_space(0, high);
                sim.set_device_free_space(1, low);
                true
            }
            _ => {
                sim.set_device_free_space(0, low);
                sim.set_device_free_space(1, low);
                true
            }
        }
    }

    fn run(&self, entries: &[(String, Option<String>, Bytes)]) -> TinyClockDstSummary {
        const STEP_COUNT: usize = 64;

        let mut rng = self.seed ^ 0xA5A5_5A5A_F0F0_0F0F;
        let sim = Simulation::manual(self.seed);
        sim.set_completion_order(IoCompletionOrder::SeededRandom);
        sim.set_prefix_device("drive0/*", 0);
        sim.set_prefix_device("drive1/*", 1);
        let mut degraded = Self::apply_headroom_phase(&sim, 0);

        let mut store = ReferenceStore::new(entries.iter().cloned());
        Arc::get_mut(&mut store).unwrap().yield_on_get = true;
        let build = || {
            // Intentionally uses production-default `ClockPolicy` (no `.with_placement_policy`).
            RemoteCache::builder(store.clone())
                .with_memory_capacity(2 * BLOCK)
                .with_disk_file("drive0/a.cache", 2 * BLOCK)
                .with_disk_file("drive1/b.cache", 2 * BLOCK)
                .with_log_file("drive0/t4.log")
                .with_max_log_bytes(2048)
                .with_max_tracked_paths(4)
                .with_simulation(&sim)
                .build()
                .unwrap()
        };

        let exec = LocalExecutor::new(sim.clone());
        let mut cache = build();
        assert_eq!(sim.file_device("drive0/a.cache").unwrap(), 0);
        assert_eq!(sim.file_device("drive1/b.cache").unwrap(), 1);

        let mut active_ver = [0usize; Self::PATH_COUNT];
        // Path 6 exercises immutable `None` version alongside versioned `"v1"`/`"v2"` paths.
        active_ver[Self::PATH_COUNT - 1] = 2;

        let mut prev_log_size = sim.file_size("drive0/t4.log").unwrap_or(0);
        let mut summary = TinyClockDstSummary::default();

        for step in 0..STEP_COUNT {
            let op = Self::next_u64(&mut rng) % 20;
            match op {
                // Single read across 0-byte and unaligned multi-block objects.
                0..=6 => {
                    let path_idx = (Self::next_u64(&mut rng) as usize) % Self::PATH_COUNT;
                    let size = Self::object_size(path_idx);
                    let path = Self::path_name(path_idx);
                    let version = Self::VERSIONS[active_ver[path_idx]];
                    let file = cache.open(path.as_str(), version.map(str::to_owned), size);
                    if size == 0 {
                        assert!(file.try_read_memory(0..1).is_none());
                        let err = exec.drive(file.read(0..1, None)).unwrap_err();
                        assert!(matches!(
                            err.downcast_ref::<Error>(),
                            Some(Error::RangeOutOfBounds)
                        ));
                    } else {
                        let range = Self::pick_range(&mut rng, size);
                        let clamped = range.start..range.end.min(size);
                        let expected = store.expected(&path, version, clamped.clone());
                        let got = exec.drive(file.read(range, None)).unwrap();
                        assert_eq!(got, expected, "seed={} step={step}", self.seed);
                        assert_eq!(
                            got.as_ptr() as usize % PAGE_SIZE,
                            (clamped.start as usize) % PAGE_SIZE
                        );
                        summary.completed_reads += 1;

                        // While degraded (< 66 MiB free on a drive), verify RAM stays unfrozen and
                        // serves immediate follow-up memory hits (`A1`).
                        if degraded && clamped.end - clamped.start <= BLOCK {
                            let gets_before = store.gets();
                            let warm = exec.drive(file.read(clamped.clone(), None)).unwrap();
                            assert_eq!(warm, expected);
                            if store.gets() == gets_before {
                                summary.degraded_ram_hits += 1;
                            }
                        }
                    }
                }
                // Concurrent reads + pinned RAM + degraded headroom -> `Landing::Passing`.
                7 | 8 => {
                    // Hold zero-copy pins on up to 2 resident single-block reads while degraded,
                    // then coalesce two concurrent readers on another unaligned object.
                    let mut pins = Vec::new();
                    for pin_idx in [1usize, 2] {
                        let p = Self::path_name(pin_idx);
                        let v = Self::VERSIONS[active_ver[pin_idx]];
                        let sz = Self::object_size(pin_idx);
                        let f = cache.open(p.as_str(), v.map(str::to_owned), sz);
                        if let Some(mem) = f.try_read_memory(0..sz.min(4096)) {
                            pins.push((mem, store.expected(&p, v, 0..sz.min(4096))));
                        }
                    }
                    let target_idx =
                        1 + ((Self::next_u64(&mut rng) as usize) % (Self::PATH_COUNT - 1));
                    let path = Self::path_name(target_idx);
                    let version = Self::VERSIONS[active_ver[target_idx]];
                    let size = Self::object_size(target_idx);
                    let r1 = Self::pick_range(&mut rng, size);
                    let r2 = Self::pick_range(&mut rng, size);
                    let c1 = r1.start..r1.end.min(size);
                    let c2 = r2.start..r2.end.min(size);
                    let f1 = cache.open(path.as_str(), version.map(str::to_owned), size);
                    let f2 = f1.clone();
                    let outs = exec.drive_all(vec![
                        Box::pin(async move { f1.read(r1, None).await.unwrap() }),
                        Box::pin(async move { f2.read(r2, None).await.unwrap() }),
                    ]);
                    assert_eq!(outs[0], store.expected(&path, version, c1));
                    assert_eq!(outs[1], store.expected(&path, version, c2));
                    for (pinned, expected) in pins {
                        assert_eq!(pinned, expected);
                    }
                    summary.completed_reads += 2;
                }
                // Oscillate device 0 / device 1 free space above and below 66 MiB (`KEEP_FREE`).
                9 | 10 => {
                    let phase = Self::next_u64(&mut rng);
                    degraded = Self::apply_headroom_phase(&sim, phase);
                }
                // Version rotation on a versioned path (`"v1"` <-> `"v2"`), keeping immutable intact.
                11 => {
                    let path_idx = (Self::next_u64(&mut rng) as usize) % (Self::PATH_COUNT - 1);
                    active_ver[path_idx] ^= 1;
                }
                // Mid-poll `CancelAfterPolls(1..=3)` read drop.
                12..=14 => {
                    let path_idx =
                        1 + ((Self::next_u64(&mut rng) as usize) % (Self::PATH_COUNT - 1));
                    let size = Self::object_size(path_idx);
                    let path = Self::path_name(path_idx);
                    let version = Self::VERSIONS[active_ver[path_idx]];
                    let range = Self::pick_range(&mut rng, size);
                    let clamped = range.start..range.end.min(size);
                    let polls = 1 + (Self::next_u64(&mut rng) % 3) as usize;
                    {
                        let file = cache.open(path.as_str(), version.map(str::to_owned), size);
                        let mut fut = std::pin::pin!(file.read(range, None));
                        let (_flag, waker) = TestWaker::flag();
                        let mut cx = Context::from_waker(&waker);
                        for poll_idx in 0..polls {
                            if let Poll::Ready(result) = fut.as_mut().poll(&mut cx) {
                                let bytes = result.unwrap();
                                assert_eq!(bytes, store.expected(&path, version, clamped.clone()));
                                break;
                            }
                            if poll_idx + 1 < polls {
                                let _ = sim.step();
                            } else {
                                summary.cancellations += 1;
                            }
                        }
                    }
                }
                // Fault injection: chunk read/write EIO & positive short reads/writes.
                15 | 16 => match Self::next_u64(&mut rng) % 4 {
                    0 => sim.fail_next_chunk_read(io::ErrorKind::Other),
                    1 => sim.fail_next_chunk_write(io::ErrorKind::Other),
                    2 => sim.short_write_next_chunk(PAGE_SIZE),
                    _ => sim.short_read_next_chunk(PAGE_SIZE),
                },
                // `admit_committed` with unaligned multi-piece streaming (including 0-byte).
                17 => {
                    let path_idx = (Self::next_u64(&mut rng) as usize) % Self::PATH_COUNT;
                    let size = Self::object_size(path_idx);
                    let path = Self::path_name(path_idx);
                    let version = Self::VERSIONS[active_ver[path_idx]];
                    let full = store.expected(&path, version, 0..size);
                    let cut = (size as usize) / 2;
                    let pieces = [full.slice(..cut), Bytes::new(), full.slice(cut..)];
                    let admitted =
                        exec.drive(cache.admit_committed(path, version.map(str::to_owned), pieces));
                    assert_eq!(admitted.size(), size);
                }
                // Graceful `shutdown().await` warm restart.
                18 => {
                    sim.run_until_idle();
                    Self::assert_cache_at_rest(&cache);
                    exec.drive(cache.shutdown()).unwrap();
                    drop(cache);
                    cache = build();
                    prev_log_size = sim.file_size("drive0/t4.log").unwrap_or(0);
                    summary.warm_restarts += 1;
                }
                // Abrupt `sim.crash_process()` restart.
                _ => {
                    // Force a spill from the two RAM slots before the kill.
                    degraded = Self::apply_headroom_phase(&sim, 0);
                    for n in 3..=18 {
                        let path = Self::spill_path(n);
                        let version = format!("v{n}");
                        let file = cache.open(&path, Some(version.clone()), Self::object_size(1));
                        let bytes = exec.drive(file.read(0..4097, None)).unwrap();
                        assert_eq!(bytes, store.expected(&path, Some(&version), 0..4097));
                        if sim.pending_io_count() > 0 || (sim.step() && sim.pending_io_count() > 0)
                        {
                            break;
                        }
                    }
                    assert!(sim.pending_io_count() > 0);
                    sim.crash_process();
                    let next = build();
                    drop(cache);
                    cache = next;
                    prev_log_size = sim.file_size("drive0/t4.log").unwrap_or(0);
                    for (idx, &active) in active_ver.iter().enumerate().skip(1) {
                        let path = Self::path_name(idx);
                        let version = Self::VERSIONS[active];
                        let size = Self::object_size(idx);
                        let file = cache.open(&path, version.map(str::to_owned), size);
                        assert_eq!(
                            exec.drive(file.read(0..size, None)).unwrap(),
                            store.expected(&path, version, 0..size)
                        );
                    }
                    summary.crash_restarts += 1;
                }
            }

            sim.run_until_idle();
            Self::assert_cache_at_rest(&cache);
            if let Ok(log_size) = sim.file_size("drive0/t4.log") {
                if log_size < prev_log_size {
                    summary.compactions += 1;
                }
                prev_log_size = log_size;
            }
        }

        // Deterministic degraded-pinned `Landing::Passing` probe + post-restore compaction sweep
        // so every seed exercises both `A1` and `A4` even under sparse random draws.
        // Start with both RAM slots free, independent of the last random operation.
        exec.drive(cache.shutdown()).unwrap();
        drop(cache);
        cache = build();
        prev_log_size = sim.file_size("drive0/t4.log").unwrap();
        degraded = Self::apply_headroom_phase(&sim, 3);
        assert!(degraded);
        {
            // Reserve three one-block versions for this probe so all three reads miss.
            let p3 = Self::spill_path(39);
            let sz3 = Self::object_size(1);
            let pin = |index| {
                let file = cache.open(Self::spill_path(index), Some(format!("v{index}")), sz3);
                drop(exec.drive(file.read(0..sz3, None)).unwrap());
                file.try_read_memory(0..sz3).expect("resident probe block")
            };
            let pin1 = pin(37);
            let pin2 = pin(38);
            let f3a = cache.open(&p3, Some("v39".into()), sz3);
            let f3b = f3a.clone();
            let before = store.gets();
            let outs = exec.drive_all(vec![
                Box::pin(async move { f3a.read(0..sz3, None).await.unwrap() }),
                Box::pin(async move { f3b.read(137..sz3, None).await.unwrap() }),
            ]);
            assert_eq!(outs[0], store.expected(&p3, Some("v39"), 0..sz3));
            assert_eq!(outs[1], store.expected(&p3, Some("v39"), 137..sz3));
            assert_eq!(store.gets() - before, 1);
            drop((pin1, pin2));
        }

        // Restore both devices and keep one hot RAM block across disk compaction.
        let _ = Self::apply_headroom_phase(&sim, 0);
        let hot_path = Self::path_name(2);
        let hot_size = Self::object_size(2);
        let hot_file = cache.open(hot_path.as_str(), Some("v1".into()), hot_size);
        let _ = exec.drive(hot_file.read(0..4097, None)).unwrap();
        let churn_size = Self::object_size(1);
        for extra_v in 3..=36u8 {
            let churn_path = Self::spill_path(extra_v);
            // Touch hot RAM block before every 1-block cold miss so Clock keeps it in RAM.
            let hot_bytes = exec.drive(hot_file.read(0..4097, None)).unwrap();
            assert_eq!(hot_bytes, store.expected(&hot_path, Some("v1"), 0..4097));
            drop(hot_bytes);

            let ver = format!("v{extra_v}");
            let f = cache.open(churn_path.as_str(), Some(ver.clone()), churn_size);
            let got = exec.drive(f.read(0..churn_size, None)).unwrap();
            assert_eq!(got, store.expected(&churn_path, Some(&ver), 0..churn_size));
            drop(got);
            sim.run_until_idle();
            Self::assert_cache_at_rest(&cache);
            if let Ok(log_size) = sim.file_size("drive0/t4.log") {
                if log_size < prev_log_size {
                    summary.compactions += 1;
                }
                prev_log_size = log_size;
            }
        }
        let post_compact = exec.drive(hot_file.read(0..4097, None)).unwrap();
        assert_eq!(post_compact, store.expected(&hot_path, Some("v1"), 0..4097));
        drop(post_compact);
        assert!(hot_file.try_read_memory(0..4097).is_some());

        sim.run_until_idle();
        Self::assert_cache_at_rest(&cache);
        exec.drive(cache.shutdown()).unwrap();
        drop(cache);
        sim.run_until_idle();

        let stats = sim.io_stats();
        summary.remote_gets = store.gets();
        summary.chunk_reads = stats.chunk_reads();
        summary.chunk_writes = stats.chunk_writes();
        summary
    }
}

#[test]
fn tiny_capacity_clock_policy_multi_device_headroom_compaction_and_cancellations() {
    const SEEDS: [u64; 6] = [1, 19, 73, 404, 2026, 0x0400_c10c];

    let entries = TinyClockDstWorkload::build_entries();
    let mut total_compactions = 0usize;
    let mut total_degraded_ram_hits = 0usize;
    let mut total_cancellations = 0usize;
    let mut total_warm_restarts = 0usize;
    let mut total_crash_restarts = 0usize;

    let seeds = DstSeedRange::resolve(&SEEDS);
    for (idx, &seed) in seeds.iter().enumerate() {
        DstSeedRange::announce(seed);
        let workload = TinyClockDstWorkload::new(seed);
        let first = workload.run(&entries);
        if idx == 0 {
            let replay = workload.run(&entries);
            assert_eq!(first, replay, "seed {seed} must replay deterministically");
        }
        total_compactions += first.compactions;
        total_degraded_ram_hits += first.degraded_ram_hits;
        total_cancellations += first.cancellations;
        total_warm_restarts += first.warm_restarts;
        total_crash_restarts += first.crash_restarts;
    }

    if seeds.len() >= SEEDS.len() {
        assert!(
            total_compactions > 0,
            "expected online log compactions under max_log_bytes=2048 and max_tracked_paths=4"
        );
        assert!(
            total_degraded_ram_hits > 0,
            "expected degraded low-headroom RAM admissions/hits without freezing RAM"
        );
        assert!(
            total_cancellations > 0,
            "expected mid-poll read cancellations"
        );
        assert!(
            total_warm_restarts > 0 && total_crash_restarts > 0,
            "expected both graceful warm restarts and abrupt crash restarts"
        );
    }
}
