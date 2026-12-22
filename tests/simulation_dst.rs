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
        let key = (path.to_owned(), version.map(str::to_owned));
        let Some(data) = self.files.get(&key) else {
            return Err("missing object".into());
        };
        let slice = data.slice(range.start as usize..range.end as usize);
        Ok(Box::pin(stream::iter([Ok(slice)])))
    }
}

struct PatternBuilder;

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
fn fault_injection_log_append_eio_and_torn_tail_replay_valid_prefix() {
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
            let size_before_fault = sim.file_size("t4.log").unwrap();

            // Inject log append fault for the next flush (when `f2` flushes `f1`'s pending Add).
            if tear_mode {
                sim.tear_next_log_append(9);
            } else {
                sim.fail_next_log_append(io::ErrorKind::Other);
            }

            let f2 = cache.open("f2", Some("v1".into()), BLOCK);
            assert_eq!(f2.read(0..4096, None).await.unwrap(), data2.slice(0..4096));

            if tear_mode {
                assert_eq!(
                    sim.file_size("t4.log").unwrap(),
                    size_before_fault + 9,
                    "torn append must leave exactly 9 trailing bytes on simulated disk"
                );
            } else {
                assert_eq!(sim.file_size("t4.log").unwrap(), size_before_fault);
            }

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

        // Same-boot restart must replay the valid prefix (`f0` is guaranteed committed) and
        // serve exact bytes for every file without corruption.
        store.reset_gets();
        let reopened = build();
        pollster::block_on(async {
            let f0 = reopened.open("f0", Some("v1".into()), BLOCK);
            assert_eq!(f0.read(0..4096, None).await.unwrap(), data0.slice(0..4096));
            assert_eq!(
                store.gets(),
                0,
                "f0 committed before fault must replay warm from disk"
            );

            // f1 and f2 are still served accurately (from remote if not committed).
            let f1 = reopened.open("f1", Some("v1".into()), BLOCK);
            assert_eq!(f1.read(0..4096, None).await.unwrap(), data1.slice(0..4096));
            let f2 = reopened.open("f2", Some("v1".into()), BLOCK);
            assert_eq!(f2.read(0..4096, None).await.unwrap(), data2.slice(0..4096));
            reopened.shutdown().await.unwrap();
        });
    }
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

    for seed in SEEDS {
        let ops = ReplayTranscript::ops(seed, OPS_PER_SEED);
        let first = ReplayTranscript::run(seed, &ops, &entries);
        let second = ReplayTranscript::run(seed, &ops, &entries);
        assert_eq!(first, second, "seed {seed} produced divergent replay");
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

#[test]
fn truncate_file_and_read_file_inspect_simulated_disk() {
    let sim = Simulation::new(55);
    let data = PatternBuilder::bytes(55, BLOCK as usize);
    let store = ReferenceStore::new([("k".into(), Some("v1".into()), data.clone())]);

    let cache = RemoteCache::builder(store)
        .with_memory_capacity(BLOCK)
        .with_disk_file("disk.cache", 2 * BLOCK)
        .with_log_file("t4.log")
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
        .with_simulation(&sim)
        .build()
        .unwrap();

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

#[test]
fn manual_simulation_writer_panic_recovers_slot_wakes_waiters_and_fails_shutdown() {
    struct PanickingSimPolicy {
        inner: FixedPlacementPolicy,
        panic_on_disk: AtomicBool,
    }

    impl t4::policy::PlacementPolicy for PanickingSimPolicy {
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
            if tier == t4::policy::Tier::Disk && self.panic_on_disk.load(Ordering::Acquire) {
                panic!("simulated disk writer on_admit panic");
            }
            self.inner.on_admit(tier, chunk, block);
        }
        fn pick_memory_victims(&self, count: usize) -> Vec<t4::policy::MemoryVictim> {
            self.inner.pick_memory_victims(count)
        }
        fn pick_disk_victims(&self, count: usize) -> Vec<t4::policy::ChunkId> {
            self.inner.pick_disk_victims(count)
        }
    }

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
        .with_placement_policy(|sizes| PanickingSimPolicy {
            inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
            panic_on_disk: AtomicBool::new(true),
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
    struct ReplayPanicPolicy {
        inner: FixedPlacementPolicy,
    }

    impl t4::policy::PlacementPolicy for ReplayPanicPolicy {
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
            _tier: t4::policy::Tier,
            _chunk: t4::policy::ChunkId,
            _block: t4::policy::BlockKey,
        ) {
            panic!("injected policy panic during startup persistence replay");
        }
        fn pick_memory_victims(&self, count: usize) -> Vec<t4::policy::MemoryVictim> {
            self.inner.pick_memory_victims(count)
        }
        fn pick_disk_victims(&self, count: usize) -> Vec<t4::policy::ChunkId> {
            self.inner.pick_disk_victims(count)
        }
    }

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
            .with_placement_policy(|sizes| ReplayPanicPolicy {
                inner: FixedPlacementPolicy::new(sizes, Admit::Disk),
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
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use t4::T4Caching;

    use super::*;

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
