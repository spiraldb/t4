#![cfg(test)]
#![cfg(all(feature = "simulation", feature = "__verify"))]
#![expect(
    clippy::cast_possible_truncation,
    reason = "The simulation uses bounded ranges and low bytes for data patterns."
)]

use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream;
use t4::__internal::CacheVerifier;
use t4::__internal::PAGE_SIZE;
use t4::__internal::policy;
use t4::__internal::policy::Admit;
use t4::__internal::policy::FixedPlacementPolicy;
use t4::__internal::policy::RaceStragglers;
use t4::Error;
use t4::ReadIntent;
use t4::RemoteByteStream;
use t4::RemoteCache;
use t4::RemoteResult;
use t4::RemoteStorage;
use t4::sim::IoCompletionOrder;
use t4::sim::SimRng;
use t4::sim::Simulation;

#[path = "simulation_dst/crash_recovery.rs"]
mod crash_recovery;
#[path = "simulation_dst/disk_faults.rs"]
mod disk_faults;
#[path = "simulation_dst/disk_only_invalidation.rs"]
mod disk_only_invalidation;
#[path = "simulation_dst/executor.rs"]
mod executor;
#[path = "simulation_dst/headroom.rs"]
mod headroom;
#[cfg(feature = "object-store")]
#[path = "simulation_dst/object_store_dst.rs"]
mod object_store_dst;
#[path = "simulation_dst/panic_recovery.rs"]
mod panic_recovery;
#[path = "simulation_dst/seeded_replay.rs"]
mod seeded_replay;
#[path = "simulation_dst/tiny_clock.rs"]
mod tiny_clock;
#[path = "simulation_dst/wake_order.rs"]
mod wake_order;

use executor::LocalExecutor;
use executor::TestWaker;

const BLOCK: u64 = 1 << 20;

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
            return Err(io::Error::new(io::ErrorKind::NotFound, "missing object").into());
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
            .map(|seed| (seed, Self::order(&mut SimRng::new(seed))))
            .collect()
    }

    fn order(rng: &mut SimRng) -> IoCompletionOrder {
        [
            IoCompletionOrder::Fifo,
            IoCompletionOrder::Lifo,
            IoCompletionOrder::SeededRandom,
        ][rng.next_usize(3)]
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
    fn ops(seed: u64, count: usize) -> Vec<u8> {
        let mut rng = SimRng::new(seed ^ 0x9e37_79b9_7f4a_7c15);
        (0..count).map(|_| rng.next_u64() as u8).collect()
    }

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
            !matches!(
                name,
                "t4-io-worker"
                    | "t4-disk-writer"
                    | "t4-disk-waker"
                    | "t4-io-waker"
                    | "t4-get-waker"
            ),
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
        let kr = unsafe { task_threads(mach_task_self(), &raw mut list, &raw mut count) };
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
                count as usize * size_of::<u32>(),
            );
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    fn assert_no_t4_background_threads() {}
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

/// Passthrough [`policy::PlacementPolicy`] wrapper running a custom hook before `on_admit`.
struct OnAdmitHookPolicy<F> {
    inner: FixedPlacementPolicy,
    on_admit_hook: F,
}

impl<F> policy::PlacementPolicy for OnAdmitHookPolicy<F>
where
    F: Fn(policy::Tier, policy::ChunkId, policy::BlockKey) + Send + Sync + 'static,
{
    fn on_memory_hit(&self, chunk: policy::ChunkId, read: &policy::BlockRead<'_>) {
        self.inner.on_memory_hit(chunk, read);
    }
    fn on_disk_hit(&self, chunk: policy::ChunkId, read: &policy::BlockRead<'_>) -> policy::DiskHit {
        self.inner.on_disk_hit(chunk, read)
    }
    fn on_remote_read(&self, read: &policy::BlockRead<'_>) -> Admit {
        self.inner.on_remote_read(read)
    }
    fn on_admit(&self, tier: policy::Tier, chunk: policy::ChunkId, block: policy::BlockKey) {
        (self.on_admit_hook)(tier, chunk, block);
        self.inner.on_admit(tier, chunk, block);
    }
    fn pick_memory_victims(&self, count: usize) -> Vec<policy::MemoryVictim> {
        self.inner.pick_memory_victims(count)
    }
    fn pick_disk_victims(&self, count: usize) -> Vec<policy::ChunkId> {
        self.inner.pick_disk_victims(count)
    }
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

    let cache = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
        .with_memory_capacity(BLOCK)
        .with_disk_file("nvme0.cache", 4 * BLOCK)
        .with_log_file("t4.log")
        .with_simulation(&sim)
        .build()
        .unwrap();

    ThreadInspector::assert_no_t4_background_threads();

    pollster::block_on(async {
        let file = cache.open("alpha", "v1", data.len() as u64);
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

        let cache = RemoteCache::builder(Arc::<ReferenceStore>::clone(&store))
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
                let f = cache.open(path, "v1", bytes.len() as u64);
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
                let f = cache.open(path, "v1", bytes.len() as u64);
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
    let mut sorted = random_a;
    sorted.sort_unstable();
    assert_eq!(sorted, vec![0, 1, 2, 3, 4, 5, 6, 7]);
}

#[test]
fn virtual_clock_drives_race_stragglers_late_racer_without_wall_clock_wait() {
    let sim = Simulation::new(7);
    let data = PatternBuilder::bytes(3, BLOCK as usize);
    let source = StragglerSource::new(sim.clone(), data.clone(), "slow_object");

    // Note: `.with_sleep(...)` is intentionally NOT called; `.with_simulation(&sim)` wires it.
    let cache = RemoteCache::builder(Arc::<StragglerSource>::clone(&source))
        .with_memory_capacity(4 * BLOCK)
        .with_straggler_quantile(Some(0.9))
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
        .with_simulation(&sim)
        .build()
        .unwrap();

    // Warm up 64 GETs of 10ms virtual duration each so RaceStragglers learns trigger == 10ms.
    for i in 0..RaceStragglers::HEARD {
        let file = cache.open(format!("warm_{i}"), "v1", data.len() as u64);
        let got = pollster::block_on(file.read(0..4096, Some(ReadIntent::Latency))).unwrap();
        assert_eq!(got, data.slice(0..4096));
    }
    assert_eq!(
        sim.now(),
        Duration::from_millis(10 * RaceStragglers::HEARD as u64)
    );
    source.gets_started.store(0, Ordering::Release);

    // Issue read on stalled_path: primary GET stalls, late racer must trigger ONLY at +10ms.
    let slow_file = cache.open("slow_object", "v1", data.len() as u64);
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
