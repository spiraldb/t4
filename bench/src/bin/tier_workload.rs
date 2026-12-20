//! Self-contained tiered workload benchmarks and structural guardrails over `SyntheticObjects`:
//!
//! - `spillover-scan`: scans larger than RAM with default `ClockPolicy`, verifying 0 refetches on
//!   pass 2 (issue #79) while exercising real multi-drive NVMe `io_uring` + `O_DIRECT`.
//! - `cold-bypass`: sparse 4 KiB cold point reads with `ClockPolicy::with_bypass_below` vs default
//!   1 MiB widening, verifying exact byte transfer and zero cache pollution (issue #78).
//! - `cold-tail`: cold footer reads on `.parquet` and `.vortex` files with default `FetchRuns`,
//!   verifying strictly 1 GET per file (issue #83).
//! - `warm-ram`: synchronous `FileHandle::try_read_memory` and async `FileHandle::read` hot RAM
//!   hits, verifying 0 source GETs and 4 KiB offset alignment (issues #78, #80).
//! - `warm-contended`: multi-worker contended RAM reads with a skewed hot block (50% block 0,
//!   50% striped), stressing `ChunkTable::pin`/`unpin`, `Clock::mark_referenced`, and `CallerPins`.
//! - `simulated-network`: `SimulatedStore` with 64 KiB piece streaming exercising `InFlight`
//!   coalescing + `GetQueue` merging (`net_coalesce_and_merge`) and deterministic straggler
//!   racing with `RaceStragglers` + `with_sleep` (`net_straggler_raced`).
//!
//! ```text
//! cargo run --release -p t4-bench --bin tier_workload -- \
//!     --dir /mnt/t4/0 --dir /mnt/t4/1 --out-json workload.json
//! ```

use std::fs::File;
use std::io::{BufWriter, ErrorKind, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Range;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::{Parser, ValueEnum};
use futures_util::FutureExt;
use futures_util::future::try_join_all;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use t4::policy::{Admit, ClockPolicy, FetchRuns, FixedPlacementPolicy, RaceStragglers, ReadIntent};
use t4::{FileHandle, PAGE_SIZE_U64, T4Caching};
use t4_bench::Error;
use t4_bench::host_counters::{HostCounters, HostProbe};
use t4_bench::request_cost::{CountedStore, RequestCounter, RequestCounts};
use t4_bench::simulated_store::{NetworkModel, SimulatedStore};
use t4_bench::synthetic_objects::SyntheticObjects;
use tokio::sync::Barrier;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const BLOCK_BYTES: u64 = 1 << 20;
const POINT_BYTES: u64 = 4 << 10;
const UNALIGNED_OFFSET: u64 = 137;
const STREAM_PIECE_BYTES: usize = 64 << 10;
const MERGE_CAP_BYTES: u64 = 4 << 20;
const BYPASS_POOLED_FIXTURES: usize = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum ScenarioFilter {
    All,
    SpilloverScan,
    ColdBypass,
    ColdTail,
    WarmRam,
    WarmContended,
    SimulatedNetwork,
}

impl ScenarioFilter {
    fn includes(self, scenario: Self) -> bool {
        self == Self::All || self == scenario
    }
}

#[derive(Parser)]
struct Args {
    /// Directory for cache files (repeatable; one cache file per directory for multi-drive NVMe).
    #[arg(long, required = true)]
    dir: Vec<PathBuf>,
    /// Which scenario(s) to run.
    #[arg(long, value_enum, default_value_t = ScenarioFilter::All)]
    scenario: ScenarioFilter,
    /// Small fast sizes for pre-merge CI smoke and invariant verification.
    #[arg(long)]
    smoke: bool,
    /// Do not drop the OS page cache before cold NVMe passes (no root required).
    #[arg(long)]
    keep_page_cache: bool,
    /// Retain benchmark cache files after each scenario (used by paired CI runs to prevent LBA reuse).
    #[arg(long)]
    keep_files: bool,
    /// Disable `O_DIRECT` on cache files (default: direct I/O enabled).
    #[arg(long)]
    no_direct_io: bool,
    /// Optional CSV output path (one row per measured case).
    #[arg(long)]
    out_csv: Option<PathBuf>,
    /// Optional JSON output path (structured summary for CI comparison).
    #[arg(long)]
    out_json: Option<PathBuf>,
}

struct WorkloadConfig {
    dirs: Vec<PathBuf>,
    smoke: bool,
    direct_io: bool,
    keep_page_cache: bool,
    keep_files: bool,
    spillover_ram_mib: u64,
    spillover_blocks: u64,
    spillover_file_blocks: u64,
    spillover_in_flight: usize,
    bypass_warmup_reads: u64,
    bypass_reads: u64,
    bypass_workers: usize,
    widen_warmup_reads: u64,
    widen_reads: u64,
    widen_in_flight: usize,
    helper_memory_mib: u64,
    helper_disk_mib: u64,
    tail_warmup_files: u64,
    tail_files: u64,
    tail_in_flight: usize,
    warm_blocks: u64,
    warm_4k_iters: u64,
    warm_1m_iters: u64,
    contended_fixtures: usize,
    contended_workers: usize,
    contended_warmup_iters_per_worker: u64,
    contended_4k_iters_per_worker: u64,
    contended_1m_iters_per_worker: u64,
    net_coalesce_readers: usize,
    net_coalesce_blocks: u64,
    net_coalesce_reads_per_reader: usize,
    net_coalesce_first_byte: Duration,
    net_straggler_measured_reads: u64,
    net_straggler_in_flight: usize,
    net_straggler_first_byte: Duration,
    net_straggler_extra_delay: Duration,
    net_straggler_every: NonZeroU64,
}

impl WorkloadConfig {
    fn from_args(args: &Args) -> Self {
        let straggler_every = NonZeroU64::new(16).expect("non-zero straggler cadence");
        if args.smoke {
            Self {
                dirs: args.dir.clone(),
                smoke: true,
                direct_io: !args.no_direct_io,
                keep_page_cache: args.keep_page_cache,
                keep_files: args.keep_files,
                spillover_ram_mib: 8,
                spillover_blocks: 16,
                spillover_file_blocks: 4,
                spillover_in_flight: 8,
                bypass_warmup_reads: 8,
                bypass_reads: 32,
                bypass_workers: 4,
                widen_warmup_reads: 8,
                widen_reads: 32,
                widen_in_flight: 8,
                helper_memory_mib: 8,
                helper_disk_mib: 16,
                tail_warmup_files: 4,
                tail_files: 8,
                tail_in_flight: 4,
                warm_blocks: 4,
                warm_4k_iters: 1_000,
                warm_1m_iters: 128,
                contended_fixtures: 1,
                contended_workers: 4,
                contended_warmup_iters_per_worker: 16,
                contended_4k_iters_per_worker: 500,
                contended_1m_iters_per_worker: 128,
                net_coalesce_readers: 8,
                net_coalesce_blocks: 16,
                net_coalesce_reads_per_reader: 4,
                net_coalesce_first_byte: Duration::from_millis(4),
                net_straggler_measured_reads: 48,
                net_straggler_in_flight: 4,
                net_straggler_first_byte: Duration::from_millis(1),
                net_straggler_extra_delay: Duration::from_millis(15),
                net_straggler_every: straggler_every,
            }
        } else {
            Self {
                dirs: args.dir.clone(),
                smoke: false,
                direct_io: !args.no_direct_io,
                keep_page_cache: args.keep_page_cache,
                keep_files: args.keep_files,
                spillover_ram_mib: 256,
                spillover_blocks: 4_096,
                spillover_file_blocks: 64,
                spillover_in_flight: 64,
                bypass_warmup_reads: 1_024,
                bypass_reads: 65_536,
                bypass_workers: 16,
                widen_warmup_reads: 256,
                widen_reads: 4_096,
                widen_in_flight: 64,
                helper_memory_mib: 64,
                helper_disk_mib: 128,
                tail_warmup_files: 256,
                tail_files: 4_096,
                tail_in_flight: 32,
                warm_blocks: 32,
                warm_4k_iters: 100_000,
                warm_1m_iters: 16_384,
                contended_fixtures: 5,
                contended_workers: 16,
                contended_warmup_iters_per_worker: 256,
                contended_4k_iters_per_worker: 8_192,
                contended_1m_iters_per_worker: 4_096,
                net_coalesce_readers: 64,
                net_coalesce_blocks: 64,
                net_coalesce_reads_per_reader: 4,
                net_coalesce_first_byte: Duration::from_millis(4),
                net_straggler_measured_reads: 128,
                net_straggler_in_flight: 8,
                net_straggler_first_byte: Duration::from_millis(2),
                net_straggler_extra_delay: Duration::from_millis(40),
                net_straggler_every: straggler_every,
            }
        }
    }

    fn cache_files(&self, name: &str) -> Vec<PathBuf> {
        self.dirs.iter().map(|dir| dir.join(name)).collect()
    }

    fn remove_files(files: &[PathBuf]) -> Result<(), Error> {
        for path in files {
            match std::fs::remove_file(path) {
                Err(error) if error.kind() != ErrorKind::NotFound => return Err(error.into()),
                _ => {}
            }
        }
        Ok(())
    }

    fn finish_files(&self, files: &[PathBuf]) -> Result<(), Error> {
        if self.keep_files {
            return Ok(());
        }
        Self::remove_files(files)
    }
}

struct PageCache;

impl PageCache {
    fn drop_all() -> Result<(), Error> {
        std::process::Command::new("sync").status()?;
        std::fs::write("/proc/sys/vm/drop_caches", "3")
            .map_err(|error| format!("dropping the page cache (run as root): {error}"))?;
        Ok(())
    }
}

/// Captures the process's allowed CPUs so contended worker threads can pin deterministically
/// instead of drifting across arbitrary cores on high-core-count bare-metal hosts.
struct CpuAffinity {
    #[cfg(target_os = "linux")]
    cpus: Vec<usize>,
}

impl CpuAffinity {
    #[cfg(target_os = "linux")]
    fn from_process() -> Result<Self, Error> {
        // SAFETY: `cpu_set_t` is an opaque bitset zero-initialized by `CPU_ZERO`, and
        // `sched_getaffinity(0, ...)` writes at most `size_of::<libc::cpu_set_t>()` bytes.
        unsafe {
            let mut set = std::mem::MaybeUninit::<libc::cpu_set_t>::zeroed().assume_init();
            libc::CPU_ZERO(&mut set);
            if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
                return Err(format!(
                    "sched_getaffinity failed: {}",
                    std::io::Error::last_os_error()
                )
                .into());
            }
            let max_cpus = usize::try_from(libc::CPU_SETSIZE).unwrap_or(1024);
            let cpus: Vec<usize> = (0..max_cpus)
                .filter(|&cpu| libc::CPU_ISSET(cpu, &set))
                .collect();
            if cpus.is_empty() {
                return Err("sched_getaffinity returned an empty CPU set".into());
            }
            Ok(Self { cpus })
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn from_process() -> Result<Self, Error> {
        Ok(Self {})
    }

    #[cfg(target_os = "linux")]
    fn pin_current_thread(&self, worker_id: usize) -> Result<(), Error> {
        let cpu = self.cpus[worker_id % self.cpus.len()];
        // SAFETY: `cpu` came from `CPU_ISSET` in `0..CPU_SETSIZE`, so `CPU_SET` is in bounds
        // and `sched_setaffinity(0, ...)` updates only the calling thread's mask.
        unsafe {
            let mut set = std::mem::MaybeUninit::<libc::cpu_set_t>::zeroed().assume_init();
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(cpu, &mut set);
            if libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) != 0 {
                return Err(format!(
                    "sched_setaffinity(cpu={cpu}) failed: {}",
                    std::io::Error::last_os_error()
                )
                .into());
            }
        }
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    fn pin_current_thread(&self, _worker_id: usize) -> Result<(), Error> {
        Ok(())
    }
}

struct LatencySamples {
    sorted_ns: Vec<u64>,
}

impl LatencySamples {
    fn from_unsorted(mut ns: Vec<u64>) -> Self {
        ns.sort_unstable();
        Self { sorted_ns: ns }
    }

    fn percentile(&self, fraction: f64) -> u64 {
        let last = self.sorted_ns.len().saturating_sub(1);
        self.sorted_ns
            .get((last as f64 * fraction).round() as usize)
            .copied()
            .unwrap_or(0)
    }
}

struct CaseResult {
    name: &'static str,
    ops: u64,
    asked_bytes: u64,
    fetched_bytes: u64,
    source_gets: u64,
    elapsed: Duration,
    p50_ns: u64,
    p99_ns: u64,
    max_ns: u64,
    cpu_seconds: Option<f64>,
}

impl CaseResult {
    const CSV_HEADER: &str = "case,ops,asked_bytes,fetched_bytes,source_gets,elapsed_ms,gb_per_s,ops_per_s,p50_ns,p99_ns,max_ns,cpu_seconds";

    fn gb_per_s(&self) -> f64 {
        self.asked_bytes as f64 / 1e9 / self.elapsed.as_secs_f64().max(f64::MIN_POSITIVE)
    }

    fn ops_per_s(&self) -> f64 {
        self.ops as f64 / self.elapsed.as_secs_f64().max(f64::MIN_POSITIVE)
    }

    fn elapsed_ms(&self) -> f64 {
        self.elapsed.as_secs_f64() * 1e3
    }

    fn csv_row(&self) -> String {
        let cpu = self
            .cpu_seconds
            .map_or(String::new(), |seconds| format!("{seconds:.3}"));
        format!(
            "{},{},{},{},{},{:.3},{:.3},{:.1},{},{},{},{cpu}",
            self.name,
            self.ops,
            self.asked_bytes,
            self.fetched_bytes,
            self.source_gets,
            self.elapsed_ms(),
            self.gb_per_s(),
            self.ops_per_s(),
            self.p50_ns,
            self.p99_ns,
            self.max_ns,
        )
    }

    fn json_object(&self) -> String {
        let cpu = self
            .cpu_seconds
            .map_or_else(|| "null".to_owned(), |seconds| format!("{seconds:.6}"));
        format!(
            "  {{\"case\":\"{}\",\"ops\":{},\"asked_bytes\":{},\"fetched_bytes\":{},\"source_gets\":{},\"elapsed_ms\":{:.3},\"gb_per_s\":{:.4},\"ops_per_s\":{:.2},\"p50_ns\":{},\"p99_ns\":{},\"max_ns\":{},\"cpu_seconds\":{cpu}}}",
            self.name,
            self.ops,
            self.asked_bytes,
            self.fetched_bytes,
            self.source_gets,
            self.elapsed_ms(),
            self.gb_per_s(),
            self.ops_per_s(),
            self.p50_ns,
            self.p99_ns,
            self.max_ns,
        )
    }

    fn summary_line(&self) -> String {
        format!(
            "{:<34} {:>7.2} GB/s ({:>9.0} ops/s) in {:>7.1} ms | p50 {:>8} ns, p99 {:>8} ns | GETs {:>5}, fetched {:.2} MiB / asked {:.2} MiB",
            self.name,
            self.gb_per_s(),
            self.ops_per_s(),
            self.elapsed_ms(),
            self.p50_ns,
            self.p99_ns,
            self.source_gets,
            self.fetched_bytes as f64 / (1 << 20) as f64,
            self.asked_bytes as f64 / (1 << 20) as f64,
        )
    }
}

struct WorkerGateState {
    ready: usize,
    done: usize,
    go: bool,
    shutdown: bool,
}

/// Coordinates pinned worker threads across setup/warmup (`ready`), simultaneous measurement start
/// (`go`), pre-shutdown measurement completion (`done`), and post-sampling teardown (`shutdown`)
/// without deadlocking if any worker fails to spawn, returns an error, or panics.
struct WorkerGate {
    expected: usize,
    aborted: AtomicBool,
    state: Mutex<WorkerGateState>,
    changed: Condvar,
}

impl WorkerGate {
    fn new(expected: usize) -> Self {
        Self {
            expected,
            aborted: AtomicBool::new(false),
            state: Mutex::new(WorkerGateState {
                ready: 0,
                done: 0,
                go: false,
                shutdown: false,
            }),
            changed: Condvar::new(),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, WorkerGateState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn ready_guard(&self) -> ReadyGuard<'_> {
        ReadyGuard {
            gate: self,
            signaled: false,
        }
    }

    fn done_guard(&self) -> DoneGuard<'_> {
        DoneGuard {
            gate: self,
            signaled: false,
        }
    }

    fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    fn mark_aborted(&self) {
        self.aborted.store(true, Ordering::Release);
    }

    fn mark_ready(&self) {
        let mut state = self.lock_state();
        state.ready += 1;
        self.changed.notify_all();
    }

    fn mark_done(&self) {
        let mut state = self.lock_state();
        state.done += 1;
        self.changed.notify_all();
    }

    fn wait_all_ready(&self) {
        let mut state = self.lock_state();
        while state.ready < self.expected {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn release_go(&self) {
        let mut state = self.lock_state();
        state.go = true;
        self.changed.notify_all();
    }

    fn abort_and_release(&self) {
        self.mark_aborted();
        let mut state = self.lock_state();
        state.go = true;
        state.shutdown = true;
        self.changed.notify_all();
    }

    fn wait_for_go(&self) {
        let mut state = self.lock_state();
        while !state.go {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn wait_all_done(&self) {
        let mut state = self.lock_state();
        while state.done < self.expected {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn release_shutdown(&self) {
        let mut state = self.lock_state();
        state.shutdown = true;
        self.changed.notify_all();
    }

    fn wait_for_shutdown(&self) {
        let mut state = self.lock_state();
        while !state.shutdown {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

struct ReadyGuard<'a> {
    gate: &'a WorkerGate,
    signaled: bool,
}

impl ReadyGuard<'_> {
    fn signal(mut self) {
        self.signaled = true;
        self.gate.mark_ready();
    }
}

impl Drop for ReadyGuard<'_> {
    fn drop(&mut self) {
        if !self.signaled {
            self.gate.mark_aborted();
            self.gate.mark_ready();
        }
    }
}

struct DoneGuard<'a> {
    gate: &'a WorkerGate,
    signaled: bool,
}

impl DoneGuard<'_> {
    fn signal(mut self) {
        self.signaled = true;
        self.gate.mark_done();
    }
}

impl Drop for DoneGuard<'_> {
    fn drop(&mut self) {
        if !self.signaled {
            self.gate.mark_aborted();
            self.gate.mark_done();
        }
    }
}

struct ColdPointFixture {
    cache_files: Vec<PathBuf>,
    counter: Arc<RequestCounter>,
    handle: Arc<FileHandle>,
    cache: T4Caching,
}

impl ColdPointFixture {
    async fn open(
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        cache_name: &str,
        bypass_below: Option<u64>,
    ) -> Result<Self, Error> {
        let cache_files = config.cache_files(cache_name);
        WorkloadConfig::remove_files(&cache_files)?;

        let path = Path::from("vectors/embeddings.vortex");
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));

        let mut builder = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(config.helper_memory_mib << 20)
            .with_disk_file(&cache_files[0], config.helper_disk_mib << 20)
            .with_direct_io(config.direct_io);
        if let Some(threshold) = bypass_below {
            builder = builder.with_placement_policy(move |sizes| {
                ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks())
                    .with_bypass_below(threshold)
            });
        }
        let cache = match builder.build() {
            Ok(cache) => cache,
            Err(error) => {
                let _ = config.finish_files(&cache_files);
                return Err(error.into());
            }
        };
        let meta = match objects.head(&path).await {
            Ok(meta) => meta,
            Err(error) => {
                drop(cache);
                let _ = config.finish_files(&cache_files);
                return Err(error.into());
            }
        };
        let handle = Arc::new(cache.open_listed(meta));

        Ok(Self {
            cache_files,
            counter,
            handle,
            cache,
        })
    }

    fn close(self, config: &WorkloadConfig) -> Result<(), Error> {
        drop(self.handle);
        drop(self.cache);
        config.finish_files(&self.cache_files)
    }

    fn finish<T>(self, config: &WorkloadConfig, result: Result<T, Error>) -> Result<T, Error> {
        let close_result = self.close(config);
        match (result, close_result) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    fn finish_all<T>(
        fixtures: Vec<Self>,
        config: &WorkloadConfig,
        result: Result<T, Error>,
    ) -> Result<T, Error> {
        let mut close_error = None;
        for fixture in fixtures {
            if let Err(error) = fixture.close(config)
                && close_error.is_none()
            {
                close_error = Some(error);
            }
        }
        match (result, close_error) {
            (Ok(value), None) => Ok(value),
            (Err(error), _) => Err(error),
            (Ok(_), Some(error)) => Err(error),
        }
    }

    fn total_counts(fixtures: &[Self]) -> RequestCounts {
        fixtures
            .iter()
            .map(|fixture| fixture.counter.counts())
            .sum()
    }

    fn build_result(
        name: &'static str,
        ops: u64,
        counts: RequestCounts,
        elapsed: Duration,
        latencies: Vec<u64>,
        moved: Option<HostCounters>,
    ) -> CaseResult {
        let samples = LatencySamples::from_unsorted(latencies);
        CaseResult {
            name,
            ops,
            asked_bytes: ops * POINT_BYTES,
            fetched_bytes: counts.get_bytes(),
            source_gets: counts.gets(),
            elapsed,
            p50_ns: samples.percentile(0.50),
            p99_ns: samples.percentile(0.99),
            max_ns: samples.percentile(1.00),
            cpu_seconds: WorkloadRunner::cpu_seconds(moved.as_ref()),
        }
    }
}

struct WarmRamFixture {
    cache_files: Vec<PathBuf>,
    counter: Arc<RequestCounter>,
    handle: Arc<FileHandle>,
    cache: T4Caching,
}

impl WarmRamFixture {
    async fn open(
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        cache_name: &str,
    ) -> Result<Self, Error> {
        let cache_files = config.cache_files(cache_name);
        WorkloadConfig::remove_files(&cache_files)?;

        let path = Path::from("warm/hot.vortex");
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let memory_bytes = (config.warm_blocks + 4).max(8) * BLOCK_BYTES;
        let cache = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(memory_bytes)
            .with_disk_file(&cache_files[0], memory_bytes)
            .with_direct_io(config.direct_io)
            .build()?;
        let meta = objects.head(&path).await?;
        let handle = Arc::new(cache.open_listed(meta));

        for block in 0..config.warm_blocks {
            let start = block * BLOCK_BYTES;
            let bytes = handle.read(start..start + BLOCK_BYTES, None).await?;
            WorkloadRunner::assert_aligned(&bytes, start, BLOCK_BYTES)?;
        }

        Ok(Self {
            cache_files,
            counter,
            handle,
            cache,
        })
    }

    fn close(self, config: &WorkloadConfig) -> Result<(), Error> {
        drop(self.handle);
        drop(self.cache);
        config.finish_files(&self.cache_files)
    }
}

struct WorkloadRunner<'a> {
    config: &'a WorkloadConfig,
    objects: Arc<SyntheticObjects>,
}

impl<'a> WorkloadRunner<'a> {
    const TAIL_FILE_SIZE: u64 = 4 * BLOCK_BYTES;

    fn new(config: &'a WorkloadConfig, scenario: ScenarioFilter) -> Self {
        let objects = Arc::new(Self::build_objects(config, scenario));
        Self { config, objects }
    }

    fn spillover_paths(config: &WorkloadConfig) -> Vec<(Path, u64)> {
        let file_count = config
            .spillover_blocks
            .div_ceil(config.spillover_file_blocks);
        (0..file_count)
            .map(|index| {
                let blocks = config
                    .spillover_file_blocks
                    .min(config.spillover_blocks - index * config.spillover_file_blocks);
                (
                    Path::from(format!("spillover/part-{index:04}.vortex")),
                    blocks * BLOCK_BYTES,
                )
            })
            .collect()
    }

    fn tail_paths(config: &WorkloadConfig) -> Vec<Path> {
        let total_files = config.tail_warmup_files + config.tail_files;
        (0..total_files)
            .map(|index| {
                let ext = if index % 2 == 0 { "parquet" } else { "vortex" };
                Path::from(format!("tables/part-{index:04}.{ext}"))
            })
            .collect()
    }

    fn build_objects(config: &WorkloadConfig, scenario: ScenarioFilter) -> SyntheticObjects {
        let mut entries = Vec::new();
        if scenario.includes(ScenarioFilter::SpilloverScan) {
            entries.extend(Self::spillover_paths(config));
        }
        if scenario.includes(ScenarioFilter::ColdBypass) {
            let max_blocks = (config.bypass_warmup_reads + config.bypass_reads)
                .max(config.widen_warmup_reads + config.widen_reads);
            entries.push((
                Path::from("vectors/embeddings.vortex"),
                max_blocks * BLOCK_BYTES,
            ));
        }
        if scenario.includes(ScenarioFilter::ColdTail) {
            entries.extend(
                Self::tail_paths(config)
                    .into_iter()
                    .map(|path| (path, Self::TAIL_FILE_SIZE)),
            );
        }
        if scenario.includes(ScenarioFilter::WarmRam)
            || scenario.includes(ScenarioFilter::WarmContended)
        {
            entries.push((
                Path::from("warm/hot.vortex"),
                config.warm_blocks * BLOCK_BYTES,
            ));
        }
        if scenario.includes(ScenarioFilter::SimulatedNetwork) {
            let straggler_total_blocks =
                RaceStragglers::HEARD as u64 + config.net_straggler_measured_reads;
            entries.push((
                Path::from("network/coalesce.vortex"),
                config.net_coalesce_blocks * BLOCK_BYTES,
            ));
            entries.push((
                Path::from("network/straggler.vortex"),
                straggler_total_blocks * BLOCK_BYTES,
            ));
        }
        SyntheticObjects::new(entries)
    }

    fn assert_aligned(bytes: &Bytes, offset: u64, expected_len: u64) -> Result<(), Error> {
        if bytes.len() as u64 != expected_len {
            return Err(format!("expected {expected_len} bytes, got {}", bytes.len()).into());
        }
        let actual_mod = bytes.as_ptr() as u64 % PAGE_SIZE_U64;
        let expected_mod = offset % PAGE_SIZE_U64;
        if actual_mod != expected_mod {
            return Err(format!(
                "alignment mismatch at offset {offset}: {actual_mod} != {expected_mod}"
            )
            .into());
        }
        Ok(())
    }

    fn cpu_seconds(moved: Option<&HostCounters>) -> Option<f64> {
        moved.map(|counters| (counters.user_cpu_ms() + counters.system_cpu_ms()) as f64 / 1e3)
    }

    fn verify_block(
        objects: &SyntheticObjects,
        path: &Path,
        range: Range<u64>,
        bytes: &Bytes,
    ) -> Result<(), Error> {
        let len = range.end - range.start;
        Self::assert_aligned(bytes, range.start, len)?;
        let expected = objects.bytes(path, range);
        if bytes.len() <= 8192 {
            if bytes != &expected {
                return Err(format!("{path}: byte content mismatch").into());
            }
            return Ok(());
        }
        let check = bytes.len();
        for at in [0, check / 2, check - 64] {
            if bytes[at..at + 64] != expected[at..at + 64] {
                return Err(format!("{path}: byte mismatch at offset {at}").into());
            }
        }
        Ok(())
    }

    async fn run_spillover_scan(&self) -> Result<Vec<CaseResult>, Error> {
        let cache_files = self.config.cache_files("t4-spillover.cache");
        WorkloadConfig::remove_files(&cache_files)?;

        let paths: Vec<Path> = Self::spillover_paths(self.config)
            .into_iter()
            .map(|(path, _)| path)
            .collect();
        let objects = Arc::clone(&self.objects);
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(&objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));

        let tier_blocks = self.config.spillover_blocks + self.config.spillover_blocks / 4 + 64;
        let per_drive_bytes = tier_blocks.div_ceil(cache_files.len() as u64).max(16) * BLOCK_BYTES;
        let mut builder = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(self.config.spillover_ram_mib << 20)
            .with_direct_io(self.config.direct_io);
        for file in &cache_files {
            builder = builder.with_disk_file(file, per_drive_bytes);
        }
        let cache = builder.build()?;

        let mut handles = Vec::with_capacity(paths.len());
        for path in &paths {
            let meta = objects.head(path).await?;
            handles.push(cache.open_listed(meta));
        }
        let handles = Arc::new(handles);
        let probe = HostProbe::new(&self.config.dirs)?;
        let mut results = Vec::with_capacity(2);

        for (pass_index, name) in [
            (0usize, "spillover_scan_pass1_cold"),
            (1, "spillover_scan_pass2_warm"),
        ] {
            if pass_index == 1 && !self.config.keep_page_cache {
                PageCache::drop_all()?;
            }
            let counts_before = counter.counts();
            let counters_before = probe.sample();
            let started = Instant::now();
            let next = Arc::new(AtomicUsize::new(0));
            let total = usize::try_from(self.config.spillover_blocks)?;
            let file_blocks = usize::try_from(self.config.spillover_file_blocks)?;
            let workers: Vec<_> = (0..self.config.spillover_in_flight)
                .map(|_| {
                    let (handles, objects, next) = (
                        Arc::clone(&handles),
                        Arc::clone(&objects),
                        Arc::clone(&next),
                    );
                    tokio::spawn(async move {
                        let mut latencies = Vec::new();
                        loop {
                            let block = next.fetch_add(1, Ordering::Relaxed);
                            if block >= total {
                                return Ok::<_, Error>(latencies);
                            }
                            let handle = &handles[block / file_blocks];
                            let start = (block % file_blocks) as u64 * BLOCK_BYTES;
                            let range = start..start + BLOCK_BYTES;
                            let op_start = Instant::now();
                            let bytes = handle.read(range.clone(), None).await?;
                            latencies.push(
                                u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX),
                            );
                            Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                        }
                    })
                })
                .collect();
            let mut latencies = Vec::with_capacity(total);
            for worker in workers {
                latencies.extend(worker.await??);
            }
            let elapsed = started.elapsed();
            let counts = counter.counts().since(&counts_before);
            let moved = probe
                .sample()
                .zip(counters_before)
                .map(|(after, before)| after.since(&before));

            if pass_index == 1 && counts.gets() != 0 {
                return Err(format!(
                    "spillover_scan pass 2 issued {} unexpected source GETs (blocks were dropped)",
                    counts.gets()
                )
                .into());
            }

            let samples = LatencySamples::from_unsorted(latencies);
            results.push(CaseResult {
                name,
                ops: self.config.spillover_blocks,
                asked_bytes: self.config.spillover_blocks * BLOCK_BYTES,
                fetched_bytes: counts.get_bytes(),
                source_gets: counts.gets(),
                elapsed,
                p50_ns: samples.percentile(0.50),
                p99_ns: samples.percentile(0.99),
                max_ns: samples.percentile(1.00),
                cpu_seconds: Self::cpu_seconds(moved.as_ref()),
            });
        }

        drop(handles);
        drop(cache);
        self.config.finish_files(&cache_files)?;
        Ok(results)
    }

    async fn run_point_batch(
        handle: &Arc<FileHandle>,
        objects: &Arc<SyntheticObjects>,
        block_indices: Range<usize>,
        in_flight: usize,
    ) -> Result<Vec<u64>, Error> {
        let next = Arc::new(AtomicUsize::new(block_indices.start));
        let end = block_indices.end;
        let workers: Vec<_> = (0..in_flight)
            .map(|_| {
                let (handle, objects, next) =
                    (Arc::clone(handle), Arc::clone(objects), Arc::clone(&next));
                tokio::spawn(async move {
                    let mut latencies = Vec::new();
                    loop {
                        let block = next.fetch_add(1, Ordering::Relaxed);
                        if block >= end {
                            return Ok::<_, Error>(latencies);
                        }
                        let start = block as u64 * BLOCK_BYTES + UNALIGNED_OFFSET;
                        let range = start..start + POINT_BYTES;
                        let op_start = Instant::now();
                        let bytes = handle.read(range.clone(), None).await?;
                        latencies
                            .push(u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX));
                        Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                    }
                })
            })
            .collect();
        let mut latencies = Vec::with_capacity(end - block_indices.start);
        for worker in workers {
            latencies.extend(worker.await??);
        }
        Ok(latencies)
    }

    async fn run_cold_bypass(&self) -> Result<Vec<CaseResult>, Error> {
        Ok(vec![
            self.run_cold_point_bypass().await?,
            self.run_cold_point_widen().await?,
        ])
    }

    async fn run_cold_point_bypass(&self) -> Result<CaseResult, Error> {
        // Keep multiple ColdPointFixture instances live simultaneously so 16 pinned worker
        // threads spread RequestCounter atomic cache lines and T4Caching/FileHandle metadata
        // across distinct allocations/HN-F home-node slices instead of hammering one cache line.
        let fixture_count = if self.config.smoke {
            1
        } else {
            BYPASS_POOLED_FIXTURES
        };
        let mut fixtures = Vec::with_capacity(fixture_count);
        for slot in 0..fixture_count {
            match ColdPointFixture::open(
                self.config,
                &self.objects,
                &format!("t4-bypass-{slot}.cache"),
                Some(64 << 10),
            )
            .await
            {
                Ok(fixture) => fixtures.push(fixture),
                Err(error) => {
                    return ColdPointFixture::finish_all(fixtures, self.config, Err(error));
                }
            }
        }
        let measured = self.measure_cold_point_bypass(&fixtures).await;
        ColdPointFixture::finish_all(fixtures, self.config, measured)
    }

    async fn measure_cold_point_bypass(
        &self,
        fixtures: &[ColdPointFixture],
    ) -> Result<CaseResult, Error> {
        if fixtures.is_empty() {
            return Err("cold_point_4k_bypass requires at least one fixture".into());
        }
        let probe = HostProbe::new(&[])?;
        let (latencies, elapsed, moved, counts) = self.run_pinned_point_bypass(fixtures, &probe)?;

        let warmup_reads = self.config.bypass_warmup_reads;
        let measured_reads = self.config.bypass_reads;
        let asked_bytes = measured_reads * POINT_BYTES;
        if counts.gets() != measured_reads {
            return Err(format!(
                "cold_bypass expected {measured_reads} GETs, got {}",
                counts.gets()
            )
            .into());
        }
        if counts.get_bytes() != asked_bytes {
            return Err(format!(
                "cold_bypass expected exact {asked_bytes} fetched bytes, got {}",
                counts.get_bytes()
            )
            .into());
        }
        // Verify zero RAM pollution across every bypassed block (warmup + measured).
        let total_bypassed = warmup_reads + measured_reads;
        for block in 0..total_bypassed {
            let fixture = &fixtures[usize::try_from(block)? % fixtures.len()];
            let start = block * BLOCK_BYTES + UNALIGNED_OFFSET;
            if fixture
                .handle
                .try_read_memory(start..start + POINT_BYTES)
                .is_some()
            {
                return Err(
                    format!("cold_bypass unexpectedly cached block {block} in memory").into(),
                );
            }
        }
        // Re-read first, middle, and last bypassed blocks to verify neither RAM nor disk
        // admitted them (each re-read must issue a fresh exact-range source GET).
        let probe_blocks = [0, warmup_reads + measured_reads / 2, total_bypassed - 1];
        let probe_before = ColdPointFixture::total_counts(fixtures);
        for block in probe_blocks {
            let fixture = &fixtures[usize::try_from(block)? % fixtures.len()];
            let start = block * BLOCK_BYTES + UNALIGNED_OFFSET;
            let range = start..start + POINT_BYTES;
            let bytes = fixture.handle.read(range.clone(), None).await?;
            Self::verify_block(
                &self.objects,
                &fixture.handle.meta().location,
                range,
                &bytes,
            )?;
        }
        let probe_counts = ColdPointFixture::total_counts(fixtures).since(&probe_before);
        if probe_counts.gets() != probe_blocks.len() as u64
            || probe_counts.get_bytes() != probe_blocks.len() as u64 * POINT_BYTES
        {
            return Err(format!(
                "cold_bypass re-read probe expected {} exact GETs, got {} GETs ({} bytes)",
                probe_blocks.len(),
                probe_counts.gets(),
                probe_counts.get_bytes()
            )
            .into());
        }

        Ok(ColdPointFixture::build_result(
            "cold_point_4k_bypass",
            measured_reads,
            counts,
            elapsed,
            latencies,
            moved,
        ))
    }

    fn run_pinned_point_bypass(
        &self,
        fixtures: &[ColdPointFixture],
        probe: &HostProbe,
    ) -> Result<(Vec<u64>, Duration, Option<HostCounters>, RequestCounts), Error> {
        if fixtures.is_empty() {
            return Err("cold_point_4k_bypass requires at least one fixture".into());
        }
        let worker_count = self.config.bypass_workers;
        let warmup_reads = self.config.bypass_warmup_reads;
        let measured_reads = self.config.bypass_reads;
        let warmup = usize::try_from(warmup_reads)?;
        let measured = usize::try_from(measured_reads)?;
        let measured_end = warmup + measured;
        let affinity = CpuAffinity::from_process()?;
        let objects = &self.objects;

        // Run bypassed SyntheticObjects reads on deterministic pinned OS threads with per-thread
        // current-thread Tokio runtimes so p50 does not flip on multi-thread Tokio worker-sharing
        // cliffs on high-core-count hosts.
        tokio::task::block_in_place(|| -> Result<_, Error> {
            let warmup_next = AtomicUsize::new(0);
            let measured_next = AtomicUsize::new(warmup);
            let gate = WorkerGate::new(worker_count);
            let warmup_before = ColdPointFixture::total_counts(fixtures);

            std::thread::scope(|scope| -> Result<_, Error> {
                let mut workers = Vec::with_capacity(worker_count);
                for worker_id in 0..worker_count {
                    let warmup_next = &warmup_next;
                    let measured_next = &measured_next;
                    let gate = &gate;
                    let affinity = &affinity;
                    let spawned = std::thread::Builder::new().spawn_scoped(scope, move || {
                        // Create both unwind-safe guards up front so a panic at any stage (pin,
                        // runtime build, warmup, or measured) marks the gate aborted and releases
                        // both ready/done waiters without deadlocking.
                        let done_guard = gate.done_guard();
                        let ready_guard = gate.ready_guard();

                        let read_block = |rt: &tokio::runtime::Runtime,
                                          block: usize|
                         -> Result<u64, Error> {
                            let fixture = &fixtures[block % fixtures.len()];
                            let start = block as u64 * BLOCK_BYTES + UNALIGNED_OFFSET;
                            let range = start..start + POINT_BYTES;
                            let op_start = Instant::now();
                            let bytes = rt.block_on(fixture.handle.read(range.clone(), None))?;
                            let elapsed_ns =
                                u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                            Self::verify_block(
                                objects,
                                &fixture.handle.meta().location,
                                range,
                                &bytes,
                            )?;
                            Ok(elapsed_ns)
                        };

                        let setup_result = affinity
                            .pin_current_thread(worker_id)
                            .and_then(|()| {
                                tokio::runtime::Builder::new_current_thread()
                                    .build()
                                    .map_err(Error::from)
                            })
                            .and_then(|rt| {
                                while !gate.is_aborted() {
                                    let block = warmup_next.fetch_add(1, Ordering::Relaxed);
                                    if block >= warmup {
                                        break;
                                    }
                                    read_block(&rt, block)?;
                                }
                                Ok(rt)
                            });
                        if setup_result.is_err() {
                            gate.mark_aborted();
                        }

                        let mut latencies = Vec::with_capacity(measured.div_ceil(worker_count));
                        ready_guard.signal();
                        gate.wait_for_go();

                        let rt = match setup_result {
                            Ok(rt) => rt,
                            Err(error) => {
                                done_guard.signal();
                                return Err(error);
                            }
                        };
                        while !gate.is_aborted() {
                            let block = measured_next.fetch_add(1, Ordering::Relaxed);
                            if block >= measured_end {
                                break;
                            }
                            match read_block(&rt, block) {
                                Ok(elapsed_ns) => latencies.push(elapsed_ns),
                                Err(error) => {
                                    gate.mark_aborted();
                                    done_guard.signal();
                                    return Err(error);
                                }
                            }
                        }
                        // Mark measurement complete and wait until the coordinator captures elapsed
                        // time and CPU counters before tearing down per-thread Tokio runtimes.
                        done_guard.signal();
                        gate.wait_for_shutdown();
                        drop(rt);
                        Ok(latencies)
                    });
                    match spawned {
                        Ok(worker) => workers.push(worker),
                        Err(error) => {
                            gate.abort_and_release();
                            for worker in workers {
                                let _ = worker.join();
                            }
                            return Err(format!(
                                "cold_point_4k_bypass: failed to spawn worker {worker_id}: {error}"
                            )
                            .into());
                        }
                    }
                }

                gate.wait_all_ready();
                let warmup_counts = ColdPointFixture::total_counts(fixtures).since(&warmup_before);
                let warmup_bytes = warmup_reads * POINT_BYTES;
                let warmup_error = if warmup_reads > 0
                    && !gate.is_aborted()
                    && (warmup_counts.gets() != warmup_reads
                        || warmup_counts.get_bytes() != warmup_bytes)
                {
                    gate.mark_aborted();
                    Some(format!(
                        "cold_point_4k_bypass: warmup expected {warmup_reads} exact GETs ({warmup_bytes} bytes), \
                         got {} GETs ({} bytes)",
                        warmup_counts.gets(),
                        warmup_counts.get_bytes()
                    ))
                } else {
                    None
                };

                let counts_before = ColdPointFixture::total_counts(fixtures);
                let counters_before = probe.sample();
                let started = Instant::now();
                gate.release_go();
                gate.wait_all_done();
                let elapsed = started.elapsed();
                let counts = ColdPointFixture::total_counts(fixtures).since(&counts_before);
                let moved = probe
                    .sample()
                    .zip(counters_before)
                    .map(|(after, before)| after.since(&before));
                gate.release_shutdown();

                let mut latencies = Vec::with_capacity(measured);
                let mut first_error = None;
                for worker in workers {
                    match worker.join() {
                        Ok(Ok(worker_latencies)) => latencies.extend(worker_latencies),
                        Ok(Err(error)) if first_error.is_none() => first_error = Some(error),
                        Ok(Err(_)) => {}
                        Err(_) if first_error.is_none() => {
                            first_error =
                                Some("cold_point_4k_bypass: worker thread panicked".into());
                        }
                        Err(_) => {}
                    }
                }
                if let Some(error) = first_error {
                    return Err(error);
                }
                if let Some(error) = warmup_error {
                    return Err(error.into());
                }

                Ok((latencies, elapsed, moved, counts))
            })
        })
    }

    async fn run_cold_point_widen(&self) -> Result<CaseResult, Error> {
        let fixture =
            ColdPointFixture::open(self.config, &self.objects, "t4-widen.cache", None).await?;
        let measured = self.measure_cold_point_widen(&fixture).await;
        fixture.finish(self.config, measured)
    }

    async fn measure_cold_point_widen(
        &self,
        fixture: &ColdPointFixture,
    ) -> Result<CaseResult, Error> {
        let warmup_reads = self.config.widen_warmup_reads;
        let measured_reads = self.config.widen_reads;
        let warmup = usize::try_from(warmup_reads)?;
        let measured = usize::try_from(measured_reads)?;

        // Warm past the empty RAM + disk fill phase so measured p50 reflects steady-state
        // widened reads + eviction instead of straddling the cold-cache fill transition.
        if warmup > 0 {
            let warmup_before = fixture.counter.counts();
            Self::run_point_batch(
                &fixture.handle,
                &self.objects,
                0..warmup,
                self.config.widen_in_flight,
            )
            .await?;
            let warmup_counts = fixture.counter.counts().since(&warmup_before);
            let warmup_bytes = warmup_reads * BLOCK_BYTES;
            if warmup_counts.gets() != warmup_reads || warmup_counts.get_bytes() != warmup_bytes {
                return Err(format!(
                    "cold_point_4k_widen warmup expected {warmup_reads} widened GETs ({warmup_bytes} bytes), \
                     got {} GETs ({} bytes)",
                    warmup_counts.gets(),
                    warmup_counts.get_bytes()
                )
                .into());
            }
        }

        let probe = HostProbe::new(&[])?;
        let counts_before = fixture.counter.counts();
        let counters_before = probe.sample();
        let started = Instant::now();
        let latencies = Self::run_point_batch(
            &fixture.handle,
            &self.objects,
            warmup..warmup + measured,
            self.config.widen_in_flight,
        )
        .await?;
        let elapsed = started.elapsed();
        let counts = fixture.counter.counts().since(&counts_before);
        let moved = probe
            .sample()
            .zip(counters_before)
            .map(|(after, before)| after.since(&before));

        let expected_bytes = measured_reads * BLOCK_BYTES;
        if counts.gets() != measured_reads || counts.get_bytes() != expected_bytes {
            return Err(format!(
                "cold_point_4k_widen expected {measured_reads} widened GETs ({expected_bytes} bytes), \
                 got {} GETs ({} bytes)",
                counts.gets(),
                counts.get_bytes()
            )
            .into());
        }

        Ok(ColdPointFixture::build_result(
            "cold_point_4k_widen",
            measured_reads,
            counts,
            elapsed,
            latencies,
            moved,
        ))
    }

    async fn run_tail_batch(
        handles: &Arc<Vec<FileHandle>>,
        objects: &Arc<SyntheticObjects>,
        range_indices: Range<usize>,
        in_flight: usize,
        tail_range: Range<u64>,
    ) -> Result<Vec<u64>, Error> {
        let next = Arc::new(AtomicUsize::new(range_indices.start));
        let end = range_indices.end;
        let workers: Vec<_> = (0..in_flight)
            .map(|_| {
                let (handles, objects, next, tail_range) = (
                    Arc::clone(handles),
                    Arc::clone(objects),
                    Arc::clone(&next),
                    tail_range.clone(),
                );
                tokio::spawn(async move {
                    let mut latencies = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        if index >= end {
                            return Ok::<_, Error>(latencies);
                        }
                        let handle = &handles[index];
                        let op_start = Instant::now();
                        let bytes = handle.read(tail_range.clone(), None).await?;
                        latencies
                            .push(u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX));
                        Self::verify_block(
                            &objects,
                            &handle.meta().location,
                            tail_range.clone(),
                            &bytes,
                        )?;
                    }
                })
            })
            .collect();
        let mut latencies = Vec::with_capacity(end - range_indices.start);
        for worker in workers {
            latencies.extend(worker.await??);
        }
        Ok(latencies)
    }

    async fn run_cold_tail_reads(&self) -> Result<Vec<CaseResult>, Error> {
        let cache_files = self.config.cache_files("t4-tail.cache");
        WorkloadConfig::remove_files(&cache_files)?;

        let file_size = Self::TAIL_FILE_SIZE;
        let paths = Self::tail_paths(self.config);
        let objects = Arc::clone(&self.objects);
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(&objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let cache = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(self.config.helper_memory_mib << 20)
            .with_disk_file(&cache_files[0], self.config.helper_disk_mib << 20)
            .with_direct_io(self.config.direct_io)
            .with_read_policy(FetchRuns::default())
            .build()?;

        let mut handles = Vec::with_capacity(paths.len());
        for path in &paths {
            let meta = objects.head(path).await?;
            handles.push(cache.open_listed(meta));
        }
        let handles = Arc::new(handles);
        let warmup_total = usize::try_from(self.config.tail_warmup_files)?;
        let total = handles.len();
        let tail_range = file_size - POINT_BYTES..file_size;

        // Warm past the empty RAM + disk fill phase so measured p50 reflects steady-state
        // cold footer reads instead of straddling the fill-to-eviction transition cliff.
        if warmup_total > 0 {
            let warmup_before = counter.counts();
            Self::run_tail_batch(
                &handles,
                &objects,
                0..warmup_total,
                self.config.tail_in_flight,
                tail_range.clone(),
            )
            .await?;
            let warmup_counts = counter.counts().since(&warmup_before);
            if warmup_counts.gets() != self.config.tail_warmup_files {
                return Err(format!(
                    "cold_tail_reads warmup expected strictly 1 GET/file ({}), got {}",
                    self.config.tail_warmup_files,
                    warmup_counts.gets()
                )
                .into());
            }
        }

        let probe = HostProbe::new(&[])?;
        let counts_before = counter.counts();
        let counters_before = probe.sample();
        let started = Instant::now();
        let latencies = Self::run_tail_batch(
            &handles,
            &objects,
            warmup_total..total,
            self.config.tail_in_flight,
            tail_range,
        )
        .await?;
        let elapsed = started.elapsed();
        let counts = counter.counts().since(&counts_before);
        let moved = probe
            .sample()
            .zip(counters_before)
            .map(|(after, before)| after.since(&before));

        if counts.gets() != self.config.tail_files {
            return Err(format!(
                "cold_tail_reads expected strictly 1 GET/file ({}), got {}",
                self.config.tail_files,
                counts.gets()
            )
            .into());
        }

        let samples = LatencySamples::from_unsorted(latencies);
        let result = CaseResult {
            name: "cold_tail_default_4k",
            ops: self.config.tail_files,
            asked_bytes: self.config.tail_files * POINT_BYTES,
            fetched_bytes: counts.get_bytes(),
            source_gets: counts.gets(),
            elapsed,
            p50_ns: samples.percentile(0.50),
            p99_ns: samples.percentile(0.99),
            max_ns: samples.percentile(1.00),
            cpu_seconds: Self::cpu_seconds(moved.as_ref()),
        };

        drop(handles);
        drop(cache);
        self.config.finish_files(&cache_files)?;
        Ok(vec![result])
    }

    async fn run_warm_ram_reads(&self) -> Result<Vec<CaseResult>, Error> {
        let fixture = WarmRamFixture::open(self.config, &self.objects, "t4-warm.cache").await?;
        let probe = HostProbe::new(&[])?;
        let mut results = Vec::with_capacity(4);
        let cases = [
            (
                "warm_try_read_memory_4k",
                true,
                POINT_BYTES,
                self.config.warm_4k_iters,
            ),
            (
                "warm_try_read_memory_1m",
                true,
                BLOCK_BYTES,
                self.config.warm_1m_iters,
            ),
            (
                "warm_file_read_4k",
                false,
                POINT_BYTES,
                self.config.warm_4k_iters,
            ),
            (
                "warm_file_read_1m",
                false,
                BLOCK_BYTES,
                self.config.warm_1m_iters,
            ),
        ];

        for (name, sync_probe, len, iters) in cases {
            let offset_within = if len == BLOCK_BYTES {
                0
            } else {
                UNALIGNED_OFFSET
            };
            let counts_before = fixture.counter.counts();
            let counters_before = probe.sample();
            let mut latencies = Vec::with_capacity(usize::try_from(iters)?);
            let started = Instant::now();
            for iter in 0..iters {
                let block = iter % self.config.warm_blocks;
                let start = block * BLOCK_BYTES + offset_within;
                let range = start..start + len;
                let op_start = Instant::now();
                let bytes = if sync_probe {
                    fixture
                        .handle
                        .try_read_memory(range.clone())
                        .ok_or_else(|| format!("{name}: unexpected RAM miss at {range:?}"))?
                } else {
                    fixture.handle.read(range.clone(), None).await?
                };
                latencies.push(u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX));
                Self::assert_aligned(&bytes, start, len)?;
                std::hint::black_box(bytes);
            }
            let elapsed = started.elapsed();
            let counts = fixture.counter.counts().since(&counts_before);
            let moved = probe
                .sample()
                .zip(counters_before)
                .map(|(after, before)| after.since(&before));

            if counts.gets() != 0 {
                return Err(format!("{name}: unexpected {} source GETs", counts.gets()).into());
            }

            let samples = LatencySamples::from_unsorted(latencies);
            results.push(CaseResult {
                name,
                ops: iters,
                asked_bytes: iters * len,
                fetched_bytes: counts.get_bytes(),
                source_gets: counts.gets(),
                elapsed,
                p50_ns: samples.percentile(0.50),
                p99_ns: samples.percentile(0.99),
                max_ns: samples.percentile(1.00),
                cpu_seconds: Self::cpu_seconds(moved.as_ref()),
            });
        }

        fixture.close(self.config)?;
        Ok(results)
    }

    async fn run_warm_contended_reads(&self) -> Result<Vec<CaseResult>, Error> {
        // Keep all fixtures live simultaneously so mimalloc assigns distinct heap/physical pages
        // (and CMN-700 SLC/HN-F home-node slices on Graviton4) across fixtures instead of reusing
        // one freed allocation.
        let mut fixtures = Vec::with_capacity(self.config.contended_fixtures);
        for index in 0..self.config.contended_fixtures {
            match WarmRamFixture::open(
                self.config,
                &self.objects,
                &format!("t4-warm-contended-{index}.cache"),
            )
            .await
            {
                Ok(fixture) => fixtures.push(fixture),
                Err(error) => {
                    for opened in fixtures {
                        let _ = opened.close(self.config);
                    }
                    return Err(error);
                }
            }
        }

        let measured = self.measure_warm_contended_cases(&fixtures);
        let mut close_error = None;
        for fixture in fixtures {
            if let Err(error) = fixture.close(self.config)
                && close_error.is_none()
            {
                close_error = Some(error);
            }
        }
        let results = measured?;
        if let Some(error) = close_error {
            return Err(error);
        }
        Ok(results)
    }

    fn measure_warm_contended_cases(
        &self,
        fixtures: &[WarmRamFixture],
    ) -> Result<Vec<CaseResult>, Error> {
        let probe = HostProbe::new(&[])?;
        let mut results = Vec::with_capacity(2);
        let cases = [
            (
                "warm_try_read_memory_contended_4k",
                true,
                POINT_BYTES,
                self.config.contended_4k_iters_per_worker,
            ),
            (
                "warm_file_read_contended_1m",
                false,
                BLOCK_BYTES,
                self.config.contended_1m_iters_per_worker,
            ),
        ];

        let worker_count = self.config.contended_workers;
        let warm_blocks = self.config.warm_blocks;
        let warmup_iters = self.config.contended_warmup_iters_per_worker;
        let affinity = CpuAffinity::from_process()?;

        for (name, sync_probe, len, iters_per_worker) in cases {
            let offset_within = if len == BLOCK_BYTES {
                0
            } else {
                UNALIGNED_OFFSET
            };
            let ops_per_fixture = worker_count as u64 * iters_per_worker;
            let total_ops = fixtures.len() as u64 * ops_per_fixture;
            let mut all_latencies = Vec::with_capacity(usize::try_from(total_ops)?);
            let mut total_elapsed = Duration::ZERO;
            let mut total_fetched_bytes = 0u64;
            let mut cpu_seconds_sum = 0.0_f64;
            let mut cpu_seconds_valid = !fixtures.is_empty();

            for fixture in fixtures {
                let counts_before = fixture.counter.counts();
                let handle = &fixture.handle;
                let affinity = &affinity;

                // Dedicated OS threads pinned to deterministic allowed CPUs guarantee repeatable
                // multi-core atomic contention topology regardless of total host core count.
                let (latencies, elapsed, moved) = tokio::task::block_in_place(
                    || -> Result<_, Error> {
                        let ready_barrier = std::sync::Barrier::new(worker_count + 1);
                        let start_barrier = std::sync::Barrier::new(worker_count + 1);
                        std::thread::scope(|scope| -> Result<_, Error> {
                            let workers: Vec<_> = (0..worker_count)
                                .map(|worker_id| {
                                    let ready = &ready_barrier;
                                    let go = &start_barrier;
                                    scope.spawn(move || -> Result<Vec<u64>, Error> {
                                        let read_one = |iter: u64| -> Result<u64, Error> {
                                            // 50% hit block 0 (shared footer/dictionary), 50% stripe across all warm blocks.
                                            let block = if iter.is_multiple_of(2) {
                                                0
                                            } else {
                                                (worker_id as u64 + iter / 2) % warm_blocks
                                            };
                                            let start = block * BLOCK_BYTES + offset_within;
                                            let range = start..start + len;
                                            let op_start = Instant::now();
                                            let bytes = if sync_probe {
                                                handle.try_read_memory(range.clone()).ok_or_else(|| {
                                                    format!("{name}: unexpected RAM miss at {range:?}")
                                                })?
                                            } else {
                                                handle
                                                    .read(range.clone(), None)
                                                    .now_or_never()
                                                    .ok_or_else(|| {
                                                        format!(
                                                            "{name}: warm RAM read unexpectedly yielded at {range:?}"
                                                        )
                                                    })??
                                            };
                                            Self::assert_aligned(&bytes, start, len)?;
                                            // Include Bytes drop (Arc::drop, CallerPins::release,
                                            // ChunkTable::unpin) inside the timed span so pin/unpin
                                            // contention shifts cannot distort p50 vs wall time.
                                            drop(std::hint::black_box(bytes));
                                            let elapsed_ns =
                                                u64::try_from(op_start.elapsed().as_nanos())
                                                    .unwrap_or(u64::MAX);
                                            Ok(elapsed_ns)
                                        };
                                        // Preserve any pin/warmup error until after both barriers release
                                        // so a failing worker never deadlocks the coordinator or sibling threads.
                                        let setup_result = affinity
                                            .pin_current_thread(worker_id)
                                            .and_then(|()| {
                                                for iter in 0..warmup_iters {
                                                    read_one(iter)?;
                                                }
                                                Ok(())
                                            });
                                        let mut latencies =
                                            Vec::with_capacity(usize::try_from(iters_per_worker)?);
                                        ready.wait();
                                        go.wait();
                                        setup_result?;
                                        for iter in 0..iters_per_worker {
                                            latencies.push(read_one(iter)?);
                                        }
                                        Ok(latencies)
                                    })
                                })
                                .collect();

                            ready_barrier.wait();
                            let counters_before = probe.sample();
                            let started = Instant::now();
                            start_barrier.wait();

                            let mut latencies =
                                Vec::with_capacity(usize::try_from(ops_per_fixture)?);
                            for worker in workers {
                                let worker_latencies = worker.join().map_err(|_| {
                                    format!("{name}: contended worker thread panicked")
                                })??;
                                latencies.extend(worker_latencies);
                            }
                            let elapsed = started.elapsed();
                            let moved = probe
                                .sample()
                                .zip(counters_before)
                                .map(|(after, before)| after.since(&before));
                            Ok((latencies, elapsed, moved))
                        })
                    },
                )?;

                let counts = fixture.counter.counts().since(&counts_before);
                if counts.gets() != 0 {
                    return Err(format!("{name}: unexpected {} source GETs", counts.gets()).into());
                }
                total_fetched_bytes += counts.get_bytes();
                total_elapsed += elapsed;
                match Self::cpu_seconds(moved.as_ref()) {
                    Some(secs) => cpu_seconds_sum += secs,
                    None => cpu_seconds_valid = false,
                }
                all_latencies.extend(latencies);
            }

            let samples = LatencySamples::from_unsorted(all_latencies);
            results.push(CaseResult {
                name,
                ops: total_ops,
                asked_bytes: total_ops * len,
                fetched_bytes: total_fetched_bytes,
                source_gets: 0,
                elapsed: total_elapsed,
                p50_ns: samples.percentile(0.50),
                p99_ns: samples.percentile(0.99),
                max_ns: samples.percentile(1.00),
                cpu_seconds: cpu_seconds_valid.then_some(cpu_seconds_sum),
            });
        }

        Ok(results)
    }

    async fn run_simulated_network(&self) -> Result<Vec<CaseResult>, Error> {
        let coalesce_path = Path::from("network/coalesce.vortex");
        let straggler_path = Path::from("network/straggler.vortex");
        let warmup_blocks = RaceStragglers::HEARD as u64;

        let coalesce = self
            .run_net_coalesce_and_merge(&self.objects, &coalesce_path)
            .await?;
        let straggler = self
            .run_net_straggler_raced(&self.objects, &straggler_path, warmup_blocks)
            .await?;
        Ok(vec![coalesce, straggler])
    }

    async fn run_net_coalesce_and_merge(
        &self,
        objects: &Arc<SyntheticObjects>,
        path: &Path,
    ) -> Result<CaseResult, Error> {
        let cache_files = self.config.cache_files("t4-net-coalesce.cache");
        WorkloadConfig::remove_files(&cache_files)?;

        let piece_bytes = NonZeroUsize::new(STREAM_PIECE_BYTES).expect("non-zero piece size");
        let counter = Arc::new(RequestCounter::default());
        let counted = Arc::new(CountedStore::new(
            Arc::clone(objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let network = NetworkModel::new(
            self.config.net_coalesce_first_byte,
            2_000_000_000,
            4_000_000_000,
        )
        .with_piece_bytes(piece_bytes);
        let store = Arc::new(SimulatedStore::new(counted, network));

        let capacity_bytes = (self.config.net_coalesce_blocks + 4).max(8) * BLOCK_BYTES;
        let cache = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(capacity_bytes)
            .with_disk_file(&cache_files[0], capacity_bytes)
            .with_direct_io(self.config.direct_io)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(MERGE_CAP_BYTES, Duration::from_secs(1))
            .with_waiting_gets_merged(MERGE_CAP_BYTES)
            .build()?;
        let meta = objects.head(path).await?;
        let handle = Arc::new(cache.open_listed(meta));

        let readers = self.config.net_coalesce_readers;
        let reads_per_reader = self.config.net_coalesce_reads_per_reader;
        let distinct_blocks = self.config.net_coalesce_blocks;
        let groups = usize::try_from(distinct_blocks)? / reads_per_reader;
        let readers_per_group = (readers / groups).max(1);

        let probe = HostProbe::new(&[])?;
        let counts_before = counter.counts();
        let ready_barrier = Arc::new(Barrier::new(readers + 1));
        let start_barrier = Arc::new(Barrier::new(readers + 1));
        let workers: Vec<_> = (0..readers)
            .map(|reader_id| {
                let (handle, objects, ready, go) = (
                    Arc::clone(&handle),
                    Arc::clone(objects),
                    Arc::clone(&ready_barrier),
                    Arc::clone(&start_barrier),
                );
                let group = (reader_id / readers_per_group) % groups;
                let base_block = (group * reads_per_reader) as u64;
                tokio::spawn(async move {
                    ready.wait().await;
                    go.wait().await;
                    let reads = (0..reads_per_reader).map(|offset| {
                        let handle = Arc::clone(&handle);
                        let objects = Arc::clone(&objects);
                        let block = base_block + offset as u64;
                        let start = block * BLOCK_BYTES;
                        let range = start..start + BLOCK_BYTES;
                        async move {
                            let op_start = Instant::now();
                            let bytes = handle.read(range.clone(), None).await?;
                            let latency_ns =
                                u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                            Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                            Ok::<_, Error>(latency_ns)
                        }
                    });
                    try_join_all(reads).await
                })
            })
            .collect();

        ready_barrier.wait().await;
        let counters_before = probe.sample();
        let started = Instant::now();
        start_barrier.wait().await;
        let total_ops = (readers * reads_per_reader) as u64;
        let mut latencies = Vec::with_capacity(usize::try_from(total_ops)?);
        for worker in workers {
            latencies.extend(worker.await??);
        }
        let elapsed = started.elapsed();
        let counts = counter.counts().since(&counts_before);
        let moved = probe
            .sample()
            .zip(counters_before)
            .map(|(after, before)| after.since(&before));

        if counts.gets() == 0 || counts.gets() >= distinct_blocks {
            return Err(format!(
                "net_coalesce_and_merge expected InFlight coalescing + GetQueue merging to keep source GETs in 1..{distinct_blocks} (for {total_ops} reader requests), got {}",
                counts.gets()
            )
            .into());
        }
        let expected_fetched = distinct_blocks * BLOCK_BYTES;
        if counts.get_bytes() != expected_fetched {
            return Err(format!(
                "net_coalesce_and_merge expected {expected_fetched} fetched bytes, got {}",
                counts.get_bytes()
            )
            .into());
        }

        drop(handle);
        drop(cache);
        self.config.finish_files(&cache_files)?;

        let samples = LatencySamples::from_unsorted(latencies);
        Ok(CaseResult {
            name: "net_coalesce_and_merge",
            ops: total_ops,
            asked_bytes: total_ops * BLOCK_BYTES,
            fetched_bytes: counts.get_bytes(),
            source_gets: counts.gets(),
            elapsed,
            p50_ns: samples.percentile(0.50),
            p99_ns: samples.percentile(0.99),
            max_ns: samples.percentile(1.00),
            cpu_seconds: Self::cpu_seconds(moved.as_ref()),
        })
    }

    async fn run_net_straggler_raced(
        &self,
        objects: &Arc<SyntheticObjects>,
        path: &Path,
        warmup_blocks: u64,
    ) -> Result<CaseResult, Error> {
        let cache_files = self.config.cache_files("t4-net-straggler.cache");
        WorkloadConfig::remove_files(&cache_files)?;

        let piece_bytes = NonZeroUsize::new(STREAM_PIECE_BYTES).expect("non-zero piece size");
        let counter = Arc::new(RequestCounter::default());
        let counted = Arc::new(CountedStore::new(
            Arc::clone(objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let network = NetworkModel::new(
            self.config.net_straggler_first_byte,
            20_000_000_000,
            40_000_000_000,
        )
        .with_piece_bytes(piece_bytes)
        .with_straggler_every(
            self.config.net_straggler_every,
            self.config.net_straggler_extra_delay,
        );
        let store = Arc::new(SimulatedStore::new(counted, network));

        let cache = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(self.config.helper_memory_mib << 20)
            .with_disk_file(&cache_files[0], self.config.helper_disk_mib << 20)
            .with_direct_io(self.config.direct_io)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
            .with_read_policy(RaceStragglers::at(0.90))
            .with_sleep(|after| Box::pin(tokio::time::sleep(after)))
            .build()?;
        let meta = objects.head(path).await?;
        let handle = Arc::new(cache.open_listed(meta));

        // Warm RaceStragglers with HEARD=64 GETs so it learns the p90 trigger before measuring.
        let warmup_next = Arc::new(AtomicUsize::new(0));
        let warmup_total = usize::try_from(warmup_blocks)?;
        let warmup_workers: Vec<_> = (0..32)
            .map(|_| {
                let (handle, objects, next) = (
                    Arc::clone(&handle),
                    Arc::clone(objects),
                    Arc::clone(&warmup_next),
                );
                tokio::spawn(async move {
                    loop {
                        let block = next.fetch_add(1, Ordering::Relaxed);
                        if block >= warmup_total {
                            return Ok::<_, Error>(());
                        }
                        let start = block as u64 * BLOCK_BYTES;
                        let range = start..start + BLOCK_BYTES;
                        let bytes = handle
                            .read(range.clone(), Some(ReadIntent::Latency))
                            .await?;
                        Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                    }
                })
            })
            .collect();
        for worker in warmup_workers {
            worker.await??;
        }

        let probe = HostProbe::new(&[])?;
        let counts_before = counter.counts();
        let counters_before = probe.sample();
        let started = Instant::now();
        let measured_next = Arc::new(AtomicUsize::new(0));
        let measured_total = usize::try_from(self.config.net_straggler_measured_reads)?;
        let workers: Vec<_> = (0..self.config.net_straggler_in_flight)
            .map(|_| {
                let (handle, objects, next) = (
                    Arc::clone(&handle),
                    Arc::clone(objects),
                    Arc::clone(&measured_next),
                );
                tokio::spawn(async move {
                    let mut latencies = Vec::new();
                    loop {
                        let offset = next.fetch_add(1, Ordering::Relaxed);
                        if offset >= measured_total {
                            return Ok::<_, Error>(latencies);
                        }
                        let block = warmup_blocks + offset as u64;
                        let start = block * BLOCK_BYTES;
                        let range = start..start + BLOCK_BYTES;
                        let op_start = Instant::now();
                        let bytes = handle
                            .read(range.clone(), Some(ReadIntent::Latency))
                            .await?;
                        latencies
                            .push(u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX));
                        Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                    }
                })
            })
            .collect();
        let mut latencies = Vec::with_capacity(measured_total);
        for worker in workers {
            latencies.extend(worker.await??);
        }
        let elapsed = started.elapsed();
        let counts = counter.counts().since(&counts_before);
        let moved = probe
            .sample()
            .zip(counters_before)
            .map(|(after, before)| after.since(&before));

        if counts.gets() <= self.config.net_straggler_measured_reads {
            return Err(format!(
                "net_straggler_raced expected RaceStragglers to issue late racers (> {} GETs), got {}",
                self.config.net_straggler_measured_reads,
                counts.gets()
            )
            .into());
        }

        drop(handle);
        drop(cache);
        self.config.finish_files(&cache_files)?;

        let samples = LatencySamples::from_unsorted(latencies);
        Ok(CaseResult {
            name: "net_straggler_raced",
            ops: self.config.net_straggler_measured_reads,
            asked_bytes: self.config.net_straggler_measured_reads * BLOCK_BYTES,
            fetched_bytes: counts.get_bytes(),
            source_gets: counts.gets(),
            elapsed,
            p50_ns: samples.percentile(0.50),
            p99_ns: samples.percentile(0.99),
            max_ns: samples.percentile(1.00),
            cpu_seconds: Self::cpu_seconds(moved.as_ref()),
        })
    }
}

struct ReportWriter;

impl ReportWriter {
    fn write_csv(path: &FsPath, results: &[CaseResult]) -> Result<(), Error> {
        let mut out = BufWriter::new(File::create(path)?);
        writeln!(out, "{}", CaseResult::CSV_HEADER)?;
        for result in results {
            writeln!(out, "{}", result.csv_row())?;
        }
        out.flush()?;
        Ok(())
    }

    fn write_json(path: &FsPath, results: &[CaseResult]) -> Result<(), Error> {
        let mut out = BufWriter::new(File::create(path)?);
        writeln!(out, "[")?;
        for (index, result) in results.iter().enumerate() {
            let suffix = if index + 1 == results.len() { "" } else { "," };
            writeln!(out, "{}{suffix}", result.json_object())?;
        }
        writeln!(out, "]")?;
        out.flush()?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args = Args::parse();
    for dir in &args.dir {
        std::fs::create_dir_all(dir)?;
    }
    let config = WorkloadConfig::from_args(&args);
    let runner = WorkloadRunner::new(&config, args.scenario);
    let mut results = Vec::new();

    if args.scenario.includes(ScenarioFilter::SpilloverScan) {
        results.extend(runner.run_spillover_scan().await?);
    }
    if args.scenario.includes(ScenarioFilter::ColdBypass) {
        results.extend(runner.run_cold_bypass().await?);
    }
    if args.scenario.includes(ScenarioFilter::ColdTail) {
        results.extend(runner.run_cold_tail_reads().await?);
    }
    if args.scenario.includes(ScenarioFilter::WarmRam) {
        results.extend(runner.run_warm_ram_reads().await?);
    }
    if args.scenario.includes(ScenarioFilter::WarmContended) {
        results.extend(runner.run_warm_contended_reads().await?);
    }
    if args.scenario.includes(ScenarioFilter::SimulatedNetwork) {
        results.extend(runner.run_simulated_network().await?);
    }

    for result in &results {
        println!("{}", result.summary_line());
    }
    if let Some(path) = &args.out_csv {
        ReportWriter::write_csv(path, &results)?;
    }
    if let Some(path) = &args.out_json {
        ReportWriter::write_json(path, &results)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tail_paths_cover_warmup_and_measured_files() {
        let args = Args::parse_from(["tier_workload", "--dir", "/tmp/unused", "--smoke"]);
        let config = WorkloadConfig::from_args(&args);
        let paths = WorkloadRunner::tail_paths(&config);
        assert_eq!(
            paths.len() as u64,
            config.tail_warmup_files + config.tail_files
        );
        assert!(paths[0].as_ref().ends_with(".parquet"));
        assert!(paths[1].as_ref().ends_with(".vortex"));
    }

    #[test]
    fn cpu_affinity_captures_and_pins_without_error() {
        let affinity =
            CpuAffinity::from_process().expect("process CPU affinity should be readable");
        #[cfg(target_os = "linux")]
        let expected_cpu = *affinity
            .cpus
            .first()
            .expect("Linux process should have at least one allowed CPU");
        std::thread::spawn(move || {
            affinity
                .pin_current_thread(0)
                .expect("pinning worker thread should succeed");
            #[cfg(target_os = "linux")]
            {
                let pinned =
                    CpuAffinity::from_process().expect("pinned thread affinity should be readable");
                assert_eq!(pinned.cpus, vec![expected_cpu]);
            }
        })
        .join()
        .expect("pinned helper thread should not panic");
    }

    #[test]
    fn finish_files_respects_keep_files_flag() {
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("t4-tail.cache");
        std::fs::write(&cache, vec![1u8; 4096]).unwrap();

        let keep_args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--smoke",
            "--keep-files",
        ]);
        let keep_cfg = WorkloadConfig::from_args(&keep_args);
        keep_cfg.finish_files(std::slice::from_ref(&cache)).unwrap();
        assert_eq!(std::fs::metadata(&cache).unwrap().len(), 4096);

        let drop_args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--smoke",
        ]);
        let drop_cfg = WorkloadConfig::from_args(&drop_args);
        drop_cfg.finish_files(std::slice::from_ref(&cache)).unwrap();
        assert!(!cache.exists());
    }

    #[test]
    fn bypass_object_size_covers_warmup_measured_and_widen_blocks() {
        let full_args = Args::parse_from(["tier_workload", "--dir", "/tmp/unused"]);
        let full_cfg = WorkloadConfig::from_args(&full_args);
        assert_eq!(full_cfg.contended_fixtures, 5);
        assert_eq!(full_cfg.bypass_workers, 16);
        assert_eq!(full_cfg.widen_warmup_reads, 256);
        assert_eq!(full_cfg.widen_in_flight, 64);
        assert!(full_cfg.bypass_warmup_reads > 0);
        assert!(full_cfg.bypass_reads > full_cfg.widen_reads);

        let smoke_args = Args::parse_from(["tier_workload", "--dir", "/tmp/unused", "--smoke"]);
        let smoke_cfg = WorkloadConfig::from_args(&smoke_args);
        assert_eq!(smoke_cfg.bypass_workers, 4);
        assert_eq!(smoke_cfg.widen_warmup_reads, 8);
        assert_eq!(smoke_cfg.widen_in_flight, 8);

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let objects = WorkloadRunner::build_objects(&full_cfg, ScenarioFilter::ColdBypass);
        let meta = rt
            .block_on(objects.head(&Path::from("vectors/embeddings.vortex")))
            .unwrap();
        assert_eq!(
            meta.size,
            (full_cfg.bypass_warmup_reads + full_cfg.bypass_reads) * BLOCK_BYTES
        );

        let mut widen_heavy_cfg = WorkloadConfig::from_args(&smoke_args);
        widen_heavy_cfg.bypass_warmup_reads = 4;
        widen_heavy_cfg.bypass_reads = 8;
        widen_heavy_cfg.widen_warmup_reads = 16;
        widen_heavy_cfg.widen_reads = 32;
        let widen_objects =
            WorkloadRunner::build_objects(&widen_heavy_cfg, ScenarioFilter::ColdBypass);
        let widen_meta = rt
            .block_on(widen_objects.head(&Path::from("vectors/embeddings.vortex")))
            .unwrap();
        assert_eq!(
            widen_meta.size,
            (widen_heavy_cfg.widen_warmup_reads + widen_heavy_cfg.widen_reads) * BLOCK_BYTES
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_bypass_pinned_workers_satisfy_invariants_and_keep_files() {
        let root = tempfile::tempdir().unwrap();
        let args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--scenario",
            "cold-bypass",
            "--smoke",
            "--no-direct-io",
            "--keep-files",
        ]);
        let config = WorkloadConfig::from_args(&args);
        let runner = WorkloadRunner::new(&config, ScenarioFilter::ColdBypass);
        let results = runner.run_cold_bypass().await.unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].name, "cold_point_4k_bypass");
        assert_eq!(results[0].ops, config.bypass_reads);
        assert_eq!(results[0].source_gets, config.bypass_reads);
        assert_eq!(results[0].fetched_bytes, config.bypass_reads * POINT_BYTES);
        assert_eq!(results[1].name, "cold_point_4k_widen");
        assert_eq!(results[1].ops, config.widen_reads);
        assert_eq!(results[1].source_gets, config.widen_reads);
        assert_eq!(results[1].fetched_bytes, config.widen_reads * BLOCK_BYTES);
        assert!(root.path().join("t4-bypass-0.cache").exists());
        assert!(!root.path().join("t4-bypass-1.cache").exists());
        assert!(root.path().join("t4-widen.cache").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_bypass_pooled_fixtures_keep_and_cleanup_files() {
        for keep_files in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let mut argv = vec![
                "tier_workload",
                "--dir",
                root.path().to_str().unwrap(),
                "--scenario",
                "cold-bypass",
                "--no-direct-io",
            ];
            if keep_files {
                argv.push("--keep-files");
            }
            let args = Args::parse_from(argv);
            let mut config = WorkloadConfig::from_args(&args);
            assert!(!config.smoke);
            config.bypass_warmup_reads = 10;
            config.bypass_reads = 25;
            config.bypass_workers = 4;
            config.helper_memory_mib = 8;
            config.helper_disk_mib = 16;

            let runner = WorkloadRunner::new(&config, ScenarioFilter::ColdBypass);
            let result = runner.run_cold_point_bypass().await.unwrap();
            assert_eq!(result.name, "cold_point_4k_bypass");
            assert_eq!(result.ops, config.bypass_reads);
            assert_eq!(result.source_gets, config.bypass_reads);
            assert_eq!(result.fetched_bytes, config.bypass_reads * POINT_BYTES);

            for slot in 0..BYPASS_POOLED_FIXTURES {
                let cache_path = root.path().join(format!("t4-bypass-{slot}.cache"));
                assert_eq!(
                    cache_path.exists(),
                    keep_files,
                    "unexpected cache file presence for slot {slot} (keep_files={keep_files})"
                );
            }
        }
    }

    #[test]
    fn worker_gate_propagates_setup_panic_without_deadlocking() {
        let gate = WorkerGate::new(4);
        let measured_ran = AtomicUsize::new(0);
        let panicked = std::thread::scope(|scope| {
            let mut workers = Vec::with_capacity(4);
            for worker_id in 0..4 {
                let gate = &gate;
                let measured_ran = &measured_ran;
                workers.push(
                    std::thread::Builder::new()
                        .spawn_scoped(scope, move || {
                            let done_guard = gate.done_guard();
                            let ready_guard = gate.ready_guard();
                            if worker_id == 1 {
                                panic!("simulated worker setup panic");
                            }
                            ready_guard.signal();
                            gate.wait_for_go();
                            if !gate.is_aborted() {
                                measured_ran.fetch_add(1, Ordering::Relaxed);
                            }
                            done_guard.signal();
                            gate.wait_for_shutdown();
                        })
                        .expect("spawning test worker should succeed"),
                );
            }

            gate.wait_all_ready();
            assert!(gate.is_aborted());
            gate.release_go();
            gate.wait_all_done();
            gate.release_shutdown();

            workers
                .into_iter()
                .map(|worker| worker.join())
                .filter(Result::is_err)
                .count()
        });
        assert_eq!(panicked, 1);
        assert_eq!(measured_ran.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_point_fixture_removes_cache_file_on_early_error() {
        let root = tempfile::tempdir().unwrap();
        let args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--scenario",
            "cold-bypass",
            "--smoke",
            "--no-direct-io",
        ]);
        let config = WorkloadConfig::from_args(&args);
        let objects = Arc::new(WorkloadRunner::build_objects(
            &config,
            ScenarioFilter::ColdBypass,
        ));
        let fixture = ColdPointFixture::open(&config, &objects, "t4-error.cache", Some(64 << 10))
            .await
            .unwrap();
        let cache_path = root.path().join("t4-error.cache");
        assert!(cache_path.exists());

        let result: Result<(), Error> =
            fixture.finish(&config, Err("simulated early benchmark error".into()));
        let error = result.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("simulated early benchmark error")
        );
        assert!(!cache_path.exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_point_fixture_removes_cache_file_on_open_error() {
        let root = tempfile::tempdir().unwrap();
        let args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--scenario",
            "cold-bypass",
            "--smoke",
            "--no-direct-io",
        ]);
        let config = WorkloadConfig::from_args(&args);
        // Build objects without `vectors/embeddings.vortex` so builder.build() creates the cache
        // file on disk and objects.head() then fails inside ColdPointFixture::open().
        let objects = Arc::new(WorkloadRunner::build_objects(
            &config,
            ScenarioFilter::ColdTail,
        ));
        let err = ColdPointFixture::open(&config, &objects, "t4-open-err.cache", Some(64 << 10))
            .await
            .err()
            .expect("open without vectors/embeddings.vortex should fail");
        assert!(err.to_string().contains("embeddings.vortex"));
        assert!(!root.path().join("t4-open-err.cache").exists());
    }
}
