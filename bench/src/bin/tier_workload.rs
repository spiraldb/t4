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
//! - `compaction-churn`: disk-backed `T4Caching` configured with `with_log_file`,
//!   `with_max_log_bytes`, and `with_max_tracked_paths` under steady-state block eviction and
//!   path churn, verifying online persistence-log compaction (issue #142) and bounded metadata
//!   eviction (issue #164).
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum ScenarioFilter {
    All,
    SpilloverScan,
    ColdBypass,
    ColdTail,
    WarmRam,
    WarmContended,
    SimulatedNetwork,
    CompactionChurn,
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
    direct_io: bool,
    keep_page_cache: bool,
    keep_files: bool,
    spillover_ram_mib: u64,
    spillover_blocks: u64,
    spillover_file_blocks: u64,
    spillover_in_flight: usize,
    bypass_fixtures: usize,
    bypass_warmup_reads: u64,
    bypass_reads_per_fixture: u64,
    bypass_workers: usize,
    bypass_memory_mib: u64,
    bypass_disk_mib: u64,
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
    net_straggler_warmup_in_flight: usize,
    net_straggler_in_flight: usize,
    net_straggler_first_byte: Duration,
    net_straggler_extra_delay: Duration,
    net_straggler_every: NonZeroU64,
    compaction_memory_mib: u64,
    compaction_disk_blocks: u64,
    compaction_max_tracked_paths: usize,
    compaction_max_log_bytes: u64,
    compaction_warmup_files: u64,
    compaction_measured_files: u64,
    compaction_in_flight: usize,
}

impl WorkloadConfig {
    fn from_args(args: &Args) -> Self {
        let straggler_every = NonZeroU64::new(16).expect("non-zero straggler cadence");
        if args.smoke {
            Self {
                dirs: args.dir.clone(),
                direct_io: !args.no_direct_io,
                keep_page_cache: args.keep_page_cache,
                keep_files: args.keep_files,
                spillover_ram_mib: 8,
                spillover_blocks: 16,
                spillover_file_blocks: 4,
                spillover_in_flight: 8,
                bypass_fixtures: 2,
                bypass_warmup_reads: 8,
                bypass_reads_per_fixture: 32,
                bypass_workers: 4,
                bypass_memory_mib: 8,
                bypass_disk_mib: 16,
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
                net_straggler_warmup_in_flight: 4,
                net_straggler_in_flight: 4,
                net_straggler_first_byte: Duration::from_millis(8),
                net_straggler_extra_delay: Duration::from_millis(120),
                net_straggler_every: straggler_every,
                compaction_memory_mib: 4,
                compaction_disk_blocks: 16,
                compaction_max_tracked_paths: 16,
                compaction_max_log_bytes: 4 << 10,
                compaction_warmup_files: 32,
                compaction_measured_files: 128,
                compaction_in_flight: 8,
            }
        } else {
            Self {
                dirs: args.dir.clone(),
                direct_io: !args.no_direct_io,
                keep_page_cache: args.keep_page_cache,
                keep_files: args.keep_files,
                spillover_ram_mib: 256,
                spillover_blocks: 4_096,
                spillover_file_blocks: 64,
                spillover_in_flight: 64,
                bypass_fixtures: 16,
                bypass_warmup_reads: 512,
                bypass_reads_per_fixture: 5_120,
                bypass_workers: 16,
                bypass_memory_mib: 8,
                bypass_disk_mib: 16,
                widen_warmup_reads: 256,
                widen_reads: 8_192,
                widen_in_flight: 32,
                helper_memory_mib: 64,
                helper_disk_mib: 128,
                tail_warmup_files: 256,
                tail_files: 8_192,
                tail_in_flight: 32,
                warm_blocks: 32,
                warm_4k_iters: 100_000,
                warm_1m_iters: 16_384,
                contended_fixtures: 16,
                contended_workers: 16,
                contended_warmup_iters_per_worker: 128,
                contended_4k_iters_per_worker: 2_560,
                contended_1m_iters_per_worker: 1_280,
                net_coalesce_readers: 64,
                net_coalesce_blocks: 64,
                net_coalesce_reads_per_reader: 4,
                net_coalesce_first_byte: Duration::from_millis(4),
                net_straggler_measured_reads: 128,
                net_straggler_warmup_in_flight: 32,
                net_straggler_in_flight: 8,
                net_straggler_first_byte: Duration::from_millis(2),
                net_straggler_extra_delay: Duration::from_millis(40),
                net_straggler_every: straggler_every,
                compaction_memory_mib: 16,
                compaction_disk_blocks: 64,
                compaction_max_tracked_paths: 64,
                compaction_max_log_bytes: 16 << 10,
                compaction_warmup_files: 192,
                compaction_measured_files: 1_536,
                compaction_in_flight: 32,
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

#[derive(Debug)]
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
    shutdown_ms: Option<f64>,
    durable_gb_per_s: Option<f64>,
    durable_cpu_seconds: Option<f64>,
    resident_paths: Option<u64>,
}

impl CaseResult {
    const CSV_HEADER: &str = "case,ops,asked_bytes,fetched_bytes,source_gets,elapsed_ms,gb_per_s,ops_per_s,p50_ns,p99_ns,max_ns,cpu_seconds,shutdown_ms,durable_gb_per_s,durable_cpu_seconds,resident_paths";

    #[allow(clippy::too_many_arguments)]
    fn from_latencies(
        name: &'static str,
        ops: u64,
        asked_bytes: u64,
        fetched_bytes: u64,
        source_gets: u64,
        elapsed: Duration,
        latencies: Vec<u64>,
        cpu_seconds: Option<f64>,
    ) -> Self {
        let samples = LatencySamples::from_unsorted(latencies);
        Self {
            name,
            ops,
            asked_bytes,
            fetched_bytes,
            source_gets,
            elapsed,
            p50_ns: samples.percentile(0.50),
            p99_ns: samples.percentile(0.99),
            max_ns: samples.percentile(1.00),
            cpu_seconds,
            shutdown_ms: None,
            durable_gb_per_s: None,
            durable_cpu_seconds: None,
            resident_paths: None,
        }
    }

    fn with_compaction_durability(
        mut self,
        durable_elapsed: Duration,
        shutdown: Duration,
        durable_cpu_seconds: Option<f64>,
        resident_paths: u64,
    ) -> Self {
        let durable_secs = durable_elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
        self.shutdown_ms = Some(shutdown.as_secs_f64() * 1e3);
        self.durable_gb_per_s = Some(self.asked_bytes as f64 / 1e9 / durable_secs);
        self.durable_cpu_seconds = durable_cpu_seconds;
        self.resident_paths = Some(resident_paths);
        self
    }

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
        let shutdown = self
            .shutdown_ms
            .map_or(String::new(), |ms| format!("{ms:.6}"));
        let durable_gb_per_s = self
            .durable_gb_per_s
            .map_or(String::new(), |gb_s| format!("{gb_s:.3}"));
        let durable_cpu = self
            .durable_cpu_seconds
            .map_or(String::new(), |seconds| format!("{seconds:.3}"));
        let resident = self
            .resident_paths
            .map_or(String::new(), |count| count.to_string());
        format!(
            "{},{},{},{},{},{:.3},{:.3},{:.1},{},{},{},{cpu},{shutdown},{durable_gb_per_s},{durable_cpu},{resident}",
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
        let extra_shutdown = self
            .shutdown_ms
            .map_or_else(String::new, |ms| format!(",\"shutdown_ms\":{ms:.6}"));
        let extra_durable_gb = self.durable_gb_per_s.map_or_else(String::new, |gb_s| {
            format!(",\"durable_gb_per_s\":{gb_s:.4}")
        });
        let extra_durable_cpu = self
            .durable_cpu_seconds
            .map_or_else(String::new, |seconds| {
                format!(",\"durable_cpu_seconds\":{seconds:.6}")
            });
        let extra_resident = self
            .resident_paths
            .map_or_else(String::new, |count| format!(",\"resident_paths\":{count}"));
        format!(
            "  {{\"case\":\"{}\",\"ops\":{},\"asked_bytes\":{},\"fetched_bytes\":{},\"source_gets\":{},\"elapsed_ms\":{:.3},\"gb_per_s\":{:.4},\"ops_per_s\":{:.2},\"p50_ns\":{},\"p99_ns\":{},\"max_ns\":{},\"cpu_seconds\":{cpu}{extra_shutdown}{extra_durable_gb}{extra_durable_cpu}{extra_resident}}}",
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
        let mut durability = String::new();
        if let Some(gb_s) = self.durable_gb_per_s {
            durability.push_str(&format!(" | durable {gb_s:.2} GB/s"));
        }
        if let Some(ms) = self.shutdown_ms {
            durability.push_str(&format!(", shutdown {ms:.2} ms"));
        }
        if let Some(resident) = self.resident_paths {
            durability.push_str(&format!(", resident {resident}"));
        }
        format!(
            "{:<34} {:>7.2} GB/s ({:>9.0} ops/s) in {:>7.1} ms | p50 {:>8} ns, p99 {:>8} ns | GETs {:>5}, fetched {:.2} MiB / asked {:.2} MiB{durability}",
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

#[derive(Clone, Copy)]
enum WorkerPhase {
    Ready,
    Done,
}

struct WorkerGateState {
    ready: usize,
    done: usize,
    go: bool,
    shutdown: bool,
}

/// Coordinates pinned worker threads across setup/warmup (`Ready`), simultaneous measurement start
/// (`go`), pre-shutdown measurement completion (`Done`), and post-sampling teardown (`shutdown`)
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

    fn phase_guard(&self, phase: WorkerPhase) -> PhaseGuard<'_> {
        PhaseGuard {
            gate: self,
            phase,
            signaled: false,
        }
    }

    fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    fn mark_aborted(&self) {
        self.aborted.store(true, Ordering::Release);
    }

    fn mark_phase(&self, phase: WorkerPhase) {
        let mut state = self.lock_state();
        match phase {
            WorkerPhase::Ready => state.ready += 1,
            WorkerPhase::Done => state.done += 1,
        }
        self.changed.notify_all();
    }

    fn wait_until(&self, ready: impl Fn(&WorkerGateState) -> bool) {
        let mut state = self.lock_state();
        while !ready(&state) {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn wait_all(&self, phase: WorkerPhase) {
        self.wait_until(|state| match phase {
            WorkerPhase::Ready => state.ready >= self.expected,
            WorkerPhase::Done => state.done >= self.expected,
        });
    }

    fn release(&self, update: impl FnOnce(&mut WorkerGateState)) {
        let mut state = self.lock_state();
        update(&mut state);
        self.changed.notify_all();
    }

    fn abort_and_release(&self) {
        self.mark_aborted();
        self.release(|state| {
            state.go = true;
            state.shutdown = true;
        });
    }
}

struct PhaseGuard<'a> {
    gate: &'a WorkerGate,
    phase: WorkerPhase,
    signaled: bool,
}

impl PhaseGuard<'_> {
    fn signal(mut self) {
        self.signaled = true;
        self.gate.mark_phase(self.phase);
    }
}

impl Drop for PhaseGuard<'_> {
    fn drop(&mut self) {
        if !self.signaled {
            self.gate.mark_aborted();
            self.gate.mark_phase(self.phase);
        }
    }
}

struct MeasuredRun {
    latencies: Vec<u64>,
    elapsed: Duration,
    moved: Option<HostCounters>,
    counts: RequestCounts,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SampleEnd {
    /// Sample elapsed time and host counters as soon as all workers finish measurement, before
    /// tearing down per-worker state (`Runtime` drop) and joining threads.
    BeforeTeardown,
    /// Sample elapsed time and host counters after joining workers and extending latencies,
    /// matching `warm_*_contended_*` baseline timing.
    AfterJoin,
}

struct CoordinatorGuard<'a> {
    gate: &'a WorkerGate,
    disarmed: bool,
}

impl Drop for CoordinatorGuard<'_> {
    fn drop(&mut self) {
        if !self.disarmed {
            self.gate.abort_and_release();
        }
    }
}

/// Runs a fixed pool of CPU-pinned OS worker threads through setup, synchronized measurement,
/// and teardown without deadlocking on spawn failure, errors, or coordinator/worker panics.
struct PinnedWorkers<'a> {
    case_name: &'static str,
    worker_count: usize,
    affinity: &'a CpuAffinity,
    sample_end: SampleEnd,
}

impl<'a> PinnedWorkers<'a> {
    fn new(
        case_name: &'static str,
        worker_count: usize,
        affinity: &'a CpuAffinity,
        sample_end: SampleEnd,
    ) -> Self {
        Self {
            case_name,
            worker_count,
            affinity,
            sample_end,
        }
    }

    fn run<S, Setup, AfterSetup, Measure>(
        &self,
        counter: &RequestCounter,
        probe: &HostProbe,
        total_ops: usize,
        setup: Setup,
        after_setup: AfterSetup,
        measure: Measure,
    ) -> Result<MeasuredRun, Error>
    where
        Setup: Fn(usize, &WorkerGate) -> Result<S, Error> + Sync,
        AfterSetup: FnOnce() -> Result<(), Error>,
        Measure: Fn(usize, &mut S, &mut Vec<u64>, &WorkerGate) -> Result<(), Error> + Sync,
    {
        let gate = WorkerGate::new(self.worker_count);
        let per_worker_capacity = if self.worker_count == 0 {
            0
        } else {
            total_ops.div_ceil(self.worker_count)
        };
        let setup = &setup;
        let measure = &measure;
        let sample_end = self.sample_end;

        std::thread::scope(|scope| -> Result<_, Error> {
            // Declared before spawning so it drops *before* `scope` joins worker threads if
            // `after_setup()` or any coordinator call panics.
            let mut coordinator_guard = CoordinatorGuard {
                gate: &gate,
                disarmed: false,
            };
            let mut workers = Vec::with_capacity(self.worker_count);
            for worker_id in 0..self.worker_count {
                let gate = &gate;
                let affinity = self.affinity;
                let spawned = std::thread::Builder::new().spawn_scoped(scope, move || {
                    // Create both unwind-safe guards up front (Done before Ready so Drop
                    // signals Ready then Done on setup panic) to guarantee waiters unblock.
                    let done_guard = gate.phase_guard(WorkerPhase::Done);
                    let ready_guard = gate.phase_guard(WorkerPhase::Ready);

                    let setup_result = affinity
                        .pin_current_thread(worker_id)
                        .and_then(|()| setup(worker_id, gate));
                    if setup_result.is_err() {
                        gate.mark_aborted();
                    }

                    let mut latencies = Vec::with_capacity(per_worker_capacity);
                    ready_guard.signal();
                    gate.wait_until(|state| state.go);

                    let mut state = match setup_result {
                        Ok(state) => state,
                        Err(error) => {
                            done_guard.signal();
                            return Err(error);
                        }
                    };
                    if !gate.is_aborted()
                        && let Err(error) = measure(worker_id, &mut state, &mut latencies, gate)
                    {
                        gate.mark_aborted();
                        done_guard.signal();
                        return Err(error);
                    }

                    done_guard.signal();
                    if sample_end == SampleEnd::BeforeTeardown {
                        gate.wait_until(|state| state.shutdown);
                    }
                    drop(state);
                    Ok(latencies)
                });
                match spawned {
                    Ok(worker) => workers.push(worker),
                    Err(error) => {
                        coordinator_guard.disarmed = true;
                        gate.abort_and_release();
                        for worker in workers {
                            let _ = worker.join();
                        }
                        return Err(format!(
                            "{}: failed to spawn worker {worker_id}: {error}",
                            self.case_name
                        )
                        .into());
                    }
                }
            }

            gate.wait_all(WorkerPhase::Ready);
            let after_setup_error = if !gate.is_aborted() {
                match after_setup() {
                    Ok(()) => None,
                    Err(error) => {
                        gate.mark_aborted();
                        Some(error)
                    }
                }
            } else {
                None
            };

            let counts_before = counter.counts();
            let counters_before = probe.sample();
            let started = Instant::now();
            gate.release(|state| {
                state.go = true;
                if sample_end == SampleEnd::AfterJoin {
                    state.shutdown = true;
                }
            });

            let mut early_sample = None;
            if sample_end == SampleEnd::BeforeTeardown {
                gate.wait_all(WorkerPhase::Done);
                let elapsed = started.elapsed();
                let counts = counter.counts().since(&counts_before);
                let moved = probe
                    .sample()
                    .zip(counters_before)
                    .map(|(after, before)| after.since(&before));
                gate.release(|state| state.shutdown = true);
                early_sample = Some((elapsed, counts, moved));
            }
            coordinator_guard.disarmed = true;

            let mut latencies = Vec::with_capacity(total_ops);
            let mut first_error = None;
            for worker in workers {
                match worker.join() {
                    Ok(Ok(worker_latencies)) => latencies.extend(worker_latencies),
                    Ok(Err(error)) if first_error.is_none() => first_error = Some(error),
                    Ok(Err(_)) => {}
                    Err(_) if first_error.is_none() => {
                        first_error =
                            Some(format!("{}: worker thread panicked", self.case_name).into());
                    }
                    Err(_) => {}
                }
            }
            let (elapsed, counts, moved) = early_sample.unwrap_or_else(|| {
                let elapsed = started.elapsed();
                let counts = counter.counts().since(&counts_before);
                let moved = probe
                    .sample()
                    .zip(counters_before)
                    .map(|(after, before)| after.since(&before));
                (elapsed, counts, moved)
            });
            if let Some(error) = first_error {
                return Err(error);
            }
            if let Some(error) = after_setup_error {
                return Err(error);
            }

            Ok(MeasuredRun {
                latencies,
                elapsed,
                moved,
                counts,
            })
        })
    }
}

/// Owns a single-file benchmark fixture (`FileHandle` -> `T4Caching` -> backing cache files)
/// with deterministic teardown order and cleanup on open or measurement errors.
struct SingleFileFixture {
    cache_files: Vec<PathBuf>,
    counter: Arc<RequestCounter>,
    handle: Arc<FileHandle>,
    cache: T4Caching,
}

impl SingleFileFixture {
    async fn open_with(
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        path: &Path,
        cache_name: &str,
        memory_bytes: u64,
        disk_bytes: u64,
        bypass_below: Option<u64>,
    ) -> Result<Self, Error> {
        let cache_files = config.cache_files(cache_name);
        WorkloadConfig::remove_files(&cache_files)?;

        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));

        let mut builder = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(memory_bytes)
            .with_disk_file(&cache_files[0], disk_bytes)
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
        let meta = match objects.head(path).await {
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

    async fn open_cold_point(
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        cache_name: &str,
        memory_mib: u64,
        disk_mib: u64,
        bypass_below: Option<u64>,
    ) -> Result<Self, Error> {
        let path = Path::from("vectors/embeddings.vortex");
        Self::open_with(
            config,
            objects,
            &path,
            cache_name,
            memory_mib << 20,
            disk_mib << 20,
            bypass_below,
        )
        .await
    }

    async fn open_warm_ram(
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        cache_name: &str,
    ) -> Result<Self, Error> {
        let path = Path::from("warm/hot.vortex");
        let memory_bytes = (config.warm_blocks + 4).max(8) * BLOCK_BYTES;
        let fixture = Self::open_with(
            config,
            objects,
            &path,
            cache_name,
            memory_bytes,
            memory_bytes,
            None,
        )
        .await?;

        for block in 0..config.warm_blocks {
            let start = block * BLOCK_BYTES;
            let warmed = async {
                let bytes = fixture
                    .handle
                    .read(start..start + BLOCK_BYTES, None)
                    .await?;
                WorkloadRunner::assert_aligned(&bytes, start, BLOCK_BYTES)
            }
            .await;
            if let Err(error) = warmed {
                let _ = fixture.close(config);
                return Err(error);
            }
        }

        Ok(fixture)
    }

    fn handle(&self) -> &Arc<FileHandle> {
        &self.handle
    }

    fn counter(&self) -> &Arc<RequestCounter> {
        &self.counter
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

    fn close_all(fixtures: Vec<Self>, config: &WorkloadConfig) -> Result<(), Error> {
        let mut first_error = None;
        for fixture in fixtures {
            if let Err(error) = fixture.close(config)
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn finish_all<T>(
        fixtures: Vec<Self>,
        config: &WorkloadConfig,
        result: Result<T, Error>,
    ) -> Result<T, Error> {
        let close_result = Self::close_all(fixtures, config);
        match (result, close_result) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    async fn open_many<F, Fut>(
        count: usize,
        config: &WorkloadConfig,
        mut open_one: F,
    ) -> Result<Vec<Self>, Error>
    where
        F: FnMut(usize) -> Fut,
        Fut: std::future::Future<Output = Result<Self, Error>>,
    {
        let mut fixtures = Vec::with_capacity(count);
        for index in 0..count {
            match open_one(index).await {
                Ok(fixture) => fixtures.push(fixture),
                Err(error) => {
                    let _ = Self::close_all(fixtures, config);
                    return Err(error);
                }
            }
        }
        Ok(fixtures)
    }
}

struct CompactionChurnBatchSample {
    measured_total: u64,
    expected_bytes: u64,
    counts_before: RequestCounts,
    started: Instant,
    batch_elapsed: Duration,
    batch_moved: Option<HostCounters>,
    latencies: Vec<u64>,
    probe: HostProbe,
    counters_before: Option<HostCounters>,
}

struct CompactionChurnFixture {
    cache_files: Vec<PathBuf>,
    log_file: PathBuf,
    // Keep the initial log file descriptor open until `verify_compacted_log` completes so the OS
    // cannot recycle the initial unlinked inode number across multiple online compactions.
    initial_log_file: std::fs::File,
    #[cfg(unix)]
    initial_log_ino: u64,
    counter: Arc<RequestCounter>,
    cache: T4Caching,
}

impl CompactionChurnFixture {
    fn log_path_for(first_cache_file: &FsPath) -> PathBuf {
        let mut path = first_cache_file.as_os_str().to_owned();
        path.push(".log");
        PathBuf::from(path)
    }

    fn log_tmp_path(log_file: &FsPath) -> PathBuf {
        let mut path = log_file.as_os_str().to_owned();
        path.push(".tmp");
        PathBuf::from(path)
    }

    fn cleanup_paths(cache_files: &[PathBuf], log_file: &FsPath) -> Vec<PathBuf> {
        let mut files = Vec::with_capacity(cache_files.len() + 2);
        files.extend(cache_files.iter().cloned());
        files.push(log_file.to_path_buf());
        files.push(Self::log_tmp_path(log_file));
        files
    }

    fn build_cache(
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        cache_files: &[PathBuf],
        log_file: &FsPath,
        admit: Admit,
    ) -> Result<(T4Caching, Arc<RequestCounter>), Error> {
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));

        let per_drive_bytes = config
            .compaction_disk_blocks
            .div_ceil(cache_files.len() as u64)
            .max(1)
            * BLOCK_BYTES;
        let mut builder = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(config.compaction_memory_mib << 20)
            .with_log_file(log_file)
            .with_max_log_bytes(config.compaction_max_log_bytes)
            .with_max_tracked_paths(config.compaction_max_tracked_paths)
            .with_direct_io(config.direct_io)
            .with_placement_policy(move |sizes| FixedPlacementPolicy::new(sizes, admit));
        for file in cache_files {
            builder = builder.with_disk_file(file, per_drive_bytes);
        }
        let cache = builder.build()?;
        Ok((cache, counter))
    }

    fn open(config: &WorkloadConfig, objects: &Arc<SyntheticObjects>) -> Result<Self, Error> {
        let cache_files = config.cache_files("t4-compaction-churn.cache");
        let log_file = Self::log_path_for(&cache_files[0]);
        let all_files = Self::cleanup_paths(&cache_files, &log_file);
        WorkloadConfig::remove_files(&all_files)?;

        let (cache, counter) =
            match Self::build_cache(config, objects, &cache_files, &log_file, Admit::Disk) {
                Ok(built) => built,
                Err(error) => {
                    let _ = config.finish_files(&all_files);
                    return Err(error);
                }
            };
        let initial_log_file = match std::fs::File::open(&log_file) {
            Ok(file) => file,
            Err(error) => {
                drop(cache);
                let _ = config.finish_files(&all_files);
                return Err(format!(
                    "compaction_path_churn failed to open initial log {}: {error}",
                    log_file.display()
                )
                .into());
            }
        };
        let initial_meta = match initial_log_file.metadata() {
            Ok(meta) if meta.len() > 0 => meta,
            Ok(_) => {
                drop(initial_log_file);
                drop(cache);
                let _ = config.finish_files(&all_files);
                return Err("compaction_path_churn initial log base was empty".into());
            }
            Err(error) => {
                drop(initial_log_file);
                drop(cache);
                let _ = config.finish_files(&all_files);
                return Err(format!(
                    "compaction_path_churn failed to stat initial log {}: {error}",
                    log_file.display()
                )
                .into());
            }
        };
        #[cfg(unix)]
        let initial_log_ino = {
            use std::os::unix::fs::MetadataExt;
            initial_meta.ino()
        };

        Ok(Self {
            cache_files,
            log_file,
            initial_log_file,
            #[cfg(unix)]
            initial_log_ino,
            counter,
            cache,
        })
    }

    fn cache(&self) -> &T4Caching {
        &self.cache
    }

    fn counter(&self) -> &Arc<RequestCounter> {
        &self.counter
    }

    fn min_resident_paths(config: &WorkloadConfig) -> usize {
        let capacity = usize::try_from(config.compaction_disk_blocks)
            .unwrap_or(usize::MAX)
            .min(config.compaction_max_tracked_paths);
        (capacity / 2).max(1)
    }

    /// Cleanly shuts down the cache (timing the durable drain and propagating any persistence or
    /// online-compaction error that `Drop` would ignore), verifies atomic log compaction and
    /// bounded admission residency + warm disk replay with zero remote requests, and cleans up
    /// cache/log files unless `--keep-files` is active.
    async fn finish_and_verify_log(
        self,
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        warm_probe_paths: &[Path],
        uncompacted_floor_bytes: u64,
        result: Result<CompactionChurnBatchSample, Error>,
    ) -> Result<Vec<CaseResult>, Error> {
        let Self {
            cache_files,
            log_file,
            initial_log_file,
            #[cfg(unix)]
            initial_log_ino,
            counter,
            cache,
        } = self;
        let log_tmp = Self::log_tmp_path(&log_file);
        let cleanup_files = Self::cleanup_paths(&cache_files, &log_file);
        let shutdown_started = Instant::now();
        let shutdown_result = cache.shutdown().await;
        let shutdown_elapsed = shutdown_started.elapsed();
        let (durable_elapsed, durable_moved) = match &result {
            Ok(sample) => (
                Some(sample.started.elapsed()),
                sample
                    .probe
                    .sample()
                    .zip(sample.counters_before.as_ref())
                    .map(|(after, before)| after.since(before)),
            ),
            Err(_) => (None, None),
        };
        let oldest_known_size = match warm_probe_paths.first() {
            Some(oldest) if result.is_ok() && shutdown_result.is_ok() => {
                cache.known_size(oldest).await
            }
            _ => None,
        };
        let counts_after = counter.counts();
        drop(cache);

        let verify_result: Result<Vec<CaseResult>, Error> = async {
            let sample = result?;
            let durable_elapsed = durable_elapsed.expect("durable_elapsed recorded for Ok sample");
            shutdown_result.map_err(|error| -> Error {
                format!(
                    "compaction_path_churn cache shutdown reported persistence failure: {error}"
                )
                .into()
            })?;
            let counts = counts_after.since(&sample.counts_before);
            if counts.heads() != config.compaction_measured_files
                || counts.gets() != config.compaction_measured_files
            {
                return Err(format!(
                    "compaction_path_churn expected {} HEADs and {} GETs, got {} HEADs and {} GETs",
                    config.compaction_measured_files,
                    config.compaction_measured_files,
                    counts.heads(),
                    counts.gets()
                )
                .into());
            }
            if counts.get_bytes() != sample.expected_bytes {
                return Err(format!(
                    "compaction_path_churn expected {} fetched bytes, got {}",
                    sample.expected_bytes,
                    counts.get_bytes()
                )
                .into());
            }
            // Verify the oldest path (`paths[0]`) was already evicted from live `PathTable` during
            // steady-state churn; post-shutdown replay separately verifies it stays evicted and
            // requires 1 HEAD + 1 GET to re-enter without adding an extra pre-shutdown admission.
            if let (Some(oldest), Some(stale_size)) =
                (warm_probe_paths.first(), oldest_known_size)
            {
                return Err(format!(
                    "compaction_path_churn expected oldest path {oldest} to be evicted from PathTable, got known_size={stale_size}"
                )
                .into());
            }
            Self::verify_compacted_log(
                &log_file,
                &log_tmp,
                uncompacted_floor_bytes,
                #[cfg(unix)]
                initial_log_ino,
            )?;
            drop(initial_log_file);
            let resident_paths = Self::verify_warm_disk_replay(
                config,
                objects,
                &cache_files,
                &log_file,
                warm_probe_paths,
                Self::min_resident_paths(config),
                true,
            )
            .await?;
            Ok(vec![
                CaseResult::from_latencies(
                    "compaction_path_churn",
                    sample.measured_total,
                    sample.expected_bytes,
                    counts.get_bytes(),
                    counts.gets(),
                    sample.batch_elapsed,
                    sample.latencies,
                    WorkloadRunner::cpu_seconds(sample.batch_moved.as_ref()),
                )
                .with_compaction_durability(
                    durable_elapsed,
                    shutdown_elapsed,
                    WorkloadRunner::cpu_seconds(durable_moved.as_ref()),
                    resident_paths as u64,
                ),
            ])
        }
        .await;
        let close_result = config.finish_files(&cleanup_files);
        verify_result.and_then(|value| close_result.map(|()| value))
    }

    fn verify_compacted_log(
        log_file: &FsPath,
        log_tmp: &FsPath,
        uncompacted_floor_bytes: u64,
        #[cfg(unix)] initial_log_ino: u64,
    ) -> Result<(), Error> {
        if log_tmp.exists() {
            return Err(format!(
                "compaction_path_churn left unexpected temporary log file {}",
                log_tmp.display()
            )
            .into());
        }
        let final_meta = std::fs::metadata(log_file).map_err(|error| {
            format!(
                "compaction_path_churn failed to stat log {}: {error}",
                log_file.display()
            )
        })?;
        let final_len = final_meta.len();
        if final_len == 0 {
            return Err("compaction_path_churn ended with an empty persistence log".into());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if final_meta.ino() == initial_log_ino {
                return Err(
                    "compaction_path_churn persistence log inode did not rotate; online compaction never renamed a compacted base"
                        .into(),
                );
            }
        }
        if final_len >= uncompacted_floor_bytes {
            return Err(format!(
                "compaction_path_churn expected online compaction to keep log under {uncompacted_floor_bytes} bytes, got {final_len} bytes"
            )
            .into());
        }
        Ok(())
    }

    async fn verify_warm_disk_replay(
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        cache_files: &[PathBuf],
        log_file: &FsPath,
        paths: &[Path],
        min_resident_paths: usize,
        verify_oldest_evicted: bool,
    ) -> Result<usize, Error> {
        let (reopened, counter) =
            Self::build_cache(config, objects, cache_files, log_file, Admit::Disk)?;
        let check_result: Result<usize, Error> = async {
            let mut resident_paths: Vec<&Path> = Vec::new();
            for path in paths {
                let known = reopened.known_size(path).await;
                if known == Some(BLOCK_BYTES) {
                    resident_paths.push(path);
                } else if let Some(unexpected) = known {
                    return Err(format!(
                        "compaction_path_churn warm replay expected known_size({path}) == Some({BLOCK_BYTES}), got Some({unexpected})"
                    )
                    .into());
                }
            }
            if resident_paths.len() < min_resident_paths {
                return Err(format!(
                    "compaction_path_churn warm replay expected at least {min_resident_paths} disk-resident paths out of {} candidate paths, found {}",
                    paths.len(),
                    resident_paths.len()
                )
                .into());
            }
            let probe_targets: Vec<&Path> = match resident_paths.as_slice() {
                [only] => vec![*only],
                [first, .., last] => vec![*first, *last],
                [] => unreachable!("checked resident_paths.len() >= min_resident_paths >= 1"),
            };
            let range = 0..POINT_BYTES;
            for probe_path in probe_targets {
                let bytes = reopened.get_range(probe_path, range.clone()).await?;
                WorkloadRunner::verify_block(objects, probe_path, range.clone(), &bytes)?;
            }
            let counts = counter.counts();
            if counts.gets() != 0 {
                return Err(format!(
                    "compaction_path_churn warm replay expected 0 source GETs for disk-resident paths, got {}",
                    counts.gets()
                )
                .into());
            }
            if verify_oldest_evicted && let Some(oldest) = paths.first() {
                if let Some(stale_size) = reopened.known_size(oldest).await {
                    return Err(format!(
                        "compaction_path_churn warm replay expected oldest path {oldest} to stay evicted, got known_size={stale_size}"
                    )
                    .into());
                }
                let oldest_before = counter.counts();
                let oldest_bytes = reopened.get_range(oldest, range.clone()).await?;
                WorkloadRunner::verify_block(objects, oldest, range, &oldest_bytes)?;
                let oldest_counts = counter.counts().since(&oldest_before);
                if oldest_counts.heads() != 1 || oldest_counts.gets() != 1 {
                    return Err(format!(
                        "compaction_path_churn warm replay expected oldest path eviction probe to issue 1 HEAD and 1 GET, got {} HEADs and {} GETs",
                        oldest_counts.heads(),
                        oldest_counts.gets()
                    )
                    .into());
                }
            }
            Ok(resident_paths.len())
        }
        .await;
        let shutdown_result = reopened.shutdown().await;
        drop(reopened);
        let resident_count = check_result?;
        shutdown_result.map_err(|error| -> Error {
            format!("compaction_path_churn warm-reopened cache shutdown failed: {error}").into()
        })?;
        Ok(resident_count)
    }
}

struct WorkloadRunner<'a> {
    config: &'a WorkloadConfig,
    objects: Arc<SyntheticObjects>,
}

impl<'a> WorkloadRunner<'a> {
    const TAIL_FILE_SIZE: u64 = 4 * BLOCK_BYTES;
    const NET_STRAGGLER_MAX_AMPLIFICATION_PCT: u64 = 35;

    async fn drain_workers<T>(
        workers: Vec<tokio::task::JoinHandle<Result<T, Error>>>,
    ) -> Result<Vec<T>, Error> {
        let mut outputs = Vec::with_capacity(workers.len());
        let mut first_error: Option<Error> = None;
        // Drain every spawned worker task before returning so no sibling still holds a cache or
        // file handle while fixture teardown shuts down and cleans up cache/log files.
        for worker in workers {
            match worker.await {
                Ok(Ok(value)) => {
                    if first_error.is_none() {
                        outputs.push(value);
                    }
                }
                Ok(Err(error)) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
                Err(join_error) => {
                    if first_error.is_none() {
                        first_error = Some(join_error.into());
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(outputs),
        }
    }

    async fn run_indexed_batch<F, Fut>(
        range: Range<usize>,
        in_flight: usize,
        op: F,
    ) -> Result<Vec<u64>, Error>
    where
        F: Fn(usize) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<u64, Error>> + Send + 'static,
    {
        let next = Arc::new(AtomicUsize::new(range.start));
        let end = range.end;
        let op = Arc::new(op);
        let workers: Vec<_> = (0..in_flight)
            .map(|_| {
                let (next, op) = (Arc::clone(&next), Arc::clone(&op));
                tokio::spawn(async move {
                    let mut latencies = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        if index >= end {
                            return Ok::<_, Error>(latencies);
                        }
                        latencies.push(op(index).await?);
                    }
                })
            })
            .collect();
        let chunks = Self::drain_workers(workers).await?;
        let mut latencies = Vec::with_capacity(end.saturating_sub(range.start));
        for chunk in chunks {
            latencies.extend(chunk);
        }
        Ok(latencies)
    }

    fn verify_straggler_amplification(
        measured_reads: u64,
        counts: RequestCounts,
    ) -> Result<(), Error> {
        let max_extra_gets =
            measured_reads.saturating_mul(Self::NET_STRAGGLER_MAX_AMPLIFICATION_PCT) / 100;
        let max_allowed_gets = measured_reads + max_extra_gets;
        if counts.gets() <= measured_reads || counts.gets() > max_allowed_gets {
            return Err(format!(
                "net_straggler_raced expected source GETs in {}..={max_allowed_gets} \
                 (measured_reads={measured_reads}, max duplicate amplification {}%), got {}",
                measured_reads + 1,
                Self::NET_STRAGGLER_MAX_AMPLIFICATION_PCT,
                counts.gets()
            )
            .into());
        }
        let expected_bytes = counts.gets() * BLOCK_BYTES;
        if counts.get_bytes() != expected_bytes {
            return Err(format!(
                "net_straggler_raced expected {expected_bytes} fetched bytes for {} GETs, got {}",
                counts.gets(),
                counts.get_bytes()
            )
            .into());
        }
        Ok(())
    }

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

    fn compaction_churn_paths(config: &WorkloadConfig) -> Vec<Path> {
        let total_files = config.compaction_warmup_files + config.compaction_measured_files;
        (0..total_files)
            .map(|index| Path::from(format!("compaction/churn/{index:064x}.vortex")))
            .collect()
    }

    fn build_objects(config: &WorkloadConfig, scenario: ScenarioFilter) -> SyntheticObjects {
        let mut entries = Vec::new();
        if scenario.includes(ScenarioFilter::SpilloverScan) {
            entries.extend(Self::spillover_paths(config));
        }
        if scenario.includes(ScenarioFilter::ColdBypass) {
            let max_blocks = (config.bypass_warmup_reads + config.bypass_reads_per_fixture)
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
        if scenario.includes(ScenarioFilter::CompactionChurn) {
            entries.extend(
                Self::compaction_churn_paths(config)
                    .into_iter()
                    .map(|path| (path, BLOCK_BYTES)),
            );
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
        if let Some(expected) = objects.pattern_slice(path, range.clone()) {
            return Self::compare_block_bytes(path, bytes.as_ref(), expected);
        }
        let expected = objects.bytes(path, range);
        Self::compare_block_bytes(path, bytes.as_ref(), expected.as_ref())
    }

    fn compare_block_bytes(path: &Path, actual: &[u8], expected: &[u8]) -> Result<(), Error> {
        if actual.len() <= 8192 {
            if actual != expected {
                return Err(format!("{path}: byte content mismatch").into());
            }
            return Ok(());
        }
        let check = actual.len();
        for at in [0, check / 2, check - 64] {
            if actual[at..at + 64] != expected[at..at + 64] {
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
        let measured: Result<Vec<CaseResult>, Error> = async {
            let mut results = Vec::with_capacity(2);
            let total = usize::try_from(self.config.spillover_blocks)?;
            let file_blocks = usize::try_from(self.config.spillover_file_blocks)?;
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
                let batch_handles = Arc::clone(&handles);
                let batch_objects = Arc::clone(&objects);
                let latencies = Self::run_indexed_batch(
                    0..total,
                    self.config.spillover_in_flight,
                    move |block| {
                        let handles = Arc::clone(&batch_handles);
                        let objects = Arc::clone(&batch_objects);
                        async move {
                            let handle = &handles[block / file_blocks];
                            let start = (block % file_blocks) as u64 * BLOCK_BYTES;
                            let range = start..start + BLOCK_BYTES;
                            let op_start = Instant::now();
                            let bytes = handle.read(range.clone(), None).await?;
                            let latency_ns =
                                u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                            Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                            Ok(latency_ns)
                        }
                    },
                )
                .await?;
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

                results.push(CaseResult::from_latencies(
                    name,
                    self.config.spillover_blocks,
                    self.config.spillover_blocks * BLOCK_BYTES,
                    counts.get_bytes(),
                    counts.gets(),
                    elapsed,
                    latencies,
                    Self::cpu_seconds(moved.as_ref()),
                ));
            }
            Ok(results)
        }
        .await;

        drop(handles);
        drop(cache);
        let close_result = self.config.finish_files(&cache_files);
        match (measured, close_result) {
            (Ok(results), Ok(())) => Ok(results),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    async fn run_point_batch(
        handle: &Arc<FileHandle>,
        objects: &Arc<SyntheticObjects>,
        block_indices: Range<usize>,
        in_flight: usize,
    ) -> Result<Vec<u64>, Error> {
        let handle = Arc::clone(handle);
        let objects = Arc::clone(objects);
        Self::run_indexed_batch(block_indices, in_flight, move |block| {
            let handle = Arc::clone(&handle);
            let objects = Arc::clone(&objects);
            async move {
                let start = block as u64 * BLOCK_BYTES + UNALIGNED_OFFSET;
                let range = start..start + POINT_BYTES;
                let op_start = Instant::now();
                let bytes = handle.read(range.clone(), None).await?;
                let latency_ns = u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                Ok(latency_ns)
            }
        })
        .await
    }

    async fn run_cold_bypass(&self) -> Result<Vec<CaseResult>, Error> {
        Ok(vec![
            self.run_cold_point_bypass().await?,
            self.run_cold_point_widen().await?,
        ])
    }

    async fn run_cold_point_bypass(&self) -> Result<CaseResult, Error> {
        // Keep all bypass fixtures live simultaneously so mimalloc assigns distinct physical pages
        // (and CMN-700 HN-F home-node slices on Graviton4) across each fixture's T4Caching and
        // RequestCounter instead of letting 16 pinned workers contend on one unlucky slice.
        let fixtures = SingleFileFixture::open_many(
            self.config.bypass_fixtures,
            self.config,
            |index| async move {
                SingleFileFixture::open_cold_point(
                    self.config,
                    &self.objects,
                    &format!("t4-bypass-{index}.cache"),
                    self.config.bypass_memory_mib,
                    self.config.bypass_disk_mib,
                    Some(64 << 10),
                )
                .await
            },
        )
        .await?;

        let measured = self.measure_cold_point_bypass_fixtures(&fixtures).await;
        SingleFileFixture::finish_all(fixtures, self.config, measured)
    }

    async fn measure_cold_point_bypass_fixtures(
        &self,
        fixtures: &[SingleFileFixture],
    ) -> Result<CaseResult, Error> {
        let probe = HostProbe::new(&[])?;
        let warmup_reads = self.config.bypass_warmup_reads;
        let reads_per_fixture = self.config.bypass_reads_per_fixture;
        let asked_per_fixture = reads_per_fixture * POINT_BYTES;
        let total_reads = fixtures.len() as u64 * reads_per_fixture;
        let total_bypassed = warmup_reads + reads_per_fixture;
        let probe_blocks = [0, warmup_reads + reads_per_fixture / 2, total_bypassed - 1];

        let mut all_latencies = Vec::with_capacity(usize::try_from(total_reads)?);
        let mut total_elapsed = Duration::ZERO;
        let mut total_gets = 0u64;
        let mut total_fetched_bytes = 0u64;
        let mut cpu_seconds_sum = 0.0_f64;
        let mut cpu_seconds_valid = !fixtures.is_empty();

        for fixture in fixtures {
            let run = self.run_pinned_point_bypass(fixture.handle(), fixture.counter(), &probe)?;

            if run.counts.gets() != reads_per_fixture {
                return Err(format!(
                    "cold_bypass expected {reads_per_fixture} GETs, got {}",
                    run.counts.gets()
                )
                .into());
            }
            if run.counts.get_bytes() != asked_per_fixture {
                return Err(format!(
                    "cold_bypass expected exact {asked_per_fixture} fetched bytes, got {}",
                    run.counts.get_bytes()
                )
                .into());
            }
            // Verify zero RAM pollution across every bypassed block (warmup + measured).
            for block in 0..total_bypassed {
                let start = block * BLOCK_BYTES + UNALIGNED_OFFSET;
                if fixture
                    .handle()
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
            let probe_before = fixture.counter().counts();
            for block in probe_blocks {
                let start = block * BLOCK_BYTES + UNALIGNED_OFFSET;
                let range = start..start + POINT_BYTES;
                let bytes = fixture.handle().read(range.clone(), None).await?;
                Self::verify_block(
                    &self.objects,
                    &fixture.handle().meta().location,
                    range,
                    &bytes,
                )?;
            }
            let probe_counts = fixture.counter().counts().since(&probe_before);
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

            all_latencies.extend(run.latencies);
            total_elapsed += run.elapsed;
            total_gets += run.counts.gets();
            total_fetched_bytes += run.counts.get_bytes();
            match Self::cpu_seconds(run.moved.as_ref()) {
                Some(seconds) => cpu_seconds_sum += seconds,
                None => cpu_seconds_valid = false,
            }
        }

        Ok(CaseResult::from_latencies(
            "cold_point_4k_bypass",
            total_reads,
            total_reads * POINT_BYTES,
            total_fetched_bytes,
            total_gets,
            total_elapsed,
            all_latencies,
            cpu_seconds_valid.then_some(cpu_seconds_sum),
        ))
    }

    fn run_pinned_point_bypass(
        &self,
        handle: &Arc<FileHandle>,
        counter: &Arc<RequestCounter>,
        probe: &HostProbe,
    ) -> Result<MeasuredRun, Error> {
        let worker_count = self.config.bypass_workers;
        let warmup_reads = self.config.bypass_warmup_reads;
        let measured_reads = self.config.bypass_reads_per_fixture;
        let warmup = usize::try_from(warmup_reads)?;
        let measured = usize::try_from(measured_reads)?;
        let measured_end = warmup + measured;
        let affinity = CpuAffinity::from_process()?;
        let objects = &self.objects;
        let warmup_before = counter.counts();

        let read_block = |rt: &tokio::runtime::Runtime, block: usize| -> Result<u64, Error> {
            let start = block as u64 * BLOCK_BYTES + UNALIGNED_OFFSET;
            let range = start..start + POINT_BYTES;
            let op_start = Instant::now();
            let bytes = rt.block_on(handle.read(range.clone(), None))?;
            let elapsed_ns = u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
            Self::verify_block(objects, &handle.meta().location, range, &bytes)?;
            Ok(elapsed_ns)
        };

        // Run bypassed SyntheticObjects reads on deterministic pinned OS threads with per-thread
        // current-thread Tokio runtimes and disjoint strided block slices (avoiding both Tokio
        // multi-thread worker-sharing cliffs and shared work-stealing atomic contention).
        tokio::task::block_in_place(|| {
            PinnedWorkers::new(
                "cold_point_4k_bypass",
                worker_count,
                &affinity,
                SampleEnd::BeforeTeardown,
            )
            .run(
                counter,
                probe,
                measured,
                |worker_id, gate| {
                    let rt = tokio::runtime::Builder::new_current_thread().build()?;
                    let mut block = worker_id;
                    while block < warmup && !gate.is_aborted() {
                        read_block(&rt, block)?;
                        block += worker_count;
                    }
                    Ok(rt)
                },
                || {
                    let warmup_counts = counter.counts().since(&warmup_before);
                    let warmup_bytes = warmup_reads * POINT_BYTES;
                    if warmup_reads > 0
                        && (warmup_counts.gets() != warmup_reads
                            || warmup_counts.get_bytes() != warmup_bytes)
                    {
                        return Err(format!(
                            "cold_point_4k_bypass: warmup expected {warmup_reads} exact GETs ({warmup_bytes} bytes), \
                             got {} GETs ({} bytes)",
                            warmup_counts.gets(),
                            warmup_counts.get_bytes()
                        )
                        .into());
                    }
                    Ok(())
                },
                |worker_id, rt, latencies, gate| {
                    let mut block = warmup + worker_id;
                    while block < measured_end && !gate.is_aborted() {
                        latencies.push(read_block(rt, block)?);
                        block += worker_count;
                    }
                    Ok(())
                },
            )
        })
    }

    async fn run_cold_point_widen(&self) -> Result<CaseResult, Error> {
        let fixture = SingleFileFixture::open_cold_point(
            self.config,
            &self.objects,
            "t4-widen.cache",
            self.config.helper_memory_mib,
            self.config.helper_disk_mib,
            None,
        )
        .await?;
        let measured = self.measure_cold_point_widen(&fixture).await;
        fixture.finish(self.config, measured)
    }

    async fn measure_cold_point_widen(
        &self,
        fixture: &SingleFileFixture,
    ) -> Result<CaseResult, Error> {
        let warmup_reads = self.config.widen_warmup_reads;
        let measured_reads = self.config.widen_reads;
        let warmup = usize::try_from(warmup_reads)?;
        let measured = usize::try_from(measured_reads)?;

        // Warm past the empty RAM + disk fill phase so measured p50 reflects steady-state
        // widened admission instead of straddling the fill-to-eviction transition cliff.
        if warmup > 0 {
            let warmup_before = fixture.counter().counts();
            Self::run_point_batch(
                fixture.handle(),
                &self.objects,
                0..warmup,
                self.config.widen_in_flight,
            )
            .await?;
            let warmup_counts = fixture.counter().counts().since(&warmup_before);
            if warmup_counts.gets() != warmup_reads {
                return Err(format!(
                    "cold_point_4k_widen warmup expected {warmup_reads} GETs, got {}",
                    warmup_counts.gets()
                )
                .into());
            }
        }

        let probe = HostProbe::new(&[])?;
        let counts_before = fixture.counter().counts();
        let counters_before = probe.sample();
        let started = Instant::now();
        let latencies = Self::run_point_batch(
            fixture.handle(),
            &self.objects,
            warmup..warmup + measured,
            self.config.widen_in_flight,
        )
        .await?;
        let elapsed = started.elapsed();
        let counts = fixture.counter().counts().since(&counts_before);
        let moved = probe
            .sample()
            .zip(counters_before)
            .map(|(after, before)| after.since(&before));

        Ok(CaseResult::from_latencies(
            "cold_point_4k_widen",
            measured_reads,
            measured_reads * POINT_BYTES,
            counts.get_bytes(),
            counts.gets(),
            elapsed,
            latencies,
            Self::cpu_seconds(moved.as_ref()),
        ))
    }

    async fn run_tail_batch(
        handles: &Arc<Vec<FileHandle>>,
        objects: &Arc<SyntheticObjects>,
        range_indices: Range<usize>,
        in_flight: usize,
        tail_range: Range<u64>,
    ) -> Result<Vec<u64>, Error> {
        let handles = Arc::clone(handles);
        let objects = Arc::clone(objects);
        Self::run_indexed_batch(range_indices, in_flight, move |index| {
            let handles = Arc::clone(&handles);
            let objects = Arc::clone(&objects);
            let tail_range = tail_range.clone();
            async move {
                let handle = &handles[index];
                let op_start = Instant::now();
                let bytes = handle.read(tail_range.clone(), None).await?;
                let latency_ns = u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                Self::verify_block(&objects, &handle.meta().location, tail_range, &bytes)?;
                Ok(latency_ns)
            }
        })
        .await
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

        let measured: Result<Vec<CaseResult>, Error> = async {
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

            Ok(vec![CaseResult::from_latencies(
                "cold_tail_default_4k",
                self.config.tail_files,
                self.config.tail_files * POINT_BYTES,
                counts.get_bytes(),
                counts.gets(),
                elapsed,
                latencies,
                Self::cpu_seconds(moved.as_ref()),
            )])
        }
        .await;

        drop(handles);
        drop(cache);
        let close_result = self.config.finish_files(&cache_files);
        match (measured, close_result) {
            (Ok(results), Ok(())) => Ok(results),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    async fn run_warm_ram_reads(&self) -> Result<Vec<CaseResult>, Error> {
        let fixture =
            SingleFileFixture::open_warm_ram(self.config, &self.objects, "t4-warm.cache").await?;
        let measured = self.measure_warm_ram_cases(&fixture).await;
        fixture.finish(self.config, measured)
    }

    async fn measure_warm_ram_cases(
        &self,
        fixture: &SingleFileFixture,
    ) -> Result<Vec<CaseResult>, Error> {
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
            let counts_before = fixture.counter().counts();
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
                        .handle()
                        .try_read_memory(range.clone())
                        .ok_or_else(|| format!("{name}: unexpected RAM miss at {range:?}"))?
                } else {
                    fixture.handle().read(range.clone(), None).await?
                };
                latencies.push(u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX));
                Self::assert_aligned(&bytes, start, len)?;
                std::hint::black_box(bytes);
            }
            let elapsed = started.elapsed();
            let counts = fixture.counter().counts().since(&counts_before);
            let moved = probe
                .sample()
                .zip(counters_before)
                .map(|(after, before)| after.since(&before));

            if counts.gets() != 0 {
                return Err(format!("{name}: unexpected {} source GETs", counts.gets()).into());
            }

            results.push(CaseResult::from_latencies(
                name,
                iters,
                iters * len,
                counts.get_bytes(),
                counts.gets(),
                elapsed,
                latencies,
                Self::cpu_seconds(moved.as_ref()),
            ));
        }

        Ok(results)
    }

    async fn run_warm_contended_reads(&self) -> Result<Vec<CaseResult>, Error> {
        // Keep all fixtures live simultaneously so mimalloc assigns distinct heap/physical pages
        // (and CMN-700 SLC/HN-F home-node slices on Graviton4) across fixtures instead of reusing
        // one freed allocation.
        let fixtures = SingleFileFixture::open_many(
            self.config.contended_fixtures,
            self.config,
            |index| async move {
                SingleFileFixture::open_warm_ram(
                    self.config,
                    &self.objects,
                    &format!("t4-warm-contended-{index}.cache"),
                )
                .await
            },
        )
        .await?;

        let measured = self.measure_warm_contended_cases(&fixtures);
        SingleFileFixture::finish_all(fixtures, self.config, measured)
    }

    fn measure_warm_contended_cases(
        &self,
        fixtures: &[SingleFileFixture],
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
            let ops_per_fixture_usize = usize::try_from(ops_per_fixture)?;
            let total_ops = fixtures.len() as u64 * ops_per_fixture;
            let mut all_latencies = Vec::with_capacity(usize::try_from(total_ops)?);
            let mut total_elapsed = Duration::ZERO;
            let mut total_fetched_bytes = 0u64;
            let mut cpu_seconds_sum = 0.0_f64;
            let mut cpu_seconds_valid = !fixtures.is_empty();

            for fixture in fixtures {
                let warmup_before = fixture.counter().counts();
                let handle = fixture.handle();
                let read_one = |worker_id: usize, iter: u64| -> Result<u64, Error> {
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
                        handle
                            .try_read_memory(range.clone())
                            .ok_or_else(|| format!("{name}: unexpected RAM miss at {range:?}"))?
                    } else {
                        handle
                            .read(range.clone(), None)
                            .now_or_never()
                            .ok_or_else(|| {
                                format!("{name}: warm RAM read unexpectedly yielded at {range:?}")
                            })??
                    };
                    Self::assert_aligned(&bytes, start, len)?;
                    // Include Bytes drop (Arc::drop, CallerPins::release, ChunkTable::unpin)
                    // inside the timed span so pin/unpin contention shifts cannot distort p50 vs
                    // wall time.
                    drop(std::hint::black_box(bytes));
                    Ok(u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX))
                };

                // Dedicated OS threads pinned to deterministic allowed CPUs guarantee repeatable
                // multi-core atomic contention topology regardless of total host core count.
                let run = tokio::task::block_in_place(|| {
                    PinnedWorkers::new(name, worker_count, &affinity, SampleEnd::AfterJoin).run(
                        fixture.counter(),
                        &probe,
                        ops_per_fixture_usize,
                        |worker_id, _gate| {
                            for iter in 0..warmup_iters {
                                read_one(worker_id, iter)?;
                            }
                            Ok(())
                        },
                        || {
                            let warmup_counts = fixture.counter().counts().since(&warmup_before);
                            if warmup_counts.gets() != 0 {
                                return Err(format!(
                                    "{name}: warmup issued unexpected {} source GETs",
                                    warmup_counts.gets()
                                )
                                .into());
                            }
                            Ok(())
                        },
                        |worker_id, _state, latencies, _gate| {
                            for iter in 0..iters_per_worker {
                                latencies.push(read_one(worker_id, iter)?);
                            }
                            Ok(())
                        },
                    )
                })?;

                if run.counts.gets() != 0 {
                    return Err(
                        format!("{name}: unexpected {} source GETs", run.counts.gets()).into(),
                    );
                }
                total_fetched_bytes += run.counts.get_bytes();
                total_elapsed += run.elapsed;
                match Self::cpu_seconds(run.moved.as_ref()) {
                    Some(secs) => cpu_seconds_sum += secs,
                    None => cpu_seconds_valid = false,
                }
                all_latencies.extend(run.latencies);
            }

            results.push(CaseResult::from_latencies(
                name,
                total_ops,
                total_ops * len,
                total_fetched_bytes,
                0,
                total_elapsed,
                all_latencies,
                cpu_seconds_valid.then_some(cpu_seconds_sum),
            ));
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
        let measured: Result<CaseResult, Error> = async {
            let chunks = Self::drain_workers(workers).await?;
            let mut latencies = Vec::with_capacity(usize::try_from(total_ops)?);
            for chunk in chunks {
                latencies.extend(chunk);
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

            Ok(CaseResult::from_latencies(
                "net_coalesce_and_merge",
                total_ops,
                total_ops * BLOCK_BYTES,
                counts.get_bytes(),
                counts.gets(),
                elapsed,
                latencies,
                Self::cpu_seconds(moved.as_ref()),
            ))
        }
        .await;

        drop(handle);
        drop(cache);
        let close_result = self.config.finish_files(&cache_files);
        match (measured, close_result) {
            (Ok(result), Ok(())) => Ok(result),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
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

        let measured: Result<CaseResult, Error> = async {
            // Warm RaceStragglers with HEARD=64 GETs so it learns the p90 trigger before measuring.
            let warmup_total = usize::try_from(warmup_blocks)?;
            let warm_handle = Arc::clone(&handle);
            let warm_objects = Arc::clone(objects);
            Self::run_indexed_batch(
                0..warmup_total,
                self.config.net_straggler_warmup_in_flight,
                move |block| {
                    let handle = Arc::clone(&warm_handle);
                    let objects = Arc::clone(&warm_objects);
                    async move {
                        let start = block as u64 * BLOCK_BYTES;
                        let range = start..start + BLOCK_BYTES;
                        let bytes = handle
                            .read(range.clone(), Some(ReadIntent::Latency))
                            .await?;
                        Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                        Ok(0)
                    }
                },
            )
            .await?;

            let probe = HostProbe::new(&[])?;
            let counts_before = counter.counts();
            let counters_before = probe.sample();
            let started = Instant::now();
            let measured_total = usize::try_from(self.config.net_straggler_measured_reads)?;
            let batch_handle = Arc::clone(&handle);
            let batch_objects = Arc::clone(objects);
            let latencies = Self::run_indexed_batch(
                0..measured_total,
                self.config.net_straggler_in_flight,
                move |offset| {
                    let handle = Arc::clone(&batch_handle);
                    let objects = Arc::clone(&batch_objects);
                    async move {
                        let block = warmup_blocks + offset as u64;
                        let start = block * BLOCK_BYTES;
                        let range = start..start + BLOCK_BYTES;
                        let op_start = Instant::now();
                        let bytes = handle
                            .read(range.clone(), Some(ReadIntent::Latency))
                            .await?;
                        let latency_ns =
                            u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                        Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                        Ok(latency_ns)
                    }
                },
            )
            .await?;
            let elapsed = started.elapsed();
            let counts = counter.counts().since(&counts_before);
            let moved = probe
                .sample()
                .zip(counters_before)
                .map(|(after, before)| after.since(&before));

            Self::verify_straggler_amplification(self.config.net_straggler_measured_reads, counts)?;

            Ok(CaseResult::from_latencies(
                "net_straggler_raced",
                self.config.net_straggler_measured_reads,
                self.config.net_straggler_measured_reads * BLOCK_BYTES,
                counts.get_bytes(),
                counts.gets(),
                elapsed,
                latencies,
                Self::cpu_seconds(moved.as_ref()),
            ))
        }
        .await;

        drop(handle);
        drop(cache);
        let close_result = self.config.finish_files(&cache_files);
        match (measured, close_result) {
            (Ok(result), Ok(())) => Ok(result),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    async fn run_compaction_churn_batch(
        cache: &T4Caching,
        paths: &Arc<Vec<Path>>,
        objects: &Arc<SyntheticObjects>,
        range_indices: Range<usize>,
        in_flight: usize,
    ) -> Result<Vec<u64>, Error> {
        let cache = cache.clone();
        let paths = Arc::clone(paths);
        let objects = Arc::clone(objects);
        Self::run_indexed_batch(range_indices, in_flight, move |index| {
            let cache = cache.clone();
            let paths = Arc::clone(&paths);
            let objects = Arc::clone(&objects);
            async move {
                let path = &paths[index];
                let range = 0..BLOCK_BYTES;
                let op_start = Instant::now();
                let bytes = cache.get_range(path, range.clone()).await?;
                let latency_ns = u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                Self::verify_block(&objects, path, range, &bytes)?;
                Ok(latency_ns)
            }
        })
        .await
    }

    async fn run_compaction_path_churn(&self) -> Result<Vec<CaseResult>, Error> {
        let paths = Arc::new(Self::compaction_churn_paths(self.config));
        // An uncompacted log would store every distinct file's Path record (plus headers, Add,
        // and Free entries), so raw path bytes alone are a strict lower bound on uncompacted size.
        let uncompacted_floor_bytes: u64 =
            paths.iter().map(|path| path.as_ref().len() as u64).sum();
        let fixture = CompactionChurnFixture::open(self.config, &self.objects)?;
        let measured = self.measure_compaction_path_churn(&fixture, &paths).await;
        fixture
            .finish_and_verify_log(
                self.config,
                &self.objects,
                &paths,
                uncompacted_floor_bytes,
                measured,
            )
            .await
    }

    async fn measure_compaction_path_churn(
        &self,
        fixture: &CompactionChurnFixture,
        paths: &Arc<Vec<Path>>,
    ) -> Result<CompactionChurnBatchSample, Error> {
        let warmup_total = usize::try_from(self.config.compaction_warmup_files)?;
        let measured_total = usize::try_from(self.config.compaction_measured_files)?;
        let total = paths.len();

        // Warm past empty disk + tracked-path fill so measured reads run under steady-state
        // disk eviction, bounded PathTable/KnownFiles eviction, and online log compaction.
        if warmup_total > 0 {
            let warmup_before = fixture.counter().counts();
            Self::run_compaction_churn_batch(
                fixture.cache(),
                paths,
                &self.objects,
                0..warmup_total,
                self.config.compaction_in_flight,
            )
            .await?;
            let warmup_counts = fixture.counter().counts().since(&warmup_before);
            if warmup_counts.heads() != self.config.compaction_warmup_files
                || warmup_counts.gets() != self.config.compaction_warmup_files
            {
                return Err(format!(
                    "compaction_path_churn warmup expected {} HEADs and {} GETs, got {} HEADs and {} GETs",
                    self.config.compaction_warmup_files,
                    self.config.compaction_warmup_files,
                    warmup_counts.heads(),
                    warmup_counts.gets()
                )
                .into());
            }
        }

        let probe = HostProbe::new(&self.config.dirs)?;
        let counts_before = fixture.counter().counts();
        let counters_before = probe.sample();
        let started = Instant::now();
        let latencies = Self::run_compaction_churn_batch(
            fixture.cache(),
            paths,
            &self.objects,
            warmup_total..total,
            self.config.compaction_in_flight,
        )
        .await?;
        let batch_elapsed = started.elapsed();
        let batch_moved = probe
            .sample()
            .zip(counters_before.as_ref())
            .map(|(after, before)| after.since(before));
        let expected_bytes = self.config.compaction_measured_files * BLOCK_BYTES;

        Ok(CompactionChurnBatchSample {
            measured_total: u64::try_from(measured_total)?,
            expected_bytes,
            counts_before,
            started,
            batch_elapsed,
            batch_moved,
            latencies,
            probe,
            counters_before,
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
    if args.scenario.includes(ScenarioFilter::CompactionChurn) {
        results.extend(runner.run_compaction_path_churn().await?);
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
        assert_eq!(full_cfg.contended_fixtures, 16);
        assert_eq!(full_cfg.bypass_fixtures, 16);
        assert_eq!(full_cfg.bypass_workers, 16);
        assert_eq!(full_cfg.widen_in_flight, 32);
        assert!(full_cfg.bypass_warmup_reads > 0);
        assert_eq!(
            full_cfg.bypass_warmup_reads % full_cfg.bypass_workers as u64,
            0
        );
        assert_eq!(
            full_cfg.bypass_reads_per_fixture % full_cfg.bypass_workers as u64,
            0
        );
        assert!(full_cfg.widen_warmup_reads > 0);
        assert!(
            full_cfg.bypass_fixtures as u64 * full_cfg.bypass_reads_per_fixture
                > full_cfg.widen_reads
        );
        assert!(full_cfg.tail_warmup_files + full_cfg.tail_files < 10_000);

        let smoke_args = Args::parse_from(["tier_workload", "--dir", "/tmp/unused", "--smoke"]);
        let smoke_cfg = WorkloadConfig::from_args(&smoke_args);
        assert_eq!(smoke_cfg.bypass_fixtures, 2);
        assert_eq!(smoke_cfg.bypass_workers, 4);
        assert_eq!(smoke_cfg.widen_in_flight, 8);

        let objects = WorkloadRunner::build_objects(&full_cfg, ScenarioFilter::ColdBypass);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let meta = rt
            .block_on(objects.head(&Path::from("vectors/embeddings.vortex")))
            .unwrap();
        assert_eq!(
            meta.size,
            (full_cfg.bypass_warmup_reads + full_cfg.bypass_reads_per_fixture)
                .max(full_cfg.widen_warmup_reads + full_cfg.widen_reads)
                * BLOCK_BYTES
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
        let expected_bypass_ops = config.bypass_fixtures as u64 * config.bypass_reads_per_fixture;
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].name, "cold_point_4k_bypass");
        assert_eq!(results[0].ops, expected_bypass_ops);
        assert_eq!(results[0].source_gets, expected_bypass_ops);
        assert_eq!(results[0].fetched_bytes, expected_bypass_ops * POINT_BYTES);
        assert_eq!(results[1].name, "cold_point_4k_widen");
        assert_eq!(results[1].ops, config.widen_reads);
        for index in 0..config.bypass_fixtures {
            assert!(
                root.path()
                    .join(format!("t4-bypass-{index}.cache"))
                    .exists()
            );
        }
        assert!(root.path().join("t4-widen.cache").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_bypass_strided_workers_handle_non_divisible_counts() {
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
        let mut config = WorkloadConfig::from_args(&args);
        config.bypass_fixtures = 1;
        config.bypass_workers = 4;
        config.bypass_warmup_reads = 5;
        config.bypass_reads_per_fixture = 11;
        let runner = WorkloadRunner::new(&config, ScenarioFilter::ColdBypass);
        let result = runner.run_cold_point_bypass().await.unwrap();
        assert_eq!(result.ops, 11);
        assert_eq!(result.source_gets, 11);
        assert_eq!(result.fetched_bytes, 11 * POINT_BYTES);
    }

    #[test]
    fn pinned_workers_propagate_setup_panic_without_deadlocking() {
        let affinity = CpuAffinity::from_process().unwrap();
        let probe = HostProbe::new(&[]).unwrap();
        let counter = RequestCounter::default();
        let measured_ran = AtomicUsize::new(0);
        let after_setup_ran = AtomicBool::new(false);
        let err = PinnedWorkers::new("setup_panic_test", 4, &affinity, SampleEnd::BeforeTeardown)
            .run(
                &counter,
                &probe,
                0,
                |worker_id, _gate| {
                    if worker_id == 1 {
                        panic!("simulated worker setup panic");
                    }
                    Ok(())
                },
                || {
                    after_setup_ran.store(true, Ordering::Relaxed);
                    Ok(())
                },
                |_worker_id, _state, _latencies, _gate| {
                    measured_ran.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                },
            )
            .err()
            .expect("setup panic should return an error");
        assert!(err.to_string().contains("panicked"));
        assert!(!after_setup_ran.load(Ordering::Relaxed));
        assert_eq!(measured_ran.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn pinned_workers_propagate_after_setup_panic_without_deadlocking() {
        let affinity = CpuAffinity::from_process().unwrap();
        let probe = HostProbe::new(&[]).unwrap();
        let counter = RequestCounter::default();
        let measured_ran = AtomicUsize::new(0);
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = PinnedWorkers::new(
                "after_setup_panic_test",
                4,
                &affinity,
                SampleEnd::BeforeTeardown,
            )
            .run(
                &counter,
                &probe,
                0,
                |_worker_id, _gate| Ok(()),
                || -> Result<(), Error> {
                    panic!("simulated coordinator after_setup panic");
                },
                |_worker_id, _state, _latencies, _gate| {
                    measured_ran.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                },
            );
        }));
        assert!(unwind.is_err(), "after_setup panic should propagate");
        assert_eq!(measured_ran.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn single_file_fixture_removes_cache_file_on_early_error() {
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
        let fixture = SingleFileFixture::open_cold_point(
            &config,
            &objects,
            "t4-error.cache",
            config.bypass_memory_mib,
            config.bypass_disk_mib,
            Some(64 << 10),
        )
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
    async fn single_file_fixture_removes_cache_file_on_open_error() {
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
        // file on disk and objects.head() then fails inside SingleFileFixture::open_cold_point().
        let objects = Arc::new(WorkloadRunner::build_objects(
            &config,
            ScenarioFilter::ColdTail,
        ));
        let err = SingleFileFixture::open_cold_point(
            &config,
            &objects,
            "t4-open-err.cache",
            config.bypass_memory_mib,
            config.bypass_disk_mib,
            Some(64 << 10),
        )
        .await
        .err()
        .expect("open without vectors/embeddings.vortex should fail");
        assert!(err.to_string().contains("embeddings.vortex"));
        assert!(!root.path().join("t4-open-err.cache").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compaction_path_churn_exercises_online_compaction_and_bounded_paths() {
        let root = tempfile::tempdir().unwrap();
        let args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--scenario",
            "compaction-churn",
            "--smoke",
            "--no-direct-io",
        ]);
        let config = WorkloadConfig::from_args(&args);
        let runner = WorkloadRunner::new(&config, ScenarioFilter::CompactionChurn);
        let results = runner.run_compaction_path_churn().await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].name, "compaction_path_churn");
        assert_eq!(results[0].ops, config.compaction_measured_files);
        assert_eq!(results[0].source_gets, config.compaction_measured_files);
        assert_eq!(
            results[0].fetched_bytes,
            config.compaction_measured_files * BLOCK_BYTES
        );
        assert!(results[0].p50_ns > 0);
        assert!(results[0].p99_ns >= results[0].p50_ns);
        assert!(
            results[0].shutdown_ms.is_some_and(|ms| ms > 0.0),
            "compaction_path_churn must record positive durable shutdown drain time"
        );
        assert!(
            results[0]
                .durable_gb_per_s
                .is_some_and(|gb_s| gb_s > 0.0 && gb_s <= results[0].gb_per_s()),
            "compaction_path_churn must record positive durable_gb_per_s <= batch gb_per_s"
        );
        assert!(
            results[0]
                .resident_paths
                .is_some_and(|n| n >= CompactionChurnFixture::min_resident_paths(&config) as u64),
            "compaction_path_churn must record verified disk admission residency"
        );
        let json_row = results[0].json_object();
        assert!(json_row.contains("\"shutdown_ms\":"));
        assert!(json_row.contains("\"durable_gb_per_s\":"));
        assert!(json_row.contains("\"resident_paths\":"));
        // Verify `with_compaction_durability` computes `durable_gb_per_s` from the single
        // continuous wall-clock elapsed duration rather than `batch + shutdown`.
        let continuous = CaseResult::from_latencies(
            "compaction_path_churn",
            1,
            1_000_000_000,
            1_000_000_000,
            1,
            Duration::from_millis(100),
            vec![100_000_000],
            Some(0.1),
        )
        .with_compaction_durability(
            Duration::from_millis(250),
            Duration::from_millis(50),
            Some(0.25),
            4,
        );
        assert!((continuous.durable_gb_per_s.unwrap() - 4.0).abs() < 1e-9);
        assert!((continuous.shutdown_ms.unwrap() - 50.0).abs() < 1e-9);
        assert_eq!(continuous.durable_cpu_seconds, Some(0.25));
        // Without --keep-files, both cache and persistence log files are cleaned up.
        assert!(!root.path().join("t4-compaction-churn.cache").exists());
        assert!(!root.path().join("t4-compaction-churn.cache.log").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compaction_path_churn_respects_keep_files_and_cleans_up_on_error() {
        let root = tempfile::tempdir().unwrap();
        let args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--scenario",
            "compaction-churn",
            "--smoke",
            "--no-direct-io",
            "--keep-files",
        ]);
        let config = WorkloadConfig::from_args(&args);
        let runner = WorkloadRunner::new(&config, ScenarioFilter::CompactionChurn);
        let results = runner.run_compaction_path_churn().await.unwrap();
        assert_eq!(results.len(), 1);
        assert!(root.path().join("t4-compaction-churn.cache").exists());
        assert!(root.path().join("t4-compaction-churn.cache.log").exists());

        // Error path without --keep-files cleans up cache and log files.
        let err_root = tempfile::tempdir().unwrap();
        let err_args = Args::parse_from([
            "tier_workload",
            "--dir",
            err_root.path().to_str().unwrap(),
            "--scenario",
            "compaction-churn",
            "--smoke",
            "--no-direct-io",
        ]);
        let err_config = WorkloadConfig::from_args(&err_args);
        let objects = Arc::new(WorkloadRunner::build_objects(
            &err_config,
            ScenarioFilter::CompactionChurn,
        ));
        let fixture = CompactionChurnFixture::open(&err_config, &objects).unwrap();
        assert!(err_root.path().join("t4-compaction-churn.cache").exists());
        assert!(
            err_root
                .path()
                .join("t4-compaction-churn.cache.log")
                .exists()
        );
        let err = fixture
            .finish_and_verify_log(
                &err_config,
                &objects,
                &[],
                1024,
                Err("simulated compaction churn error".into()),
            )
            .await;
        assert!(
            err.unwrap_err()
                .to_string()
                .contains("simulated compaction churn error")
        );
        assert!(!err_root.path().join("t4-compaction-churn.cache").exists());
        assert!(
            !err_root
                .path()
                .join("t4-compaction-churn.cache.log")
                .exists()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compaction_path_churn_drains_sibling_workers_before_error_teardown() {
        let root = tempfile::tempdir().unwrap();
        let args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--scenario",
            "compaction-churn",
            "--smoke",
            "--no-direct-io",
        ]);
        let config = WorkloadConfig::from_args(&args);
        let valid_paths = WorkloadRunner::compaction_churn_paths(&config);
        let objects = Arc::new(WorkloadRunner::build_objects(
            &config,
            ScenarioFilter::CompactionChurn,
        ));
        let fixture = CompactionChurnFixture::open(&config, &objects).unwrap();

        // Index 0 fails immediately with NotFound while sibling tasks read 32 valid 1 MiB files.
        let mut batch_paths = Vec::with_capacity(33);
        batch_paths.push(Path::from("missing/compaction-churn-object"));
        batch_paths.extend(valid_paths.into_iter().take(32));
        let batch_paths = Arc::new(batch_paths);

        let batch_result = WorkloadRunner::run_compaction_churn_batch(
            fixture.cache(),
            &batch_paths,
            &objects,
            0..batch_paths.len(),
            4,
        )
        .await;
        assert!(batch_result.is_err());
        // Every active sibling task must have finished draining the remaining 32 valid files
        // before `run_compaction_churn_batch` returned the first error.
        assert_eq!(fixture.counter().counts().gets(), 32);

        let teardown = fixture
            .finish_and_verify_log(&config, &objects, &[], 1024, Err(batch_result.unwrap_err()))
            .await;
        assert!(teardown.is_err());
        assert!(!root.path().join("t4-compaction-churn.cache").exists());
        assert!(!root.path().join("t4-compaction-churn.cache.log").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compaction_path_churn_fails_when_online_compaction_errors() {
        let root = tempfile::tempdir().unwrap();
        let args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--scenario",
            "compaction-churn",
            "--smoke",
            "--no-direct-io",
        ]);
        let config = WorkloadConfig::from_args(&args);
        let runner = WorkloadRunner::new(&config, ScenarioFilter::CompactionChurn);
        let paths = Arc::new(WorkloadRunner::compaction_churn_paths(&config));
        let uncompacted_floor_bytes: u64 =
            paths.iter().map(|path| path.as_ref().len() as u64).sum();
        let fixture = CompactionChurnFixture::open(&config, &runner.objects).unwrap();

        // Place a directory at `<log>.tmp` so online compaction's temp-file open fails (even under
        // root / CAP_DAC_OVERRIDE and on non-Unix) while measured reads continue through remote.
        let log_tmp = root.path().join("t4-compaction-churn.cache.log.tmp");
        std::fs::create_dir(&log_tmp).unwrap();

        let measured = runner.measure_compaction_path_churn(&fixture, &paths).await;
        assert!(
            measured.is_ok(),
            "reads must fall back cleanly while compaction latches failure"
        );
        std::fs::remove_dir(&log_tmp).unwrap();

        let err = fixture
            .finish_and_verify_log(
                &config,
                &runner.objects,
                &paths,
                uncompacted_floor_bytes,
                measured,
            )
            .await
            .expect_err("compaction failure must fail finish_and_verify_log");
        assert!(
            err.to_string()
                .contains("cache shutdown reported persistence failure"),
            "expected explicit shutdown persistence failure, got: {err}"
        );
        assert!(!root.path().join("t4-compaction-churn.cache").exists());
        assert!(!root.path().join("t4-compaction-churn.cache.log").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verify_warm_disk_replay_enforces_residency_floor_and_rejects_empty_disk() {
        let root = tempfile::tempdir().unwrap();
        let args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--scenario",
            "compaction-churn",
            "--smoke",
            "--no-direct-io",
        ]);
        let config = WorkloadConfig::from_args(&args);
        let paths = WorkloadRunner::compaction_churn_paths(&config);
        let objects = Arc::new(WorkloadRunner::build_objects(
            &config,
            ScenarioFilter::CompactionChurn,
        ));
        let cache_files = config.cache_files("t4-warm-replay.cache");
        let log_file = CompactionChurnFixture::log_path_for(&cache_files[0]);

        // Populate compacted disk blocks from `paths[1..33]` while leaving `paths[0]` absent from
        // disk, simulating `PendingDisk` backpressure dropping a post-batch `paths[0]` admission.
        let (cache, _) = CompactionChurnFixture::build_cache(
            &config,
            &objects,
            &cache_files,
            &log_file,
            Admit::Disk,
        )
        .unwrap();
        for path in &paths[1..33] {
            let bytes = cache.get_range(path, 0..BLOCK_BYTES).await.unwrap();
            WorkloadRunner::verify_block(&objects, path, 0..BLOCK_BYTES, &bytes).unwrap();
        }
        cache.shutdown().await.unwrap();
        drop(cache);

        // `paths[0]` alone is not disk-resident, so restricting the probe to `&paths[..1]` fails.
        let missing_first = CompactionChurnFixture::verify_warm_disk_replay(
            &config,
            &objects,
            &cache_files,
            &log_file,
            &paths[..1],
            1,
            false,
        )
        .await
        .expect_err("paths[0] should not be disk-resident");
        assert!(
            missing_first.to_string().contains("found 0"),
            "unexpected error: {missing_first}"
        );

        // Scanning the full `paths` slice finds >= min_resident_paths compacted disk-resident
        // paths, replays warm with 0 remote GETs, and verifies `paths[0]` remains evicted.
        let min_resident = CompactionChurnFixture::min_resident_paths(&config);
        let resident_count = CompactionChurnFixture::verify_warm_disk_replay(
            &config,
            &objects,
            &cache_files,
            &log_file,
            &paths,
            min_resident,
            true,
        )
        .await
        .unwrap();
        assert!(resident_count >= min_resident);

        // Under-populated disk (only 2 admitted blocks when min_resident_paths=8) must fail.
        let sparse_root = tempfile::tempdir().unwrap();
        let sparse_args = Args::parse_from([
            "tier_workload",
            "--dir",
            sparse_root.path().to_str().unwrap(),
            "--scenario",
            "compaction-churn",
            "--smoke",
            "--no-direct-io",
        ]);
        let sparse_config = WorkloadConfig::from_args(&sparse_args);
        let sparse_cache_files = sparse_config.cache_files("t4-sparse-replay.cache");
        let sparse_log_file = CompactionChurnFixture::log_path_for(&sparse_cache_files[0]);
        let (sparse_cache, _) = CompactionChurnFixture::build_cache(
            &sparse_config,
            &objects,
            &sparse_cache_files,
            &sparse_log_file,
            Admit::Disk,
        )
        .unwrap();
        for path in &paths[1..3] {
            let bytes = sparse_cache.get_range(path, 0..BLOCK_BYTES).await.unwrap();
            WorkloadRunner::verify_block(&objects, path, 0..BLOCK_BYTES, &bytes).unwrap();
        }
        sparse_cache.shutdown().await.unwrap();
        drop(sparse_cache);

        let sparse_err = CompactionChurnFixture::verify_warm_disk_replay(
            &sparse_config,
            &objects,
            &sparse_cache_files,
            &sparse_log_file,
            &paths,
            min_resident,
            false,
        )
        .await
        .expect_err("under-populated disk must fail residency check");
        assert!(
            sparse_err.to_string().contains(&format!(
                "expected at least {min_resident} disk-resident paths"
            )),
            "unexpected error: {sparse_err}"
        );

        // With `Admit::Discard`, zero paths land on disk, so `verify_warm_disk_replay` must fail.
        let discard_root = tempfile::tempdir().unwrap();
        let discard_args = Args::parse_from([
            "tier_workload",
            "--dir",
            discard_root.path().to_str().unwrap(),
            "--scenario",
            "compaction-churn",
            "--smoke",
            "--no-direct-io",
        ]);
        let discard_config = WorkloadConfig::from_args(&discard_args);
        let discard_cache_files = discard_config.cache_files("t4-discard-replay.cache");
        let discard_log_file = CompactionChurnFixture::log_path_for(&discard_cache_files[0]);
        let (discard_cache, _) = CompactionChurnFixture::build_cache(
            &discard_config,
            &objects,
            &discard_cache_files,
            &discard_log_file,
            Admit::Discard,
        )
        .unwrap();
        for path in &paths[0..4] {
            let bytes = discard_cache.get_range(path, 0..BLOCK_BYTES).await.unwrap();
            WorkloadRunner::verify_block(&objects, path, 0..BLOCK_BYTES, &bytes).unwrap();
        }
        discard_cache.shutdown().await.unwrap();
        drop(discard_cache);

        let discard_err = CompactionChurnFixture::verify_warm_disk_replay(
            &discard_config,
            &objects,
            &discard_cache_files,
            &discard_log_file,
            &paths,
            min_resident,
            false,
        )
        .await
        .expect_err("Admit::Discard must leave 0 disk-resident paths");
        assert!(
            discard_err.to_string().contains("found 0"),
            "unexpected error: {discard_err}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn net_straggler_raced_enforces_bounded_duplicate_amplification() {
        let root = tempfile::tempdir().unwrap();
        let args = Args::parse_from([
            "tier_workload",
            "--dir",
            root.path().to_str().unwrap(),
            "--scenario",
            "simulated-network",
            "--smoke",
            "--no-direct-io",
        ]);
        let config = WorkloadConfig::from_args(&args);
        let runner = WorkloadRunner::new(&config, ScenarioFilter::SimulatedNetwork);
        let results = runner.run_simulated_network().await.unwrap();
        let straggler = results
            .iter()
            .find(|r| r.name == "net_straggler_raced")
            .expect("net_straggler_raced result");
        assert!(straggler.p99_ns > 0);
        assert!(straggler.source_gets > straggler.ops);
        assert!(!root.path().join("t4-net-straggler.cache").exists());

        // Unit-test amplification bounds directly using CountedStore counters, including exact
        // floor-division boundary on 48 reads (floor(48 * 35 / 100) = 16 -> 64 passes, 65 fails).
        let inner = Arc::new(SyntheticObjects::new([(Path::from("b"), BLOCK_BYTES)]));
        let run_gets = |n: usize| {
            let inner = Arc::clone(&inner);
            async move {
                let counter = Arc::new(RequestCounter::default());
                let counted =
                    CountedStore::new(inner as Arc<dyn ObjectStore>, Arc::clone(&counter));
                for _ in 0..n {
                    let _ = counted
                        .get_range(&Path::from("b"), 0..BLOCK_BYTES)
                        .await
                        .unwrap();
                }
                counter.counts()
            }
        };
        assert!(
            WorkloadRunner::verify_straggler_amplification(10, run_gets(10).await).is_err(),
            "zero racers must fail"
        );
        WorkloadRunner::verify_straggler_amplification(10, run_gets(12).await)
            .expect("20% duplicate amplification is within 35% bound");
        assert!(
            WorkloadRunner::verify_straggler_amplification(10, run_gets(20).await).is_err(),
            "100% duplicate amplification must fail"
        );
        WorkloadRunner::verify_straggler_amplification(48, run_gets(64).await)
            .expect("33.33% (16 extra on 48) is within 35% floor bound");
        assert!(
            WorkloadRunner::verify_straggler_amplification(48, run_gets(65).await).is_err(),
            "35.42% (17 extra on 48) must fail strict <= 35% amplification bound"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn run_indexed_batch_drains_all_workers_when_one_errors() {
        let completed = Arc::new(AtomicUsize::new(0));
        let completed_ref = Arc::clone(&completed);
        let err = WorkloadRunner::run_indexed_batch(0..16, 4, move |index| {
            let completed = Arc::clone(&completed_ref);
            async move {
                if index == 0 {
                    return Err("index 0 failed immediately".into());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                completed.fetch_add(1, Ordering::Relaxed);
                Ok(index as u64)
            }
        })
        .await
        .expect_err("batch must propagate index 0 error");
        assert!(err.to_string().contains("index 0 failed immediately"));
        assert_eq!(
            completed.load(Ordering::Acquire),
            15,
            "all remaining sibling worker tasks must drain before returning the error"
        );
    }
}
