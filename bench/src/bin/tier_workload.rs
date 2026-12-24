//! Self-contained multi-tier async workload benchmarks and structural guardrails over `SyntheticObjects`:
//!
//! - `spillover-scan`: scans larger than RAM with default `ClockPolicy`, verifying 0 refetches on
//!   pass 2 (issue #79) while exercising real multi-drive NVMe `io_uring` + `O_DIRECT`.
//! - `cold-bypass`: sparse 4 KiB cold point reads with `ClockPolicy::with_bypass_below` vs default
//!   1 MiB widening, verifying exact byte transfer and zero cache pollution (issue #78).
//! - `cold-tail`: cold footer reads on `.parquet` and `.vortex` files with default `FetchRuns`,
//!   verifying strictly 1 GET per file (issue #83).
//! - `simulated-network`: `SimulatedStore` with 64 KiB piece streaming exercising `InFlight`
//!   coalescing + `GetQueue` merging (`net_coalesce_and_merge`) and deterministic straggler
//!   racing with `RaceStragglers` + `with_sleep` (`net_straggler_raced`).
//! - `compaction-churn`: disk-backed `T4Caching` configured with `with_log_file`,
//!   `with_max_log_bytes`, and `with_max_tracked_paths` under steady-state block eviction and
//!   path churn, verifying online persistence-log compaction (issue #142) and bounded metadata
//!   eviction (issue #164).
//!
//! Synchronous hot-RAM microbenchmarks live exclusively in `divan` (`bench/benches/cache_paths.rs`).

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
use futures_util::future::try_join_all;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use t4::policy::{Admit, ClockPolicy, FetchRuns, FixedPlacementPolicy, RaceStragglers, ReadIntent};
use t4::{FileHandle, PAGE_SIZE_U64, T4Caching};
use t4_bench::Error;
use t4_bench::host_counters::{HostCounters, HostProbe, PageCache, ProcessCpuClock};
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
    #[arg(long, value_enum, default_value_t = ScenarioFilter::All)]
    scenario: ScenarioFilter,
    #[arg(long)]
    smoke: bool,
    #[arg(long)]
    keep_page_cache: bool,
    #[arg(long)]
    keep_files: bool,
    #[arg(long)]
    no_direct_io: bool,
    #[arg(long)]
    out_csv: Option<PathBuf>,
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
        let s = args.smoke;
        let pick_u64 = |smoke_v: u64, full_v: u64| if s { smoke_v } else { full_v };
        let pick_usize = |smoke_v: usize, full_v: usize| if s { smoke_v } else { full_v };
        Self {
            dirs: args.dir.clone(),
            direct_io: !args.no_direct_io,
            keep_page_cache: args.keep_page_cache,
            keep_files: args.keep_files,
            spillover_ram_mib: pick_u64(8, 256),
            spillover_blocks: pick_u64(16, 4_096),
            spillover_file_blocks: pick_u64(4, 64),
            spillover_in_flight: pick_usize(8, 64),
            bypass_fixtures: pick_usize(2, 16),
            bypass_warmup_reads: pick_u64(8, 512),
            bypass_reads_per_fixture: pick_u64(32, 5_120),
            bypass_workers: pick_usize(4, 16),
            bypass_memory_mib: 8,
            bypass_disk_mib: 16,
            widen_warmup_reads: pick_u64(8, 256),
            widen_reads: pick_u64(32, 8_192),
            widen_in_flight: pick_usize(8, 32),
            helper_memory_mib: pick_u64(8, 64),
            helper_disk_mib: pick_u64(16, 128),
            tail_warmup_files: pick_u64(4, 256),
            tail_files: pick_u64(8, 8_192),
            tail_in_flight: pick_usize(4, 32),
            net_coalesce_readers: pick_usize(8, 64),
            net_coalesce_blocks: pick_u64(16, 64),
            net_coalesce_reads_per_reader: 4,
            net_coalesce_first_byte: Duration::from_millis(4),
            net_straggler_measured_reads: pick_u64(48, 128),
            net_straggler_warmup_in_flight: pick_usize(4, 32),
            net_straggler_in_flight: pick_usize(4, 8),
            net_straggler_first_byte: Duration::from_millis(pick_u64(8, 2)),
            net_straggler_extra_delay: Duration::from_millis(pick_u64(120, 40)),
            net_straggler_every: NonZeroU64::new(16).expect("non-zero cadence"),
            compaction_memory_mib: pick_u64(4, 16),
            compaction_disk_blocks: pick_u64(16, 64),
            compaction_max_tracked_paths: pick_usize(16, 64),
            compaction_max_log_bytes: pick_u64(4 << 10, 16 << 10),
            compaction_warmup_files: pick_u64(32, 192),
            compaction_measured_files: pick_u64(128, 1_536),
            compaction_in_flight: pick_usize(8, 32),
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
            Ok(())
        } else {
            Self::remove_files(files)
        }
    }
}

/// Ensures cache/log files are removed on open failure or when `keep_files` is disabled.
struct ScopedCacheFiles<'a> {
    config: &'a WorkloadConfig,
    files: Vec<PathBuf>,
    armed: bool,
}

impl<'a> ScopedCacheFiles<'a> {
    fn prepare(config: &'a WorkloadConfig, files: Vec<PathBuf>) -> Result<Self, Error> {
        WorkloadConfig::remove_files(&files)?;
        Ok(Self {
            config,
            files,
            armed: true,
        })
    }

    fn files(&self) -> &[PathBuf] {
        &self.files
    }

    fn take_files(mut self) -> Vec<PathBuf> {
        self.armed = false;
        std::mem::take(&mut self.files)
    }

    fn finish<T>(mut self, result: Result<T, Error>) -> Result<T, Error> {
        self.armed = false;
        let close_res = self.config.finish_files(&self.files);
        result.and_then(|val| close_res.map(|()| val))
    }
}

impl Drop for ScopedCacheFiles<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.config.finish_files(&self.files);
        }
    }
}

struct CpuAffinity {
    #[cfg(target_os = "linux")]
    cpus: Vec<usize>,
}

impl CpuAffinity {
    #[cfg(target_os = "linux")]
    fn from_process() -> Result<Self, Error> {
        // SAFETY: `cpu_set_t` is zeroed by `CPU_ZERO`; `sched_getaffinity` writes within bounds.
        unsafe {
            let mut set = std::mem::MaybeUninit::<libc::cpu_set_t>::zeroed().assume_init();
            libc::CPU_ZERO(&mut set);
            if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
                return Err(
                    format!("sched_getaffinity: {}", std::io::Error::last_os_error()).into(),
                );
            }
            let max_cpus = usize::try_from(libc::CPU_SETSIZE).unwrap_or(1024);
            let cpus: Vec<usize> = (0..max_cpus)
                .filter(|&c| libc::CPU_ISSET(c, &set))
                .collect();
            if cpus.is_empty() {
                return Err("sched_getaffinity returned empty CPU set".into());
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
        // SAFETY: `cpu` is a valid index from `CPU_ISSET`, updating only the calling thread.
        unsafe {
            let mut set = std::mem::MaybeUninit::<libc::cpu_set_t>::zeroed().assume_init();
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(cpu, &mut set);
            if libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) != 0 {
                return Err(format!(
                    "sched_setaffinity({cpu}): {}",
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

struct JsonFields(Vec<String>);

impl JsonFields {
    fn new() -> Self {
        Self(Vec::with_capacity(16))
    }
    fn str_field(&mut self, k: &str, v: &str) {
        let esc = v.replace('\\', "\\\\").replace('"', "\\\"");
        self.0.push(format!("\"{k}\":\"{esc}\""));
    }
    fn u64_field(&mut self, k: &str, v: u64) {
        self.0.push(format!("\"{k}\":{v}"));
    }
    fn opt_u64(&mut self, k: &str, v: Option<u64>) {
        if let Some(n) = v {
            self.u64_field(k, n);
        }
    }
    fn f64_field(&mut self, k: &str, v: f64, prec: usize) {
        self.0.push(format!("\"{k}\":{v:.prec$}"));
    }
    fn nullable_f64(&mut self, k: &str, v: Option<f64>, prec: usize) {
        match v {
            Some(x) => self.f64_field(k, x, prec),
            None => self.0.push(format!("\"{k}\":null")),
        }
    }
    fn opt_f64(&mut self, k: &str, v: Option<f64>, prec: usize) {
        if let Some(x) = v {
            self.f64_field(k, x, prec);
        }
    }
    fn finish(self) -> String {
        format!("  {{{}}}", self.0.join(","))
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
        mut latencies: Vec<u64>,
        cpu_seconds: Option<f64>,
    ) -> Self {
        latencies.sort_unstable();
        let pct = |f: f64| {
            let last = latencies.len().saturating_sub(1);
            latencies
                .get((last as f64 * f).round() as usize)
                .copied()
                .unwrap_or(0)
        };
        Self {
            name,
            ops,
            asked_bytes,
            fetched_bytes,
            source_gets,
            elapsed,
            p50_ns: pct(0.50),
            p99_ns: pct(0.99),
            max_ns: pct(1.00),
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
        let secs = durable_elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
        self.shutdown_ms = Some(shutdown.as_secs_f64() * 1e3);
        self.durable_gb_per_s = Some(self.asked_bytes as f64 / 1e9 / secs);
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
        let opt = |v: Option<f64>, p: usize| v.map_or_else(String::new, |x| format!("{x:.p$}"));
        [
            self.name.to_owned(),
            self.ops.to_string(),
            self.asked_bytes.to_string(),
            self.fetched_bytes.to_string(),
            self.source_gets.to_string(),
            format!("{:.3}", self.elapsed_ms()),
            format!("{:.3}", self.gb_per_s()),
            format!("{:.1}", self.ops_per_s()),
            self.p50_ns.to_string(),
            self.p99_ns.to_string(),
            self.max_ns.to_string(),
            opt(self.cpu_seconds, 3),
            opt(self.shutdown_ms, 6),
            opt(self.durable_gb_per_s, 3),
            opt(self.durable_cpu_seconds, 3),
            self.resident_paths
                .map_or_else(String::new, |n| n.to_string()),
        ]
        .join(",")
    }

    fn json_object(&self) -> String {
        let mut j = JsonFields::new();
        j.str_field("case", self.name);
        j.u64_field("ops", self.ops);
        j.u64_field("asked_bytes", self.asked_bytes);
        j.u64_field("fetched_bytes", self.fetched_bytes);
        j.u64_field("source_gets", self.source_gets);
        j.f64_field("elapsed_ms", self.elapsed_ms(), 3);
        j.f64_field("gb_per_s", self.gb_per_s(), 4);
        j.f64_field("ops_per_s", self.ops_per_s(), 2);
        j.u64_field("p50_ns", self.p50_ns);
        j.u64_field("p99_ns", self.p99_ns);
        j.u64_field("max_ns", self.max_ns);
        j.nullable_f64("cpu_seconds", self.cpu_seconds, 6);
        j.opt_f64("shutdown_ms", self.shutdown_ms, 6);
        j.opt_f64("durable_gb_per_s", self.durable_gb_per_s, 4);
        j.opt_f64("durable_cpu_seconds", self.durable_cpu_seconds, 6);
        j.opt_u64("resident_paths", self.resident_paths);
        j.finish()
    }

    fn summary_line(&self) -> String {
        let mut extra = String::new();
        if let Some(gb) = self.durable_gb_per_s {
            extra.push_str(&format!(" | durable {gb:.2} GB/s"));
        }
        if let Some(ms) = self.shutdown_ms {
            extra.push_str(&format!(", shutdown {ms:.2} ms"));
        }
        if let Some(res) = self.resident_paths {
            extra.push_str(&format!(", resident {res}"));
        }
        format!(
            "{:<34} {:>7.2} GB/s ({:>9.0} ops/s) in {:>7.1} ms | p50 {:>8} ns, p99 {:>8} ns | GETs {:>5}, fetched {:.2} MiB / asked {:.2} MiB{extra}",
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

struct MeasurementWindow<'a> {
    counter: &'a RequestCounter,
    probe: HostProbe,
    counts_before: RequestCounts,
    counters_before: Option<HostCounters>,
    started: Instant,
}

impl<'a> MeasurementWindow<'a> {
    fn start(counter: &'a RequestCounter, dirs: &[PathBuf]) -> Result<Self, Error> {
        let probe = HostProbe::new(dirs)?;
        let counts_before = counter.counts();
        let counters_before = probe.sample();
        Ok(Self {
            counter,
            probe,
            counts_before,
            counters_before,
            started: Instant::now(),
        })
    }

    fn finish(self) -> (Duration, RequestCounts, Option<f64>) {
        let elapsed = self.started.elapsed();
        let counts = self.counter.counts().since(&self.counts_before);
        let cpu = self
            .probe
            .sample()
            .zip(self.counters_before)
            .map(|(a, b)| a.since(&b))
            .map(|c| (c.user_cpu_ms() + c.system_cpu_ms()) as f64 / 1e3);
        (elapsed, counts, cpu)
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
        self.state.lock().unwrap_or_else(|p| p.into_inner())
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
        let mut s = self.lock_state();
        match phase {
            WorkerPhase::Ready => s.ready += 1,
            WorkerPhase::Done => s.done += 1,
        }
        self.changed.notify_all();
    }

    fn wait_until(&self, ready: impl Fn(&WorkerGateState) -> bool) {
        let mut s = self.lock_state();
        while !ready(&s) {
            s = self.changed.wait(s).unwrap_or_else(|p| p.into_inner());
        }
    }

    fn wait_all(&self, phase: WorkerPhase) {
        self.wait_until(|s| match phase {
            WorkerPhase::Ready => s.ready >= self.expected,
            WorkerPhase::Done => s.done >= self.expected,
        });
    }

    fn release(&self, update: impl FnOnce(&mut WorkerGateState)) {
        let mut s = self.lock_state();
        update(&mut s);
        self.changed.notify_all();
    }

    fn abort_and_release(&self) {
        self.mark_aborted();
        self.release(|s| {
            s.go = true;
            s.shutdown = true;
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

struct MeasuredRun {
    latencies: Vec<u64>,
    elapsed: Duration,
    cpu_seconds: Option<f64>,
    counts: RequestCounts,
}

struct PinnedWorkers<'a> {
    case_name: &'static str,
    worker_count: usize,
    affinity: &'a CpuAffinity,
}

impl<'a> PinnedWorkers<'a> {
    fn new(case_name: &'static str, worker_count: usize, affinity: &'a CpuAffinity) -> Self {
        Self {
            case_name,
            worker_count,
            affinity,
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
        let per_worker = total_ops.checked_div(self.worker_count).unwrap_or(0) + 1;
        let (setup, measure) = (&setup, &measure);

        std::thread::scope(|scope| -> Result<_, Error> {
            let mut coord_guard = CoordinatorGuard {
                gate: &gate,
                disarmed: false,
            };
            let mut workers = Vec::with_capacity(self.worker_count);
            for worker_id in 0..self.worker_count {
                let (gate, affinity) = (&gate, self.affinity);
                let spawned = std::thread::Builder::new().spawn_scoped(scope, move || {
                    let done_guard = gate.phase_guard(WorkerPhase::Done);
                    let ready_guard = gate.phase_guard(WorkerPhase::Ready);
                    let setup_res = affinity
                        .pin_current_thread(worker_id)
                        .and_then(|()| setup(worker_id, gate));
                    if setup_res.is_err() {
                        gate.mark_aborted();
                    }
                    let mut latencies = Vec::with_capacity(per_worker);
                    ready_guard.signal();
                    gate.wait_until(|s| s.go);

                    let mut state = match setup_res {
                        Ok(s) => s,
                        Err(e) => {
                            done_guard.signal();
                            return Err(e);
                        }
                    };
                    if !gate.is_aborted()
                        && let Err(e) = measure(worker_id, &mut state, &mut latencies, gate)
                    {
                        gate.mark_aborted();
                        done_guard.signal();
                        return Err(e);
                    }
                    done_guard.signal();
                    gate.wait_until(|s| s.shutdown);
                    drop(state);
                    Ok(latencies)
                });
                match spawned {
                    Ok(w) => workers.push(w),
                    Err(e) => {
                        coord_guard.disarmed = true;
                        gate.abort_and_release();
                        for w in workers {
                            let _ = w.join();
                        }
                        return Err(format!("{}: spawn {worker_id}: {e}", self.case_name).into());
                    }
                }
            }

            gate.wait_all(WorkerPhase::Ready);
            let after_err = if !gate.is_aborted() {
                after_setup().err().inspect(|_| gate.mark_aborted())
            } else {
                None
            };

            let counts_before = counter.counts();
            let counters_before = probe.sample();
            let started = Instant::now();
            gate.release(|s| s.go = true);
            gate.wait_all(WorkerPhase::Done);
            let elapsed = started.elapsed();
            let counts = counter.counts().since(&counts_before);
            let cpu_seconds = probe
                .sample()
                .zip(counters_before)
                .map(|(a, b)| a.since(&b))
                .map(|c| (c.user_cpu_ms() + c.system_cpu_ms()) as f64 / 1e3);
            gate.release(|s| s.shutdown = true);
            coord_guard.disarmed = true;

            let mut latencies = Vec::with_capacity(total_ops);
            let mut first_err: Option<Error> = None;
            for w in workers {
                match w.join() {
                    Ok(Ok(v)) => latencies.extend(v),
                    Ok(Err(e)) if first_err.is_none() => first_err = Some(e),
                    Ok(Err(_)) => {}
                    Err(_) if first_err.is_none() => {
                        first_err =
                            Some(format!("{}: worker thread panicked", self.case_name).into())
                    }
                    Err(_) => {}
                }
            }
            if let Some(e) = first_err.or(after_err) {
                return Err(e);
            }
            Ok(MeasuredRun {
                latencies,
                elapsed,
                cpu_seconds,
                counts,
            })
        })
    }
}

struct SingleFileFixture {
    cache_files: Vec<PathBuf>,
    counter: Arc<RequestCounter>,
    handle: Arc<FileHandle>,
    cache: T4Caching,
}

impl SingleFileFixture {
    async fn open_cold_point(
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        cache_name: &str,
        memory_mib: u64,
        disk_mib: u64,
        bypass_below: Option<u64>,
    ) -> Result<Self, Error> {
        let path = Path::from("vectors/embeddings.vortex");
        let scoped = ScopedCacheFiles::prepare(config, config.cache_files(cache_name))?;
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let mut builder = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(memory_mib << 20)
            .with_disk_file(&scoped.files()[0], disk_mib << 20)
            .with_direct_io(config.direct_io);
        if let Some(threshold) = bypass_below {
            builder = builder.with_placement_policy(move |sizes| {
                ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks())
                    .with_bypass_below(threshold)
            });
        }
        let cache = builder.build()?;
        let meta = objects.head(&path).await?;
        let handle = Arc::new(cache.open_listed(meta));
        Ok(Self {
            cache_files: scoped.take_files(),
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
        let close_res = self.close(config);
        result.and_then(|v| close_res.map(|()| v))
    }

    fn close_all(fixtures: Vec<Self>, config: &WorkloadConfig) -> Result<(), Error> {
        let mut first_err = None;
        for f in fixtures {
            if let Err(e) = f.close(config)
                && first_err.is_none()
            {
                first_err = Some(e);
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    fn finish_all<T>(
        fixtures: Vec<Self>,
        config: &WorkloadConfig,
        res: Result<T, Error>,
    ) -> Result<T, Error> {
        let close_res = Self::close_all(fixtures, config);
        res.and_then(|v| close_res.map(|()| v))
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
        for i in 0..count {
            match open_one(i).await {
                Ok(f) => fixtures.push(f),
                Err(e) => {
                    let _ = Self::close_all(fixtures, config);
                    return Err(e);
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
    cpu_before: Duration,
    batch_cpu_elapsed: Duration,
    latencies: Vec<u64>,
}

struct CompactionChurnFixture {
    cache_files: Vec<PathBuf>,
    log_file: PathBuf,
    initial_log_file: std::fs::File,
    #[cfg(unix)]
    initial_log_ino: u64,
    counter: Arc<RequestCounter>,
    cache: T4Caching,
}

impl CompactionChurnFixture {
    fn suffixed_path(base: &FsPath, suffix: &str) -> PathBuf {
        let mut p = base.as_os_str().to_owned();
        p.push(suffix);
        PathBuf::from(p)
    }

    fn log_path_for(first_cache_file: &FsPath) -> PathBuf {
        Self::suffixed_path(first_cache_file, ".log")
    }

    fn cleanup_paths(cache_files: &[PathBuf], log_file: &FsPath) -> Vec<PathBuf> {
        let mut files = cache_files.to_vec();
        files.push(log_file.to_path_buf());
        files.push(Self::suffixed_path(log_file, ".tmp"));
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
        Ok((builder.build()?, counter))
    }

    fn open(config: &WorkloadConfig, objects: &Arc<SyntheticObjects>) -> Result<Self, Error> {
        let cache_files = config.cache_files("t4-compaction-churn.cache");
        let log_file = Self::log_path_for(&cache_files[0]);
        let scoped =
            ScopedCacheFiles::prepare(config, Self::cleanup_paths(&cache_files, &log_file))?;
        let (cache, counter) =
            Self::build_cache(config, objects, &cache_files, &log_file, Admit::Disk)?;
        let initial_log_file = std::fs::File::open(&log_file)?;
        let initial_meta = initial_log_file.metadata()?;
        if initial_meta.len() == 0 {
            return Err("compaction_path_churn initial log base was empty".into());
        }
        #[cfg(unix)]
        let initial_log_ino = {
            use std::os::unix::fs::MetadataExt;
            initial_meta.ino()
        };
        let _ = scoped.take_files();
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

    fn min_resident_paths(config: &WorkloadConfig) -> usize {
        let cap = usize::try_from(config.compaction_disk_blocks)
            .unwrap_or(usize::MAX)
            .min(config.compaction_max_tracked_paths);
        (cap / 2).max(1)
    }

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
        let log_tmp = Self::suffixed_path(&log_file, ".tmp");
        let cleanup_files = Self::cleanup_paths(&cache_files, &log_file);
        let shutdown_started = Instant::now();
        let shutdown_result = cache.shutdown().await;
        let shutdown_elapsed = shutdown_started.elapsed();
        let (durable_elapsed, durable_cpu_s, batch_cpu_s) = match &result {
            Ok(s) => (
                Some(s.started.elapsed()),
                Some(
                    ProcessCpuClock::sample()
                        .saturating_sub(s.cpu_before)
                        .as_secs_f64(),
                ),
                Some(s.batch_cpu_elapsed.as_secs_f64()),
            ),
            Err(_) => (None, None, None),
        };
        let oldest_known = match warm_probe_paths.first() {
            Some(oldest) if result.is_ok() && shutdown_result.is_ok() => {
                cache.known_size(oldest).await
            }
            _ => None,
        };
        let counts_after = counter.counts();
        drop(cache);

        let verify_result: Result<Vec<CaseResult>, Error> = async {
            let sample = result?;
            shutdown_result.map_err(|e| -> Error {
                format!("compaction_path_churn cache shutdown reported persistence failure: {e}")
                    .into()
            })?;
            let counts = counts_after.since(&sample.counts_before);
            if counts.heads() != config.compaction_measured_files
                || counts.gets() != config.compaction_measured_files
                || counts.get_bytes() != sample.expected_bytes
            {
                return Err(format!(
                    "compaction_path_churn request mismatch: heads={}, gets={}, bytes={}",
                    counts.heads(),
                    counts.gets(),
                    counts.get_bytes()
                )
                .into());
            }
            if let (Some(oldest), Some(stale)) = (warm_probe_paths.first(), oldest_known) {
                return Err(format!("expected oldest path {oldest} evicted, got {stale}").into());
            }
            if log_tmp.exists() {
                return Err(format!("left temporary log {}", log_tmp.display()).into());
            }
            let final_meta = std::fs::metadata(&log_file)?;
            if final_meta.len() == 0 || final_meta.len() >= uncompacted_floor_bytes {
                return Err(format!(
                    "unexpected compacted log size {} (floor {uncompacted_floor_bytes})",
                    final_meta.len()
                )
                .into());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if final_meta.ino() == initial_log_ino {
                    return Err("persistence log inode did not rotate during compaction".into());
                }
            }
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
                    batch_cpu_s,
                )
                .with_compaction_durability(
                    durable_elapsed.expect("recorded on Ok"),
                    shutdown_elapsed,
                    durable_cpu_s,
                    resident_paths as u64,
                ),
            ])
        }
        .await;
        let close_res = config.finish_files(&cleanup_files);
        verify_result.and_then(|v| close_res.map(|()| v))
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
            let mut resident: Vec<&Path> = Vec::new();
            for path in paths {
                match reopened.known_size(path).await {
                    Some(BLOCK_BYTES) => resident.push(path),
                    Some(other) => return Err(format!("unexpected size {other} for {path}").into()),
                    None => {}
                }
            }
            if resident.len() < min_resident_paths {
                return Err(format!(
                    "expected at least {min_resident_paths} disk-resident paths out of {}, found {}",
                    paths.len(),
                    resident.len()
                )
                .into());
            }
            let targets = match resident.as_slice() {
                [only] => vec![*only],
                [first, .., last] => vec![*first, *last],
                [] => unreachable!(),
            };
            for target in targets {
                let bytes = reopened.get_range(target, 0..POINT_BYTES).await?;
                WorkloadRunner::verify_block(objects, target, 0..POINT_BYTES, &bytes)?;
            }
            if counter.counts().gets() != 0 {
                return Err(format!("warm replay issued {} GETs", counter.counts().gets()).into());
            }
            if verify_oldest_evicted && let Some(oldest) = paths.first() {
                if reopened.known_size(oldest).await.is_some() {
                    return Err(format!("expected oldest {oldest} to stay evicted").into());
                }
                let before = counter.counts();
                let bytes = reopened.get_range(oldest, 0..POINT_BYTES).await?;
                WorkloadRunner::verify_block(objects, oldest, 0..POINT_BYTES, &bytes)?;
                let delta = counter.counts().since(&before);
                if delta.heads() != 1 || delta.gets() != 1 {
                    return Err(format!(
                        "evicted oldest probe expected 1 HEAD + 1 GET, got {} + {}",
                        delta.heads(),
                        delta.gets()
                    )
                    .into());
                }
            }
            Ok(resident.len())
        }
        .await;
        let shutdown_res = reopened.shutdown().await;
        drop(reopened);
        let count = check_result?;
        shutdown_res?;
        Ok(count)
    }
}

struct WorkloadRunner<'a> {
    config: &'a WorkloadConfig,
    objects: Arc<SyntheticObjects>,
}

impl<'a> WorkloadRunner<'a> {
    const TAIL_FILE_SIZE: u64 = 4 * BLOCK_BYTES;
    const NET_STRAGGLER_MAX_AMPLIFICATION_PCT: u64 = 35;

    fn new(config: &'a WorkloadConfig, scenario: ScenarioFilter) -> Self {
        Self {
            config,
            objects: Arc::new(Self::build_objects(config, scenario)),
        }
    }

    async fn drain_workers<T>(
        workers: Vec<tokio::task::JoinHandle<Result<T, Error>>>,
    ) -> Result<Vec<T>, Error> {
        let mut outputs = Vec::with_capacity(workers.len());
        let mut first_error: Option<Error> = None;
        for worker in workers {
            match worker.await {
                Ok(Ok(v)) if first_error.is_none() => outputs.push(v),
                Ok(Ok(_)) => {}
                Ok(Err(e)) if first_error.is_none() => first_error = Some(e),
                Ok(Err(_)) => {}
                Err(e) if first_error.is_none() => first_error = Some(e.into()),
                Err(_) => {}
            }
        }
        first_error.map_or(Ok(outputs), Err)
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
                    let mut out = Vec::new();
                    loop {
                        let idx = next.fetch_add(1, Ordering::Relaxed);
                        if idx >= end {
                            return Ok::<_, Error>(out);
                        }
                        out.push(op(idx).await?);
                    }
                })
            })
            .collect();
        let mut latencies = Vec::with_capacity(end.saturating_sub(range.start));
        for chunk in Self::drain_workers(workers).await? {
            latencies.extend(chunk);
        }
        Ok(latencies)
    }

    /// Times `read_fut` + `drop(bytes)` while excluding `verify_block` byte comparisons.
    async fn timed_read<Fut, E>(
        objects: &SyntheticObjects,
        path: &Path,
        range: Range<u64>,
        read_fut: Fut,
    ) -> Result<u64, Error>
    where
        Fut: std::future::Future<Output = Result<Bytes, E>>,
        E: Into<Error>,
    {
        let op_start = Instant::now();
        let bytes = read_fut.await.map_err(Into::into)?;
        let read_elapsed = op_start.elapsed();
        Self::verify_block(objects, path, range, &bytes)?;
        let drop_start = Instant::now();
        std::hint::black_box(bytes.as_ref());
        drop(bytes);
        let total = read_elapsed + drop_start.elapsed();
        Ok(u64::try_from(total.as_nanos()).unwrap_or(u64::MAX).max(1))
    }

    fn verify_straggler_amplification(
        measured_reads: u64,
        counts: RequestCounts,
    ) -> Result<(), Error> {
        let max_allowed = measured_reads
            + measured_reads.saturating_mul(Self::NET_STRAGGLER_MAX_AMPLIFICATION_PCT) / 100;
        if counts.gets() <= measured_reads || counts.gets() > max_allowed {
            return Err(format!(
                "net_straggler_raced expected GETs in {}..={max_allowed}, got {}",
                measured_reads + 1,
                counts.gets()
            )
            .into());
        }
        if counts.get_bytes() != counts.gets() * BLOCK_BYTES {
            return Err(format!("unexpected fetched bytes {}", counts.get_bytes()).into());
        }
        Ok(())
    }

    fn spillover_paths(config: &WorkloadConfig) -> Vec<(Path, u64)> {
        let files = config
            .spillover_blocks
            .div_ceil(config.spillover_file_blocks);
        (0..files)
            .map(|i| {
                let blocks = config
                    .spillover_file_blocks
                    .min(config.spillover_blocks - i * config.spillover_file_blocks);
                (
                    Path::from(format!("spillover/part-{i:04}.vortex")),
                    blocks * BLOCK_BYTES,
                )
            })
            .collect()
    }

    fn tail_paths(config: &WorkloadConfig) -> Vec<Path> {
        (0..config.tail_warmup_files + config.tail_files)
            .map(|i| {
                let ext = if i % 2 == 0 { "parquet" } else { "vortex" };
                Path::from(format!("tables/part-{i:04}.{ext}"))
            })
            .collect()
    }

    fn compaction_churn_paths(config: &WorkloadConfig) -> Vec<Path> {
        (0..config.compaction_warmup_files + config.compaction_measured_files)
            .map(|i| Path::from(format!("compaction/churn/{i:064x}.vortex")))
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
                    .map(|p| (p, Self::TAIL_FILE_SIZE)),
            );
        }
        if scenario.includes(ScenarioFilter::SimulatedNetwork) {
            let straggler_blocks =
                RaceStragglers::HEARD as u64 + config.net_straggler_measured_reads;
            entries.push((
                Path::from("network/coalesce.vortex"),
                config.net_coalesce_blocks * BLOCK_BYTES,
            ));
            entries.push((
                Path::from("network/straggler.vortex"),
                straggler_blocks * BLOCK_BYTES,
            ));
        }
        if scenario.includes(ScenarioFilter::CompactionChurn) {
            entries.extend(
                Self::compaction_churn_paths(config)
                    .into_iter()
                    .map(|p| (p, BLOCK_BYTES)),
            );
        }
        SyntheticObjects::new(entries)
    }

    fn verify_block(
        objects: &SyntheticObjects,
        path: &Path,
        range: Range<u64>,
        bytes: &Bytes,
    ) -> Result<(), Error> {
        let expected_len = range.end - range.start;
        if bytes.len() as u64 != expected_len {
            return Err(format!("expected {expected_len} bytes, got {}", bytes.len()).into());
        }
        if bytes.as_ptr() as u64 % PAGE_SIZE_U64 != range.start % PAGE_SIZE_U64 {
            return Err(format!("alignment mismatch at offset {}", range.start).into());
        }
        if !objects.matches_range(path, range, bytes.as_ref(), false) {
            return Err(format!("{path}: byte content mismatch").into());
        }
        Ok(())
    }

    async fn open_handles(
        &self,
        cache: &T4Caching,
        paths: &[Path],
    ) -> Result<Arc<Vec<FileHandle>>, Error> {
        let mut handles = Vec::with_capacity(paths.len());
        for path in paths {
            handles.push(cache.open_listed(self.objects.head(path).await?));
        }
        Ok(Arc::new(handles))
    }

    async fn run_spillover_scan(&self) -> Result<Vec<CaseResult>, Error> {
        let scoped =
            ScopedCacheFiles::prepare(self.config, self.config.cache_files("t4-spillover.cache"))?;
        let paths: Vec<Path> = Self::spillover_paths(self.config)
            .into_iter()
            .map(|(p, _)| p)
            .collect();
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(&self.objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let tier_blocks = self.config.spillover_blocks + self.config.spillover_blocks / 4 + 64;
        let per_drive_bytes =
            tier_blocks.div_ceil(scoped.files().len() as u64).max(16) * BLOCK_BYTES;
        let mut builder = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(self.config.spillover_ram_mib << 20)
            .with_direct_io(self.config.direct_io);
        for file in scoped.files() {
            builder = builder.with_disk_file(file, per_drive_bytes);
        }
        let cache = builder.build()?;
        let handles = self.open_handles(&cache, &paths).await?;

        let measured: Result<Vec<CaseResult>, Error> = async {
            let mut results = Vec::with_capacity(2);
            let total = usize::try_from(self.config.spillover_blocks)?;
            let file_blocks = usize::try_from(self.config.spillover_file_blocks)?;
            for (pass_idx, name) in [
                (0usize, "spillover_scan_pass1_cold"),
                (1, "spillover_scan_pass2_warm"),
            ] {
                if pass_idx == 1 && !self.config.keep_page_cache {
                    PageCache::drop_all()?;
                }
                let window = MeasurementWindow::start(&counter, &self.config.dirs)?;
                let (h, obj) = (Arc::clone(&handles), Arc::clone(&self.objects));
                let latencies = Self::run_indexed_batch(
                    0..total,
                    self.config.spillover_in_flight,
                    move |block| {
                        let (h, obj) = (Arc::clone(&h), Arc::clone(&obj));
                        async move {
                            let handle = &h[block / file_blocks];
                            let start = (block % file_blocks) as u64 * BLOCK_BYTES;
                            let range = start..start + BLOCK_BYTES;
                            Self::timed_read(
                                &obj,
                                &handle.meta().location,
                                range.clone(),
                                handle.read(range, None),
                            )
                            .await
                        }
                    },
                )
                .await?;
                let (elapsed, counts, cpu) = window.finish();
                if pass_idx == 1 && counts.gets() != 0 {
                    return Err(
                        format!("spillover_scan pass 2 issued {} GETs", counts.gets()).into(),
                    );
                }
                results.push(CaseResult::from_latencies(
                    name,
                    self.config.spillover_blocks,
                    self.config.spillover_blocks * BLOCK_BYTES,
                    counts.get_bytes(),
                    counts.gets(),
                    elapsed,
                    latencies,
                    cpu,
                ));
            }
            Ok(results)
        }
        .await;
        drop(handles);
        drop(cache);
        scoped.finish(measured)
    }

    async fn run_point_batch(
        handle: &Arc<FileHandle>,
        objects: &Arc<SyntheticObjects>,
        blocks: Range<usize>,
        in_flight: usize,
    ) -> Result<Vec<u64>, Error> {
        let (handle, objects) = (Arc::clone(handle), Arc::clone(objects));
        Self::run_indexed_batch(blocks, in_flight, move |block| {
            let (handle, objects) = (Arc::clone(&handle), Arc::clone(&objects));
            async move {
                let start = block as u64 * BLOCK_BYTES + UNALIGNED_OFFSET;
                let range = start..start + POINT_BYTES;
                Self::timed_read(
                    &objects,
                    &handle.meta().location,
                    range.clone(),
                    handle.read(range, None),
                )
                .await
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
        let fixtures = SingleFileFixture::open_many(
            self.config.bypass_fixtures,
            self.config,
            |i| async move {
                SingleFileFixture::open_cold_point(
                    self.config,
                    &self.objects,
                    &format!("t4-bypass-{i}.cache"),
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
        let (warmup_reads, reads_per_fixture) = (
            self.config.bypass_warmup_reads,
            self.config.bypass_reads_per_fixture,
        );
        let asked_per_fixture = reads_per_fixture * POINT_BYTES;
        let total_reads = fixtures.len() as u64 * reads_per_fixture;
        let total_bypassed = warmup_reads + reads_per_fixture;
        let probe_blocks = [0, warmup_reads + reads_per_fixture / 2, total_bypassed - 1];

        let mut all_latencies = Vec::with_capacity(usize::try_from(total_reads)?);
        let mut total_elapsed = Duration::ZERO;
        let (mut total_gets, mut total_fetched) = (0u64, 0u64);
        let (mut cpu_sum, mut cpu_valid) = (0.0_f64, !fixtures.is_empty());

        for fixture in fixtures {
            let run = self.run_pinned_point_bypass(&fixture.handle, &fixture.counter, &probe)?;
            if run.counts.gets() != reads_per_fixture || run.counts.get_bytes() != asked_per_fixture
            {
                return Err(format!(
                    "cold_bypass mismatch: gets={}, bytes={}",
                    run.counts.gets(),
                    run.counts.get_bytes()
                )
                .into());
            }
            for block in 0..total_bypassed {
                let start = block * BLOCK_BYTES + UNALIGNED_OFFSET;
                if fixture
                    .handle
                    .try_read_memory(start..start + POINT_BYTES)
                    .is_some()
                {
                    return Err(format!("cold_bypass cached block {block} in RAM").into());
                }
            }
            let probe_before = fixture.counter.counts();
            for block in probe_blocks {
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
            let probe_counts = fixture.counter.counts().since(&probe_before);
            if probe_counts.gets() != probe_blocks.len() as u64
                || probe_counts.get_bytes() != probe_blocks.len() as u64 * POINT_BYTES
            {
                return Err("cold_bypass re-read probe unexpectedly hit cache".into());
            }
            all_latencies.extend(run.latencies);
            total_elapsed += run.elapsed;
            total_gets += run.counts.gets();
            total_fetched += run.counts.get_bytes();
            match run.cpu_seconds {
                Some(s) => cpu_sum += s,
                None => cpu_valid = false,
            }
        }
        Ok(CaseResult::from_latencies(
            "cold_point_4k_bypass",
            total_reads,
            total_reads * POINT_BYTES,
            total_fetched,
            total_gets,
            total_elapsed,
            all_latencies,
            cpu_valid.then_some(cpu_sum),
        ))
    }

    fn run_pinned_point_bypass(
        &self,
        handle: &Arc<FileHandle>,
        counter: &Arc<RequestCounter>,
        probe: &HostProbe,
    ) -> Result<MeasuredRun, Error> {
        let workers = self.config.bypass_workers;
        let warmup = usize::try_from(self.config.bypass_warmup_reads)?;
        let measured = usize::try_from(self.config.bypass_reads_per_fixture)?;
        let affinity = CpuAffinity::from_process()?;
        let objects = &self.objects;
        let warmup_before = counter.counts();

        let read_block = |rt: &tokio::runtime::Runtime, block: usize| -> Result<u64, Error> {
            let start = block as u64 * BLOCK_BYTES + UNALIGNED_OFFSET;
            let range = start..start + POINT_BYTES;
            let op_start = Instant::now();
            let bytes = rt.block_on(handle.read(range.clone(), None))?;
            let read_elapsed = op_start.elapsed();
            Self::verify_block(objects, &handle.meta().location, range, &bytes)?;
            let drop_start = Instant::now();
            std::hint::black_box(bytes.as_ref());
            drop(bytes);
            Ok(
                u64::try_from((read_elapsed + drop_start.elapsed()).as_nanos())
                    .unwrap_or(u64::MAX)
                    .max(1),
            )
        };

        tokio::task::block_in_place(|| {
            PinnedWorkers::new("cold_point_4k_bypass", workers, &affinity).run(
                counter,
                probe,
                measured,
                |id, gate| {
                    let rt = tokio::runtime::Builder::new_current_thread().build()?;
                    let mut b = id;
                    while b < warmup && !gate.is_aborted() {
                        read_block(&rt, b)?;
                        b += workers;
                    }
                    Ok(rt)
                },
                || {
                    let wc = counter.counts().since(&warmup_before);
                    let wr = self.config.bypass_warmup_reads;
                    if wr > 0 && (wc.gets() != wr || wc.get_bytes() != wr * POINT_BYTES) {
                        return Err("cold_point_4k_bypass warmup count mismatch".into());
                    }
                    Ok(())
                },
                |id, rt, latencies, gate| {
                    let mut b = warmup + id;
                    while b < warmup + measured && !gate.is_aborted() {
                        latencies.push(read_block(rt, b)?);
                        b += workers;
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
        let measured = async {
            let warmup = usize::try_from(self.config.widen_warmup_reads)?;
            let count = usize::try_from(self.config.widen_reads)?;
            if warmup > 0 {
                let wb = fixture.counter.counts();
                Self::run_point_batch(
                    &fixture.handle,
                    &self.objects,
                    0..warmup,
                    self.config.widen_in_flight,
                )
                .await?;
                if fixture.counter.counts().since(&wb).gets() != self.config.widen_warmup_reads {
                    return Err("cold_point_4k_widen warmup GET mismatch".into());
                }
            }
            let window = MeasurementWindow::start(&fixture.counter, &[])?;
            let latencies = Self::run_point_batch(
                &fixture.handle,
                &self.objects,
                warmup..warmup + count,
                self.config.widen_in_flight,
            )
            .await?;
            let (elapsed, counts, cpu) = window.finish();
            Ok(CaseResult::from_latencies(
                "cold_point_4k_widen",
                self.config.widen_reads,
                self.config.widen_reads * POINT_BYTES,
                counts.get_bytes(),
                counts.gets(),
                elapsed,
                latencies,
                cpu,
            ))
        }
        .await;
        fixture.finish(self.config, measured)
    }

    async fn run_cold_tail_reads(&self) -> Result<Vec<CaseResult>, Error> {
        let scoped =
            ScopedCacheFiles::prepare(self.config, self.config.cache_files("t4-tail.cache"))?;
        let paths = Self::tail_paths(self.config);
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(&self.objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let cache = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(self.config.helper_memory_mib << 20)
            .with_disk_file(&scoped.files()[0], self.config.helper_disk_mib << 20)
            .with_direct_io(self.config.direct_io)
            .with_read_policy(FetchRuns::default())
            .build()?;
        let handles = self.open_handles(&cache, &paths).await?;
        let warmup = usize::try_from(self.config.tail_warmup_files)?;
        let tail_range = Self::TAIL_FILE_SIZE - POINT_BYTES..Self::TAIL_FILE_SIZE;

        let run_batch = |indices: Range<usize>| {
            let (h, obj, r) = (
                Arc::clone(&handles),
                Arc::clone(&self.objects),
                tail_range.clone(),
            );
            Self::run_indexed_batch(indices, self.config.tail_in_flight, move |idx| {
                let (h, obj, r) = (Arc::clone(&h), Arc::clone(&obj), r.clone());
                async move {
                    Self::timed_read(
                        &obj,
                        &h[idx].meta().location,
                        r.clone(),
                        h[idx].read(r, None),
                    )
                    .await
                }
            })
        };

        let measured: Result<Vec<CaseResult>, Error> = async {
            if warmup > 0 {
                let wb = counter.counts();
                run_batch(0..warmup).await?;
                if counter.counts().since(&wb).gets() != self.config.tail_warmup_files {
                    return Err("cold_tail_reads warmup expected 1 GET/file".into());
                }
            }
            let window = MeasurementWindow::start(&counter, &[])?;
            let latencies = run_batch(warmup..handles.len()).await?;
            let (elapsed, counts, cpu) = window.finish();
            if counts.gets() != self.config.tail_files {
                return Err(format!(
                    "cold_tail_reads expected {} GETs, got {}",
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
                cpu,
            )])
        }
        .await;
        drop(handles);
        drop(cache);
        scoped.finish(measured)
    }

    async fn run_simulated_network(&self) -> Result<Vec<CaseResult>, Error> {
        Ok(vec![
            self.run_net_coalesce_and_merge(&Path::from("network/coalesce.vortex"))
                .await?,
            self.run_net_straggler_raced(
                &Path::from("network/straggler.vortex"),
                RaceStragglers::HEARD as u64,
            )
            .await?,
        ])
    }

    async fn run_net_coalesce_and_merge(&self, path: &Path) -> Result<CaseResult, Error> {
        let scoped = ScopedCacheFiles::prepare(
            self.config,
            self.config.cache_files("t4-net-coalesce.cache"),
        )?;
        let piece_bytes = NonZeroUsize::new(STREAM_PIECE_BYTES).expect("non-zero piece size");
        let counter = Arc::new(RequestCounter::default());
        let counted = Arc::new(CountedStore::new(
            Arc::clone(&self.objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let store = Arc::new(SimulatedStore::new(
            counted,
            NetworkModel::new(
                self.config.net_coalesce_first_byte,
                2_000_000_000,
                4_000_000_000,
            )
            .with_piece_bytes(piece_bytes),
        ));
        let cap = (self.config.net_coalesce_blocks + 4).max(8) * BLOCK_BYTES;
        let cache = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(cap)
            .with_disk_file(&scoped.files()[0], cap)
            .with_direct_io(self.config.direct_io)
            .with_read_policy(FetchRuns::default())
            .with_network_rate(MERGE_CAP_BYTES, Duration::from_secs(1))
            .with_waiting_gets_merged(MERGE_CAP_BYTES)
            .build()?;
        let handle = Arc::new(cache.open_listed(self.objects.head(path).await?));

        let (readers, per_reader, distinct) = (
            self.config.net_coalesce_readers,
            self.config.net_coalesce_reads_per_reader,
            self.config.net_coalesce_blocks,
        );
        let groups = usize::try_from(distinct)? / per_reader;
        let per_group = (readers / groups).max(1);
        let total_ops = (readers * per_reader) as u64;
        // Drive the simulated-network barrier release on a dedicated single-threaded runtime so
        // 64-task wakeup ordering into `GetQueue` is deterministic across 96-core hosts instead
        // of quantizing randomly between 20..22 merged sleep waves.
        let objects = Arc::clone(&self.objects);
        let handle_for_rt = Arc::clone(&handle);
        let measured: Result<CaseResult, Error> = tokio::task::block_in_place(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(async move {
                let ready = Arc::new(Barrier::new(readers + 1));
                let go = Arc::new(Barrier::new(readers + 1));
                let workers: Vec<_> = (0..readers)
                    .map(|id| {
                        let (h, obj, r_bar, g_bar) = (
                            Arc::clone(&handle_for_rt),
                            Arc::clone(&objects),
                            Arc::clone(&ready),
                            Arc::clone(&go),
                        );
                        let base_block = (((id / per_group) % groups) * per_reader) as u64;
                        tokio::spawn(async move {
                            r_bar.wait().await;
                            g_bar.wait().await;
                            try_join_all((0..per_reader).map(|off| {
                                let (h, obj) = (Arc::clone(&h), Arc::clone(&obj));
                                let start = (base_block + off as u64) * BLOCK_BYTES;
                                let range = start..start + BLOCK_BYTES;
                                async move {
                                    Self::timed_read(
                                        &obj,
                                        &h.meta().location,
                                        range.clone(),
                                        h.read(range, None),
                                    )
                                    .await
                                }
                            }))
                            .await
                        })
                    })
                    .collect();

                ready.wait().await;
                let window = MeasurementWindow::start(&counter, &[])?;
                go.wait().await;
                let mut latencies = Vec::with_capacity(usize::try_from(total_ops)?);
                for chunk in Self::drain_workers(workers).await? {
                    latencies.extend(chunk);
                }
                let (elapsed, counts, cpu) = window.finish();
                if counts.gets() == 0
                    || counts.gets() >= distinct
                    || counts.get_bytes() != distinct * BLOCK_BYTES
                {
                    return Err(format!(
                        "net_coalesce_and_merge unexpected GETs={} bytes={}",
                        counts.gets(),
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
                    cpu,
                ))
            })
        });
        drop(handle);
        drop(cache);
        scoped.finish(measured)
    }

    async fn run_net_straggler_raced(
        &self,
        path: &Path,
        warmup_blocks: u64,
    ) -> Result<CaseResult, Error> {
        let scoped = ScopedCacheFiles::prepare(
            self.config,
            self.config.cache_files("t4-net-straggler.cache"),
        )?;
        let piece_bytes = NonZeroUsize::new(STREAM_PIECE_BYTES).expect("non-zero piece size");
        let counter = Arc::new(RequestCounter::default());
        let counted = Arc::new(CountedStore::new(
            Arc::clone(&self.objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let network = NetworkModel::new(
            self.config.net_straggler_first_byte,
            20_000_000_000,
            40_000_000_000,
        )
        .with_piece_bytes(piece_bytes)
        .with_tail_delay(
            NonZeroU64::new(6).expect("non-zero tail cadence"),
            Duration::from_micros(950),
        )
        .with_straggler_every(
            self.config.net_straggler_every,
            self.config.net_straggler_extra_delay,
        );
        let cache = T4Caching::builder(
            Arc::new(SimulatedStore::new(counted, network)) as Arc<dyn ObjectStore>
        )
        .with_memory_capacity(self.config.helper_memory_mib << 20)
        .with_disk_file(&scoped.files()[0], self.config.helper_disk_mib << 20)
        .with_direct_io(self.config.direct_io)
        .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
        .with_read_policy(RaceStragglers::at(0.90))
        .with_sleep(|after| Box::pin(tokio::time::sleep(after)))
        .build()?;
        let handle = Arc::new(cache.open_listed(self.objects.head(path).await?));

        let measured: Result<CaseResult, Error> = async {
            let (wh, wo) = (Arc::clone(&handle), Arc::clone(&self.objects));
            Self::run_indexed_batch(
                0..usize::try_from(warmup_blocks)?,
                self.config.net_straggler_warmup_in_flight,
                move |b| {
                    let (h, obj) = (Arc::clone(&wh), Arc::clone(&wo));
                    async move {
                        let start = b as u64 * BLOCK_BYTES;
                        let range = start..start + BLOCK_BYTES;
                        let bytes = h.read(range.clone(), Some(ReadIntent::Latency)).await?;
                        Self::verify_block(&obj, &h.meta().location, range, &bytes)?;
                        Ok(0)
                    }
                },
            )
            .await?;

            let window = MeasurementWindow::start(&counter, &[])?;
            let (bh, bo) = (Arc::clone(&handle), Arc::clone(&self.objects));
            let latencies = Self::run_indexed_batch(
                0..usize::try_from(self.config.net_straggler_measured_reads)?,
                self.config.net_straggler_in_flight,
                move |off| {
                    let (h, obj) = (Arc::clone(&bh), Arc::clone(&bo));
                    async move {
                        let start = (warmup_blocks + off as u64) * BLOCK_BYTES;
                        let range = start..start + BLOCK_BYTES;
                        Self::timed_read(
                            &obj,
                            &h.meta().location,
                            range.clone(),
                            h.read(range, Some(ReadIntent::Latency)),
                        )
                        .await
                    }
                },
            )
            .await?;
            let (elapsed, counts, cpu) = window.finish();
            Self::verify_straggler_amplification(self.config.net_straggler_measured_reads, counts)?;
            Ok(CaseResult::from_latencies(
                "net_straggler_raced",
                self.config.net_straggler_measured_reads,
                self.config.net_straggler_measured_reads * BLOCK_BYTES,
                counts.get_bytes(),
                counts.gets(),
                elapsed,
                latencies,
                cpu,
            ))
        }
        .await;
        drop(handle);
        drop(cache);
        scoped.finish(measured)
    }

    async fn run_compaction_churn_batch(
        cache: &T4Caching,
        paths: &Arc<Vec<Path>>,
        objects: &Arc<SyntheticObjects>,
        indices: Range<usize>,
        in_flight: usize,
    ) -> Result<Vec<u64>, Error> {
        let (cache, paths, objects) = (cache.clone(), Arc::clone(paths), Arc::clone(objects));
        Self::run_indexed_batch(indices, in_flight, move |idx| {
            let (cache, paths, objects) = (cache.clone(), Arc::clone(&paths), Arc::clone(&objects));
            async move {
                let p = &paths[idx];
                Self::timed_read(
                    &objects,
                    p,
                    0..BLOCK_BYTES,
                    cache.get_range(p, 0..BLOCK_BYTES),
                )
                .await
            }
        })
        .await
    }

    async fn run_compaction_path_churn(&self) -> Result<Vec<CaseResult>, Error> {
        let paths = Arc::new(Self::compaction_churn_paths(self.config));
        let floor_bytes: u64 = paths.iter().map(|p| p.as_ref().len() as u64).sum();
        let fixture = CompactionChurnFixture::open(self.config, &self.objects)?;
        let measured = self.measure_compaction_path_churn(&fixture, &paths).await;
        fixture
            .finish_and_verify_log(self.config, &self.objects, &paths, floor_bytes, measured)
            .await
    }

    async fn measure_compaction_path_churn(
        &self,
        fixture: &CompactionChurnFixture,
        paths: &Arc<Vec<Path>>,
    ) -> Result<CompactionChurnBatchSample, Error> {
        let warmup = usize::try_from(self.config.compaction_warmup_files)?;
        let measured = usize::try_from(self.config.compaction_measured_files)?;
        if warmup > 0 {
            let wb = fixture.counter.counts();
            Self::run_compaction_churn_batch(
                &fixture.cache,
                paths,
                &self.objects,
                0..warmup,
                self.config.compaction_in_flight,
            )
            .await?;
            let wc = fixture.counter.counts().since(&wb);
            if wc.heads() != self.config.compaction_warmup_files
                || wc.gets() != self.config.compaction_warmup_files
            {
                return Err("compaction_path_churn warmup request mismatch".into());
            }
        }
        let counts_before = fixture.counter.counts();
        let cpu_before = ProcessCpuClock::sample();
        let started = Instant::now();
        let latencies = Self::run_compaction_churn_batch(
            &fixture.cache,
            paths,
            &self.objects,
            warmup..paths.len(),
            self.config.compaction_in_flight,
        )
        .await?;
        let batch_elapsed = started.elapsed();
        let batch_cpu_elapsed = ProcessCpuClock::sample().saturating_sub(cpu_before);
        Ok(CompactionChurnBatchSample {
            measured_total: u64::try_from(measured)?,
            expected_bytes: self.config.compaction_measured_files * BLOCK_BYTES,
            counts_before,
            started,
            batch_elapsed,
            cpu_before,
            batch_cpu_elapsed,
            latencies,
        })
    }
}

struct ReportWriter;

impl ReportWriter {
    fn write_csv(path: &FsPath, results: &[CaseResult]) -> Result<(), Error> {
        let mut out = BufWriter::new(File::create(path)?);
        writeln!(out, "{}", CaseResult::CSV_HEADER)?;
        for r in results {
            writeln!(out, "{}", r.csv_row())?;
        }
        Ok(out.flush()?)
    }

    fn write_json(path: &FsPath, results: &[CaseResult]) -> Result<(), Error> {
        let mut out = BufWriter::new(File::create(path)?);
        writeln!(out, "[")?;
        for (i, r) in results.iter().enumerate() {
            writeln!(
                out,
                "{}{}",
                r.json_object(),
                if i + 1 == results.len() { "" } else { "," }
            )?;
        }
        writeln!(out, "]")?;
        Ok(out.flush()?)
    }
}

#[tokio::main(worker_threads = 16)]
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
    if args.scenario.includes(ScenarioFilter::SimulatedNetwork) {
        results.extend(runner.run_simulated_network().await?);
    }
    if args.scenario.includes(ScenarioFilter::CompactionChurn) {
        results.extend(runner.run_compaction_path_churn().await?);
    }
    for r in &results {
        println!("{}", r.summary_line());
    }
    if let Some(p) = &args.out_csv {
        ReportWriter::write_csv(p, &results)?;
    }
    if let Some(p) = &args.out_json {
        ReportWriter::write_json(p, &results)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn smoke_config(dir: &FsPath, keep_files: bool) -> WorkloadConfig {
        let mut raw = vec![
            "tier_workload",
            "--dir",
            dir.to_str().unwrap(),
            "--smoke",
            "--no-direct-io",
        ];
        if keep_files {
            raw.push("--keep-files");
        }
        WorkloadConfig::from_args(&Args::parse_from(raw))
    }

    #[test]
    fn config_paths_affinity_and_keep_files() {
        let root = tempfile::tempdir().unwrap();
        let cfg = smoke_config(root.path(), false);
        let paths = WorkloadRunner::tail_paths(&cfg);
        assert_eq!(paths.len() as u64, cfg.tail_warmup_files + cfg.tail_files);
        assert!(paths[0].as_ref().ends_with(".parquet"));
        assert!(paths[1].as_ref().ends_with(".vortex"));

        let full_cfg =
            WorkloadConfig::from_args(&Args::parse_from(["tier_workload", "--dir", "/tmp/u"]));
        assert_eq!(full_cfg.bypass_fixtures, 16);
        assert_eq!(
            full_cfg.bypass_warmup_reads % full_cfg.bypass_workers as u64,
            0
        );

        let cache = root.path().join("t4-tail.cache");
        std::fs::write(&cache, vec![1u8; 4096]).unwrap();
        smoke_config(root.path(), true)
            .finish_files(std::slice::from_ref(&cache))
            .unwrap();
        assert!(cache.exists());
        cfg.finish_files(std::slice::from_ref(&cache)).unwrap();
        assert!(!cache.exists());

        let affinity = CpuAffinity::from_process().unwrap();
        std::thread::spawn(move || affinity.pin_current_thread(0).unwrap())
            .join()
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_bypass_and_fixture_cleanup_invariants() {
        let root = tempfile::tempdir().unwrap();
        let config = smoke_config(root.path(), true);
        let runner = WorkloadRunner::new(&config, ScenarioFilter::ColdBypass);
        let results = runner.run_cold_bypass().await.unwrap();
        let expected_ops = config.bypass_fixtures as u64 * config.bypass_reads_per_fixture;
        assert_eq!(results[0].name, "cold_point_4k_bypass");
        assert_eq!(results[0].source_gets, expected_ops);
        assert_eq!(results[0].fetched_bytes, expected_ops * POINT_BYTES);
        assert!(root.path().join("t4-widen.cache").exists());

        // Non-divisible worker counts & error cleanup.
        let sub_root = tempfile::tempdir().unwrap();
        let mut odd_cfg = smoke_config(sub_root.path(), false);
        odd_cfg.bypass_fixtures = 1;
        odd_cfg.bypass_warmup_reads = 5;
        odd_cfg.bypass_reads_per_fixture = 11;
        let odd_res = WorkloadRunner::new(&odd_cfg, ScenarioFilter::ColdBypass)
            .run_cold_point_bypass()
            .await
            .unwrap();
        assert_eq!(odd_res.ops, 11);

        let missing_obj = Arc::new(WorkloadRunner::build_objects(
            &odd_cfg,
            ScenarioFilter::ColdTail,
        ));
        assert!(
            SingleFileFixture::open_cold_point(
                &odd_cfg,
                &missing_obj,
                "err.cache",
                8,
                16,
                Some(64 << 10)
            )
            .await
            .is_err()
        );
        assert!(!sub_root.path().join("err.cache").exists());
    }

    #[test]
    fn pinned_workers_propagate_setup_and_coordinator_panics_without_deadlocking() {
        let affinity = CpuAffinity::from_process().unwrap();
        let probe = HostProbe::new(&[]).unwrap();
        let counter = RequestCounter::default();
        let measured_ran = AtomicUsize::new(0);
        let err = PinnedWorkers::new("setup_panic", 4, &affinity)
            .run(
                &counter,
                &probe,
                0,
                |id, _| {
                    if id == 1 {
                        panic!("worker panic");
                    }
                    Ok(())
                },
                || Ok(()),
                |_, _, _, _| {
                    measured_ran.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                },
            )
            .err()
            .unwrap();
        assert!(err.to_string().contains("panicked"));
        assert_eq!(measured_ran.load(Ordering::Relaxed), 0);

        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = PinnedWorkers::new("coord_panic", 4, &affinity).run(
                &counter,
                &probe,
                0,
                |_, _| Ok(()),
                || -> Result<(), Error> { panic!("coord panic") },
                |_, _, _, _| Ok(()),
            );
        }));
        assert!(unwind.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compaction_path_churn_and_replay_verification() {
        let root = tempfile::tempdir().unwrap();
        let cfg = smoke_config(root.path(), false);
        let runner = WorkloadRunner::new(&cfg, ScenarioFilter::CompactionChurn);
        let results = runner.run_compaction_path_churn().await.unwrap();
        assert_eq!(results[0].name, "compaction_path_churn");
        assert!(
            results[0]
                .durable_gb_per_s
                .is_some_and(|g| g > 0.0 && g <= results[0].gb_per_s())
        );
        assert!(results[0].json_object().contains("\"durable_gb_per_s\":"));
        assert!(!root.path().join("t4-compaction-churn.cache").exists());

        // Online compaction error surfaces on shutdown and cleans up files.
        let fail_root = tempfile::tempdir().unwrap();
        let fail_cfg = smoke_config(fail_root.path(), false);
        let fail_runner = WorkloadRunner::new(&fail_cfg, ScenarioFilter::CompactionChurn);
        let paths = Arc::new(WorkloadRunner::compaction_churn_paths(&fail_cfg));
        let floor: u64 = paths.iter().map(|p| p.as_ref().len() as u64).sum();
        let fixture = CompactionChurnFixture::open(&fail_cfg, &fail_runner.objects).unwrap();
        let log_tmp = fail_root.path().join("t4-compaction-churn.cache.log.tmp");
        std::fs::create_dir(&log_tmp).unwrap();
        let measured = fail_runner
            .measure_compaction_path_churn(&fixture, &paths)
            .await;
        std::fs::remove_dir(&log_tmp).unwrap();
        let err = fixture
            .finish_and_verify_log(&fail_cfg, &fail_runner.objects, &paths, floor, measured)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("persistence failure"));
        assert!(!fail_root.path().join("t4-compaction-churn.cache").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn straggler_amplification_and_worker_drain() {
        let root = tempfile::tempdir().unwrap();
        let cfg = smoke_config(root.path(), false);
        let res = WorkloadRunner::new(&cfg, ScenarioFilter::SimulatedNetwork)
            .run_simulated_network()
            .await
            .unwrap();
        let straggler = res
            .iter()
            .find(|r| r.name == "net_straggler_raced")
            .unwrap();
        assert!(straggler.p99_ns > 0 && straggler.source_gets > straggler.ops);

        let completed = Arc::new(AtomicUsize::new(0));
        let c_ref = Arc::clone(&completed);
        let err = WorkloadRunner::run_indexed_batch(0..16, 4, move |idx| {
            let c = Arc::clone(&c_ref);
            async move {
                if idx == 0 {
                    return Err("idx 0 failed".into());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                c.fetch_add(1, Ordering::Relaxed);
                Ok(idx as u64)
            }
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("idx 0 failed"));
        assert_eq!(completed.load(Ordering::Acquire), 15);
    }
}
