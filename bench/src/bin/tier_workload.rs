#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
#![expect(
    clippy::expect_used,
    reason = "The benchmark must stop if a fixture or measurement fails."
)]
//! Self-contained multi-tier async workload benchmarks and structural guardrails over `SyntheticObjects`:
//!
//! - `spillover-scan`: scans larger than RAM with default `ClockPolicy`, verifying 0 refetches on
//!   pass 2 (issue #79) while exercising real multi-drive NVMe `io_uring` + `O_DIRECT`.
//! - `clock-hot-scan`: second disk hits promote a hot set while a scan touches each cold block once.
//! - `cold-bypass`: sparse 4 KiB cold point reads with `ClockPolicy::with_bypass_below` vs default
//!   1 MiB widening, verifying exact byte transfer and zero cache pollution (issue #78).
//! - `cold-tail`: cold footer reads on `.parquet` and `.vortex` files with default `FetchRuns`,
//!   verifying strictly 1 GET per file (issue #83).
//! - `sparse-ranges`: cold multi-range reads on each side of the 1 MiB gap threshold.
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
use std::io::BufWriter;
use std::io::ErrorKind;
use std::io::Write;
use std::num::NonZeroU64;
use std::ops::Range;
use std::path::Path as FsPath;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use clap::Parser;
use clap::ValueEnum;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use t4::__internal::policy::Admit;
use t4::__internal::policy::FetchRuns;
use t4::__internal::policy::FixedPlacementPolicy;
use t4::FileHandle;
use t4::T4Caching;
use t4_bench::Error;
#[cfg(test)]
use t4_bench::host_counters::HostProbe;
use t4_bench::host_counters::PageCache;
use t4_bench::host_counters::ProcessCpuClock;
use t4_bench::request_cost::CountedStore;
use t4_bench::request_cost::RequestCounter;
use t4_bench::request_cost::RequestCounts;
use t4_bench::sparse_ranges::SparseGap;
use t4_bench::synthetic_objects::SyntheticObjects;

#[path = "tier_workload/cold_point.rs"]
mod cold_point;
#[path = "tier_workload/compaction_churn.rs"]
mod compaction_churn;
#[path = "tier_workload/pinned_workers.rs"]
mod pinned_workers;
#[path = "tier_workload/read_batch.rs"]
mod read_batch;
#[path = "tier_workload/simulated_network.rs"]
mod simulated_network;
#[cfg(test)]
#[path = "tier_workload/tests.rs"]
mod tests;

use read_batch::ReadBatch;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const BLOCK_BYTES: u64 = 1 << 20;
const POINT_BYTES: u64 = 4 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum ScenarioFilter {
    All,
    SpilloverScan,
    ClockHotScan,
    ColdBypass,
    ColdTail,
    SparseRanges,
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
    smoke: bool,
    dirs: Vec<PathBuf>,
    direct_io: bool,
    keep_page_cache: bool,
    keep_files: bool,
    spillover_ram_mib: u64,
    spillover_blocks: u64,
    spillover_file_blocks: u64,
    spillover_in_flight: usize,
    clock_ram_mib: u64,
    clock_blocks: u64,
    clock_quiesce_settle: Duration,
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
    net_straggler_tail_delay: Duration,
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
        let clock_ram_mib = pick_u64(8, 64);
        Self {
            smoke: args.smoke,
            dirs: args.dir.clone(),
            direct_io: !args.no_direct_io,
            keep_page_cache: args.keep_page_cache,
            keep_files: args.keep_files,
            spillover_ram_mib: pick_u64(8, 256),
            spillover_blocks: pick_u64(16, 4_096),
            spillover_file_blocks: pick_u64(4, 64),
            spillover_in_flight: pick_usize(8, 64),
            clock_ram_mib,
            clock_blocks: pick_u64(2, 16) * clock_ram_mib,
            clock_quiesce_settle: Duration::from_millis(pick_u64(0, 50)),
            bypass_fixtures: pick_usize(2, 32),
            bypass_warmup_reads: pick_u64(8, 512),
            bypass_reads_per_fixture: pick_u64(32, 2_560),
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
            // With eight reads in flight, at least 88 finish before read 96.
            // They replace all 64 warmup samples before the last smoke straggler.
            net_straggler_measured_reads: pick_u64(96, 128),
            net_straggler_warmup_in_flight: pick_usize(8, 32),
            net_straggler_in_flight: 8,
            net_straggler_first_byte: Duration::from_millis(pick_u64(20, 2)),
            net_straggler_tail_delay: Duration::from_micros(pick_u64(10_000, 950)),
            net_straggler_extra_delay: Duration::from_millis(pick_u64(160, 40)),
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
            drop(self.config.finish_files(&self.files));
        }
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
            Some(value) => self.f64_field(k, value, prec),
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
    counts_before: RequestCounts,
    cpu_before: Duration,
    started: Instant,
}

impl<'a> MeasurementWindow<'a> {
    fn start(counter: &'a RequestCounter, _dirs: &[PathBuf]) -> Result<Self, Error> {
        Ok(Self {
            counter,
            counts_before: counter.counts(),
            cpu_before: ProcessCpuClock::sample(),
            started: Instant::now(),
        })
    }

    fn elapsed(&self) -> (Duration, Duration) {
        let elapsed = self.started.elapsed();
        let cpu = ProcessCpuClock::sample().saturating_sub(self.cpu_before);
        (elapsed, cpu)
    }

    fn finish(self) -> (Duration, RequestCounts, Option<f64>) {
        let (elapsed, cpu) = self.elapsed();
        let counts = self.counter.counts().since(&self.counts_before);
        (elapsed, counts, Some(cpu.as_secs_f64()))
    }
}

struct PassRead {
    handle: FileHandle,
    range: Range<u64>,
    output: OnceLock<Bytes>,
}

impl PassRead {
    fn new(handle: &FileHandle, range: Range<u64>) -> Self {
        Self {
            handle: handle.clone(),
            range,
            output: OnceLock::new(),
        }
    }

    async fn read(&self) -> Result<u64, Error> {
        let start = Instant::now();
        let bytes = self.handle.read(self.range.clone(), None).await?;
        let elapsed = start.elapsed();
        self.output.set(bytes).expect("one worker per read");
        Ok(u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX).max(1))
    }

    fn verify(&self, objects: &SyntheticObjects) -> Result<(), Error> {
        ReadBatch::verify_block(
            objects,
            &self.handle.meta().location,
            self.range.clone(),
            self.output.get().expect("all workers finished"),
        )
    }
}

struct WorkloadRunner<'a> {
    config: &'a WorkloadConfig,
    objects: Arc<SyntheticObjects>,
}

impl<'a> WorkloadRunner<'a> {
    const TAIL_FILE_SIZE: u64 = 4 * BLOCK_BYTES;

    fn new(config: &'a WorkloadConfig, scenario: ScenarioFilter) -> Self {
        Self {
            config,
            objects: Arc::new(Self::build_objects(config, scenario)),
        }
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
        if scenario.includes(ScenarioFilter::ClockHotScan) {
            entries.push((
                Path::from("clock.vortex"),
                config.clock_blocks * BLOCK_BYTES,
            ));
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
        if scenario.includes(ScenarioFilter::SparseRanges) {
            entries.extend(Self::sparse_paths(config).map(|path| (path, SparseGap::SPAN_BYTES)));
        }
        if scenario.includes(ScenarioFilter::SimulatedNetwork) {
            entries.extend(Self::straggler_warmup_objects());
            entries.push((
                Path::from("network/coalesce.vortex"),
                config.net_coalesce_blocks * BLOCK_BYTES,
            ));
            entries.push((
                Path::from("network/straggler.vortex"),
                config.net_straggler_measured_reads * BLOCK_BYTES,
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

    async fn open_handles(
        &self,
        cache: &T4Caching,
        paths: &[Path],
    ) -> Result<Vec<FileHandle>, Error> {
        let mut handles = Vec::with_capacity(paths.len());
        for path in paths {
            handles.push(cache.open_listed(self.objects.head(path).await?));
        }
        Ok(handles)
    }

    /// Keep at most `batch_limit` live outputs per batch (`1024` = 1 GiB by default, as in `cold_reads`).
    /// Both clocks stop before byte checks and buffer release.
    async fn measure_pass(
        &self,
        name: &'static str,
        counter: &RequestCounter,
        in_flight: usize,
        reads: impl Iterator<Item = PassRead>,
    ) -> Result<CaseResult, Error> {
        self.measure_pass_batched(name, counter, in_flight, 1024, reads)
            .await
    }

    async fn measure_pass_batched(
        &self,
        name: &'static str,
        counter: &RequestCounter,
        in_flight: usize,
        batch_limit: usize,
        reads: impl Iterator<Item = PassRead>,
    ) -> Result<CaseResult, Error> {
        let batch_limit = batch_limit.max(1);
        let mut reads = reads.peekable();
        let before = counter.counts();
        let mut elapsed = Duration::ZERO;
        let mut cpu = Duration::ZERO;
        let mut latencies = Vec::new();
        let mut asked = 0;
        while reads.peek().is_some() {
            let batch = Arc::new(reads.by_ref().take(batch_limit).collect::<Vec<_>>());
            let work = Arc::clone(&batch);
            let window = MeasurementWindow::start(counter, &[])?;
            let times = ReadBatch::run_indexed(0..batch.len(), in_flight, move |index| {
                let work = Arc::clone(&work);
                async move { work[index].read().await }
            })
            .await?;
            let (wall_time, cpu_time) = window.elapsed();
            elapsed += wall_time;
            cpu += cpu_time;
            latencies.extend(times);
            for read in batch.iter() {
                read.verify(&self.objects)?;
                asked += read.range.end - read.range.start;
            }
        }
        let counts = counter.counts().since(&before);
        Ok(CaseResult::from_latencies(
            name,
            latencies.len() as u64,
            asked,
            counts.get_bytes(),
            counts.gets(),
            elapsed,
            latencies,
            Some(cpu.as_secs_f64()),
        ))
    }

    async fn run_clock_hot_scan(&self) -> Result<CaseResult, Error> {
        let ram = self.config.clock_ram_mib;
        let blocks = self.config.clock_blocks;
        let hot = ram / 4;
        let dir = &self.config.dirs[0];
        let disk = dir.join("t4-clock.cache");
        let log = dir.join("t4-clock.log");
        let scoped = ScopedCacheFiles::prepare(
            self.config,
            vec![disk.clone(), log.clone(), dir.join("t4-clock.log.tmp")],
        )?;
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::<SyntheticObjects>::clone(&self.objects),
            Arc::clone(&counter),
        ));
        let builder = || {
            T4Caching::builder(Arc::<CountedStore>::clone(&store))
                .with_memory_capacity(ram * BLOCK_BYTES)
                .with_disk_file(&disk, (blocks + 8) * BLOCK_BYTES)
                .with_direct_io(self.config.direct_io)
                .with_log_file(&log)
        };
        let meta = self.objects.head(&Path::from("clock.vortex")).await?;
        let range = |block| block * BLOCK_BYTES..(block + 1) * BLOCK_BYTES;

        // Reopen with default CLOCK so no pending writes or memory hits can prime the scan.
        {
            let seed = builder()
                .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
                .build()?;
            let file = seed.open_listed(meta.clone());
            ReadBatch::run_indexed(
                0..usize::try_from(blocks)?,
                self.config.spillover_in_flight,
                move |idx| {
                    let file = file.clone();
                    async move {
                        file.read(range(idx as u64), None).await?;
                        Ok(0)
                    }
                },
            )
            .await?;
            seed.shutdown().await?;
        }
        PageCache::quiesce_writes(
            &[disk.as_path(), log.as_path()],
            self.config.clock_quiesce_settle,
        )?;
        let cache = builder().build()?;
        let file = cache.open_listed(meta);
        // Prime the hot set and one extra block. The scan visits that extra block
        // exactly once, so its final residency proves promotion on hit two.
        for block in 0..=hot {
            let bytes = file.read(range(block), None).await?;
            ReadBatch::verify_block(&self.objects, &file.meta().location, range(block), &bytes)?;
            if file.try_read_memory(range(block)).is_some() {
                return Err("CLOCK promoted a block on its first hit".into());
            }
        }
        // Release outputs after each hot cycle (`2 * hot` reads) so `PassRead` neither pins hot
        // `CallerPins` chunks across cold scan cycles nor faults 500+ MiB of cold buffers at once.
        let cycle_batch = usize::try_from(2 * hot.max(1))?;
        let reads = (hot..blocks)
            .flat_map(|cold| [cold % hot, cold])
            .map(|block| PassRead::new(&file, range(block)));
        let result = self
            .measure_pass_batched("clock_hot_scan", &counter, 1, cycle_batch, reads)
            .await?;
        if result.source_gets != 0 {
            return Err("CLOCK scan refetched a disk block".into());
        }
        for block in 0..blocks {
            if file.try_read_memory(range(block)).is_some() != (block <= hot) {
                return Err(format!("unexpected CLOCK residency for block {block}").into());
            }
        }
        drop(file);
        drop(cache);
        scoped.finish(Ok(result))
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
                let reads = (0..total).map(|block| {
                    let start = (block % file_blocks) as u64 * BLOCK_BYTES;
                    PassRead::new(&handles[block / file_blocks], start..start + BLOCK_BYTES)
                });
                let result = self
                    .measure_pass(name, &counter, self.config.spillover_in_flight, reads)
                    .await?;
                if pass_idx == 1 && result.source_gets != 0 {
                    return Err(format!(
                        "spillover_scan pass 2 issued {} GETs",
                        result.source_gets
                    )
                    .into());
                }
                results.push(result);
            }
            Ok(results)
        }
        .await;
        drop(handles);
        drop(cache);
        scoped.finish(measured)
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
            let reads = indices.map(|idx| PassRead::new(&handles[idx], tail_range.clone()));
            self.measure_pass(
                "cold_tail_default_4k",
                &counter,
                self.config.tail_in_flight,
                reads,
            )
        };

        let measured: Result<Vec<CaseResult>, Error> = async {
            if warmup > 0
                && run_batch(0..warmup).await?.source_gets != self.config.tail_warmup_files
            {
                return Err("cold_tail_reads warmup expected 1 GET/file".into());
            }
            let result = run_batch(warmup..handles.len()).await?;
            if result.source_gets != self.config.tail_files {
                return Err(format!(
                    "cold_tail_reads expected {} GETs, got {}",
                    self.config.tail_files, result.source_gets
                )
                .into());
            }
            Ok(vec![result])
        }
        .await;
        drop(handles);
        drop(cache);
        scoped.finish(measured)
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
    if args.scenario.includes(ScenarioFilter::ClockHotScan) {
        results.push(runner.run_clock_hot_scan().await?);
    }
    if args.scenario.includes(ScenarioFilter::ColdBypass) {
        results.extend(runner.run_cold_bypass().await?);
    }
    if args.scenario.includes(ScenarioFilter::ColdTail) {
        results.extend(runner.run_cold_tail_reads().await?);
    }
    if args.scenario.includes(ScenarioFilter::SparseRanges) {
        for gap in SparseGap::BOTH {
            results.push(runner.run_sparse_ranges(gap).await?);
        }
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
