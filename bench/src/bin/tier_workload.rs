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
//!
//! ```text
//! cargo run --release -p t4-bench --bin tier_workload -- \
//!     --dir /mnt/t4/0 --dir /mnt/t4/1 --out-json workload.json
//! ```

use std::fs::File;
use std::io::{BufWriter, ErrorKind, Write};
use std::ops::Range;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::{Parser, ValueEnum};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use t4::policy::{ClockPolicy, FetchRuns};
use t4::{PAGE_SIZE_U64, T4Caching};
use t4_bench::Error;
use t4_bench::host_counters::{HostCounters, HostProbe};
use t4_bench::request_cost::{CountedStore, RequestCounter};
use t4_bench::synthetic_objects::SyntheticObjects;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const BLOCK_BYTES: u64 = 1 << 20;
const POINT_BYTES: u64 = 4 << 10;
const UNALIGNED_OFFSET: u64 = 137;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum ScenarioFilter {
    All,
    SpilloverScan,
    ColdBypass,
    ColdTail,
    WarmRam,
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
    spillover_ram_mib: u64,
    spillover_blocks: u64,
    spillover_file_blocks: u64,
    spillover_in_flight: usize,
    bypass_reads: u64,
    bypass_in_flight: usize,
    helper_memory_mib: u64,
    helper_disk_mib: u64,
    tail_files: u64,
    tail_in_flight: usize,
    warm_blocks: u64,
    warm_4k_iters: u64,
    warm_1m_iters: u64,
}

impl WorkloadConfig {
    fn from_args(args: &Args) -> Self {
        if args.smoke {
            Self {
                dirs: args.dir.clone(),
                direct_io: !args.no_direct_io,
                keep_page_cache: args.keep_page_cache,
                spillover_ram_mib: 8,
                spillover_blocks: 16,
                spillover_file_blocks: 4,
                spillover_in_flight: 8,
                bypass_reads: 32,
                bypass_in_flight: 8,
                helper_memory_mib: 8,
                helper_disk_mib: 16,
                tail_files: 8,
                tail_in_flight: 4,
                warm_blocks: 4,
                warm_4k_iters: 1_000,
                warm_1m_iters: 128,
            }
        } else {
            Self {
                dirs: args.dir.clone(),
                direct_io: !args.no_direct_io,
                keep_page_cache: args.keep_page_cache,
                spillover_ram_mib: 256,
                spillover_blocks: 4_096,
                spillover_file_blocks: 64,
                spillover_in_flight: 64,
                bypass_reads: 4_096,
                bypass_in_flight: 64,
                helper_memory_mib: 64,
                helper_disk_mib: 128,
                tail_files: 512,
                tail_in_flight: 32,
                warm_blocks: 32,
                warm_4k_iters: 100_000,
                warm_1m_iters: 16_384,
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
            "{:<26} {:>7.2} GB/s ({:>9.0} ops/s) in {:>7.1} ms | p50 {:>8} ns, p99 {:>8} ns | GETs {:>5}, fetched {:.2} MiB / asked {:.2} MiB",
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

struct WorkloadRunner<'a> {
    config: &'a WorkloadConfig,
}

impl<'a> WorkloadRunner<'a> {
    fn new(config: &'a WorkloadConfig) -> Self {
        Self { config }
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

        let file_count = self
            .config
            .spillover_blocks
            .div_ceil(self.config.spillover_file_blocks);
        let paths: Vec<Path> = (0..file_count)
            .map(|index| Path::from(format!("spillover/part-{index:04}.vortex")))
            .collect();
        let objects = Arc::new(SyntheticObjects::new((0..file_count).map(|index| {
            let blocks = self
                .config
                .spillover_file_blocks
                .min(self.config.spillover_blocks - index * self.config.spillover_file_blocks);
            (paths[index as usize].clone(), blocks * BLOCK_BYTES)
        })));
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
        WorkloadConfig::remove_files(&cache_files)?;
        Ok(results)
    }

    async fn run_cold_bypass(&self) -> Result<Vec<CaseResult>, Error> {
        let mut results = Vec::with_capacity(2);
        for (bypass, name) in [
            (true, "cold_point_4k_bypass"),
            (false, "cold_point_4k_widen"),
        ] {
            let cache_files = self.config.cache_files("t4-bypass.cache");
            WorkloadConfig::remove_files(&cache_files)?;

            let path = Path::from("vectors/embeddings.vortex");
            let total_size = self.config.bypass_reads * BLOCK_BYTES;
            let objects = Arc::new(SyntheticObjects::new([(path.clone(), total_size)]));
            let counter = Arc::new(RequestCounter::default());
            let store = Arc::new(CountedStore::new(
                Arc::clone(&objects) as Arc<dyn ObjectStore>,
                Arc::clone(&counter),
            ));

            let mut builder = T4Caching::builder(store as Arc<dyn ObjectStore>)
                .with_memory_capacity(self.config.helper_memory_mib << 20)
                .with_disk_file(&cache_files[0], self.config.helper_disk_mib << 20)
                .with_direct_io(self.config.direct_io);
            if bypass {
                builder = builder.with_placement_policy(|sizes| {
                    ClockPolicy::new(sizes.memory_chunks(), sizes.disk_chunks())
                        .with_bypass_below(64 << 10)
                });
            }
            let cache = builder.build()?;
            let meta = objects.head(&path).await?;
            let handle = Arc::new(cache.open_listed(meta));

            let probe = HostProbe::new(&[])?;
            let counts_before = counter.counts();
            let counters_before = probe.sample();
            let started = Instant::now();
            let next = Arc::new(AtomicUsize::new(0));
            let total = usize::try_from(self.config.bypass_reads)?;
            let workers: Vec<_> = (0..self.config.bypass_in_flight)
                .map(|_| {
                    let (handle, objects, next) =
                        (Arc::clone(&handle), Arc::clone(&objects), Arc::clone(&next));
                    tokio::spawn(async move {
                        let mut latencies = Vec::new();
                        loop {
                            let block = next.fetch_add(1, Ordering::Relaxed);
                            if block >= total {
                                return Ok::<_, Error>(latencies);
                            }
                            let start = block as u64 * BLOCK_BYTES + UNALIGNED_OFFSET;
                            let range = start..start + POINT_BYTES;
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

            let asked_bytes = self.config.bypass_reads * POINT_BYTES;
            if bypass {
                if counts.gets() != self.config.bypass_reads {
                    return Err(format!(
                        "cold_bypass expected {} GETs, got {}",
                        self.config.bypass_reads,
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
                // Verify zero RAM pollution across every bypassed block.
                for block in 0..self.config.bypass_reads {
                    let start = block * BLOCK_BYTES + UNALIGNED_OFFSET;
                    if handle.try_read_memory(start..start + POINT_BYTES).is_some() {
                        return Err(format!(
                            "cold_bypass unexpectedly cached block {block} in memory"
                        )
                        .into());
                    }
                }
                // Re-read first, middle, and last bypassed blocks to verify neither RAM nor disk
                // admitted them (each re-read must issue a fresh exact-range source GET).
                let probe_blocks = [
                    0,
                    self.config.bypass_reads / 2,
                    self.config.bypass_reads - 1,
                ];
                let probe_before = counter.counts();
                for block in probe_blocks {
                    let start = block * BLOCK_BYTES + UNALIGNED_OFFSET;
                    let range = start..start + POINT_BYTES;
                    let bytes = handle.read(range.clone(), None).await?;
                    Self::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                }
                let probe_counts = counter.counts().since(&probe_before);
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
            }

            let samples = LatencySamples::from_unsorted(latencies);
            results.push(CaseResult {
                name,
                ops: self.config.bypass_reads,
                asked_bytes,
                fetched_bytes: counts.get_bytes(),
                source_gets: counts.gets(),
                elapsed,
                p50_ns: samples.percentile(0.50),
                p99_ns: samples.percentile(0.99),
                max_ns: samples.percentile(1.00),
                cpu_seconds: Self::cpu_seconds(moved.as_ref()),
            });

            drop(handle);
            drop(cache);
            WorkloadConfig::remove_files(&cache_files)?;
        }
        Ok(results)
    }

    async fn run_cold_tail_reads(&self) -> Result<Vec<CaseResult>, Error> {
        let cache_files = self.config.cache_files("t4-tail.cache");
        WorkloadConfig::remove_files(&cache_files)?;

        let file_size = 4 * BLOCK_BYTES;
        let paths: Vec<Path> = (0..self.config.tail_files)
            .map(|index| {
                let ext = if index % 2 == 0 { "parquet" } else { "vortex" };
                Path::from(format!("tables/part-{index:04}.{ext}"))
            })
            .collect();
        let objects = Arc::new(SyntheticObjects::new(
            paths.iter().map(|path| (path.clone(), file_size)),
        ));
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

        let probe = HostProbe::new(&[])?;
        let counts_before = counter.counts();
        let counters_before = probe.sample();
        let started = Instant::now();
        let next = Arc::new(AtomicUsize::new(0));
        let total = handles.len();
        let tail_range = file_size - POINT_BYTES..file_size;
        let workers: Vec<_> = (0..self.config.tail_in_flight)
            .map(|_| {
                let (handles, objects, next, tail_range) = (
                    Arc::clone(&handles),
                    Arc::clone(&objects),
                    Arc::clone(&next),
                    tail_range.clone(),
                );
                tokio::spawn(async move {
                    let mut latencies = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        if index >= total {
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
        WorkloadConfig::remove_files(&cache_files)?;
        Ok(vec![result])
    }

    async fn run_warm_ram_reads(&self) -> Result<Vec<CaseResult>, Error> {
        let cache_files = self.config.cache_files("t4-warm.cache");
        WorkloadConfig::remove_files(&cache_files)?;

        let path = Path::from("warm/hot.vortex");
        let file_size = self.config.warm_blocks * BLOCK_BYTES;
        let objects = Arc::new(SyntheticObjects::new([(path.clone(), file_size)]));
        let counter = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(&objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        ));
        let memory_bytes = (self.config.warm_blocks + 4).max(8) * BLOCK_BYTES;
        let cache = T4Caching::builder(store as Arc<dyn ObjectStore>)
            .with_memory_capacity(memory_bytes)
            .with_disk_file(&cache_files[0], memory_bytes)
            .with_direct_io(self.config.direct_io)
            .build()?;
        let meta = objects.head(&path).await?;
        let handle = cache.open_listed(meta);

        // Warm every block into RAM.
        for block in 0..self.config.warm_blocks {
            let start = block * BLOCK_BYTES;
            let bytes = handle.read(start..start + BLOCK_BYTES, None).await?;
            Self::assert_aligned(&bytes, start, BLOCK_BYTES)?;
        }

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
            let counts_before = counter.counts();
            let counters_before = probe.sample();
            let mut latencies = Vec::with_capacity(usize::try_from(iters)?);
            let started = Instant::now();
            for iter in 0..iters {
                let block = iter % self.config.warm_blocks;
                let start = block * BLOCK_BYTES + offset_within;
                let range = start..start + len;
                let op_start = Instant::now();
                let bytes = if sync_probe {
                    handle
                        .try_read_memory(range.clone())
                        .ok_or_else(|| format!("{name}: unexpected RAM miss at {range:?}"))?
                } else {
                    handle.read(range.clone(), None).await?
                };
                latencies.push(u64::try_from(op_start.elapsed().as_nanos()).unwrap_or(u64::MAX));
                Self::assert_aligned(&bytes, start, len)?;
                std::hint::black_box(bytes);
            }
            let elapsed = started.elapsed();
            let counts = counter.counts().since(&counts_before);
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

        drop(handle);
        drop(cache);
        WorkloadConfig::remove_files(&cache_files)?;
        Ok(results)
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
    let runner = WorkloadRunner::new(&config);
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
