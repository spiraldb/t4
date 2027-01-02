#![expect(
    clippy::cast_possible_truncation,
    reason = "The workload uses bounded sizes and low bits for sample data."
)]
#![expect(
    clippy::expect_used,
    reason = "The benchmark must stop if a fixture or measurement fails."
)]
//! Dropping the page cache takes root:
//!
//! ```text
//! cargo build --release -p t4-bench --bin cold_reads
//! sudo target/release/cold_reads --cache t4 --dir /mnt/raid/cold --out t4.csv
//! ```

use std::fs::File;
use std::io::BufWriter;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use clap::Parser;
use t4_bench::Error;
use t4_bench::block_store::BlockStore;
use t4_bench::disk_caches::Blocks;
use t4_bench::disk_caches::DiskCache;
use t4_bench::disk_caches::DiskCacheKind;
use t4_bench::host_counters::HostCounters;
use t4_bench::host_counters::HostProbe;
use t4_bench::host_counters::PageCache;
use t4_bench::host_counters::ProcessCpuClock;
use t4_bench::request_cost::CountedStore;
use t4_bench::request_cost::RequestCounter;
use t4_bench::sparse_ranges::SparseGap;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
struct Args {
    /// The cache to read.
    #[arg(long, value_enum)]
    cache: DiskCacheKind,
    /// Directory for cache files (repeatable; one cache file per directory for multi-drive striping).
    #[arg(long, required = true)]
    dir: Vec<PathBuf>,
    /// The 1 MiB blocks the cache holds and each pass reads: 128 GiB unless set.
    #[arg(long, default_value_t = 128 << 10)]
    blocks: u64,
    /// Bytes read per block during each timed pass (`1..=1048576`; 4096 for QD=1 point reads).
    #[arg(
        long,
        default_value_t = Blocks::SIZE,
        default_value_if("sparse_gap", clap::builder::ArgPredicate::IsPresent, "4096")
    )]
    read_bytes: u64,
    /// Read eight 4 KiB pages per request. The gap is 1 MiB minus (bridge) or plus (split) 4 KiB.
    #[arg(long, value_enum)]
    sparse_gap: Option<SparseGap>,
    /// Use eight blocks and one pass at queue depth one. Keep the page cache.
    #[arg(long)]
    smoke: bool,
    /// Reads in flight at once (1 for QD=1 disk latency, 128 for saturated throughput).
    #[arg(long, default_value_t = 128)]
    in_flight: usize,
    /// The io_uring depth of t4 and tuned foyer; each's default (64) unless set.
    #[arg(long)]
    io_depth: Option<u32>,
    /// Cold passes over every block.
    #[arg(long, default_value_t = 5)]
    passes: u64,
    /// Seeds each pass's read order.
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Don't drop the page cache, for a smoke test without root; passes then aren't cold.
    #[arg(long)]
    keep_page_cache: bool,
    /// The CSV to write, a row a pass.
    #[arg(long)]
    out: PathBuf,
    /// The variant's name in the CSV; the cache's unless set.
    #[arg(long)]
    label: Option<String>,
}

struct DriveRequests {
    devices: Vec<String>,
}

#[derive(Clone, Copy)]
struct DriveSample {
    requests: u64,
    bytes: u64,
    /// Summed over requests, so divided by wall time it is the mean in flight.
    queued_ms: u64,
}

impl DriveRequests {
    fn new(dirs: &[PathBuf]) -> Result<Self, Error> {
        use std::os::unix::fs::MetadataExt;
        let diskstats = std::fs::read_to_string("/proc/diskstats").unwrap_or_default();
        let mut dev_numbers: Vec<(u64, u64)> = dirs
            .iter()
            .map(|dir| Ok(Self::device_numbers(std::fs::metadata(dir)?.dev())))
            .collect::<Result<_, Error>>()?;
        dev_numbers.sort_unstable();
        dev_numbers.dedup();

        let mut devices = Vec::new();
        for numbers in dev_numbers {
            if let Some(name) = Self::device_name(&diskstats, numbers) {
                devices.extend(Self::leaf_devices(name));
            }
        }
        devices.sort_unstable();
        devices.dedup();
        Ok(Self { devices })
    }

    fn device_numbers(dev: u64) -> (u64, u64) {
        let major = ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff);
        let minor = (dev & 0xff) | ((dev >> 12) & !0xff);
        (major, minor)
    }

    fn device_name(diskstats: &str, (major, minor): (u64, u64)) -> Option<String> {
        diskstats.lines().find_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let number = |at: usize| fields.get(at)?.parse::<u64>().ok();
            (number(0)? == major && number(1)? == minor).then(|| fields[2].to_owned())
        })
    }

    fn leaf_devices(name: String) -> Vec<String> {
        let mut stack = vec![name];
        let mut visited = std::collections::HashSet::new();
        let mut leaves = Vec::new();
        while let Some(current) = stack.pop() {
            if !visited.insert(current.clone()) {
                continue;
            }
            let members: Vec<String> = std::fs::read_dir(format!("/sys/block/{current}/slaves"))
                .map(|entries| {
                    entries
                        .filter_map(|entry| {
                            Some(entry.ok()?.file_name().to_string_lossy().into_owned())
                        })
                        .collect()
                })
                .unwrap_or_default();
            if members.is_empty() {
                leaves.push(current);
            } else {
                stack.extend(members);
            }
        }
        leaves
    }

    fn sample(&self) -> Option<DriveSample> {
        if self.devices.is_empty() {
            return None;
        }
        let stats = std::fs::read_to_string("/proc/diskstats").ok()?;
        let mut sum = DriveSample {
            requests: 0,
            bytes: 0,
            queued_ms: 0,
        };
        for line in stats.lines() {
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.len() > 13 && self.devices.iter().any(|device| device == fields[2]) {
                let number = |at: usize| fields[at].parse::<u64>().unwrap_or(0);
                sum.requests += number(3);
                sum.bytes += number(5) * 512;
                sum.queued_ms += number(13);
            }
        }
        Some(sum)
    }
}

impl DriveSample {
    fn since(&self, earlier: &Self) -> Self {
        Self {
            requests: self.requests - earlier.requests,
            bytes: self.bytes - earlier.bytes,
            queued_ms: self.queued_ms - earlier.queued_ms,
        }
    }
}

struct ReadOrder;

impl ReadOrder {
    /// Fisher-Yates driven by xorshift64*.
    fn shuffled(count: u64, seed: u64) -> Vec<u64> {
        let mut order: Vec<u64> = (0..count).collect();
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        for i in (1..order.len()).rev() {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let pick = state.wrapping_mul(0x2545_F491_4F6C_DD1D) % (i as u64 + 1);
            order.swap(i, usize::try_from(pick).expect("an index fits a usize"));
        }
        order
    }
}

#[derive(Default)]
struct PassReport {
    pass: u64,
    elapsed: Duration,
    cpu_elapsed: Duration,
    read_bytes: u64,
    sparse_gap: Option<SparseGap>,
    bytes: u64,
    moved: Option<HostCounters>,
    requests: Option<DriveSample>,
    source_gets: u64,
    misses: u64,
    wrong: u64,
    /// Sorted latencies in nanoseconds from request to completion.
    latencies_ns: Vec<u64>,
}

impl PassReport {
    const CSV_COLUMNS: &str = "variant,cache,pass,blocks,in_flight,io_depth,seconds,gb_per_s,source_gets,misses,wrong,\
                               p50_us,p99_us,max_us,over_10ms,over_100ms,drive_requests,mean_request_kib,mean_in_flight";
    const EXTRA_CSV_COLUMNS: &str = "read_bytes,p50_ns,mean_ns,cpu_seconds,sparse_gap";

    fn percentile_ns(&self, fraction: f64) -> u64 {
        let last = self.latencies_ns.len().saturating_sub(1);
        self.latencies_ns
            .get((last as f64 * fraction).round() as usize)
            .copied()
            .unwrap_or(0)
    }

    fn mean_ns(&self) -> f64 {
        if self.latencies_ns.is_empty() {
            return 0.0;
        }
        let total: u128 = self.latencies_ns.iter().map(|&ns| u128::from(ns)).sum();
        total as f64 / self.latencies_ns.len() as f64
    }

    fn over_ns(&self, threshold_ns: u64) -> usize {
        self.latencies_ns.len()
            - self
                .latencies_ns
                .partition_point(|&latency| latency <= threshold_ns)
    }

    fn gb_per_second(&self) -> f64 {
        self.bytes as f64 / 1e9 / self.elapsed.as_secs_f64().max(f64::MIN_POSITIVE)
    }

    fn cpu_seconds(&self) -> f64 {
        self.cpu_elapsed.as_secs_f64().max(1e-9)
    }

    fn mean_request_kib(&self) -> Option<f64> {
        let requests = self.requests?;
        (requests.requests > 0).then_some(requests.bytes as f64 / 1024.0 / requests.requests as f64)
    }

    fn mean_in_flight(&self) -> Option<f64> {
        Some(self.requests?.queued_ms as f64 / (self.elapsed.as_secs_f64() * 1e3))
    }

    fn csv_row(
        &self,
        variant: &str,
        cache: DiskCacheKind,
        in_flight: usize,
        io_depth: Option<u32>,
    ) -> String {
        let io_depth = io_depth.map_or(String::new(), |depth| depth.to_string());
        let (requests, mean_kib, drive_in_flight) = match (
            self.requests,
            self.mean_request_kib(),
            self.mean_in_flight(),
        ) {
            (Some(sample), Some(kib), Some(queued)) => (
                sample.requests.to_string(),
                format!("{kib:.0}"),
                format!("{queued:.0}"),
            ),
            _ => (String::new(), String::new(), String::new()),
        };
        let (gap, pages) = match self.sparse_gap {
            Some(SparseGap::Bridge) => ("bridge", SparseGap::PAGES),
            Some(SparseGap::Split) => ("split", SparseGap::PAGES),
            None => ("", 1),
        };
        let p50_ns = self.percentile_ns(0.5);
        let p99_ns = self.percentile_ns(0.99);
        let max_ns = self.percentile_ns(1.0);
        format!(
            "{variant},{cache:?},{},{},{in_flight},{io_depth},{:.6},{:.4},{},{},{},{:.3},{:.3},{:.3},{},{},{requests},{mean_kib},{drive_in_flight},{},{},{p50_ns},{:.1},{:.6},{gap}",
            self.pass,
            self.latencies_ns.len() * pages,
            self.elapsed.as_secs_f64(),
            self.gb_per_second(),
            self.source_gets,
            self.misses,
            self.wrong,
            p50_ns as f64 / 1e3,
            p99_ns as f64 / 1e3,
            max_ns as f64 / 1e3,
            self.over_ns(10_000_000),
            self.over_ns(100_000_000),
            HostCounters::csv_fields(self.moved.as_ref()),
            self.read_bytes,
            self.mean_ns(),
            self.cpu_seconds(),
        )
    }

    fn summary(&self) -> String {
        let cpu_s = self.cpu_seconds();
        let gb = (self.bytes as f64 / 1e9).max(1e-9);
        let drive_str = self.moved.as_ref().map_or(String::new(), |moved| {
            format!(", drives read {:.1} GB", moved.drive_read() as f64 / 1e9)
        });
        let requests = self
            .mean_request_kib()
            .zip(self.mean_in_flight())
            .map_or(String::new(), |(kib, in_flight)| {
                format!(", {kib:.0} KiB a drive request, {in_flight:.0} in flight")
            });
        format!(
            "pass {}: {:.2} GB/s in {:.2} s; p50 {:.1} us, p99 {:.1} us, max {:.1} us; {:.3} CPU s ({:.3} s/GB){drive_str}{requests}; source GETs {}, misses {}, wrong {}",
            self.pass,
            self.gb_per_second(),
            self.elapsed.as_secs_f64(),
            self.percentile_ns(0.5) as f64 / 1e3,
            self.percentile_ns(0.99) as f64 / 1e3,
            self.percentile_ns(1.0) as f64 / 1e3,
            cpu_s,
            cpu_s / gb,
            self.source_gets,
            self.misses,
            self.wrong,
        )
    }
}

struct ColdReads {
    cache: Arc<DiskCache>,
    blocks: Arc<Blocks>,
    in_flight: usize,
    read_bytes: u64,
}

impl ColdReads {
    const MIN_PARALLEL_FILL: usize = 64;

    fn nanos(duration: Duration) -> u64 {
        u64::try_from(duration.as_nanos())
            .unwrap_or(u64::MAX)
            .max(1)
    }

    async fn fill(&self) -> Result<Duration, Error> {
        let at_once = if self.cache.fills_serially() {
            1
        } else {
            self.in_flight.max(Self::MIN_PARALLEL_FILL)
        };
        let order = Arc::new((0..self.blocks.count()).collect::<Vec<_>>());
        let start = Instant::now();
        self.each_block(order, at_once, |cache, blocks, index| async move {
            cache.fill(index, &blocks).await
        })
        .await?;
        Ok(start.elapsed())
    }

    async fn pass(
        &self,
        pass: u64,
        order: &[u64],
        gap: Option<SparseGap>,
    ) -> Result<PassReport, Error> {
        let read_bytes = self.read_bytes;
        if let Some(gap) = gap {
            let store = BlockStore::open(&self.cache, &self.blocks).await?;
            self.measure_pass(
                pass,
                order,
                Some(gap),
                move |_, blocks, group| {
                    let store = Arc::clone(&store);
                    async move {
                        let ranges = gap.ranges(group);
                        let start = Instant::now();
                        let pages = store.get_ranges(blocks.path(), &ranges).await?;
                        Ok((group, Self::nanos(start.elapsed()), Some(pages)))
                    }
                },
                |group, pages| self.blocks.matches_pages(&gap.ranges(group), pages),
            )
            .await
        } else {
            self.measure_pass(
                pass,
                order,
                None,
                move |cache, _, index| async move {
                    let start = Instant::now();
                    let read = cache.read_sized(index, read_bytes).await?;
                    Ok((index, Self::nanos(start.elapsed()), read))
                },
                |index, bytes| self.blocks.matches(index, read_bytes, bytes),
            )
            .await
        }
    }

    /// A slice can retain a whole block. Keep at most 1 GiB of results per batch.
    /// Both clocks stop before the checks and buffer release.
    async fn measure_pass<F, Fut, R>(
        &self,
        pass: u64,
        order: &[u64],
        sparse_gap: Option<SparseGap>,
        read: F,
        matches: impl Fn(u64, &R) -> bool,
    ) -> Result<PassReport, Error>
    where
        F: Fn(Arc<DiskCache>, Arc<Blocks>, u64) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<(u64, u64, Option<R>), Error>> + Send,
        R: Send + 'static,
    {
        let pages = if sparse_gap.is_some() {
            SparseGap::PAGES
        } else {
            1
        };
        let mut report = PassReport {
            pass,
            read_bytes: self.read_bytes,
            sparse_gap,
            latencies_ns: Vec::with_capacity(order.len()),
            ..PassReport::default()
        };
        for batch in order.chunks(1024 / pages) {
            let indices = Arc::new(batch.to_vec());
            let cpu_before = ProcessCpuClock::sample();
            let start = Instant::now();
            let results = self
                .each_block(indices, self.in_flight, read.clone())
                .await?;
            report.elapsed += start.elapsed();
            report.cpu_elapsed += ProcessCpuClock::sample().saturating_sub(cpu_before);

            for (index, latency, read) in results {
                report.latencies_ns.push(latency);
                if let Some(bytes) = read {
                    report.bytes += self.read_bytes * pages as u64;
                    report.wrong += u64::from(!matches(index, &bytes));
                } else {
                    report.misses += 1;
                }
            }
        }
        report.latencies_ns.sort_unstable();
        Ok(report)
    }

    async fn each_block<F, Fut, R>(
        &self,
        order: Arc<Vec<u64>>,
        at_once: usize,
        visit: F,
    ) -> Result<Vec<R>, Error>
    where
        F: Fn(Arc<DiskCache>, Arc<Blocks>, u64) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<R, Error>> + Send,
        R: Send + 'static,
    {
        let worker_count = at_once
            .min(usize::try_from(order.len() as u64).unwrap_or(at_once))
            .max(1);
        let next = Arc::new(AtomicUsize::new(0));
        let workers: Vec<_> = (0..worker_count)
            .map(|_| {
                let (cache, blocks, order, next, visit) = (
                    Arc::clone(&self.cache),
                    Arc::clone(&self.blocks),
                    Arc::clone(&order),
                    Arc::clone(&next),
                    visit.clone(),
                );
                tokio::spawn(async move {
                    let mut seen = Vec::new();
                    while let Some(&index) = order.get(next.fetch_add(1, Ordering::Relaxed)) {
                        seen.push(visit(Arc::clone(&cache), Arc::clone(&blocks), index).await?);
                    }
                    Ok::<_, Error>(seen)
                })
            })
            .collect();
        let mut all = Vec::with_capacity(order.len());
        for worker in workers {
            all.extend(worker.await??);
        }
        Ok(all)
    }
}

#[tokio::main]
#[expect(
    clippy::use_debug,
    reason = "The benchmark reports the selected configuration."
)]
async fn main() -> Result<(), Error> {
    let mut args = Args::parse();
    if args.smoke {
        args.blocks = SparseGap::PAGES as u64;
        args.passes = 1;
        args.in_flight = 1;
        args.keep_page_cache = true;
    }
    if args.sparse_gap.is_some() {
        if args.blocks == 0 || !args.blocks.is_multiple_of(SparseGap::PAGES as u64) {
            return Err("--sparse-gap requires a positive multiple of eight blocks".into());
        }
        if args.read_bytes != SparseGap::PAGE_BYTES {
            return Err("--sparse-gap requires 4096 bytes per block".into());
        }
    }
    if args.read_bytes == 0 || args.read_bytes > Blocks::SIZE {
        return Err(format!(
            "--read-bytes must be in 1..={}, got {}",
            Blocks::SIZE,
            args.read_bytes
        )
        .into());
    }
    if args.in_flight == 0 {
        return Err("--in-flight must be >= 1".into());
    }
    for dir in &args.dir {
        std::fs::create_dir_all(dir)?;
    }
    let blocks = Arc::new(Blocks::new(args.blocks));
    let source = Arc::new(RequestCounter::default());
    let counted = Arc::new(CountedStore::new(blocks.store(), Arc::clone(&source)));

    let cache = DiskCache::build(args.cache, &args.dir, &blocks, counted, args.io_depth).await?;
    let mut reads = ColdReads {
        cache: Arc::new(cache),
        blocks: Arc::clone(&blocks),
        in_flight: args.in_flight,
        read_bytes: args.read_bytes,
    };
    let fill = reads.fill().await?;
    eprintln!(
        "{:?}: filled {} blocks in {:.1} s ({:.2} GB/s)",
        args.cache,
        args.blocks,
        fill.as_secs_f64(),
        (args.blocks * Blocks::SIZE) as f64 / 1e9 / fill.as_secs_f64().max(f64::MIN_POSITIVE)
    );
    let cache = Arc::into_inner(reads.cache).expect("no read holds the cache between passes");
    // Count a miss on the one-byte probe after reopen against pass zero.
    let mut gets_before = source.counts().gets();
    reads.cache = Arc::new(cache.settled().await?);

    let probe = HostProbe::new(&args.dir)?;
    let drive_requests = DriveRequests::new(&args.dir)?;
    let variant = args
        .label
        .clone()
        .unwrap_or_else(|| format!("{:?}", args.cache));
    let mut out = BufWriter::new(File::create(&args.out)?);
    writeln!(
        out,
        "{},{},{}",
        PassReport::CSV_COLUMNS,
        HostCounters::CSV_COLUMNS,
        PassReport::EXTRA_CSV_COLUMNS
    )?;
    for pass in 0..args.passes {
        if !args.keep_page_cache && !reads.cache.reads_memory() {
            PageCache::drop_all()?;
        }
        let requests = if args.sparse_gap.is_some() {
            args.blocks / SparseGap::PAGES as u64
        } else {
            args.blocks
        };
        let order = ReadOrder::shuffled(requests, args.seed.wrapping_add(pass));
        let counters_before = probe.sample();
        let requests_before = drive_requests.sample();
        let mut report = reads.pass(pass, &order, args.sparse_gap).await?;
        report.requests = drive_requests
            .sample()
            .zip(requests_before)
            .map(|(after, before)| after.since(&before));
        report.moved = probe
            .sample()
            .zip(counters_before)
            .map(|(after, before)| after.since(&before));
        let gets_after = source.counts().gets();
        report.source_gets = gets_after - gets_before;
        gets_before = gets_after;
        eprintln!("{variant} {}", report.summary());
        writeln!(
            out,
            "{}",
            report.csv_row(&variant, args.cache, args.in_flight, args.io_depth)
        )?;
        out.flush()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn cli_accepts_single_repeated_dirs_and_read_bytes() {
        let single = Args::parse_from([
            "cold_reads",
            "--cache",
            "t4",
            "--dir",
            "/tmp/a",
            "--read-bytes",
            "4096",
            "--in-flight",
            "1",
            "--out",
            "/tmp/out.csv",
        ]);
        assert_eq!(single.dir, vec![PathBuf::from("/tmp/a")]);
        assert_eq!(single.read_bytes, 4096);
        assert_eq!(single.in_flight, 1);

        let multi = Args::parse_from([
            "cold_reads",
            "--cache",
            "t4",
            "--dir",
            "/tmp/a",
            "--dir",
            "/tmp/b",
            "--dir",
            "/tmp/c",
            "--out",
            "/tmp/out.csv",
        ]);
        assert_eq!(
            multi.dir,
            vec![
                PathBuf::from("/tmp/a"),
                PathBuf::from("/tmp/b"),
                PathBuf::from("/tmp/c"),
            ]
        );
        assert_eq!(multi.read_bytes, Blocks::SIZE);

        let help = Args::command().render_help().to_string();
        assert!(help.contains("repeatable"));
        assert!(help.contains("--read-bytes"));
    }

    #[test]
    fn drive_requests_resolves_diskstats_device_names() {
        let diskstats = " 259       0 nvme0n1 10 0 80 5 0 0 0 0 0 5 5\n\
                          259       1 nvme1n1 20 0 160 8 0 0 0 0 0 8 8\n";
        assert_eq!(
            DriveRequests::device_name(diskstats, (259, 0)).as_deref(),
            Some("nvme0n1")
        );
        assert_eq!(
            DriveRequests::device_name(diskstats, (259, 1)).as_deref(),
            Some("nvme1n1")
        );
        assert_eq!(DriveRequests::device_name(diskstats, (259, 9)), None);
    }
}
