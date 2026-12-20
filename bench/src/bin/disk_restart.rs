//! Times a restart of t4's disk tier: the cache dropped, appending its last adds, and its log
//! replayed and rebased as the next builds (doc/13-persistence.md). A last build with the log
//! removed is the cold baseline. A partial batch stays in memory.
//!
//! ```text
//! cargo build --release -p t4-bench --bin disk_restart
//! target/release/disk_restart --dir /mnt/t4/0 --blocks 20480 --out restart.csv
//! ```

use std::collections::{HashSet, VecDeque};
use std::fs::File;
use std::io::{BufWriter, ErrorKind, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use clap::Parser;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use t4::T4Caching;
use t4::policy::{
    Admit, BlockKey, BlockRead, ChunkId, DiskHit, FileVersionId, FixedPlacementPolicy,
    MemoryVictim, PlacementPolicy, Tier, TierSizes,
};
use t4_bench::Error;
use t4_bench::request_cost::{CountedStore, RequestCounter};
use t4_bench::synthetic_objects::SyntheticObjects;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
struct Args {
    /// A directory a cache file, each on its own drive; the log goes beside the first.
    #[arg(long, required = true)]
    dir: Vec<PathBuf>,
    /// The 1 MiB blocks filled toward disk: 20 GiB unless set.
    #[arg(long, default_value_t = 20 << 10)]
    blocks: u64,
    /// Each file's blocks. The log keeps a file version's path and e_tag once for all of them.
    #[arg(long, default_value_t = 64)]
    file_blocks: u64,
    /// Restarts timed.
    #[arg(long, default_value_t = 5)]
    restarts: u64,
    /// Reads in flight while filling.
    #[arg(long, default_value_t = 64)]
    in_flight: u64,
    /// The CSV to write, a row a build.
    #[arg(long)]
    out: PathBuf,
    /// The run's name in the CSV.
    #[arg(long, default_value = "t4")]
    label: String,
    /// The memory tier: Spiral's user-machine profile runs one 1 MiB chunk.
    #[arg(long, default_value_t = 64)]
    memory_mib: u64,
    /// Scratch blocks filled and evicted before restart 1 so DiskLog replays Path + Add + Free records.
    #[arg(long, default_value_t = 0, conflicts_with = "churn")]
    churn_blocks: u64,
    /// Shorthand for `--churn-blocks (blocks / 4).max(1)`.
    #[arg(long)]
    churn: bool,
}

impl Args {
    fn effective_churn_blocks(&self) -> u64 {
        if self.churn {
            (self.blocks / 4).max(1)
        } else {
            self.churn_blocks
        }
    }
}

/// Evicts scratch churn blocks before any benchmark block during initial fill so `DiskLog` records
/// real `Path` + `Add` + `Free` churn while leaving every benchmark block resident on disk.
struct ChurnEvictPolicy {
    churn_prefix: &'static [u8],
    churn_versions: Mutex<HashSet<FileVersionId>>,
    churn_chunks: Mutex<VecDeque<ChunkId>>,
    evictions: Arc<AtomicU64>,
    fallback: FixedPlacementPolicy,
}

impl ChurnEvictPolicy {
    fn new(sizes: TierSizes, churn_prefix: &'static [u8], evictions: Arc<AtomicU64>) -> Self {
        Self {
            churn_prefix,
            churn_versions: Mutex::default(),
            churn_chunks: Mutex::default(),
            evictions,
            fallback: FixedPlacementPolicy::new(sizes, Admit::Disk),
        }
    }
}

impl PlacementPolicy for ChurnEvictPolicy {
    fn on_memory_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) {
        self.fallback.on_memory_hit(chunk, read);
    }

    fn on_disk_hit(&self, chunk: ChunkId, read: &BlockRead<'_>) -> DiskHit {
        self.fallback.on_disk_hit(chunk, read)
    }

    fn on_remote_read(&self, read: &BlockRead<'_>) -> Admit {
        if read.path().starts_with(self.churn_prefix) {
            self.churn_versions
                .lock()
                .unwrap()
                .insert(read.block().file_version());
        }
        Admit::Disk
    }

    fn on_admit(&self, tier: Tier, chunk: ChunkId, block: BlockKey) {
        if tier == Tier::Disk
            && self
                .churn_versions
                .lock()
                .unwrap()
                .contains(&block.file_version())
        {
            self.churn_chunks.lock().unwrap().push_back(chunk);
        } else {
            self.fallback.on_admit(tier, chunk, block);
        }
    }

    fn pick_memory_victims(&self, count: usize) -> Vec<MemoryVictim> {
        self.fallback.pick_memory_victims(count)
    }

    fn pick_disk_victims(&self, count: usize) -> Vec<ChunkId> {
        let mut queue = self.churn_chunks.lock().unwrap();
        let take = count.min(queue.len());
        if take > 0 {
            let picked: Vec<ChunkId> = queue.drain(..take).collect();
            self.evictions
                .fetch_add(picked.len() as u64, Ordering::Relaxed);
            return picked;
        }
        drop(queue);
        self.fallback.pick_disk_victims(count)
    }

    fn spill_to_disk_when_memory_full(&self) -> bool {
        false
    }
}

struct RestartBench {
    cache_files: Vec<PathBuf>,
    file_capacity: u64,
    blocks: u64,
    file_blocks: u64,
    paths: Arc<Vec<Path>>,
    churn_blocks: u64,
    churn_fill_blocks: u64,
    churn_paths: Arc<Vec<Path>>,
    churn_evictions: Arc<AtomicU64>,
    objects: Arc<SyntheticObjects>,
    gets: Arc<RequestCounter>,
    store: Arc<dyn ObjectStore>,
    memory: u64,
}

impl RestartBench {
    const BLOCK: u64 = 1 << 20;
    const CHURN_PREFIX: &'static [u8] = b"disk_restart/churn/";
    /// At least one full disk-writer batch (16) so concurrent landings never exceed tier capacity.
    const MIN_CHURN_TIER_BLOCKS: u64 = 16;

    fn new(args: &Args) -> Self {
        let dir_count = args.dir.len() as u64;
        let churn_blocks = args.effective_churn_blocks();
        let (file_capacity, churn_fill_blocks) = if churn_blocks > 0 {
            let tier_blocks = args.blocks.max(Self::MIN_CHURN_TIER_BLOCKS);
            let chunks_per_file = tier_blocks.div_ceil(dir_count);
            let total_chunks = chunks_per_file * dir_count;
            let slack = total_chunks - args.blocks;
            (chunks_per_file * Self::BLOCK, churn_blocks + slack)
        } else {
            // Room to spare, so that no block is evicted.
            let tier_blocks = args.blocks + args.blocks / 8 + 64;
            (tier_blocks.div_ceil(dir_count) * Self::BLOCK, 0)
        };

        let files = args.blocks.div_ceil(args.file_blocks);
        // Spiral names a file by a SHA-256 in hex: paths about as long as its.
        let paths: Vec<Path> = (0..files)
            .map(|file| Path::from(format!("disk_restart/{file:064x}.vortex")))
            .collect();
        let churn_files = churn_fill_blocks.div_ceil(args.file_blocks);
        let churn_paths: Vec<Path> = (0..churn_files)
            .map(|file| Path::from(format!("disk_restart/churn/{file:064x}.vortex")))
            .collect();

        let sizes = Self::file_sizes(&paths, args.blocks, args.file_blocks).chain(
            Self::file_sizes(&churn_paths, churn_fill_blocks, args.file_blocks),
        );
        let objects = Arc::new(SyntheticObjects::new(sizes));
        let gets = Arc::new(RequestCounter::default());
        let store = Arc::new(CountedStore::new(
            Arc::clone(&objects) as Arc<dyn ObjectStore>,
            Arc::clone(&gets),
        ));
        let cache_files = args.dir.iter().map(|dir| dir.join("t4-restart.cache"));
        Self {
            cache_files: cache_files.collect(),
            file_capacity,
            blocks: args.blocks,
            file_blocks: args.file_blocks,
            paths: Arc::new(paths),
            churn_blocks,
            churn_fill_blocks,
            churn_paths: Arc::new(churn_paths),
            churn_evictions: Arc::new(AtomicU64::new(0)),
            objects,
            gets,
            store,
            memory: args.memory_mib << 20,
        }
    }

    fn file_sizes(
        paths: &[Path],
        total_blocks: u64,
        file_blocks: u64,
    ) -> impl Iterator<Item = (Path, u64)> + '_ {
        paths.iter().enumerate().map(move |(file, path)| {
            let remaining = total_blocks - file as u64 * file_blocks;
            (path.clone(), file_blocks.min(remaining) * Self::BLOCK)
        })
    }

    fn log_path(&self) -> PathBuf {
        let mut path = self.cache_files[0].clone().into_os_string();
        path.push(".log");
        path.into()
    }

    /// Only files this bench names: a run starts cold and leaves the drives as it found them.
    fn remove_files(&self) -> Result<(), Error> {
        let log = self.log_path();
        for path in self.cache_files.iter().chain([&log]) {
            match std::fs::remove_file(path) {
                Err(error) if error.kind() != ErrorKind::NotFound => return Err(error.into()),
                _ => {}
            }
        }
        Ok(())
    }

    fn build_with<P: PlacementPolicy + 'static>(
        &self,
        policy: impl FnOnce(TierSizes) -> P + Send + 'static,
    ) -> Result<T4Caching, Error> {
        let mut builder = T4Caching::builder(Arc::clone(&self.store))
            .with_memory_capacity(self.memory)
            .with_log_file(self.log_path())
            .with_placement_policy(policy);
        for path in &self.cache_files {
            builder = builder.with_disk_file(path, self.file_capacity);
        }
        Ok(builder.build()?)
    }

    fn build(&self) -> Result<T4Caching, Error> {
        self.build_with(|sizes| FixedPlacementPolicy::new(sizes, Admit::Disk))
    }

    fn timed_build(&self) -> Result<(T4Caching, Duration), Error> {
        let start = Instant::now();
        let cache = self.build()?;
        Ok((cache, start.elapsed()))
    }

    fn timed_build_for_fill(&self) -> Result<(T4Caching, Duration), Error> {
        if self.churn_blocks == 0 {
            return self.timed_build();
        }
        let evictions = Arc::clone(&self.churn_evictions);
        let start = Instant::now();
        let cache =
            self.build_with(|sizes| ChurnEvictPolicy::new(sizes, Self::CHURN_PREFIX, evictions))?;
        Ok((cache, start.elapsed()))
    }

    fn block_range(&self, block: u64) -> (Path, std::ops::Range<u64>) {
        self.block_range_in(&self.paths, block)
    }

    fn block_range_in(&self, paths: &[Path], block: u64) -> (Path, std::ops::Range<u64>) {
        let file = block / self.file_blocks;
        let start = (block % self.file_blocks) * Self::BLOCK;
        (paths[file as usize].clone(), start..start + Self::BLOCK)
    }

    /// Reads return in memory; disk writes finish in the background.
    async fn fill(self: &Arc<Self>, cache: &T4Caching, in_flight: u64) -> Result<Duration, Error> {
        self.fill_blocks(cache, &self.paths, self.blocks, in_flight)
            .await
    }

    async fn fill_churn(
        self: &Arc<Self>,
        cache: &T4Caching,
        in_flight: u64,
    ) -> Result<Duration, Error> {
        if self.churn_fill_blocks == 0 {
            return Ok(Duration::ZERO);
        }
        self.fill_blocks(cache, &self.churn_paths, self.churn_fill_blocks, in_flight)
            .await
    }

    async fn fill_blocks(
        self: &Arc<Self>,
        cache: &T4Caching,
        paths: &Arc<Vec<Path>>,
        count: u64,
        in_flight: u64,
    ) -> Result<Duration, Error> {
        let start = Instant::now();
        let next = Arc::new(AtomicU64::new(0));
        let workers: Vec<_> = (0..in_flight)
            .map(|_| {
                let (bench, cache, paths, next) = (
                    Arc::clone(self),
                    cache.clone(),
                    Arc::clone(paths),
                    Arc::clone(&next),
                );
                tokio::spawn(async move {
                    loop {
                        let block = next.fetch_add(1, Ordering::Relaxed);
                        if block >= count {
                            return Ok::<_, Error>(());
                        }
                        let (path, range) = bench.block_range_in(&paths, block);
                        cache.get_range(&path, range).await?;
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.await??;
        }
        Ok(start.elapsed())
    }

    /// Read every file's first and last block, checking bytes and counting refetches.
    async fn check_taken_back(&self, cache: &T4Caching) -> Result<u64, Error> {
        let gets_before = self.gets.counts().gets();
        for first in (0..self.blocks).step_by(self.file_blocks as usize) {
            let last = (first + self.file_blocks).min(self.blocks) - 1;
            for block in [first, last] {
                let (path, range) = self.block_range(block);
                let read = cache.get_range(&path, range.clone()).await?;
                if read != self.objects.bytes(&path, range) {
                    return Err(format!("block {block} came back wrong").into());
                }
            }
        }
        Ok(self.gets.counts().gets() - gets_before)
    }

    fn log_bytes(&self) -> u64 {
        std::fs::metadata(self.log_path()).map_or(0, |meta| meta.len())
    }

    fn churn_evictions(&self) -> u64 {
        self.churn_evictions.load(Ordering::Relaxed)
    }

    async fn run(
        self: &Arc<Self>,
        restarts: u64,
        in_flight: u64,
        mut on_row: impl FnMut(RestartRow) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.remove_files()?;
        let (mut cache, cold_build) = self.timed_build_for_fill()?;
        if self.churn_fill_blocks > 0 {
            let churn_fill = self.fill_churn(&cache, in_flight).await?;
            eprintln!(
                "filled {} churn blocks in {:.1} s",
                self.churn_fill_blocks,
                churn_fill.as_secs_f64()
            );
        }
        let fill = self.fill(&cache, in_flight).await?;
        let fill_gets = self.gets.counts().gets();
        eprintln!(
            "filled {} blocks in {:.1} s, {fill_gets} GETs",
            self.blocks,
            fill.as_secs_f64()
        );
        on_row(RestartRow {
            restart: "first".to_owned(),
            log_bytes: 0,
            drop: None,
            build: cold_build,
            gets_after_build: 0,
        })?;

        for restart in 1..=restarts {
            let start = Instant::now();
            drop(cache);
            let dropped = start.elapsed();
            let log_bytes = self.log_bytes();
            if restart == 1 && self.churn_blocks > 0 {
                eprintln!(
                    "evicted {} churn blocks into log ({log_bytes} bytes)",
                    self.churn_evictions()
                );
            }
            let build;
            (cache, build) = self.timed_build()?;
            let gets_after_build = self.check_taken_back(&cache).await?;
            on_row(RestartRow {
                restart: restart.to_string(),
                log_bytes,
                drop: Some(dropped),
                build,
                gets_after_build,
            })?;
        }

        drop(cache);
        std::fs::remove_file(self.log_path())?;
        let (cache, build) = self.timed_build()?;
        let gets_before = self.gets.counts().gets();
        let (path, range) = self.block_range(0);
        cache.get_range(&path, range).await?;
        on_row(RestartRow {
            restart: "no-log".to_owned(),
            log_bytes: 0,
            drop: None,
            build,
            gets_after_build: self.gets.counts().gets() - gets_before,
        })?;
        drop(cache);
        self.remove_files()
    }
}

/// One build of the cache, and how the one before it ended.
struct RestartRow {
    restart: String,
    log_bytes: u64,
    drop: Option<Duration>,
    build: Duration,
    gets_after_build: u64,
}

impl RestartRow {
    const CSV_COLUMNS: &str = "label,restart,blocks,file_blocks,cache_files,\
                               log_bytes,drop_ms,build_ms,gets_after_build";

    fn csv(&self, label: &str, bench: &RestartBench) -> String {
        let millis = |time: Option<Duration>| {
            time.map_or(String::new(), |time| {
                format!("{:.3}", time.as_secs_f64() * 1e3)
            })
        };
        format!(
            "{label},{},{},{},{},{},{},{},{}",
            self.restart,
            bench.blocks,
            bench.file_blocks,
            bench.cache_files.len(),
            self.log_bytes,
            millis(self.drop),
            millis(Some(self.build)),
            self.gets_after_build,
        )
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args = Args::parse();
    for dir in &args.dir {
        std::fs::create_dir_all(dir)?;
    }
    let bench = Arc::new(RestartBench::new(&args));
    let mut out = BufWriter::new(File::create(&args.out)?);
    writeln!(out, "{}", RestartRow::CSV_COLUMNS)?;
    bench
        .run(args.restarts, args.in_flight, |row| {
            let line = row.csv(&args.label, &bench);
            eprintln!("{line}");
            writeln!(out, "{line}")?;
            Ok(out.flush()?)
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_args(dirs: Vec<PathBuf>, blocks: u64, file_blocks: u64) -> Args {
        Args {
            dir: dirs,
            blocks,
            file_blocks,
            restarts: 2,
            in_flight: 4,
            out: PathBuf::from("unused.csv"),
            label: "test".to_owned(),
            memory_mib: 4,
            churn_blocks: 0,
            churn: false,
        }
    }

    #[test]
    fn cli_churn_flags_resolve_expected_counts() {
        let default = Args::parse_from(["disk_restart", "--dir", "/tmp/a", "--out", "/tmp/o.csv"]);
        assert_eq!(default.effective_churn_blocks(), 0);

        let explicit = Args::parse_from([
            "disk_restart",
            "--dir",
            "/tmp/a",
            "--blocks",
            "32",
            "--churn-blocks",
            "10",
            "--out",
            "/tmp/o.csv",
        ]);
        assert_eq!(explicit.effective_churn_blocks(), 10);

        let shorthand = Args::parse_from([
            "disk_restart",
            "--dir",
            "/tmp/a",
            "--blocks",
            "32",
            "--churn",
            "--out",
            "/tmp/o.csv",
        ]);
        assert_eq!(shorthand.effective_churn_blocks(), 8);
    }

    #[tokio::test]
    async fn churn_emits_frees_and_replays_with_zero_refetches() {
        let root = tempfile::tempdir().unwrap();
        let dirs: Vec<PathBuf> = (0..3).map(|i| root.path().join(format!("d{i}"))).collect();
        for dir in &dirs {
            std::fs::create_dir_all(dir).unwrap();
        }
        let mut args = test_args(dirs, 24, 4);
        args.churn = true;
        let bench = Arc::new(RestartBench::new(&args));
        let mut rows = Vec::new();
        bench
            .run(args.restarts, args.in_flight, |row| {
                rows.push(row);
                Ok(())
            })
            .await
            .unwrap();

        assert!(
            bench.churn_evictions() >= args.effective_churn_blocks(),
            "expected at least {} churn evictions, got {}",
            args.effective_churn_blocks(),
            bench.churn_evictions()
        );
        let r1 = rows.iter().find(|r| r.restart == "1").unwrap();
        let r2 = rows.iter().find(|r| r.restart == "2").unwrap();
        let no_log = rows.iter().find(|r| r.restart == "no-log").unwrap();
        assert_eq!(r1.gets_after_build, 0);
        assert_eq!(r2.gets_after_build, 0);
        assert_eq!(no_log.gets_after_build, 1);
        assert!(
            r1.log_bytes > r2.log_bytes,
            "restart 1 should replay uncompacted churn log ({} bytes) larger than rebased restart 2 ({} bytes)",
            r1.log_bytes,
            r2.log_bytes
        );
    }

    #[tokio::test]
    async fn heavy_churn_on_small_tier_preserves_all_benchmark_blocks() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("d0");
        std::fs::create_dir_all(&dir).unwrap();
        let mut args = test_args(vec![dir], 8, 4);
        args.churn_blocks = 20;
        args.restarts = 1;
        let bench = Arc::new(RestartBench::new(&args));
        let mut rows = Vec::new();
        bench
            .run(args.restarts, args.in_flight, |row| {
                rows.push(row);
                Ok(())
            })
            .await
            .unwrap();

        assert!(bench.churn_evictions() >= 20);
        let r1 = rows.iter().find(|r| r.restart == "1").unwrap();
        assert_eq!(r1.gets_after_build, 0);
    }
}
