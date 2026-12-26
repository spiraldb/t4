use std::ops::Range;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use object_store::ObjectStore;
use object_store::path::Path;
use t4::T4Caching;
use t4::policy::{Admit, FixedPlacementPolicy};
use t4_bench::Error;
use t4_bench::host_counters::ProcessCpuClock;
use t4_bench::request_cost::{CountedStore, RequestCounter, RequestCounts};
use t4_bench::synthetic_objects::SyntheticObjects;

use super::read_batch::ReadBatch;
use super::{
    BLOCK_BYTES, CaseResult, POINT_BYTES, ScopedCacheFiles, WorkloadConfig, WorkloadRunner,
};

pub(super) struct CompactionChurnBatchSample {
    measured_total: u64,
    expected_bytes: u64,
    counts_before: RequestCounts,
    started: Instant,
    batch_elapsed: Duration,
    cpu_before: Duration,
    batch_cpu_elapsed: Duration,
    latencies: Vec<u64>,
}

pub(super) struct CompactionChurnFixture {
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

    pub(super) fn open(
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
    ) -> Result<Self, Error> {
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

    pub(super) async fn finish_and_verify_log(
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
                    "compaction_lazy_path_churn",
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
                ReadBatch::verify_block(objects, target, 0..POINT_BYTES, &bytes)?;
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
                ReadBatch::verify_block(objects, oldest, 0..POINT_BYTES, &bytes)?;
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

    async fn run_batch(
        &self,
        paths: &Arc<Vec<Path>>,
        objects: &Arc<SyntheticObjects>,
        indices: Range<usize>,
        in_flight: usize,
    ) -> Result<Vec<u64>, Error> {
        let (cache, paths, objects) = (self.cache.clone(), Arc::clone(paths), Arc::clone(objects));
        ReadBatch::run_indexed(indices, in_flight, move |idx| {
            let (cache, paths, objects) = (cache.clone(), Arc::clone(&paths), Arc::clone(&objects));
            async move {
                let p = &paths[idx];
                ReadBatch::timed_read(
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

    pub(super) async fn measure(
        &self,
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
        paths: &Arc<Vec<Path>>,
    ) -> Result<CompactionChurnBatchSample, Error> {
        let warmup = usize::try_from(config.compaction_warmup_files)?;
        let measured = usize::try_from(config.compaction_measured_files)?;
        if warmup > 0 {
            let wb = self.counter.counts();
            self.run_batch(paths, objects, 0..warmup, config.compaction_in_flight)
                .await?;
            let wc = self.counter.counts().since(&wb);
            if wc.heads() != config.compaction_warmup_files
                || wc.gets() != config.compaction_warmup_files
            {
                return Err("compaction_path_churn warmup request mismatch".into());
            }
        }
        let counts_before = self.counter.counts();
        let cpu_before = ProcessCpuClock::sample();
        let started = Instant::now();
        let latencies = self
            .run_batch(
                paths,
                objects,
                warmup..paths.len(),
                config.compaction_in_flight,
            )
            .await?;
        let batch_elapsed = started.elapsed();
        let batch_cpu_elapsed = ProcessCpuClock::sample().saturating_sub(cpu_before);
        Ok(CompactionChurnBatchSample {
            measured_total: u64::try_from(measured)?,
            expected_bytes: config.compaction_measured_files * BLOCK_BYTES,
            counts_before,
            started,
            batch_elapsed,
            cpu_before,
            batch_cpu_elapsed,
            latencies,
        })
    }
}

impl WorkloadRunner<'_> {
    pub(super) async fn run_compaction_path_churn(&self) -> Result<Vec<CaseResult>, Error> {
        let paths = Arc::new(Self::compaction_churn_paths(self.config));
        let floor_bytes: u64 = paths.iter().map(|p| p.as_ref().len() as u64).sum();
        let fixture = CompactionChurnFixture::open(self.config, &self.objects)?;
        let measured = fixture.measure(self.config, &self.objects, &paths).await;
        fixture
            .finish_and_verify_log(self.config, &self.objects, &paths, floor_bytes, measured)
            .await
    }
}
