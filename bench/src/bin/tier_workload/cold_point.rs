use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use t4::FileHandle;
use t4::T4Caching;
use t4::policy::ClockPolicy;
use t4_bench::Error;
use t4_bench::host_counters::HostProbe;
use t4_bench::request_cost::CountedStore;
use t4_bench::request_cost::RequestCounter;
use t4_bench::synthetic_objects::SyntheticObjects;

use super::BLOCK_BYTES;
use super::CaseResult;
use super::MeasurementWindow;
use super::POINT_BYTES;
use super::ScopedCacheFiles;
use super::WorkloadConfig;
use super::WorkloadRunner;
use super::pinned_workers::CpuAffinity;
use super::pinned_workers::MeasuredRun;
use super::pinned_workers::PinnedWorkers;
use super::read_batch::ReadBatch;

const UNALIGNED_OFFSET: u64 = 137;

pub(super) struct SingleFileFixture {
    cache_files: Vec<PathBuf>,
    counter: Arc<RequestCounter>,
    handle: Arc<FileHandle>,
    cache: T4Caching,
}

impl SingleFileFixture {
    pub(super) async fn open_cold_point(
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

    async fn run_point_batch(
        &self,
        objects: &Arc<SyntheticObjects>,
        blocks: Range<usize>,
        in_flight: usize,
    ) -> Result<Vec<u64>, Error> {
        let (handle, objects) = (Arc::clone(&self.handle), Arc::clone(objects));
        ReadBatch::run_indexed(blocks, in_flight, move |block| {
            let (handle, objects) = (Arc::clone(&handle), Arc::clone(&objects));
            async move {
                let start = block as u64 * BLOCK_BYTES + UNALIGNED_OFFSET;
                let range = start..start + POINT_BYTES;
                ReadBatch::timed_read(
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

    async fn measure_bypass(
        &self,
        config: &WorkloadConfig,
        objects: &SyntheticObjects,
        probe: &HostProbe,
    ) -> Result<MeasuredRun, Error> {
        let warmup_reads = config.bypass_warmup_reads;
        let reads_per_fixture = config.bypass_reads_per_fixture;
        let total_bypassed = warmup_reads + reads_per_fixture;
        let asked_per_fixture = reads_per_fixture * POINT_BYTES;
        let probe_blocks = [0, warmup_reads + reads_per_fixture / 2, total_bypassed - 1];

        let run = self.run_pinned_point_bypass(config, objects, probe)?;
        let counts = run.counts();
        if counts.gets() != reads_per_fixture || counts.get_bytes() != asked_per_fixture {
            return Err(format!(
                "cold_bypass mismatch: gets={}, bytes={}",
                counts.gets(),
                counts.get_bytes()
            )
            .into());
        }
        for block in 0..total_bypassed {
            let start = block * BLOCK_BYTES + UNALIGNED_OFFSET;
            if self
                .handle
                .try_read_memory(start..start + POINT_BYTES)
                .is_some()
            {
                return Err(format!("cold_bypass cached block {block} in RAM").into());
            }
        }
        let probe_before = self.counter.counts();
        for block in probe_blocks {
            let start = block * BLOCK_BYTES + UNALIGNED_OFFSET;
            let range = start..start + POINT_BYTES;
            let bytes = self.handle.read(range.clone(), None).await?;
            ReadBatch::verify_block(objects, &self.handle.meta().location, range, &bytes)?;
        }
        let probe_counts = self.counter.counts().since(&probe_before);
        if probe_counts.gets() != probe_blocks.len() as u64
            || probe_counts.get_bytes() != probe_blocks.len() as u64 * POINT_BYTES
        {
            return Err("cold_bypass re-read probe unexpectedly hit cache".into());
        }
        Ok(run)
    }

    fn run_pinned_point_bypass(
        &self,
        config: &WorkloadConfig,
        objects: &SyntheticObjects,
        probe: &HostProbe,
    ) -> Result<MeasuredRun, Error> {
        let workers = config.bypass_workers;
        let warmup = usize::try_from(config.bypass_warmup_reads)?;
        let measured = usize::try_from(config.bypass_reads_per_fixture)?;
        let affinity = CpuAffinity::from_process()?;
        let handle = &self.handle;
        let counter = &self.counter;
        let warmup_before = counter.counts();

        let read_block = |rt: &tokio::runtime::Runtime, block: usize| -> Result<u64, Error> {
            let start = block as u64 * BLOCK_BYTES + UNALIGNED_OFFSET;
            let range = start..start + POINT_BYTES;
            let op_start = Instant::now();
            let bytes = rt.block_on(handle.read(range.clone(), None))?;
            let read_elapsed = op_start.elapsed();
            ReadBatch::verify_block(objects, &handle.meta().location, range, &bytes)?;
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
                    let wr = config.bypass_warmup_reads;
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

    async fn measure_widen(
        &self,
        config: &WorkloadConfig,
        objects: &Arc<SyntheticObjects>,
    ) -> Result<CaseResult, Error> {
        let warmup = usize::try_from(config.widen_warmup_reads)?;
        let count = usize::try_from(config.widen_reads)?;
        if warmup > 0 {
            let wb = self.counter.counts();
            self.run_point_batch(objects, 0..warmup, config.widen_in_flight)
                .await?;
            if self.counter.counts().since(&wb).gets() != config.widen_warmup_reads {
                return Err("cold_point_4k_widen warmup GET mismatch".into());
            }
        }
        let window = MeasurementWindow::start(&self.counter, &[])?;
        let latencies = self
            .run_point_batch(objects, warmup..warmup + count, config.widen_in_flight)
            .await?;
        let (elapsed, counts, cpu) = window.finish();
        Ok(CaseResult::from_latencies(
            "cold_point_4k_widen",
            config.widen_reads,
            config.widen_reads * POINT_BYTES,
            counts.get_bytes(),
            counts.gets(),
            elapsed,
            latencies,
            cpu,
        ))
    }
}

impl WorkloadRunner<'_> {
    pub(super) async fn run_cold_bypass(&self) -> Result<Vec<CaseResult>, Error> {
        Ok(vec![
            self.run_cold_point_bypass().await?,
            self.run_cold_point_widen().await?,
        ])
    }

    pub(super) async fn run_cold_point_bypass(&self) -> Result<CaseResult, Error> {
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
        let reads_per_fixture = self.config.bypass_reads_per_fixture;
        let total_reads = fixtures.len() as u64 * reads_per_fixture;

        let mut all_latencies = Vec::with_capacity(usize::try_from(total_reads)?);
        let mut total_elapsed = Duration::ZERO;
        let (mut total_gets, mut total_fetched) = (0u64, 0u64);
        let (mut cpu_sum, mut cpu_valid) = (0.0_f64, !fixtures.is_empty());

        for fixture in fixtures {
            let run = fixture
                .measure_bypass(self.config, &self.objects, &probe)
                .await?;
            let (latencies, elapsed, cpu_seconds, counts) = run.into_parts();
            all_latencies.extend(latencies);
            total_elapsed += elapsed;
            total_gets += counts.gets();
            total_fetched += counts.get_bytes();
            match cpu_seconds {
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
        let measured = fixture.measure_widen(self.config, &self.objects).await;
        fixture.finish(self.config, measured)
    }
}
