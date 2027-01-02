#![expect(
    clippy::expect_used,
    reason = "The benchmark must stop if a fixture or measurement fails."
)]
use std::num::NonZeroU64;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use futures_util::future::try_join_all;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use t4::T4Caching;
use t4::policy::Admit;
use t4::policy::FetchRuns;
use t4::policy::FixedPlacementPolicy;
use t4::policy::RaceStragglers;
use t4::policy::ReadIntent;
use t4_bench::Error;
use t4_bench::request_cost::CountedStore;
use t4_bench::request_cost::RequestCounter;
use t4_bench::request_cost::RequestCounts;
use t4_bench::simulated_store::NetworkModel;
use t4_bench::simulated_store::SimulatedStore;
use t4_bench::sparse_ranges::SparseGap;

use super::BLOCK_BYTES;
use super::CaseResult;
use super::MeasurementWindow;
use super::ScopedCacheFiles;
use super::WorkloadConfig;
use super::WorkloadRunner;
use super::read_batch::ReadBatch;

const STREAM_PIECE_BYTES: usize = 64 << 10;
const MERGE_CAP_BYTES: u64 = 4 << 20;

impl WorkloadRunner<'_> {
    const NET_STRAGGLER_MAX_AMPLIFICATION_PCT: u64 = 35;

    pub(super) fn straggler_warmup_objects() -> impl Iterator<Item = (Path, u64)> {
        (0..RaceStragglers::HEARD).map(|index| {
            (
                Path::from(format!("network/train-{index}")),
                BLOCK_BYTES + STREAM_PIECE_BYTES as u64,
            )
        })
    }

    fn verify_straggler_amplification(
        &self,
        counts: RequestCounts,
        late_responses: u64,
    ) -> Result<(), Error> {
        let measured_reads = self.config.net_straggler_measured_reads;
        let max_allowed = measured_reads
            + measured_reads.saturating_mul(Self::NET_STRAGGLER_MAX_AMPLIFICATION_PCT) / 100
            + if self.config.smoke { late_responses } else { 0 };
        if counts.gets() <= measured_reads || counts.gets() > max_allowed {
            return Err(format!(
                "net_straggler_raced expected GETs in {}..={max_allowed}, got {}",
                measured_reads + 1,
                counts.gets()
            )
            .into());
        }
        // Each primary requests one block. A retry before the first byte requests
        // the full block. A retry after the stall skips exactly one piece.
        let skipped = (counts.gets() * BLOCK_BYTES).saturating_sub(counts.get_bytes());
        let piece = STREAM_PIECE_BYTES as u64;
        if skipped == 0
            || !skipped.is_multiple_of(piece)
            || skipped / piece > counts.gets() - measured_reads
        {
            return Err(format!(
                "expected suffix retries, got {} bytes in {} GETs",
                counts.get_bytes(),
                counts.gets()
            )
            .into());
        }
        Ok(())
    }

    pub(super) fn sparse_paths(config: &WorkloadConfig) -> impl Iterator<Item = Path> {
        let requests = if config.smoke { 2 } else { 32 };
        (0..requests).map(|i| Path::from(format!("network/sparse-{i}.vortex")))
    }

    pub(super) async fn run_sparse_ranges(&self, gap: SparseGap) -> Result<CaseResult, Error> {
        let name = match gap {
            SparseGap::Bridge => "net_get_ranges_bridge",
            SparseGap::Split => "net_get_ranges_split",
        };
        let counter = Arc::new(RequestCounter::default());
        let counted = CountedStore::new(
            Arc::clone(&self.objects) as Arc<dyn ObjectStore>,
            Arc::clone(&counter),
        );
        let store = SimulatedStore::new(
            Arc::new(counted),
            NetworkModel::new(
                self.config.net_coalesce_first_byte,
                2_000_000_000,
                4_000_000_000,
            ),
        );
        // A single page bypasses the cache. A bridge can turn eight pages into a bulk GET.
        let cache = T4Caching::builder(Arc::new(store))
            .with_memory_capacity(2 * SparseGap::SPAN_BYTES)
            .with_bypass_below(64 << 10)
            .build()?;
        let paths: Vec<_> = Self::sparse_paths(self.config).collect();
        for path in &paths {
            cache.head(path).await?;
        }
        let ranges = gap.ranges(0);
        let ops = paths.len() as u64;
        let mut latencies = Vec::with_capacity(paths.len());
        let window = MeasurementWindow::start(&counter, &[])?;
        for path in &paths {
            let start = Instant::now();
            let pages = cache.get_ranges(path, &ranges).await?;
            latencies.push(u64::try_from(start.elapsed().as_nanos())?);
            if pages.len() != ranges.len()
                || !pages.iter().zip(&ranges).all(|(page, range)| {
                    self.objects.matches_range(path, range.clone(), page, true)
                })
            {
                return Err(format!("{name} returned incorrect pages for {path}").into());
            }
        }
        let (elapsed, counts, cpu) = window.finish();
        let asked = ops * SparseGap::ASKED_BYTES;
        // Wave 18.4 will change Bridge when get_ranges stops bridging gaps.
        // Today two 4 MiB GETs cover the span. Split bypasses the cache for each page.
        let (gets, fetched) = match gap {
            SparseGap::Bridge => (ops * 2, ops * SparseGap::SPAN_BYTES),
            SparseGap::Split => (ops * SparseGap::PAGES as u64, asked),
        };
        if counts.gets() != gets || counts.get_bytes() != fetched {
            return Err(format!(
                "{name} expected {gets} GETs and {fetched} bytes for {asked} requested bytes. Got {} GETs and {} bytes.",
                counts.gets(), counts.get_bytes()
            ).into());
        }
        Ok(CaseResult::from_latencies(
            name,
            ops,
            asked,
            counts.get_bytes(),
            counts.gets(),
            elapsed,
            latencies,
            cpu,
        ))
    }

    pub(super) async fn run_simulated_network(&self) -> Result<Vec<CaseResult>, Error> {
        Ok(vec![
            self.run_net_coalesce_and_merge(&Path::from("network/coalesce.vortex"))
                .await?,
            self.run_net_straggler_raced(&Path::from("network/straggler.vortex"))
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
        let handle = cache.open_listed(self.objects.head(path).await?);

        let (readers, per_reader, distinct) = (
            self.config.net_coalesce_readers,
            self.config.net_coalesce_reads_per_reader,
            self.config.net_coalesce_blocks,
        );
        let groups = usize::try_from(distinct)? / per_reader;
        let per_group = (readers / groups).max(1);
        let total_ops = (readers * per_reader) as u64;
        // `with_network_rate(MERGE_CAP_BYTES, 1 s)` caps in-flight bytes at 4 blocks, so blocks
        // 0..4 dispatch unmerged during the initial poll pass; `GetQueue`'s FCFS `admit` then
        // holds each remaining 4-block group until in-flight drains to zero.
        let in_flight_blocks = (MERGE_CAP_BYTES / BLOCK_BYTES).min(distinct);
        let merge_blocks = MERGE_CAP_BYTES / BLOCK_BYTES;
        let expected_gets = in_flight_blocks + (distinct - in_flight_blocks).div_ceil(merge_blocks);
        // Poll all reads from one task in fixed `(id, off)` order without `tokio::sync::Barrier`
        // (whose internal `watch` channel hashes waiters across 8 random shards).
        let measured = async {
            let read_futures: Vec<_> = (0..readers)
                .flat_map(|id| {
                    let base_block = (((id / per_group) % groups) * per_reader) as u64;
                    (0..per_reader).map(move |off| (base_block + off as u64) * BLOCK_BYTES)
                })
                .map(|start| {
                    let range = start..start + BLOCK_BYTES;
                    ReadBatch::timed_read(
                        &self.objects,
                        &handle.meta().location,
                        range.clone(),
                        handle.read(range, None),
                    )
                })
                .collect();

            let window = MeasurementWindow::start(&counter, &[])?;
            let latencies = try_join_all(read_futures).await?;
            let (elapsed, counts, cpu) = window.finish();
            if counts.gets() != expected_gets || counts.get_bytes() != distinct * BLOCK_BYTES {
                return Err(format!(
                    "net_coalesce_and_merge unexpected GETs={} (expected {}) bytes={}",
                    counts.gets(),
                    expected_gets,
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
        }
        .await;
        drop(handle);
        drop(cache);
        scoped.finish(measured)
    }

    async fn train_stragglers(
        &self,
        cache: &T4Caching,
        counter: &RequestCounter,
    ) -> Result<(), Error> {
        // Separate passes keep the same number of stalls per size across worker schedules.
        // The short tail cannot widen to a full block. Bulk reads train without races.
        let paths: Vec<_> = Self::straggler_warmup_objects()
            .map(|(path, _)| path)
            .collect();
        let warm = Arc::new(self.open_handles(cache, &paths).await?);
        for range in [
            0..BLOCK_BYTES,
            BLOCK_BYTES..BLOCK_BYTES + STREAM_PIECE_BYTES as u64,
        ] {
            let before = counter.counts();
            let size = range.end - range.start;
            let handles = Arc::clone(&warm);
            let objects = Arc::clone(&self.objects);
            ReadBatch::run_indexed(
                0..warm.len(),
                self.config.net_straggler_warmup_in_flight,
                move |index| {
                    let handle = handles[index].clone();
                    let objects = Arc::clone(&objects);
                    let range = range.clone();
                    async move {
                        let bytes = handle
                            .read(range.clone(), Some(ReadIntent::Throughput))
                            .await?;
                        ReadBatch::verify_block(&objects, &handle.meta().location, range, &bytes)?;
                        Ok(0)
                    }
                },
            )
            .await?;
            let counts = counter.counts().since(&before);
            if counts.gets() != warm.len() as u64 || counts.get_bytes() != counts.gets() * size {
                return Err(format!(
                    "straggler warmup expected {} GETs of {size} bytes, got {counts}",
                    warm.len()
                )
                .into());
            }
        }
        Ok(())
    }

    async fn run_net_straggler_raced(&self, path: &Path) -> Result<CaseResult, Error> {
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
            self.config.net_straggler_tail_delay,
        )
        .with_straggler_every(
            self.config.net_straggler_every,
            self.config.net_straggler_extra_delay,
        );
        let sim_store = Arc::new(SimulatedStore::new(counted, network));
        let cache = T4Caching::builder(Arc::clone(&sim_store) as Arc<dyn ObjectStore>)
            .with_memory_capacity(self.config.helper_memory_mib << 20)
            .with_disk_file(&scoped.files()[0], self.config.helper_disk_mib << 20)
            .with_direct_io(self.config.direct_io)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
            .with_read_policy(RaceStragglers::at(0.90))
            .with_sleep(|after| Box::pin(tokio::time::sleep(after)))
            .build()?;
        let handle = Arc::new(cache.open_listed(self.objects.head(path).await?));

        let measured: Result<CaseResult, Error> = async {
            self.train_stragglers(&cache, &counter).await?;

            let late_before = sim_store.late_responses();
            let window = MeasurementWindow::start(&counter, &[])?;
            let (bh, bo) = (Arc::clone(&handle), Arc::clone(&self.objects));
            let latencies = ReadBatch::run_indexed(
                0..usize::try_from(self.config.net_straggler_measured_reads)?,
                self.config.net_straggler_in_flight,
                move |off| {
                    let (h, obj) = (Arc::clone(&bh), Arc::clone(&bo));
                    async move {
                        let start = off as u64 * BLOCK_BYTES;
                        let range = start..start + BLOCK_BYTES;
                        ReadBatch::timed_read(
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
            let late_responses = sim_store.late_responses().saturating_sub(late_before);
            self.verify_straggler_amplification(counts, late_responses)?;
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
}

#[cfg(test)]
mod tests {
    use super::super::Args;
    use super::super::ScenarioFilter;
    use super::super::WorkloadConfig;
    use super::*;
    #[tokio::test]
    async fn straggler_counts_distinguish_small_and_large_gets() {
        use t4_bench::synthetic_objects::SyntheticObjects;

        let small = (Path::from("small"), 16 << 10);
        let large = (Path::from("large"), 4 << 20);
        let objects = Arc::new(SyntheticObjects::new([small.clone(), large.clone()]));
        let counter = Arc::new(RequestCounter::default());
        let counted = CountedStore::new(
            Arc::<SyntheticObjects>::clone(&objects),
            Arc::clone(&counter),
        );
        let cache = T4Caching::builder(Arc::new(counted) as Arc<dyn ObjectStore>)
            .with_memory_capacity(8 << 20)
            .with_placement_policy(|sizes| FixedPlacementPolicy::new(sizes, Admit::Discard))
            .with_read_policy(RaceStragglers::at(0.90))
            .with_sleep(|_| Box::pin(std::future::pending()))
            .build()
            .unwrap();

        // The timer never fires. Each object fits in one GET, independent of the learned delay.
        for (path, size) in [&small, &large, &small, &large] {
            let handle = cache.open_listed(objects.head(path).await.unwrap());
            let before = counter.counts();
            let bytes = handle
                .read(0..*size, Some(ReadIntent::Latency))
                .await
                .unwrap();
            ReadBatch::verify_block(&objects, path, 0..*size, &bytes).unwrap();
            let counts = counter.counts().since(&before);
            assert_eq!(counts.gets(), 1);
            assert_eq!(counts.get_bytes(), *size);
        }
        // These four GETs pass the count limit for three reads. Their sizes do not
        // match three primary blocks and one suffix retry.
        let mut config = straggler_config(false);
        config.net_straggler_measured_reads = 3;
        let runner = WorkloadRunner::new(&config, ScenarioFilter::SimulatedNetwork);
        assert!(
            runner
                .verify_straggler_amplification(counter.counts(), 0)
                .is_err()
        );
    }

    fn straggler_config(smoke: bool) -> WorkloadConfig {
        use clap::Parser;

        let args = ["tier_workload", "--dir", "."]
            .into_iter()
            .chain(smoke.then_some("--smoke"));
        WorkloadConfig::from_args(&Args::parse_from(args))
    }

    #[tokio::test]
    async fn only_smoke_credits_late_responses_above_the_get_limit() {
        use t4_bench::synthetic_objects::SyntheticObjects;

        for (smoke, limit) in [(false, 172), (true, 129)] {
            let config = straggler_config(smoke);
            let runner = WorkloadRunner::new(&config, ScenarioFilter::SimulatedNetwork);
            let block = Path::from("block");
            let suffix = Path::from("suffix");
            let objects = SyntheticObjects::new([
                (block.clone(), BLOCK_BYTES),
                (suffix.clone(), BLOCK_BYTES - STREAM_PIECE_BYTES as u64),
            ]);
            let counter = Arc::new(RequestCounter::default());
            let store = CountedStore::new(Arc::new(objects), Arc::clone(&counter));
            store.get(&suffix).await.unwrap();
            for _ in 1..limit {
                store.get(&block).await.unwrap();
            }
            let verify = |late| runner.verify_straggler_amplification(counter.counts(), late);
            verify(0).unwrap();
            store.get(&block).await.unwrap();
            assert!(verify(0).is_err());
            assert_eq!(verify(1).is_ok(), smoke);
            store.get(&block).await.unwrap();
            assert!(verify(1).is_err());
        }
    }
}
