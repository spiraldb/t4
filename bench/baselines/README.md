# t4 Bare-Metal Benchmark Baselines

Recorded release reference baselines:
- `v0.3.2` (`c781563`): RunsOn spot `c8gd.metal-24xl` (ARM64 Graviton4, 96 vCPU, 188.3 GiB RAM, 3×1.9 TB local NVMe RAID0 at `/mnt/ephemeral`, kernel `7.0.0-1021-aws`, `extras=s3-cache+real-fsync`).
- `v0.4.0-rc` (`ababf10`): AWS bare-metal `i7i.48xlarge` (x86_64 Intel Xeon Platinum 8559C, 192 vCPU, 1488.1 GiB RAM, 12×3.75 TB local NVMe at `/mnt/t4/{0..11}/t4-bench`, kernel `7.0.0-1021-aws`).

Paired CI runs (`pull_request` with the `benchmark` label, `merge_group`, and scheduled `main` runs) compare `base` and `head` directly on the same bare-metal host rather than gating against checked-in rolling daily JSON snapshots. Scheduled `main` runs also compare `HEAD` against the latest `v*` release tag (`anchor_ref=latest-release`) on the same host to guard against cumulative multi-PR drift. The release snapshots below are retained as historical references.

Compare any run against a checked-in reference (on matching hardware/topology) with:

```bash
python3 bench/ci/run-suite.py compare \
  --base bench/baselines/ababf10-v0.4.0-rc-i7i.json \
  --head <new-results.json> \
  --out-md comparison.md \
  --out-json comparison.json
```

Running `cold_reads` competitor arms (`foyer-tuned`, `kismet`) through `cargo` requires `--features query-bench`.

## Snapshots

| File | Commit | Date | Host | Description | Run |
| --- | --- | --- | --- | --- | --- |
| [`ababf10-v0.4.0-rc-i7i.json`](ababf10-v0.4.0-rc-i7i.json) | `ababf1048a844a4de7a30439e85440fe97c48401` | 2026-12-22 | `i7i.48xlarge` (x86_64 Xeon Platinum 8559C, 192 vCPU, 12×3.75 TB NVMe, kernel `7.0.0-1021-aws`) | Full pre-`0.4.0` bare-metal suite (`suite=all`, `include_competitors=true`, 12-drive striped NVMe) | AWS `i7i.48xlarge` |
| [`c781563-v0.3.2.json`](c781563-v0.3.2.json) | `c781563ecab85f8b7f782321e469908592a7d00f` | 2026-11-19 | `c8gd.metal-24xl` (ARM64 Graviton4, 96 vCPU, 3×1.9 TB NVMe RAID0, kernel `7.0.0-1021-aws`) | Last `v0.3.2` commit before zero-copy warm hits, disk spillover, cold-read bypass, and the footer-race fix (`include_competitors=true`) | [#50502145450](https://github.com/spiraldb/t4/actions/runs/50502145450) |

## `v0.4.0-rc` Reference (`ababf10`, `i7i.48xlarge`)

Key metrics from [`ababf10-v0.4.0-rc-i7i.json`](ababf10-v0.4.0-rc-i7i.json) (`suite=all`, `include_competitors=true`, `52.39s` total runtime, single-drive `cold_reads::t4`/`foyer-tuned`/`kismet` vs 12-drive `cold_reads::t4-striped`):

| Suite | Benchmark | Result | Metric |
| --- | --- | ---: | --- |
| Micro | `cache_paths::try_read_memory_miss` | 29.21 ns | `median_ns` |
| Micro | `cache_paths::try_read_memory_hit/4096` | 205.1 ns | `median_ns` |
| Micro | `cache_paths::warm_ram_read/4096` | 266.8 ns | `median_ns` |
| Micro | `cache_paths::warm_ram_read/1048576` | 266.0 ns | `median_ns` |
| Micro | `cache_paths::contended_warm_ram_read/4096/t=16` | 4.64 µs | `mean_ns` |
| Micro | `shared_reads::owner_reads_hot/4096` | 267.1 ns | `median_ns` |
| Micro | `shared_reads::owner_reads_hot/1048576` | 266.8 ns | `median_ns` |
| Micro | `shared_reads::unshared_reads_hot/4096` | 266.9 ns | `median_ns` |
| Micro | `shared_reads::unshared_reads_hot/1048576` | 267.3 ns | `median_ns` |
| Micro | `shared_reads::client_reads_hot/4096` | 10.69 µs | `median_ns` |
| Micro | `shared_reads::client_reads_hot/1048576` | 46.37 µs | `median_ns` |
| Workloads | `tier_workload::spillover_scan_pass1_cold (throughput)` | 21.26 GB/s | `gb_per_s` |
| Workloads | `tier_workload::spillover_scan_pass2_warm (throughput)` | 68.03 GB/s | `gb_per_s` |
| Workloads | `tier_workload::cold_point_4k_bypass (p50)` | 13.15 µs | `p50_ns` |
| Workloads | `tier_workload::warm_try_read_memory_4k (p50)` | 185.0 ns | `p50_ns` |
| Workloads | `tier_workload::warm_file_read_1m (p50)` | 197.0 ns | `p50_ns` |
| Workloads | `tier_workload::net_coalesce_and_merge (throughput)` | 2.05 GB/s | `gb_per_s` |
| Workloads | `tier_workload::net_straggler_raced (p50)` | 3.23 ms | `p50_ns` |
| Workloads | `tier_workload::net_straggler_raced (p99)` | 8.52 ms | `p99_ns` |
| Workloads | `tier_workload::compaction_path_churn (throughput)` | 33.55 GB/s | `gb_per_s` |
| Workloads | `tier_workload::compaction_path_churn (durable throughput)` | 31.27 GB/s | `durable_gb_per_s` |
| NVMe | `cold_reads::t4 (throughput)` | 4.38 GB/s | `gb_per_s` |
| NVMe | `cold_reads::t4 (p99)` | 35.78 ms | `p99_us` |
| NVMe | `cold_reads::foyer-tuned (throughput)` | 4.38 GB/s | `gb_per_s` |
| NVMe | `cold_reads::foyer-tuned (p99)` | 37.12 ms | `p99_us` |
| NVMe | `cold_reads::kismet (throughput)` | 4.77 GB/s | `gb_per_s` |
| NVMe | `cold_reads::kismet (p99)` | 32.00 ms | `p99_us` |
| NVMe | `cold_reads::t4-striped (throughput)` | 47.96 GB/s | `gb_per_s` |
| NVMe | `cold_reads::t4-striped (p99)` | 3.79 ms | `p99_us` |
| NVMe | `disk_restart::64m-files (rebuild)` | 4.47 ms | `build_ms` |
| NVMe | `disk_restart::64m-files (log replay)` | 5.44 ms | `log_replay_ms` |
| NVMe | `disk_restart::1m-files (rebuild)` | 5.80 ms | `build_ms` |
| NVMe | `disk_restart::64m-churn (rebuild)` | 3.78 ms | `build_ms` |
| NVMe | `disk_restart::64m-churn (log replay)` | 4.51 ms | `log_replay_ms` |

## `v0.3.2` Reference (`c781563`, `c8gd.metal-24xl`)

Key metrics from [`c781563-v0.3.2.json`](c781563-v0.3.2.json) (`include_competitors=true`, `11.14s` total runtime):

| Suite | Benchmark | Result | Metric |
| --- | --- | ---: | --- |
| Micro | `shared_reads::owner_reads_hot/4096` | 1.21 µs | `median_ns` |
| Micro | `shared_reads::owner_reads_hot/1048576` | 29.43 µs | `median_ns` |
| Micro | `shared_reads::unshared_reads_hot/4096` | 1.22 µs | `median_ns` |
| Micro | `shared_reads::unshared_reads_hot/1048576` | 27.37 µs | `median_ns` |
| Micro | `shared_reads::client_reads_hot/4096` | 8.90 µs | `median_ns` |
| Micro | `shared_reads::client_reads_hot/1048576` | 31.99 µs | `median_ns` |
| NVMe | `cold_reads::t4 (throughput)` | 19.33 GB/s | `gb_per_s` |
| NVMe | `cold_reads::t4 (p99)` | 9.21 ms | `p99_us` |
| NVMe | `cold_reads::foyer-tuned (throughput)` | 18.84 GB/s | `gb_per_s` |
| NVMe | `cold_reads::foyer-tuned (p99)` | 9.16 ms | `p99_us` |
| NVMe | `cold_reads::kismet (throughput)` | 19.24 GB/s | `gb_per_s` |
| NVMe | `cold_reads::kismet (p99)` | 11.05 ms | `p99_us` |
| NVMe | `disk_restart::64m-files (rebuild)` | 1.61 ms | `build_ms` |
| NVMe | `disk_restart::1m-files (rebuild)` | 2.38 ms | `build_ms` |
