# t4 Bare-Metal Benchmark Baselines

Recorded snapshots from RunsOn spot `c8gd.metal-24xl` (ARM64 Graviton4, 96 vCPU, 188.3 GiB RAM, 3×1.9 TB local NVMe RAID0 at `/mnt/ephemeral`, kernel `7.0.0-1021-aws`, `extras=s3-cache+real-fsync`, `BENCH_CPUS=2..95`).

Future runs can compare directly against any JSON file here with:

```bash
python3 bench/ci/run-suite.py compare \
  --base bench/baselines/623f907-main-2026-12-21.json \
  --head <new-results.json> \
  --out-md comparison.md \
  --out-json comparison.json
```

*(Note: `623f907-main-2026-12-21.json` was captured with symmetric paired temp-dir retention (`temp_dirs_retained=true`) and 64 GiB paired NVMe preconditioning, matching paired CI `head/results.json`.)*

## Snapshots

| File | Commit | Date | Description | Run |
| --- | --- | --- | --- | --- |
| [`c781563-v0.3.2.json`](c781563-v0.3.2.json) | `c781563ecab85f8b7f782321e469908592a7d00f` | 2026-11-19 | Last `v0.3.2` commit prior to Phase 1 (pre-zero-copy warm hits, pre-spillover, pre-bypass, pre-footer-race fix) | [#50502145450](https://github.com/spiraldb/t4/actions/runs/50502145450) |
| [`07d4248-main-2026-12-19.json`](07d4248-main-2026-12-19.json) | `07d424886a429c00e98af64c9b9f5378c5209595` | 2026-12-19 | Post-Phase 1 `main` baseline (`#114`, `#115`, `#116`, `#117`, `#120` + benchmark suite `#121`, `#122`) | [#50502145450](https://github.com/spiraldb/t4/actions/runs/50502145450) |
| [`30c5915-main-2026-12-20.json`](30c5915-main-2026-12-20.json) | `30c5915a0a682503a6be4d7f00f62cd303dfacbb` | 2026-12-20 | Post-stabilization `main` baseline (`#130`, `#149`, `#150`, `#158`; 80 metrics: 63 gated + 17 informational, `temp_dirs_retained=true`) | [#50678799228](https://github.com/spiraldb/t4/actions/runs/50678799228) |
| [`623f907-main-2026-12-21.json`](623f907-main-2026-12-21.json) | `623f9071e6c698afa14aa648cac704b39c277b16` | 2026-12-21 | Post-write-through & full-suite stabilization `main` baseline (`#141`, `#170`, `#171`, `#173`, `#177`, `#182`, `#185`; 84 metrics: 67 gated + 17 informational, `temp_dirs_retained=true`, preconditioned NVMe) | [#50754467296](https://github.com/spiraldb/t4/actions/runs/50754467296) |

## Current `main` Baseline: `623f907` (2026-12-21)

Key metrics from [`623f907-main-2026-12-21.json`](623f907-main-2026-12-21.json) (`rustc 1.100.1`, `temp_dirs_retained=true`, `17.78s` total runtime; see JSON for all 84 records):

| Suite | Benchmark | Result | Metric |
| --- | --- | ---: | --- |
| Micro | `cache_paths::try_read_memory_hit/4096` | **174.2 ns** | `median_ns` |
| Micro | `cache_paths::warm_ram_read/4096` | **233.8 ns** | `median_ns` |
| Micro | `cache_paths::cold_point_read_bypass/4096` | **3.00 µs** | `median_ns` |
| Micro | `cache_paths::contended_try_read_memory_hit/4096/t=16` | **3.40 µs** | `mean_ns` |
| Micro | `cache_paths::remote_admit_committed_try_read/4096` | **1.36 µs** | `median_ns` |
| Micro | `cache_paths::t4_caching_write_through_put_read/4096` | **2.90 µs** | `median_ns` |
| Micro | `shared_reads::owner_reads_hot/4096` | **234.4 ns** | `median_ns` |
| Micro | `shared_reads::client_reads_hot/4096` | **9.25 µs** | `median_ns` |
| Workloads | `tier_workload::spillover_scan_pass1_cold` | **9.39 GB/s** | `gb_per_s` |
| Workloads | `tier_workload::spillover_scan_pass2_warm` | **21.89 GB/s** | `gb_per_s` |
| Workloads | `tier_workload::cold_point_4k_bypass` | **8.08 µs** | `p50_ns` |
| Workloads | `tier_workload::cold_point_4k_widen` | **5.82 ms** | `p50_ns` |
| Workloads | `tier_workload::cold_tail_default_4k` | **5.82 ms** | `p50_ns` |
| Workloads | `tier_workload::warm_try_read_memory_contended_4k` | **3.71 µs** | `p50_ns` |
| Workloads | `tier_workload::warm_file_read_contended_1m` | **3.75 µs** | `p50_ns` |
| Workloads | `tier_workload::net_coalesce_and_merge` | **2.15 GB/s** | `gb_per_s` |
| Workloads | `tier_workload::net_straggler_raced` | **3.20 ms** | `p50_ns` |
| NVMe | `cold_reads::t4` | **18.84 GB/s** | `gb_per_s` |
| NVMe | `disk_restart::64m-files (rebuild / log replay)` | **1.95 ms / 2.08 ms** | `build_ms` / `log_replay_ms` |
| NVMe | `disk_restart::1m-files (rebuild / log replay)` | **2.56 ms / 2.41 ms** | `build_ms` / `log_replay_ms` |
| NVMe | `disk_restart::64m-churn (rebuild / log replay)` | **1.22 ms / 1.65 ms** | `build_ms` / `log_replay_ms` |

## Paired Same-Host Comparison: `c781563` (`v0.3.2`) → `07d4248` (`main`)

Both revisions ran back-to-back on the same `c8gd.metal-24xl` host in [run #50502145450](https://github.com/spiraldb/t4/actions/runs/50502145450) with `include_competitors=true` (`t4`, `foyer-tuned`, `kismet`).

### Microbenchmarks (`divan`)

| Benchmark | `c781563` (`v0.3.2`) | `07d4248` (`main`) | Delta |
| --- | ---: | ---: | ---: |
| `shared_reads::owner_reads_hot/4096` | 1.21 µs | **285.5 ns** | **-76.5%** |
| `shared_reads::owner_reads_hot/1048576` | 29.43 µs | **291.7 ns** | **-99.0%** |
| `shared_reads::unshared_reads_hot/4096` | 1.22 µs | **285.5 ns** | **-76.6%** |
| `shared_reads::unshared_reads_hot/1048576` | 27.37 µs | **285.4 ns** | **-99.0%** |
| `shared_reads::client_reads_hot/4096` | 8.90 µs | **8.92 µs** | +0.2% |
| `shared_reads::client_reads_hot/1048576` | 31.99 µs | **32.21 µs** | +0.7% |
| `cache_paths::try_read_memory_miss` | — | **26.8 ns** | new |
| `cache_paths::try_read_memory_hit/64` | — | **176.6 ns** | new |
| `cache_paths::try_read_memory_hit/4096` | — | **176.6 ns** | new |
| `cache_paths::try_read_memory_hit/1048576` | — | **172.8 ns** | new |
| `cache_paths::try_read_memory_hit/2097152` | — | **44.62 µs** | new |
| `cache_paths::warm_ram_read/4096` | — | **289.8 ns** | new |
| `cache_paths::warm_ram_read/65536` | — | **288.4 ns** | new |
| `cache_paths::warm_ram_read/1048576` | — | **288.8 ns** | new |
| `cache_paths::warm_ram_read/2097152` | — | **46.47 µs** | new |
| `cache_paths::cold_point_read_bypass/4096` | — | **2.75 µs** | new |
| `cache_paths::cold_point_read_bypass/65536` | — | **3.85 µs** | new |
| `cache_paths::cold_point_read_discard/4096` | — | **25.15 µs** | new |
| `cache_paths::cold_point_read_discard/65536` | — | **30.98 µs** | new |

### Tier Workloads (`tier_workload`)

| Benchmark | `07d4248` (`main`) | Metric | Notes |
| --- | ---: | --- | --- |
| `tier_workload::spillover_scan_pass1_cold` | **8.66 GB/s** | `gb_per_s` | p99 18.61 ms, GETs 4096 |
| `tier_workload::spillover_scan_pass2_warm` | **22.06 GB/s** | `gb_per_s` | p99 4.35 ms, GETs 0 |
| `tier_workload::cold_point_4k_bypass` | **22.62 µs** | `p50_ns` | p99 157.46 µs, GETs 4096 |
| `tier_workload::cold_point_4k_widen` | **11.33 ms** | `p50_ns` | p99 18.89 ms, GETs 4096 |
| `tier_workload::cold_tail_default_4k` | **3.76 ms** | `p50_ns` | p99 8.11 ms, GETs 512 |
| `tier_workload::warm_try_read_memory_4k` | **152.0 ns** | `p50_ns` | p99 167.0 ns, GETs 0 |
| `tier_workload::warm_try_read_memory_1m` | **152.0 ns** | `p50_ns` | p99 166.0 ns, GETs 0 |
| `tier_workload::warm_file_read_4k` | **177.0 ns** | `p50_ns` | p99 207.0 ns, GETs 0 |
| `tier_workload::warm_file_read_1m` | **177.0 ns** | `p50_ns` | p99 208.0 ns, GETs 0 |

### NVMe Disk & Persistence (`cold_reads`, `disk_restart`)

| Benchmark | `c781563` (`v0.3.2`) | `07d4248` (`main`) | Delta |
| --- | ---: | ---: | ---: |
| `cold_reads::t4 (throughput)` | 19.33 GB/s | **18.79 GB/s** | -2.8% |
| `cold_reads::t4 (p99)` | 9.21 ms | **9.18 ms** | -0.4% |
| `cold_reads::foyer-tuned (throughput)` | 18.84 GB/s | **17.68 GB/s** | -6.2% |
| `cold_reads::foyer-tuned (p99)` | 9.16 ms | **18.12 ms** | +97.7% |
| `cold_reads::kismet (throughput)` | 19.24 GB/s | **18.89 GB/s** | -1.8% |
| `cold_reads::kismet (p99)` | 11.05 ms | **11.87 ms** | +7.4% |
| `disk_restart::64m-files (rebuild)` | 1.61 ms | **1.60 ms** | -0.8% |
| `disk_restart::1m-files (rebuild)` | 2.38 ms | **2.31 ms** | -2.7% |
