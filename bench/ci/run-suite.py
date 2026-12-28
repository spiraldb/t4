#!/usr/bin/env python3
"""Run and compare t4 benchmark suites on bare-metal CI hosts or locally (stdlib only)."""

from __future__ import annotations

import argparse
import contextlib
import csv
import datetime as dt
import errno
import functools
import glob
import json
import math
import mmap
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

try:
    import resource
except ImportError:
    resource = None  # type: ignore[assignment]


WORKLOAD_SCHEMA_VERSION = 5
TIME_UNIT_TO_NS = {"ns": 1.0, "µs": 1_000.0, "us": 1_000.0, "ms": 1_000_000.0, "s": 1_000_000_000.0}


@dataclass(frozen=True)
class MetricSpec:
    unit: str
    higher_is_better: bool
    precision: int
    informational: bool = False


METRIC_SPECS: dict[str, MetricSpec] = {
    "median_ns": MetricSpec("ns", False, 3),
    "mean_ns": MetricSpec("ns", False, 3),
    "p50_ns": MetricSpec("ns", False, 1),
    "p99_ns": MetricSpec("ns", False, 1, informational=True),
    "p99_us": MetricSpec("us", False, 1, informational=True),
    "gb_per_s": MetricSpec("GB/s", True, 3),
    "durable_gb_per_s": MetricSpec("GB/s", True, 3),
    "cpu_s_per_gb": MetricSpec("s/GB", False, 6),
    "build_ms": MetricSpec("ms", False, 3),
    "log_replay_ms": MetricSpec("ms", False, 3),
    "drop_ms": MetricSpec("ms", False, 3, informational=True),
    "shutdown_ms": MetricSpec("ms", False, 6, informational=True),
}

INFORMATIONAL_METRICS = frozenset(k for k, spec in METRIC_SPECS.items() if spec.informational)
GATED_TAIL_IDS = frozenset({"workloads/net_straggler_raced/p99_ns"})


SINGLE_BLOCK_WARM_RAM_6PCT_IDS = frozenset({
    "micro/cache_paths/warm_ram_read/4096",
    "micro/cache_paths/warm_ram_read/65536",
    "micro/cache_paths/warm_ram_read/1048576",
    "micro/cache_paths/remote_warm_ram_read/4096",
    "micro/cache_paths/remote_warm_ram_read/1048576",
    "micro/cache_paths/remote_immutable_warm_ram_read/4096",
    "micro/cache_paths/remote_immutable_warm_ram_read/1048576",
    "micro/cache_paths/contended_warm_ram_read/4096/t=1",
    "micro/cache_paths/contended_warm_ram_read/1048576/t=1",
    "micro/cache_paths/object_store_get_range_warm/4096",
    "micro/cache_paths/object_store_get_range_warm/1048576",
    "micro/cache_paths/object_store_trait_get_range_warm/4096",
    "micro/cache_paths/object_store_trait_get_range_warm/1048576",
    "micro/shared_reads/owner_reads_hot/4096",
    "micro/shared_reads/owner_reads_hot/1048576",
    "micro/shared_reads/unshared_reads_hot/4096",
    "micro/shared_reads/unshared_reads_hot/1048576",
})
SINGLE_BLOCK_TRY_READ_8PCT_IDS = frozenset({
    "micro/cache_paths/try_read_memory_hit/64",
    "micro/cache_paths/try_read_memory_hit/4096",
    "micro/cache_paths/try_read_memory_hit/1048576",
    "micro/cache_paths/remote_try_read_memory_hit/64",
    "micro/cache_paths/remote_try_read_memory_hit/4096",
    "micro/cache_paths/remote_try_read_memory_hit/1048576",
    "micro/cache_paths/remote_immutable_try_read_memory_hit/64",
    "micro/cache_paths/remote_immutable_try_read_memory_hit/4096",
    "micro/cache_paths/remote_immutable_try_read_memory_hit/1048576",
    "micro/cache_paths/contended_try_read_memory_hit/4096/t=1",
    "micro/cache_paths/contended_try_read_memory_hit/1048576/t=1",
    "micro/cache_paths/distinct_try_read_memory_hit/4096/t=1",
    "micro/cache_paths/distinct_try_read_memory_hit/1048576/t=1",
    "micro/cache_paths/full_pool_try_read_memory_hit/4096/t=1",
})


def regression_threshold_pct(rec_id: str, override: float | None = None) -> float:
    if override is not None:
        return override
    if rec_id in SINGLE_BLOCK_WARM_RAM_6PCT_IDS:
        return 6.0
    if rec_id in SINGLE_BLOCK_TRY_READ_8PCT_IDS:
        return 8.0
    return 10.0


DEFAULT_MIN_ABS_DELTA_NS = 5.0
DEFAULT_MIN_ABS_DELTA_MS = 0.25
DEFAULT_MIN_ABS_DELTA_S_PER_GB = 0.003

# `net_straggler_raced` p50 experiences one 2 ms simulated first-byte sleep (~0.5 ms tick floor),
# while p99 experiences two cascaded Tokio timer-wheel sleeps (~1.12 ms tick step -> 1.2 ms floor).
TOKIO_TIMER_MIN_ABS_DELTA_NS: dict[str, float] = {
    "workloads/net_straggler_raced/p50_ns": 500_000.0,
    "workloads/net_straggler_raced/p99_ns": 1_200_000.0,
}

SINGLE_MOUNT_STRIPE_COUNT = 3
VALID_SUITES = ("micro", "workloads", "nvme")

# Explicitly reviewed duplicate synchronous warm-RAM rows retired from `tier_workload.rs` in
# schema v2 because `divan` in `cache_paths.rs` already gates the exact same hot-RAM paths.
SCHEMA_V1_RETIRED_IDS: frozenset[str] = frozenset(
    f"workloads/{case}/{metric}"
    for case in (
        "warm_try_read_memory_4k",
        "warm_try_read_memory_1m",
        "warm_file_read_4k",
        "warm_file_read_1m",
        "warm_try_read_memory_contended_4k",
        "warm_file_read_contended_1m",
    )
    for metric in ("p50_ns", "p99_ns")
)

# Pre-#276 (`<= v0.4.0`) `compaction_path_churn` dropped ~33% of `Admit::Disk` blocks whose eager
# 0-block `LogEntry::Path` entries were wiped by compaction; schema v3 versions the post-#276
# lazy-path series so `v0.4.0` release-anchor checks do not compare 67%-written vs 83%-written runs.
SCHEMA_V2_RETIRED_IDS: frozenset[str] = frozenset(
    f"workloads/compaction_path_churn/{metric}"
    for metric in ("gb_per_s", "durable_gb_per_s", "p99_ns", "shutdown_ms")
)

RETIRED_BENCHMARK_IDS: frozenset[str] = SCHEMA_V1_RETIRED_IDS | SCHEMA_V2_RETIRED_IDS

SCHEMA_V2_ADDED_IDS: frozenset[str] = frozenset(
    {
        "micro/cache_paths/distinct_try_read_memory_hit/4096/t=1",
        "micro/cache_paths/distinct_try_read_memory_hit/4096/t=16",
        "micro/cache_paths/distinct_try_read_memory_hit/1048576/t=1",
        "micro/cache_paths/distinct_try_read_memory_hit/1048576/t=16",
        "micro/cache_paths/known_files_lookup_64k",
        "micro/cache_paths/object_store_get_ranges_warm",
        "micro/shared_reads/client_reads_warm_disk/4096",
        "micro/shared_reads/client_reads_warm_disk/1048576",
        "nvme/cold_reads/t4/cpu_s_per_gb",
        "nvme/cold_reads/t4-striped/cpu_s_per_gb",
        "nvme/cold_reads/t4-qd1-4k/p50_ns",
        "nvme/cold_reads/t4-qd1-4k/p99_us",
        "nvme/cold_reads/t4-qd1-1m/p50_ns",
        "nvme/cold_reads/t4-qd1-1m/p99_us",
    }
)

SCHEMA_V3_ADDED_IDS: frozenset[str] = frozenset(
    {
        "workloads/compaction_lazy_path_churn/gb_per_s",
        "workloads/compaction_lazy_path_churn/durable_gb_per_s",
    }
)

SCHEMA_V4_ADDED_IDS = frozenset(
    f"micro/cache_paths/full_pool_try_read_memory_hit/4096/t={threads}" for threads in (1, 16)
)

SCHEMA_V5_CACHE_PATHS = frozenset({
    "micro/cache_paths/known_files_open_64k",
    "micro/cache_paths/object_store_trait_get_range_warm/4096",
    "micro/cache_paths/object_store_trait_get_range_warm/1048576",
})
SCHEMA_V5_SHARED_READS = frozenset({
    "micro/shared_reads/client_reads_cold_staged",
    "micro/shared_reads/client_reads_hot/2097152",
    "micro/shared_reads/client_reads_hot_retained",
})
SCHEMA_V5_WORKLOADS = frozenset({"workloads/clock_hot_scan/gb_per_s"})
SCHEMA_V5_ADDED_IDS = SCHEMA_V5_CACHE_PATHS | SCHEMA_V5_SHARED_READS | SCHEMA_V5_WORKLOADS

EXPECTED_MICRO_IDS_BY_BENCH: dict[str, frozenset[str]] = {
    "cache_paths": SCHEMA_V4_ADDED_IDS | SCHEMA_V5_CACHE_PATHS | frozenset(
        f"micro/cache_paths/{suffix}"
        for suffix in (
            "cold_point_read_bypass/4096",
            "cold_point_read_bypass/65536",
            "cold_point_read_discard/4096",
            "cold_point_read_discard/65536",
            "contended_try_read_memory_hit/4096/t=1",
            "contended_try_read_memory_hit/4096/t=16",
            "contended_try_read_memory_hit/1048576/t=1",
            "contended_try_read_memory_hit/1048576/t=16",
            "contended_warm_ram_read/4096/t=1",
            "contended_warm_ram_read/4096/t=16",
            "contended_warm_ram_read/1048576/t=1",
            "contended_warm_ram_read/1048576/t=16",
            "distinct_try_read_memory_hit/4096/t=1",
            "distinct_try_read_memory_hit/4096/t=16",
            "distinct_try_read_memory_hit/1048576/t=1",
            "distinct_try_read_memory_hit/1048576/t=16",
            "known_files_lookup_64k",
            "object_store_get_range_warm/4096",
            "object_store_get_range_warm/1048576",
            "object_store_get_ranges_warm",
            "remote_admit_committed_try_read/4096",
            "remote_admit_committed_try_read/1048576",
            "remote_immutable_try_read_memory_hit/64",
            "remote_immutable_try_read_memory_hit/4096",
            "remote_immutable_try_read_memory_hit/1048576",
            "remote_immutable_warm_ram_read/4096",
            "remote_immutable_warm_ram_read/1048576",
            "remote_try_read_memory_hit/64",
            "remote_try_read_memory_hit/4096",
            "remote_try_read_memory_hit/1048576",
            "remote_warm_ram_read/4096",
            "remote_warm_ram_read/1048576",
            "t4_caching_write_through_put_read/4096",
            "t4_caching_write_through_put_read/1048576",
            "try_read_memory_miss",
            "warm_ram_read_pins_exhausted/4096",
            "warm_ram_read_pins_exhausted/1048576",
            "try_read_memory_hit/64",
            "try_read_memory_hit/4096",
            "try_read_memory_hit/1048576",
            "try_read_memory_hit/2097152",
            "warm_ram_read/4096",
            "warm_ram_read/65536",
            "warm_ram_read/1048576",
            "warm_ram_read/2097152",
        )
    ),
    "shared_reads": SCHEMA_V5_SHARED_READS | frozenset(
        f"micro/shared_reads/{name}/{size}"
        for name in (
            "client_reads_hot",
            "client_reads_hot_contended",
            "client_reads_warm_disk",
            "owner_reads_hot",
            "unshared_reads_hot",
        )
        for size in (4096, 1048576)
    ),
}

EXPECTED_WORKLOAD_IDS: frozenset[str] = SCHEMA_V5_WORKLOADS | frozenset(
    {
        "workloads/spillover_scan_pass1_cold/gb_per_s",
        "workloads/spillover_scan_pass2_warm/gb_per_s",
        "workloads/cold_point_4k_bypass/p50_ns",
        "workloads/cold_point_4k_widen/p50_ns",
        "workloads/cold_tail_default_4k/p50_ns",
        "workloads/net_coalesce_and_merge/gb_per_s",
        "workloads/net_straggler_raced/p50_ns",
        "workloads/net_straggler_raced/p99_ns",
        "workloads/compaction_lazy_path_churn/gb_per_s",
        "workloads/compaction_lazy_path_churn/durable_gb_per_s",
    }
)


def make_record(
    rec_id: str,
    suite: str,
    name: str,
    metric: str,
    value: float,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    spec = METRIC_SPECS[metric]
    rec: dict[str, Any] = {
        "id": rec_id,
        "suite": suite,
        "name": name,
        "metric": metric,
        "value": round(value, spec.precision),
        "unit": spec.unit,
        "higher_is_better": spec.higher_is_better,
    }
    if details is not None:
        rec["details"] = details
    return rec


def expected_nvme_ids(*, smoke: bool, include_competitors: bool) -> frozenset[str]:
    caches = ["t4", "t4-striped"] + (["foyer-tuned", "kismet"] if include_competitors else [])
    ids = {f"nvme/cold_reads/{tag}/{m}" for tag in caches for m in ("throughput", "p99_us")}
    ids |= {f"nvme/cold_reads/{tag}/cpu_s_per_gb" for tag in ("t4", "t4-striped")}
    ids |= {f"nvme/cold_reads/{tag}/{m}" for tag in ("t4-qd1-4k", "t4-qd1-1m") for m in ("p50_ns", "p99_us")}
    restarts = ("smoke-4m", "smoke-churn") if smoke else ("64m-files", "1m-files", "64m-churn")
    ids |= {f"nvme/disk_restart/{case}/{m}" for case in restarts for m in ("build_ms", "log_replay_ms")}
    return frozenset(ids)


def validate_suite_completeness(
    system: dict[str, Any],
    records: list[dict[str, Any]],
    label: str,
    *,
    suite_override: str | None = None,
    ignore_allow_missing: bool = False,
) -> None:
    """Enforce expected benchmark record completeness for a declared suite."""
    suite = suite_override if suite_override is not None else system.get("suite")
    if suite is None:
        return
    if not isinstance(suite, str) or suite not in ("all", *VALID_SUITES):
        raise ValueError(f"{label} payload has invalid suite {suite!r}")

    for flag_name in ("smoke", "include_competitors", "allow_missing"):
        flag_val = system.get(flag_name)
        if flag_val is not None and not isinstance(flag_val, bool):
            raise ValueError(f"{label} payload system.{flag_name} must be boolean, got {flag_val!r}")
    schema_raw = system.get("workload_schema_version")
    if schema_raw is not None and (isinstance(schema_raw, bool) or not isinstance(schema_raw, int)):
        raise ValueError(
            f"{label} payload system.workload_schema_version must be int, got {schema_raw!r}"
        )

    smoke = bool(system.get("smoke", False))
    include_competitors = bool(system.get("include_competitors", False))
    allow_missing = not ignore_allow_missing and bool(system.get("allow_missing", False))
    schema_version = schema_raw if isinstance(schema_raw, int) else 1

    raw_skipped = system.get("skipped_missing_targets")
    if raw_skipped is not None and (
        not isinstance(raw_skipped, list) or not all(isinstance(s, str) for s in raw_skipped)
    ):
        raise ValueError(
            f"{label} payload system.skipped_missing_targets must be list[str], got {raw_skipped!r}"
        )
    skipped_targets = set(raw_skipped or ()) if allow_missing else set()

    exempt_ids: set[str] = set()
    if not ignore_allow_missing:
        if schema_version < 2:
            exempt_ids.update(SCHEMA_V2_ADDED_IDS)
        if schema_version < 3:
            exempt_ids.update(SCHEMA_V3_ADDED_IDS)
        if schema_version < 4:
            exempt_ids.update(SCHEMA_V4_ADDED_IDS)
        if schema_version < 5:
            exempt_ids.update(SCHEMA_V5_ADDED_IDS)

    expected_suites = set(VALID_SUITES) if suite == "all" else {suite}
    if "micro/cache_paths" in skipped_targets and "micro/shared_reads" in skipped_targets:
        expected_suites.discard("micro")
    if "workloads/tier_workload" in skipped_targets:
        expected_suites.discard("workloads")

    present_ids = {rec["id"] for rec in records}
    missing_suites = sorted(expected_suites - {rec["suite"] for rec in records})
    if missing_suites:
        raise ValueError(
            f"{label} payload for suite {suite!r} is missing required suite(s): {missing_suites}"
        )

    missing_ids: set[str] = set()
    if "micro" in expected_suites:
        for bench_name, bench_ids in EXPECTED_MICRO_IDS_BY_BENCH.items():
            if f"micro/{bench_name}" in skipped_targets:
                continue
            prefix = f"micro/{bench_name}/"
            if smoke:
                if not any(rec_id.startswith(prefix) for rec_id in present_ids):
                    missing_ids.add(f"{prefix}*")
            else:
                missing_ids.update((bench_ids - exempt_ids) - present_ids)
    if "workloads" in expected_suites:
        missing_ids.update((EXPECTED_WORKLOAD_IDS - exempt_ids) - present_ids)
    if "nvme" in expected_suites:
        nvme_expected = set(expected_nvme_ids(smoke=smoke, include_competitors=include_competitors))
        for skipped in skipped_targets:
            if skipped.startswith("nvme/cold_reads/"):
                case_label = skipped.removeprefix("nvme/cold_reads/")
                nvme_expected = {
                    rid for rid in nvme_expected if not rid.startswith(f"nvme/cold_reads/{case_label}/")
                }
            elif skipped.startswith("nvme/disk_restart/"):
                case_name = skipped.removeprefix("nvme/disk_restart/")
                nvme_expected = {
                    rid for rid in nvme_expected if not rid.startswith(f"nvme/disk_restart/{case_name}/")
                }
        missing_ids.update((nvme_expected - exempt_ids) - present_ids)
    if missing_ids:
        raise ValueError(
            f"{label} payload for suite {suite!r} is missing expected benchmark record(s): "
            f"{sorted(missing_ids)}"
        )


# `shared_reads` spawns up to 17 live threads (`HotFile`'s 3 caches + 4 Divan workers, and
# `WarmDiskFile`'s 9 threads including 4 concurrent 100 µs `SpinWait` loops), so 8 CPUs forced
# co-scheduling collisions across `SpinWait::BEFORE_SLEEP`.
MICRO_BENCH_MAX_CPUS = {"cache_paths": 16, "shared_reads": 32}
# Cap `#[tokio::main]` NVMe binaries (`cold_reads`, `disk_restart`) to 16 dedicated cores and
# `tier_workload` to a 32-core `taskset` slice with `TOKIO_WORKER_THREADS` capped at 16 across
# `base`, `head`, and `anchor` so 32-way `cold_tail_default_4k` admission churn leaves dedicated
# cores for `t4-disk-writer` / `t4-io-worker` (and `cold_point_4k_bypass`'s 16 pinned threads).
# Also disable `mimalloc` v3's background `MADV_DONTNEED` purge timer (default 1,000 ms) across
# runs so post-fill / post-`PageCache::drop_all()` buffer decommits do not inject minor-fault or
# `mmap_lock` TLB-shootdown spikes into `cpu_s_per_gb` or `disk_restart`.
NVME_SUITE_MAX_CPUS = 16
WORKLOAD_MAX_CPUS = 32
WORKLOAD_MAX_TOKIO_WORKERS = 16
BENCH_EXTRA_ENV = {"MIMALLOC_PURGE_DELAY": "-1"}
DIVAN_TIME_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*(ns|µs|us|ms|s)\s*$")
DIVAN_BRANCH_RE = re.compile(r"^(?P<prefix>[│\s]*)(?P<branch>[├╰]─)\s+(?P<rest>.*)$")


def _parse_cpu_list_prefix(cpu_spec: str, limit: int) -> list[int] | None:
    if limit <= 0 or not cpu_spec.strip():
        return None
    cpus: list[int] = []
    seen: set[int] = set()
    for part in cpu_spec.split(","):
        token = part.strip()
        if not token:
            return None
        stride = 1
        if ":" in token:
            token, stride_part = token.split(":", 1)
            if not stride_part.isdigit() or int(stride_part) <= 0:
                return None
            stride = int(stride_part)
        if "-" in token:
            start_s, end_s = token.split("-", 1)
            if not (start_s.isdigit() and end_s.isdigit()) or int(end_s) < int(start_s):
                return None
            seq = range(int(start_s), int(end_s) + 1, stride)
        else:
            if stride != 1 or not token.isdigit():
                return None
            seq = (int(token),)
        if len(cpus) <= limit:
            for cpu in seq:
                if cpu not in seen:
                    seen.add(cpu)
                    cpus.append(cpu)
                    if len(cpus) > limit:
                        break
    return cpus


def slice_cpu_list(cpu_spec: str, max_cpus: int) -> str:
    """Return the first `max_cpus` CPUs from a Linux taskset cpulist spec (or cpu_spec unchanged)."""
    cpus = _parse_cpu_list_prefix(cpu_spec, max_cpus)
    if cpus is None or len(cpus) <= max_cpus:
        return cpu_spec
    return ",".join(str(cpu) for cpu in cpus[:max_cpus])


def workload_tokio_workers(cpu_spec: str | None) -> int:
    """Cap `tier_workload` Tokio worker threads at 16 without oversubscribing smaller hosts."""
    if cpu_spec and (cpus := _parse_cpu_list_prefix(cpu_spec, WORKLOAD_MAX_TOKIO_WORKERS)):
        return min(len(cpus), WORKLOAD_MAX_TOKIO_WORKERS)
    return max(1, min(os.cpu_count() or 1, WORKLOAD_MAX_TOKIO_WORKERS))


def is_informational_record(rec: dict[str, Any]) -> bool:
    rec_id = rec.get("id")
    if isinstance(rec_id, str) and rec_id in GATED_TAIL_IDS:
        return False
    metric = rec.get("metric")
    key = metric if isinstance(metric, str) and metric else str(rec_id or "").rsplit("/", 1)[-1]
    if key == "cpu_s_per_gb" and str(rec_id).startswith("nvme/cold_reads/t4-qd1-"):
        return True
    return key in INFORMATIONAL_METRICS


def parse_time_to_ns(token: str) -> float | None:
    match = DIVAN_TIME_RE.match(token)
    return float(match.group(1)) * TIME_UNIT_TO_NS[match.group(2)] if match else None


def divan_uses_mean(full_name: str, leaf_name: str) -> bool:
    # Divan omits the thread leaf for a single fixed thread count.
    if full_name.startswith("client_reads_hot_contended/"):
        return True
    if not full_name.startswith(("contended_", "distinct_", "full_pool_")) or not leaf_name.startswith("t="):
        return False
    threads = leaf_name[2:]
    return threads.isdigit() and int(threads) > 1


def parse_divan_output(suite_name: str, text: str) -> list[dict[str, Any]]:
    """Parse `--color never` divan output into normalized latency records (median_ns or mean_ns)."""
    records: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    group_stack: list[str] = []

    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        match = DIVAN_BRANCH_RE.match(raw_line)
        if not match:
            continue
        depth = len(match.group("prefix")) // 3
        cols = [part.strip() for part in match.group("rest").split("│")]
        head = cols[0]

        if len(cols) >= 4 and all(col == "" for col in cols[1:]):
            if not head:
                raise ValueError(f"malformed divan group header in {suite_name} line {line_no}: {raw_line!r}")
            del group_stack[depth:]
            group_stack.append(head)
            continue
        if len(cols) < 6:
            raise ValueError(
                f"malformed divan row in {suite_name} line {line_no}: expected 6 columns, got {len(cols)}: {raw_line!r}"
            )

        head_parts = head.split()
        if len(head_parts) < 3:
            raise ValueError(f"malformed divan timing row in {suite_name} line {line_no}: {raw_line!r}")
        fastest_ns = parse_time_to_ns(f"{head_parts[-2]} {head_parts[-1]}")
        slowest_ns, median_ns, mean_ns = (parse_time_to_ns(cols[i]) for i in (1, 2, 3))
        if fastest_ns is None or slowest_ns is None or median_ns is None or mean_ns is None:
            raise ValueError(f"malformed divan timing values in {suite_name} line {line_no}: {raw_line!r}")
        for col_name, val_ns in (("fastest", fastest_ns), ("slowest", slowest_ns), ("median", median_ns), ("mean", mean_ns)):
            if not math.isfinite(val_ns) or val_ns < 0.0:
                raise ValueError(f"invalid divan {col_name} timing in {suite_name} line {line_no}: {raw_line!r}")

        leaf_name = " ".join(head_parts[:-2])
        if not leaf_name:
            raise ValueError(f"malformed divan leaf name in {suite_name} line {line_no}: {raw_line!r}")
        del group_stack[depth:]
        full_name = "/".join([*group_stack, leaf_name])

        for idx, count_label in ((4, "samples"), (5, "iters")):
            if cols[idx] and (not cols[idx].isdigit() or int(cols[idx]) <= 0):
                raise ValueError(f"malformed divan {count_label} count in {suite_name} line {line_no}: {raw_line!r}")
        use_mean = divan_uses_mean(full_name, leaf_name)
        primary_ns = mean_ns if use_mean else median_ns
        if primary_ns <= 0.0:
            raise ValueError(f"non-positive divan timing in {suite_name} line {line_no}: {raw_line!r}")
        rec_id = f"micro/{suite_name}/{full_name}"
        if rec_id in seen_ids:
            raise ValueError(f"duplicate divan benchmark id {rec_id!r} in {suite_name} line {line_no}")
        seen_ids.add(rec_id)
        records.append(
            make_record(
                rec_id,
                "micro",
                f"{suite_name}::{full_name}",
                "mean_ns" if use_mean else "median_ns",
                primary_ns,
                {
                    "fastest_ns": round(fastest_ns, 3),
                    "slowest_ns": round(slowest_ns, 3),
                    "median_ns": round(median_ns, 3),
                    "mean_ns": round(mean_ns, 3),
                    "samples": int(cols[4]) if cols[4] else None,
                    "iters": int(cols[5]) if cols[5] else None,
                },
            )
        )
    return records


def find_executable(target_dir: Path, name: str, is_bench: bool = False) -> Path:
    """Locate a prebuilt binary or divan bench executable inside a staged dir or target/release."""
    if not is_bench:
        candidate = target_dir / name
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
        raise FileNotFoundError(f"prebuilt binary not found: {candidate}")

    staged = target_dir / f"bench-{name}"
    if staged.is_file() and os.access(staged, os.X_OK):
        return staged

    pattern = str(target_dir / "deps" / f"{name}-*")
    candidates = [
        Path(p)
        for p in glob.glob(pattern)
        if not p.endswith((".d", ".rlib", ".rmeta", ".so", ".dylib", ".pdb"))
        and Path(p).is_file()
        and os.access(p, os.X_OK)
    ]
    if not candidates:
        raise FileNotFoundError(f"prebuilt bench executable matching {pattern} not found")
    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    return candidates[0]


@functools.lru_cache(maxsize=16)
def binary_help_text(exe: Path) -> str | None:
    """Return `--help` output for a clap binary (or None if `--help` is unsupported)."""
    try:
        proc = subprocess.run(
            [str(exe), "--help"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
            check=False,
        )
        return proc.stdout if (proc.returncode == 0 and proc.stdout and "Usage:" in proc.stdout) else None
    except OSError:
        return None


@functools.lru_cache(maxsize=16)
def binary_list_text(exe: Path) -> str | None:
    """Return `--list` output for a divan/libtest bench binary (or None if unsupported)."""
    try:
        proc = subprocess.run(
            [str(exe), "--list", "--color", "never"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
            check=False,
        )
        out = proc.stdout or ""
        return out if (proc.returncode == 0 and (": benchmark" in out or ": test" in out or "├─ " in out)) else None
    except OSError:
        return None


def detect_target_schema_version(target_dir: Path, records: list[dict[str, Any]]) -> int:
    """Detect the workload schema version of prebuilt historical binaries in `target_dir`."""
    if any(rec["id"] in SCHEMA_V1_RETIRED_IDS for rec in records):
        return 1
    with contextlib.suppress(FileNotFoundError):
        cold_help = binary_help_text(find_executable(target_dir, "cold_reads"))
        if cold_help is not None and "--read-bytes" not in cold_help:
            return 1
    version = WORKLOAD_SCHEMA_VERSION
    with contextlib.suppress(FileNotFoundError):
        tier_help = binary_help_text(find_executable(target_dir, "tier_workload"))
        if tier_help is not None and "clock-hot-scan" not in tier_help:
            version = 4
    for bench_name, v2_marker, v5_marker in (
        ("cache_paths", "known_files_lookup_64k", "known_files_open_64k"),
        ("shared_reads", "client_reads_warm_disk", "client_reads_cold_staged"),
    ):
        with contextlib.suppress(FileNotFoundError):
            listing = binary_list_text(find_executable(target_dir, bench_name, is_bench=True))
            if listing is None:
                continue
            if v2_marker not in listing:
                return 1
            if v5_marker not in listing:
                version = min(version, 4)
            if bench_name == "cache_paths" and "full_pool_try_read_memory_hit" not in listing:
                version = 3
    if any(rec["id"] in SCHEMA_V2_RETIRED_IDS for rec in records):
        return 2
    return version


BENCH_NOFILE_LIMIT = 65536


def prlimit_nofile_candidates() -> list[str]:
    if resource is None:
        return []
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY or soft >= BENCH_NOFILE_LIMIT:
        return []
    if hard == resource.RLIM_INFINITY:
        return [f"--nofile={BENCH_NOFILE_LIMIT}:unlimited"]
    if hard >= BENCH_NOFILE_LIMIT:
        return [f"--nofile={BENCH_NOFILE_LIMIT}:{hard}"]
    candidates = [f"--nofile={BENCH_NOFILE_LIMIT}:{BENCH_NOFILE_LIMIT}"] if os.geteuid() == 0 else []
    if hard > soft:
        candidates.append(f"--nofile={hard}:{hard}")
    return candidates


def probe_prlimit_flag(flag: str, true_bin: str) -> bool:
    return (
        subprocess.run(
            ["prlimit", flag, true_bin],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
            check=False,
        ).returncode
        == 0
    )


@functools.lru_cache(maxsize=1)
def prlimit_flags() -> tuple[str, ...]:
    if platform.system() != "Linux" or not shutil.which("prlimit"):
        return ()
    true_bin = shutil.which("true") or "/bin/true"
    flags: list[str] = []
    if os.geteuid() == 0 and probe_prlimit_flag("--memlock=unlimited:unlimited", true_bin):
        flags.append("--memlock=unlimited:unlimited")
    for candidate in prlimit_nofile_candidates():
        if probe_prlimit_flag(candidate, true_bin):
            flags.append(candidate)
            break
    return tuple(flags)


def prepare_host_memory(proc_vm_dir: Path = Path("/proc/sys/vm")) -> list[str]:
    """Flush clean page cache and compact buddy pages on Linux (root) before benchmark suites."""
    geteuid = getattr(os, "geteuid", None)
    if platform.system() != "Linux" or geteuid is None or geteuid() != 0:
        return []
    sync_fn = getattr(os, "sync", None)
    if sync_fn is not None:
        sync_fn()
    applied: list[str] = []
    for name, payload in (("drop_caches", b"3\n"), ("compact_memory", b"1\n")):
        ctl = proc_vm_dir / name
        try:
            with os.fdopen(os.open(ctl, os.O_WRONLY), "wb") as f:
                f.write(payload)
            applied.append(name)
        except OSError as exc:
            sys.stderr.write(f"warning: failed to write {ctl}: {exc}\n")
    return applied


def wrap_command(cmd: list[str], bench_cpus: str | None) -> list[str]:
    wrapped = list(cmd)
    if bench_cpus and shutil.which("taskset"):
        wrapped = ["taskset", "-c", bench_cpus, *wrapped]
    flags = prlimit_flags()
    return ["prlimit", *flags, *wrapped] if flags else wrapped


def run_cmd(
    cmd: list[str],
    *,
    bench_cpus: str | None,
    timeout_s: int,
    log_path: Path,
    extra_env: dict[str, str] | None = None,
) -> tuple[str, float]:
    full_cmd = wrap_command(cmd, bench_cpus)
    env = {**os.environ, **extra_env} if extra_env else None
    started = time.monotonic()
    print(f"+ {' '.join(full_cmd)}", flush=True)
    proc = subprocess.run(
        full_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=timeout_s, env=env, check=False
    )
    elapsed = time.monotonic() - started
    log_path.write_text(proc.stdout, encoding="utf-8")
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        tail = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()][-5:]
        detail = " | ".join(tail)
        if os.environ.get("GITHUB_ACTIONS") == "true":
            print(
                f"::error title=Benchmark command failed ({Path(cmd[0]).name})::"
                f"exit {proc.returncode} after {elapsed:.1f}s: {detail}",
                flush=True,
            )
        suffix = f" — {detail}" if detail else ""
        raise RuntimeError(f"command failed (exit {proc.returncode}) after {elapsed:.1f}s: {' '.join(cmd)}{suffix}")
    return proc.stdout, elapsed


def detect_rustc_version() -> str:
    """Resolve `rustc --version` across normal and `sudo -E` environments."""
    candidates: list[tuple[str | None, dict[str, str]]] = [(shutil.which("rustc"), {})]
    if cargo_home := os.environ.get("CARGO_HOME"):
        candidates.append((str(Path(cargo_home) / "bin/rustc"), {}))
    if rustup_home := os.environ.get("RUSTUP_HOME"):
        candidates += [(p, {}) for p in sorted(glob.glob(str(Path(rustup_home) / "toolchains/*/bin/rustc")))]
    if sudo_user := os.environ.get("SUDO_USER"):
        uh = Path(os.path.expanduser(f"~{sudo_user}"))
        uenv = {"HOME": str(uh), "CARGO_HOME": str(uh / ".cargo"), "RUSTUP_HOME": str(uh / ".rustup")}
        candidates.append((str(uh / ".cargo/bin/rustc"), uenv))
        candidates += [(p, uenv) for p in sorted(glob.glob(str(uh / ".rustup/toolchains/*/bin/rustc")))]
    candidates.append((str(Path.home() / ".cargo/bin/rustc"), {}))

    for rustc_bin, env_overrides in candidates:
        if rustc_bin and os.path.isfile(rustc_bin) and os.access(rustc_bin, os.X_OK):
            proc = subprocess.run(
                [rustc_bin, "--version"],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=5,
                env={**os.environ, **env_overrides},
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return proc.stdout.strip()
    return "unknown"


def _sanitize_sysfs_token(raw: str) -> str:
    cleaned = raw.replace("\x00", "").strip()
    return "_".join(cleaned.split())


def probe_linux_storage_metadata(
    nvme_dirs: list[str],
    *,
    sys_block_dir: Path = Path("/sys/block"),
    proc_mounts_path: Path = Path("/proc/mounts"),
) -> dict[str, Any]:
    """Best-effort Linux block/filesystem metadata for NVMe storage profile identification."""
    metadata: dict[str, Any] = {}
    if sys_block_dir.is_dir():
        nvme_candidates = sorted(p for p in sys_block_dir.glob("nvme*") if p.is_dir())
        ec2_nvmes: list[Path] = []
        for disk_dir in nvme_candidates:
            with contextlib.suppress(OSError):
                model = (disk_dir / "device/model").read_text(encoding="utf-8", errors="replace").replace("\x00", "").strip()
                if model == "Amazon EC2 NVMe Instance Storage":
                    ec2_nvmes.append(disk_dir)
        selected_nvmes = ec2_nvmes or nvme_candidates

        firmwares: set[str] = set()
        write_caches: set[str] = set()
        md_chunks: set[str] = set()
        for disk_dir in selected_nvmes:
            with contextlib.suppress(OSError):
                if fw := _sanitize_sysfs_token((disk_dir / "device/firmware_rev").read_text(encoding="utf-8", errors="replace")):
                    firmwares.add(fw)
            with contextlib.suppress(OSError):
                if wc := _sanitize_sysfs_token((disk_dir / "queue/write_cache").read_text(encoding="utf-8", errors="replace")):
                    write_caches.add(wc)
            with contextlib.suppress(OSError):
                for holder_chunk in sorted(disk_dir.glob("holders/md*/md/chunk_size")):
                    if chunk := _sanitize_sysfs_token(holder_chunk.read_text(encoding="utf-8", errors="replace")):
                        md_chunks.add(chunk)

        if not md_chunks:
            with contextlib.suppress(OSError):
                for md_chunk_path in sorted(sys_block_dir.glob("md*/md/chunk_size")):
                    if chunk := _sanitize_sysfs_token(md_chunk_path.read_text(encoding="utf-8", errors="replace")):
                        md_chunks.add(chunk)

        if firmwares:
            metadata["nvme_firmware"] = ",".join(sorted(firmwares))
        if write_caches:
            metadata["nvme_write_cache"] = ",".join(sorted(write_caches))
        if md_chunks:
            sorted_chunks = sorted(md_chunks)
            if len(sorted_chunks) == 1 and sorted_chunks[0].isdigit():
                metadata["md_chunk_size"] = int(sorted_chunks[0])
            else:
                metadata["md_chunk_size"] = ",".join(sorted_chunks)

    if nvme_dirs and proc_mounts_path.is_file():
        mounts: list[tuple[str, str]] = []
        with contextlib.suppress(OSError):
            for line in proc_mounts_path.read_text(encoding="utf-8", errors="replace").splitlines():
                parts = line.split()
                if len(parts) >= 3:
                    mnt = parts[1].replace("\\040", " ").replace("\\011", "\t")
                    fstype = _sanitize_sysfs_token(parts[2])
                    if fstype:
                        mounts.append((mnt, fstype))
        if mounts:
            fstypes: set[str] = set()
            for raw_dir in nvme_dirs:
                target = os.path.realpath(raw_dir) if os.path.exists(raw_dir) else os.path.normpath(raw_dir)
                best_mnt, best_fs = "", ""
                for mnt, fstype in mounts:
                    if mnt == "/" or target == mnt or target.startswith(mnt.rstrip("/") + "/"):
                        if len(mnt) >= len(best_mnt):
                            best_mnt, best_fs = mnt, fstype
                if best_fs:
                    fstypes.add(best_fs)
            if fstypes:
                metadata["ephemeral_fstype"] = ",".join(sorted(fstypes))

    return metadata


def collect_system_info(
    nvme_dirs: list[str], nvme_backed: bool, bench_cpus: str | None, commit: str
) -> dict[str, Any]:
    cpu_model = platform.processor() or "unknown"
    mem_gib: float | None = None
    if Path("/proc/cpuinfo").is_file():
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.lower().startswith(("model name", "hardware")):
                cpu_model = line.split(":", 1)[1].strip()
                break
    if Path("/proc/meminfo").is_file():
        for line in Path("/proc/meminfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("MemTotal:"):
                mem_gib = round(int(line.split()[1]) / (1024 * 1024), 1)
                break

    info: dict[str, Any] = {
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "commit": commit,
        "rustc_version": detect_rustc_version(),
        "workload_schema_version": WORKLOAD_SCHEMA_VERSION,
        "hostname": platform.node(),
        "os": platform.system(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_model": cpu_model,
        "cpu_count": os.cpu_count(),
        "mem_gib": mem_gib,
        "bench_cpus": bench_cpus,
        "nvme_dirs": nvme_dirs,
        "nvme_backed": nvme_backed,
    }
    for env_key, sys_key in (
        ("T4_BENCH_NVME_TOPOLOGY", "nvme_topology"),
        ("T4_BENCH_CPU_GOVERNOR", "cpu_governor"),
        ("T4_BENCH_NVME_FIRMWARE", "nvme_firmware"),
        ("T4_BENCH_NVME_WRITE_CACHE", "nvme_write_cache"),
        ("T4_BENCH_EPHEMERAL_FSTYPE", "ephemeral_fstype"),
    ):
        if val := os.environ.get(env_key):
            info[sys_key] = val
    for env_key, sys_key in (
        ("T4_BENCH_RAW_NVME_COUNT", "raw_nvme_count"),
        ("T4_BENCH_VERIFIED_IRQS", "verified_irqs"),
        ("T4_BENCH_MANAGED_IRQS", "managed_irqs"),
    ):
        val = os.environ.get(env_key)
        if val is not None and val.isdigit():
            info[sys_key] = int(val)
    if md_val := os.environ.get("T4_BENCH_MD_CHUNK_SIZE"):
        info["md_chunk_size"] = int(md_val) if md_val.isdigit() else md_val
    for sys_key, probed_val in probe_linux_storage_metadata(nvme_dirs).items():
        info.setdefault(sys_key, probed_val)
    return info


def _extract_cold_reads_cpu_seconds(row: dict[str, str], label: str) -> float | None:
    """Extract high-resolution `CLOCK_PROCESS_CPUTIME_ID` `cpu_seconds` (schema v2+).

    Legacy v1 CSVs lack `cpu_seconds` and only expose 10 ms tick-quantized `/proc/self/stat`
    `user_cpu_ms + system_cpu_ms` from an un-reopened, log-less harness; do not synthesize a
    gated `cpu_s_per_gb` record from incommensurable `/proc/self/stat` ticks.
    """
    if cpu_raw := (row.get("cpu_seconds") or "").strip():
        return _require_positive_float(float(cpu_raw), f"cold_reads {label} cpu_seconds")
    return None


def _csv_rows(path: Path, required: set[str]) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        header = reader.fieldnames or []
        missing = sorted(required.difference(header))
        if missing:
            raise RuntimeError(f"{path} lacks required CSV columns {missing}")
        if len(header) != len(set(header)):
            raise RuntimeError(f"{path} contains duplicate CSV columns")
        rows = list(reader)
    for line, row in enumerate(rows, 2):
        if None in row or None in row.values():
            raise RuntimeError(f"{path} row {line} differs from the CSV header in length")
    return rows


def _check_csv_fields(row: dict[str, str], label: str, expected: dict[str, int]) -> None:
    for key, value in expected.items():
        if row.get(key) != str(value):
            raise RuntimeError(f"{label} expected {key}={value}, got {row.get(key)!r}")


def parse_cold_reads_csv(csv_path: Path, case: ColdReadCase) -> list[dict[str, Any]]:
    suite_tag = case.label
    rows = _csv_rows(csv_path, {
        "cache", "pass", "blocks", "in_flight", "seconds", "gb_per_s", "source_gets",
        "misses", "wrong", "p50_us", "p99_us", "max_us",
    })
    if not rows or len(rows) != case.passes:
        raise RuntimeError(f"cold_reads {suite_tag} expected {case.passes} passes, got {len(rows)}")

    read_bytes = case.read_bytes or 1_048_576
    # Rust prints the Debug name FoyerTuned for the CLI value foyer-tuned.
    expected_cache = case.cache_kind.replace("-", "").casefold()
    for index, row in enumerate(rows):
        label = f"cold_reads {suite_tag} pass {index}"
        expected = {"pass": index, "blocks": case.blocks, "in_flight": case.in_flight}
        if "read_bytes" in row or case.read_bytes is not None:
            expected["read_bytes"] = read_bytes
        _check_csv_fields(row, label, expected)
        if row["cache"].casefold() not in (expected_cache, case.cache_kind.casefold()):
            raise RuntimeError(f"{label} expected cache={case.cache_kind}, got {row['cache']!r}")
        misses, wrong, source_gets = int(row["misses"]), int(row["wrong"]), int(row["source_gets"])
        if misses != 0 or wrong != 0:
            raise RuntimeError(
                f"cold_reads {suite_tag} pass {row['pass']} failed integrity: misses={misses}, wrong={wrong}"
            )
        if expected_cache == "t4" and source_gets != 0:
            raise RuntimeError(
                f"cold_reads {suite_tag} pass {row['pass']} issued {source_gets} unexpected T4 source GETs"
            )

    last = rows[-1]
    is_latency = case.latency_primary
    blocks, in_flight = case.blocks, case.in_flight
    p50_us = _require_finite_float(float(last["p50_us"]), f"cold_reads {suite_tag} p50_us")
    p99_us = _require_positive_float(float(last["p99_us"]), f"cold_reads {suite_tag} p99_us")
    max_us = _require_finite_float(float(last["max_us"]), f"cold_reads {suite_tag} max_us")
    seconds = _require_finite_float(float(last["seconds"]), f"cold_reads {suite_tag} seconds")
    cpu_seconds = _extract_cold_reads_cpu_seconds(last, suite_tag)
    base_details: dict[str, Any] = {
        "blocks": blocks,
        "in_flight": in_flight,
        "seconds": seconds,
        "p50_us": p50_us,
        "p99_us": p99_us,
        "max_us": max_us,
        "source_gets": int(last["source_gets"]),
    }
    if cpu_seconds is not None:
        base_details["cpu_seconds"] = round(cpu_seconds, 6)

    records: list[dict[str, Any]] = []
    if is_latency:
        p50_ns_raw = (last.get("p50_ns") or "").strip()
        p50_ns = _require_positive_float(
            float(p50_ns_raw) if p50_ns_raw else p50_us * 1_000.0, f"cold_reads {suite_tag} p50_ns"
        )
        details = {"read_bytes": read_bytes, **base_details}
        if mean_ns_raw := (last.get("mean_ns") or "").strip():
            details["mean_ns"] = round(
                _require_positive_float(float(mean_ns_raw), f"cold_reads {suite_tag} mean_ns"), 1
            )
        records.append(
            make_record(
                f"nvme/cold_reads/{suite_tag}/p50_ns",
                "nvme",
                f"cold_reads::{suite_tag} (p50)",
                "p50_ns",
                p50_ns,
                details,
            )
        )
    else:
        gb_per_s = _require_positive_float(float(last["gb_per_s"]), f"cold_reads {suite_tag} gb_per_s")
        records.append(
            make_record(
                f"nvme/cold_reads/{suite_tag}/throughput",
                "nvme",
                f"cold_reads::{suite_tag} (throughput)",
                "gb_per_s",
                gb_per_s,
                base_details,
            )
        )

    if (is_latency or suite_tag in ("t4", "t4-striped")) and cpu_seconds is not None and blocks > 0:
        gb_read = (blocks * read_bytes) / 1e9
        cpu_s_per_gb = _require_positive_float(
            cpu_seconds / gb_read, f"cold_reads {suite_tag} cpu_s_per_gb"
        )
        records.append(
            make_record(
                f"nvme/cold_reads/{suite_tag}/cpu_s_per_gb",
                "nvme",
                f"cold_reads::{suite_tag} (CPU cost)",
                "cpu_s_per_gb",
                cpu_s_per_gb,
                {"cpu_seconds": round(cpu_seconds, 6), "gb_read": round(gb_read, 6)},
            )
        )

    records.append(
        make_record(
            f"nvme/cold_reads/{suite_tag}/p99_us",
            "nvme",
            f"cold_reads::{suite_tag} (p99)",
            "p99_us",
            p99_us,
            {"p50_us": p50_us, "max_us": max_us},
        )
    )
    return records


def parse_disk_restart_csv(
    csv_path: Path, case_name: str, *, blocks: int, file_blocks: int, restarts: int
) -> list[dict[str, Any]]:
    rows = _csv_rows(csv_path, {
        "restart", "blocks", "file_blocks", "cache_files", "log_bytes", "drop_ms", "build_ms", "gets_after_build",
    })
    for row in rows:
        _check_csv_fields(row, f"disk_restart {case_name}", {"blocks": blocks, "file_blocks": file_blocks})
    # Only the numbered restarts contribute to the metrics.
    start = 1 if rows and rows[0]["restart"] == "first" else 0
    end = -1 if rows and rows[-1]["restart"] == "no-log" else None
    restart_rows = rows[start:end]
    if restarts < 2 or len(restart_rows) != restarts:
        raise RuntimeError(f"disk_restart {case_name} expected {restarts} restarts, got {len(restart_rows)}")
    for index, row in enumerate(restart_rows, 1):
        _check_csv_fields(row, f"disk_restart {case_name}", {"restart": index})
        gets = int(row["gets_after_build"])
        if gets != 0:
            raise RuntimeError(
                f"disk_restart {case_name} restart {row['restart']} issued {gets} unexpected refetches"
            )

    def row_details(row: dict[str, str]) -> dict[str, Any]:
        return {k: int(row[k]) for k in ("blocks", "file_blocks", "cache_files", "log_bytes")}

    first, last = restart_rows[0], restart_rows[-1]
    build_ms = _require_positive_float(
        float(last["build_ms"]), f"disk_restart {case_name} build_ms"
    )
    last_drop_ms = (
        _require_finite_float(float(last["drop_ms"]), f"disk_restart {case_name} drop_ms")
        if last["drop_ms"]
        else 0.0
    )
    first_build_ms = _require_positive_float(
        float(first["build_ms"]), f"disk_restart {case_name} log_replay_ms"
    )
    first_details = row_details(first)

    records = [
        make_record(
            f"nvme/disk_restart/{case_name}/build_ms",
            "nvme",
            f"disk_restart::{case_name} (rebuild)",
            "build_ms",
            build_ms,
            {"drop_ms": round(last_drop_ms, 3), **row_details(last)},
        ),
        make_record(
            f"nvme/disk_restart/{case_name}/log_replay_ms",
            "nvme",
            f"disk_restart::{case_name} (log replay)",
            "log_replay_ms",
            first_build_ms,
            dict(first_details),
        ),
    ]
    if first_drop_raw := (first.get("drop_ms") or "").strip():
        first_drop_ms = _require_positive_float(float(first_drop_raw), f"disk_restart {case_name} drop_ms")
        records.append(
            make_record(
                f"nvme/disk_restart/{case_name}/drop_ms",
                "nvme",
                f"disk_restart::{case_name} (drop)",
                "drop_ms",
                first_drop_ms,
                dict(first_details),
            )
        )
    return records


def _require_finite_float(val: Any, label: str) -> float:
    if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)):
        raise ValueError(f"{label} must be a finite number, got {val!r}")
    return float(val)


def _require_positive_float(val: Any, label: str) -> float:
    val_f = _require_finite_float(val, label)
    if val_f <= 0.0:
        raise ValueError(f"{label} must be > 0, got {val!r}")
    return val_f


def _require_non_negative_int(val: Any, label: str) -> int:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"{label} must be a finite non-negative integer, got {val!r}")
    if isinstance(val, float) and (not math.isfinite(val) or not val.is_integer()):
        raise ValueError(f"{label} must be a finite non-negative integer, got {val!r}")
    int_val = int(val)
    if int_val < 0:
        raise ValueError(f"{label} must be >= 0, got {val!r}")
    return int_val


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        try:
            handle = os.fdopen(fd, "w", encoding="utf-8")
        except BaseException:
            os.close(fd)
            raise
        with handle:
            handle.write(text)
            handle.flush()
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def parse_tier_workload_json(json_path: Path) -> list[dict[str, Any]]:
    data = json.loads(json_path.read_text(encoding="utf-8"))
    if not data:
        raise RuntimeError(f"tier_workload produced no rows in {json_path}")
    records: list[dict[str, Any]] = []

    def opt_float(item: dict[str, Any], key: str, case: str, *, positive: bool = False) -> float | None:
        raw = item.get(key)
        if raw is None:
            return None
        return (_require_positive_float if positive else _require_finite_float)(raw, f"tier_workload {case} {key}")

    for item in data:
        case = item["case"]
        cpu_val = opt_float(item, "cpu_seconds", case)
        shutdown_val = opt_float(item, "shutdown_ms", case, positive=True)
        durable_gb_val = opt_float(item, "durable_gb_per_s", case, positive=True)
        durable_cpu_val = opt_float(item, "durable_cpu_seconds", case)
        for key in ("max_ns", "elapsed_ms", "ops_per_s"):
            opt_float(item, key, case)
        if item.get("ops") is not None:
            _require_non_negative_int(item.get("ops"), f"tier_workload {case} ops")
        resident_raw = item.get("resident_paths")
        resident_paths = (
            _require_non_negative_int(resident_raw, f"tier_workload {case} resident_paths")
            if resident_raw is not None
            else None
        )
        counters = {
            k: _require_non_negative_int(item.get(k), f"tier_workload {case} {k}")
            for k in ("source_gets", "fetched_bytes", "asked_bytes")
        }
        p99_checked = opt_float(item, "p99_ns", case)
        if p99_checked is not None and p99_checked < 0.0:
            raise ValueError(f"tier_workload {case} p99_ns must be >= 0, got {item.get('p99_ns')!r}")

        if case.startswith(("warm_", "cold_point_", "cold_tail_", "net_straggler_")):
            p50_val = _require_positive_float(item.get("p50_ns"), f"tier_workload {case} p50_ns")
            opt_float(item, "gb_per_s", case)
            details: dict[str, Any] = {
                "p99_ns": item.get("p99_ns"),
                "max_ns": item.get("max_ns"),
                "gb_per_s": item.get("gb_per_s"),
                "ops_per_s": item.get("ops_per_s"),
                **counters,
            }
            if cpu_val is not None:
                details["cpu_seconds"] = round(cpu_val, 4)
            records.append(
                make_record(f"workloads/{case}/p50_ns", "workloads", f"tier_workload::{case} (p50)", "p50_ns", p50_val, details)
            )
        else:
            gb_val = _require_positive_float(item.get("gb_per_s"), f"tier_workload {case} gb_per_s")
            if case == "clock_hot_scan" and (counters["source_gets"] or counters["fetched_bytes"]):
                raise ValueError("clock_hot_scan requires zero source GETs and bytes")
            if case == "compaction_lazy_path_churn":
                if not resident_paths or not p99_checked or not shutdown_val:
                    raise ValueError(f"{case} requires disk replay, p99 latency and shutdown time")
                if durable_gb_val is None or durable_gb_val > gb_val:
                    raise ValueError(f"{case} requires durable throughput at or below batch throughput")
                if (
                    counters["asked_bytes"] != counters["source_gets"] * (1 << 20)
                    or counters["fetched_bytes"] != counters["asked_bytes"]
                ):
                    raise ValueError(f"{case} requires one full fetch per measured file")
                if counters["source_gets"] != item.get("ops") or resident_paths > counters["source_gets"]:
                    raise ValueError(f"{case} has inconsistent GET and replay counts")
            opt_float(item, "p50_ns", case)
            details = {"elapsed_ms": item.get("elapsed_ms"), "p50_ns": item.get("p50_ns"), "p99_ns": item.get("p99_ns"), **counters}
            if cpu_val is not None:
                details["cpu_seconds"] = round(cpu_val, 4)
            if shutdown_val is not None:
                details["shutdown_ms"] = round(shutdown_val, 6)
            if resident_paths is not None:
                details["resident_paths"] = resident_paths
            records.append(
                make_record(f"workloads/{case}/gb_per_s", "workloads", f"tier_workload::{case} (throughput)", "gb_per_s", gb_val, details)
            )

        if durable_gb_val is not None:
            durable_details: dict[str, Any] = dict(counters)
            if shutdown_val is not None:
                durable_details["shutdown_ms"] = round(shutdown_val, 6)
            if durable_cpu_val is not None:
                durable_details["cpu_seconds"] = round(durable_cpu_val, 4)
            if resident_paths is not None:
                durable_details["resident_paths"] = resident_paths
            records.append(
                make_record(
                    f"workloads/{case}/durable_gb_per_s",
                    "workloads",
                    f"tier_workload::{case} (durable throughput)",
                    "durable_gb_per_s",
                    durable_gb_val,
                    durable_details,
                )
            )

        p99_val = (
            _require_positive_float(item.get("p99_ns"), f"tier_workload {case} p99_ns")
            if case == "net_straggler_raced"
            else (p99_checked if (p99_checked is not None and p99_checked > 0.0) else None)
        )
        if p99_val is not None:
            p99_details: dict[str, Any] = {"p50_ns": item.get("p50_ns"), "max_ns": item.get("max_ns")}
            if case == "net_straggler_raced":
                p99_details.update(counters)
                if cpu_val is not None:
                    p99_details["cpu_seconds"] = round(cpu_val, 4)
            records.append(
                make_record(f"workloads/{case}/p99_ns", "workloads", f"tier_workload::{case} (p99)", "p99_ns", p99_val, p99_details)
            )

        if shutdown_val is not None:
            shutdown_details = {"resident_paths": resident_paths} if resident_paths is not None else {}
            records.append(
                make_record(
                    f"workloads/{case}/shutdown_ms",
                    "workloads",
                    f"tier_workload::{case} (shutdown drain)",
                    "shutdown_ms",
                    shutdown_val,
                    shutdown_details,
                )
            )
    return records


def format_value(value: float, unit: str) -> str:
    if unit == "ns":
        if value >= 1_000_000:
            return f"{value / 1_000_000:.2f} ms"
        return f"{value / 1_000:.2f} µs" if value >= 1_000 else f"{value:.1f} ns"
    if unit == "us":
        return f"{value / 1_000:.2f} ms" if value >= 1_000 else f"{value:.1f} µs"
    if unit in ("ms", "GB/s"):
        return f"{value:.2f} {unit}"
    if unit == "s/GB":
        return f"{value:.4f} s/GB"
    return f"{value:.3g} {unit}"


SUITE_TITLES = (
    ("micro", "Microbenchmarks (divan)"),
    ("workloads", "Tier Workloads"),
    ("nvme", "NVMe Disk & Persistence"),
)


def render_summary_markdown(
    system: dict[str, Any], records: list[dict[str, Any]], total_seconds: float
) -> str:
    lines = [
        f"## t4 Benchmarks (`{system['commit'][:10]}`)",
        "",
        f"- **Host:** `{system['arch']}` · `{system['cpu_count']}` CPUs (`{system['cpu_model']}`) · `{system['mem_gib']}` GiB RAM · kernel `{system['kernel']}`",
        f"- **Storage:** `nvme_backed={system['nvme_backed']}` · dirs `{', '.join(system['nvme_dirs'])}` · total runtime `{total_seconds:.1f}s`",
        "",
    ]
    for suite_key, title in SUITE_TITLES:
        group = [r for r in records if r["suite"] == suite_key]
        if not group:
            continue
        lines += [f"### {title}", "", "| Benchmark | Result | Metric | Notes |", "| --- | ---: | --- | --- |"]
        for rec in group:
            notes = []
            details = rec.get("details", {})
            if details.get("p50_ns") is not None and rec["metric"] not in ("p50_ns", "p99_ns"):
                notes.append(f"p50 {format_value(float(details['p50_ns']), 'ns')}")
            if details.get("p99_ns") is not None and rec["metric"] != "p99_ns":
                notes.append(f"p99 {format_value(float(details['p99_ns']), 'ns')}")
            if details.get("p99_us") is not None and rec["metric"] != "p99_us":
                notes.append(f"p99 {format_value(float(details['p99_us']), 'us')}")
            if details.get("cpu_seconds") is not None and rec["metric"] != "cpu_s_per_gb":
                notes.append(f"cpu {float(details['cpu_seconds']):.2f}s")
            if "source_gets" in details:
                notes.append(f"GETs {details['source_gets']}")
            if "drop_ms" in details:
                notes.append(f"drop {details['drop_ms']:.1f} ms")
            if details.get("shutdown_ms") is not None and rec["metric"] != "shutdown_ms":
                notes.append(f"shutdown {float(details['shutdown_ms']):.2f} ms")
            if details.get("resident_paths") is not None:
                notes.append(f"resident {details['resident_paths']}")
            lines.append(
                f"| `{rec['name']}` | **{format_value(rec['value'], rec['unit'])}** | `{rec['metric']}` | {', '.join(notes)} |"
            )
        lines.append("")
    return "\n".join(lines)


BENCH_ALIGN_RUSTFLAGS = (
    "-C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=6"
)


def _run_cargo_build_json(repo_root: Path, extra_args: list[str]) -> list[dict[str, Any]]:
    use_bench_profile = "--benches" in extra_args
    profile_args = (
        ["--profile", "bench", "--config", "profile.bench.codegen-units=1"]
        if use_bench_profile
        else ["--release"]
    )
    env: dict[str, str] | None = None
    if use_bench_profile and "CARGO_ENCODED_RUSTFLAGS" not in os.environ:
        env = dict(os.environ)
        existing = env.get("RUSTFLAGS", "").strip()
        if "-align-all-functions=" not in existing:
            env["RUSTFLAGS"] = f"{existing} {BENCH_ALIGN_RUSTFLAGS}".strip()
    cmd = ["cargo", "build", *profile_args, "--locked", "-p", "t4-bench", "--message-format=json-render-diagnostics", *extra_args]
    print(f"+ {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, cwd=repo_root, env=env, stdout=subprocess.PIPE, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"cargo build failed with exit code {proc.returncode}")
    artifacts: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        if line.startswith("{"):
            with contextlib.suppress(json.JSONDecodeError):
                msg = json.loads(line)
                if msg.get("reason") == "compiler-artifact" and msg.get("executable"):
                    artifacts.append(msg)
    return artifacts


def bench_has_feature(repo_root: Path, feature: str) -> bool:
    """Return True when bench/Cargo.toml defines `feature` under [features]."""
    manifest = repo_root / "bench/Cargo.toml"
    if not manifest.is_file():
        return False
    in_features = False
    for raw_line in manifest.read_text(encoding="utf-8").splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("["):
            in_features = line == "[features]"
        elif in_features:
            key, sep, _ = line.partition("=")
            if sep and key.strip() == feature:
                return True
    return False


def cmd_build(args: argparse.Namespace) -> int:
    """Build release t4-bench binaries and divan benches and stage executables into --out-dir."""
    repo_root, out_dir = Path(args.repo_root).resolve(), Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    wanted_bins = ["cold_reads", "disk_restart"]
    if (repo_root / "bench/src/bin/tier_workload.rs").is_file():
        wanted_bins.append("tier_workload")

    bin_args: list[str] = []
    if getattr(args, "include_competitors", False) and bench_has_feature(repo_root, "query-bench"):
        bin_args += ["--features", "query-bench"]
    for bin_name in wanted_bins:
        bin_args += ["--bin", bin_name]

    staged: dict[str, str] = {}
    for msg in _run_cargo_build_json(repo_root, bin_args):
        if msg.get("profile", {}).get("test", False):
            continue
        target = msg.get("target", {})
        name = target.get("name")
        if "bin" in target.get("kind", []) and name in wanted_bins:
            dest = out_dir / name
            shutil.copy2(msg["executable"], dest)
            staged[name] = str(dest)

    for msg in _run_cargo_build_json(repo_root, ["--benches"]):
        target = msg.get("target", {})
        name = target.get("name")
        if "bench" in target.get("kind", []) and name:
            dest = out_dir / f"bench-{name}"
            shutil.copy2(msg["executable"], dest)
            staged[f"bench-{name}"] = str(dest)

    missing = [b for b in wanted_bins if b not in staged]
    if missing:
        raise RuntimeError(f"expected binaries were not staged: {missing}")
    print(f"Staged {len(staged)} executables into {out_dir}: {', '.join(sorted(staged))}", flush=True)
    return 0


MIN_KEEP_TEMP_FREE_GIB = 100
MIN_PAIRED_KEEP_TEMP_FREE_GIB = 550
EXTRA_RUN_KEEP_TEMP_GIB = 215
PRECONDITION_TOTAL_MIB = 64 * 1024
PRECONDITION_CHUNK_BYTES = 16 << 20


def precondition_nvme_dirs(
    dirs: list[Path],
    total_mib: int = PRECONDITION_TOTAL_MIB,
    min_free_after_gib: int = MIN_PAIRED_KEEP_TEMP_FREE_GIB,
    *,
    require_preconditioned: bool = False,
) -> list[Path]:
    """Write `total_mib` MiB of incompressible O_DIRECT data across `dirs` and keep the files."""
    if not dirs:
        raise ValueError("precondition_nvme_dirs requires at least one directory")
    if total_mib <= 0:
        raise ValueError(f"total_mib must be positive, got {total_mib}")
    if min_free_after_gib < 0:
        raise ValueError(f"min_free_after_gib must be >= 0, got {min_free_after_gib}")
    for path in dirs:
        path.mkdir(parents=True, exist_ok=True)

    per_dir_bytes = math.ceil(total_mib / len(dirs)) << 20
    min_free_after_bytes = min_free_after_gib << 30

    def skip_or_fail(reason: str) -> list[Path]:
        if require_preconditioned:
            raise RuntimeError(f"NVMe preconditioning required but failed: {reason}")
        sys.stderr.write(f"warning: skipping NVMe preconditioning ({reason})\n")
        return []

    needed_by_dev: dict[int, int] = {}
    dev_by_dir: list[tuple[Path, int]] = []
    for path in dirs:
        try:
            dev = os.stat(path).st_dev
        except OSError as exc:
            return skip_or_fail(f"stat {path}: {exc}")
        needed_by_dev[dev] = needed_by_dev.get(dev, 0) + per_dir_bytes
        dev_by_dir.append((path, dev))

    checked_devs: set[int] = set()
    for path, dev in dev_by_dir:
        if dev in checked_devs:
            continue
        checked_devs.add(dev)
        required = needed_by_dev[dev] + min_free_after_bytes
        try:
            free = shutil.disk_usage(path).free
        except OSError as exc:
            return skip_or_fail(f"disk_usage {path}: {exc}")
        if free < required:
            return skip_or_fail(
                f"on {path}: free={free / (1 << 30):.1f} GiB < required={required / (1 << 30):.1f} GiB"
            )

    chunk_bytes = min(PRECONDITION_CHUNK_BYTES, per_dir_bytes)
    created_files: list[Path] = []
    started = time.monotonic()

    def write_file(file_path: Path, view: memoryview, flags: int) -> None:
        fd = os.open(file_path, flags, 0o600)
        if file_path not in created_files:
            created_files.append(file_path)
        try:
            remaining = per_dir_bytes
            while remaining > 0:
                to_write = min(chunk_bytes, remaining)
                written_chunk = 0
                while written_chunk < to_write:
                    with view[written_chunk:to_write] as part:
                        written = os.write(fd, part)
                    if written <= 0:
                        raise OSError(f"short write to {file_path}")
                    written_chunk += written
                remaining -= to_write
            os.fsync(fd)
        finally:
            os.close(fd)

    buf = mmap.mmap(-1, chunk_bytes)
    try:
        buf[:] = os.urandom(chunk_bytes)
        with memoryview(buf) as view:
            base_flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
            direct_flag = getattr(os, "O_DIRECT", 0)
            for path in dirs:
                file_path = path / "precondition.bin"
                try:
                    write_file(file_path, view, base_flags | direct_flag)
                except OSError as exc:
                    if direct_flag and exc.errno == errno.EINVAL:
                        write_file(file_path, view, base_flags)
                    else:
                        raise
    except BaseException:
        for file_path in created_files:
            with contextlib.suppress(OSError):
                file_path.unlink()
        raise
    finally:
        buf.close()

    elapsed = max(time.monotonic() - started, 1e-6)
    total_written_gib = (per_dir_bytes * len(dirs)) / (1 << 30)
    print(
        f"Preconditioned {len(dirs)} NVMe dir(s) with {total_written_gib:.2f} GiB in {elapsed:.1f}s ({total_written_gib / elapsed:.2f} GiB/s)",
        flush=True,
    )
    return created_files


def cmd_precondition_nvme(args: argparse.Namespace) -> int:
    nvme_dirs = [Path(d) for d in args.nvme_dirs.split(":") if d]
    if not nvme_dirs:
        raise ValueError("--nvme-dirs must list at least one directory")
    precondition_nvme_dirs(
        nvme_dirs,
        total_mib=args.total_mib,
        min_free_after_gib=args.min_free_after_gib,
        require_preconditioned=bool(getattr(args, "require_preconditioned", False)),
    )
    return 0


def has_enough_free_space(dirs: list[Path], min_free_gib: int = MIN_KEEP_TEMP_FREE_GIB) -> bool:
    min_free_bytes = min_free_gib * (1 << 30)
    for path in dirs:
        try:
            if shutil.disk_usage(path).free < min_free_bytes:
                return False
        except OSError:
            return False
    return bool(dirs)


def make_temp_dirs(nvme_dirs: list[str], prefix: str) -> list[Path]:
    created: list[Path] = []
    try:
        for d in nvme_dirs:
            created.append(Path(tempfile.mkdtemp(prefix=prefix, dir=d)))
    except BaseException:
        for path in created:
            shutil.rmtree(path, ignore_errors=True)
        raise
    return created


def resolve_striped_dirs(phase_dirs: list[Path], stripe_count: int = SINGLE_MOUNT_STRIPE_COUNT) -> list[Path]:
    if len(phase_dirs) > 1:
        return list(phase_dirs)
    if len(phase_dirs) != 1 or stripe_count < 2:
        raise ValueError(
            f"resolve_striped_dirs requires >= 1 phase dir and stripe_count >= 2, got {len(phase_dirs)} dir(s), stripe_count={stripe_count}"
        )
    subdirs = [phase_dirs[0] / f"stripe-{idx}" for idx in range(stripe_count)]
    for subdir in subdirs:
        subdir.mkdir(parents=True, exist_ok=True)
    return subdirs


def can_retain_paired_runs(nvme_dirs: list[Path], runs: int = 2) -> bool:
    required_gib = MIN_PAIRED_KEEP_TEMP_FREE_GIB + max(0, runs - 2) * EXTRA_RUN_KEEP_TEMP_GIB
    return has_enough_free_space(nvme_dirs, required_gib)


def cmd_check_paired_retention(args: argparse.Namespace) -> int:
    nvme_dirs = [Path(d) for d in args.nvme_dirs.split(":") if d]
    if not nvme_dirs:
        raise ValueError("--nvme-dirs must list at least one directory")
    runs = int(getattr(args, "runs", 2))
    if runs < 2:
        raise ValueError(f"--runs must be >= 2, got {runs}")
    print("true" if can_retain_paired_runs(nvme_dirs, runs=runs) else "false")
    return 0


@dataclass(frozen=True)
class ColdReadCase:
    cache_kind: str
    label: str
    blocks: int
    in_flight: int
    passes: int
    striped: bool = False
    read_bytes: int | None = None
    latency_primary: bool = False


def build_cold_read_cases(*, smoke: bool, include_competitors: bool) -> list[ColdReadCase]:
    tp_blocks, tp_in_flight, passes, qd1_blocks = (8, 4, 1, 8) if smoke else (16384, 128, 2, 512)
    cases = [ColdReadCase("t4", "t4", tp_blocks, tp_in_flight, passes)]
    if include_competitors:
        cases += [ColdReadCase(c, c, tp_blocks, tp_in_flight, passes) for c in ("foyer-tuned", "kismet")]
    cases += [
        ColdReadCase("t4", "t4-striped", tp_blocks, tp_in_flight, passes, striped=True),
        ColdReadCase("t4", "t4-qd1-4k", qd1_blocks, 1, passes, read_bytes=4096, latency_primary=True),
        ColdReadCase("t4", "t4-qd1-1m", qd1_blocks, 1, passes, read_bytes=1_048_576, latency_primary=True),
    ]
    return cases


def cmd_run(args: argparse.Namespace) -> int:
    started_all = time.monotonic()
    target_dir, out_dir = Path(args.target_dir).resolve(), Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    nvme_dirs = [d for d in args.nvme_dirs.split(":") if d]
    if not nvme_dirs:
        raise ValueError("--nvme-dirs must list at least one directory")
    for d in nvme_dirs:
        Path(d).mkdir(parents=True, exist_ok=True)

    system = collect_system_info(nvme_dirs, args.nvme_backed, args.bench_cpus, args.commit)
    (out_dir / "system.json").write_text(json.dumps(system, indent=2) + "\n", encoding="utf-8")

    records: list[dict[str, Any]] = []
    skipped_targets: list[str] = []
    skipped_flags: dict[str, str] = {}
    suites = set(VALID_SUITES) if args.suite == "all" else {args.suite}
    keep_temp_dirs = bool(getattr(args, "keep_temp_dirs", False))

    def require_keep_temp_headroom(dirs: list[Path]) -> None:
        if not has_enough_free_space(dirs):
            raise RuntimeError(f"--keep-temp-dirs requires at least {MIN_KEEP_TEMP_FREE_GIB} GiB free; aborting run")

    with contextlib.ExitStack() as run_cleanup:

        @contextlib.contextmanager
        def phase_temp_dirs(parent_dirs: list[str], prefix: str) -> Any:
            dirs = make_temp_dirs(parent_dirs, prefix)
            try:
                if keep_temp_dirs:
                    require_keep_temp_headroom(dirs)
                yield dirs
                if keep_temp_dirs:
                    require_keep_temp_headroom(dirs)
            except BaseException:
                for path in dirs:
                    shutil.rmtree(path, ignore_errors=True)
                raise
            for path in dirs:
                if keep_temp_dirs:
                    run_cleanup.callback(shutil.rmtree, path, ignore_errors=True)
                else:
                    shutil.rmtree(path, ignore_errors=True)

        if "micro" in suites:
            for bench_name in ("cache_paths", "shared_reads"):
                try:
                    exe = find_executable(target_dir, bench_name, is_bench=True)
                except FileNotFoundError:
                    if args.allow_missing:
                        print(f"Skipping absent bench {bench_name} (--allow-missing)", flush=True)
                        skipped_targets.append(f"micro/{bench_name}")
                        continue
                    raise
                if not args.keep_page_cache:
                    prepare_host_memory()
                divan_args = ["--bench", "--color", "never", *(("--sample-count", "2", "--sample-size", "2") if args.smoke else ("--max-time", "2"))]
                bench_cpus = slice_cpu_list(args.bench_cpus, MICRO_BENCH_MAX_CPUS[bench_name]) if args.bench_cpus else None
                log_path = out_dir / f"divan-{bench_name}.log"
                if bench_name == "shared_reads":
                    with phase_temp_dirs([nvme_dirs[0]], "t4-bench-micro-shared-") as s_dirs:
                        stdout, _ = run_cmd(
                            [str(exe), *divan_args],
                            bench_cpus=bench_cpus,
                            timeout_s=120,
                            log_path=log_path,
                            extra_env={
                                **BENCH_EXTRA_ENV,
                                "T4_BENCH_DISK_DIR": str(s_dirs[0]),
                                "T4_BENCH_ALLOW_BUFFERED_IO": "0",
                            },
                        )
                    parsed = parse_divan_output(bench_name, stdout)
                elif bench_name == "cache_paths" and "known_files_" in binary_list_text(exe):
                    # Isolate 64K-path scale benchmarks into a second process so dropping 65,536
                    # small `KnownFile`/`ObjectMeta` allocations does not fragment mimalloc's
                    # small-object free lists across >48 4 KiB L1-DTLB pages before `object_store_*`.
                    hot_stdout, _ = run_cmd(
                        [str(exe), *divan_args, "--skip", "known_files_"],
                        bench_cpus=bench_cpus,
                        timeout_s=120,
                        log_path=log_path,
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    scale_stdout, _ = run_cmd(
                        [str(exe), *divan_args, "known_files_"],
                        bench_cpus=bench_cpus,
                        timeout_s=120,
                        log_path=out_dir / f"divan-{bench_name}-known_files.log",
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    parsed = parse_divan_output(bench_name, hot_stdout) + parse_divan_output(
                        bench_name, scale_stdout
                    )
                else:
                    stdout, _ = run_cmd(
                        [str(exe), *divan_args],
                        bench_cpus=bench_cpus,
                        timeout_s=120,
                        log_path=log_path,
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    parsed = parse_divan_output(bench_name, stdout)
                if not parsed:
                    raise RuntimeError(f"failed to parse any divan results from {bench_name}")
                records.extend(parsed)

        if "workloads" in suites:
            try:
                wl_exe: Path | None = find_executable(target_dir, "tier_workload")
            except FileNotFoundError:
                if not args.allow_missing:
                    raise
                print("Skipping absent binary tier_workload (--allow-missing)", flush=True)
                skipped_targets.append("workloads/tier_workload")
                wl_exe = None
            if wl_exe is not None:
                if not args.keep_page_cache:
                    prepare_host_memory()
                wl_json, wl_csv = out_dir / "tier_workload.json", out_dir / "tier_workload.csv"
                wl_cpus = slice_cpu_list(args.bench_cpus, WORKLOAD_MAX_CPUS) if args.bench_cpus else None
                with phase_temp_dirs(nvme_dirs, "t4-bench-workload-") as wl_dirs:
                    cmd = [str(wl_exe), *[arg for d in wl_dirs for arg in ("--dir", str(d))]]
                    if args.smoke:
                        cmd.append("--smoke")
                    if args.keep_page_cache:
                        cmd.append("--keep-page-cache")
                    if keep_temp_dirs:
                        cmd.append("--keep-files")
                    cmd += ["--out-csv", str(wl_csv), "--out-json", str(wl_json)]
                    run_cmd(
                        cmd,
                        bench_cpus=wl_cpus,
                        timeout_s=180,
                        log_path=out_dir / "tier_workload.log",
                        extra_env={
                            **BENCH_EXTRA_ENV,
                            "TOKIO_WORKER_THREADS": str(workload_tokio_workers(wl_cpus)),
                        },
                    )
                    records.extend(parse_tier_workload_json(wl_json))

        if "nvme" in suites:
            if not args.keep_page_cache:
                prepare_host_memory()
            cold_exe = find_executable(target_dir, "cold_reads")
            cold_help = binary_help_text(cold_exe) if args.allow_missing else None
            nvme_cpus = slice_cpu_list(args.bench_cpus, NVME_SUITE_MAX_CPUS) if args.bench_cpus else None
            for case in build_cold_read_cases(smoke=bool(args.smoke), include_competitors=bool(args.include_competitors)):
                if cold_help is not None:
                    if case.striped and "repeatable" not in cold_help:
                        print(f"Skipping {case.label} on legacy cold_reads without repeatable --dir", flush=True)
                        skipped_flags[f"nvme/cold_reads/{case.label}"] = "repeatable --dir"
                        skipped_targets.append(f"nvme/cold_reads/{case.label}")
                        continue
                    if case.read_bytes is not None and "--read-bytes" not in cold_help:
                        print(f"Skipping {case.label} on legacy cold_reads without --read-bytes", flush=True)
                        skipped_flags[f"nvme/cold_reads/{case.label}"] = "--read-bytes"
                        skipped_targets.append(f"nvme/cold_reads/{case.label}")
                        continue
                cold_csv = out_dir / f"cold_reads-{case.label}.csv"
                parent_roots = nvme_dirs if case.striped else [nvme_dirs[0]]
                with phase_temp_dirs(parent_roots, f"t4-bench-cold-{case.label}-") as phase_dirs:
                    target_dirs = resolve_striped_dirs(phase_dirs) if case.striped else [phase_dirs[0]]
                    cmd = [
                        str(cold_exe),
                        "--cache",
                        case.cache_kind,
                        *[arg for d in target_dirs for arg in ("--dir", str(d))],
                        "--blocks",
                        str(case.blocks),
                        "--in-flight",
                        str(case.in_flight),
                        "--passes",
                        str(case.passes),
                        "--out",
                        str(cold_csv),
                        "--label",
                        case.label,
                    ]
                    if case.read_bytes is not None:
                        cmd += ["--read-bytes", str(case.read_bytes)]
                    if args.keep_page_cache:
                        cmd.append("--keep-page-cache")
                    run_cmd(
                        cmd,
                        bench_cpus=nvme_cpus,
                        timeout_s=300,
                        log_path=out_dir / f"cold_reads-{case.label}.log",
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    records.extend(parse_cold_reads_csv(cold_csv, case))

            restart_exe = find_executable(target_dir, "disk_restart")
            restart_help = binary_help_text(restart_exe) if args.allow_missing else None
            restart_cases = (
                [("smoke-4m", 8, 4, 2, 4, 4, False), ("smoke-churn", 8, 4, 2, 4, 4, True)]
                if args.smoke
                else [
                    ("64m-files", 65536, 64, 2, 64, 64, False),
                    ("1m-files", 16384, 1, 2, 64, 64, False),
                    ("64m-churn", 65536, 64, 2, 64, 64, True),
                ]
            )
            for case_name, blocks, file_blocks, restarts, in_flight, mem_mib, churn in restart_cases:
                if restart_help is not None and churn and "--churn" not in restart_help:
                    print(f"Skipping {case_name} on legacy disk_restart without --churn", flush=True)
                    skipped_flags[f"nvme/disk_restart/{case_name}"] = "--churn"
                    skipped_targets.append(f"nvme/disk_restart/{case_name}")
                    continue
                restart_csv = out_dir / f"disk_restart-{case_name}.csv"
                with phase_temp_dirs(nvme_dirs, f"t4-bench-restart-{case_name}-") as restart_dirs:
                    cmd = [
                        str(restart_exe),
                        *[arg for d in restart_dirs for arg in ("--dir", str(d))],
                        "--blocks",
                        str(blocks),
                        "--file-blocks",
                        str(file_blocks),
                        "--restarts",
                        str(restarts),
                        "--in-flight",
                        str(in_flight),
                        "--memory-mib",
                        str(mem_mib),
                        "--label",
                        case_name,
                        "--out",
                        str(restart_csv),
                    ]
                    if churn:
                        cmd.append("--churn")
                    if keep_temp_dirs and (restart_help is None or "--keep-files" in restart_help):
                        cmd.append("--keep-files")
                    run_cmd(
                        cmd,
                        bench_cpus=nvme_cpus,
                        timeout_s=180,
                        log_path=out_dir / f"disk_restart-{case_name}.log",
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    records.extend(parse_disk_restart_csv(
                        restart_csv, case_name, blocks=blocks, file_blocks=file_blocks, restarts=restarts
                    ))

        total_seconds = time.monotonic() - started_all
        detected_schema = (
            detect_target_schema_version(target_dir, records)
            if args.allow_missing
            else WORKLOAD_SCHEMA_VERSION
        )
        system.update(
            {
                "workload_schema_version": detected_schema,
                "suite": args.suite,
                "smoke": bool(args.smoke),
                "include_competitors": bool(args.include_competitors),
                "allow_missing": bool(args.allow_missing),
                "skipped_missing_targets": sorted(skipped_targets),
                "skipped_flags": skipped_flags,
                "temp_dirs_retained": keep_temp_dirs,
            }
        )
        validate_suite_completeness(system, records, label="run")
        (out_dir / "system.json").write_text(json.dumps(system, indent=2) + "\n", encoding="utf-8")
        payload = {"system": system, "total_seconds": round(total_seconds, 2), "results": records}
        (out_dir / "results.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        summary = render_summary_markdown(system, records, total_seconds)
        (out_dir / "summary.md").write_text(summary + "\n", encoding="utf-8")
        print(summary)
        if keep_temp_dirs:
            run_cleanup.pop_all()
        return 0


def resolve_comparable_values(base_rec: dict[str, Any], head_rec: dict[str, Any]) -> tuple[float, float]:
    """Return `(base_val, head_val)` measured on the same statistic."""
    rec_id = head_rec["id"]
    if base_rec.get("unit") != head_rec.get("unit") or bool(base_rec.get("higher_is_better")) != bool(
        head_rec.get("higher_is_better")
    ):
        raise ValueError(
            f"cannot compare incompatible units/directions for {rec_id}: "
            f"base=({base_rec.get('unit')}, {base_rec.get('higher_is_better')}), "
            f"head=({head_rec.get('unit')}, {head_rec.get('higher_is_better')})"
        )
    bm_raw, hm_raw = base_rec.get("metric"), head_rec.get("metric")
    base_metric = bm_raw if isinstance(bm_raw, str) and bm_raw else None
    head_metric = hm_raw if isinstance(hm_raw, str) and hm_raw else None
    base_val = _require_positive_float(base_rec.get("value"), f"base {rec_id}")
    head_val = _require_positive_float(head_rec.get("value"), f"head {rec_id}")
    if base_metric is None or head_metric is None or base_metric == head_metric:
        return base_val, head_val

    def detail_pos(rec: dict[str, Any], key: str) -> float | None:
        details = rec.get("details")
        val = details.get(key) if isinstance(details, dict) else None
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            return None
        val_f = float(val)
        return val_f if math.isfinite(val_f) and val_f > 0.0 else None

    if {base_metric, head_metric} == {"median_ns", "mean_ns"}:
        if (aligned_base := detail_pos(base_rec, head_metric)) is not None:
            return aligned_base, head_val
        if (aligned_head := detail_pos(head_rec, base_metric)) is not None:
            return base_val, aligned_head
    raise ValueError(f"cannot compare incompatible metrics for {rec_id}: base={base_metric}, head={head_metric}")


def incompatible_workload_geometry(
    rec_id: str, base_rec: dict[str, Any], head_rec: dict[str, Any]
) -> str | None:
    """Return a display note when raw-duration `disk_restart` records ran with different geometry."""
    if not rec_id.startswith("nvme/disk_restart/"):
        return None
    base_details, head_details = base_rec.get("details"), head_rec.get("details")
    if not isinstance(base_details, dict) or not isinstance(head_details, dict):
        return None

    def detail_int(details: dict[str, Any], key: str) -> int | None:
        val = details.get(key)
        return val if not isinstance(val, bool) and isinstance(val, int) else None

    diffs: list[str] = []
    for key in ("blocks", "file_blocks"):
        b_int, h_int = detail_int(base_details, key), detail_int(head_details, key)
        if b_int is not None and h_int is not None and b_int != h_int:
            diffs.append(f"{b_int}->{h_int} {key}")
    return f"rescaled ({', '.join(diffs)})" if diffs else None


def _validate_results_payload(payload: Any, label: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if not isinstance(payload, dict):
        raise ValueError(f"{label} payload must be a JSON object")
    system, results = payload.get("system"), payload.get("results")
    if not isinstance(system, dict):
        raise ValueError(f"{label} payload missing 'system' object")
    if not isinstance(results, list) or not results:
        raise ValueError(f"{label} payload missing or empty 'results' list")
    seen_ids: set[str] = set()
    for rec in results:
        if not isinstance(rec, dict):
            raise ValueError(f"{label} results entries must be JSON objects")
        rec_id, suite, name, unit, higher = (
            rec.get("id"),
            rec.get("suite"),
            rec.get("name"),
            rec.get("unit"),
            rec.get("higher_is_better"),
        )
        if not isinstance(rec_id, str) or not rec_id:
            raise ValueError(f"{label} result record missing non-empty 'id'")
        if not isinstance(suite, str) or suite not in VALID_SUITES:
            raise ValueError(f"{label} result record {rec_id!r} has invalid suite {suite!r}")
        if not isinstance(name, str) or not name or not isinstance(unit, str) or not unit:
            raise ValueError(f"{label} result record {rec_id!r} missing non-empty 'name' or 'unit'")
        if not isinstance(higher, bool):
            raise ValueError(f"{label} result record {rec_id!r} must have boolean 'higher_is_better', got {higher!r}")
        if rec_id in seen_ids:
            raise ValueError(f"{label} payload has duplicate record id {rec_id!r}")
        seen_ids.add(rec_id)
        _require_positive_float(rec.get("value"), f"{label} {rec_id}")
    p50_id, p99_id = "workloads/net_straggler_raced/p50_ns", "workloads/net_straggler_raced/p99_ns"
    if (p50_id in seen_ids) != (p99_id in seen_ids):
        missing = p99_id if p50_id in seen_ids else p50_id
        raise ValueError(f"{label} payload is missing required {missing!r}")
    return system, results


def compare_payloads(
    base_data: dict[str, Any],
    head_data: dict[str, Any],
    *,
    threshold: float | None = None,
    min_abs_delta_ns: float = DEFAULT_MIN_ABS_DELTA_NS,
    min_abs_delta_ms: float = DEFAULT_MIN_ABS_DELTA_MS,
    min_abs_delta_s_per_gb: float = DEFAULT_MIN_ABS_DELTA_S_PER_GB,
    base_sha: str | None = None,
    head_sha: str | None = None,
    run_url: str | None = None,
    expected_suite: str | None = None,
    paired_base_payload: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], str]:
    base_system, base_results = _validate_results_payload(base_data, "base")
    head_system, head_results = _validate_results_payload(head_data, "head")

    for key in ("suite", "smoke", "include_competitors"):
        b_val, h_val = base_system.get(key), head_system.get(key)
        if b_val is not None and h_val is not None and b_val != h_val:
            raise ValueError(f"cannot compare runs with mismatched {key} (base={b_val!r}, head={h_val!r})")

    validate_suite_completeness(head_system, head_results, label="head", suite_override=expected_suite, ignore_allow_missing=True)
    validate_suite_completeness(base_system, base_results, label="base", suite_override=expected_suite, ignore_allow_missing=False)

    base_nvme, head_nvme = base_system.get("nvme_backed"), head_system.get("nvme_backed")
    if not isinstance(base_nvme, bool) or not isinstance(head_nvme, bool) or base_nvme != head_nvme:
        raise ValueError(f"incompatible or non-boolean nvme_backed topology (base={base_nvme!r}, head={head_nvme!r})")

    base_ret, head_ret = base_system.get("temp_dirs_retained"), head_system.get("temp_dirs_retained")
    if base_ret is not None and head_ret is not None and bool(base_ret) != bool(head_ret):
        raise ValueError(f"cannot compare runs with unequal temp-dir retention (base={base_ret}, head={head_ret})")

    paired_base_system: dict[str, Any] | None = None
    paired_base_map: dict[str, dict[str, Any]] | None = None
    if paired_base_payload is not None:
        paired_base_system, paired_base_results = _validate_results_payload(paired_base_payload, "paired_base")
        for key in ("suite", "smoke", "include_competitors"):
            pb_val, h_val = paired_base_system.get(key), head_system.get(key)
            if pb_val is not None and h_val is not None and pb_val != h_val:
                raise ValueError(
                    f"cannot compare runs with mismatched {key} (paired_base={pb_val!r}, head={h_val!r})"
                )
        validate_suite_completeness(
            paired_base_system, paired_base_results, label="paired_base", suite_override=expected_suite, ignore_allow_missing=False
        )
        pb_nvme = paired_base_system.get("nvme_backed")
        if not isinstance(pb_nvme, bool) or pb_nvme != head_nvme:
            raise ValueError(
                f"incompatible or non-boolean nvme_backed topology (paired_base={pb_nvme!r}, head={head_nvme!r})"
            )
        pb_ret = paired_base_system.get("temp_dirs_retained")
        if pb_ret is not None and head_ret is not None and bool(pb_ret) != bool(head_ret):
            raise ValueError(
                f"cannot compare runs with unequal temp-dir retention (paired_base={pb_ret}, head={head_ret})"
            )
        paired_base_map = {rec["id"]: rec for rec in paired_base_results}

    for flag, val in (
        ("--regression-threshold", threshold if threshold is not None else 0.0),
        ("--min-abs-delta-ns", min_abs_delta_ns),
        ("--min-abs-delta-ms", min_abs_delta_ms),
        ("--min-abs-delta-s-per-gb", min_abs_delta_s_per_gb),
    ):
        if not math.isfinite(val) or val < 0.0:
            raise ValueError(f"{flag} must be finite and >= 0, got {val}")

    skipped_flags = base_system.get("skipped_flags", {})
    if not isinstance(skipped_flags, dict) or not all(
        isinstance(flag, str) and target in base_system.get("skipped_missing_targets", [])
        for target, flag in skipped_flags.items()
    ):
        raise ValueError("Baseline CLI flags must refer to skipped targets.")
    base_map = {rec["id"]: rec for rec in base_results}
    comparisons: list[dict[str, Any]] = []
    seen_head_ids: set[str] = set()
    regressions = improvements = new_benches = missing_benches = retired_benches = rescaled_benches = preexisting_drift = 0
    gated_compared = informational_compared = 0

    for head_rec in head_results:
        rec_id = head_rec["id"]
        informational = is_informational_record(head_rec)
        gate = regression_threshold_pct(rec_id, threshold)
        seen_head_ids.add(rec_id)
        base_rec = base_map.get(rec_id)
        if base_rec is None:
            head_val = _require_positive_float(head_rec.get("value"), f"head {rec_id}")
            skipped = rec_id.rsplit("/", 1)[0] in skipped_flags
            if skipped:
                informational = True
            else:
                new_benches += 1
            entry: dict[str, Any] = {
                "id": rec_id,
                "suite": head_rec["suite"],
                "name": head_rec["name"],
                "unit": head_rec["unit"],
                "higher_is_better": head_rec["higher_is_better"],
                "gated": not informational,
                "threshold_pct": None if informational else gate,
                "base": None,
                "head": head_val,
                "delta_pct": None,
                "status": "skipped" if skipped else "new",
            }
            if paired_base_map is not None:
                entry["paired_base"] = None
                entry["paired_delta_pct"] = None
            comparisons.append(entry)
            continue

        informational = informational or is_informational_record(base_rec)
        base_val, head_val = resolve_comparable_values(base_rec, head_rec)
        if (geometry_note := incompatible_workload_geometry(rec_id, base_rec, head_rec)) is not None:
            rescaled_benches += 1
            entry = {
                "id": rec_id,
                "suite": head_rec["suite"],
                "name": head_rec["name"],
                "unit": head_rec["unit"],
                "higher_is_better": bool(head_rec["higher_is_better"]),
                "gated": False,
                "threshold_pct": None,
                "base": base_val,
                "head": head_val,
                "delta_pct": None,
                "status": "rescaled",
                "geometry_note": geometry_note,
            }
            if paired_base_map is not None:
                entry["paired_base"] = None
                entry["paired_delta_pct"] = None
            comparisons.append(entry)
            continue
        # Compare the decimal values in the reports before any display rounding.
        base = Decimal(str(base_val))
        delta = Decimal(str(head_val)) - base
        delta_pct = delta * 100 / base
        if not math.isfinite(delta_pct):
            raise ValueError(f"non-finite delta_pct for {rec_id}: base={base_val}, head={head_val}")
        abs_delta = abs(delta)
        higher = bool(head_rec["higher_is_better"])

        paired_val: float | None = None
        paired_delta_dec: Decimal | None = None
        paired_delta_pct_rounded: float | None = None
        if paired_base_map is not None and (paired_rec := paired_base_map.get(rec_id)) is not None:
            paired_val, aligned_head_for_paired = resolve_comparable_values(paired_rec, head_rec)
            paired_dec = Decimal(str(paired_val))
            paired_delta_dec = Decimal(str(aligned_head_for_paired)) - paired_dec
            paired_pct = paired_delta_dec * 100 / paired_dec
            if not math.isfinite(paired_pct):
                raise ValueError(
                    f"non-finite paired_delta_pct for {rec_id}: paired_base={paired_val}, head={aligned_head_for_paired}"
                )
            paired_delta_pct_rounded = float(round(paired_pct, 2))

        if informational:
            informational_compared += 1
            status = "info"
        else:
            gated_compared += 1
            unit = head_rec["unit"]
            if unit == "ns":
                floor = max(min_abs_delta_ns, TOKIO_TIMER_MIN_ABS_DELTA_NS.get(rec_id, 0.0)) if min_abs_delta_ns > 0.0 else 0.0
            elif unit == "ms":
                floor = min_abs_delta_ms
            elif unit == "s/GB":
                floor = min_abs_delta_s_per_gb
            else:
                floor = 0.0

            floor_dec = Decimal(str(floor))
            gate_dec = Decimal(str(gate))
            if not delta or abs_delta < floor_dec or abs_delta * 100 < base * gate_dec:
                status = "neutral"
            elif (delta < 0) == higher:
                worsened_vs_paired_base = (
                    paired_delta_dec is None
                    or paired_val is None
                    or (
                        ((paired_delta_dec < 0) if higher else (paired_delta_dec > 0))
                        and abs(paired_delta_dec) >= floor_dec
                        and abs(paired_delta_dec) * 100 >= Decimal(str(paired_val)) * (gate_dec / 2)
                    )
                )
                if paired_base_map is not None and not worsened_vs_paired_base:
                    status = "preexisting_drift"
                    preexisting_drift += 1
                else:
                    status = "regression"
                    regressions += 1
            else:
                status = "improvement"
                improvements += 1

        entry = {
            "id": rec_id,
            "suite": head_rec["suite"],
            "name": head_rec["name"],
            "unit": head_rec["unit"],
            "higher_is_better": higher,
            "gated": not informational,
            "threshold_pct": None if informational else gate,
            "base": base_val,
            "head": head_val,
            "delta_pct": float(round(delta_pct, 2)),
            "status": status,
        }
        if paired_base_map is not None:
            entry["paired_base"] = paired_val
            entry["paired_delta_pct"] = paired_delta_pct_rounded
        comparisons.append(entry)

    for base_rec in base_results:
        rec_id = base_rec["id"]
        if rec_id in seen_head_ids:
            continue
        base_val = _require_positive_float(base_rec.get("value"), f"base {rec_id}")
        informational = is_informational_record(base_rec)
        if rec_id in RETIRED_BENCHMARK_IDS:
            retired_benches += 1
            status = "retired"
        else:
            missing_benches += 1
            status = "missing"
        entry = {
            "id": rec_id,
            "suite": base_rec["suite"],
            "name": base_rec["name"],
            "unit": base_rec["unit"],
            "higher_is_better": bool(base_rec["higher_is_better"]),
            "gated": not informational,
            "threshold_pct": None if informational else regression_threshold_pct(rec_id, threshold),
            "base": base_val,
            "head": None,
            "delta_pct": None,
            "status": status,
        }
        if paired_base_map is not None:
            entry["paired_base"] = None
            entry["paired_delta_pct"] = None
        comparisons.append(entry)

    resolved_base_sha = (base_sha or str(base_system.get("commit", "base")))[:10]
    resolved_head_sha = (head_sha or str(head_system.get("commit", "head")))[:10]
    resolved_paired_base_sha = (
        str(paired_base_system.get("commit", "paired-base"))[:10] if paired_base_system is not None else None
    )
    compared = gated_compared + informational_compared
    skipped_count = sum(c["status"] == "skipped" for c in comparisons)
    policy = "6% / 8% / 10% by metric" if threshold is None else f"{threshold:g}% uniform"
    if regressions > 0 and missing_benches > 0:
        status_badge = f"⚠️ {regressions} regression(s), {missing_benches} missing benchmark(s)"
    elif regressions > 0:
        status_badge = f"⚠️ {regressions} regression(s)"
    elif missing_benches > 0:
        status_badge = f"⚠️ {missing_benches} missing benchmark(s)"
    elif compared == 0:
        rescaled_cov = f", {rescaled_benches} rescaled" if rescaled_benches > 0 else ""
        status_badge = f"⚠️ Insufficient baseline coverage (0 comparable, {new_benches} new{rescaled_cov})"
    elif gated_compared == 0:
        status_badge = f"⚠️ No gated benchmarks compared (0 gated, {informational_compared} informational)"
    elif informational_compared > 0:
        status_badge = f"✅ No regressions ({gated_compared} gated, {informational_compared} informational)"
    else:
        status_badge = f"✅ No regressions ({compared} compared)"

    retired_note = f" · {retired_benches} retired" if retired_benches > 0 else ""
    rescaled_note = f" · {rescaled_benches} rescaled" if rescaled_benches > 0 else ""
    drift_note = f" · {preexisting_drift} pre-existing drift" if preexisting_drift > 0 else ""
    lines = [
        f"## t4 Benchmark Comparison: `{resolved_base_sha}` → `{resolved_head_sha}`",
        "",
        f"**{status_badge}** · {policy} · {improvements} improvement(s) · {new_benches} new · {missing_benches} missing{retired_note}{rescaled_note}{drift_note}",
        "",
        f"- **Host:** `{head_system.get('arch', 'unknown')}` · `{head_system.get('cpu_count', 'unknown')}` CPUs (`{head_system.get('cpu_model', 'unknown')}`) · `nvme_backed={head_system['nvme_backed']}`",
    ]
    if resolved_paired_base_sha is not None:
        lines.append(
            "- **Monotonic release-anchor gate:** An anchor regression blocks Merge Queue if the slowdown "
            f"versus paired base `{resolved_paired_base_sha}` reaches both the absolute floor and half the percentage gate. "
            "A missing paired metric also blocks the merge. Otherwise, the report marks the drift as ⚠️ `preexisting_drift`."
        )
    for target, flag in sorted(skipped_flags.items()):
        lines.append(f"- Skipped `{target}` because the baseline CLI lacks `{flag}`.")
    if run_url:
        lines.append(f"- **Workflow run:** {run_url}")
    if informational_compared > 0:
        lines.append(
            "- **Gating:** Most `p99`, `drop`, and `shutdown` metrics (`ℹ️`) are informational "
            "for regressions/improvements (`net_straggler_raced` `p99` is gated; missing metrics "
            "and 0 gated comparisons still fail CI)."
        )
    lines.append("")

    badges = {
        "regression": "🔴",
        "preexisting_drift": "⚠️",
        "improvement": "🟢",
        "neutral": "⚪",
        "info": "ℹ️",
    }
    for suite_key, title in SUITE_TITLES:
        group = [c for c in comparisons if c["suite"] == suite_key]
        if not group:
            continue
        lines += [f"### {title}", "", "| Benchmark | Base | Head | Delta | Gate | Status |", "| --- | ---: | ---: | ---: | ---: | --- |"]
        for c in group:
            gate_str = f"{c['threshold_pct']:g}%" if c["gated"] else "—"
            if c["head"] is None:
                base_str = format_value(c["base"], c["unit"])
                tag, icon = ("retired", "➖") if c["status"] == "retired" else ("missing", "❌")
                lines.append(f"| `{c['name']}` | {base_str} | **—** | {tag} | {gate_str} | {icon} |")
                continue
            head_str = format_value(c["head"], c["unit"])
            if c["status"] == "skipped":
                lines.append(f"| `{c['name']}` | — | **{head_str}** | skipped | — | — |")
            elif c["status"] == "rescaled":
                base_str = format_value(c["base"], c["unit"])
                lines.append(f"| `{c['name']}` | {base_str} | **{head_str}** | {c['geometry_note']} | — | ℹ️ |")
            elif c["base"] is None:
                lines.append(f"| `{c['name']}` | — | **{head_str}** | new | {gate_str} | 🆕 |")
            else:
                base_str = format_value(c["base"], c["unit"])
                sign = "+" if c["delta_pct"] >= 0 else ""
                status_cell = badges[c["status"]]
                if c["status"] == "preexisting_drift" and c.get("paired_base") is not None:
                    paired_str = format_value(c["paired_base"], c["unit"])
                    p_pct = c["paired_delta_pct"]
                    p_sign = "+" if p_pct >= 0 else ""
                    status_cell = f"⚠️ pre-existing (base {paired_str}, {p_sign}{p_pct:.1f}%)"
                lines.append(f"| `{c['name']}` | {base_str} | **{head_str}** | {sign}{c['delta_pct']:.1f}% | {gate_str} | {status_cell} |")
        lines.append("")

    summary_json: dict[str, Any] = {
        "base_sha": resolved_base_sha,
        "head_sha": resolved_head_sha,
        "workload_schema_version": WORKLOAD_SCHEMA_VERSION,
        "threshold_pct": threshold,
        "threshold_policy": policy,
        "min_abs_delta_ns": min_abs_delta_ns,
        "min_abs_delta_ms": min_abs_delta_ms,
        "min_abs_delta_s_per_gb": min_abs_delta_s_per_gb,
        "compared": compared,
        "gated_compared": gated_compared,
        "informational": informational_compared,
        "regressions": regressions,
        "improvements": improvements,
        "new": new_benches,
        "skipped": skipped_count,
        "skipped_flags": skipped_flags,
        "missing": missing_benches,
        "retired": retired_benches,
        "rescaled": rescaled_benches,
        "comparisons": comparisons,
    }
    if resolved_paired_base_sha is not None:
        summary_json["monotonic_base_sha"] = resolved_paired_base_sha
        summary_json["preexisting_drift"] = preexisting_drift
    return summary_json, "\n".join(lines) + "\n"


def cmd_compare(args: argparse.Namespace) -> int:
    base_data = json.loads(Path(args.base).read_text(encoding="utf-8"))
    head_data = json.loads(Path(args.head).read_text(encoding="utf-8"))
    monotonic_base_path = getattr(args, "monotonic_vs_base", None)
    paired_base_data = (
        json.loads(Path(monotonic_base_path).read_text(encoding="utf-8")) if monotonic_base_path else None
    )
    summary_json, markdown = compare_payloads(
        base_data,
        head_data,
        threshold=args.regression_threshold,
        min_abs_delta_ns=float(getattr(args, "min_abs_delta_ns", DEFAULT_MIN_ABS_DELTA_NS)),
        min_abs_delta_ms=float(getattr(args, "min_abs_delta_ms", DEFAULT_MIN_ABS_DELTA_MS)),
        min_abs_delta_s_per_gb=float(getattr(args, "min_abs_delta_s_per_gb", DEFAULT_MIN_ABS_DELTA_S_PER_GB)),
        base_sha=args.base_sha,
        head_sha=args.head_sha,
        run_url=args.run_url,
        expected_suite=getattr(args, "expected_suite", None),
        paired_base_payload=paired_base_data,
    )
    _atomic_write_text(Path(args.out_md), markdown)
    _atomic_write_text(Path(args.out_json), json.dumps(summary_json, indent=2) + "\n")
    print(markdown)
    if bool(getattr(args, "fail_on_regression", False)) and (
        summary_json["regressions"] > 0 or summary_json["missing"] > 0 or summary_json["gated_compared"] == 0
    ):
        return 1
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="t4 benchmark runner and comparator")
    sub = parser.add_subparsers(dest="command", required=True)

    build_p = sub.add_parser("build", help="build and stage release t4-bench executables")
    build_p.add_argument("--repo-root", default=".", help="repository root directory")
    build_p.add_argument("--out-dir", required=True, help="directory to stage built executables")
    build_p.add_argument("--include-competitors", action="store_true")
    build_p.set_defaults(func=cmd_build)

    run_p = sub.add_parser("run", help="run prebuilt t4-bench suites and emit results.json")
    run_p.add_argument("--target-dir", required=True)
    run_p.add_argument("--nvme-dirs", required=True)
    run_p.add_argument("--out-dir", required=True)
    run_p.add_argument("--suite", choices=["all", *VALID_SUITES], default="all")
    for flag in ("--include-competitors", "--smoke", "--keep-page-cache", "--keep-temp-dirs", "--nvme-backed", "--allow-missing"):
        run_p.add_argument(flag, action="store_true")
    run_p.add_argument("--bench-cpus", default=None)
    run_p.add_argument("--commit", default="unknown")
    run_p.set_defaults(func=cmd_run)

    pair_p = sub.add_parser("check-paired-retention")
    pair_p.add_argument("--nvme-dirs", required=True)
    pair_p.add_argument("--runs", type=int, default=2)
    pair_p.set_defaults(func=cmd_check_paired_retention)

    pre_p = sub.add_parser("precondition-nvme")
    pre_p.add_argument("--nvme-dirs", required=True)
    pre_p.add_argument("--total-mib", type=int, default=PRECONDITION_TOTAL_MIB)
    pre_p.add_argument("--min-free-after-gib", type=int, default=MIN_PAIRED_KEEP_TEMP_FREE_GIB)
    pre_p.add_argument("--require-preconditioned", action="store_true")
    pre_p.set_defaults(func=cmd_precondition_nvme)

    cmp_p = sub.add_parser("compare", help="compare base and head results.json files")
    cmp_p.add_argument("--base", required=True)
    cmp_p.add_argument("--head", required=True)
    cmp_p.add_argument("--out-md", required=True)
    cmp_p.add_argument("--out-json", required=True)
    cmp_p.add_argument("--regression-threshold", type=float, help="Override all percentage gates (default: 6%%, 8%% or 10%% by metric)")
    cmp_p.add_argument("--min-abs-delta-ns", type=float, default=DEFAULT_MIN_ABS_DELTA_NS)
    cmp_p.add_argument("--min-abs-delta-ms", type=float, default=DEFAULT_MIN_ABS_DELTA_MS)
    cmp_p.add_argument("--min-abs-delta-s-per-gb", type=float, default=DEFAULT_MIN_ABS_DELTA_S_PER_GB)
    cmp_p.add_argument("--fail-on-regression", action="store_true")
    cmp_p.add_argument("--base-sha", default=None)
    cmp_p.add_argument("--head-sha", default=None)
    cmp_p.add_argument("--run-url", default=None)
    cmp_p.add_argument("--expected-suite", choices=["all", *VALID_SUITES], default=None)
    cmp_p.add_argument(
        "--monotonic-vs-base",
        default=None,
        help="Use paired base results.json to excuse anchor drift below the absolute floor or half the percentage gate.",
    )
    cmp_p.set_defaults(func=cmd_compare)

    return parser


def main() -> int:
    args = build_parser().parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
