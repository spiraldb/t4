"""Benchmark metrics, schema versions and suite completeness rules."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any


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


SINGLE_BLOCK_WARM_RAM_6PCT_IDS = frozenset(
    {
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
    }
)
SINGLE_BLOCK_TRY_READ_8PCT_IDS = frozenset(
    {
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
    }
)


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
    # Tokio rounds the simulated 4 ms RTT plus transfer time to timer-wheel ticks.
    # Both gap sizes use eight 4 KiB GETs. The observed p50 spread for split pages was 0.45 ms.
    "workloads/net_get_ranges_split/p50_ns": 600_000.0,
    "workloads/net_get_ranges_bridge/p50_ns": 600_000.0,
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
    f"workloads/compaction_path_churn/{metric}" for metric in ("gb_per_s", "durable_gb_per_s", "p99_ns", "shutdown_ms")
)

RETIRED_BENCHMARK_IDS: frozenset[str] = SCHEMA_V1_RETIRED_IDS | SCHEMA_V2_RETIRED_IDS

WARM_DISK_IDS = frozenset(f"micro/shared_reads/client_reads_warm_disk/{size}" for size in (4096, 1048576))
# Schema v4 (#323) replaced one 24 MiB file with a pool of four files under the same IDs.
POOLED_WARM_DISK_SCHEMA = 4

SCHEMA_V2_ADDED_IDS: frozenset[str] = WARM_DISK_IDS | frozenset(
    {
        "micro/cache_paths/distinct_try_read_memory_hit/4096/t=1",
        "micro/cache_paths/distinct_try_read_memory_hit/4096/t=16",
        "micro/cache_paths/distinct_try_read_memory_hit/1048576/t=1",
        "micro/cache_paths/distinct_try_read_memory_hit/1048576/t=16",
        "micro/cache_paths/known_files_lookup_64k",
        "micro/cache_paths/object_store_get_ranges_warm",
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

SCHEMA_V5_CACHE_PATHS = frozenset(
    {
        "micro/cache_paths/known_files_open_64k",
        "micro/cache_paths/object_store_trait_get_range_warm/4096",
        "micro/cache_paths/object_store_trait_get_range_warm/1048576",
    }
)
SCHEMA_V5_SHARED_READS = frozenset(
    {
        "micro/shared_reads/client_reads_cold_staged",
        "micro/shared_reads/client_reads_hot/2097152",
        "micro/shared_reads/client_reads_hot_retained",
    }
)
SCHEMA_V5_WORKLOADS = frozenset({"workloads/clock_hot_scan/gb_per_s"})
SCHEMA_V5_ADDED_IDS = SCHEMA_V5_CACHE_PATHS | SCHEMA_V5_SHARED_READS | SCHEMA_V5_WORKLOADS

SCHEMA_V6_ADDED_IDS = frozenset(
    {
        "micro/cache_paths/clock_evict/sparse",
        "micro/cache_paths/clock_evict/dense",
        "micro/cache_paths/object_store_get_stream_warm_33m",
    }
)

SCHEMA_V7_CACHE_PATHS = frozenset(
    f"micro/cache_paths/object_store_get_ranges_sparse_{tier}/{gap}"
    for tier in ("warm", "cold")
    for gap in ("Bridge", "Split")
)
SCHEMA_V7_SHARED_READS = frozenset(f"micro/shared_reads/client_get_ranges_hot/{gap}" for gap in ("bridge", "split"))
SCHEMA_V7_WORKLOADS = frozenset(
    f"workloads/net_get_ranges_{gap}/{metric}" for gap in ("bridge", "split") for metric in ("p50_ns", "p99_ns")
)


def nvme_caches(include_competitors: bool) -> tuple[str, ...]:
    return ("t4", "t4-striped", "foyer-tuned", "kismet") if include_competitors else ("t4", "t4-striped")


def sparse_nvme_ids(caches: tuple[str, ...]) -> frozenset[str]:
    return frozenset(
        f"nvme/cold_reads/{cache}-ranges-{gap}/{metric}"
        for cache in caches
        for gap in ("bridge", "split")
        for metric in ("p50_ns", "p99_us", "cpu_s_per_gb")
    )


SCHEMA_V7_ADDED_IDS = (
    SCHEMA_V7_CACHE_PATHS | SCHEMA_V7_SHARED_READS | SCHEMA_V7_WORKLOADS | sparse_nvme_ids(nvme_caches(True))
)

SCHEMA_ADDED_BY_VERSION: dict[int, frozenset[str]] = {
    2: SCHEMA_V2_ADDED_IDS,
    3: SCHEMA_V3_ADDED_IDS,
    4: SCHEMA_V4_ADDED_IDS,
    5: SCHEMA_V5_ADDED_IDS,
    6: SCHEMA_V6_ADDED_IDS,
    7: SCHEMA_V7_ADDED_IDS,
}
WORKLOAD_SCHEMA_VERSION = max(SCHEMA_ADDED_BY_VERSION)

EXPECTED_MICRO_IDS_BY_BENCH: dict[str, frozenset[str]] = {
    "cache_paths": SCHEMA_V4_ADDED_IDS
    | SCHEMA_V5_CACHE_PATHS
    | SCHEMA_V6_ADDED_IDS
    | SCHEMA_V7_CACHE_PATHS
    | frozenset(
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
    "shared_reads": SCHEMA_V5_SHARED_READS
    | SCHEMA_V7_SHARED_READS
    | WARM_DISK_IDS
    | frozenset(
        f"micro/shared_reads/{name}/{size}"
        for name in (
            "client_reads_hot",
            "client_reads_hot_contended",
            "owner_reads_hot",
            "unshared_reads_hot",
        )
        for size in (4096, 1048576)
    ),
}

EXPECTED_WORKLOAD_IDS: frozenset[str] = (
    SCHEMA_V5_WORKLOADS
    | SCHEMA_V7_WORKLOADS
    | frozenset(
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
    caches = nvme_caches(include_competitors)
    ids = {f"nvme/cold_reads/{tag}/{m}" for tag in caches for m in ("throughput", "p99_us")}
    ids |= sparse_nvme_ids(caches)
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
    schema_raw = system.get("workload_schema_version")
    if schema_raw is not None and (isinstance(schema_raw, bool) or not isinstance(schema_raw, int)):
        raise ValueError(f"{label} payload system.workload_schema_version must be int, got {schema_raw!r}")
    suite = suite_override if suite_override is not None else system.get("suite")
    if suite is None:
        return
    if not isinstance(suite, str) or suite not in ("all", *VALID_SUITES):
        raise ValueError(f"{label} payload has invalid suite {suite!r}")

    for flag_name in ("smoke", "include_competitors", "allow_missing"):
        flag_val = system.get(flag_name)
        if flag_val is not None and not isinstance(flag_val, bool):
            raise ValueError(f"{label} payload system.{flag_name} must be boolean, got {flag_val!r}")

    smoke = bool(system.get("smoke", False))
    include_competitors = bool(system.get("include_competitors", False))
    allow_missing = not ignore_allow_missing and bool(system.get("allow_missing", False))
    schema_version = schema_raw if isinstance(schema_raw, int) else 1

    raw_skipped = system.get("skipped_missing_targets")
    if raw_skipped is not None and (
        not isinstance(raw_skipped, list) or not all(isinstance(s, str) for s in raw_skipped)
    ):
        raise ValueError(f"{label} payload system.skipped_missing_targets must be list[str], got {raw_skipped!r}")
    skipped_targets = set(raw_skipped or ()) if allow_missing else set()

    exempt_ids = {
        rec_id
        for ver, added in SCHEMA_ADDED_BY_VERSION.items()
        if not ignore_allow_missing and ver > schema_version
        for rec_id in added
    }

    expected_suites = set(VALID_SUITES) if suite == "all" else {suite}
    if "micro/cache_paths" in skipped_targets and "micro/shared_reads" in skipped_targets:
        expected_suites.discard("micro")
    if "workloads/tier_workload" in skipped_targets:
        expected_suites.discard("workloads")

    present_ids = {rec["id"] for rec in records}
    missing_suites = sorted(expected_suites - {rec["suite"] for rec in records})
    if missing_suites:
        raise ValueError(f"{label} payload for suite {suite!r} is missing required suite(s): {missing_suites}")

    missing_ids: set[str] = set()
    if "micro" in expected_suites:
        for bench_name, bench_ids in EXPECTED_MICRO_IDS_BY_BENCH.items():
            if f"micro/{bench_name}" in skipped_targets:
                continue
            prefix = f"micro/{bench_name}/"
            if smoke:
                if not any(rec_id.startswith(prefix) for rec_id in present_ids):
                    missing_ids.add(f"{prefix}*")
                # Legacy smoke binaries can lack both --list and the sparse cases.
                if not allow_missing:
                    missing_ids.update((bench_ids & SCHEMA_V7_ADDED_IDS) - exempt_ids - present_ids)
            else:
                missing_ids.update((bench_ids - exempt_ids) - present_ids)
    if "workloads" in expected_suites:
        missing_ids.update((EXPECTED_WORKLOAD_IDS - exempt_ids) - present_ids)
    if "nvme" in expected_suites:
        nvme_expected = set(expected_nvme_ids(smoke=smoke, include_competitors=include_competitors))
        for skipped in skipped_targets:
            if skipped.startswith("nvme/cold_reads/"):
                case_label = skipped.removeprefix("nvme/cold_reads/")
                nvme_expected = {rid for rid in nvme_expected if not rid.startswith(f"nvme/cold_reads/{case_label}/")}
            elif skipped.startswith("nvme/disk_restart/"):
                case_name = skipped.removeprefix("nvme/disk_restart/")
                nvme_expected = {rid for rid in nvme_expected if not rid.startswith(f"nvme/disk_restart/{case_name}/")}
        missing_ids.update((nvme_expected - exempt_ids) - present_ids)
    if missing_ids:
        raise ValueError(
            f"{label} payload for suite {suite!r} is missing expected benchmark record(s): {sorted(missing_ids)}"
        )


def is_informational_record(rec: dict[str, Any]) -> bool:
    rec_id = rec.get("id")
    if isinstance(rec_id, str) and rec_id in GATED_TAIL_IDS:
        return False
    metric = rec.get("metric")
    key = metric if isinstance(metric, str) and metric else str(rec_id or "").rsplit("/", 1)[-1]
    # At QD=1 a full sparse pass requests 8 MiB. CPU time per GB varies too much to gate.
    if key == "cpu_s_per_gb" and isinstance(rec_id, str) and rec_id.startswith("nvme/cold_reads/"):
        return rec_id.startswith("nvme/cold_reads/t4-qd1-") or "-ranges-" in rec_id
    return key in INFORMATIONAL_METRICS


def require_finite_float(val: object, label: str) -> float:
    if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)):
        raise ValueError(f"{label} must be a finite number, got {val!r}")
    return float(val)


def require_positive_float(val: object, label: str) -> float:
    val_f = require_finite_float(val, label)
    if val_f <= 0.0:
        raise ValueError(f"{label} must be > 0, got {val!r}")
    return val_f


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
    sparse_gap: str | None = None


def build_cold_read_cases(*, smoke: bool, include_competitors: bool) -> list[ColdReadCase]:
    tp_blocks, tp_in_flight, passes, qd1_blocks = (8, 4, 1, 8) if smoke else (16384, 128, 3, 512)
    cases = [ColdReadCase("t4", "t4", tp_blocks, tp_in_flight, passes)]
    if include_competitors:
        cases += [ColdReadCase(c, c, tp_blocks, tp_in_flight, passes) for c in ("foyer-tuned", "kismet")]
    cases += [
        ColdReadCase("t4", "t4-striped", tp_blocks, tp_in_flight, passes, striped=True),
        ColdReadCase("t4", "t4-qd1-4k", qd1_blocks, 1, passes, read_bytes=4096, latency_primary=True),
        ColdReadCase("t4", "t4-qd1-1m", qd1_blocks, 1, passes, read_bytes=1_048_576, latency_primary=True),
    ]
    # Each group visits eight distinct blocks once, even on a hybrid cache with a RAM tier.
    for cache in nvme_caches(include_competitors):
        for gap in ("bridge", "split"):
            cases.append(
                ColdReadCase(
                    "t4" if cache == "t4-striped" else cache,
                    f"{cache}-ranges-{gap}",
                    blocks=8 if smoke else 2048,
                    in_flight=1,
                    passes=passes,
                    striped=cache == "t4-striped",
                    read_bytes=4096,
                    latency_primary=True,
                    sparse_gap=gap,
                )
            )
    return cases
