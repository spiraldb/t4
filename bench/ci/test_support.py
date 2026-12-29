"""Shared benchmark fixtures and CLI loader."""

from __future__ import annotations

import importlib.util
import stat
import sys
from pathlib import Path
from typing import Any

import inventory


CI_DIR = Path(__file__).resolve().parent
RUN_SUITE_PATH = CI_DIR / "run-suite.py"


# Exact v1 (fe898a0) expected ID sets preserved independently from run-suite.py so accidental
# deletions or unreviewed retirements cannot slip past self-referential test fixtures.
FE898A0_CACHE_PATHS_IDS = frozenset(
    {
        "micro/cache_paths/cold_point_read_bypass/4096",
        "micro/cache_paths/cold_point_read_bypass/65536",
        "micro/cache_paths/cold_point_read_discard/4096",
        "micro/cache_paths/cold_point_read_discard/65536",
        "micro/cache_paths/contended_try_read_memory_hit/4096/t=1",
        "micro/cache_paths/contended_try_read_memory_hit/4096/t=16",
        "micro/cache_paths/contended_try_read_memory_hit/1048576/t=1",
        "micro/cache_paths/contended_try_read_memory_hit/1048576/t=16",
        "micro/cache_paths/contended_warm_ram_read/4096/t=1",
        "micro/cache_paths/contended_warm_ram_read/4096/t=16",
        "micro/cache_paths/contended_warm_ram_read/1048576/t=1",
        "micro/cache_paths/contended_warm_ram_read/1048576/t=16",
        "micro/cache_paths/object_store_get_range_warm/4096",
        "micro/cache_paths/object_store_get_range_warm/1048576",
        "micro/cache_paths/remote_admit_committed_try_read/4096",
        "micro/cache_paths/remote_admit_committed_try_read/1048576",
        "micro/cache_paths/remote_immutable_try_read_memory_hit/64",
        "micro/cache_paths/remote_immutable_try_read_memory_hit/4096",
        "micro/cache_paths/remote_immutable_try_read_memory_hit/1048576",
        "micro/cache_paths/remote_immutable_warm_ram_read/4096",
        "micro/cache_paths/remote_immutable_warm_ram_read/1048576",
        "micro/cache_paths/remote_try_read_memory_hit/64",
        "micro/cache_paths/remote_try_read_memory_hit/4096",
        "micro/cache_paths/remote_try_read_memory_hit/1048576",
        "micro/cache_paths/remote_warm_ram_read/4096",
        "micro/cache_paths/remote_warm_ram_read/1048576",
        "micro/cache_paths/t4_caching_write_through_put_read/4096",
        "micro/cache_paths/t4_caching_write_through_put_read/1048576",
        "micro/cache_paths/try_read_memory_miss",
        "micro/cache_paths/warm_ram_read_pins_exhausted/4096",
        "micro/cache_paths/warm_ram_read_pins_exhausted/1048576",
        "micro/cache_paths/try_read_memory_hit/64",
        "micro/cache_paths/try_read_memory_hit/4096",
        "micro/cache_paths/try_read_memory_hit/1048576",
        "micro/cache_paths/try_read_memory_hit/2097152",
        "micro/cache_paths/warm_ram_read/4096",
        "micro/cache_paths/warm_ram_read/65536",
        "micro/cache_paths/warm_ram_read/1048576",
        "micro/cache_paths/warm_ram_read/2097152",
    }
)

FE898A0_SHARED_READS_IDS = frozenset(
    {
        "micro/shared_reads/client_reads_hot/4096",
        "micro/shared_reads/client_reads_hot/1048576",
        "micro/shared_reads/client_reads_hot_contended/4096",
        "micro/shared_reads/client_reads_hot_contended/1048576",
        "micro/shared_reads/owner_reads_hot/4096",
        "micro/shared_reads/owner_reads_hot/1048576",
        "micro/shared_reads/unshared_reads_hot/4096",
        "micro/shared_reads/unshared_reads_hot/1048576",
    }
)

FE898A0_RETIRED_WORKLOAD_CASES = (
    "warm_try_read_memory_4k",
    "warm_try_read_memory_1m",
    "warm_file_read_4k",
    "warm_file_read_1m",
    "warm_try_read_memory_contended_4k",
    "warm_file_read_contended_1m",
)


def load_run_suite():
    spec = importlib.util.spec_from_file_location("run_suite", RUN_SUITE_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


run_suite = load_run_suite()


def rec(
    rec_id: str,
    value: float = 100.0,
    *,
    suite: str | None = None,
    name: str | None = None,
    metric: str | None = None,
    unit: str | None = None,
    higher_is_better: bool | None = None,
    details: dict[str, Any] | None = None,
    include_metric: bool = True,
) -> dict[str, Any]:
    resolved_suite = suite or rec_id.split("/", 1)[0]
    suffix = rec_id.rsplit("/", 1)[-1]
    if metric is None:
        if resolved_suite == "micro":
            resolved_metric = (
                "mean_ns"
                if suffix == "t=16" or "/client_reads_hot_contended/" in rec_id
                else "median_ns"
            )
        elif suffix == "throughput":
            resolved_metric = "gb_per_s"
        else:
            resolved_metric = suffix
    else:
        resolved_metric = metric

    spec = inventory.METRIC_SPECS.get(resolved_metric)
    resolved_unit = unit if unit is not None else (spec.unit if spec else "ns")
    resolved_higher = (
        higher_is_better
        if higher_is_better is not None
        else (spec.higher_is_better if spec else False)
    )
    entry: dict[str, Any] = {
        "id": rec_id,
        "suite": resolved_suite,
        "name": name or rec_id,
        "value": value,
        "unit": resolved_unit,
        "higher_is_better": resolved_higher,
    }
    if include_metric:
        entry["metric"] = resolved_metric
    if details is not None:
        entry["details"] = details
    return entry


def make_results_payload(
    commit: str,
    records: list[dict[str, Any]],
    **system_overrides: Any,
) -> dict[str, Any]:
    system: dict[str, Any] = {
        "timestamp_utc": "2026-01-01T00:00:00+00:00",
        "commit": commit,
        "rustc_version": "rustc 1.100.1",
        "workload_schema_version": inventory.WORKLOAD_SCHEMA_VERSION,
        "hostname": "test-host",
        "os": "Linux",
        "kernel": "6.8.0",
        "arch": "aarch64",
        "cpu_model": "Neoverse-V2",
        "cpu_count": 96,
        "mem_gib": 192.0,
        "bench_cpus": "0-47",
        "nvme_dirs": ["/mnt/t4/0", "/mnt/t4/1", "/mnt/t4/2"],
        "nvme_backed": True,
    }
    system.update(system_overrides)
    return {"system": system, "total_seconds": 12.34, "results": records}


def make_full_v2_records(
    *, suite: str = "all", smoke: bool = False, include_competitors: bool = False
) -> list[dict[str, Any]]:
    selected = set(inventory.VALID_SUITES) if suite == "all" else {suite}
    records: list[dict[str, Any]] = []
    if "micro" in selected:
        for bench_ids in inventory.EXPECTED_MICRO_IDS_BY_BENCH.values():
            for rec_id in sorted(bench_ids):
                records.append(rec(rec_id, 200.0, details={"median_ns": 190.0, "mean_ns": 200.0}))
    if "workloads" in selected:
        for rec_id in sorted(inventory.EXPECTED_WORKLOAD_IDS):
            val = 5.0 if rec_id.endswith("gb_per_s") else 3_200_000.0
            records.append(rec(rec_id, val))
        for wl_case in (
            "spillover_scan_pass1_cold",
            "spillover_scan_pass2_warm",
            "clock_hot_scan",
            "cold_point_4k_bypass",
            "cold_point_4k_widen",
            "cold_tail_default_4k",
            "net_coalesce_and_merge",
            "compaction_lazy_path_churn",
        ):
            records.append(rec(f"workloads/{wl_case}/p99_ns", 5_000_000.0))
        records.append(rec("workloads/compaction_lazy_path_churn/shutdown_ms", 0.05))
    if "nvme" in selected:
        restart_geometry = (
            {"smoke-4m": (8, 4), "smoke-churn": (8, 4)}
            if smoke
            else {"64m-files": (65536, 64), "1m-files": (16384, 1), "64m-churn": (65536, 64)}
        )
        for rec_id in sorted(
            inventory.expected_nvme_ids(smoke=smoke, include_competitors=include_competitors)
        ):
            val = 0.025 if rec_id.endswith("cpu_s_per_gb") else (65_000.0 if rec_id.endswith("p50_ns") else 10.0)
            details: dict[str, Any] | None = None
            if rec_id.startswith("nvme/disk_restart/"):
                case_name = rec_id.split("/")[2]
                blocks, file_blocks = restart_geometry[case_name]
                details = {"blocks": blocks, "file_blocks": file_blocks}
            records.append(rec(rec_id, val, details=details))
        for case_name, (blocks, file_blocks) in restart_geometry.items():
            records.append(
                rec(
                    f"nvme/disk_restart/{case_name}/drop_ms",
                    1.2,
                    details={"blocks": blocks, "file_blocks": file_blocks},
                )
            )
    return records


def write_executable(path: Path, script: str) -> Path:
    path.write_text(script, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path
