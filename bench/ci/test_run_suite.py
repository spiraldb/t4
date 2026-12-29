#!/usr/bin/env python3
"""Unit tests for bench/ci/run-suite.py and bench/ci/setup-metal.sh."""

from __future__ import annotations

import contextlib
import errno
import importlib.util
import io
import json
import os
import platform
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from typing import Any
from unittest import mock


CI_DIR = Path(__file__).resolve().parent
# Direct module selection from the repository root bypasses discovery's search path.
if str(CI_DIR) not in sys.path:
    sys.path.insert(0, str(CI_DIR))

import binaries
import compare
import host
import inventory
import nvme
import parsers
import runner
import workflow_policy

RUN_SUITE_PATH = CI_DIR / "run-suite.py"
SETUP_METAL_PATH = CI_DIR / "setup-metal.sh"
# A full checkout must fail if the baseline directory disappears.
requires_baselines = unittest.skipUnless(
    (CI_DIR.parent / "baselines").is_dir() or (CI_DIR.parent.parent / "Cargo.toml").is_file(),
    "requires benchmark baselines",
)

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


def wl_row(case: str, **overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "case": case,
        "ops": 128,
        "asked_bytes": 134_217_728,
        "fetched_bytes": 134_217_728,
        "source_gets": 128,
        "elapsed_ms": 80.0,
        "gb_per_s": 1.678,
        "ops_per_s": 1600.0,
        "p50_ns": 3_200_000,
        "p99_ns": 7_800_000,
        "max_ns": 12_000_000,
        "cpu_seconds": 0.42,
    }
    base.update(overrides)
    return base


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


def make_fe898a0_records(*, include_competitors: bool = False) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for rec_id in sorted(FE898A0_CACHE_PATHS_IDS | FE898A0_SHARED_READS_IDS):
        records.append(rec(rec_id, 200.0, details={"median_ns": 190.0, "mean_ns": 200.0}))
    surviving_wl = [
        ("workloads/spillover_scan_pass1_cold/gb_per_s", 5.0),
        ("workloads/spillover_scan_pass1_cold/p99_ns", 12_000_000.0),
        ("workloads/spillover_scan_pass2_warm/gb_per_s", 5.0),
        ("workloads/spillover_scan_pass2_warm/p99_ns", 1_700_000.0),
        ("workloads/cold_point_4k_bypass/p50_ns", 3_200_000.0),
        ("workloads/cold_point_4k_bypass/p99_ns", 5_000_000.0),
        ("workloads/cold_point_4k_widen/p50_ns", 3_200_000.0),
        ("workloads/cold_point_4k_widen/p99_ns", 8_000_000.0),
        ("workloads/cold_tail_default_4k/p50_ns", 3_200_000.0),
        ("workloads/cold_tail_default_4k/p99_ns", 8_000_000.0),
        ("workloads/net_coalesce_and_merge/gb_per_s", 5.0),
        ("workloads/net_coalesce_and_merge/p99_ns", 25_000_000.0),
        ("workloads/net_straggler_raced/p50_ns", 3_200_000.0),
        ("workloads/net_straggler_raced/p99_ns", 3_200_000.0),
        ("workloads/compaction_path_churn/gb_per_s", 5.0),
        ("workloads/compaction_path_churn/durable_gb_per_s", 5.0),
        ("workloads/compaction_path_churn/p99_ns", 1_600_000.0),
        ("workloads/compaction_path_churn/shutdown_ms", 0.05),
    ]
    for rec_id, val in surviving_wl:
        records.append(rec(rec_id, val))
    for retired_case in FE898A0_RETIRED_WORKLOAD_CASES:
        records.append(rec(f"workloads/{retired_case}/p50_ns", 200.0))
        records.append(rec(f"workloads/{retired_case}/p99_ns", 450.0))
    tags = ["t4", "t4-striped"] + (["foyer-tuned", "kismet"] if include_competitors else [])
    for tag in tags:
        records.append(rec(f"nvme/cold_reads/{tag}/throughput", 10.0))
        records.append(rec(f"nvme/cold_reads/{tag}/p99_us", 10.0))
    for case_name, blocks, file_blocks in (("64m-files", 8192, 64), ("1m-files", 2048, 1), ("64m-churn", 4096, 64)):
        geometry = {"blocks": blocks, "file_blocks": file_blocks}
        for metric, value in (("build_ms", 10.0), ("log_replay_ms", 10.0), ("drop_ms", 1.2)):
            records.append(rec(f"nvme/disk_restart/{case_name}/{metric}", value, details=geometry))
    return records


def write_executable(path: Path, script: str) -> Path:
    path.write_text(script, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def run_cli_compare(
    base_records: list[dict[str, Any]],
    head_records: list[dict[str, Any]],
    *,
    monotonic_base_records: list[dict[str, Any]] | None = None,
    fail_on_regression: bool = False,
    threshold: float | None = None,
    min_abs_delta_ns: float | None = None,
    min_abs_delta_ms: float | None = None,
    min_abs_delta_s_per_gb: float | None = None,
) -> tuple[int, dict[str, Any], str]:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        base_path, head_path = tmp_path / "base.json", tmp_path / "head.json"
        out_md, out_json = tmp_path / "comparison.md", tmp_path / "comparison.json"
        base_path.write_text(
            json.dumps(make_results_payload("1111111111", base_records)), encoding="utf-8"
        )
        head_path.write_text(
            json.dumps(make_results_payload("2222222222", head_records)), encoding="utf-8"
        )
        argv = [
            "compare",
            "--base",
            str(base_path),
            "--head",
            str(head_path),
            "--out-md",
            str(out_md),
            "--out-json",
            str(out_json),
        ]
        if monotonic_base_records is not None:
            monotonic_path = tmp_path / "paired_base.json"
            monotonic_path.write_text(
                json.dumps(make_results_payload("bbbbbbbbbb", monotonic_base_records)),
                encoding="utf-8",
            )
            argv += ["--monotonic-vs-base", str(monotonic_path)]
        if threshold is not None:
            argv += ["--regression-threshold", str(threshold)]
        if min_abs_delta_ns is not None:
            argv += ["--min-abs-delta-ns", str(min_abs_delta_ns)]
        if min_abs_delta_ms is not None:
            argv += ["--min-abs-delta-ms", str(min_abs_delta_ms)]
        if min_abs_delta_s_per_gb is not None:
            argv += ["--min-abs-delta-s-per-gb", str(min_abs_delta_s_per_gb)]
        if fail_on_regression:
            argv.append("--fail-on-regression")
        args = run_suite.build_parser().parse_args(argv)
        rc = compare.cmd_compare(args)
        return (
            rc,
            json.loads(out_json.read_text(encoding="utf-8")),
            out_md.read_text(encoding="utf-8"),
        )


class TestExpectedIdContracts(unittest.TestCase):
    def test_pre_full_pool_divan_listing_only_exempts_the_base(self) -> None:
        current = make_full_v2_records(suite="micro")
        previous = [r for r in current if "/full_pool_" not in r["id"]]
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp)
            write_executable(target / "bench-cache_paths", f"""#!{sys.executable}
print("cache_paths")
print("├─ distinct_try_read_memory_hit")
print("╰─ known_files_lookup_64k")
""")
            version = binaries.detect_target_schema_version(target, previous)
        self.assertEqual(version, 3)
        base = make_results_payload("old", previous, suite="micro", workload_schema_version=version)
        head = make_results_payload("new", current, suite="micro")
        summary, _ = compare.compare_payloads(base, head)
        self.assertEqual(summary["new"], 2)
        with self.assertRaisesRegex(ValueError, "full_pool_try_read_memory_hit"):
            compare.compare_payloads(head, base)

    def test_schema_four_baseline_and_current_gates(self) -> None:
        current = make_full_v2_records()
        added = inventory.SCHEMA_V5_ADDED_IDS
        previous = [r for r in current if r["id"] not in added | {"workloads/clock_hot_scan/p99_ns"}]
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp)
            write_executable(target / "bench-cache_paths", f"""#!{sys.executable}
print("├─ full_pool_try_read_memory_hit")
print("╰─ known_files_lookup_64k")
""")
            self.assertEqual(binaries.detect_target_schema_version(target, previous), 4)
        base = make_results_payload("old", previous, suite="all", workload_schema_version=4)
        head = make_results_payload("new", current, suite="all")
        summary, _ = compare.compare_payloads(base, head)
        self.assertEqual(summary["new"], 8)
        self.assertEqual(summary["missing"], 0)
        with self.assertRaisesRegex(ValueError, "clock_hot_scan"):
            compare.compare_payloads(head, base)
        slower = [
            dict(r, value=r["value"] * (0.5 if r["higher_is_better"] else 2))
            if r["id"] in added else r for r in current
        ]
        summary, _ = compare.compare_payloads(head, make_results_payload("slow", slower, suite="all"))
        self.assertEqual(summary["regressions"], 7)

    def test_schema_five_listing_exempts_only_new_microbenchmarks(self) -> None:
        current = make_full_v2_records(suite="micro")
        previous = [r for r in current if r["id"] not in inventory.SCHEMA_V6_ADDED_IDS]
        for marker in ("", "clock_evict", "object_store_get_stream_warm_33m"):
            with self.subTest(marker=marker), tempfile.TemporaryDirectory() as tmp:
                target = Path(tmp)
                write_executable(target / "bench-cache_paths", f"""#!{sys.executable}
print("├─ full_pool_try_read_memory_hit")
print("├─ known_files_lookup_64k")
print("├─ known_files_open_64k")
print("╰─ {marker}")
""")
                version = binaries.detect_target_schema_version(target, previous)
                self.assertEqual(version, 6 if marker else 5)
                base = make_results_payload(
                    "old", previous, suite="micro", workload_schema_version=version, allow_missing=True,
                )
                head = make_results_payload("new", current, suite="micro")
                if marker:
                    with self.assertRaisesRegex(ValueError, "clock_evict"):
                        compare.compare_payloads(base, head)
                else:
                    summary, _ = compare.compare_payloads(base, head)
                    self.assertEqual(summary["new"], 3)
                    with self.assertRaisesRegex(ValueError, "clock_evict"):
                        compare.compare_payloads(head, base)

    def test_clock_scan_rejects_source_fetches(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tier.json"
            row = wl_row("clock_hot_scan", source_gets=0, fetched_bytes=0)
            path.write_text(json.dumps([row]))
            records = parsers.parse_tier_workload_json(path)
            self.assertEqual(records[0]["id"], "workloads/clock_hot_scan/gb_per_s")
            for key in ("source_gets", "fetched_bytes"):
                path.write_text(json.dumps([{**row, key: 1}]))
                with self.assertRaisesRegex(ValueError, "zero source"):
                    parsers.parse_tier_workload_json(path)

            for key in ("ops", "asked_bytes"):
                for value in (0, -1, False, 0.5):
                    with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, key):
                        path.write_text(json.dumps([row | {key: value}]))
                        parsers.parse_tier_workload_json(path)

    def test_independent_expected_sets_match_current_schema(self) -> None:
        self.assertEqual(inventory.WORKLOAD_SCHEMA_VERSION, 6)
        self.assertEqual(
            inventory.EXPECTED_MICRO_IDS_BY_BENCH["cache_paths"],
            FE898A0_CACHE_PATHS_IDS
            | inventory.SCHEMA_V6_ADDED_IDS
            | {
                "micro/cache_paths/distinct_try_read_memory_hit/4096/t=1",
                "micro/cache_paths/distinct_try_read_memory_hit/4096/t=16",
                "micro/cache_paths/distinct_try_read_memory_hit/1048576/t=1",
                "micro/cache_paths/distinct_try_read_memory_hit/1048576/t=16",
                "micro/cache_paths/full_pool_try_read_memory_hit/4096/t=1",
                "micro/cache_paths/full_pool_try_read_memory_hit/4096/t=16",
                "micro/cache_paths/known_files_lookup_64k",
                "micro/cache_paths/known_files_open_64k",
                "micro/cache_paths/object_store_trait_get_range_warm/4096",
                "micro/cache_paths/object_store_trait_get_range_warm/1048576",
                "micro/cache_paths/object_store_get_ranges_warm",
            },
        )
        self.assertEqual(
            inventory.EXPECTED_MICRO_IDS_BY_BENCH["shared_reads"],
            FE898A0_SHARED_READS_IDS
            | {
                "micro/shared_reads/client_reads_warm_disk/4096",
                "micro/shared_reads/client_reads_warm_disk/1048576",
                "micro/shared_reads/client_reads_cold_staged",
                "micro/shared_reads/client_reads_hot/2097152",
                "micro/shared_reads/client_reads_hot_retained",
            },
        )
        expected_retired = {
            f"workloads/{case}/{m}"
            for case in FE898A0_RETIRED_WORKLOAD_CASES
            for m in ("p50_ns", "p99_ns")
        } | {
            f"workloads/compaction_path_churn/{m}"
            for m in ("gb_per_s", "durable_gb_per_s", "p99_ns", "shutdown_ms")
        }
        self.assertEqual(inventory.RETIRED_BENCHMARK_IDS, expected_retired)
        self.assertTrue(inventory.RETIRED_BENCHMARK_IDS.isdisjoint(inventory.EXPECTED_WORKLOAD_IDS))


class TestParseDivanOutput(unittest.TestCase):
    def test_parses_groups_units_and_contended_or_distinct_means(self) -> None:
        sample = """\
Timer precision: 41 ns
cache_paths                       fastest       │ slowest       │ median        │ mean          │ samples │ iters
├─ warm_ram_4k                    120.5 ns      │ 240 ns        │ 150.25 ns     │ 155.1 ns      │ 100     │ 12800
├─ cold_lookup                                  │               │               │               │         │
│  ├─ hit_us                      1.2 µs        │ 3.4 µs        │ 1.5 us        │ 1.6 µs        │ 50      │ 500
│  ╰─ miss_ms                     2 ms          │ 5 ms          │ 2.5 ms        │ 2.75 ms       │ 10      │ 20
├─ contended_try_read_memory_hit                │               │               │               │         │
│  ╰─ 4096                                      │               │               │               │         │
│     ├─ t=1                      200 ns        │ 250 ns        │ 205 ns        │ 210 ns        │ 32      │ 2048
│     ╰─ t=16                     332.7 ns      │ 3.457 µs      │ 833.2 ns      │ 1.413 µs      │ 16      │ 16384
╰─ distinct_try_read_memory_hit                 │               │               │               │         │
   ╰─ 4096                                      │               │               │               │         │
      ├─ t=1                      190 ns        │ 240 ns        │ 202 ns        │ 206 ns        │ 8       │ 8192
      ╰─ t=16                     400 ns        │ 2.5 µs        │ 900 ns        │ 1.25 µs       │ 128     │ 131072
"""
        by_id = {r["id"]: r for r in parsers.parse_divan_output("cache_paths", sample)}
        self.assertEqual(by_id["micro/cache_paths/warm_ram_4k"]["value"], 150.25)
        self.assertEqual(by_id["micro/cache_paths/cold_lookup/hit_us"]["value"], 1500.0)
        self.assertEqual(by_id["micro/cache_paths/cold_lookup/miss_ms"]["value"], 2_500_000.0)
        self.assertEqual(
            by_id["micro/cache_paths/contended_try_read_memory_hit/4096/t=1"]["metric"],
            "median_ns",
        )
        self.assertEqual(
            by_id["micro/cache_paths/contended_try_read_memory_hit/4096/t=16"]["metric"],
            "mean_ns",
        )
        self.assertEqual(
            by_id["micro/cache_paths/contended_try_read_memory_hit/4096/t=16"]["value"],
            1413.0,
        )
        self.assertEqual(
            by_id["micro/cache_paths/distinct_try_read_memory_hit/4096/t=16"]["metric"],
            "mean_ns",
        )
        self.assertEqual(
            by_id["micro/cache_paths/distinct_try_read_memory_hit/4096/t=16"]["value"],
            1250.0,
        )

    def test_full_pool_and_fixed_thread_client_metrics(self) -> None:
        full = parsers.parse_divan_output("cache_paths", """╰─ full_pool_try_read_memory_hit │ │ │ │ │
   ╰─ 4096 │ │ │ │ │
      ├─ t=1  10 ns │ 60 ns │ 20 ns │ 30 ns │ 2 │ 4
      ╰─ t=16  10 ns │ 60 ns │ 20 ns │ 30 ns │ 2 │ 4
""")
        shared = parsers.parse_divan_output("shared_reads", """├─ client_reads_hot_contended │ │ │ │ │
│  ╰─ 4096  10 ns │ 60 ns │ 20 ns │ 30 ns │ 2 │ 4
╰─ client_reads_hot │ │ │ │ │
   ╰─ 4096  10 ns │ 60 ns │ 20 ns │ 30 ns │ 2 │ 4
""")
        self.assertEqual(
            [(r["metric"], r["value"]) for r in full + shared],
            [("median_ns", 20), ("mean_ns", 30), ("mean_ns", 30), ("median_ns", 20)],
        )

    def test_malformed_or_zero_sample_divan_rows_fail_closed(self) -> None:
        header = "cache_paths   fastest │ slowest │ median │ mean │ samples │ iters\n"
        for bad_row in (
            "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns\n",
            "╰─ warm_ram_4k  │ 200 ns │ 150 ns │ 160 ns │ 10 │ 10\n",
            "╰─ warm_ram_4k  100 ns │ 200 ns │ nan ns │ 160 ns │ 10 │ 10\n",
            "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ps │ 160 ns │ 10 │ 10\n",
            "╰─ warm_ram_4k  0 ns   │ 0 ns   │ 0 ns   │ 0 ns   │ 10 │ 10\n",
            "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns │ 0 │ 10\n",
            "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns │ 10 │ 0\n",
            "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns │ abc │ 10\n",
            (
                "├─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns │ 10 │ 10\n"
                "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns │ 10 │ 10\n"
            ),
        ):
            with self.assertRaises(ValueError, msg=f"must reject: {bad_row!r}"):
                parsers.parse_divan_output("cache_paths", header + bad_row)


class TestCsvAndJsonParsers(unittest.TestCase):
    def test_disk_restart_csv_returns_identical_metrics_with_or_without_legacy_no_log(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "restart.csv"
            p.write_text(
                "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\n"
                "64m-files,first,8192,64,3,0,,1.200,0\n"
                "64m-files,1,8192,64,3,1048576,42.500,85.250,0\n"
                "64m-files,2,8192,64,3,262144,3.100,12.750,0\n",
                encoding="utf-8",
            )
            records = parsers.parse_disk_restart_csv(p, "64m-files", blocks=8192, file_blocks=64, restarts=2)
            by_id = {r["id"]: r for r in records}
            self.assertEqual(by_id["nvme/disk_restart/64m-files/build_ms"]["value"], 12.75)
            self.assertEqual(by_id["nvme/disk_restart/64m-files/log_replay_ms"]["value"], 85.25)
            self.assertEqual(by_id["nvme/disk_restart/64m-files/drop_ms"]["value"], 42.5)

            # The legacy cold pass fetched one block after the last numbered restart.
            with p.open("a", encoding="utf-8") as csv:
                csv.write("64m-files,no-log,8192,64,3,0,,99.000,1\n")
            legacy = parsers.parse_disk_restart_csv(p, "64m-files", blocks=8192, file_blocks=64, restarts=2)
            self.assertEqual(legacy, records)

    def test_disk_restart_csv_rejects_refetches_and_missing_restarts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "restart.csv"
            p.write_text(
                "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\n"
                "64m-files,1,8192,64,1,4096,1.0,2.0,1\n"
                "64m-files,2,8192,64,1,4096,1.0,2.0,0\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(RuntimeError, "unexpected refetches"):
                parsers.parse_disk_restart_csv(p, "64m-files", blocks=8192, file_blocks=64, restarts=2)
            p.write_text(p.read_text().splitlines()[0] + "\n64m-files,1,8192,64,1,4096,1.0,2.0,0\n")
            with self.assertRaisesRegex(RuntimeError, "expected 2 restarts"):
                parsers.parse_disk_restart_csv(p, "64m-files", blocks=8192, file_blocks=64, restarts=2)

    def test_cold_reads_checks_every_pass_against_the_request(self) -> None:
        case = inventory.ColdReadCase("t4", "t4-striped", 8, 4, 2)
        header = "cache,pass,blocks,in_flight,read_bytes,seconds,gb_per_s,source_gets,misses,wrong,p50_us,p99_us,max_us\n"
        first = "t4,0,8,4,1048576,1,3,0,0,0,1,2,3\n"
        last = "T4,1,8,4,1048576,1,4,0,0,0,1,2,3\n"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cold.csv"
            path.write_text(header + first + last)
            self.assertEqual(parsers.parse_cold_reads_csv(path, case)[0]["value"], 4)
            for rows, error in (
                (first, "passes"), (first + last + last, "passes"),
                (last + first, "pass="), (first + first, "pass="),
                (first.replace(",8,", ",9,") + last, "blocks"),
                (first.replace(",4,", ",5,") + last, "in_flight"),
                (first.replace("1048576", "4096") + last, "read_bytes"),
                (first.replace("t4", "Kismet") + last, "cache"),
                (first.replace(",3,0,", ",3,1,") + last, "unexpected T4"),
            ):
                with self.subTest(rows=rows), self.assertRaisesRegex(RuntimeError, error):
                    path.write_text(header + rows)
                    parsers.parse_cold_reads_csv(path, case)

    def test_disk_restart_checks_geometry_and_numbered_rows(self) -> None:
        header = "restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\n"
        first = "1,8,4,1,4096,1,2,0\n"
        last = "2,8,4,1,4096,1,2,0\n"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "restart.csv"
            for rows, error in (
                (first + last + last, "restarts"), (last + first, "restart="),
                (first + first, "restart="), (first.replace(",8,", ",9,") + last, "blocks"),
                (first + last.replace(",4,", ",5,"), "file_blocks"),
            ):
                with self.subTest(rows=rows), self.assertRaisesRegex(RuntimeError, error):
                    path.write_text(header + rows)
                    parsers.parse_disk_restart_csv(path, "case", blocks=8, file_blocks=4, restarts=2)

    def test_csv_headers_require_integrity_columns(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bad.csv"
            path.write_text("pass,blocks\n1,8\n")
            with self.assertRaisesRegex(RuntimeError, "source_gets"):
                parsers.parse_cold_reads_csv(path, inventory.ColdReadCase("t4", "t4", 8, 4, 1))
            with self.assertRaisesRegex(RuntimeError, "gets_after_build"):
                parsers.parse_disk_restart_csv(path, "64m-files", blocks=8192, file_blocks=64, restarts=2)

    def test_cold_reads_csv_parses_cpu_s_per_gb_legacy_proc_fallback_and_qd1_latency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            # 1. Modern CSV with explicit cpu_seconds + p50_ns + mean_ns.
            modern = tmp_path / "modern.csv"
            modern.write_text(
                "variant,cache,pass,blocks,in_flight,seconds,gb_per_s,source_gets,misses,wrong,"
                "p50_us,p99_us,max_us,read_bytes,p50_ns,mean_ns,cpu_seconds\n"
                "t4,T4,0,16384,128,1.0,17.18,0,0,0,8000.0,15000.0,22000.0,1048576,8000000,8200000,0.429497\n",
                encoding="utf-8",
            )
            case = inventory.ColdReadCase("t4", "t4", 16384, 128, 1)
            tp_by_id = {r["id"]: r for r in parsers.parse_cold_reads_csv(modern, case)}
            self.assertEqual(
                set(tp_by_id),
                {
                    "nvme/cold_reads/t4/throughput",
                    "nvme/cold_reads/t4/cpu_s_per_gb",
                    "nvme/cold_reads/t4/p99_us",
                },
            )
            # 16384 * 1048576 = 17.179869184 GB -> 0.429497 / 17.179869184 = 0.025 s/GB.
            self.assertAlmostEqual(
                tp_by_id["nvme/cold_reads/t4/cpu_s_per_gb"]["value"], 0.025, places=4
            )
            self.assertFalse(
                inventory.is_informational_record(tp_by_id["nvme/cold_reads/t4/cpu_s_per_gb"])
            )

            # 2. Legacy fe898a0/v0.3.2 CSV with user_cpu_ms + system_cpu_ms (no cpu_seconds column)
            # must NOT synthesize an incommensurable cpu_s_per_gb from 10 ms /proc/self/stat ticks.
            legacy = tmp_path / "legacy.csv"
            legacy.write_text(
                "variant,cache,pass,blocks,in_flight,seconds,gb_per_s,source_gets,misses,wrong,"
                "p50_us,p99_us,max_us,user_cpu_ms,system_cpu_ms\n"
                "t4-striped,T4,0,16384,128,0.358,47.96,0,0,0,2100.0,3787.0,5100.0,120,224\n",
                encoding="utf-8",
            )
            case = inventory.ColdReadCase("t4", "t4-striped", 16384, 128, 1)
            leg_by_id = {r["id"]: r for r in parsers.parse_cold_reads_csv(legacy, case)}
            self.assertNotIn("nvme/cold_reads/t4-striped/cpu_s_per_gb", leg_by_id)

            # 3. QD=1 warm-disk latency CSV (`t4-qd1-4k`).
            qd1 = tmp_path / "qd1.csv"
            qd1.write_text(
                "variant,cache,pass,blocks,in_flight,seconds,gb_per_s,source_gets,misses,wrong,"
                "p50_us,p99_us,max_us,read_bytes,p50_ns,mean_ns,cpu_seconds\n"
                "t4-qd1-4k,T4,0,512,1,0.033,0.063,0,0,0,62.4,115.0,210.0,4096,62400,64800,0.0041\n",
                encoding="utf-8",
            )
            case = inventory.ColdReadCase("t4", "t4-qd1-4k", 512, 1, 1, read_bytes=4096, latency_primary=True)
            qd1_by_id = {r["id"]: r for r in parsers.parse_cold_reads_csv(qd1, case)}
            self.assertEqual(
                set(qd1_by_id),
                {"nvme/cold_reads/t4-qd1-4k/p50_ns", "nvme/cold_reads/t4-qd1-4k/p99_us",
                 "nvme/cold_reads/t4-qd1-4k/cpu_s_per_gb"},
            )
            cpu = qd1_by_id["nvme/cold_reads/t4-qd1-4k/cpu_s_per_gb"]
            self.assertAlmostEqual(cpu["value"], 0.0041e9 / (512 * 4096), places=6)
            self.assertTrue(inventory.is_informational_record(cpu))
            self.assertEqual(qd1_by_id["nvme/cold_reads/t4-qd1-4k/p50_ns"]["value"], 62400.0)
            self.assertEqual(
                qd1_by_id["nvme/cold_reads/t4-qd1-4k/p50_ns"]["details"]["mean_ns"], 64800.0
            )
            self.assertFalse(
                inventory.is_informational_record(qd1_by_id["nvme/cold_reads/t4-qd1-4k/p50_ns"])
            )

            # 4. Integrity failures (`misses`, `wrong`, `source_gets` on T4) fail closed.
            for misses, wrong, gets in ((1, 0, 0), (0, 1, 0), (0, 0, 1)):
                bad = tmp_path / "bad.csv"
                bad.write_text(
                    "variant,cache,pass,blocks,in_flight,seconds,gb_per_s,source_gets,misses,wrong,p50_us,p99_us,max_us\n"
                    f"t4,T4,0,8,4,0.1,4.0,{gets},{misses},{wrong},50.0,90.0,120.0\n",
                    encoding="utf-8",
                )
                with self.assertRaises(RuntimeError):
                    parsers.parse_cold_reads_csv(bad, inventory.ColdReadCase("t4", "t4", 8, 4, 1))

    def test_compaction_requires_measured_disk_replay(self) -> None:
        row = wl_row("compaction_lazy_path_churn", durable_gb_per_s=1.5, shutdown_ms=1.0, resident_paths=32)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "wl.json"
            path.write_text(json.dumps([row]), encoding="utf-8")
            records = parsers.parse_tier_workload_json(path)
            self.assertEqual(inventory.SCHEMA_V3_ADDED_IDS, {
                r["id"] for r in records if not inventory.is_informational_record(r)
            })
            for invalid in (
                {"resident_paths": 0}, {"resident_paths": 129}, {"durable_gb_per_s": None},
                {"durable_gb_per_s": 1.8}, {"p99_ns": 0}, {"shutdown_ms": None},
                {"source_gets": 127}, {"fetched_bytes": 1}, {"asked_bytes": 0, "fetched_bytes": 0},
            ):
                with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                    path.write_text(json.dumps([row | invalid]), encoding="utf-8")
                    parsers.parse_tier_workload_json(path)

            for smoke, floor in ((True, 8), (False, 32)):
                path.write_text(json.dumps([row | {"resident_paths": floor}]))
                parsers.parse_tier_workload_json(path, smoke=smoke)
                path.write_text(json.dumps([row | {"resident_paths": floor - 1}]))
                with self.assertRaisesRegex(ValueError, "resident_paths"):
                    parsers.parse_tier_workload_json(path, smoke=smoke)

    def test_tier_workload_json_parses_durability_straggler_p99_and_validates_fields(self) -> None:
        payload = [
            wl_row(
                "compaction_path_churn",
                durable_gb_per_s=1.436,
                durable_cpu_seconds=0.45,
                shutdown_ms=3.456789,
                resident_paths=16,
            ),
            wl_row(
                "net_straggler_raced",
                fetched_bytes=142_606_336,
                source_gets=136,
                p50_ns=3_196_936,
                p99_ns=8_550_472,
            ),
            wl_row("cold_point_4k_bypass", p50_ns=13_150, p99_ns=32_294, source_gets=128),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            p = tmp_path / "wl.json"
            p.write_text(json.dumps(payload), encoding="utf-8")
            by_id = {r["id"]: r for r in parsers.parse_tier_workload_json(p)}
            self.assertEqual(by_id["workloads/compaction_path_churn/durable_gb_per_s"]["value"], 1.436)
            self.assertEqual(by_id["workloads/compaction_path_churn/shutdown_ms"]["value"], 3.456789)
            self.assertFalse(
                inventory.is_informational_record(by_id["workloads/net_straggler_raced/p99_ns"])
            )
            self.assertTrue(
                inventory.is_informational_record(by_id["workloads/compaction_path_churn/p99_ns"])
            )

            empty = tmp_path / "empty.json"
            empty.write_text("[]", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "produced no rows"):
                parsers.parse_tier_workload_json(empty)

            for bad_p99 in (None, 0, -5, float("nan"), float("inf")):
                p.write_text(json.dumps([dict(payload[1], p99_ns=bad_p99)]), encoding="utf-8")
                with self.assertRaises(ValueError):
                    parsers.parse_tier_workload_json(p)

            for field in ("p99_ns", "gb_per_s", "durable_gb_per_s", "cpu_seconds", "shutdown_ms"):
                p.write_text(json.dumps([dict(payload[0], **{field: float("nan")})]), encoding="utf-8")
                with self.assertRaises(ValueError):
                    parsers.parse_tier_workload_json(p)

            for counter_field in ("source_gets", "fetched_bytes", "asked_bytes", "ops", "resident_paths"):
                for bad_val in (-1, 1.5, True, "bad", float("inf")):
                    p.write_text(
                        json.dumps([dict(payload[0], **{counter_field: bad_val})]),
                        encoding="utf-8",
                    )
                    with self.assertRaises(ValueError):
                        parsers.parse_tier_workload_json(p)


class TestCmdCompareAndMergeQueueTransitions(unittest.TestCase):
    def test_read_gates_against_current_suite(self) -> None:
        warm = {f"micro/cache_paths/warm_ram_read/{size}" for size in (4096, 65536, 1048576)}
        hits = {"micro/cache_paths/full_pool_try_read_memory_hit/4096/t=1"}
        for size in (4096, 1048576):
            warm.update({
                f"micro/cache_paths/remote_warm_ram_read/{size}",
                f"micro/cache_paths/remote_immutable_warm_ram_read/{size}",
                f"micro/cache_paths/contended_warm_ram_read/{size}/t=1",
                f"micro/cache_paths/object_store_get_range_warm/{size}",
                f"micro/cache_paths/object_store_trait_get_range_warm/{size}",
                f"micro/shared_reads/owner_reads_hot/{size}",
                f"micro/shared_reads/unshared_reads_hot/{size}",
            })
            hits.add(f"micro/cache_paths/contended_try_read_memory_hit/{size}/t=1")
            hits.add(f"micro/cache_paths/distinct_try_read_memory_hit/{size}/t=1")
        for prefix in ("", "remote_", "remote_immutable_"):
            for size in (64, 4096, 1048576):
                hits.add(f"micro/cache_paths/{prefix}try_read_memory_hit/{size}")

        self.assertTrue(inventory.SINGLE_BLOCK_WARM_RAM_6PCT_IDS.isdisjoint(inventory.SINGLE_BLOCK_TRY_READ_8PCT_IDS))
        records = make_full_v2_records()
        _, summary, _ = run_cli_compare(records, records)
        self.assertEqual((summary["gated_compared"], summary["informational"]), (89, 16))
        gates = {row["id"]: row["threshold_pct"] for row in summary["comparisons"]}
        self.assertEqual(Counter(gates.values()), {6: 17, 8: 14, 10: 58, None: 16})
        self.assertEqual({key for key, gate in gates.items() if gate == 6}, warm)
        self.assertEqual({key for key, gate in gates.items() if gate == 8}, hits)

    def test_read_gates_and_uniform_cli_override(self) -> None:
        ids = [
            "micro/cache_paths/warm_ram_read/4096",
            "micro/cache_paths/try_read_memory_hit/4096",
            "micro/cache_paths/warm_ram_read/2097152",
        ]
        base = [rec(key, 100) for key in ids]
        head = [rec(key, 107) for key in ids]
        rc, summary, md = run_cli_compare(base, head, fail_on_regression=True)
        self.assertEqual(rc, 1)
        self.assertIsNone(summary["threshold_pct"])
        self.assertIn("6% / 8% / 10% by metric", md)
        self.assertEqual([row["status"] for row in summary["comparisons"]], ["regression", "neutral", "neutral"])

        rc, summary, md = run_cli_compare(base, head, threshold=10, fail_on_regression=True)
        self.assertEqual(rc, 0)
        self.assertIn("10% uniform", md)
        self.assertEqual([row["threshold_pct"] for row in summary["comparisons"]], [10, 10, 10])

    def test_inclusive_decimal_gates_and_near_misses(self) -> None:
        throughput = "nvme/cold_reads/t4/throughput"
        cpu = "nvme/cold_reads/t4/cpu_s_per_gb"
        for key, before, after, status in (
            (throughput, 1.000, 0.900, "regression"),
            (throughput, 1.000, 1.100, "improvement"),
            (throughput, 1.000, 0.901, "neutral"),
            (cpu, 0.025, 0.028, "regression"),
            (cpu, 0.028, 0.025, "improvement"),
            (cpu, 0.025, 0.027999, "neutral"),
            ("micro/cache_paths/full_pool_try_read_memory_hit/4096/t=1", 100, 108, "regression"),
            ("micro/cache_paths/full_pool_try_read_memory_hit/4096/t=16", 100, 110, "regression"),
        ):
            with self.subTest(key=key, before=before, after=after):
                rc, summary, _ = run_cli_compare([rec(key, before)], [rec(key, after)], fail_on_regression=True)
                self.assertEqual(rc, int(status == "regression"))
                self.assertEqual(summary["comparisons"][0]["status"], status)

    def test_thresholds_noise_floors_and_cpu_s_per_gb_gating(self) -> None:
        self.assertEqual(inventory.DEFAULT_MIN_ABS_DELTA_NS, 5.0)
        self.assertEqual(inventory.DEFAULT_MIN_ABS_DELTA_MS, 0.25)
        self.assertEqual(inventory.DEFAULT_MIN_ABS_DELTA_S_PER_GB, 0.003)

        base = [
            rec("micro/cache_paths/try_read_memory_miss", 28.32),
            rec("nvme/disk_restart/64m-churn/build_ms", 1.22, details={"blocks": 65536, "file_blocks": 64}),
            rec("nvme/cold_reads/t4/cpu_s_per_gb", 0.020),
            rec("nvme/cold_reads/t4/throughput", 10.0),
        ]
        # Sub-floor shifts (+3.68 ns < 5 ns, +0.20 ms < 0.25 ms, +0.0022 s/GB < 0.003 s/GB) stay neutral.
        head_sub = [
            rec("micro/cache_paths/try_read_memory_miss", 32.0),
            rec("nvme/disk_restart/64m-churn/build_ms", 1.42, details={"blocks": 65536, "file_blocks": 64}),
            rec("nvme/cold_reads/t4/cpu_s_per_gb", 0.0222),
            rec("nvme/cold_reads/t4/throughput", 10.0),
        ]
        rc, summary, _ = run_cli_compare(base, head_sub, fail_on_regression=True)
        self.assertEqual(rc, 0)
        self.assertEqual(summary["regressions"], 0)

        # A 2x CPU regression on disk hits (0.020 -> 0.040 s/GB, +0.020 >= 0.003, +100%) trips the gate!
        head_cpu_reg = [*head_sub[:2], rec("nvme/cold_reads/t4/cpu_s_per_gb", 0.040), head_sub[3]]
        rc_cpu, summary_cpu, md_cpu = run_cli_compare(base, head_cpu_reg, fail_on_regression=True)
        self.assertEqual(rc_cpu, 1)
        self.assertEqual(summary_cpu["regressions"], 1)
        self.assertIn("s/GB", md_cpu)
        self.assertIn("🔴", md_cpu)

    def test_tightened_straggler_floors_catch_p50_regression_while_ignoring_timer_tick(self) -> None:
        base = [
            rec("workloads/net_straggler_raced/p50_ns", 3_230_000.0),
            rec("workloads/net_straggler_raced/p99_ns", 7_460_000.0),
        ]
        # +1.12 ms single timer-wheel tick on p99 (7.46 -> 8.58 ms) + +0.3 ms on p50 stays neutral.
        tick_head = [
            rec("workloads/net_straggler_raced/p50_ns", 3_530_000.0),
            rec("workloads/net_straggler_raced/p99_ns", 8_580_000.0),
        ]
        rc_ok, summary_ok, _ = run_cli_compare(base, tick_head, fail_on_regression=True)
        self.assertEqual(rc_ok, 0)
        self.assertEqual(summary_ok["regressions"], 0)

        # A +25% (+0.81 ms >= 0.5 ms floor) p50 regression previously hidden by the 1.5 ms (+46.4%)
        # floor now fails the gate!
        p50_reg_head = [
            rec("workloads/net_straggler_raced/p50_ns", 4_040_000.0),
            rec("workloads/net_straggler_raced/p99_ns", 7_500_000.0),
        ]
        rc_p50, summary_p50, _ = run_cli_compare(base, p50_reg_head, fail_on_regression=True)
        self.assertEqual(rc_p50, 1)
        self.assertEqual(summary_p50["regressions"], 1)

        # Missing companion p99_ns or p50_ns fails closed.
        with self.assertRaisesRegex(ValueError, "missing required.*p99_ns"):
            run_cli_compare(base, [base[0]], fail_on_regression=True)

    def test_merge_queue_fe898a0_base_vs_v2_head_passes_cleanly_and_catches_real_omissions(
        self,
    ) -> None:
        fe898a0_base = make_results_payload(
            "fe898a0e92",
            make_fe898a0_records(),
            suite="all",
            smoke=False,
            include_competitors=False,
            allow_missing=True,
            temp_dirs_retained=True,
        )
        del fe898a0_base["system"]["workload_schema_version"]

        v2_head = make_results_payload(
            "0400000000",
            make_full_v2_records(suite="all"),
            suite="all",
            smoke=False,
            include_competitors=False,
            allow_missing=False,
            temp_dirs_retained=True,
        )

        summary, md = compare.compare_payloads(fe898a0_base, v2_head)
        self.assertEqual(summary["regressions"], 0)
        self.assertEqual(summary["missing"], 0)
        self.assertEqual(summary["retired"], 16)
        # 14 cache paths, 5 shared reads, 6 NVMe metrics, 4 lazy churn metrics and 2 CLOCK metrics.
        self.assertEqual(summary["new"], 31)
        self.assertGreater(summary["gated_compared"], 50)
        self.assertIn("16 retired", md)
        self.assertIn("➖", md)

        # v0.4.0 (schema v2) release-anchor payload with pre-#276 `compaction_path_churn` compares
        # cleanly against the current head without comparing 67%-written against 83%-written runs, while
        # still failing closed if any schema-v2 benchmark is missing from the v0.4.0 anchor.
        v040_records = [
            r
            for r in v2_head["results"]
            if r["id"] not in inventory.SCHEMA_V6_ADDED_IDS
            and not r["id"].startswith(("workloads/compaction_lazy_path_churn/", "micro/cache_paths/full_pool_"))
        ] + [
            rec("workloads/compaction_path_churn/gb_per_s", 13.84),
            rec("workloads/compaction_path_churn/durable_gb_per_s", 13.72),
            rec("workloads/compaction_path_churn/p99_ns", 8_440_000.0),
            rec("workloads/compaction_path_churn/shutdown_ms", 1.06),
        ]
        v040_anchor = make_results_payload(
            "74187614bf",
            v040_records,
            workload_schema_version=2,
            suite="all",
            smoke=False,
            include_competitors=False,
            allow_missing=True,
            temp_dirs_retained=True,
        )
        self.assertEqual(binaries.detect_target_schema_version(Path("/nonexistent"), v040_records), 2)
        v040_summary, _ = compare.compare_payloads(v040_anchor, v2_head)
        self.assertEqual(v040_summary["regressions"], 0)
        self.assertEqual(v040_summary["missing"], 0)
        self.assertEqual(v040_summary["retired"], 4)
        self.assertEqual(v040_summary["new"], 9)

        broken_v040_anchor = make_results_payload(
            "74187614bf",
            [r for r in v040_records if r["id"] != "micro/cache_paths/known_files_lookup_64k"],
            workload_schema_version=2,
            suite="all",
            smoke=False,
            include_competitors=False,
            allow_missing=True,
            temp_dirs_retained=True,
        )
        with self.assertRaisesRegex(ValueError, "missing expected benchmark record"):
            compare.compare_payloads(broken_v040_anchor, v2_head)

        # CLI compare with --fail-on-regression returns 0 on Merge Queue transition!
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            b_path, h_path = tmp_path / "base.json", tmp_path / "head.json"
            b_path.write_text(json.dumps(fe898a0_base), encoding="utf-8")
            h_path.write_text(json.dumps(v2_head), encoding="utf-8")
            args = run_suite.build_parser().parse_args(
                [
                    "compare",
                    "--base",
                    str(b_path),
                    "--head",
                    str(h_path),
                    "--out-md",
                    str(tmp_path / "cmp.md"),
                    "--out-json",
                    str(tmp_path / "cmp.json"),
                    "--fail-on-regression",
                ]
            )
            self.assertEqual(compare.cmd_compare(args), 0)

        # Dropping ANY non-retired benchmark from head (either old or newly added v2) MUST fail!
        for must_have_id in (
            "micro/cache_paths/try_read_memory_miss",
            "micro/cache_paths/full_pool_try_read_memory_hit/4096/t=1",
            "micro/cache_paths/full_pool_try_read_memory_hit/4096/t=16",
            "micro/cache_paths/distinct_try_read_memory_hit/4096/t=16",
            "micro/shared_reads/client_reads_warm_disk/4096",
            "nvme/cold_reads/t4/cpu_s_per_gb",
            "nvme/cold_reads/t4-qd1-4k/p50_ns",
            "workloads/compaction_lazy_path_churn/durable_gb_per_s",
        ):
            broken_head = make_results_payload(
                "0400000000",
                [r for r in v2_head["results"] if r["id"] != must_have_id],
                suite="all",
                smoke=False,
                include_competitors=False,
                allow_missing=False,
                temp_dirs_retained=True,
            )
            with self.assertRaisesRegex(ValueError, "missing expected benchmark record"):
                compare.compare_payloads(fe898a0_base, broken_head)

        # Even with `allow_missing=True` on base, omitting a non-exempt record from a v1 base OR
        # omitting any record from a v2 base (without `skipped_missing_targets`) MUST fail closed!
        broken_fe898a0_base = make_results_payload(
            "fe898a0e92",
            [r for r in fe898a0_base["results"] if r["id"] != "nvme/cold_reads/t4/throughput"],
            suite="all",
            smoke=False,
            include_competitors=False,
            allow_missing=True,
            temp_dirs_retained=True,
        )
        del broken_fe898a0_base["system"]["workload_schema_version"]
        with self.assertRaisesRegex(ValueError, "missing expected benchmark record"):
            compare.compare_payloads(broken_fe898a0_base, v2_head)

        broken_v2_base = make_results_payload(
            "0400000001",
            [r for r in v2_head["results"] if r["id"] != "workloads/compaction_lazy_path_churn/durable_gb_per_s"],
            suite="all",
            smoke=False,
            include_competitors=False,
            allow_missing=True,
            temp_dirs_retained=True,
        )
        with self.assertRaisesRegex(ValueError, "missing expected benchmark record"):
            compare.compare_payloads(broken_v2_base, v2_head)

        # Unapproved deletion on an un-suited payload still increments `missing` and fails `--fail-on-regression`.
        rc_unapproved, summary_unapproved, _ = run_cli_compare(
            [rec("nvme/cold_reads/t4/throughput", 10.0), rec("micro/cache_paths/warm_ram_read/4096", 200.0)],
            [rec("nvme/cold_reads/t4/throughput", 10.0)],
            fail_on_regression=True,
        )
        self.assertEqual(rc_unapproved, 1)
        self.assertEqual(summary_unapproved["missing"], 1)

    @requires_baselines
    def test_checked_in_v0_3_2_and_ababf10_baselines_compare_cleanly_against_v2_head(self) -> None:
        v2_comp_head = make_results_payload(
            "0400000000",
            make_full_v2_records(suite="all", include_competitors=True),
            suite="all",
            smoke=False,
            include_competitors=True,
            allow_missing=False,
            temp_dirs_retained=True,
        )
        for name, expected_retired, expected_rescaled in (
            ("c781563-v0.3.2.json", 0, 2),
            ("ababf10-v0.4.0-rc-i7i.json", 16, 9),
        ):
            baseline_path = CI_DIR.parent / "baselines" / name
            self.assertTrue(baseline_path.is_file(), f"missing baseline {baseline_path}")
            base_payload = json.loads(baseline_path.read_text(encoding="utf-8"))
            summary, _ = compare.compare_payloads(base_payload, v2_comp_head)
            self.assertEqual(summary["missing"], 0, msg=name)
            self.assertEqual(summary["retired"], expected_retired, msg=name)
            self.assertEqual(summary["rescaled"], expected_rescaled, msg=name)
            self.assertGreater(summary["gated_compared"], 0, msg=name)

    @requires_baselines
    def test_rescaled_disk_restart_geometry_against_saved_baselines(self) -> None:
        template_records = make_full_v2_records(suite="all", include_competitors=True)
        for name, expected_rescaled in (
            ("c781563-v0.3.2.json", 2),
            ("ababf10-v0.4.0-rc-i7i.json", 9),
        ):
            base_payload = json.loads((CI_DIR.parent / "baselines" / name).read_text(encoding="utf-8"))
            base_by_id = {r["id"]: r for r in base_payload["results"]}
            head_records: list[dict[str, Any]] = []
            for tmpl in template_records:
                rid = tmpl["id"]
                if rid.startswith("nvme/disk_restart/"):
                    # 4x-8x larger duration reflecting 32768 / 16384 blocks vs 8192 / 2048 / 4096.
                    name_val = base_by_id[rid]["name"] if rid in base_by_id else tmpl["name"]
                    head_records.append(dict(tmpl, name=name_val, value=24.5))
                elif rid in base_by_id:
                    b_rec = base_by_id[rid]
                    head_records.append(dict(b_rec))
                else:
                    head_records.append(dict(tmpl))
            head_payload = make_results_payload(
                "newhead000",
                head_records,
                suite="all",
                smoke=False,
                include_competitors=True,
                allow_missing=False,
            )
            summary, md = compare.compare_payloads(base_payload, head_payload)
            self.assertEqual(summary["regressions"], 0, msg=name)
            self.assertEqual(summary["missing"], 0, msg=name)
            self.assertEqual(summary["rescaled"], expected_rescaled, msg=name)
            self.assertGreater(summary["gated_compared"], 0, msg=name)
            self.assertIn(f"{expected_rescaled} rescaled", md)
            rescaled_rows = [c for c in summary["comparisons"] if c["status"] == "rescaled"]
            self.assertEqual(len(rescaled_rows), expected_rescaled, msg=name)
            for row in rescaled_rows:
                self.assertFalse(row["gated"])
                self.assertIsNone(row["threshold_pct"])
                self.assertIsNone(row["delta_pct"])
                self.assertIn("rescaled (", row["geometry_note"])
            self.assertIn("| `disk_restart::64m-files (rebuild)` |", md)
            self.assertIn("| rescaled (8192->65536 blocks) | — | ℹ️ |", md)

            # Introducing a regression on a compatible gated metric (`cold_reads` throughput) against
            # the saved baseline still trips the gate!
            regressed_records = [
                dict(r, value=round(r["value"] * 0.75, 3))
                if r["id"] == "nvme/cold_reads/t4/throughput"
                else r
                for r in head_records
            ]
            reg_head = make_results_payload(
                "reghead000",
                regressed_records,
                suite="all",
                smoke=False,
                include_competitors=True,
                allow_missing=False,
            )
            reg_summary, _ = compare.compare_payloads(base_payload, reg_head)
            self.assertEqual(reg_summary["regressions"], 1, msg=name)

    def test_disk_restart_gates_for_equal_and_rescaled_geometry(self) -> None:
        same_geom = {"blocks": 32768, "file_blocks": 64}
        rc_same, sum_same, _ = run_cli_compare(
            [rec("nvme/disk_restart/64m-files/build_ms", 12.0, details=same_geom)],
            [rec("nvme/disk_restart/64m-files/build_ms", 14.0, details=same_geom)],
            fail_on_regression=True,
        )
        self.assertEqual(rc_same, 1)
        self.assertEqual(sum_same["regressions"], 1)
        self.assertEqual(sum_same["rescaled"], 0)
        self.assertEqual(sum_same["comparisons"][0]["status"], "regression")

        # A run with only rescaled rows lacks a gated comparison.
        rc_only_rescaled, sum_only_rescaled, md_only_rescaled = run_cli_compare(
            [rec("nvme/disk_restart/64m-files/build_ms", 4.47, details={"blocks": 8192, "file_blocks": 64})],
            [rec("nvme/disk_restart/64m-files/build_ms", 16.2, details={"blocks": 32768, "file_blocks": 64})],
            fail_on_regression=True,
        )
        self.assertEqual(rc_only_rescaled, 1)
        self.assertEqual(sum_only_rescaled["regressions"], 0)
        self.assertEqual(sum_only_rescaled["gated_compared"], 0)
        self.assertEqual(sum_only_rescaled["rescaled"], 1)
        self.assertEqual(sum_only_rescaled["comparisons"][0]["status"], "rescaled")
        self.assertIn("1 rescaled", md_only_rescaled)

        rc_fb_rescaled, sum_fb_rescaled, _ = run_cli_compare(
            [
                rec("nvme/disk_restart/64m-files/build_ms", 12.0, details={"blocks": 32768, "file_blocks": 64}),
                rec("nvme/cold_reads/t4/throughput", 10.0),
            ],
            [
                rec("nvme/disk_restart/64m-files/build_ms", 18.0, details={"blocks": 32768, "file_blocks": 32}),
                rec("nvme/cold_reads/t4/throughput", 10.0),
            ],
            fail_on_regression=True,
        )
        self.assertEqual(rc_fb_rescaled, 0)
        self.assertEqual(sum_fb_rescaled["rescaled"], 1)
        self.assertEqual(
            sum_fb_rescaled["comparisons"][0]["geometry_note"], "rescaled (64->32 file_blocks)"
        )

    def test_median_mean_alignment_informational_metrics_and_payload_validation(self) -> None:
        legacy_median = [
            rec(
                "micro/cache_paths/contended_try_read_memory_hit/4096/t=16",
                2902.0,
                metric="median_ns",
                details={"mean_ns": 2875.0},
            )
        ]
        head_mean = [
            rec(
                "micro/cache_paths/contended_try_read_memory_hit/4096/t=16",
                3170.0,
                metric="mean_ns",
                details={"median_ns": 3100.0, "mean_ns": 3170.0},
            )
        ]
        rc, summary, _ = run_cli_compare(legacy_median, head_mean, fail_on_regression=True)
        self.assertEqual(rc, 1)
        self.assertEqual(summary["comparisons"][0]["base"], 2875.0)

        with self.assertRaisesRegex(ValueError, "incompatible metrics"):
            run_cli_compare(
                [rec("workloads/case/m", 1000.0, metric="p50_ns", details={"mean_ns": 1000.0})],
                [rec("workloads/case/m", 1100.0, metric="mean_ns")],
            )

        # Informational metrics never trip regression gate, but informational-only fails gated_compared == 0.
        info_only = [rec("nvme/cold_reads/t4/p99_us", 9000.0)]
        rc_info, sum_info, _ = run_cli_compare(info_only, info_only, fail_on_regression=True)
        self.assertEqual(rc_info, 1)
        self.assertEqual(sum_info["gated_compared"], 0)

        valid = rec("micro/cache_paths/warm_ram_read/4096", 200.0)
        with self.assertRaisesRegex(ValueError, "duplicate record id"):
            run_cli_compare([valid, valid], [valid])
        for bad_val in (0.0, -1.0, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                run_cli_compare([dict(valid, value=bad_val)], [valid])
        for bad_thresh in (-1.0, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                run_cli_compare([valid], [valid], threshold=bad_thresh)
            with self.assertRaises(ValueError):
                run_cli_compare([valid], [valid], min_abs_delta_s_per_gb=bad_thresh)

    def test_monotonic_anchor_requires_absolute_floor_and_half_the_paired_gate(self) -> None:
        warm = "micro/cache_paths/warm_ram_read/4096"
        hit = "micro/cache_paths/try_read_memory_hit/4096"
        lookup = "micro/cache_paths/known_files_lookup_64k"
        remote = "micro/cache_paths/remote_admit_committed_try_read/4096"
        throughput = "nvme/cold_reads/t4/throughput"

        for metric, anchor, paired, head, expected in (
            (warm, 100, 112, 112.1, "preexisting_drift"),
            (lookup, 350, 391.1, 401.5, "preexisting_drift"),
            (remote, 1450, 1658, 1660, "preexisting_drift"),
            # Both changes exceed 3%. Only the second reaches the 5 ns floor.
            (warm, 100, 104, 107.5, "preexisting_drift"),
            (warm, 200, 208, 215, "regression"),
            (warm, 100, 112, 117, "regression"),
            # Compare unrounded percentages at the 3%, 4%, and 5% boundaries.
            (warm, 180, 200, 205.999, "preexisting_drift"),
            (warm, 180, 200, 206, "regression"),
            (hit, 180, 200, 207.999, "preexisting_drift"),
            (hit, 180, 200, 208, "regression"),
            (lookup, 100, 112, 117.599, "preexisting_drift"),
            (lookup, 100, 112, 117.6, "regression"),
            (throughput, 10, 9.5, 8.9, "regression"),
            (throughput, 10, 8.8, 8.36, "regression"),
            (throughput, 10, 8.8, 8.6, "preexisting_drift"),
            (throughput, 10, 8.5, 8.5, "preexisting_drift"),
            (throughput, 10, 8.0, 8.7, "preexisting_drift"),
        ):
            with self.subTest(metric=metric, paired=paired, head=head):
                rc, summary, md = run_cli_compare(
                    [rec(metric, anchor)],
                    [rec(metric, head)],
                    monotonic_base_records=[rec(metric, paired)],
                    fail_on_regression=True,
                )
                regressions = int(expected == "regression")
                self.assertEqual(summary["comparisons"][0]["status"], expected)
                self.assertEqual(summary["regressions"], regressions)
                self.assertEqual(summary["preexisting_drift"], 1 - regressions)
                self.assertEqual(rc, regressions)
                self.assertIn("🔴" if regressions else "⚠️", md)

    def test_monotonic_anchor_respects_tokio_timer_floors(self) -> None:
        p50 = "workloads/net_straggler_raced/p50_ns"
        p99 = "workloads/net_straggler_raced/p99_ns"
        # Both paired deltas exceed 5% but fall below the timer floors.
        rc, summary, _ = run_cli_compare(
            [rec(p50, 2_000_000), rec(p99, 5_000_000)],
            [rec(p50, 3_400_000), rec(p99, 8_100_000)],
            monotonic_base_records=[rec(p50, 3_000_000), rec(p99, 7_000_000)],
            fail_on_regression=True,
        )
        self.assertEqual(rc, 0)
        self.assertEqual(summary["preexisting_drift"], 2)

    def test_monotonic_anchor_excuses_drift_only_with_a_comparable_paired_base(self) -> None:
        warm_6pct = "micro/cache_paths/warm_ram_read/4096"
        tp_10pct = "nvme/cold_reads/t4/throughput"

        for head_val in (107.0, 112.0):
            rc_exc, sum_exc, md_exc = run_cli_compare(
                [rec(warm_6pct, 100.0)],
                [rec(warm_6pct, head_val)],
                monotonic_base_records=[rec(warm_6pct, 112.0)],
                fail_on_regression=True,
            )
            self.assertEqual(rc_exc, 0)
            self.assertEqual(sum_exc["regressions"], 0)
            self.assertEqual(sum_exc["preexisting_drift"], 1)
            self.assertEqual(sum_exc["gated_compared"], 1)
            self.assertEqual(sum_exc["monotonic_base_sha"], "bbbbbbbbbb")
            self.assertEqual(sum_exc["comparisons"][0]["status"], "preexisting_drift")
            self.assertEqual(sum_exc["comparisons"][0]["paired_base"], 112.0)
            self.assertIn("⚠️", md_exc)
            self.assertIn("pre-existing drift", md_exc)

            # Scheduled and manual runs still enforce the full anchor gate.
            rc_raw, sum_raw, _ = run_cli_compare(
                [rec(warm_6pct, 100.0)],
                [rec(warm_6pct, head_val)],
                fail_on_regression=True,
            )
            self.assertEqual(rc_raw, 1)
            self.assertEqual(sum_raw["regressions"], 1)
            self.assertNotIn("preexisting_drift", sum_raw)

        # A missing paired metric cannot excuse drift.
        rc_absent, sum_absent, _ = run_cli_compare(
            [rec(warm_6pct, 100.0)],
            [rec(warm_6pct, 112.0)],
            monotonic_base_records=[rec(tp_10pct, 10.0)],
            fail_on_regression=True,
        )
        self.assertEqual(rc_absent, 1)
        self.assertEqual(sum_absent["regressions"], 1)
        self.assertEqual(sum_absent["comparisons"][0]["status"], "regression")

        # An incompatible paired topology fails closed.
        anchor_p = make_results_payload("aaaaaaaaaa", [rec(warm_6pct, 100.0)], nvme_backed=True)
        head_p = make_results_payload("hhhhhhhhhh", [rec(warm_6pct, 112.0)], nvme_backed=True)
        bad_paired = make_results_payload("bbbbbbbbbb", [rec(warm_6pct, 112.0)], nvme_backed=False)
        with self.assertRaisesRegex(ValueError, "nvme_backed"):
            compare.compare_payloads(anchor_p, head_p, paired_base_payload=bad_paired)

    def test_nvme_is_mandatory_and_legacy_affinity_is_optional(self) -> None:
        rows = [rec("micro/cache_paths/warm_ram_read/4096")]
        legacy = make_results_payload("anchor", rows)
        current = make_results_payload("head", rows, taskset_applied=True)
        compare.compare_payloads(legacy, current, paired_base_payload=current)
        for key in ("nvme_backed", "taskset_applied"):
            for value in (False, 1, "true", None):
                bad = make_results_payload("bad", rows, **{key: value})
                if key == "nvme_backed" and value is None:
                    del bad["system"][key]
                for base, head, paired in ((bad, current, None), (current, bad, None),
                                           (legacy, current, bad), (current, legacy, bad)):
                    with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, key):
                        compare.compare_payloads(base, head, paired_base_payload=paired)

    def test_invalid_restart_geometry_cannot_excuse_drift(self) -> None:
        rid = "nvme/disk_restart/64m-files/build_ms"
        geometry = {"blocks": 65536, "file_blocks": 64, "cache_files": 3}
        anchor, head = rec(rid, 10, details=geometry), rec(rid, 12, details=geometry)
        malformed = [rec(rid, 12), dict(head, details=None), dict(head, details=[]), dict(head, details={})]
        for key in geometry:
            if key != "cache_files":
                malformed.append(rec(rid, 12, details={k: v for k, v in geometry.items() if k != key}))
            for bad in (True, None, str(geometry[key]), float(geometry[key])):
                malformed.append(rec(rid, 12, details=geometry | {key: bad}))
        for row in malformed:
            with self.subTest(row=row):
                with self.assertRaisesRegex(ValueError, "disk_restart"):
                    run_cli_compare([anchor], [head], monotonic_base_records=[row])
                with self.assertRaisesRegex(ValueError, "disk_restart"):
                    run_cli_compare([row], [head])
                with self.assertRaisesRegex(ValueError, "disk_restart"):
                    run_cli_compare([anchor], [row])

    def test_rescaled_restart_geometry_on_each_pair(self) -> None:
        rid = "nvme/disk_restart/64m-files/build_ms"
        legacy = {"blocks": 65536, "file_blocks": 64}
        geometry = legacy | {"cache_files": 3}
        anchor, head = rec(rid, 10, details=geometry), rec(rid, 12, details=geometry)
        for key in geometry:
            paired = rec(rid, 12, details=geometry | {key: 1})
            _, summary, _ = run_cli_compare([anchor], [paired])
            self.assertEqual(summary["rescaled"], 1)
            self.assertIn(key, summary["comparisons"][0]["geometry_note"])
            for a, h in ((anchor, head), (dict(anchor, details=legacy), head), (anchor, dict(head, details=legacy))):
                with self.subTest(key=key, anchor=a, head=h):
                    _, summary, _ = run_cli_compare([a], [h], monotonic_base_records=[paired])
                    self.assertEqual(summary["regressions"], 1)
        _, summary, _ = run_cli_compare([anchor], [head], monotonic_base_records=[dict(head, details=legacy)])
        self.assertEqual(summary["preexisting_drift"], 1)

    def test_drift_uses_the_anchor_comparison_statistic(self) -> None:
        rid = "micro/cache_paths/warm_ram_read/4096"
        anchor = rec(rid, 100, metric="median_ns")
        head = rec(rid, 150, metric="mean_ns", details={"median_ns": 120})
        for paired, expected in (
            (rec(rid, 150, metric="mean_ns"), "regression"),
            (rec(rid, 150, metric="mean_ns", details={"median_ns": 100}), "regression"),
            (rec(rid, 150, metric="mean_ns", details={"median_ns": 120}), "preexisting_drift"),
            (rec(rid, 120, metric="p50_ns"), "regression"),
            (rec(rid, 120, unit="ms"), "regression"),
            (rec(rid, 120, higher_is_better=True), "regression"),
            (rec(rid, 120, include_metric=False), "regression"),
        ):
            with self.subTest(paired=paired):
                _, result, _ = run_cli_compare([anchor], [head], monotonic_base_records=[paired])
                self.assertEqual(result["comparisons"][0]["status"], expected)


class TestSuiteRunnerAndHostPrep(unittest.TestCase):
    FAKE_COLD = f"""\
#!{sys.executable}
import json, os, sys
from pathlib import Path

args = sys.argv[1:]
if "--help" in args:
    print(os.environ.get("FAKE_COLD_HELP", "Usage: cold_reads --dir <DIR> (repeatable) --read-bytes <N>"))
    sys.exit(0)
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
blocks = args[args.index("--blocks") + 1]
in_flight = args[args.index("--in-flight") + 1]
read_bytes = args[args.index("--read-bytes") + 1] if "--read-bytes" in args else "1048576"
dirs = [args[i + 1] for i, a in enumerate(args) if a == "--dir"]
for d in dirs:
    (Path(d) / "t4.cache").write_bytes(b"c" * 8192)
if os.environ.get("RECORD_COLD_DIRS"):
    rec_path = Path(os.environ["RECORD_COLD_DIRS"])
    hist = json.loads(rec_path.read_text(encoding="utf-8")) if rec_path.exists() else {{}}
    hist[label] = dirs
    rec_path.write_text(json.dumps(hist), encoding="utf-8")
gb_s = 12.6 if len(dirs) > 1 else 4.2
out.write_text(
    "cache,label,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p99_us,max_us,misses,wrong,source_gets,read_bytes,p50_ns,mean_ns,cpu_seconds\\n"
    + "".join(f"T4,{{label}},{{index}},{{blocks}},{{in_flight}},0.500,{{gb_s:.3f}},65.0,250.0,400.0,0,0,0,{{read_bytes}},65000,68000,0.050\\n"
              for index in range(int(args[args.index("--passes") + 1]))),
    encoding="utf-8",
)
"""

    FAKE_RESTART = f"""\
#!{sys.executable}
import os, sys
from pathlib import Path

args = sys.argv[1:]
if "--help" in args:
    print(os.environ.get("FAKE_RESTART_HELP", "Usage: disk_restart --dir <DIR> --churn --keep-files"))
    sys.exit(0)
dirs = [Path(args[i + 1]) for i, a in enumerate(args) if a == "--dir"]
cache = dirs[0] / "t4-restart.cache"
cache.write_bytes(b"r" * 4096)
if "--keep-files" not in args:
    cache.unlink()
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
blocks = args[args.index("--blocks") + 1]
file_blocks = args[args.index("--file-blocks") + 1]
log_bytes = 8192 if "--churn" in args else 4096
out.write_text(
    "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\\n"
    f"{{label}},1,{{blocks}},{{file_blocks}},2,{{log_bytes}},1.500,3.250,0\\n"
    f"{{label}},2,{{blocks}},{{file_blocks}},2,4096,0.500,2.250,0\\n",
    encoding="utf-8",
)
"""

    def test_non_listing_cache_paths_runs_once_without_taskset(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_executable(root / "bench-cache_paths", f"""#!{sys.executable}
import sys
if "--list" in sys.argv:
    sys.exit(1)
assert "known_files_" not in sys.argv
print("cache_paths")
print("╰─ lookup  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
""")
            args = run_suite.build_parser().parse_args([
                "run", "--target-dir", tmp, "--nvme-dirs", tmp, "--out-dir", tmp,
                "--suite", "micro", "--smoke", "--allow-missing", "--keep-page-cache", "--bench-cpus", "0",
            ])
            with mock.patch.object(shutil, "which", return_value=None):
                self.assertEqual(runner.cmd_run(args), 0)
            result = json.loads((root / "results.json").read_text())
            self.assertEqual([r["id"] for r in result["results"]], ["micro/cache_paths/lookup"])
            self.assertIs(result["system"]["taskset_applied"], False)

    def test_paired_retention_includes_preconditioning_on_each_filesystem(self) -> None:
        for runs, minimum in ((2, 614), (3, 829)):
            reserve = minimum - nvme.PRECONDITION_TEMP_GIB - nvme.EXTRA_RUN_KEEP_TEMP_GIB * runs
            self.assertGreaterEqual(reserve, nvme.MIN_KEEP_TEMP_FREE_GIB)
            args = run_suite.build_parser().parse_args([
                "check-paired-retention", "--runs", str(runs), "--nvme-dirs", "/a:/b",
                "--include-preconditioning",
            ])
            for difference, expected in ((-1, "false"), (0, "true")):
                with self.subTest(runs=runs, difference=difference):
                    usage = [mock.Mock(free=minimum << 30), mock.Mock(free=(minimum << 30) + difference)]
                    with (
                        mock.patch.object(shutil, "disk_usage", side_effect=usage),
                        contextlib.redirect_stdout(io.StringIO()) as out,
                    ):
                        self.assertEqual(args.func(args), 0)
                    self.assertEqual(out.getvalue().strip(), expected)

    @mock.patch.object(shutil, "which", new=lambda name: "/bin/taskset" if name == "taskset" else None)
    def test_nvme_suite_runs_single_striped_qd1_and_legacy_v0_3_2_compat(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins = tmp_path / "bins"
            bins.mkdir()
            write_executable(bins / "cold_reads", self.FAKE_COLD)
            write_executable(bins / "disk_restart", self.FAKE_RESTART)
            nvme0 = tmp_path / "ephemeral"
            out_dir = tmp_path / "out"
            rec_file = tmp_path / "cold_dirs.json"

            args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_dir),
                    "--suite",
                    "nvme",
                    "--bench-cpus",
                    "2-79",
                    "--nvme-backed",
                    "--commit",
                    "cafebabe00",
                ]
            )
            seen_wraps: list[tuple[str, str | None]] = []

            def record_wrap(c: list[str], cpus: str | None) -> list[str]:
                seen_wraps.append((Path(c[0]).name, cpus))
                return list(c)

            with (
                mock.patch.dict(os.environ, {"RECORD_COLD_DIRS": str(rec_file)}),
                mock.patch.object(host, "wrap_command", side_effect=record_wrap),
                mock.patch.object(runner, "prepare_host_memory", return_value=[]) as prep_mock,
            ):
                self.assertEqual(runner.cmd_run(args), 0)
            prep_mock.assert_called_once()
            self.assertIs(json.loads((out_dir / "system.json").read_text())["taskset_applied"], True)
            cold_wraps = [cpus for exe, cpus in seen_wraps if exe == "cold_reads"]
            self.assertEqual(
                cold_wraps,
                ["2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17"] * 4,
            )
            restart_wraps = [cpus for exe, cpus in seen_wraps if exe == "disk_restart"]
            self.assertEqual(
                restart_wraps,
                ["2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17"] * 3,
            )
            self.assertEqual(host.workload_tokio_workers("16-93"), 16)
            self.assertEqual(host.workload_tokio_workers("2-7"), 6)

            history = json.loads(rec_file.read_text(encoding="utf-8"))
            self.assertEqual(set(history), {"t4", "t4-striped", "t4-qd1-4k", "t4-qd1-1m"})
            self.assertEqual(
                [Path(p).name for p in history["t4-striped"]],
                ["stripe-0", "stripe-1", "stripe-2"],
            )
            self.assertEqual(list(nvme0.iterdir()), [])
            by_id = {
                r["id"]: r
                for r in json.loads((out_dir / "results.json").read_text(encoding="utf-8"))["results"]
            }
            for expected in (
                "nvme/cold_reads/t4/throughput",
                "nvme/cold_reads/t4/cpu_s_per_gb",
                "nvme/cold_reads/t4-striped/throughput",
                "nvme/cold_reads/t4-striped/cpu_s_per_gb",
                "nvme/cold_reads/t4-qd1-4k/p50_ns",
                "nvme/cold_reads/t4-qd1-1m/p50_ns",
                "nvme/disk_restart/64m-churn/log_replay_ms",
            ):
                self.assertIn(expected, by_id)
            self.assertEqual(by_id["nvme/disk_restart/64m-files/build_ms"]["details"]["blocks"], 65536)
            self.assertEqual(by_id["nvme/disk_restart/1m-files/build_ms"]["details"]["blocks"], 16384)
            self.assertEqual(by_id["nvme/disk_restart/64m-churn/build_ms"]["details"]["blocks"], 65536)

            # Simulate running `--allow-missing` against v0.3.2 anchor binaries (no tier_workload,
            # no cache_paths, single --dir cold_reads without --read-bytes, disk_restart without --churn).
            binaries.binary_help_text.cache_clear()
            out_v032 = tmp_path / "out-v032"
            v032_args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_v032),
                    "--suite",
                    "all",
                    "--allow-missing",
                    "--keep-page-cache",
                    "--nvme-backed",
                    "--commit",
                    "c781563eca",
                    "--bench-cpus",
                    "2-79",
                ]
            )
            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "FAKE_COLD_HELP": "Usage: cold_reads --dir <DIR> --out <OUT>",
                        "FAKE_RESTART_HELP": "Usage: disk_restart --dir <DIR> --out <OUT>",
                    },
                ),
                mock.patch.object(host, "wrap_command", side_effect=lambda c, _: list(c)),
            ):
                self.assertEqual(runner.cmd_run(v032_args), 0)
            v032_ids = {
                r["id"]
                for r in json.loads((out_v032 / "results.json").read_text(encoding="utf-8"))["results"]
            }
            self.assertIn("nvme/cold_reads/t4/throughput", v032_ids)
            self.assertNotIn("nvme/cold_reads/t4-striped/throughput", v032_ids)
            self.assertNotIn("nvme/cold_reads/t4-qd1-4k/p50_ns", v032_ids)
            self.assertNotIn("nvme/disk_restart/64m-churn/build_ms", v032_ids)
            base = json.loads((out_v032 / "results.json").read_text())
            base["system"]["suite"] = "nvme"
            head = json.loads((out_dir / "results.json").read_text())
            summary, report = compare.compare_payloads(base, head)
            self.assertGreater(summary["skipped"], 0)
            self.assertEqual(summary["new"], 0)
            for flag in ("repeatable --dir", "--read-bytes", "--churn"):
                self.assertIn(f"baseline CLI lacks `{flag}`", report)
            binaries.binary_help_text.cache_clear()

    def test_keep_temp_dirs_retention_rollback_and_three_way_anchor_headroom(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins, nvme0, out_dir = tmp_path / "bins", tmp_path / "nvme0", tmp_path / "out"
            bins.mkdir()
            nvme0.mkdir()
            write_executable(bins / "cold_reads", self.FAKE_COLD)
            write_executable(bins / "disk_restart", self.FAKE_RESTART)

            # 2-way paired run needs 550 GiB; 3-way (base + head + separate anchor) needs 765 GiB.
            usage_600 = mock.Mock(total=1000 << 30, used=400 << 30, free=600 << 30)
            usage_800 = mock.Mock(total=1000 << 30, used=200 << 30, free=800 << 30)
            with mock.patch.object(shutil, "disk_usage", return_value=usage_600):
                self.assertTrue(nvme.can_retain_paired_runs([nvme0], runs=2))
                self.assertFalse(nvme.can_retain_paired_runs([nvme0], runs=3))
            with mock.patch.object(shutil, "disk_usage", return_value=usage_800):
                self.assertTrue(nvme.can_retain_paired_runs([nvme0], runs=3))

            args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_dir),
                    "--suite",
                    "nvme",
                    "--smoke",
                    "--keep-temp-dirs",
                    "--keep-page-cache",
                ]
            )
            with mock.patch.object(shutil, "disk_usage", return_value=usage_800):
                self.assertEqual(runner.cmd_run(args), 0)
            smoke_by_id = {
                r["id"]: r
                for r in json.loads((out_dir / "results.json").read_text(encoding="utf-8"))["results"]
            }
            self.assertEqual(smoke_by_id["nvme/disk_restart/smoke-4m/build_ms"]["details"]["blocks"], 8)
            self.assertEqual(smoke_by_id["nvme/disk_restart/smoke-churn/build_ms"]["details"]["blocks"], 8)
            self.assertEqual(
                {p.name for p in nvme0.rglob("*.cache")}, {"t4.cache", "t4-restart.cache"}
            )
            for child in list(nvme0.iterdir()):
                shutil.rmtree(child)

            # Mid-run headroom drop aborts and cleans up all retained directories.
            low = mock.Mock(total=200 << 30, used=160 << 30, free=40 << 30)
            with mock.patch.object(
                shutil, "disk_usage", side_effect=[usage_800, usage_800, low]
            ):
                with self.assertRaisesRegex(RuntimeError, "100 GiB"):
                    runner.cmd_run(args)
            self.assertEqual(list(nvme0.iterdir()), [])

    def test_prepare_host_memory_precondition_cpu_slicing_prlimit_and_build(self) -> None:
        self.assertEqual(host.slice_cpu_list("2-95", 8), "2,3,4,5,6,7,8,9")
        self.assertEqual(host.slice_cpu_list("0-15:2", 4), "0,2,4,6")
        self.assertEqual(host.slice_cpu_list("0-1000000000", 3), "0,1,2")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            vm_dir = tmp_path / "vm"
            vm_dir.mkdir()
            for name in ("drop_caches", "compact_memory"):
                (vm_dir / name).write_text("", encoding="utf-8")
            with (
                mock.patch.object(platform, "system", return_value="Linux"),
                mock.patch.object(os, "geteuid", return_value=0, create=True),
                mock.patch.object(os, "sync", create=True) as sync_mock,
            ):
                self.assertEqual(
                    host.prepare_host_memory(vm_dir), ["drop_caches", "compact_memory"]
                )
                sync_mock.assert_called_once()

            # Preconditioning writes non-zero files and honors --require-preconditioned on low disk.
            d0 = tmp_path / "p0"
            created = nvme.precondition_nvme_dirs([d0], total_mib=1, min_free_after_gib=0)
            self.assertEqual(len(created), 1)
            self.assertEqual((d0 / "precondition.bin").stat().st_size, 1 << 20)
            low_usage = shutil._ntuple_diskusage(total=2 << 30, used=1 << 30, free=512 << 20)
            with mock.patch.object(shutil, "disk_usage", return_value=low_usage):
                self.assertEqual(
                    nvme.precondition_nvme_dirs(
                        [d0], total_mib=1, min_free_after_gib=2, require_preconditioned=False
                    ),
                    [],
                )
                with self.assertRaisesRegex(RuntimeError, "required but failed"):
                    nvme.precondition_nvme_dirs(
                        [d0], total_mib=1, min_free_after_gib=2, require_preconditioned=True
                    )

            # cmd_build stages executables cleanly with and without tier_workload / query-bench.
            repo = tmp_path / "repo"
            out_bins = tmp_path / "staged"
            (repo / "bench/src/bin").mkdir(parents=True)
            (repo / "bench/src/bin/tier_workload.rs").write_text("", encoding="utf-8")
            (repo / "bench/Cargo.toml").write_text(
                '[features]\ndefault = ["mimalloc"]\nquery-bench = []\n', encoding="utf-8"
            )
            fake_exe = write_executable(tmp_path / "exe", "#!/bin/sh\n")
            seen_build_args: list[list[str]] = []

            def fake_cargo(_root: Path, extra: list[str]) -> list[dict[str, Any]]:
                seen_build_args.append(list(extra))
                if "--benches" in extra:
                    return [{"target": {"name": "cache_paths", "kind": ["bench"]}, "executable": str(fake_exe)}]
                return [
                    {
                        "target": {"name": n, "kind": ["bin"]},
                        "profile": {"test": False},
                        "executable": str(fake_exe),
                    }
                    for n in ("cold_reads", "disk_restart", "tier_workload")
                ]

            build_args = run_suite.build_parser().parse_args(
                ["build", "--repo-root", str(repo), "--out-dir", str(out_bins), "--include-competitors"]
            )
            with mock.patch.object(binaries, "_run_cargo_build_json", side_effect=fake_cargo):
                self.assertEqual(binaries.cmd_build(build_args), 0)
            self.assertEqual(seen_build_args[0][:2], ["--features", "query-bench"])
            self.assertEqual(
                {p.name for p in out_bins.iterdir()},
                {"cold_reads", "disk_restart", "tier_workload", "bench-cache_paths"},
            )

            seen_cmds: list[list[str]] = []
            seen_envs: list[dict[str, str] | None] = []

            def fake_subproc_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                seen_cmds.append(list(cmd))
                seen_envs.append(kwargs.get("env"))
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

            with mock.patch.dict(os.environ, {"RUSTFLAGS": "-C target-cpu=native"}, clear=False):
                os.environ.pop("CARGO_ENCODED_RUSTFLAGS", None)
                with mock.patch.object(subprocess, "run", side_effect=fake_subproc_run):
                    binaries._run_cargo_build_json(repo, ["--bins"])
                    binaries._run_cargo_build_json(repo, ["--benches"])
            self.assertEqual(
                seen_cmds[0][2:5],
                ["--release", "--config", "profile.release.codegen-units=1"],
            )
            self.assertEqual(
                seen_cmds[1][2:6],
                ["--profile", "bench", "--config", "profile.bench.codegen-units=1"],
            )
            for env in seen_envs:
                assert env is not None
                self.assertIn("-C target-cpu=native", env["RUSTFLAGS"])
                self.assertIn("-align-all-functions=6", env["RUSTFLAGS"])
                self.assertIn("-align-all-nofallthru-blocks=6", env["RUSTFLAGS"])

            events: list[str] = []
            dummy_exe = write_executable(tmp_path / "dummy_exe", "#!/bin/sh\nexit 0\n")
            with (
                mock.patch.object(
                    host, "warm_executable", side_effect=lambda p: events.append(f"warm:{p.name}")
                ),
                mock.patch.object(
                    subprocess,
                    "run",
                    side_effect=lambda cmd, **kw: (
                        events.append("exec"),
                        subprocess.CompletedProcess(cmd, 0, stdout="ok\n", stderr=""),
                    )[1],
                ),
            ):
                host.run_cmd([str(dummy_exe)], bench_cpus=None, timeout_s=5, log_path=tmp_path / "dummy.log")
            self.assertEqual(events, ["warm:dummy_exe", "exec"])

            # `cache_paths` runs single-file hot microbenchmarks in one process (`--skip known_files_`)
            # and 64K-path `known_files_*` scale benchmarks in a separate fresh process.
            micro_bins, micro_nvme, micro_out = tmp_path / "micro-bins", tmp_path / "micro-nvme", tmp_path / "micro-out"
            micro_bins.mkdir()
            micro_nvme.mkdir()
            micro_v2_ids = [r["id"] for r in make_full_v2_records(suite="micro")]
            all_cache_ids = sorted(
                i.removeprefix("micro/cache_paths/")
                for i in micro_v2_ids
                if i.startswith("micro/cache_paths/")
            )
            all_shared_ids = sorted(
                i.removeprefix("micro/shared_reads/")
                for i in micro_v2_ids
                if i.startswith("micro/shared_reads/")
            )
            fake_split_cache = f"""\
#!{sys.executable}
import sys
ids = {all_cache_ids!r}
args = sys.argv[1:]
if "--list" in args:
    for item in ids:
        print(f"cache_paths::{{item}}: benchmark")
    sys.exit(0)
if "--skip" in args:
    pat = args[args.index("--skip") + 1]
    selected = [i for i in ids if pat not in i]
else:
    pos = [a for a in args if not a.startswith("-") and a not in ("never", "2")]
    selected = [i for i in ids if any(p in i for p in pos)] if pos else ids
print("cache_paths")
for idx, item in enumerate(selected):
    parts = item.split("/")
    prefix = "╰─" if idx == len(selected) - 1 else "├─"
    if len(parts) == 1:
        print(f"{{prefix}} {{parts[0]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    elif len(parts) == 2:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    else:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}} │ │ │ │ │")
        print(f"│     ╰─ {{parts[2]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
"""
            fake_split_shared = f"""\
#!{sys.executable}
import sys
ids = {all_shared_ids!r}
if "--list" in sys.argv:
    for item in ids:
        print(f"shared_reads::{{item}}: benchmark")
    sys.exit(0)
print("shared_reads")
for idx, item in enumerate(ids):
    parts = item.split("/")
    prefix = "╰─" if idx == len(ids) - 1 else "├─"
    if len(parts) == 1:
        print(f"{{prefix}} {{parts[0]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    else:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
"""
            write_executable(micro_bins / "bench-cache_paths", fake_split_cache)
            write_executable(micro_bins / "bench-shared_reads", fake_split_shared)
            binaries.binary_list_text.cache_clear()
            seen_cache_invocations: list[list[str]] = []

            def spy_wrap(c: list[str], _cpus: str | None) -> list[str]:
                if Path(c[0]).name == "bench-cache_paths":
                    seen_cache_invocations.append(c[1:])
                return list(c)

            micro_args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(micro_bins),
                    "--nvme-dirs",
                    str(micro_nvme),
                    "--out-dir",
                    str(micro_out),
                    "--suite",
                    "micro",
                    "--smoke",
                    "--keep-page-cache",
                    "--commit",
                    "0500000000",
                ]
            )
            with mock.patch.object(host, "wrap_command", side_effect=spy_wrap):
                self.assertEqual(runner.cmd_run(micro_args), 0)
            self.assertEqual(len(seen_cache_invocations), 2)
            self.assertEqual(seen_cache_invocations[0][-2:], ["--skip", "known_files_"])
            self.assertEqual(seen_cache_invocations[1][-1:], ["known_files_"])
            binaries.binary_list_text.cache_clear()


class TestSetupMetalAndWorkflows(unittest.TestCase):
    def _run_setup_helper(
        self,
        sysfs: Path,
        procfs: Path,
        bash_snippet: str,
        extra_env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ, T4_SETUP_SYSFS_ROOT=str(sysfs), T4_SETUP_PROC_ROOT=str(procfs))
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            ["bash", "-euo", "pipefail", "-c", f'source "{SETUP_METAL_PATH}"\n{bash_snippet}'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
            check=False,
        )

    def _make_irq_fixture(self, root: Path, irqs: tuple[str, ...] = ("41", "42")) -> tuple[Path, Path]:
        sysfs, procfs = root / "sys", root / "proc"
        for c in ("0", "1"):
            p = sysfs / f"devices/system/cpu/cpu{c}/topology"
            p.mkdir(parents=True)
            (p / "thread_siblings_list").write_text(f"{c}\n", encoding="utf-8")
        (sysfs / "devices/system/cpu/online").write_text("0-23\n", encoding="utf-8")
        (sysfs / "class/nvme/nvme0/device/msi_irqs").mkdir(parents=True)
        (sysfs / "class/net/eth0/device/msi_irqs").mkdir(parents=True)
        for idx, irq in enumerate(irqs):
            dev_dir = "net/eth0" if idx == 1 else "nvme/nvme0"
            (sysfs / f"class/{dev_dir}/device/msi_irqs/{irq}").write_text("", encoding="utf-8")
            (procfs / f"irq/{irq}").mkdir(parents=True)
            (procfs / f"irq/{irq}/smp_affinity_list").write_text("0-23\n", encoding="utf-8")
        return sysfs, procfs

    def test_setup_metal_cli_governor_cpus_and_irqs(self) -> None:
        self.assertEqual(
            subprocess.run(["bash", "-n", str(SETUP_METAL_PATH)], check=False).returncode, 0
        )
        self.assertEqual(
            subprocess.run(
                ["bash", str(SETUP_METAL_PATH), "--unknown-flag"],
                stderr=subprocess.DEVNULL,
                check=False,
            ).returncode,
            2,
        )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. CPU governor verification fails closed when policy clamps to powersave.
            sys_gov, proc_gov = root / "sys_gov", root / "proc_gov"
            pol0 = sys_gov / "devices/system/cpu/cpufreq/policy0"
            pol0.mkdir(parents=True)
            proc_gov.mkdir()
            (pol0 / "scaling_available_governors").write_text("powersave performance\n", encoding="utf-8")
            (pol0 / "scaling_governor").write_text("powersave\n", encoding="utf-8")
            ok_gov = self._run_setup_helper(
                sys_gov,
                proc_gov,
                'configure_and_verify_cpu_governor false && printf "%s" "$T4_BENCH_CPU_GOVERNOR"',
            )
            self.assertEqual(ok_gov.returncode, 0, msg=ok_gov.stderr)
            self.assertEqual(ok_gov.stdout, "performance")
            self.assertEqual((pol0 / "scaling_governor").read_text(encoding="utf-8").strip(), "performance")

            (pol0 / "scaling_available_governors").write_text("powersave\n", encoding="utf-8")
            bad_gov = self._run_setup_helper(
                sys_gov, proc_gov, "configure_and_verify_cpu_governor false"
            )
            self.assertNotEqual(bad_gov.returncode, 0)
            self.assertIn("does not offer 'performance'", bad_gov.stderr)
            fb_gov = self._run_setup_helper(
                sys_gov, proc_gov, "configure_and_verify_cpu_governor true"
            )
            self.assertEqual(fb_gov.returncode, 0)

            # 2. CPU partitioning & IRQ verification (including managed EIO/EPERM vs overlap failure).
            sysfs, procfs = self._make_irq_fixture(root, ("41", "42", "43"))
            shim_dir = root / "bin"
            shim_dir.mkdir()
            write_executable(
                shim_dir / "python3",
                f"""\
#!{sys.executable}
import errno, os, sys
eperm = os.environ.get("TEST_EPERM_PATH", "")
clamp = os.environ.get("TEST_CLAMP_PATH", "")
real_open, real_write = os.open, os.write
fds = {{}}
def p_open(p, f, m=0o777):
    fd = real_open(p, f, m); fds[fd] = p; return fd
def p_write(fd, data):
    p = fds.get(fd)
    if p == eperm: raise OSError(errno.EPERM, "managed", p)
    if p == clamp: real_write(fd, b"0-7\\n"); return len(data)
    return real_write(fd, data)
os.open, os.write = p_open, p_write
code = sys.stdin.read(); sys.argv = sys.argv[1:]
exec(compile(code, "<irq>", "exec"), {{"__name__": "__main__"}})
""",
            )
            shim_path = f"{shim_dir}{os.pathsep}{os.environ.get('PATH', '')}"
            ok_irq = self._run_setup_helper(
                sysfs,
                procfs,
                'partition_cpus && assign_and_verify_dedicated_irqs && printf "%s:%s" "$T4_BENCH_VERIFIED_IRQS" "$T4_BENCH_MANAGED_IRQS"',
                extra_env={
                    "PATH": shim_path,
                    "TEST_EPERM_PATH": str(procfs / "irq/41/smp_affinity_list"),
                },
            )
            self.assertEqual(ok_irq.returncode, 0, msg=ok_irq.stderr)
            self.assertEqual(ok_irq.stdout, "2:1")

            overlap_irq = self._run_setup_helper(
                sysfs,
                procfs,
                "partition_cpus && assign_and_verify_dedicated_irqs",
                extra_env={
                    "PATH": shim_path,
                    "TEST_CLAMP_PATH": str(procfs / "irq/42/smp_affinity_list"),
                },
            )
            self.assertNotEqual(overlap_irq.returncode, 0)
            self.assertIn("overlaps BENCH_CPUS", overlap_irq.stderr)

    def test_v1_micro_binaries_auto_detect_schema_v1_under_allow_missing_and_fail_on_head(
        self,
    ) -> None:
        sys.modules.pop("run_suite", None)
        reloaded = load_run_suite()
        self.assertIs(sys.modules["run_suite"], reloaded)

        v1_cache_ids = sorted(i.removeprefix("micro/cache_paths/") for i in FE898A0_CACHE_PATHS_IDS)
        v1_shared_names = (
            "client_reads_hot",
            "client_reads_hot_contended",
            "owner_reads_hot",
            "unshared_reads_hot",
        )
        fake_cache_paths = f"""\
#!{sys.executable}
import sys
ids = {v1_cache_ids!r}
if "--list" in sys.argv:
    for item in ids:
        print(f"cache_paths::{{item}}: benchmark")
    sys.exit(0)
print("cache_paths")
for idx, item in enumerate(ids):
    parts = item.split("/")
    prefix = "╰─" if idx == len(ids) - 1 else "├─"
    if len(parts) == 1:
        print(f"{{prefix}} {{parts[0]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    elif len(parts) == 2:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    else:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}} │ │ │ │ │")
        print(f"│     ╰─ {{parts[2]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
"""
        fake_shared_reads = f"""\
#!{sys.executable}
import sys
names = {v1_shared_names!r}
if "--list" in sys.argv:
    for n in names:
        for sz in (4096, 1048576):
            print(f"shared_reads::{{n}}::{{sz}}: benchmark")
    sys.exit(0)
print("shared_reads")
for idx, n in enumerate(names):
    prefix = "╰─" if idx == len(names) - 1 else "├─"
    print(f"{{prefix}} {{n}} │ │ │ │ │")
    print("│  ├─ 4096     100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    print("│  ╰─ 1048576  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
"""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins, nvme0, out_base, out_head = (
                tmp_path / "bins",
                tmp_path / "nvme0",
                tmp_path / "out-base",
                tmp_path / "out-head",
            )
            bins.mkdir()
            nvme0.mkdir()
            write_executable(bins / "bench-cache_paths", fake_cache_paths)
            write_executable(bins / "bench-shared_reads", fake_shared_reads)
            binaries.binary_list_text.cache_clear()

            base_args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_base),
                    "--suite",
                    "micro",
                    "--allow-missing",
                    "--keep-page-cache",
                    "--commit",
                    "fe898a0e92",
                ]
            )
            with mock.patch.object(host, "wrap_command", side_effect=lambda c, _: list(c)):
                self.assertEqual(runner.cmd_run(base_args), 0)
            base_payload = json.loads((out_base / "results.json").read_text(encoding="utf-8"))
            self.assertEqual(base_payload["system"]["workload_schema_version"], 1)

            head_args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_head),
                    "--suite",
                    "micro",
                    "--keep-page-cache",
                    "--commit",
                    "0400000000",
                ]
            )
            with mock.patch.object(host, "wrap_command", side_effect=lambda c, _: list(c)):
                with self.assertRaisesRegex(ValueError, "missing expected benchmark record"):
                    runner.cmd_run(head_args)
            binaries.binary_list_text.cache_clear()

    def test_storage_profile_observability(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sysfs, procfs = root / "sys", root / "proc"
            sys_block = sysfs / "block"
            procfs.mkdir(parents=True)

            # EBS root volume nvme0n1 should be ignored when EC2 instance-store drives exist.
            (sys_block / "nvme0n1/device").mkdir(parents=True)
            (sys_block / "nvme0n1/queue").mkdir(parents=True)
            (sys_block / "nvme0n1/device/model").write_text("Amazon Elastic Block Store\n", encoding="utf-8")
            (sys_block / "nvme0n1/device/firmware_rev").write_text("EBS1.0\n", encoding="utf-8")
            (sys_block / "nvme0n1/queue/write_cache").write_text("write through\n", encoding="utf-8")

            for idx in (1, 2):
                disk = sys_block / f"nvme{idx}n1"
                (disk / "device").mkdir(parents=True)
                (disk / "queue").mkdir(parents=True)
                (disk / "holders/md0/md").mkdir(parents=True)
                (disk / "device/model").write_text("Amazon EC2 NVMe Instance Storage\x00\n", encoding="utf-8")
                (disk / "device/firmware_rev").write_text("80002111 \n", encoding="utf-8")
                (disk / "queue/write_cache").write_text("write back\n", encoding="utf-8")
                (disk / "holders/md0/md/chunk_size").write_text("524288\n", encoding="utf-8")

            ephemeral_dir = root / "mnt/ephemeral/t4-bench"
            ephemeral_dir.mkdir(parents=True)
            real_ephemeral_root = os.path.realpath(root / "mnt/ephemeral")
            (procfs / "mounts").write_text(
                f"/dev/nvme0n1p1 / ext4 rw,relatime 0 0\n"
                f"/dev/md0 {real_ephemeral_root} xfs rw,noatime 0 0\n",
                encoding="utf-8",
            )

            probed = host.probe_linux_storage_metadata(
                [str(ephemeral_dir)], sys_block_dir=sys_block, proc_mounts_path=procfs / "mounts"
            )
            self.assertEqual(
                probed,
                {
                    "nvme_firmware": "80002111",
                    "nvme_write_cache": "write_back",
                    "md_chunk_size": 524288,
                    "ephemeral_fstype": "xfs",
                },
            )
            self.assertEqual(
                host.probe_linux_storage_metadata(
                    [str(ephemeral_dir)],
                    sys_block_dir=root / "nonexistent-sys",
                    proc_mounts_path=root / "nonexistent-mounts",
                ),
                {},
            )

            setup_meta = self._run_setup_helper(
                sysfs,
                procfs,
                f'collect_storage_profile_metadata "{ephemeral_dir}" nvme1n1 nvme2n1 && '
                'printf "%s|%s|%s|%s" "$T4_BENCH_NVME_FIRMWARE" "$T4_BENCH_NVME_WRITE_CACHE" '
                '"$T4_BENCH_MD_CHUNK_SIZE" "$T4_BENCH_EPHEMERAL_FSTYPE"',
            )
            self.assertEqual(setup_meta.returncode, 0, msg=setup_meta.stderr)
            self.assertEqual(setup_meta.stdout, "80002111|write_back|524288|xfs")

            empty_meta = self._run_setup_helper(
                root / "empty_sys",
                root / "empty_proc",
                'collect_storage_profile_metadata "/tmp/no-nvme" && '
                'printf "%s|%s|%s|%s" "$T4_BENCH_NVME_FIRMWARE" "$T4_BENCH_NVME_WRITE_CACHE" '
                '"$T4_BENCH_MD_CHUNK_SIZE" "$T4_BENCH_EPHEMERAL_FSTYPE"',
            )
            self.assertEqual(empty_meta.returncode, 0, msg=empty_meta.stderr)
            self.assertEqual(empty_meta.stdout, "|||")

            with mock.patch.dict(
                os.environ,
                {
                    "T4_BENCH_NVME_FIRMWARE": "FW42",
                    "T4_BENCH_NVME_WRITE_CACHE": "write_through",
                    "T4_BENCH_MD_CHUNK_SIZE": "65536",
                    "T4_BENCH_EPHEMERAL_FSTYPE": "ext4",
                },
                clear=False,
            ):
                sys_info = host.collect_system_info([str(ephemeral_dir)], True, "0-15", "deadbeef")
            self.assertEqual(sys_info["nvme_firmware"], "FW42")
            self.assertEqual(sys_info["nvme_write_cache"], "write_through")
            self.assertEqual(sys_info["md_chunk_size"], 65536)
            self.assertEqual(sys_info["ephemeral_fstype"], "ext4")


class TestWorkflowPolicy(unittest.TestCase):
    def test_paths_for_production_and_harness_runs(self) -> None:
        for path in (
            "src/cache/t4_caching/file_handle.rs", "src/lib.rs", "src/io/file_system.rs",
            "src/simulator.rs", "src/cache/test_waker_impl.rs", "src/io/test_schedule_extra/run.rs",
            "src/cache/fuzzing_support.rs", "src/cache/tests_support/helpers.rs", "Cargo.toml", "Cargo.lock",
        ):
            with self.subTest(path=path):
                self.assertTrue(workflow_policy.is_bench_relevant_path(path))
                self.assertFalse(workflow_policy.is_bench_harness_path(path))
        for path in (
            "bench/src/bin/disk_restart.rs", "bench/ci/run-suite.py", "bench/ci/workflow_policy.py",
            "bench/ci/test_setup.sh", "bench/benches/cache_paths.rs", ".github/workflows/benchmarks.yml",
        ):
            with self.subTest(path=path):
                self.assertTrue(workflow_policy.is_bench_relevant_path(path))
                self.assertTrue(workflow_policy.is_bench_harness_path(path))
        for path in (
            "README.md", "tests/integration.rs", "fuzz/Cargo.toml", ".github/workflows/benchmarks-trigger.yml",
            "bench/baselines/c781563-v0.3.2.json", "bench/ci/test_run_suite.py", "bench/ci/test_new.py",
            "src/sim/driver.rs", "src/io/file_system/simulated.rs", "src/io/simulated.rs",
            "src/io/test_schedule/mod.rs", "src/cache/t4_caching/shared_scenario/run.rs",
            "src/cache/t4_caching/shared_fuzzing/sub/run.rs", "src/cache/test_waker.rs",
            "src/cache/storage/persistence/tests.rs", "src/cache/foo/loom_tests.rs",
            "src/cache/storage/memory/shuttle_tests.rs", "src/cache/any_tests.rs",
            "src/cache/storage/cache_store/fuzzing.rs", "src/cache/storage/persistence/replay_oracle.rs",
            "src/cache/t4_caching/tests/reads.rs", "src/cache/remote_tests/api.rs", "src/cache/fuzzing/input.rs",
        ):
            with self.subTest(path=path):
                self.assertFalse(workflow_policy.is_bench_relevant_path(path))
                self.assertFalse(workflow_policy.is_bench_harness_path(path))

    def test_renames_match_either_path(self) -> None:
        for old, new, relevant, harness in (
            ("bench/ci/runner.py", "bench/ci/test_runner.py", True, True),
            ("src/lib.rs", "src/cache/tests/lib.rs", True, False),
            ("src/sim/test.rs", "src/io/simulated.rs", False, False),
        ):
            for filename, previous in ((old, new), (new, old)):
                with self.subTest(filename=filename, previous=previous):
                    payload = {"files": [{"filename": filename, "previous_filename": previous, "status": "renamed"}]}
                    self.assertIs(workflow_policy.changes_match(payload), relevant)
                    self.assertIs(workflow_policy.changes_match(payload, harness_only=True), harness)

    def test_incomplete_comparisons_run_benchmarks(self) -> None:
        docs = {"filename": "README.md"}
        for harness_only in (True, False):
            self.assertFalse(workflow_policy.changes_match({"files": [docs] * 299}, harness_only=harness_only))
            for files in (None, {}, [docs] * 300, [None], [{}], [{"filename": ""}], [docs | {"status": "renamed"}]):
                self.assertTrue(workflow_policy.changes_match({"files": files}, harness_only=harness_only))
            argv = ["check-paths"] + (["--harness-only"] if harness_only else [])
            args = run_suite.build_parser().parse_args(argv)
            source = '{"files":[{"filename":"src/lib.rs"}]}'
            for raw, expected in (("broken JSON", "true"), (source, "false" if harness_only else "true")):
                with mock.patch.object(sys, "stdin", io.StringIO(raw)), contextlib.redirect_stdout(io.StringIO()) as out:
                    self.assertEqual(args.func(args), 0)
                self.assertEqual(out.getvalue().strip(), expected)

    def test_only_exact_stable_release_names_reach_git_describe(self) -> None:
        tags = ["v0.4.0", "v10.21.32", "v1.0", "v1.0.0-rc1", "v1.0.0-alpha", "v1.0.0-beta.2",
                "v1.0.0+build", "version", "v1x0x0", "v1.2.3.4"]
        with mock.patch.object(subprocess, "check_output", side_effect=["\n".join(tags), "v0.4.0\n"]) as git:
            self.assertEqual(workflow_policy.resolve_release_tag("main"), "v0.4.0")
        self.assertEqual(git.call_args_list[0].args[0], ["git", "tag", "--merged", "main", "--list", "v*"])
        self.assertEqual(git.call_args.args[0], [
            "git", "describe", "--tags", "--abbrev=0", "--match=v0.4.0", "--match=v10.21.32", "main",
        ])

    @unittest.skipUnless(shutil.which("git"), "Git is absent from some Nix environments")
    def test_release_cli_prefers_nearest_reachable_stable_tag(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = {"PATH": os.environ["PATH"], "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}

            def git(*args: str) -> None:
                subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.org", *args],
                               cwd=tmp, env=env, check=True)

            def release(ref: str) -> str:
                return subprocess.check_output(
                    [sys.executable, "-B", str(RUN_SUITE_PATH), "resolve-release-tag", ref],
                    text=True, cwd=tmp, env=env,
                ).strip()

            git("init", "-q")
            for tag in (None, "v1.0.0-alpha", "v1.0.0-rc1", "v1.0.0", "v1.1.0", "v1.2.0-beta"):
                git("commit", "-q", "-s", "--allow-empty", "-m", "fixture")
                if tag:
                    git("tag", tag)
            self.assertEqual(release("HEAD"), "v1.1.0")
            self.assertEqual(release("HEAD~2"), "v1.0.0")
            self.assertEqual(release("HEAD~3"), "v1.0.0-rc1")
            self.assertEqual(release("HEAD~5"), "")

    @unittest.skipUnless((CI_DIR.parent.parent / ".github/workflows/benchmarks.yml").is_file(), "requires repo workflow files")
    def test_workflows_share_policy_and_retain_all_phases(self) -> None:
        workflows = CI_DIR.parent.parent / ".github/workflows"
        main = (workflows / "benchmarks.yml").read_text()
        for workflow in (main, (workflows / "benchmarks-trigger.yml").read_text()):
            self.assertIn("run-suite.py check-paths", workflow)
            self.assertIn("run-suite.py resolve-release-tag", workflow)
        self.assertIn("--monotonic-vs-base", main)
        self.assertIn('anchor_ref="latest-release"', main)
        self.assertIn("sparse-checkout: bench/ci", main)
        self.assertIn("--include-preconditioning", main)
        phases = main[main.index("- name: Precondition paired"):main.index("- name: Clean up paired")]
        self.assertEqual(phases.count("--keep-temp-dirs"), 3)
        self.assertNotIn("rm -rf", phases)


if __name__ == "__main__":
    unittest.main()
