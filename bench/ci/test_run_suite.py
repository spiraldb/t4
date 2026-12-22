#!/usr/bin/env python3
"""Unit tests for bench/ci/run-suite.py and bench/ci/setup-metal.sh (stdlib only)."""

from __future__ import annotations

import contextlib
import errno
import importlib.util
import io
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock


CI_DIR = Path(__file__).resolve().parent
RUN_SUITE_PATH = CI_DIR / "run-suite.py"
SETUP_METAL_PATH = CI_DIR / "setup-metal.sh"


def load_run_suite():
    spec = importlib.util.spec_from_file_location("run_suite", RUN_SUITE_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


run_suite = load_run_suite()


def make_results_payload(commit: str, records: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "system": {
            "timestamp_utc": "2026-01-01T00:00:00+00:00",
            "commit": commit,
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
        },
        "total_seconds": 12.34,
        "results": records,
    }


def write_executable(path: Path, script: str) -> Path:
    path.write_text(script, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


class TestParseDivanOutput(unittest.TestCase):
    def test_parses_top_level_and_nested_groups_across_units(self) -> None:
        sample = """\
Timer precision: 41 ns
cache_paths                   fastest       │ slowest       │ median        │ mean          │ samples │ iters
├─ warm_ram_4k                120.5 ns      │ 240 ns        │ 150.25 ns     │ 155.1 ns      │ 100     │ 12800
├─ cold_lookup                              │               │               │               │         │
│  ├─ hit_us                  1.2 µs        │ 3.4 µs        │ 1.5 us        │ 1.6 µs        │ 50      │ 500
│  ╰─ miss_ms                 2 ms          │ 5 ms          │ 2.5 ms        │ 2.75 ms       │ 10      │ 20
╰─ tail_sec                   0.5 s         │ 1.5 s         │ 1 s           │ 1.05 s        │ 4       │ 4
"""
        records = run_suite.parse_divan_output("cache_paths", sample)
        by_id = {r["id"]: r for r in records}
        self.assertEqual(
            set(by_id),
            {
                "micro/cache_paths/warm_ram_4k",
                "micro/cache_paths/cold_lookup/hit_us",
                "micro/cache_paths/cold_lookup/miss_ms",
                "micro/cache_paths/tail_sec",
            },
        )
        self.assertEqual(by_id["micro/cache_paths/warm_ram_4k"]["value"], 150.25)
        self.assertEqual(by_id["micro/cache_paths/warm_ram_4k"]["details"]["samples"], 100)
        self.assertEqual(by_id["micro/cache_paths/warm_ram_4k"]["details"]["iters"], 12800)
        self.assertEqual(by_id["micro/cache_paths/cold_lookup/hit_us"]["value"], 1500.0)
        self.assertEqual(by_id["micro/cache_paths/cold_lookup/miss_ms"]["value"], 2_500_000.0)
        self.assertEqual(by_id["micro/cache_paths/tail_sec"]["value"], 1_000_000_000.0)
        self.assertFalse(by_id["micro/cache_paths/warm_ram_4k"]["higher_is_better"])

    def test_parses_two_level_threads_and_args_hierarchy_without_collision(self) -> None:
        sample = """\
Timer precision: 41 ns
cache_paths                       fastest       │ slowest       │ median        │ mean          │ samples │ iters
├─ contended_try_read_memory_hit                │               │               │               │         │
│  ├─ 4096                                      │               │               │               │         │
│  │  ├─ t=1                      6.082 µs      │ 6.400 µs      │ 6.100 µs      │ 6.250 µs      │ 1       │ 1
│  │  │                           673.3 MB/s    │ 673.3 MB/s    │ 673.3 MB/s    │ 673.3 MB/s    │         │
│  │  ╰─ t=16                     332.7 ns      │ 3.457 µs      │ 833.2 ns      │ 1.413 µs      │ 16      │ 16
│  ╰─ 1048576                                   │               │               │               │         │
│     ╰─ t=16                     166.7 ns      │ 4.166 µs      │ 1.166 µs      │ 1.244 µs      │ 16      │ 16
╰─ contended_warm_ram_read                      │               │               │               │         │
   ╰─ 4096                                      │               │               │               │         │
      ╰─ t=16                     499.7 ns      │ 14.33 µs      │ 2.52 µs       │ 4.054 µs      │ 16      │ 16
"""
        records = run_suite.parse_divan_output("cache_paths", sample)
        by_id = {r["id"]: r for r in records}
        self.assertEqual(
            set(by_id),
            {
                "micro/cache_paths/contended_try_read_memory_hit/4096/t=1",
                "micro/cache_paths/contended_try_read_memory_hit/4096/t=16",
                "micro/cache_paths/contended_try_read_memory_hit/1048576/t=16",
                "micro/cache_paths/contended_warm_ram_read/4096/t=16",
            },
        )
        t1 = by_id["micro/cache_paths/contended_try_read_memory_hit/4096/t=1"]
        self.assertEqual(t1["metric"], "median_ns")
        self.assertEqual(t1["value"], 6100.0)
        self.assertEqual(t1["details"]["median_ns"], 6100.0)
        self.assertEqual(t1["details"]["mean_ns"], 6250.0)

        t16_try = by_id["micro/cache_paths/contended_try_read_memory_hit/4096/t=16"]
        self.assertEqual(t16_try["metric"], "mean_ns")
        self.assertEqual(t16_try["value"], 1413.0)
        self.assertEqual(t16_try["details"]["median_ns"], 833.2)
        self.assertEqual(t16_try["details"]["mean_ns"], 1413.0)
        self.assertFalse(run_suite.is_informational_record(t16_try))

        t16_warm = by_id["micro/cache_paths/contended_warm_ram_read/4096/t=16"]
        self.assertEqual(t16_warm["metric"], "mean_ns")
        self.assertEqual(t16_warm["value"], 4054.0)
        self.assertEqual(t16_warm["details"]["median_ns"], 2520.0)

        shared_sample = """\
shared_reads                      fastest       │ slowest       │ median        │ mean          │ samples │ iters
╰─ client_ram_read                              │               │               │               │         │
   ╰─ 4096                                      │               │               │               │         │
      ╰─ t=4                      100 ns        │ 300 ns        │ 150 ns        │ 220 ns        │ 16      │ 16
"""
        shared_records = run_suite.parse_divan_output("shared_reads", shared_sample)
        self.assertEqual(len(shared_records), 1)
        self.assertEqual(shared_records[0]["metric"], "median_ns")
        self.assertEqual(shared_records[0]["value"], 150.0)


class TestParseDiskRestartCsv(unittest.TestCase):
    def test_two_row_restart_emits_compacted_build_and_live_log_replay(self) -> None:
        csv_text = (
            "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\n"
            "64m-files,first,8192,64,3,0,,1.200,0\n"
            "64m-files,1,8192,64,3,1048576,42.500,85.250,0\n"
            "64m-files,2,8192,64,3,262144,3.100,12.750,0\n"
            "64m-files,no-log,8192,64,3,0,,1.100,1\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "restart.csv"
            csv_path.write_text(csv_text, encoding="utf-8")
            records = run_suite.parse_disk_restart_csv(csv_path, "64m-files")

        by_id = {r["id"]: r for r in records}
        self.assertEqual(
            set(by_id),
            {
                "nvme/disk_restart/64m-files/build_ms",
                "nvme/disk_restart/64m-files/log_replay_ms",
                "nvme/disk_restart/64m-files/drop_ms",
            },
        )
        # build_ms stays on restart_rows[-1] (restart #2) for historical comparison compatibility.
        self.assertEqual(by_id["nvme/disk_restart/64m-files/build_ms"]["value"], 12.75)
        self.assertEqual(by_id["nvme/disk_restart/64m-files/build_ms"]["unit"], "ms")
        self.assertFalse(by_id["nvme/disk_restart/64m-files/build_ms"]["higher_is_better"])
        # log_replay_ms and drop_ms capture restart #1 (uncompacted DiskLog replay + drop).
        self.assertEqual(by_id["nvme/disk_restart/64m-files/log_replay_ms"]["value"], 85.25)
        self.assertEqual(by_id["nvme/disk_restart/64m-files/log_replay_ms"]["unit"], "ms")
        self.assertFalse(by_id["nvme/disk_restart/64m-files/log_replay_ms"]["higher_is_better"])
        self.assertEqual(by_id["nvme/disk_restart/64m-files/log_replay_ms"]["details"]["log_bytes"], 1048576)
        self.assertEqual(by_id["nvme/disk_restart/64m-files/drop_ms"]["value"], 42.5)
        self.assertEqual(by_id["nvme/disk_restart/64m-files/drop_ms"]["unit"], "ms")
        self.assertFalse(by_id["nvme/disk_restart/64m-files/drop_ms"]["higher_is_better"])

    def test_one_row_restart_and_empty_drop_ms(self) -> None:
        csv_text = (
            "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\n"
            "smoke-4m,first,8,4,1,0,,0.400,0\n"
            "smoke-4m,1,8,4,1,4096,,2.345,0\n"
            "smoke-4m,no-log,8,4,1,0,,0.300,1\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "restart.csv"
            csv_path.write_text(csv_text, encoding="utf-8")
            records = run_suite.parse_disk_restart_csv(csv_path, "smoke-4m")

        by_id = {r["id"]: r for r in records}
        self.assertEqual(
            set(by_id),
            {
                "nvme/disk_restart/smoke-4m/build_ms",
                "nvme/disk_restart/smoke-4m/log_replay_ms",
            },
        )
        self.assertEqual(by_id["nvme/disk_restart/smoke-4m/build_ms"]["value"], 2.345)
        self.assertEqual(by_id["nvme/disk_restart/smoke-4m/log_replay_ms"]["value"], 2.345)

    def test_nonzero_gets_after_build_raises(self) -> None:
        csv_text = (
            "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\n"
            "64m-files,1,8192,64,1,4096,1.0,2.0,3\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "restart.csv"
            csv_path.write_text(csv_text, encoding="utf-8")
            with self.assertRaises(RuntimeError):
                run_suite.parse_disk_restart_csv(csv_path, "64m-files")


class TestParseTierWorkloadJson(unittest.TestCase):
    def test_emits_primary_and_p99_companion_with_cpu_seconds(self) -> None:
        payload = [
            {
                "case": "warm_ram_4k_sync",
                "ops": 10000,
                "asked_bytes": 40960000,
                "fetched_bytes": 0,
                "source_gets": 0,
                "elapsed_ms": 2.5,
                "gb_per_s": 16.384,
                "ops_per_s": 4_000_000.0,
                "p50_ns": 180,
                "p99_ns": 420,
                "max_ns": 1200,
                "cpu_seconds": 0.0125,
            },
            {
                "case": "spillover_scan_pass2",
                "ops": 4096,
                "asked_bytes": 4294967296,
                "fetched_bytes": 0,
                "source_gets": 0,
                "elapsed_ms": 250.0,
                "gb_per_s": 17.1799,
                "ops_per_s": 16384.0,
                "p50_ns": 80000,
                "p99_ns": 210000,
                "max_ns": 450000,
                "cpu_seconds": 1.35,
            },
            {
                "case": "network_zero_p99",
                "ops": 100,
                "asked_bytes": 104857600,
                "fetched_bytes": 104857600,
                "source_gets": 100,
                "elapsed_ms": 100.0,
                "gb_per_s": 1.0486,
                "ops_per_s": 1000.0,
                "p50_ns": 0,
                "p99_ns": 0,
                "max_ns": 0,
                "cpu_seconds": None,
            },
        ]
        with tempfile.TemporaryDirectory() as tmp:
            json_path = Path(tmp) / "tier_workload.json"
            json_path.write_text(json.dumps(payload), encoding="utf-8")
            records = run_suite.parse_tier_workload_json(json_path)

        by_id = {r["id"]: r for r in records}
        self.assertEqual(
            set(by_id),
            {
                "workloads/warm_ram_4k_sync/p50_ns",
                "workloads/warm_ram_4k_sync/p99_ns",
                "workloads/spillover_scan_pass2/gb_per_s",
                "workloads/spillover_scan_pass2/p99_ns",
                "workloads/network_zero_p99/gb_per_s",
            },
        )
        self.assertEqual(by_id["workloads/warm_ram_4k_sync/p50_ns"]["value"], 180.0)
        self.assertEqual(by_id["workloads/warm_ram_4k_sync/p50_ns"]["details"]["cpu_seconds"], 0.0125)
        self.assertEqual(by_id["workloads/warm_ram_4k_sync/p99_ns"]["value"], 420.0)
        self.assertEqual(by_id["workloads/warm_ram_4k_sync/p99_ns"]["unit"], "ns")
        self.assertFalse(by_id["workloads/warm_ram_4k_sync/p99_ns"]["higher_is_better"])
        self.assertEqual(by_id["workloads/spillover_scan_pass2/gb_per_s"]["details"]["cpu_seconds"], 1.35)
        self.assertEqual(by_id["workloads/spillover_scan_pass2/p99_ns"]["value"], 210000.0)
        self.assertNotIn("cpu_seconds", by_id["workloads/network_zero_p99/gb_per_s"]["details"])

        md = run_suite.render_summary_markdown(
            make_results_payload("abcdef1234", records)["system"], records, 5.0
        )
        self.assertIn("p50 80.00 µs", md)
        self.assertIn("cpu 1.35s", md)
        self.assertIn("tier_workload::warm_ram_4k_sync (p99)", md)

    def test_parses_compaction_path_churn_as_gated_throughput_and_rejects_empty(self) -> None:
        payload = [
            {
                "case": "compaction_path_churn",
                "ops": 128,
                "asked_bytes": 134217728,
                "fetched_bytes": 134217728,
                "source_gets": 128,
                "elapsed_ms": 85.0,
                "gb_per_s": 1.579,
                "ops_per_s": 1505.88,
                "p50_ns": 3200000,
                "p99_ns": 7800000,
                "max_ns": 12000000,
                "cpu_seconds": 0.42,
            }
        ]
        with tempfile.TemporaryDirectory() as tmp:
            json_path = Path(tmp) / "tier_workload.json"
            json_path.write_text(json.dumps(payload), encoding="utf-8")
            records = run_suite.parse_tier_workload_json(json_path)

            empty_path = Path(tmp) / "empty.json"
            empty_path.write_text("[]", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "produced no rows"):
                run_suite.parse_tier_workload_json(empty_path)

        by_id = {r["id"]: r for r in records}
        self.assertEqual(
            set(by_id),
            {
                "workloads/compaction_path_churn/gb_per_s",
                "workloads/compaction_path_churn/p99_ns",
            },
        )
        primary = by_id["workloads/compaction_path_churn/gb_per_s"]
        self.assertFalse(run_suite.is_informational_record(primary))
        self.assertTrue(primary["higher_is_better"])
        self.assertEqual(primary["value"], 1.579)
        self.assertEqual(primary["details"]["p50_ns"], 3200000)
        self.assertEqual(primary["details"]["p99_ns"], 7800000)
        self.assertTrue(
            run_suite.is_informational_record(by_id["workloads/compaction_path_churn/p99_ns"])
        )


class TestCmdCompare(unittest.TestCase):
    def _run_compare(
        self,
        base_records: list[dict[str, Any]],
        head_records: list[dict[str, Any]],
        *,
        fail_on_regression: bool = False,
        threshold: float = 10.0,
        min_abs_delta_ns: float | None = None,
        min_abs_delta_ms: float | None = None,
    ) -> tuple[int, dict[str, Any], str]:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            base_path = tmp_path / "base.json"
            head_path = tmp_path / "head.json"
            out_md = tmp_path / "comparison.md"
            out_json = tmp_path / "comparison.json"
            base_path.write_text(
                json.dumps(make_results_payload("1111111111", base_records)),
                encoding="utf-8",
            )
            head_path.write_text(
                json.dumps(make_results_payload("2222222222", head_records)),
                encoding="utf-8",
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
                "--regression-threshold",
                str(threshold),
            ]
            if min_abs_delta_ns is not None:
                argv += ["--min-abs-delta-ns", str(min_abs_delta_ns)]
            if min_abs_delta_ms is not None:
                argv += ["--min-abs-delta-ms", str(min_abs_delta_ms)]
            if fail_on_regression:
                argv.append("--fail-on-regression")
            args = run_suite.build_parser().parse_args(argv)
            rc = run_suite.cmd_compare(args)
            return rc, json.loads(out_json.read_text(encoding="utf-8")), out_md.read_text(encoding="utf-8")

    def test_fail_on_regression_returns_one_and_writes_outputs(self) -> None:
        base = [
            {
                "id": "nvme/cold_reads/t4/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4 (throughput)",
                "metric": "gb_per_s",
                "value": 10.0,
                "unit": "GB/s",
                "higher_is_better": True,
            }
        ]
        head = [dict(base[0], value=8.5)]  # -15% regression
        rc_fail, summary_fail, md_fail = self._run_compare(base, head, fail_on_regression=True)
        self.assertEqual(rc_fail, 1)
        self.assertEqual(summary_fail["regressions"], 1)
        self.assertIn("🔴", md_fail)

        # Without --fail-on-regression, exit code remains 0.
        rc_default, summary_default, _ = self._run_compare(base, head, fail_on_regression=False)
        self.assertEqual(rc_default, 0)
        self.assertEqual(summary_default["regressions"], 1)

    def test_fail_on_regression_returns_zero_when_clean(self) -> None:
        base = [
            {
                "id": "nvme/cold_reads/t4/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4 (throughput)",
                "metric": "gb_per_s",
                "value": 10.0,
                "unit": "GB/s",
                "higher_is_better": True,
            }
        ]
        head = [dict(base[0], value=11.5)]  # +15% improvement
        rc, summary, md = self._run_compare(base, head, fail_on_regression=True)
        self.assertEqual(rc, 0)
        self.assertEqual(summary["regressions"], 0)
        self.assertEqual(summary["improvements"], 1)
        self.assertIn("🟢", md)

    def test_min_abs_delta_ns_suppresses_sub_floor_jitter_but_flags_real_regressions(self) -> None:
        self.assertEqual(run_suite.DEFAULT_MIN_ABS_DELTA_NS, 5.0)
        self.assertEqual(run_suite.DEFAULT_MIN_ABS_DELTA_MS, 0.25)
        base = [
            {
                "id": "micro/cache_paths/try_read_memory_miss",
                "suite": "micro",
                "name": "cache_paths::try_read_memory_miss",
                "metric": "median_ns",
                "value": 28.32,
                "unit": "ns",
                "higher_is_better": False,
            },
            {
                "id": "micro/cache_paths/real_regression",
                "suite": "micro",
                "name": "cache_paths::real_regression",
                "metric": "median_ns",
                "value": 28.32,
                "unit": "ns",
                "higher_is_better": False,
            },
            {
                "id": "nvme/disk_restart/64m-churn/build_ms",
                "suite": "nvme",
                "name": "disk_restart::64m-churn (rebuild)",
                "metric": "build_ms",
                "value": 1.22,
                "unit": "ms",
                "higher_is_better": False,
            },
        ]
        # Case 1: sub-floor shifts (+3.68 ns < 5.0 ns and +0.20 ms < 0.25 ms, both > 10%) -> neutral.
        head_clean = [
            dict(base[0], value=32.0),
            dict(base[1], value=30.0),
            dict(base[2], value=1.42),
        ]
        rc_clean, summary_clean, _ = self._run_compare(base, head_clean, fail_on_regression=True)
        self.assertEqual(rc_clean, 0)
        self.assertEqual(summary_clean["regressions"], 0)
        self.assertEqual(summary_clean["min_abs_delta_ns"], 5.0)
        self.assertEqual(summary_clean["min_abs_delta_ms"], 0.25)
        statuses = {c["id"]: c["status"] for c in summary_clean["comparisons"]}
        self.assertEqual(statuses["micro/cache_paths/try_read_memory_miss"], "neutral")
        self.assertEqual(statuses["nvme/disk_restart/64m-churn/build_ms"], "neutral")

        # Case 2: real regressions above the tightened 5.0 ns / 0.25 ms floors -> both flagged.
        head_reg = [
            dict(base[0], value=32.0),
            dict(base[1], value=33.5),  # +5.18 ns (+18.3% >= 10% and >= 5.0 ns)
            dict(base[2], value=1.50),  # +0.28 ms (+23.0% >= 10% and >= 0.25 ms)
        ]
        rc_reg, summary_reg, _ = self._run_compare(base, head_reg, fail_on_regression=True)
        self.assertEqual(rc_reg, 1)
        self.assertEqual(summary_reg["regressions"], 2)
        statuses = {c["id"]: c["status"] for c in summary_reg["comparisons"]}
        self.assertEqual(statuses["micro/cache_paths/try_read_memory_miss"], "neutral")
        self.assertEqual(statuses["micro/cache_paths/real_regression"], "regression")
        self.assertEqual(statuses["nvme/disk_restart/64m-churn/build_ms"], "regression")

        # Case 3: custom --min-abs-delta-ns 0.0 and --min-abs-delta-ms 0.0 flags both sub-floor shifts.
        rc_zero, summary_zero, _ = self._run_compare(
            base,
            head_clean,
            fail_on_regression=True,
            min_abs_delta_ns=0.0,
            min_abs_delta_ms=0.0,
        )
        self.assertEqual(rc_zero, 1)
        self.assertEqual(summary_zero["regressions"], 2)

    def test_new_striped_records_pass_against_legacy_base_and_gate_when_paired(
        self,
    ) -> None:
        base_single = [
            {
                "id": "nvme/cold_reads/t4/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4 (throughput)",
                "metric": "gb_per_s",
                "value": 18.8,
                "unit": "GB/s",
                "higher_is_better": True,
            }
        ]
        new_records = [
            {
                "id": "nvme/cold_reads/t4-striped/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4-striped (throughput)",
                "metric": "gb_per_s",
                "value": 19.2,
                "unit": "GB/s",
                "higher_is_better": True,
            },
            {
                "id": "nvme/cold_reads/t4-striped/p99_us",
                "suite": "nvme",
                "name": "cold_reads::t4-striped (p99)",
                "metric": "p99_us",
                "value": 8900.0,
                "unit": "us",
                "higher_is_better": False,
            },
        ]
        # Pre-PR base lacks t4-striped: head treats it cleanly as new.
        rc_new, summary_new, md_new = self._run_compare(
            base_single, base_single + new_records, fail_on_regression=True
        )
        self.assertEqual(rc_new, 0)
        self.assertEqual(summary_new["regressions"], 0)
        self.assertEqual(summary_new["missing"], 0)
        self.assertEqual(summary_new["new"], 2)
        by_id_new = {c["id"]: c for c in summary_new["comparisons"]}
        self.assertEqual(by_id_new["nvme/cold_reads/t4-striped/throughput"]["status"], "new")
        self.assertTrue(by_id_new["nvme/cold_reads/t4-striped/throughput"]["gated"])
        self.assertFalse(by_id_new["nvme/cold_reads/t4-striped/p99_us"]["gated"])
        self.assertIn("🆕", md_new)

        # Once present on both base and head, throughput regressions fail the gate while p99 stays info.
        paired_base = base_single + new_records
        paired_head = [
            base_single[0],
            dict(new_records[0], value=16.5),  # -14.1% regression
            dict(new_records[1], value=14000.0),  # +57.3% p99 -> informational
        ]
        rc_reg, summary_reg, _ = self._run_compare(
            paired_base, paired_head, fail_on_regression=True
        )
        self.assertEqual(rc_reg, 1)
        self.assertEqual(summary_reg["regressions"], 1)
        by_id_reg = {c["id"]: c for c in summary_reg["comparisons"]}
        self.assertEqual(by_id_reg["nvme/cold_reads/t4-striped/throughput"]["status"], "regression")
        self.assertEqual(by_id_reg["nvme/cold_reads/t4-striped/p99_us"]["status"], "info")

    def test_new_compaction_records_pass_against_legacy_base_and_gate_when_paired(
        self,
    ) -> None:
        base_records = [
            {
                "id": "workloads/cold_spillover_scan/gb_per_s",
                "suite": "workloads",
                "name": "tier_workload::cold_spillover_scan (throughput)",
                "metric": "gb_per_s",
                "value": 6.4,
                "unit": "GB/s",
                "higher_is_better": True,
            }
        ]
        compaction_records = [
            {
                "id": "workloads/compaction_path_churn/gb_per_s",
                "suite": "workloads",
                "name": "tier_workload::compaction_path_churn (throughput)",
                "metric": "gb_per_s",
                "value": 3.5,
                "unit": "GB/s",
                "higher_is_better": True,
            },
            {
                "id": "workloads/compaction_path_churn/p99_ns",
                "suite": "workloads",
                "name": "tier_workload::compaction_path_churn (p99)",
                "metric": "p99_ns",
                "value": 7_800_000.0,
                "unit": "ns",
                "higher_is_better": False,
            },
        ]
        # Pre-PR base lacks compaction_path_churn: head treats it cleanly as new.
        rc_new, summary_new, md_new = self._run_compare(
            base_records, base_records + compaction_records, fail_on_regression=True
        )
        self.assertEqual(rc_new, 0)
        self.assertEqual(summary_new["regressions"], 0)
        self.assertEqual(summary_new["missing"], 0)
        self.assertEqual(summary_new["new"], 2)
        by_id_new = {c["id"]: c for c in summary_new["comparisons"]}
        self.assertEqual(by_id_new["workloads/compaction_path_churn/gb_per_s"]["status"], "new")
        self.assertTrue(by_id_new["workloads/compaction_path_churn/gb_per_s"]["gated"])
        self.assertFalse(by_id_new["workloads/compaction_path_churn/p99_ns"]["gated"])
        self.assertIn("🆕", md_new)

        # Once present on both base and head, throughput regression fails gate while p99 stays info.
        paired_base = base_records + compaction_records
        paired_head = [
            base_records[0],
            dict(compaction_records[0], value=3.0),  # -14.3% regression
            dict(compaction_records[1], value=12_000_000.0),  # +53.8% p99 -> informational
        ]
        rc_reg, summary_reg, _ = self._run_compare(
            paired_base, paired_head, fail_on_regression=True
        )
        self.assertEqual(rc_reg, 1)
        self.assertEqual(summary_reg["regressions"], 1)
        by_id_reg = {c["id"]: c for c in summary_reg["comparisons"]}
        self.assertEqual(
            by_id_reg["workloads/compaction_path_churn/gb_per_s"]["status"], "regression"
        )
        self.assertEqual(by_id_reg["workloads/compaction_path_churn/p99_ns"]["status"], "info")

    def test_missing_benchmark_is_reported_and_fails_gate(self) -> None:
        base = [
            {
                "id": "nvme/cold_reads/t4/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4 (throughput)",
                "metric": "gb_per_s",
                "value": 10.0,
                "unit": "GB/s",
                "higher_is_better": True,
            },
            {
                "id": "micro/cache_paths/warm_ram_read/4096",
                "suite": "micro",
                "name": "cache_paths::warm_ram_read/4096",
                "metric": "median_ns",
                "value": 180.0,
                "unit": "ns",
                "higher_is_better": False,
            },
        ]
        # Head drops warm_ram_read/4096 while cold_reads is unchanged.
        head = [dict(base[0], value=10.0)]
        rc_fail, summary_fail, md_fail = self._run_compare(base, head, fail_on_regression=True)
        self.assertEqual(rc_fail, 1)
        self.assertEqual(summary_fail["regressions"], 0)
        self.assertEqual(summary_fail["missing"], 1)
        self.assertEqual(summary_fail["compared"], 1)
        by_id = {c["id"]: c for c in summary_fail["comparisons"]}
        self.assertEqual(by_id["micro/cache_paths/warm_ram_read/4096"]["status"], "missing")
        self.assertIsNone(by_id["micro/cache_paths/warm_ram_read/4096"]["head"])
        self.assertIn("❌", md_fail)
        self.assertIn("1 missing benchmark(s)", md_fail)

        # Without --fail-on-regression, exit code remains 0 while still reporting missing.
        rc_no_gate, summary_no_gate, _ = self._run_compare(base, head, fail_on_regression=False)
        self.assertEqual(rc_no_gate, 0)
        self.assertEqual(summary_no_gate["missing"], 1)

    def test_rejects_nonfinite_or_negative_thresholds(self) -> None:
        sample = [
            {
                "id": "nvme/cold_reads/t4/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4 (throughput)",
                "metric": "gb_per_s",
                "value": 10.0,
                "unit": "GB/s",
                "higher_is_better": True,
            }
        ]
        for bad in (float("nan"), float("inf"), -1.0):
            with self.assertRaises(ValueError):
                self._run_compare(sample, sample, threshold=bad)
            with self.assertRaises(ValueError):
                self._run_compare(sample, sample, min_abs_delta_ns=bad)
            with self.assertRaises(ValueError):
                self._run_compare(sample, sample, min_abs_delta_ms=bad)

    def test_zero_threshold_treats_equal_results_as_neutral_in_both_directions(self) -> None:
        records = [
            {
                "id": "nvme/cold_reads/t4/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4 (throughput)",
                "metric": "gb_per_s",
                "value": 10.0,
                "unit": "GB/s",
                "higher_is_better": True,
            },
            {
                "id": "micro/cache_paths/warm_ram_read/4096",
                "suite": "micro",
                "name": "cache_paths::warm_ram_read/4096",
                "metric": "median_ns",
                "value": 200.0,
                "unit": "ns",
                "higher_is_better": False,
            },
        ]
        rc, summary, _ = self._run_compare(
            records,
            [dict(r) for r in records],
            fail_on_regression=True,
            threshold=0.0,
            min_abs_delta_ns=0.0,
        )
        self.assertEqual(rc, 0)
        self.assertEqual(summary["regressions"], 0)
        self.assertEqual(summary["improvements"], 0)
        for comp in summary["comparisons"]:
            self.assertEqual(comp["status"], "neutral")

    def test_informational_tail_and_drop_metrics_do_not_fail_gate(self) -> None:
        base = [
            {
                "id": "nvme/cold_reads/t4/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4 (throughput)",
                "metric": "gb_per_s",
                "value": 18.0,
                "unit": "GB/s",
                "higher_is_better": True,
            },
            {
                "id": "nvme/cold_reads/t4/p99_us",
                "suite": "nvme",
                "name": "cold_reads::t4 (p99)",
                "metric": "p99_us",
                "value": 9940.0,
                "unit": "us",
                "higher_is_better": False,
            },
            {
                "id": "workloads/warm_try_read_memory_contended_4k/p99_ns",
                "suite": "workloads",
                "name": "tier_workload::warm_try_read_memory_contended_4k (p99)",
                # Omit "metric" to verify ID-suffix fallback for older JSON payloads.
                "value": 4610.0,
                "unit": "ns",
                "higher_is_better": False,
            },
            {
                "id": "nvme/disk_restart/64m-files/drop_ms",
                "suite": "nvme",
                "name": "disk_restart::64m-files (drop)",
                "metric": "drop_ms",
                "value": 3.6,
                "unit": "ms",
                "higher_is_better": False,
            },
        ]
        head = [
            dict(base[0], value=18.2),
            dict(base[1], value=12050.0),  # +21.2% tail jump -> informational only
            dict(base[2], value=6950.0),  # +50.8% tail jump -> informational only
            dict(base[3], value=1.5),  # -58.3% drop swing -> informational only
        ]
        rc, summary, md = self._run_compare(base, head, fail_on_regression=True)
        self.assertEqual(rc, 0)
        self.assertEqual(summary["regressions"], 0)
        self.assertEqual(summary["improvements"], 0)
        self.assertEqual(summary["compared"], 4)
        self.assertEqual(summary["gated_compared"], 1)
        self.assertEqual(summary["informational"], 3)
        by_id = {c["id"]: c for c in summary["comparisons"]}
        self.assertTrue(by_id["nvme/cold_reads/t4/throughput"]["gated"])
        self.assertEqual(by_id["nvme/cold_reads/t4/throughput"]["status"], "neutral")
        for info_id in (
            "nvme/cold_reads/t4/p99_us",
            "workloads/warm_try_read_memory_contended_4k/p99_ns",
            "nvme/disk_restart/64m-files/drop_ms",
        ):
            self.assertFalse(by_id[info_id]["gated"])
            self.assertEqual(by_id[info_id]["status"], "info")
        self.assertIn("1 gated, 3 informational", md)
        self.assertIn("ℹ️", md)
        self.assertNotIn("🔴", md)

        # Informational-only comparison does not claim gated pass.
        rc_info_only, summary_info_only, md_info_only = self._run_compare(
            [base[1]], [head[1]], fail_on_regression=True
        )
        self.assertEqual(rc_info_only, 0)
        self.assertEqual(summary_info_only["gated_compared"], 0)
        self.assertEqual(summary_info_only["informational"], 1)
        self.assertIn("No gated benchmarks compared", md_info_only)

        # Missing informational metric still fails --fail-on-regression (catches broken parsers).
        rc_missing, summary_missing, _ = self._run_compare(
            base[:2], [head[0]], fail_on_regression=True
        )
        self.assertEqual(rc_missing, 1)
        self.assertEqual(summary_missing["missing"], 1)
        missing_by_id = {c["id"]: c for c in summary_missing["comparisons"]}
        self.assertFalse(missing_by_id["nvme/cold_reads/t4/p99_us"]["gated"])
        self.assertEqual(missing_by_id["nvme/cold_reads/t4/p99_us"]["status"], "missing")

        # Explicit non-informational "metric" must not be overridden by a colliding ID suffix.
        colliding_base = [
            {
                "id": "micro/custom/p99_ns",
                "suite": "micro",
                "name": "custom::p99_ns",
                "metric": "median_ns",
                "value": 200.0,
                "unit": "ns",
                "higher_is_better": False,
            }
        ]
        colliding_head = [dict(colliding_base[0], value=400.0)]
        rc_colliding, summary_colliding, _ = self._run_compare(
            colliding_base, colliding_head, fail_on_regression=True
        )
        self.assertEqual(rc_colliding, 1)
        self.assertEqual(summary_colliding["regressions"], 1)
        self.assertTrue(summary_colliding["comparisons"][0]["gated"])
        self.assertEqual(summary_colliding["comparisons"][0]["status"], "regression")

    def test_compare_aligns_legacy_median_baseline_to_mean_and_rejects_incompatible_metrics(
        self,
    ) -> None:
        legacy_base = [
            {
                "id": "micro/cache_paths/contended_try_read_memory_hit/4096/t=16",
                "suite": "micro",
                "name": "cache_paths::contended_try_read_memory_hit/4096/t=16",
                "metric": "median_ns",
                "value": 2902.0,
                "unit": "ns",
                "higher_is_better": False,
                "details": {
                    "fastest_ns": 2146.0,
                    "slowest_ns": 2953.0,
                    "mean_ns": 2875.0,
                    "samples": 112,
                    "iters": 28672,
                },
            }
        ]
        head_mean = [
            {
                "id": "micro/cache_paths/contended_try_read_memory_hit/4096/t=16",
                "suite": "micro",
                "name": "cache_paths::contended_try_read_memory_hit/4096/t=16",
                "metric": "mean_ns",
                "value": 3170.0,
                "unit": "ns",
                "higher_is_better": False,
                "details": {
                    "fastest_ns": 2500.0,
                    "slowest_ns": 3900.0,
                    "median_ns": 3100.0,
                    "mean_ns": 3170.0,
                    "samples": 512,
                    "iters": 524288,
                },
            }
        ]
        # Comparing against legacy median 2902.0 would be +9.24% (false pass); aligning to
        # details.mean_ns (2875.0) yields +10.26% and trips the 10% regression gate.
        rc, summary, _ = self._run_compare(legacy_base, head_mean, fail_on_regression=True)
        self.assertEqual(rc, 1)
        self.assertEqual(summary["regressions"], 1)
        comp = summary["comparisons"][0]
        self.assertEqual(comp["base"], 2875.0)
        self.assertEqual(comp["head"], 3170.0)
        self.assertAlmostEqual(comp["delta_pct"], 10.26, places=2)
        self.assertEqual(comp["status"], "regression")

        # Reverse direction (mean_ns base with details.median_ns vs legacy median_ns head) also aligns.
        rc_rev, summary_rev, _ = self._run_compare(head_mean, legacy_base, fail_on_regression=True)
        self.assertEqual(rc_rev, 0)
        comp_rev = summary_rev["comparisons"][0]
        self.assertEqual(comp_rev["base"], 3100.0)
        self.assertEqual(comp_rev["head"], 2902.0)

        # Fallback to head.details[base_metric] when base lacks details[head_metric].
        head_without_median = [dict(head_mean[0], details={"fastest_ns": 2500.0})]
        rc_fb, summary_fb, _ = self._run_compare(
            head_without_median, legacy_base, fail_on_regression=True
        )
        self.assertEqual(rc_fb, 0)
        comp_fb = summary_fb["comparisons"][0]
        self.assertEqual(comp_fb["base"], 3170.0)
        self.assertEqual(comp_fb["head"], 2875.0)

        # Missing matching statistic in details rejects the incompatible comparison.
        legacy_without_mean = [dict(legacy_base[0], details={"fastest_ns": 2146.0})]
        with self.assertRaisesRegex(ValueError, "incompatible metrics"):
            self._run_compare(legacy_without_mean, head_without_median, fail_on_regression=True)

        # Non-median/mean metric mismatch (even with overlapping details keys) is rejected.
        mismatched_base = [
            {
                "id": "workloads/case/metric",
                "suite": "workloads",
                "name": "tier_workload::case",
                "metric": "p50_ns",
                "value": 1000.0,
                "unit": "ns",
                "higher_is_better": False,
                "details": {"mean_ns": 1050.0},
            }
        ]
        mismatched_head = [dict(mismatched_base[0], metric="mean_ns", value=1100.0)]
        with self.assertRaisesRegex(ValueError, "incompatible metrics"):
            self._run_compare(mismatched_base, mismatched_head, fail_on_regression=True)


class TestNvmeSuiteRun(unittest.TestCase):
    FAKE_DISK_RESTART_CHURN = f"""\
#!{sys.executable}
import sys
from pathlib import Path

args = sys.argv[1:]
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
log_bytes = 8192 if "--churn" in args else 4096
out.write_text(
    "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\\n"
    f"{{label}},1,8,4,2,{{log_bytes}},1.500,3.250,0\\n",
    encoding="utf-8",
)
"""

    FAKE_COLD_MULTI_DIR = f"""\
#!{sys.executable}
import sys
from pathlib import Path

args = sys.argv[1:]
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
blocks = args[args.index("--blocks") + 1]
dirs = [args[i + 1] for i, a in enumerate(args) if a == "--dir"]
gb_per_s = 12.600 if len(dirs) > 1 else 4.200
out.write_text(
    "cache,label,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p99_us,max_us,misses,wrong,source_gets\\n"
    f"T4,{{label}},1,{{blocks}},4,0.500,{{gb_per_s:.3f}},100.0,250.0,400.0,0,0,0\\n",
    encoding="utf-8",
)
"""

    def test_cmd_run_nvme_multi_dir_binary_runs_both_single_striped_and_churn(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bin_dir = tmp_path / "bins"
            bin_dir.mkdir()
            write_executable(bin_dir / "cold_reads", self.FAKE_COLD_MULTI_DIR)
            write_executable(bin_dir / "disk_restart", self.FAKE_DISK_RESTART_CHURN)
            nvme0, nvme1 = tmp_path / "nvme0", tmp_path / "nvme1"
            out_dir = tmp_path / "out"

            args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bin_dir),
                    "--nvme-dirs",
                    f"{nvme0}:{nvme1}",
                    "--out-dir",
                    str(out_dir),
                    "--suite",
                    "nvme",
                    "--keep-page-cache",
                    "--commit",
                    "deadbeef00",
                ]
            )
            with mock.patch.object(
                run_suite, "wrap_command", side_effect=lambda cmd, _cpus: list(cmd)
            ):
                self.assertEqual(run_suite.cmd_run(args), 0)
            payload = json.loads((out_dir / "results.json").read_text(encoding="utf-8"))
            by_id = {r["id"]: r for r in payload["results"]}
            self.assertIn("nvme/cold_reads/t4/throughput", by_id)
            self.assertIn("nvme/cold_reads/t4-striped/throughput", by_id)
            self.assertIn("nvme/cold_reads/t4-striped/p99_us", by_id)
            self.assertIn("nvme/disk_restart/64m-churn/log_replay_ms", by_id)
            self.assertEqual(
                by_id["nvme/disk_restart/64m-churn/log_replay_ms"]["details"]["log_bytes"],
                8192,
            )
            self.assertEqual(by_id["nvme/cold_reads/t4/throughput"]["value"], 4.2)
            self.assertEqual(by_id["nvme/cold_reads/t4-striped/throughput"]["value"], 12.6)
            # Non-smoke cold_reads uses 16384 blocks (16 GiB).
            self.assertEqual(by_id["nvme/cold_reads/t4/throughput"]["details"]["blocks"], 16384)
            self.assertEqual(by_id["nvme/cold_reads/t4-striped/throughput"]["details"]["blocks"], 16384)

    def test_resolve_striped_dirs_passthrough_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            a, b = tmp_path / "a", tmp_path / "b"
            self.assertEqual(run_suite.resolve_striped_dirs([a, b]), [a, b])
            with self.assertRaisesRegex(ValueError, "resolve_striped_dirs"):
                run_suite.resolve_striped_dirs([])
            with self.assertRaisesRegex(ValueError, "resolve_striped_dirs"):
                run_suite.resolve_striped_dirs([a], stripe_count=1)

    def test_cmd_run_nvme_single_mount_runs_t4_striped_with_three_stripe_subdirs_and_cleans_up(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bin_dir = tmp_path / "bins"
            bin_dir.mkdir()
            recorded_path = tmp_path / "cold_dirs.json"
            fake_cold = f"""\
#!{sys.executable}
import json, sys
from pathlib import Path

args = sys.argv[1:]
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
blocks = args[args.index("--blocks") + 1]
dirs = [args[i + 1] for i, a in enumerate(args) if a == "--dir"]
rec_file = Path({str(recorded_path)!r})
history = json.loads(rec_file.read_text(encoding="utf-8")) if rec_file.exists() else {{}}
history[label] = dirs
rec_file.write_text(json.dumps(history), encoding="utf-8")
for d in dirs:
    assert Path(d).is_dir(), f"missing dir {{d}}"
    (Path(d) / "t4.cache").write_bytes(b"s" * 4096)
gb_per_s = 18.900 if len(dirs) >= 3 else 18.400
out.write_text(
    "cache,label,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p99_us,max_us,misses,wrong,source_gets\\n"
    f"T4,{{label}},1,{{blocks}},4,0.500,{{gb_per_s:.3f}},100.0,250.0,400.0,0,0,0\\n",
    encoding="utf-8",
)
"""
            write_executable(bin_dir / "cold_reads", fake_cold)
            write_executable(bin_dir / "disk_restart", self.FAKE_DISK_RESTART_CHURN)
            nvme0 = tmp_path / "ephemeral"
            out_dir = tmp_path / "out"

            args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bin_dir),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_dir),
                    "--suite",
                    "nvme",
                    "--nvme-backed",
                    "--keep-page-cache",
                    "--commit",
                    "cafebabe00",
                ]
            )
            with mock.patch.object(
                run_suite, "wrap_command", side_effect=lambda cmd, _cpus: list(cmd)
            ):
                self.assertEqual(run_suite.cmd_run(args), 0)

            history = json.loads(recorded_path.read_text(encoding="utf-8"))
            self.assertEqual(len(history["t4"]), 1)
            striped = [Path(p) for p in history["t4-striped"]]
            self.assertEqual([p.name for p in striped], ["stripe-0", "stripe-1", "stripe-2"])
            self.assertEqual({p.parent.parent for p in striped}, {nvme0})
            # Without --keep-temp-dirs, all stripe subdirs and their parent phase dir are cleaned up.
            self.assertEqual(list(nvme0.iterdir()), [])

            payload = json.loads((out_dir / "results.json").read_text(encoding="utf-8"))
            by_id = {r["id"]: r for r in payload["results"]}
            self.assertEqual(by_id["nvme/cold_reads/t4/throughput"]["value"], 18.4)
            self.assertEqual(by_id["nvme/cold_reads/t4-striped/throughput"]["value"], 18.9)
            self.assertIn("nvme/cold_reads/t4-striped/p99_us", by_id)


class TestWrapCommand(unittest.TestCase):
    def tearDown(self) -> None:
        run_suite.prlimit_flags.cache_clear()

    def test_skips_prlimit_when_container_lacks_cap_sys_resource(self) -> None:
        run_suite.prlimit_flags.cache_clear()
        with (
            mock.patch.object(run_suite.platform, "system", return_value="Linux"),
            mock.patch.object(run_suite.os, "geteuid", return_value=0),
            mock.patch.object(run_suite.shutil, "which", side_effect=lambda b: f"/usr/bin/{b}"),
            mock.patch.object(
                run_suite.resource, "getrlimit", return_value=(1024, 1024)
            ),
            mock.patch.object(
                run_suite.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(["prlimit"], 1),
            ),
        ):
            self.assertEqual(
                run_suite.wrap_command(["/bin/bench"], "0-7"),
                ["taskset", "-c", "0-7", "/bin/bench"],
            )

    def test_adds_memlock_and_nofile_when_probes_succeed(self) -> None:
        run_suite.prlimit_flags.cache_clear()
        with (
            mock.patch.object(run_suite.platform, "system", return_value="Linux"),
            mock.patch.object(run_suite.os, "geteuid", return_value=0),
            mock.patch.object(run_suite.shutil, "which", side_effect=lambda b: f"/usr/bin/{b}"),
            mock.patch.object(
                run_suite.resource, "getrlimit", return_value=(1024, 1048576)
            ),
            mock.patch.object(
                run_suite.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(["prlimit"], 0),
            ),
        ):
            self.assertEqual(
                run_suite.wrap_command(["/bin/bench"], None),
                [
                    "prlimit",
                    "--memlock=unlimited:unlimited",
                    "--nofile=65536:1048576",
                    "/bin/bench",
                ],
            )

    def test_nofile_preserves_higher_limit_and_falls_back_to_hard_limit(self) -> None:
        # Already >= 65536: never lower the existing soft limit.
        run_suite.prlimit_flags.cache_clear()
        with (
            mock.patch.object(run_suite.platform, "system", return_value="Linux"),
            mock.patch.object(run_suite.os, "geteuid", return_value=0),
            mock.patch.object(run_suite.shutil, "which", side_effect=lambda b: f"/usr/bin/{b}"),
            mock.patch.object(
                run_suite.resource, "getrlimit", return_value=(131072, 1048576)
            ),
            mock.patch.object(
                run_suite.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(["prlimit"], 0),
            ),
        ):
            self.assertEqual(
                run_suite.wrap_command(["/bin/bench"], None),
                ["prlimit", "--memlock=unlimited:unlimited", "/bin/bench"],
            )

        # Unprivileged container (root without CAP_SYS_RESOURCE): --memlock and raising hard
        # fail, but raising soft up to existing hard succeeds.
        run_suite.prlimit_flags.cache_clear()

        def selective_probe(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
            rc = 0 if cmd[1] == "--nofile=4096:4096" else 1
            return subprocess.CompletedProcess(cmd, rc)

        with (
            mock.patch.object(run_suite.platform, "system", return_value="Linux"),
            mock.patch.object(run_suite.os, "geteuid", return_value=0),
            mock.patch.object(run_suite.shutil, "which", side_effect=lambda b: f"/usr/bin/{b}"),
            mock.patch.object(
                run_suite.resource, "getrlimit", return_value=(1024, 4096)
            ),
            mock.patch.object(run_suite.subprocess, "run", side_effect=selective_probe),
        ):
            self.assertEqual(
                run_suite.wrap_command(["/bin/bench"], None),
                ["prlimit", "--nofile=4096:4096", "/bin/bench"],
            )


class TestSetupMetalSyntax(unittest.TestCase):
    def test_bash_syntax_is_valid(self) -> None:
        proc = subprocess.run(
            ["bash", "-n", str(SETUP_METAL_PATH)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)


class TestMicroCpuSlicing(unittest.TestCase):
    def test_slice_cpu_list_handles_lists_ranges_strides_and_fallbacks(self) -> None:
        self.assertEqual(
            run_suite.slice_cpu_list(",".join(str(i) for i in range(2, 96)), 16),
            ",".join(str(i) for i in range(2, 18)),
        )
        self.assertEqual(run_suite.slice_cpu_list("2-95", 8), "2,3,4,5,6,7,8,9")
        self.assertEqual(run_suite.slice_cpu_list("0-3,8-15", 6), "0,1,2,3,8,9")
        self.assertEqual(run_suite.slice_cpu_list("0-15:2", 4), "0,2,4,6")
        self.assertEqual(run_suite.slice_cpu_list("2,2,3,4,5", 3), "2,3,4")
        # Huge ranges must stop expanding once max_cpus + 1 unique CPUs are found,
        # while still validating subsequent tokens.
        self.assertEqual(run_suite.slice_cpu_list("0-1000000000", 4), "0,1,2,3")
        self.assertEqual(run_suite.slice_cpu_list("0-1000000000,bad", 4), "0-1000000000,bad")
        # Leaves specs already within budget or malformed specs untouched.
        self.assertEqual(run_suite.slice_cpu_list("2,3,4", 16), "2,3,4")
        self.assertEqual(run_suite.slice_cpu_list("10-2", 4), "10-2")
        self.assertEqual(run_suite.slice_cpu_list("bad-spec", 4), "bad-spec")
        self.assertEqual(run_suite.slice_cpu_list("0-8:0", 4), "0-8:0")

    def test_cmd_run_micro_caps_bench_cpus_per_benchmark(self) -> None:
        fake_divan = f"""\
#!{sys.executable}
print("cache_paths  fastest │ slowest │ median │ mean │ samples │ iters")
print("╰─ hit       100 ns  │ 120 ns  │ 105 ns │ 106 ns │ 10 │ 10")
"""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins = tmp_path / "bins"
            bins.mkdir()
            nvme0 = tmp_path / "nvme0"
            nvme0.mkdir()
            out_dir = tmp_path / "out"
            write_executable(bins / "bench-cache_paths", fake_divan)
            write_executable(bins / "bench-shared_reads", fake_divan)

            seen_cpus: dict[str, str | None] = {}
            real_run_cmd = run_suite.run_cmd

            def spy_run_cmd(cmd: list[str], *, bench_cpus: str | None = None, **kw: Any) -> Any:
                seen_cpus[Path(cmd[0]).name] = bench_cpus
                return real_run_cmd(cmd, bench_cpus=None, **kw)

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
                    "micro",
                    "--smoke",
                    "--keep-page-cache",
                    "--bench-cpus",
                    "2-95",
                ]
            )
            with mock.patch.object(run_suite, "run_cmd", side_effect=spy_run_cmd):
                self.assertEqual(run_suite.cmd_run(args), 0)

            self.assertEqual(
                seen_cpus["bench-cache_paths"],
                ",".join(str(i) for i in range(2, 18)),
            )
            self.assertEqual(
                seen_cpus["bench-shared_reads"],
                ",".join(str(i) for i in range(2, 10)),
            )


class TestKeepTempDirs(unittest.TestCase):
    FAKE_TIER_WORKLOAD_KEEP = f"""\
#!{sys.executable}
import json, sys
from pathlib import Path

args = sys.argv[1:]
dirs = [Path(args[i + 1]) for i, a in enumerate(args) if a == "--dir"]
out_json = Path(args[args.index("--out-json") + 1])
cache = dirs[0] / "t4-tail.cache"
cache.write_bytes(b"x" * 4096)
if "--keep-files" not in args:
    cache.unlink()
out_json.write_text(json.dumps([{{
    "case": "cold_tail_default_4k",
    "ops": 8,
    "asked_bytes": 32768,
    "fetched_bytes": 8388608,
    "source_gets": 8,
    "elapsed_ms": 1.0,
    "gb_per_s": 0.03,
    "ops_per_s": 8000.0,
    "p50_ns": 100000,
    "p99_ns": 200000,
    "max_ns": 300000,
}}]), encoding="utf-8")
"""

    FAKE_COLD_WRITES_CACHE = f"""\
#!{sys.executable}
import sys
from pathlib import Path

args = sys.argv[1:]
dirs = [Path(args[i + 1]) for i, a in enumerate(args) if a == "--dir"]
for d in dirs:
    (d / "t4.cache").write_bytes(b"c" * 8192)
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
blocks = args[args.index("--blocks") + 1]
out.write_text(
    "cache,label,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p99_us,max_us,misses,wrong,source_gets\\n"
    f"T4,{{label}},1,{{blocks}},4,0.500,4.200,100.0,250.0,400.0,0,0,0\\n",
    encoding="utf-8",
)
"""

    FAKE_DISK_RESTART_KEEP = f"""\
#!{sys.executable}
import sys
from pathlib import Path

args = sys.argv[1:]
dirs = [Path(args[i + 1]) for i, a in enumerate(args) if a == "--dir"]
cache = dirs[0] / "t4-restart.cache"
cache.write_bytes(b"r" * 4096)
if "--keep-files" not in args:
    cache.unlink()
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
out.write_text(
    "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\\n"
    f"{{label}},1,8,4,1,1024,1.500,3.250,0\\n",
    encoding="utf-8",
)
"""

    def test_keep_temp_dirs_retains_non_empty_cache_files_across_suites(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins = tmp_path / "bins"
            bins.mkdir()
            nvme0 = tmp_path / "nvme0"
            nvme0.mkdir()
            out_dir = tmp_path / "out"
            write_executable(bins / "tier_workload", self.FAKE_TIER_WORKLOAD_KEEP)
            write_executable(bins / "cold_reads", self.FAKE_COLD_WRITES_CACHE)
            write_executable(bins / "disk_restart", self.FAKE_DISK_RESTART_KEEP)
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
                    "all",
                    "--allow-missing",
                    "--smoke",
                    "--keep-temp-dirs",
                ]
            )
            ample_usage = mock.Mock(total=200 << 30, used=10 << 30, free=190 << 30)
            with mock.patch.object(run_suite.shutil, "disk_usage", return_value=ample_usage):
                self.assertEqual(run_suite.cmd_run(args), 0)
            retained_files = {p.name: p.stat().st_size for p in nvme0.rglob("*.cache")}
            self.assertEqual(
                retained_files,
                {"t4-tail.cache": 4096, "t4.cache": 8192, "t4-restart.cache": 4096},
            )

    def test_keep_temp_dirs_rolls_back_all_retained_dirs_on_later_parse_or_mkdtemp_failure(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins = tmp_path / "bins"
            bins.mkdir()
            nvme0 = tmp_path / "nvme0"
            nvme1 = tmp_path / "nvme1"
            nvme0.mkdir()
            nvme1.mkdir()
            out_dir = tmp_path / "out"
            ample_usage = mock.Mock(total=200 << 30, used=10 << 30, free=190 << 30)

            # 1. Low disk space aborts a retention-enabled run and cleans up immediately.
            write_executable(bins / "cold_reads", self.FAKE_COLD_WRITES_CACHE)
            write_executable(bins / "disk_restart", self.FAKE_DISK_RESTART_KEEP)
            args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    f"{nvme0}:{nvme1}",
                    "--out-dir",
                    str(out_dir),
                    "--suite",
                    "nvme",
                    "--smoke",
                    "--keep-temp-dirs",
                ]
            )
            low_usage = mock.Mock(total=100 << 30, used=80 << 30, free=20 << 30)
            with mock.patch.object(run_suite.shutil, "disk_usage", return_value=low_usage):
                with self.assertRaisesRegex(RuntimeError, "100 GiB"):
                    run_suite.cmd_run(args)
            self.assertEqual(list(nvme0.iterdir()), [])
            self.assertEqual(list(nvme1.iterdir()), [])

            # 2. Failure in a later phase (disk_restart) cleans up earlier retained cold_reads dirs.
            write_executable(
                bins / "disk_restart",
                f"#!{sys.executable}\nimport sys\nsys.exit(7)\n",
            )
            with mock.patch.object(run_suite.shutil, "disk_usage", return_value=ample_usage):
                with self.assertRaisesRegex(RuntimeError, "exit 7"):
                    run_suite.cmd_run(args)
            self.assertEqual(list(nvme0.iterdir()), [])
            self.assertEqual(list(nvme1.iterdir()), [])

            # 3. Parse failure after cold_reads exits 0 cleans up its directory.
            write_executable(
                bins / "cold_reads",
                f"""\
#!{sys.executable}
import sys
from pathlib import Path
args = sys.argv[1:]
Path(args[args.index("--out") + 1]).write_text("bad_header\\n", encoding="utf-8")
""",
            )
            with mock.patch.object(run_suite.shutil, "disk_usage", return_value=ample_usage):
                with self.assertRaises(RuntimeError):
                    run_suite.cmd_run(args)
            self.assertEqual(list(nvme0.iterdir()), [])
            self.assertEqual(list(nvme1.iterdir()), [])

            # 4. Partial mkdtemp failure cleans up the first created directory.
            real_mkdtemp = tempfile.mkdtemp
            calls = 0

            def flaky_mkdtemp(*a: Any, **kw: Any) -> str:
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise OSError("simulated ENOSPC on second dir")
                return real_mkdtemp(*a, **kw)

            with mock.patch.object(run_suite.tempfile, "mkdtemp", side_effect=flaky_mkdtemp):
                with self.assertRaisesRegex(OSError, "ENOSPC"):
                    run_suite.make_temp_dirs([str(nvme0), str(nvme1)], "t4-bench-test-")
            self.assertEqual(list(nvme0.iterdir()), [])
            self.assertEqual(list(nvme1.iterdir()), [])

            # 5. Failure during final report write rolls back all retained directories.
            write_executable(bins / "cold_reads", self.FAKE_COLD_WRITES_CACHE)
            write_executable(bins / "disk_restart", self.FAKE_DISK_RESTART_KEEP)
            with (
                mock.patch.object(run_suite.shutil, "disk_usage", return_value=ample_usage),
                mock.patch.object(
                    run_suite,
                    "render_summary_markdown",
                    side_effect=OSError("simulated summary failure"),
                ),
            ):
                with self.assertRaisesRegex(OSError, "simulated summary failure"):
                    run_suite.cmd_run(args)
            self.assertEqual(list(nvme0.iterdir()), [])
            self.assertEqual(list(nvme1.iterdir()), [])

    def test_paired_retention_requires_combined_headroom_and_accepts_workflow_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            base_bins = tmp_path / "base_bins"
            head_bins = tmp_path / "head_bins"
            nvme0 = tmp_path / "nvme0"
            base_bins.mkdir()
            head_bins.mkdir()
            nvme0.mkdir()

            ample = mock.Mock(total=500 << 30, used=10 << 30, free=300 << 30)
            mid = mock.Mock(total=300 << 30, used=120 << 30, free=180 << 30)
            with mock.patch.object(run_suite.shutil, "disk_usage", return_value=ample):
                self.assertTrue(run_suite.can_retain_paired_runs([nvme0]))
            with mock.patch.object(run_suite.shutil, "disk_usage", return_value=mid):
                self.assertFalse(run_suite.can_retain_paired_runs([nvme0]))

            cli_args = run_suite.build_parser().parse_args(
                [
                    "check-paired-retention",
                    "--base-target-dir",
                    str(base_bins),
                    "--head-target-dir",
                    str(head_bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--suite",
                    "all",
                ]
            )
            stdout_buf = io.StringIO()
            with (
                mock.patch.object(run_suite.shutil, "disk_usage", return_value=ample),
                contextlib.redirect_stdout(stdout_buf),
            ):
                self.assertEqual(run_suite.cmd_check_paired_retention(cli_args), 0)
            self.assertEqual(stdout_buf.getvalue().strip(), "true")

    def test_cmd_compare_rejects_unequal_temp_dir_retention_and_mid_run_drop_cleans_up(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins = tmp_path / "bins"
            nvme0 = tmp_path / "nvme0"
            out_dir = tmp_path / "out"
            bins.mkdir()
            nvme0.mkdir()
            write_executable(bins / "cold_reads", self.FAKE_COLD_WRITES_CACHE)
            write_executable(bins / "disk_restart", self.FAKE_DISK_RESTART_KEEP)

            ample = mock.Mock(total=200 << 30, used=10 << 30, free=190 << 30)
            low = mock.Mock(total=200 << 30, used=150 << 30, free=50 << 30)
            # First two disk_usage checks (cold_reads t4 before/after) pass; third (t4-striped) drops.
            # The run must abort rather than continue with partial retention, and clean up all dirs.
            usage_seq = [ample, ample, low]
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
                ]
            )
            with mock.patch.object(run_suite.shutil, "disk_usage", side_effect=usage_seq):
                with self.assertRaisesRegex(RuntimeError, "100 GiB"):
                    run_suite.cmd_run(args)
            self.assertEqual(list(nvme0.iterdir()), [])

            # Without --keep-temp-dirs, results record temp_dirs_retained=False.
            no_keep_args = run_suite.build_parser().parse_args(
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
                ]
            )
            self.assertEqual(run_suite.cmd_run(no_keep_args), 0)
            results = json.loads((out_dir / "results.json").read_text(encoding="utf-8"))
            self.assertFalse(results["system"]["temp_dirs_retained"])

            base_json = tmp_path / "base.json"
            head_json = tmp_path / "head.json"
            base_payload = {
                "system": {
                    "arch": "aarch64",
                    "cpu_count": 96,
                    "cpu_model": "Neoverse-V2",
                    "nvme_backed": True,
                    "commit": "1111111111",
                    "temp_dirs_retained": True,
                },
                "results": [
                    {
                        "id": "cold_reads::t4::gb_per_s",
                        "suite": "nvme",
                        "name": "cold_reads::t4 (throughput)",
                        "metric": "gb_per_s",
                        "value": 18.0,
                        "unit": "GB/s",
                        "higher_is_better": True,
                    }
                ],
            }
            head_payload = json.loads(json.dumps(base_payload))
            head_payload["system"]["commit"] = "2222222222"
            head_payload["system"]["temp_dirs_retained"] = False
            base_json.write_text(json.dumps(base_payload), encoding="utf-8")
            head_json.write_text(json.dumps(head_payload), encoding="utf-8")

            cmp_args = run_suite.build_parser().parse_args(
                [
                    "compare",
                    "--base",
                    str(base_json),
                    "--head",
                    str(head_json),
                    "--out-md",
                    str(tmp_path / "cmp.md"),
                    "--out-json",
                    str(tmp_path / "cmp.json"),
                ]
            )
            with self.assertRaisesRegex(ValueError, "unequal temp-dir retention"):
                run_suite.cmd_compare(cmp_args)

            # Matching retention (or legacy baseline without the key) succeeds.
            head_payload["system"]["temp_dirs_retained"] = True
            head_json.write_text(json.dumps(head_payload), encoding="utf-8")
            self.assertEqual(run_suite.cmd_compare(cmp_args), 0)

            del base_payload["system"]["temp_dirs_retained"]
            base_json.write_text(json.dumps(base_payload), encoding="utf-8")
            self.assertEqual(run_suite.cmd_compare(cmp_args), 0)


class TestPrepareHostMemory(unittest.TestCase):
    def test_skips_non_linux_and_non_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            vm_dir = Path(tmp)
            (vm_dir / "drop_caches").write_text("", encoding="utf-8")
            (vm_dir / "compact_memory").write_text("", encoding="utf-8")
            with (
                mock.patch.object(run_suite.platform, "system", return_value="Darwin"),
                mock.patch.object(run_suite.os, "geteuid", return_value=0, create=True),
                mock.patch.object(run_suite.os, "sync", create=True) as sync_mock,
            ):
                self.assertEqual(run_suite.prepare_host_memory(vm_dir), [])
                sync_mock.assert_not_called()

            with (
                mock.patch.object(run_suite.platform, "system", return_value="Linux"),
                mock.patch.object(run_suite.os, "geteuid", return_value=1000, create=True),
                mock.patch.object(run_suite.os, "sync", create=True) as sync_mock,
            ):
                self.assertEqual(run_suite.prepare_host_memory(vm_dir), [])
                sync_mock.assert_not_called()

    def test_writes_drop_caches_and_compact_memory_as_linux_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            vm_dir = Path(tmp)
            drop = vm_dir / "drop_caches"
            compact = vm_dir / "compact_memory"
            drop.write_text("", encoding="utf-8")
            compact.write_text("", encoding="utf-8")
            with (
                mock.patch.object(run_suite.platform, "system", return_value="Linux"),
                mock.patch.object(run_suite.os, "geteuid", return_value=0, create=True),
                mock.patch.object(run_suite.os, "sync", create=True) as sync_mock,
            ):
                applied = run_suite.prepare_host_memory(vm_dir)
                sync_mock.assert_called_once()
            self.assertEqual(applied, ["drop_caches", "compact_memory"])
            self.assertEqual(drop.read_text(encoding="utf-8"), "3\n")
            self.assertEqual(compact.read_text(encoding="utf-8"), "1\n")

    def test_warns_and_does_not_create_missing_sysctl_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            vm_dir = Path(tmp)
            drop = vm_dir / "drop_caches"
            drop.write_text("", encoding="utf-8")
            compact = vm_dir / "compact_memory"
            stderr_buf = io.StringIO()
            with (
                mock.patch.object(run_suite.platform, "system", return_value="Linux"),
                mock.patch.object(run_suite.os, "geteuid", return_value=0, create=True),
                mock.patch.object(run_suite.os, "sync", create=True),
                contextlib.redirect_stderr(stderr_buf),
            ):
                applied = run_suite.prepare_host_memory(vm_dir)
            self.assertEqual(applied, ["drop_caches"])
            self.assertFalse(compact.exists())
            self.assertIn("compact_memory", stderr_buf.getvalue())

    def test_cmd_run_micro_respects_keep_page_cache(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins = tmp_path / "bins"
            bins.mkdir()
            nvme0 = tmp_path / "nvme0"
            nvme0.mkdir()
            for name in ("bench-cache_paths", "bench-shared_reads"):
                p = bins / name
                p.write_text(
                    f"#!{sys.executable}\n"
                    "print('Timer precision: 30 ns')\n"
                    "print('cache_paths  fastest │ slowest │ median │ mean │ samples │ iters')\n"
                    "print('╰─ warm_ram_read  100 ns │ 120 ns │ 110 ns │ 110 ns │ 2 │ 4')\n",
                    encoding="utf-8",
                )
                p.chmod(0o755)

            for keep_flag, expected_calls in ((False, 2), (True, 0)):
                out_dir = tmp_path / f"out-{keep_flag}"
                argv = [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_dir),
                    "--suite",
                    "micro",
                    "--smoke",
                ]
                if keep_flag:
                    argv.append("--keep-page-cache")
                args = run_suite.build_parser().parse_args(argv)
                with mock.patch.object(
                    run_suite, "prepare_host_memory", return_value=[]
                ) as prep_mock:
                    self.assertEqual(run_suite.cmd_run(args), 0)
                self.assertEqual(prep_mock.call_count, expected_calls)


class TestPreconditionNvme(unittest.TestCase):
    def test_writes_nonzero_files_across_dirs_via_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            d0 = Path(tmp) / "nvme0"
            d1 = Path(tmp) / "nvme1"
            args = run_suite.build_parser().parse_args(
                [
                    "precondition-nvme",
                    "--nvme-dirs",
                    f"{d0}:{d1}",
                    "--total-mib",
                    "3",
                    "--min-free-after-gib",
                    "0",
                ]
            )
            self.assertEqual(run_suite.cmd_precondition_nvme(args), 0)
            for d in (d0, d1):
                data = (d / "precondition.bin").read_bytes()
                # ceil(3 / 2) = 2 MiB per dir.
                self.assertEqual(len(data), 2 << 20)
                self.assertTrue(any(data))

    def test_skips_cleanly_when_shared_filesystem_lacks_combined_headroom(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            d0 = Path(tmp) / "nvme0"
            d1 = Path(tmp) / "nvme1"
            # Two dirs on the same filesystem needing 2 MiB each = 4 MiB + 1 GiB headroom.
            fake_usage = shutil._ntuple_diskusage(
                total=2 << 30, used=1 << 30, free=(1 << 30) + (3 << 20)
            )
            stderr_buf = io.StringIO()
            with (
                mock.patch.object(run_suite.shutil, "disk_usage", return_value=fake_usage),
                contextlib.redirect_stderr(stderr_buf),
            ):
                created = run_suite.precondition_nvme_dirs(
                    [d0, d1], total_mib=3, min_free_after_gib=1
                )
            self.assertEqual(created, [])
            self.assertFalse((d0 / "precondition.bin").exists())
            self.assertFalse((d1 / "precondition.bin").exists())
            self.assertIn("skipping NVMe preconditioning", stderr_buf.getvalue())

    def test_falls_back_when_o_direct_returns_einval_and_cleans_up_on_write_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            d0 = Path(tmp) / "nvme0"
            d1 = Path(tmp) / "nvme1"
            real_open = os.open
            direct_bit = 0x40000
            seen_flags: list[int] = []

            def fake_open(path: Any, flags: int, mode: int = 0o777) -> int:
                seen_flags.append(flags)
                if flags & direct_bit:
                    raise OSError(errno.EINVAL, "O_DIRECT unsupported")
                return real_open(path, flags, mode)

            with (
                mock.patch.object(run_suite.os, "O_DIRECT", direct_bit, create=True),
                mock.patch.object(run_suite.os, "open", side_effect=fake_open),
            ):
                created = run_suite.precondition_nvme_dirs(
                    [d0], total_mib=1, min_free_after_gib=0
                )
            self.assertEqual(created, [d0 / "precondition.bin"])
            self.assertEqual(len(seen_flags), 2)
            self.assertTrue(seen_flags[0] & direct_bit)
            self.assertFalse(seen_flags[1] & direct_bit)
            (d0 / "precondition.bin").unlink()

            # Write-time EINVAL under O_DIRECT (e.g. after an unaligned short write) retries
            # cleanly without O_DIRECT and writes the full file.
            real_write = os.write
            write_fallback_flags: list[int] = []
            direct_fds: set[int] = set()

            def open_accepting_direct(path: Any, flags: int, mode: int = 0o777) -> int:
                write_fallback_flags.append(flags)
                fd = real_open(path, flags & ~direct_bit, mode)
                if flags & direct_bit:
                    direct_fds.add(fd)
                return fd

            def write_failing_on_direct(fd: int, data: Any) -> int:
                if fd in direct_fds:
                    direct_fds.remove(fd)
                    raise OSError(errno.EINVAL, "unaligned O_DIRECT write")
                return real_write(fd, data)

            with (
                mock.patch.object(run_suite.os, "O_DIRECT", direct_bit, create=True),
                mock.patch.object(run_suite.os, "open", side_effect=open_accepting_direct),
                mock.patch.object(run_suite.os, "write", side_effect=write_failing_on_direct),
            ):
                created_wt = run_suite.precondition_nvme_dirs(
                    [d0], total_mib=1, min_free_after_gib=0
                )
            self.assertEqual(created_wt, [d0 / "precondition.bin"])
            self.assertEqual(len(write_fallback_flags), 2)
            self.assertTrue(write_fallback_flags[0] & direct_bit)
            self.assertFalse(write_fallback_flags[1] & direct_bit)
            self.assertEqual((d0 / "precondition.bin").stat().st_size, 1 << 20)
            (d0 / "precondition.bin").unlink()

            # Write failure on second dir cleans up both first and second files and preserves ENOSPC.
            calls = 0

            def failing_write(fd: int, data: Any) -> int:
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise OSError(errno.ENOSPC, "no space left")
                return real_write(fd, data)

            with (
                mock.patch.object(run_suite.os, "write", side_effect=failing_write),
                self.assertRaises(OSError) as ctx,
            ):
                run_suite.precondition_nvme_dirs([d0, d1], total_mib=2, min_free_after_gib=0)
            self.assertEqual(ctx.exception.errno, errno.ENOSPC)
            self.assertFalse((d0 / "precondition.bin").exists())
            self.assertFalse((d1 / "precondition.bin").exists())

            # Failed open on a preexisting file must not delete it while still cleaning earlier dirs.
            d1.mkdir(exist_ok=True)
            preexisting = d1 / "precondition.bin"
            preexisting.write_bytes(b"keep-me")

            def open_refusing_d1(path: Any, flags: int, mode: int = 0o777) -> int:
                if Path(path) == preexisting:
                    raise PermissionError(errno.EACCES, "read-only file", str(path))
                return real_open(path, flags, mode)

            with (
                mock.patch.object(run_suite.os, "open", side_effect=open_refusing_d1),
                self.assertRaises(PermissionError),
            ):
                run_suite.precondition_nvme_dirs([d0, d1], total_mib=2, min_free_after_gib=0)
            self.assertFalse((d0 / "precondition.bin").exists())
            self.assertEqual(preexisting.read_bytes(), b"keep-me")

    def test_rejects_invalid_arguments(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                run_suite.precondition_nvme_dirs([], total_mib=1, min_free_after_gib=0)
            with self.assertRaises(ValueError):
                run_suite.precondition_nvme_dirs([Path(tmp)], total_mib=0, min_free_after_gib=0)
            with self.assertRaises(ValueError):
                run_suite.precondition_nvme_dirs([Path(tmp)], total_mib=1, min_free_after_gib=-1)


class TestCmdBuild(unittest.TestCase):
    def _run_build(self, manifest_text: str, extra_cli: list[str]) -> list[list[str]]:
        with tempfile.TemporaryDirectory() as tmp:
            repo_root = Path(tmp) / "repo"
            out_dir = Path(tmp) / "out"
            bins_src = repo_root / "bench/src/bin"
            bins_src.mkdir(parents=True)
            (bins_src / "tier_workload.rs").write_text("", encoding="utf-8")
            (repo_root / "bench/Cargo.toml").write_text(manifest_text, encoding="utf-8")

            fake_target = Path(tmp) / "target"
            fake_target.mkdir()
            calls: list[list[str]] = []

            def fake_cargo_build(_repo_root: Path, extra_args: list[str]) -> list[dict[str, Any]]:
                calls.append(list(extra_args))
                if "--benches" in extra_args:
                    exe = fake_target / "cache_paths"
                    exe.write_text("#!/bin/sh\n", encoding="utf-8")
                    return [
                        {
                            "target": {"name": "cache_paths", "kind": ["bench"]},
                            "executable": str(exe),
                        }
                    ]
                artifacts = []
                for name in ("cold_reads", "disk_restart", "tier_workload"):
                    exe = fake_target / name
                    exe.write_text("#!/bin/sh\n", encoding="utf-8")
                    artifacts.append(
                        {
                            "target": {"name": name, "kind": ["bin"]},
                            "profile": {"test": False},
                            "executable": str(exe),
                        }
                    )
                return artifacts

            argv = ["build", "--repo-root", str(repo_root), "--out-dir", str(out_dir), *extra_cli]
            args = run_suite.build_parser().parse_args(argv)
            with mock.patch.object(run_suite, "_run_cargo_build_json", side_effect=fake_cargo_build):
                rc = run_suite.cmd_build(args)
            self.assertEqual(rc, 0)
            return calls

    def test_default_build_omits_query_bench_and_competitors_enables_it_when_present(self) -> None:
        with_feature = "[features]\ndefault = [\"mimalloc\"]\nquery-bench = []\n"
        without_feature = "[features]\ndefault = [\"mimalloc\"]\n"

        default_calls = self._run_build(with_feature, [])
        self.assertNotIn("--features", default_calls[0])
        self.assertNotIn("--features", default_calls[1])

        competitor_calls = self._run_build(with_feature, ["--include-competitors"])
        self.assertEqual(competitor_calls[0][:2], ["--features", "query-bench"])
        self.assertNotIn("--features", competitor_calls[1])

        legacy_calls = self._run_build(without_feature, ["--include-competitors"])
        self.assertNotIn("--features", legacy_calls[0])


class TestConfirmationRetry(unittest.TestCase):
    def _sample_records(
        self,
        *,
        micro_val: float = 150.0,
        workload_val: float = 9.13,
        replay_val: float = 1.38,
        cold_val: float = 18.8,
    ) -> list[dict[str, Any]]:
        return [
            {
                "id": "micro/cache_paths/warm_ram_read/4096",
                "suite": "micro",
                "name": "cache_paths::warm_ram_read/4096",
                "metric": "median_ns",
                "value": micro_val,
                "unit": "ns",
                "higher_is_better": False,
            },
            {
                "id": "workloads/spillover_scan_pass1_cold/gb_per_s",
                "suite": "workloads",
                "name": "tier_workload::spillover_scan_pass1_cold (throughput)",
                "metric": "gb_per_s",
                "value": workload_val,
                "unit": "GB/s",
                "higher_is_better": True,
            },
            {
                "id": "nvme/cold_reads/t4/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4 (throughput)",
                "metric": "gb_per_s",
                "value": cold_val,
                "unit": "GB/s",
                "higher_is_better": True,
            },
            {
                "id": "nvme/disk_restart/64m-churn/log_replay_ms",
                "suite": "nvme",
                "name": "disk_restart::64m-churn (log replay)",
                "metric": "log_replay_ms",
                "value": replay_val,
                "unit": "ms",
                "higher_is_better": False,
            },
        ]

    def _make_payload(
        self,
        commit: str,
        records: list[dict[str, Any]],
        *,
        temp_dirs_retained: bool | None = True,
    ) -> dict[str, Any]:
        payload = make_results_payload(commit, records)
        if temp_dirs_retained is not None:
            payload["system"]["temp_dirs_retained"] = temp_dirs_retained
        return payload

    def test_extract_regressed_suites_covers_clean_single_multi_missing_and_malformed(
        self,
    ) -> None:
        # 0 regressions -> empty.
        self.assertEqual(
            run_suite.extract_regressed_suites(
                {"regressions": 0, "missing": 0, "comparisons": []}
            ),
            [],
        )
        # 1 regressed suite.
        one_suite = {
            "regressions": 1,
            "missing": 0,
            "comparisons": [
                {"id": "micro/a", "suite": "micro", "status": "neutral"},
                {"id": "nvme/a", "suite": "nvme", "status": "regression"},
            ],
        }
        self.assertEqual(run_suite.extract_regressed_suites(one_suite), ["nvme"])

        # Multiple regressed suites returned deduplicated in canonical order.
        multi_suite = {
            "regressions": 3,
            "missing": 0,
            "comparisons": [
                {"id": "nvme/a", "suite": "nvme", "status": "regression"},
                {"id": "micro/a", "suite": "micro", "status": "regression"},
                {"id": "nvme/b", "suite": "nvme", "status": "regression"},
                {"id": "workloads/a", "suite": "workloads", "status": "improvement"},
            ],
        }
        self.assertEqual(run_suite.extract_regressed_suites(multi_suite), ["micro", "nvme"])

        # missing > 0 refuses retry even when regressions > 0.
        with_missing = {
            "regressions": 1,
            "missing": 1,
            "comparisons": [
                {"id": "nvme/a", "suite": "nvme", "status": "regression"},
                {"id": "micro/b", "suite": "micro", "status": "missing"},
            ],
        }
        self.assertEqual(run_suite.extract_regressed_suites(with_missing), [])

        # CLI prints space-separated suites or empty output.
        with tempfile.TemporaryDirectory() as tmp:
            cmp_path = Path(tmp) / "comparison.json"
            cmp_path.write_text(json.dumps(multi_suite), encoding="utf-8")
            stdout_buf = io.StringIO()
            args = run_suite.build_parser().parse_args(
                ["regressed-suites", "--comparison", str(cmp_path)]
            )
            with contextlib.redirect_stdout(stdout_buf):
                self.assertEqual(run_suite.cmd_regressed_suites(args), 0)
            self.assertEqual(stdout_buf.getvalue().strip(), "micro nvme")

            cmp_path.write_text(json.dumps(with_missing), encoding="utf-8")
            stdout_buf = io.StringIO()
            with contextlib.redirect_stdout(stdout_buf):
                self.assertEqual(run_suite.cmd_regressed_suites(args), 0)
            self.assertEqual(stdout_buf.getvalue().strip(), "")

        # Malformed payloads raise ValueError.
        for bad in (
            [],
            {"regressions": True, "missing": 0, "comparisons": []},
            {"regressions": 1, "missing": -1, "comparisons": []},
            {"regressions": 1, "missing": 0, "comparisons": "not-a-list"},
            {"regressions": 1, "missing": 0, "comparisons": []},
            {
                "regressions": 1,
                "missing": 0,
                "comparisons": [{"id": "x", "suite": "gpu", "status": "regression"}],
            },
        ):
            with self.assertRaises(ValueError):
                run_suite.extract_regressed_suites(bad)  # type: ignore[arg-type]

    def _run_confirm_cli(
        self,
        tmp_path: Path,
        init_base: dict[str, Any],
        init_head: dict[str, Any],
        retry_base_nvme: dict[str, Any],
        retry_head_nvme: dict[str, Any],
        *,
        init_cmp: dict[str, Any] | None = None,
        retry_base_flag: str | None = None,
        retry_head_flag: str | None = None,
        write_merged: bool = False,
    ) -> tuple[int, Path, Path, Path, Path]:
        if init_cmp is None:
            init_cmp, _ = run_suite.compare_payloads(init_base, init_head)
        files = {
            "init_base": (tmp_path / "base-initial.json", init_base),
            "init_head": (tmp_path / "head-initial.json", init_head),
            "init_cmp": (tmp_path / "comparison-initial.json", init_cmp),
            "retry_base": (tmp_path / "retry-base-nvme.json", retry_base_nvme),
            "retry_head": (tmp_path / "retry-head-nvme.json", retry_head_nvme),
        }
        for path, payload in files.values():
            path.write_text(json.dumps(payload), encoding="utf-8")
        out_base = tmp_path / "base-confirmed.json"
        out_head = tmp_path / "head-confirmed.json"
        out_md = tmp_path / "comparison.md"
        out_json = tmp_path / "comparison.json"
        argv = [
            "confirm-retry",
            "--initial-base",
            str(files["init_base"][0]),
            "--initial-head",
            str(files["init_head"][0]),
            "--initial-comparison",
            str(files["init_cmp"][0]),
            "--retry-base",
            retry_base_flag or f"nvme={files['retry_base'][0]}",
            "--retry-head",
            retry_head_flag or f"nvme={files['retry_head'][0]}",
            "--out-md",
            str(out_md),
            "--out-json",
            str(out_json),
            "--fail-on-regression",
        ]
        if write_merged:
            argv += ["--out-base", str(out_base), "--out-head", str(out_head)]
        args = run_suite.build_parser().parse_args(argv)
        with contextlib.redirect_stdout(io.StringIO()):
            rc = run_suite.cmd_confirm_retry(args)
        return rc, out_md, out_json, out_base, out_head

    def test_confirm_retry_clears_unreproduced_regression_and_preserves_new_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            extra_head_nvme = {
                "id": "nvme/cold_reads/t4-new/throughput",
                "suite": "nvme",
                "name": "cold_reads::t4-new (throughput)",
                "metric": "gb_per_s",
                "value": 19.5,
                "unit": "GB/s",
                "higher_is_better": True,
            }
            init_base = self._make_payload("1111111111", self._sample_records())
            init_head = self._make_payload(
                "2222222222", self._sample_records(replay_val=1.64) + [extra_head_nvme]
            )
            retry_base_nvme = self._make_payload(
                "1111111111",
                [r for r in self._sample_records(cold_val=19.0, replay_val=1.38) if r["suite"] == "nvme"],
            )
            retry_head_nvme = self._make_payload(
                "2222222222",
                [r for r in self._sample_records(cold_val=18.9, replay_val=1.39) if r["suite"] == "nvme"]
                + [extra_head_nvme],
            )
            rc, out_md_p, out_json_p, out_base_p, out_head_p = self._run_confirm_cli(
                tmp_path, init_base, init_head, retry_base_nvme, retry_head_nvme, write_merged=True
            )
            self.assertEqual(rc, 0)

            confirmed = json.loads(out_json_p.read_text(encoding="utf-8"))
            self.assertEqual(confirmed["regressions"], 0)
            self.assertEqual(confirmed["missing"], 0)
            self.assertEqual(confirmed["new"], 1)
            self.assertEqual(confirmed["confirmation_retry"]["retried_suites"], ["nvme"])
            self.assertTrue(confirmed["confirmation_retry"]["cleared"])
            self.assertEqual(
                confirmed["confirmation_retry"]["initial_regressions"][0]["id"],
                "nvme/disk_restart/64m-churn/log_replay_ms",
            )

            base_by_id = {
                r["id"]: r["value"] for r in json.loads(out_base_p.read_text(encoding="utf-8"))["results"]
            }
            head_by_id = {
                r["id"]: r["value"] for r in json.loads(out_head_p.read_text(encoding="utf-8"))["results"]
            }
            self.assertEqual(base_by_id["micro/cache_paths/warm_ram_read/4096"], 150.0)
            self.assertEqual(base_by_id["nvme/cold_reads/t4/throughput"], 19.0)
            self.assertEqual(head_by_id["nvme/disk_restart/64m-churn/log_replay_ms"], 1.39)

            md = out_md_p.read_text(encoding="utf-8")
            self.assertIn("The retry did not reproduce the regression", md)
            self.assertIn("comparison-initial.md", md)

            drift_summary, _ = run_suite.compare_payloads(
                init_base, json.loads(out_head_p.read_text(encoding="utf-8"))
            )
            self.assertEqual(drift_summary["regressions"], 0)
            self.assertEqual(drift_summary["missing"], 0)

    def test_confirm_retry_fails_on_persisted_shifted_dropped_or_nonfinite_results(self) -> None:
        init_base = self._make_payload("1111111111", self._sample_records())
        init_head = self._make_payload("2222222222", self._sample_records(replay_val=1.64))
        nvme_base_full = self._make_payload(
            "1111111111", [r for r in self._sample_records() if r["suite"] == "nvme"]
        )
        nvme_head_clean = self._make_payload(
            "2222222222", [r for r in self._sample_records(replay_val=1.39) if r["suite"] == "nvme"]
        )

        # Persisted and shifted regressions exit 1 with cleared=False.
        for label, head_recs in (
            ("persists", [r for r in self._sample_records(replay_val=1.66) if r["suite"] == "nvme"]),
            (
                "shifted",
                [r for r in self._sample_records(cold_val=15.0, replay_val=1.39) if r["suite"] == "nvme"],
            ),
        ):
            with self.subTest(case=label), tempfile.TemporaryDirectory() as tmp:
                rc, out_md, out_json, _, _ = self._run_confirm_cli(
                    Path(tmp),
                    init_base,
                    init_head,
                    nvme_base_full,
                    self._make_payload("2222222222", head_recs),
                )
                self.assertEqual(rc, 1)
                summary = json.loads(out_json.read_text(encoding="utf-8"))
                self.assertEqual(summary["regressions"], 1)
                self.assertFalse(summary["confirmation_retry"]["cleared"])
                self.assertIn("confirmation **failed**", out_md.read_text(encoding="utf-8"))

        # Dropping a metric on base, head, or both sides must raise ValueError (never false-pass).
        nvme_base_dropped = self._make_payload(
            "1111111111",
            [r for r in self._sample_records() if r["id"] == "nvme/cold_reads/t4/throughput"],
        )
        nvme_head_dropped = self._make_payload(
            "2222222222",
            [r for r in self._sample_records(replay_val=1.39) if r["id"] == "nvme/cold_reads/t4/throughput"],
        )
        for label, r_base, r_head in (
            ("base_drops_regressed", nvme_base_dropped, nvme_head_clean),
            ("head_drops_regressed", nvme_base_full, nvme_head_dropped),
            ("both_drop_regressed", nvme_base_dropped, nvme_head_dropped),
        ):
            with self.subTest(case=label), tempfile.TemporaryDirectory() as tmp:
                with self.assertRaisesRegex(ValueError, "record IDs do not match initial results"):
                    self._run_confirm_cli(Path(tmp), init_base, init_head, r_base, r_head)
                self.assertFalse((Path(tmp) / "comparison.json").exists())

        # Nonfinite (NaN / inf) measurements cannot clear a regression.
        for bad_val in (float("nan"), float("inf")):
            with self.subTest(bad_val=bad_val), tempfile.TemporaryDirectory() as tmp:
                bad_head = self._make_payload(
                    "2222222222",
                    [r for r in self._sample_records(replay_val=bad_val) if r["suite"] == "nvme"],
                )
                with self.assertRaisesRegex(ValueError, "finite number"):
                    self._run_confirm_cli(Path(tmp), init_base, init_head, nvme_base_full, bad_head)
                self.assertFalse((Path(tmp) / "comparison.json").exists())

        # Mid-write failure on out_md leaves out_json absent (no partial verdict marker).
        with tempfile.TemporaryDirectory() as tmp:
            real_atomic = run_suite._atomic_write_text

            def fail_md(path: Path, text: str) -> None:
                if path.name == "comparison.md":
                    raise OSError("simulated disk full")
                real_atomic(path, text)

            with (
                mock.patch.object(run_suite, "_atomic_write_text", side_effect=fail_md),
                self.assertRaisesRegex(OSError, "simulated disk full"),
            ):
                self._run_confirm_cli(
                    Path(tmp), init_base, init_head, nvme_base_full, nvme_head_clean
                )
            self.assertFalse((Path(tmp) / "comparison.json").exists())

    def test_confirm_retry_rejects_mismatched_retention_and_malformed_payloads(self) -> None:
        init_base = self._make_payload("1111111111", self._sample_records(), temp_dirs_retained=True)
        init_head = self._make_payload(
            "2222222222", self._sample_records(replay_val=1.64), temp_dirs_retained=True
        )
        nvme_base_recs = [r for r in self._sample_records() if r["suite"] == "nvme"]
        nvme_head_recs = [r for r in self._sample_records(replay_val=1.39) if r["suite"] == "nvme"]

        for bad_retained in (False, None):
            bad_retry = self._make_payload(
                "2222222222", nvme_head_recs, temp_dirs_retained=bad_retained
            )
            with self.assertRaisesRegex(ValueError, "unequal temp-dir retention"):
                run_suite.merge_suite_results(init_head, {"nvme": bad_retry}, ["nvme"])

        wrong_commit = self._make_payload("1111111111", nvme_head_recs, temp_dirs_retained=True)
        with self.assertRaisesRegex(ValueError, "mismatched commit"):
            run_suite.merge_suite_results(init_head, {"nvme": wrong_commit}, ["nvme"])

        wrong_suite_rec = self._make_payload(
            "2222222222",
            [r for r in self._sample_records() if r["suite"] == "micro"],
            temp_dirs_retained=True,
        )
        with self.assertRaisesRegex(ValueError, "from suite 'micro'"):
            run_suite.merge_suite_results(init_head, {"nvme": wrong_suite_rec}, ["nvme"])

        empty_retry = self._make_payload("2222222222", [], temp_dirs_retained=True)
        with self.assertRaisesRegex(ValueError, "contains no results"):
            run_suite.merge_suite_results(init_head, {"nvme": empty_retry}, ["nvme"])

        dup_retry = self._make_payload(
            "2222222222", [nvme_head_recs[0], nvme_head_recs[0]], temp_dirs_retained=True
        )
        with self.assertRaisesRegex(ValueError, "duplicate record id"):
            run_suite.merge_suite_results(init_head, {"nvme": dup_retry}, ["nvme"])

        nvme_base = self._make_payload("1111111111", nvme_base_recs)
        nvme_head = self._make_payload("2222222222", nvme_head_recs)
        init_cmp, _ = run_suite.compare_payloads(init_base, init_head)
        for label, kwargs, pattern in (
            ("bad_spec", {"retry_base_flag": "no-equals-sign"}, "SUITE=PATH"),
            ("wrong_suite", {"retry_head_flag": "workloads=/tmp/unused.json"}, "do not match initial regressed suites"),
            ("missing_init", {"init_cmp": dict(init_cmp, missing=1)}, "not eligible for confirmation retry"),
        ):
            with self.subTest(case=label), tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                if label == "wrong_suite":
                    dummy = tmp_path / "dummy.json"
                    dummy.write_text(json.dumps(nvme_head), encoding="utf-8")
                    kwargs = {"retry_head_flag": f"workloads={dummy}"}
                with self.assertRaisesRegex(ValueError, pattern):
                    self._run_confirm_cli(tmp_path, init_base, init_head, nvme_base, nvme_head, **kwargs)
                self.assertFalse((tmp_path / "comparison.json").exists())


if __name__ == "__main__":
    unittest.main()
