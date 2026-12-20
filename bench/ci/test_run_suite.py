#!/usr/bin/env python3
"""Unit tests for bench/ci/run-suite.py and bench/ci/setup-metal.sh (stdlib only)."""

from __future__ import annotations

import importlib.util
import json
import os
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
│  │  ├─ t=1                      6.082 µs      │ 6.082 µs      │ 6.082 µs      │ 6.082 µs      │ 1       │ 1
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
        self.assertEqual(
            by_id["micro/cache_paths/contended_try_read_memory_hit/4096/t=16"]["value"],
            833.2,
        )
        self.assertEqual(
            by_id["micro/cache_paths/contended_warm_ram_read/4096/t=16"]["value"],
            2520.0,
        )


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
        self.assertIn("cpu 1.35s", md)
        self.assertIn("tier_workload::warm_ram_4k_sync (p99)", md)


class TestCmdCompare(unittest.TestCase):
    def _run_compare(
        self,
        base_records: list[dict[str, Any]],
        head_records: list[dict[str, Any]],
        *,
        fail_on_regression: bool = False,
        threshold: float = 10.0,
        min_abs_delta_ns: float = 15.0,
        min_abs_delta_ms: float = 0.5,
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
                "--min-abs-delta-ns",
                str(min_abs_delta_ns),
                "--min-abs-delta-ms",
                str(min_abs_delta_ms),
            ]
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
        base = [
            {
                "id": "micro/cache_paths/tiny_jitter",
                "suite": "micro",
                "name": "cache_paths::tiny_jitter",
                "metric": "median_ns",
                "value": 100.0,
                "unit": "ns",
                "higher_is_better": False,
            },
            {
                "id": "micro/cache_paths/real_regression",
                "suite": "micro",
                "name": "cache_paths::real_regression",
                "metric": "median_ns",
                "value": 100.0,
                "unit": "ns",
                "higher_is_better": False,
            },
            {
                "id": "nvme/disk_restart/64m-files/build_ms",
                "suite": "nvme",
                "name": "disk_restart::64m-files (rebuild)",
                "metric": "build_ms",
                "value": 5.0,
                "unit": "ms",
                "higher_is_better": False,
            },
        ]
        # Case 1: tiny_jitter +12% (+12 ns < 15 ns) and sub-0.5ms rebuild jitter (+0.19 ms < 0.5 ms) -> neutral.
        head_clean = [
            dict(base[0], value=112.0),
            dict(base[1], value=105.0),
            dict(base[2], value=1.78),
        ]
        base_with_short_ms = [
            base[0],
            base[1],
            dict(base[2], value=1.59),
        ]
        rc_clean, summary_clean, _ = self._run_compare(
            base_with_short_ms, head_clean, fail_on_regression=True
        )
        self.assertEqual(rc_clean, 0)
        self.assertEqual(summary_clean["regressions"], 0)
        statuses = {c["id"]: c["status"] for c in summary_clean["comparisons"]}
        self.assertEqual(statuses["micro/cache_paths/tiny_jitter"], "neutral")
        self.assertEqual(statuses["nvme/disk_restart/64m-files/build_ms"], "neutral")

        # Case 2: real_regression +15 ns (+15% >= 10% and >= 15 ns) AND ms regression (+1 ms, +20%, not ns) -> both flagged.
        head_reg = [
            dict(base[0], value=112.0),
            dict(base[1], value=115.0),
            dict(base[2], value=6.0),
        ]
        rc_reg, summary_reg, _ = self._run_compare(base, head_reg, fail_on_regression=True)
        self.assertEqual(rc_reg, 1)
        self.assertEqual(summary_reg["regressions"], 2)
        statuses = {c["id"]: c["status"] for c in summary_reg["comparisons"]}
        self.assertEqual(statuses["micro/cache_paths/tiny_jitter"], "neutral")
        self.assertEqual(statuses["micro/cache_paths/real_regression"], "regression")
        self.assertEqual(statuses["nvme/disk_restart/64m-files/build_ms"], "regression")

        # Case 3: custom --min-abs-delta-ns 0.0 and --min-abs-delta-ms 0.0 flags both sub-floor shifts.
        rc_zero, summary_zero, _ = self._run_compare(
            base_with_short_ms,
            head_clean,
            fail_on_regression=True,
            min_abs_delta_ns=0.0,
            min_abs_delta_ms=0.0,
        )
        self.assertEqual(rc_zero, 1)
        self.assertEqual(summary_zero["regressions"], 2)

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


class TestColdReadsMultiDirProbing(unittest.TestCase):
    FAKE_DISK_RESTART_LEGACY = f"""\
#!{sys.executable}
import sys
from pathlib import Path

args = sys.argv[1:]
if "--help" in args:
    print("Usage: disk_restart --dir <DIR> --out <OUT>")
    sys.exit(0)
if "--churn" in args:
    sys.stderr.write("error: unexpected argument '--churn'\\n")
    sys.exit(2)
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
out.write_text(
    "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\\n"
    f"{{label}},1,8,4,2,4096,1.500,3.250,0\\n",
    encoding="utf-8",
)
"""

    FAKE_DISK_RESTART_CHURN = f"""\
#!{sys.executable}
import sys
from pathlib import Path

args = sys.argv[1:]
if "--help" in args:
    print("Usage: disk_restart --dir <DIR> --churn --out <OUT>")
    sys.exit(0)
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
log_bytes = 8192 if "--churn" in args else 4096
out.write_text(
    "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\\n"
    f"{{label}},1,8,4,2,{{log_bytes}},1.500,3.250,0\\n",
    encoding="utf-8",
)
"""

    FAKE_COLD_SINGLE_DIR = f"""\
#!{sys.executable}
import sys
from pathlib import Path

args = sys.argv[1:]
if args.count("--dir") > 1:
    sys.stderr.write("error: the argument '--dir <DIR>' cannot be used multiple times\\n")
    sys.exit(2)
if "--cache" in args and args[args.index("--cache") + 1] == "__t4_probe_invalid__":
    sys.stderr.write("error: invalid value '__t4_probe_invalid__' for '--cache <CACHE>'\\n")
    sys.exit(2)
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
blocks = args[args.index("--blocks") + 1]
out.write_text(
    "cache,label,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p99_us,max_us,misses,wrong,source_gets\\n"
    f"T4,{{label}},1,{{blocks}},4,0.500,4.200,100.0,250.0,400.0,0,0,0\\n",
    encoding="utf-8",
)
"""

    FAKE_COLD_MULTI_DIR = f"""\
#!{sys.executable}
import sys
from pathlib import Path

args = sys.argv[1:]
if "--cache" in args and args[args.index("--cache") + 1] == "__t4_probe_invalid__":
    sys.stderr.write("error: invalid value '__t4_probe_invalid__' for '--cache <CACHE>'\\n")
    sys.exit(2)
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

    def test_supports_multi_dir_and_churn_detection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            single = write_executable(tmp_path / "cold_single", self.FAKE_COLD_SINGLE_DIR)
            multi = write_executable(tmp_path / "cold_multi", self.FAKE_COLD_MULTI_DIR)
            legacy_restart = write_executable(
                tmp_path / "restart_legacy", self.FAKE_DISK_RESTART_LEGACY
            )
            churn_blocks_only = write_executable(
                tmp_path / "restart_churn_blocks_only",
                f"#!{sys.executable}\nprint('Usage: disk_restart --churn-blocks <N>')\n",
            )
            churn_restart = write_executable(
                tmp_path / "restart_churn", self.FAKE_DISK_RESTART_CHURN
            )
            self.assertFalse(run_suite.supports_multi_dir(single))
            self.assertTrue(run_suite.supports_multi_dir(multi))
            self.assertFalse(run_suite.supports_churn_flag(legacy_restart))
            self.assertFalse(run_suite.supports_churn_flag(churn_blocks_only))
            self.assertTrue(run_suite.supports_churn_flag(churn_restart))

    def test_cmd_run_nvme_single_dir_binary_skips_striped_and_churn_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bin_dir = tmp_path / "bins"
            bin_dir.mkdir()
            write_executable(bin_dir / "cold_reads", self.FAKE_COLD_SINGLE_DIR)
            write_executable(bin_dir / "disk_restart", self.FAKE_DISK_RESTART_LEGACY)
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
                    "--smoke",
                    "--keep-page-cache",
                    "--commit",
                    "c781563000",
                ]
            )
            with mock.patch.object(
                run_suite, "wrap_command", side_effect=lambda cmd, _cpus: list(cmd)
            ):
                self.assertEqual(run_suite.cmd_run(args), 0)
            payload = json.loads((out_dir / "results.json").read_text(encoding="utf-8"))
            ids = {r["id"] for r in payload["results"]}
            self.assertIn("nvme/cold_reads/t4/throughput", ids)
            self.assertNotIn("nvme/cold_reads/t4-striped/throughput", ids)
            self.assertIn("nvme/disk_restart/smoke-4m/build_ms", ids)
            self.assertNotIn("nvme/disk_restart/smoke-churn/build_ms", ids)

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


class TestWrapCommand(unittest.TestCase):
    def tearDown(self) -> None:
        run_suite.can_prlimit_memlock.cache_clear()

    def test_skips_prlimit_when_container_lacks_cap_sys_resource(self) -> None:
        run_suite.can_prlimit_memlock.cache_clear()
        with (
            mock.patch.object(run_suite.platform, "system", return_value="Linux"),
            mock.patch.object(run_suite.os, "geteuid", return_value=0),
            mock.patch.object(run_suite.shutil, "which", side_effect=lambda b: f"/usr/bin/{b}"),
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

    def test_adds_prlimit_when_probe_succeeds(self) -> None:
        run_suite.can_prlimit_memlock.cache_clear()
        with (
            mock.patch.object(run_suite.platform, "system", return_value="Linux"),
            mock.patch.object(run_suite.os, "geteuid", return_value=0),
            mock.patch.object(run_suite.shutil, "which", side_effect=lambda b: f"/usr/bin/{b}"),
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


class TestNvmeReset(unittest.TestCase):
    def test_resolve_nvme_mountpoints_deduplicates_by_device_and_rejects_root_bind_mounts(
        self,
    ) -> None:
        responses = {
            "/mnt/ephemeral/a": subprocess.CompletedProcess([], 0, "/mnt/ephemeral\n", ""),
            "/mnt/ephemeral/b": subprocess.CompletedProcess([], 0, "/mnt/ephemeral-bind\n", ""),
            "/tmp/fallback": subprocess.CompletedProcess([], 0, "/\n", ""),
            "/mnt/bind-on-root/dir": subprocess.CompletedProcess([], 0, "/mnt/bind-on-root\n", ""),
            "/mnt/t4/0": subprocess.CompletedProcess([], 0, "/mnt/t4/0\n", ""),
            "/mnt/bad": subprocess.CompletedProcess([], 1, "", ""),
        }
        dev_by_path = {
            "/": 10,
            "/mnt/bind-on-root": 10,  # bind mount backed by /
            "/mnt/ephemeral": 20,
            "/mnt/ephemeral-bind": 20,  # bind mount of same NVMe filesystem
            "/mnt/t4/0": 30,
        }

        def fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            return responses[cmd[-1]]

        def fake_stat(path: Any, *args: Any, **kwargs: Any) -> Any:
            return mock.Mock(st_dev=dev_by_path[str(path)])

        with (
            mock.patch.object(run_suite.shutil, "which", return_value="/usr/bin/findmnt"),
            mock.patch.object(run_suite.subprocess, "run", side_effect=fake_run),
            mock.patch.object(run_suite.os, "stat", side_effect=fake_stat),
        ):
            mounts, warnings = run_suite.resolve_nvme_mountpoints(list(responses.keys()))
        self.assertEqual(mounts, ["/mnt/ephemeral", "/mnt/t4/0"])
        self.assertTrue(any("/mnt/bind-on-root" in w for w in warnings), warnings)
        self.assertTrue(any("/tmp/fallback" in w for w in warnings), warnings)
        self.assertTrue(any("/mnt/bad" in w for w in warnings), warnings)

    def test_reset_nvme_storage_skips_when_not_nvme_and_warns_when_non_root_or_missing_drop_caches(
        self,
    ) -> None:
        with mock.patch.object(run_suite.subprocess, "run") as mock_run:
            warnings = run_suite.reset_nvme_storage(
                ["/mnt/ephemeral/t4-bench"],
                nvme_backed=False,
                keep_page_cache=False,
            )
            mock_run.assert_not_called()
            self.assertEqual(warnings, [])

        with (
            mock.patch.object(run_suite.platform, "system", return_value="Linux"),
            mock.patch.object(run_suite.os, "geteuid", return_value=1000, create=True),
            mock.patch.object(run_suite.subprocess, "run") as mock_run,
        ):
            warnings = run_suite.reset_nvme_storage(
                ["/mnt/ephemeral/t4-bench"],
                nvme_backed=True,
                keep_page_cache=False,
            )
            mock_run.assert_not_called()
            self.assertEqual(len(warnings), 1)
            self.assertIn("requires root", warnings[0])

        with tempfile.TemporaryDirectory() as tmp:
            missing_drop = Path(tmp) / "missing_drop_caches"

            def fake_which(name: str) -> str | None:
                return f"/usr/sbin/{name}" if name in ("findmnt", "fstrim") else None

            def fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
                if cmd[0].endswith("findmnt"):
                    return subprocess.CompletedProcess(cmd, 0, "/mnt/ephemeral\n", "")
                return subprocess.CompletedProcess(cmd, 0, "/mnt/ephemeral: 0 B trimmed\n", "")

            real_stat = os.stat

            def fake_stat(path: Any, *args: Any, **kwargs: Any) -> Any:
                if str(path) in ("/", "/mnt/ephemeral"):
                    return mock.Mock(st_dev=10 if str(path) == "/" else 20)
                return real_stat(path, *args, **kwargs)

            with (
                mock.patch.object(run_suite.platform, "system", return_value="Linux"),
                mock.patch.object(run_suite.os, "geteuid", return_value=0, create=True),
                mock.patch.object(run_suite.os, "sync", create=True),
                mock.patch.object(run_suite.os, "stat", side_effect=fake_stat),
                mock.patch.object(run_suite.shutil, "which", side_effect=fake_which),
                mock.patch.object(run_suite.subprocess, "run", side_effect=fake_run),
                mock.patch.object(run_suite, "Path", return_value=missing_drop),
            ):
                warnings = run_suite.reset_nvme_storage(
                    ["/mnt/ephemeral/t4-bench"],
                    nvme_backed=True,
                    keep_page_cache=False,
                )
            self.assertEqual(len(warnings), 1)
            self.assertIn("not found; skipping page-cache drop", warnings[0])

    def test_remove_temp_dirs_records_cleanup_errors_without_raising(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "stuck"
            target.mkdir()

            def failing_rmtree(
                path: Any, *, onexc: Any = None, onerror: Any = None, **_kw: Any
            ) -> None:
                exc = PermissionError("EPERM")
                if onexc is not None:
                    onexc(os.unlink, str(path), exc)
                else:
                    assert onerror is not None
                    onerror(os.unlink, str(path), (type(exc), exc, None))

            with mock.patch.object(run_suite.shutil, "rmtree", side_effect=failing_rmtree):
                warnings = run_suite.remove_temp_dirs([target])
            self.assertEqual(len(warnings), 1)
            self.assertIn("failed to remove temporary benchmark path", warnings[0])

    def test_reset_nvme_storage_trims_and_drops_caches_when_linux_root_nvme(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_drop = Path(tmp) / "drop_caches"
            fake_drop.write_text("", encoding="utf-8")
            calls: list[list[str]] = []

            def fake_which(name: str) -> str | None:
                return f"/usr/sbin/{name}" if name in ("findmnt", "fstrim") else None

            def fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
                calls.append(cmd)
                if cmd[0].endswith("findmnt"):
                    return subprocess.CompletedProcess(cmd, 0, "/mnt/ephemeral\n", "")
                return subprocess.CompletedProcess(cmd, 0, "/mnt/ephemeral: 16 GiB trimmed\n", "")

            real_stat = os.stat

            def fake_stat(path: Any, *args: Any, **kwargs: Any) -> Any:
                if str(path) in ("/", "/mnt/ephemeral"):
                    return mock.Mock(st_dev=10 if str(path) == "/" else 20)
                return real_stat(path, *args, **kwargs)

            with (
                mock.patch.object(run_suite.platform, "system", return_value="Linux"),
                mock.patch.object(run_suite.os, "geteuid", return_value=0, create=True),
                mock.patch.object(run_suite.os, "sync", create=True) as mock_sync,
                mock.patch.object(run_suite.os, "stat", side_effect=fake_stat),
                mock.patch.object(run_suite.shutil, "which", side_effect=fake_which),
                mock.patch.object(run_suite.subprocess, "run", side_effect=fake_run),
                mock.patch.object(run_suite, "Path", return_value=fake_drop),
            ):
                warnings = run_suite.reset_nvme_storage(
                    ["/mnt/ephemeral/t4-bench"],
                    nvme_backed=True,
                    keep_page_cache=False,
                )

            self.assertEqual(warnings, [])
            self.assertEqual(mock_sync.call_count, 2)
            self.assertEqual(
                [c for c in calls if c[0].endswith("fstrim")],
                [["/usr/sbin/fstrim", "-v", "/mnt/ephemeral"]],
            )
            self.assertEqual(fake_drop.read_text(encoding="utf-8"), "3\n")

    def test_reset_nvme_storage_reports_incomplete_reset_and_never_raises_on_permission_error(
        self,
    ) -> None:
        class BrokenDropCaches:
            def is_file(self) -> bool:
                raise PermissionError("simulated EACCES on /proc/sys/vm/drop_caches")

        def fake_which(name: str) -> str | None:
            return f"/usr/sbin/{name}" if name in ("findmnt", "fstrim") else None

        def fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[0].endswith("findmnt"):
                return subprocess.CompletedProcess(cmd, 0, "/mnt/t4/0\n", "")
            return subprocess.CompletedProcess(cmd, 1, "fstrim: operation not supported\n", "")

        def fake_stat(path: Any, *args: Any, **kwargs: Any) -> Any:
            return mock.Mock(st_dev=10 if str(path) == "/" else 30)

        with (
            mock.patch.object(run_suite.platform, "system", return_value="Linux"),
            mock.patch.object(run_suite.os, "geteuid", return_value=0, create=True),
            mock.patch.object(run_suite.os, "sync", create=True),
            mock.patch.object(run_suite.os, "stat", side_effect=fake_stat),
            mock.patch.object(run_suite.shutil, "which", side_effect=fake_which),
            mock.patch.object(run_suite.subprocess, "run", side_effect=fake_run),
            mock.patch.object(run_suite, "Path", return_value=BrokenDropCaches()),
        ):
            warnings = run_suite.reset_nvme_storage(
                ["/mnt/t4/0"],
                nvme_backed=True,
                keep_page_cache=False,
            )

        self.assertEqual(len(warnings), 2)
        self.assertTrue(any("fstrim /mnt/t4/0 exited 1" in w for w in warnings), warnings)
        self.assertTrue(any("failed to drop page cache" in w for w in warnings), warnings)

    def test_cmd_run_cleanup_order_and_failure_propagation_and_compare_warning(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins = tmp_path / "bins"
            bins.mkdir()
            nvme0 = tmp_path / "nvme0"
            nvme0.mkdir()
            out_dir = tmp_path / "out"

            write_executable(
                bins / "cold_reads", TestColdReadsMultiDirProbing.FAKE_COLD_SINGLE_DIR
            )
            write_executable(
                bins / "disk_restart", TestColdReadsMultiDirProbing.FAKE_DISK_RESTART_LEGACY
            )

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
                    "--nvme-backed",
                    "--commit",
                    "1d3a896",
                ]
            )
            events: list[str] = []
            real_rmtree = run_suite.shutil.rmtree

            def tracked_rmtree(path: Any, *a: Any, **kw: Any) -> Any:
                events.append("rmtree")
                return real_rmtree(path, *a, **kw)

            def tracked_reset(dirs: list[str], **_kw: Any) -> list[str]:
                events.append("reset")
                return ["fstrim not found; skipping NVMe TRIM"]

            with (
                mock.patch.object(run_suite.shutil, "rmtree", side_effect=tracked_rmtree),
                mock.patch.object(run_suite, "reset_nvme_storage", side_effect=tracked_reset),
            ):
                self.assertEqual(run_suite.cmd_run(args), 0)

            # Before nvme suite, then strictly rmtree before reset for cold_reads and disk_restart.
            self.assertEqual(events, ["reset", "rmtree", "reset", "rmtree", "reset"])
            results = json.loads((out_dir / "results.json").read_text(encoding="utf-8"))
            self.assertFalse(results["system"]["nvme_reset_complete"])
            self.assertEqual(
                results["system"]["nvme_reset_warnings"],
                ["fstrim not found; skipping NVMe TRIM"],
            )
            self.assertIn("Incomplete NVMe reset", (out_dir / "summary.md").read_text(encoding="utf-8"))

            # Verify cmd_compare surfaces incomplete resets in comparison.json and comparison.md.
            comp_md = tmp_path / "comp.md"
            comp_json = tmp_path / "comp.json"
            comp_args = run_suite.build_parser().parse_args(
                [
                    "compare",
                    "--base",
                    str(out_dir / "results.json"),
                    "--head",
                    str(out_dir / "results.json"),
                    "--out-md",
                    str(comp_md),
                    "--out-json",
                    str(comp_json),
                ]
            )
            self.assertEqual(run_suite.cmd_compare(comp_args), 0)
            comp_payload = json.loads(comp_json.read_text(encoding="utf-8"))
            self.assertEqual(
                comp_payload["nvme_reset_warnings"]["head"],
                ["fstrim not found; skipping NVMe TRIM"],
            )
            self.assertIn("Incomplete NVMe reset", comp_md.read_text(encoding="utf-8"))

            # Verify a benchmark exception is NOT masked if drop_caches raises PermissionError in finally.
            write_executable(bins / "cold_reads", "#!/usr/bin/env bash\necho boom >&2\nexit 7\n")
            real_path = run_suite.Path

            def fake_path(p: Any) -> Any:
                if str(p) == "/proc/sys/vm/drop_caches":
                    bad = mock.Mock()
                    bad.is_file.side_effect = PermissionError("EACCES")
                    return bad
                return real_path(p)

            with (
                mock.patch.object(run_suite.platform, "system", return_value="Linux"),
                mock.patch.object(run_suite.os, "geteuid", return_value=0, create=True),
                mock.patch.object(run_suite.os, "sync", create=True),
                mock.patch.object(run_suite.shutil, "which", return_value=None),
                mock.patch.object(run_suite, "Path", side_effect=fake_path),
            ):
                with self.assertRaisesRegex(RuntimeError, "exit 7"):
                    run_suite.cmd_run(args)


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

    def test_is_empty_filesystem_root_rejects_fake_or_nonempty_lost_and_found(self) -> None:
        # Extract is_empty_filesystem_root from setup-metal.sh and test all directory states.
        text = SETUP_METAL_PATH.read_text(encoding="utf-8")
        start = text.index("is_empty_filesystem_root() {")
        end = text.index("# Dismantle RunsOn's", start)
        helper_fn = text[start:end]

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "mnt"
            root.mkdir()
            run_check = lambda: subprocess.run(
                ["bash", "-c", f"set -Eeuo pipefail\n{helper_fn}\nis_empty_filesystem_root \"$1\"", "_", str(root)],
                check=False,
            ).returncode

            # 1. Completely empty root -> allowed (0)
            self.assertEqual(run_check(), 0)

            # 2. Empty real lost+found directory -> allowed (0)
            lf = root / "lost+found"
            lf.mkdir()
            self.assertEqual(run_check(), 0)

            # 3. Non-empty lost+found directory -> rejected (1)
            (lf / "orphan").write_text("data", encoding="utf-8")
            self.assertEqual(run_check(), 1)

            # 4. Regular file named lost+found -> rejected (1)
            (lf / "orphan").unlink()
            lf.rmdir()
            lf.write_text("not a dir", encoding="utf-8")
            self.assertEqual(run_check(), 1)
            lf.unlink()

            # 5. Hidden dotfile in root -> rejected (1)
            (root / ".marker").write_text("x", encoding="utf-8")
            self.assertEqual(run_check(), 1)
            (root / ".marker").unlink()

            # 6. Enumeration failure (os.scandir raising OSError on root or on lost+found) -> fails closed (1)
            lf = root / "lost+found"
            lf.mkdir()
            site_dir = Path(tmp) / "site_inject"
            site_dir.mkdir()
            for fail_target in (str(root), str(lf)):
                (site_dir / "sitecustomize.py").write_text(
                    "import errno, os\n"
                    "_real_scandir = os.scandir\n"
                    f"def _faulty_scandir(p):\n"
                    f"    if os.path.abspath(p) == os.path.abspath({fail_target!r}):\n"
                    "        raise OSError(errno.EMFILE, 'simulated EMFILE')\n"
                    "    return _real_scandir(p)\n"
                    "os.scandir = _faulty_scandir\n",
                    encoding="utf-8",
                )
                env = {**os.environ, "PYTHONPATH": str(site_dir)}
                fault_rc = subprocess.run(
                    ["bash", "-c", f"set -Eeuo pipefail\n{helper_fn}\nis_empty_filesystem_root \"$1\"", "_", str(root)],
                    env=env,
                    check=False,
                ).returncode
                self.assertEqual(fault_rc, 1)

            # 7. Symlink pointing to an empty directory -> rejected (1)
            empty_target = Path(tmp) / "empty_target"
            empty_target.mkdir()
            symlink_root = Path(tmp) / "symlink_mnt"
            symlink_root.symlink_to(empty_target)
            symlink_rc = subprocess.run(
                ["bash", "-c", f"set -Eeuo pipefail\n{helper_fn}\nis_empty_filesystem_root \"$1\"", "_", str(symlink_root)],
                check=False,
            ).returncode
            self.assertEqual(symlink_rc, 1)


if __name__ == "__main__":
    unittest.main()
