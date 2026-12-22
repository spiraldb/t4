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

    def test_malformed_divan_rows_fail_closed(self) -> None:
        header = (
            "Timer precision: 41 ns\n"
            "cache_paths   fastest │ slowest │ median │ mean │ samples │ iters\n"
        )
        malformed_rows = [
            # Truncated column count (< 6).
            "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns\n",
            # Missing leaf name or fastest timing token (< 3 head parts).
            "╰─ warm_ram_4k  │ 200 ns │ 150 ns │ 160 ns │ 10 │ 10\n",
            # Unparseable timing token (NaN / unknown unit / text).
            "╰─ warm_ram_4k  100 ns │ 200 ns │ nan ns │ 160 ns │ 10 │ 10\n",
            "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ps │ 160 ns │ 10 │ 10\n",
            "╰─ warm_ram_4k  bad ns │ 200 ns │ 150 ns │ 160 ns │ 10 │ 10\n",
            # Non-positive primary timing.
            "╰─ warm_ram_4k  0 ns   │ 0 ns   │ 0 ns   │ 0 ns   │ 10 │ 10\n",
            # Malformed samples/iters counts.
            "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns │ abc │ 10\n",
            "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns │ 10 │ xyz\n",
            # Duplicate benchmark leaf ID.
            (
                "├─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns │ 10 │ 10\n"
                "╰─ warm_ram_4k  100 ns │ 200 ns │ 150 ns │ 160 ns │ 10 │ 10\n"
            ),
        ]
        for row in malformed_rows:
            with self.assertRaises(ValueError, msg=f"must reject malformed row: {row!r}"):
                run_suite.parse_divan_output("cache_paths", header + row)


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

    def test_parses_compaction_durability_and_net_straggler_raced_gated_p99(self) -> None:
        payload = [
            {
                "case": "compaction_path_churn",
                "ops": 128,
                "asked_bytes": 134217728,
                "fetched_bytes": 134217728,
                "source_gets": 128,
                "elapsed_ms": 90.0,
                "gb_per_s": 1.491,
                "durable_gb_per_s": 1.436,
                "durable_cpu_seconds": 0.45,
                "ops_per_s": 1422.22,
                "p50_ns": 3200000,
                "p99_ns": 7800000,
                "max_ns": 12000000,
                "cpu_seconds": 0.42,
                "shutdown_ms": 3.456789,
                "resident_paths": 16,
            },
            {
                "case": "net_straggler_raced",
                "ops": 128,
                "asked_bytes": 134217728,
                "fetched_bytes": 142606336,
                "source_gets": 136,
                "elapsed_ms": 57.6,
                "gb_per_s": 2.329,
                "ops_per_s": 2221.15,
                "p50_ns": 3196936,
                "p99_ns": 8550472,
                "max_ns": 8621114,
                "cpu_seconds": 0.01,
            },
        ]
        with tempfile.TemporaryDirectory() as tmp:
            json_path = Path(tmp) / "tier_workload.json"
            json_path.write_text(json.dumps(payload), encoding="utf-8")
            records = run_suite.parse_tier_workload_json(json_path)

            for bad_p99 in (None, 0, -5, float("nan"), float("inf")):
                bad_straggler = Path(tmp) / "bad_straggler.json"
                bad_straggler.write_text(
                    json.dumps([dict(payload[1], p99_ns=bad_p99)]), encoding="utf-8"
                )
                with self.assertRaises(ValueError):
                    run_suite.parse_tier_workload_json(bad_straggler)

            # Non-straggler NaN/Inf values must be rejected during parsing, never silently dropped.
            for field in ("p99_ns", "gb_per_s", "durable_gb_per_s", "cpu_seconds", "shutdown_ms"):
                for bad_val in (float("nan"), float("inf"), float("-inf")):
                    bad_nonfinite = Path(tmp) / f"bad_{field}.json"
                    bad_nonfinite.write_text(
                        json.dumps([dict(payload[0], **{field: bad_val})]), encoding="utf-8"
                    )
                    with self.assertRaises(ValueError):
                        run_suite.parse_tier_workload_json(bad_nonfinite)

            # Workload counter fields must be finite non-negative integers (never NaN/Inf/bool/negative).
            for counter_field in (
                "source_gets",
                "fetched_bytes",
                "asked_bytes",
                "ops",
                "resident_paths",
            ):
                for bad_val in (float("nan"), float("inf"), float("-inf"), -1, 1.5, True, "bad"):
                    bad_counter = Path(tmp) / f"bad_counter_{counter_field}.json"
                    bad_counter.write_text(
                        json.dumps([dict(payload[0], **{counter_field: bad_val})]),
                        encoding="utf-8",
                    )
                    with self.assertRaises(
                        ValueError, msg=f"must reject {counter_field}={bad_val!r}"
                    ):
                        run_suite.parse_tier_workload_json(bad_counter)

            bad_shutdown = Path(tmp) / "bad_shutdown.json"
            bad_shutdown.write_text(
                json.dumps([dict(payload[0], shutdown_ms=0.0)]), encoding="utf-8"
            )
            with self.assertRaisesRegex(ValueError, "must be > 0"):
                run_suite.parse_tier_workload_json(bad_shutdown)

            bad_cold_csv = Path(tmp) / "bad_cold.csv"
            bad_cold_csv.write_text(
                "cache,label,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p99_us,max_us,misses,wrong,source_gets\n"
                "T4,t4,1,8,4,0.5,nan,100.0,250.0,400.0,0,0,0\n",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                run_suite.parse_cold_reads_csv(bad_cold_csv, "t4")

            bad_restart_csv = Path(tmp) / "bad_restart.csv"
            bad_restart_csv.write_text(
                "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\n"
                "64m-files,1,8192,64,1,4096,1.0,nan,0\n",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                run_suite.parse_disk_restart_csv(bad_restart_csv, "64m-files")

        by_id = {r["id"]: r for r in records}
        self.assertIn("workloads/compaction_path_churn/durable_gb_per_s", by_id)
        durable = by_id["workloads/compaction_path_churn/durable_gb_per_s"]
        self.assertEqual(durable["value"], 1.436)
        self.assertEqual(durable["unit"], "GB/s")
        self.assertTrue(durable["higher_is_better"])
        self.assertFalse(run_suite.is_informational_record(durable))
        self.assertEqual(durable["details"]["shutdown_ms"], 3.456789)
        self.assertEqual(durable["details"]["cpu_seconds"], 0.45)
        self.assertEqual(durable["details"]["resident_paths"], 16)

        self.assertIn("workloads/compaction_path_churn/shutdown_ms", by_id)
        self.assertEqual(by_id["workloads/compaction_path_churn/shutdown_ms"]["value"], 3.456789)
        self.assertTrue(
            run_suite.is_informational_record(by_id["workloads/compaction_path_churn/shutdown_ms"])
        )
        self.assertEqual(
            by_id["workloads/compaction_path_churn/gb_per_s"]["details"]["shutdown_ms"], 3.456789
        )
        self.assertEqual(
            by_id["workloads/compaction_path_churn/gb_per_s"]["details"]["resident_paths"], 16
        )

        # net_straggler_raced p99_ns MUST be gated (not informational).
        straggler_p99 = by_id["workloads/net_straggler_raced/p99_ns"]
        self.assertFalse(run_suite.is_informational_record(straggler_p99))
        self.assertEqual(straggler_p99["details"]["source_gets"], 136)

        md = run_suite.render_summary_markdown(
            make_results_payload("abcdef1234", records)["system"], records, 5.0
        )
        self.assertIn("shutdown 3.46 ms", md)
        self.assertIn("resident 16", md)
        self.assertIn("durable throughput", md)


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

        # durable_gb_per_s is treated as new against legacy main (preserving batch gb_per_s
        # continuity) and gates durable regressions once present on both base and head.
        durable_rec = {
            "id": "workloads/compaction_path_churn/durable_gb_per_s",
            "suite": "workloads",
            "name": "tier_workload::compaction_path_churn (durable throughput)",
            "metric": "durable_gb_per_s",
            "value": 3.2,
            "unit": "GB/s",
            "higher_is_better": True,
        }
        rc_dur_new, summary_dur_new, _ = self._run_compare(
            paired_base, paired_base + [durable_rec], fail_on_regression=True
        )
        self.assertEqual(rc_dur_new, 0)
        self.assertEqual(summary_dur_new["new"], 1)
        dur_new_by_id = {c["id"]: c for c in summary_dur_new["comparisons"]}
        self.assertTrue(dur_new_by_id["workloads/compaction_path_churn/durable_gb_per_s"]["gated"])

        rc_dur_reg, summary_dur_reg, _ = self._run_compare(
            paired_base + [durable_rec],
            paired_base + [dict(durable_rec, value=2.5)],  # -21.9% durable regression
            fail_on_regression=True,
        )
        self.assertEqual(rc_dur_reg, 1)
        self.assertEqual(summary_dur_reg["regressions"], 1)
        dur_reg_by_id = {c["id"]: c for c in summary_dur_reg["comparisons"]}
        self.assertEqual(
            dur_reg_by_id["workloads/compaction_path_churn/durable_gb_per_s"]["status"],
            "regression",
        )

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

        # Informational-only comparison fails closed under --fail-on-regression (gated_compared == 0).
        rc_info_only, summary_info_only, md_info_only = self._run_compare(
            [base[1]], [head[1]], fail_on_regression=True
        )
        self.assertEqual(rc_info_only, 1)
        self.assertEqual(summary_info_only["gated_compared"], 0)
        self.assertEqual(summary_info_only["informational"], 1)
        self.assertIn("⚠️ No gated benchmarks compared", md_info_only)

        # Without --fail-on-regression, informational-only comparison still writes report and returns 0.
        rc_info_advisory, _, _ = self._run_compare(
            [base[1]], [head[1]], fail_on_regression=False
        )
        self.assertEqual(rc_info_advisory, 0)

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

        # Zero value inside details.mean_ns cannot pass alignment validation.
        zero_detail_base = [dict(legacy_base[0], details={"mean_ns": 0.0})]
        with self.assertRaisesRegex(ValueError, "incompatible metrics"):
            self._run_compare(zero_detail_base, head_without_median, fail_on_regression=True)

    def test_compare_validates_duplicates_nonpositive_nvme_topology_and_empty_payloads(
        self,
    ) -> None:
        valid_rec = {
            "id": "micro/cache_paths/warm_ram_read/4096",
            "suite": "micro",
            "name": "cache_paths::warm_ram_read/4096",
            "metric": "median_ns",
            "value": 200.0,
            "unit": "ns",
            "higher_is_better": False,
        }

        # Duplicate record IDs in base or head must be rejected up front.
        with self.assertRaisesRegex(ValueError, "base payload has duplicate record id"):
            self._run_compare([valid_rec, dict(valid_rec, value=250.0)], [valid_rec])
        with self.assertRaisesRegex(ValueError, "head payload has duplicate record id"):
            self._run_compare([valid_rec], [valid_rec, dict(valid_rec, value=250.0)])

        # Zero or negative latency/throughput values (e.g. 0 -> 120) must be rejected up front.
        for bad_val in (0, 0.0, -1.0, float("nan"), float("inf")):
            with self.assertRaisesRegex(ValueError, "base .* must be"):
                self._run_compare([dict(valid_rec, value=bad_val)], [dict(valid_rec, value=120.0)])
            with self.assertRaisesRegex(ValueError, "head .* must be"):
                self._run_compare([dict(valid_rec, value=120.0)], [dict(valid_rec, value=bad_val)])

        # Empty results list in base or head must be rejected up front.
        with self.assertRaisesRegex(ValueError, "base payload contains no results"):
            self._run_compare([], [valid_rec], fail_on_regression=True)
        with self.assertRaisesRegex(ValueError, "head payload contains no results"):
            self._run_compare([valid_rec], [], fail_on_regression=True)

        # Mismatched or non-boolean nvme_backed topology must be rejected up front.
        base_nvme = make_results_payload("1111111111", [valid_rec])
        head_tmp = make_results_payload("2222222222", [valid_rec])
        head_tmp["system"]["nvme_backed"] = False
        with self.assertRaisesRegex(ValueError, "mismatched nvme_backed topology"):
            run_suite.compare_payloads(base_nvme, head_tmp)

        head_missing_nvme = make_results_payload("2222222222", [valid_rec])
        del head_missing_nvme["system"]["nvme_backed"]
        with self.assertRaisesRegex(ValueError, "boolean nvme_backed"):
            run_suite.compare_payloads(base_nvme, head_missing_nvme)

        # Disjoint base/head sets (gated_compared == 0) fail closed under --fail-on-regression.
        other_rec = dict(
            valid_rec,
            id="micro/cache_paths/try_read_memory_miss",
            name="cache_paths::try_read_memory_miss",
        )
        rc_disjoint, summary_disjoint, _ = self._run_compare(
            [valid_rec], [other_rec], fail_on_regression=True
        )
        self.assertEqual(rc_disjoint, 1)
        self.assertEqual(summary_disjoint["gated_compared"], 0)
        self.assertEqual(summary_disjoint["missing"], 1)

    def test_net_straggler_raced_p99_regression_fails_gate_even_with_flat_p50(self) -> None:
        base = [
            {
                "id": "workloads/net_straggler_raced/p50_ns",
                "suite": "workloads",
                "name": "tier_workload::net_straggler_raced (p50)",
                "metric": "p50_ns",
                "value": 3_200_000.0,
                "unit": "ns",
                "higher_is_better": False,
            },
            {
                "id": "workloads/net_straggler_raced/p99_ns",
                "suite": "workloads",
                "name": "tier_workload::net_straggler_raced (p99)",
                "metric": "p99_ns",
                "value": 8_550_000.0,
                "unit": "ns",
                "higher_is_better": False,
            },
        ]
        # Broken straggler racing leaves p50 flat while p99 regresses to 42 ms.
        head = [
            dict(base[0], value=3_200_000.0),
            dict(base[1], value=42_000_000.0),
        ]
        rc, summary, md = self._run_compare(base, head, fail_on_regression=True)
        self.assertEqual(rc, 1)
        self.assertEqual(summary["regressions"], 1)
        self.assertEqual(summary["gated_compared"], 2)
        self.assertEqual(summary["informational"], 0)
        by_id = {c["id"]: c for c in summary["comparisons"]}
        self.assertTrue(by_id["workloads/net_straggler_raced/p99_ns"]["gated"])
        self.assertEqual(by_id["workloads/net_straggler_raced/p99_ns"]["status"], "regression")
        self.assertIn("🔴", md)

        # A single 1 ms Tokio timer-wheel tick (7.46 ms -> 8.58 ms, +1.12 ms = +15.0%) stays
        # below the 1.5 ms timer-wheel quantization floor, while a +2.0 ms degradation fails.
        tick_base = [
            dict(base[0], value=3_180_000.0),
            dict(base[1], value=7_460_000.0),
        ]
        tick_head = [
            dict(base[0], value=3_190_000.0),
            dict(base[1], value=8_580_000.0),
        ]
        rc_tick, summary_tick, _ = self._run_compare(
            tick_base, tick_head, fail_on_regression=True
        )
        self.assertEqual(rc_tick, 0)
        self.assertEqual(summary_tick["regressions"], 0)

        degraded_head = [
            dict(base[0], value=3_200_000.0),
            dict(base[1], value=10_550_000.0),
        ]
        rc_deg, summary_deg, _ = self._run_compare(
            base, degraded_head, fail_on_regression=True
        )
        self.assertEqual(rc_deg, 1)
        self.assertEqual(summary_deg["regressions"], 1)

    def test_net_straggler_raced_requires_p99_whenever_p50_is_present(self) -> None:
        p50 = {
            "id": "workloads/net_straggler_raced/p50_ns",
            "suite": "workloads",
            "name": "tier_workload::net_straggler_raced (p50)",
            "metric": "p50_ns",
            "value": 3_200_000.0,
            "unit": "ns",
            "higher_is_better": False,
        }
        p99 = {
            "id": "workloads/net_straggler_raced/p99_ns",
            "suite": "workloads",
            "name": "tier_workload::net_straggler_raced (p99)",
            "metric": "p99_ns",
            "value": 8_550_000.0,
            "unit": "ns",
            "higher_is_better": False,
        }
        # Missing p99_ns on head, base, or both must fail payload validation.
        with self.assertRaisesRegex(ValueError, "head payload.*missing required.*p99_ns"):
            self._run_compare([p50, p99], [p50], fail_on_regression=True)
        with self.assertRaisesRegex(ValueError, "base payload.*missing required.*p99_ns"):
            self._run_compare([p50], [p50, p99], fail_on_regression=True)
        with self.assertRaisesRegex(ValueError, "base payload.*missing required.*p99_ns"):
            self._run_compare([p50], [p50], fail_on_regression=True)

        # NaN / Inf / non-positive p99_ns must also fail payload validation.
        for bad_val in (float("nan"), float("inf"), 0.0, -1.0):
            with self.assertRaises(ValueError):
                self._run_compare([p50, p99], [p50, dict(p99, value=bad_val)])
            with self.assertRaises(ValueError):
                self._run_compare([p50, dict(p99, value=bad_val)], [p50, p99])

    def _make_full_suite_records(
        self,
        *,
        suite: str = "all",
        smoke: bool = False,
        include_competitors: bool = False,
    ) -> list[dict[str, Any]]:
        selected = set(run_suite.VALID_SUITES) if suite == "all" else {suite}
        records: list[dict[str, Any]] = []
        if "micro" in selected:
            for bench_ids in run_suite.EXPECTED_MICRO_IDS_BY_BENCH.values():
                for rec_id in sorted(bench_ids):
                    records.append(
                        {
                            "id": rec_id,
                            "suite": "micro",
                            "name": rec_id.removeprefix("micro/").replace("/", "::", 1),
                            "metric": "median_ns",
                            "value": 100.0,
                            "unit": "ns",
                            "higher_is_better": False,
                        }
                    )
        if "workloads" in selected:
            for rec_id in sorted(run_suite.EXPECTED_WORKLOAD_IDS):
                metric = rec_id.rsplit("/", 1)[-1]
                higher = metric.endswith("gb_per_s")
                unit = "GB/s" if higher else "ns"
                records.append(
                    {
                        "id": rec_id,
                        "suite": "workloads",
                        "name": rec_id,
                        "metric": metric,
                        "value": 5.0 if higher else 1000.0,
                        "unit": unit,
                        "higher_is_better": higher,
                    }
                )
        if "nvme" in selected:
            for rec_id in sorted(
                run_suite.expected_nvme_ids(
                    smoke=smoke, include_competitors=include_competitors
                )
            ):
                metric = rec_id.rsplit("/", 1)[-1]
                if metric == "throughput":
                    unit, higher, metric_name = "GB/s", True, "gb_per_s"
                elif metric == "p99_us":
                    unit, higher, metric_name = "us", False, "p99_us"
                else:
                    unit, higher, metric_name = "ms", False, metric
                records.append(
                    {
                        "id": rec_id,
                        "suite": "nvme",
                        "name": rec_id,
                        "metric": metric_name,
                        "value": 10.0,
                        "unit": unit,
                        "higher_is_better": higher,
                    }
                )
        return records

    def test_symmetric_omissions_fail_closed_in_suite_validation_and_comparison(self) -> None:
        full_records = self._make_full_suite_records(suite="all")
        base_full = make_results_payload("1111111111", full_records)
        head_full = make_results_payload("2222222222", full_records)
        for payload in (base_full, head_full):
            payload["system"]["suite"] = "all"
            payload["system"]["smoke"] = False
            payload["system"]["include_competitors"] = False
            payload["system"]["allow_missing"] = False

        # Complete base + head pass cleanly.
        summary, _ = run_suite.compare_payloads(base_full, head_full)
        self.assertEqual(summary["regressions"], 0)
        self.assertEqual(summary["missing"], 0)

        # Symmetrically dropping a record (or whole case) from BOTH base and head fails closed
        # (even if base sets allow_missing=True or head attempts to set allow_missing=True).
        for dropped_ids in (
            {"micro/cache_paths/try_read_memory_miss"},
            {"micro/shared_reads/client_reads_hot/4096"},
            {"workloads/compaction_path_churn/durable_gb_per_s"},
            {"workloads/net_straggler_raced/p50_ns", "workloads/net_straggler_raced/p99_ns"},
            {"nvme/cold_reads/t4-striped/throughput"},
            {"nvme/disk_restart/64m-churn/log_replay_ms"},
        ):
            partial = [r for r in full_records if r["id"] not in dropped_ids]
            base_partial = make_results_payload("1111111111", partial)
            head_partial = make_results_payload("2222222222", partial)
            base_partial["system"].update(
                suite="all", smoke=False, include_competitors=False, allow_missing=True
            )
            head_partial["system"].update(
                suite="all", smoke=False, include_competitors=False, allow_missing=True
            )
            with self.assertRaisesRegex(ValueError, "missing expected benchmark record"):
                run_suite.compare_payloads(base_partial, head_partial)

        # Symmetrically dropping an entire suite fails closed.
        no_workloads = [r for r in full_records if r["suite"] != "workloads"]
        base_no_wl = make_results_payload("1111111111", no_workloads)
        head_no_wl = make_results_payload("2222222222", no_workloads)
        base_no_wl["system"]["suite"] = "all"
        head_no_wl["system"]["suite"] = "all"
        with self.assertRaisesRegex(ValueError, "missing required suite"):
            run_suite.compare_payloads(base_no_wl, head_no_wl)

        # Explicit expected_suite catches symmetric omissions even when system.suite is absent.
        wl_partial = [
            r
            for r in self._make_full_suite_records(suite="workloads")
            if r["id"] != "workloads/compaction_path_churn/durable_gb_per_s"
        ]
        with self.assertRaisesRegex(ValueError, "missing expected benchmark record"):
            run_suite.compare_payloads(
                make_results_payload("1111111111", wl_partial),
                make_results_payload("2222222222", wl_partial),
                expected_suite="workloads",
            )

        # Legacy base (e.g. checked-in v0.3.2 baseline without system.suite) still compares
        # cleanly against a complete head payload.
        legacy_baseline_path = CI_DIR.parent / "baselines/c781563-v0.3.2.json"
        if legacy_baseline_path.is_file():
            legacy_base = json.loads(legacy_baseline_path.read_text(encoding="utf-8"))
            head_with_competitors = make_results_payload(
                "2222222222",
                self._make_full_suite_records(suite="all", include_competitors=True),
            )
            head_with_competitors["system"].update(
                suite="all", smoke=False, include_competitors=True, allow_missing=False
            )
            legacy_summary, _ = run_suite.compare_payloads(legacy_base, head_with_competitors)
            self.assertEqual(legacy_summary["missing"], 0)
            self.assertGreater(legacy_summary["gated_compared"], 0)

        # Mismatched declared suites between base and head fail closed.
        nvme_only = make_results_payload("1111111111", self._make_full_suite_records(suite="nvme"))
        nvme_only["system"]["suite"] = "nvme"
        with self.assertRaisesRegex(ValueError, "mismatched suite"):
            run_suite.compare_payloads(nvme_only, head_full)

    def test_cmd_run_fails_closed_when_workload_omits_expected_records(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins = tmp_path / "bins"
            bins.mkdir()
            nvme0 = tmp_path / "nvme0"
            nvme0.mkdir()
            out_dir = tmp_path / "out"
            write_executable(
                bins / "tier_workload",
                TestKeepTempDirs.FAKE_TIER_WORKLOAD_KEEP,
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
                    "workloads",
                    "--smoke",
                    "--keep-page-cache",
                ]
            )
            with self.assertRaisesRegex(ValueError, "missing expected benchmark record"):
                run_suite.cmd_run(args)
            self.assertFalse((out_dir / "results.json").exists())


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
    def test_bash_syntax_and_cli_flags(self) -> None:
        proc = subprocess.run(
            ["bash", "-n", str(SETUP_METAL_PATH)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)

        help_proc = subprocess.run(
            ["bash", str(SETUP_METAL_PATH), "--help"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        self.assertEqual(help_proc.returncode, 0, msg=help_proc.stderr)
        self.assertIn("--allow-tmp-fallback", help_proc.stderr)

        bad_proc = subprocess.run(
            ["bash", str(SETUP_METAL_PATH), "--unknown-flag"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        self.assertEqual(bad_proc.returncode, 2)

        script = SETUP_METAL_PATH.read_text(encoding="utf-8")
        self.assertIn("cpuidle/state[1-9]*/disable", script)
        self.assertIn("IRQ_CPUS", script)
        self.assertIn("ALLOW_TMP_FALLBACK", script)
        self.assertNotIn("BENCH_IRQS", script)

        repo_root = CI_DIR.parent.parent
        bench_wf = (repo_root / ".github/workflows/benchmarks.yml").read_text(encoding="utf-8")
        trigger_wf = (repo_root / ".github/workflows/benchmarks-trigger.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn("'paired'", bench_wf)
        self.assertIn("'unpaired'", bench_wf)
        self.assertNotIn("--base-target-dir", bench_wf)
        self.assertNotIn("--head-target-dir", bench_wf)
        self.assertNotIn("confirm-retry", bench_wf)
        self.assertIn('contains("[paired]")', trigger_wf)

    def _run_setup_helper(
        self,
        sysfs: Path,
        procfs: Path,
        bash_snippet: str,
        extra_env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ)
        env["T4_SETUP_SYSFS_ROOT"] = str(sysfs)
        env["T4_SETUP_PROC_ROOT"] = str(procfs)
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

    def test_partition_cpus_prevents_overlap_on_smt_and_fails_closed_when_impossible(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            # 1. 4-CPU 2-core SMT host (cpu0+cpu2, cpu1+cpu3): cpu{0,1} siblings cover all 4 CPUs,
            # so fallback picks cpu0 siblings (0,2) for housekeeping/IRQs and leaves (1,3) for bench.
            sys_smt = root / "sys_smt"
            proc_empty = root / "proc_empty"
            (sys_smt / "devices/system/cpu/cpu0/topology").mkdir(parents=True)
            (sys_smt / "devices/system/cpu/cpu1/topology").mkdir(parents=True)
            (sys_smt / "devices/system/cpu/online").write_text("0-3\n", encoding="utf-8")
            (sys_smt / "devices/system/cpu/cpu0/topology/thread_siblings_list").write_text(
                "0,2\n", encoding="utf-8"
            )
            (sys_smt / "devices/system/cpu/cpu1/topology/thread_siblings_list").write_text(
                "1,3\n", encoding="utf-8"
            )
            proc_empty.mkdir()

            res = self._run_setup_helper(
                sys_smt,
                proc_empty,
                'partition_cpus && printf "%s|%s|%s\\n" "$HOUSEKEEPING_CPUS" "$BENCH_CPUS" "$IRQ_CPUS"',
            )
            self.assertEqual(res.returncode, 0, msg=res.stderr)
            self.assertEqual(res.stdout.strip(), "0,2|1,3|0,2")

            # 2. 4-CPU 4-way SMT host where cpu0 siblings cover all 4 CPUs: >2 CPUs still carves
            # disjoint CPU 0 for housekeeping/IRQs and 1,2,3 for bench.
            sys_wide_smt = root / "sys_wide_smt"
            (sys_wide_smt / "devices/system/cpu/cpu0/topology").mkdir(parents=True)
            (sys_wide_smt / "devices/system/cpu/online").write_text("0-3\n", encoding="utf-8")
            (sys_wide_smt / "devices/system/cpu/cpu0/topology/thread_siblings_list").write_text(
                "0-3\n", encoding="utf-8"
            )
            res_wide = self._run_setup_helper(
                sys_wide_smt,
                proc_empty,
                'partition_cpus && printf "%s|%s|%s\\n" "$HOUSEKEEPING_CPUS" "$BENCH_CPUS" "$IRQ_CPUS"',
            )
            self.assertEqual(res_wide.returncode, 0, msg=res_wide.stderr)
            self.assertEqual(res_wide.stdout.strip(), "0|1,2,3|0")

            # 3. 1-CPU host and 2-CPU single-core SMT host fail closed (cannot form disjoint sets).
            for name, online, sib0 in (
                ("sys_1cpu", "0\n", "0\n"),
                ("sys_2smt", "0-1\n", "0-1\n"),
            ):
                sys_bad = root / name
                (sys_bad / "devices/system/cpu/cpu0/topology").mkdir(parents=True)
                (sys_bad / "devices/system/cpu/online").write_text(online, encoding="utf-8")
                (sys_bad / "devices/system/cpu/cpu0/topology/thread_siblings_list").write_text(
                    sib0, encoding="utf-8"
                )
                res_bad = self._run_setup_helper(sys_bad, proc_empty, "partition_cpus")
                self.assertNotEqual(res_bad.returncode, 0, msg=f"{name} must fail closed")

    def _write_irq_python_shim(self, shim_dir: Path) -> None:
        python_shim = f"""\
#!{sys.executable}
import errno, os, sys

eio_path = os.environ.get("TEST_EIO_PATH", "")
eperm_path = os.environ.get("TEST_EPERM_PATH", "")
eacces_path = os.environ.get("TEST_EACCES_PATH", "")
clamp_path = os.environ.get("TEST_CLAMP_PATH", "")
fd_paths = {{}}
real_open, real_write, real_close = os.open, os.write, os.close

def patched_open(path, flags, mode=0o777):
    if path == eacces_path:
        raise OSError(errno.EACCES, os.strerror(errno.EACCES), path)
    fd = real_open(path, flags, mode)
    fd_paths[fd] = path
    return fd

def patched_write(fd, data):
    path = fd_paths.get(fd)
    if path == eio_path:
        raise OSError(errno.EIO, os.strerror(errno.EIO), path)
    if path == eperm_path:
        raise OSError(errno.EPERM, os.strerror(errno.EPERM), path)
    if path == clamp_path:
        real_write(fd, b"0-7\\n")
        return len(data)
    return real_write(fd, data)

def patched_close(fd):
    fd_paths.pop(fd, None)
    return real_close(fd)

os.open, os.write, os.close = patched_open, patched_write, patched_close
code = sys.stdin.read()
sys.argv = sys.argv[1:]
exec(compile(code, "<write_irq_affinity>", "exec"), {{"__name__": "__main__"}})
"""
        shim_dir.mkdir(parents=True, exist_ok=True)
        write_executable(shim_dir / "python3", python_shim)

    def test_irq_affinity_verification_fails_closed_on_write_error_or_bench_overlap(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sysfs = root / "sys"
            procfs = root / "proc"
            shim_dir = root / "bin"
            self._write_irq_python_shim(shim_dir)
            shim_path = f"{shim_dir}{os.pathsep}{os.environ.get('PATH', '')}"

            (sysfs / "devices/system/cpu/cpu0/topology").mkdir(parents=True)
            (sysfs / "devices/system/cpu/cpu1/topology").mkdir(parents=True)
            (sysfs / "devices/system/cpu/online").write_text("0-23\n", encoding="utf-8")
            (sysfs / "devices/system/cpu/cpu0/topology/thread_siblings_list").write_text(
                "0\n", encoding="utf-8"
            )
            (sysfs / "devices/system/cpu/cpu1/topology/thread_siblings_list").write_text(
                "1\n", encoding="utf-8"
            )
            (sysfs / "class/nvme/nvme0/device/msi_irqs").mkdir(parents=True)
            (sysfs / "class/net/eth0/device/msi_irqs").mkdir(parents=True)
            (sysfs / "class/nvme/nvme0/device/msi_irqs/41").write_text("", encoding="utf-8")
            (sysfs / "class/net/eth0/device/msi_irqs/42").write_text("", encoding="utf-8")

            # Clean disjoint smp_affinity_list readback succeeds (24 CPUs -> HK=0,1, BENCH=2..17,
            # IRQ=18..23), even when effective_affinity_list still holds a stale pre-interrupt
            # range (x86_64 APIC CONFIG_GENERIC_PENDING_IRQ updates effective_affinity_list lazily).
            (procfs / "irq/41").mkdir(parents=True)
            (procfs / "irq/42").mkdir(parents=True)
            (procfs / "irq/41/smp_affinity_list").write_text("0-23\n", encoding="utf-8")
            (procfs / "irq/42/smp_affinity_list").write_text("0-23\n", encoding="utf-8")
            (procfs / "irq/41/effective_affinity_list").write_text("0-7\n", encoding="utf-8")
            (procfs / "irq/42/effective_affinity_list").write_text("0-7\n", encoding="utf-8")

            ok = self._run_setup_helper(
                sysfs, procfs, "partition_cpus && assign_and_verify_dedicated_irqs"
            )
            self.assertEqual(ok.returncode, 0, msg=ok.stderr)
            self.assertEqual((procfs / "irq/42/smp_affinity_list").read_text(encoding="utf-8").strip(), "18")
            self.assertEqual((procfs / "irq/41/smp_affinity_list").read_text(encoding="utf-8").strip(), "19")

            # A broken driver clamping smp_affinity_list back to an overlapping range (0-7) fails closed.
            bad_overlap = self._run_setup_helper(
                sysfs,
                procfs,
                "partition_cpus && assign_and_verify_dedicated_irqs",
                extra_env={
                    "PATH": shim_path,
                    "TEST_CLAMP_PATH": str(procfs / "irq/41/smp_affinity_list"),
                },
            )
            self.assertNotEqual(bad_overlap.returncode, 0)
            self.assertIn("overlaps BENCH_CPUS", bad_overlap.stderr)

            # Unwritable smp_affinity_list fails closed instead of silently ignoring write error
            # (skip chmod assertion only if running as root where mode 0444 stays writable).
            if getattr(os, "geteuid", lambda: 1000)() != 0:
                aff_file = procfs / "irq/42/smp_affinity_list"
                aff_file.chmod(0o444)
                try:
                    bad_write = self._run_setup_helper(
                        sysfs, procfs, "partition_cpus && assign_and_verify_dedicated_irqs"
                    )
                    self.assertNotEqual(bad_write.returncode, 0)
                    self.assertIn("failed to write", bad_write.stderr)
                finally:
                    aff_file.chmod(0o644)

                # Unreadable (write-only) smp_affinity_list fails closed before writing.
                aff_file.chmod(0o200)
                try:
                    unreadable = self._run_setup_helper(
                        sysfs, procfs, "partition_cpus && assign_and_verify_dedicated_irqs"
                    )
                    self.assertNotEqual(unreadable.returncode, 0)
                    self.assertIn("lacks readable", unreadable.stderr)
                finally:
                    aff_file.chmod(0o644)

            # Missing smp_affinity_list for one enumerated IRQ fails closed rather than skipping,
            # and does not create the missing file inside /proc/irq/<irq>/.
            missing_aff = procfs / "irq/41/smp_affinity_list"
            missing_aff.unlink()
            partial_missing = self._run_setup_helper(
                sysfs, procfs, "partition_cpus && assign_and_verify_dedicated_irqs"
            )
            self.assertNotEqual(partial_missing.returncode, 0)
            self.assertIn("lacks readable", partial_missing.stderr)
            self.assertIn("1/2 verified", partial_missing.stderr)
            self.assertFalse(missing_aff.exists())

            # All enumerated IRQs missing smp_affinity_list fails closed (0 verified).
            (procfs / "irq/42/smp_affinity_list").unlink()
            all_missing = self._run_setup_helper(
                sysfs, procfs, "partition_cpus && assign_and_verify_dedicated_irqs"
            )
            self.assertNotEqual(all_missing.returncode, 0)
            self.assertIn("0/2 verified", all_missing.stderr)

            # Empty msi_irqs directories (zero enumerated IRQs) succeed cleanly.
            (sysfs / "class/nvme/nvme0/device/msi_irqs/41").unlink()
            (sysfs / "class/net/eth0/device/msi_irqs/42").unlink()
            empty_irqs = self._run_setup_helper(
                sysfs, procfs, "partition_cpus && assign_and_verify_dedicated_irqs"
            )
            self.assertEqual(empty_irqs.returncode, 0, msg=empty_irqs.stderr)

            # Non-numeric MSI IRQ entry fails closed with 0 verified.
            (sysfs / "class/nvme/nvme0/device/msi_irqs/bogus").write_text("", encoding="utf-8")
            bad_irq_name = self._run_setup_helper(
                sysfs, procfs, "partition_cpus && assign_and_verify_dedicated_irqs"
            )
            self.assertNotEqual(bad_irq_name.returncode, 0)
            self.assertIn("invalid NIC/NVMe MSI IRQ name", bad_irq_name.stderr)
            self.assertIn("0/1 verified", bad_irq_name.stderr)

    def test_irq_affinity_skips_kernel_managed_eio_vectors_while_failing_closed_on_other_irqs(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sysfs = root / "sys"
            procfs = root / "proc"
            shim_dir = root / "bin"
            self._write_irq_python_shim(shim_dir)

            (sysfs / "devices/system/cpu/cpu0/topology").mkdir(parents=True)
            (sysfs / "devices/system/cpu/cpu1/topology").mkdir(parents=True)
            (sysfs / "devices/system/cpu/online").write_text("0-23\n", encoding="utf-8")
            (sysfs / "devices/system/cpu/cpu0/topology/thread_siblings_list").write_text(
                "0\n", encoding="utf-8"
            )
            (sysfs / "devices/system/cpu/cpu1/topology/thread_siblings_list").write_text(
                "1\n", encoding="utf-8"
            )
            (sysfs / "class/nvme/nvme0/device/msi_irqs").mkdir(parents=True)
            (sysfs / "class/net/eth0/device/msi_irqs").mkdir(parents=True)
            (sysfs / "class/nvme/nvme0/device/msi_irqs/41").write_text("", encoding="utf-8")
            (sysfs / "class/nvme/nvme0/device/msi_irqs/43").write_text("", encoding="utf-8")
            (sysfs / "class/nvme/nvme0/device/msi_irqs/44").write_text("", encoding="utf-8")
            (sysfs / "class/net/eth0/device/msi_irqs/42").write_text("", encoding="utf-8")

            for irq in ("41", "42", "43", "44"):
                (procfs / f"irq/{irq}").mkdir(parents=True)
                (procfs / f"irq/{irq}/smp_affinity_list").write_text("0-23\n", encoding="utf-8")
                (procfs / f"irq/{irq}/effective_affinity_list").write_text("0-7\n", encoding="utf-8")

            base_env = {
                "PATH": f"{shim_dir}{os.pathsep}{os.environ.get('PATH', '')}",
                "TEST_EIO_PATH": str(procfs / "irq/41/smp_affinity_list"),
                "TEST_EPERM_PATH": str(procfs / "irq/44/smp_affinity_list"),
            }

            # Verify direct write_irq_affinity exit codes: EIO and EPERM return 2 (managed),
            # while EACCES returns 1 (hard failure).
            for env_key, irq, expected_rc in (
                ("TEST_EIO_PATH", "41", 2),
                ("TEST_EPERM_PATH", "44", 2),
                ("TEST_EACCES_PATH", "42", 1),
            ):
                aff = procfs / f"irq/{irq}/smp_affinity_list"
                res = self._run_setup_helper(
                    sysfs,
                    procfs,
                    f'write_irq_affinity "{aff}" 18',
                    extra_env={"PATH": base_env["PATH"], env_key: str(aff)},
                )
                self.assertEqual(res.returncode, expected_rc, msg=f"{env_key}: {res.stderr}")

            # Managed NVMe IRQs 41 (EIO) and 44 (EPERM) are skipped cleanly, while non-managed
            # NIC IRQ 42 and NVMe IRQ 43 get consecutive IRQ_CPUS (18, 19).
            ok = self._run_setup_helper(
                sysfs,
                procfs,
                "partition_cpus && assign_and_verify_dedicated_irqs",
                extra_env=base_env,
            )
            self.assertEqual(ok.returncode, 0, msg=ok.stderr)
            self.assertEqual(
                (procfs / "irq/42/smp_affinity_list").read_text(encoding="utf-8").strip(), "18"
            )
            self.assertEqual(
                (procfs / "irq/43/smp_affinity_list").read_text(encoding="utf-8").strip(), "19"
            )

            # Non-managed NIC IRQ 42 clamped to overlapping smp_affinity_list (0-7) still fails closed.
            bad_overlap = self._run_setup_helper(
                sysfs,
                procfs,
                "partition_cpus && assign_and_verify_dedicated_irqs",
                extra_env={
                    **base_env,
                    "TEST_CLAMP_PATH": str(procfs / "irq/42/smp_affinity_list"),
                },
            )
            self.assertNotEqual(bad_overlap.returncode, 0)
            self.assertIn("overlaps BENCH_CPUS", bad_overlap.stderr)

            # Non-managed NIC IRQ 42 failing with EACCES still fails closed.
            bad_eacces = self._run_setup_helper(
                sysfs,
                procfs,
                "partition_cpus && assign_and_verify_dedicated_irqs",
                extra_env={
                    **base_env,
                    "TEST_EACCES_PATH": str(procfs / "irq/42/smp_affinity_list"),
                },
            )
            self.assertNotEqual(bad_eacces.returncode, 0)
            self.assertIn("failed to write", bad_eacces.stderr)

            # All-managed enumeration (IRQ 41 EIO + IRQ 44 EPERM) still succeeds cleanly.
            (sysfs / "class/net/eth0/device/msi_irqs/42").unlink()
            (sysfs / "class/nvme/nvme0/device/msi_irqs/43").unlink()
            all_managed = self._run_setup_helper(
                sysfs,
                procfs,
                "partition_cpus && assign_and_verify_dedicated_irqs",
                extra_env=base_env,
            )
            self.assertEqual(all_managed.returncode, 0, msg=all_managed.stderr)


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
            nvme0 = tmp_path / "nvme0"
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
                    "--nvme-dirs",
                    str(nvme0),
                ]
            )
            stdout_buf = io.StringIO()
            with (
                mock.patch.object(run_suite.shutil, "disk_usage", return_value=ample),
                contextlib.redirect_stdout(stdout_buf),
            ):
                self.assertEqual(run_suite.cmd_check_paired_retention(cli_args), 0)
            self.assertEqual(stdout_buf.getvalue().strip(), "true")

            # Removed unused flags must no longer be accepted.
            for removed_flag in ("--base-target-dir", "--head-target-dir", "--suite"):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    run_suite.build_parser().parse_args(
                        ["check-paired-retention", "--nvme-dirs", str(nvme0), removed_flag, "x"]
                    )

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
    def _run_build(
        self,
        manifest_text: str,
        extra_cli: list[str],
        *,
        include_tier_workload: bool = True,
    ) -> list[list[str]]:
        with tempfile.TemporaryDirectory() as tmp:
            repo_root = Path(tmp) / "repo"
            out_dir = Path(tmp) / "out"
            bins_src = repo_root / "bench/src/bin"
            bins_src.mkdir(parents=True)
            if include_tier_workload:
                (bins_src / "tier_workload.rs").write_text("", encoding="utf-8")
            (repo_root / "bench/Cargo.toml").write_text(manifest_text, encoding="utf-8")

            fake_target = Path(tmp) / "target"
            fake_target.mkdir()
            calls: list[list[str]] = []
            built_bins = (
                ("cold_reads", "disk_restart", "tier_workload")
                if include_tier_workload
                else ("cold_reads", "disk_restart")
            )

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
                for name in built_bins:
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
            self.assertEqual(
                {p.name for p in out_dir.iterdir()},
                {*built_bins, "bench-cache_paths"},
            )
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

    def test_omits_tier_workload_bin_when_source_is_absent(self) -> None:
        manifest = "[features]\ndefault = [\"mimalloc\"]\n"

        present_calls = self._run_build(manifest, [], include_tier_workload=True)
        self.assertEqual(
            present_calls[0],
            ["--bin", "cold_reads", "--bin", "disk_restart", "--bin", "tier_workload"],
        )

        absent_calls = self._run_build(manifest, [], include_tier_workload=False)
        self.assertEqual(
            absent_calls[0],
            ["--bin", "cold_reads", "--bin", "disk_restart"],
        )
        self.assertNotIn("tier_workload", absent_calls[0])


if __name__ == "__main__":
    unittest.main()
