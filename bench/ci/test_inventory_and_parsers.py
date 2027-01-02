"""Benchmark inventory, parser and workflow policy tests."""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

# Direct module selection from the repository root bypasses discovery's search path.
if __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import binaries
import compare
import inventory
import parsers
import reports
import workflow_policy
from test_support import (
    CI_DIR,
    FE898A0_CACHE_PATHS_IDS,
    FE898A0_RETIRED_WORKLOAD_CASES,
    FE898A0_SHARED_READS_IDS,
    RUN_SUITE_PATH,
    make_full_v2_records,
    make_results_payload,
    run_suite,
    write_executable,
)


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


class TestExpectedIdContracts(unittest.TestCase):
    def test_pre_full_pool_divan_listing_only_exempts_the_base(self) -> None:
        current = make_full_v2_records(suite="micro")
        previous = [r for r in current if "/full_pool_" not in r["id"]]
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp)
            write_executable(
                target / "bench-cache_paths",
                f"""#!{sys.executable}
print("cache_paths")
print("├─ distinct_try_read_memory_hit")
print("╰─ known_files_lookup_64k")
""",
            )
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
            write_executable(
                target / "bench-cache_paths",
                f"""#!{sys.executable}
print("├─ full_pool_try_read_memory_hit")
print("╰─ known_files_lookup_64k")
""",
            )
            self.assertEqual(binaries.detect_target_schema_version(target, previous), 4)
        base = make_results_payload("old", previous, suite="all", workload_schema_version=4)
        head = make_results_payload("new", current, suite="all")
        summary, _ = compare.compare_payloads(base, head)
        self.assertEqual(summary["new"], 8)
        self.assertEqual(summary["missing"], 0)
        with self.assertRaisesRegex(ValueError, "clock_hot_scan"):
            compare.compare_payloads(head, base)
        slower = [
            dict(r, value=r["value"] * (0.5 if r["higher_is_better"] else 2)) if r["id"] in added else r
            for r in current
        ]
        summary, _ = compare.compare_payloads(head, make_results_payload("slow", slower, suite="all"))
        self.assertEqual(summary["regressions"], 7)

    def test_schema_five_listing_exempts_only_new_microbenchmarks(self) -> None:
        current = make_full_v2_records(suite="micro")
        previous = [r for r in current if r["id"] not in inventory.SCHEMA_V6_ADDED_IDS]
        for marker in ("", "clock_evict", "object_store_get_stream_warm_33m"):
            with self.subTest(marker=marker), tempfile.TemporaryDirectory() as tmp:
                target = Path(tmp)
                write_executable(
                    target / "bench-cache_paths",
                    f"""#!{sys.executable}
print("├─ full_pool_try_read_memory_hit")
print("├─ known_files_lookup_64k")
print("├─ known_files_open_64k")
print("╰─ {marker}")
""",
                )
                version = binaries.detect_target_schema_version(target, previous)
                self.assertEqual(version, 6 if marker else 5)
                base = make_results_payload(
                    "old",
                    previous,
                    suite="micro",
                    workload_schema_version=version,
                    allow_missing=True,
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

    def test_sparse_schema_for_smoke_full_and_paired_bases(self) -> None:
        for smoke in (False, True):
            for competitors in (False, True):
                with self.subTest(smoke=smoke, competitors=competitors):
                    flags = dict(smoke=smoke, include_competitors=competitors)
                    current = make_full_v2_records(**flags)
                    added = {
                        r["id"]
                        for r in current
                        if "ranges" in r["id"] and r["id"] != "micro/cache_paths/object_store_get_ranges_warm"
                    }
                    self.assertEqual(len(added), 34 if competitors else 22)
                    if competitors:
                        self.assertEqual(added, inventory.SCHEMA_ADDED_BY_VERSION[7])
                    previous = [r for r in current if r["id"] not in added]
                    base = make_results_payload("base", previous, suite="all", workload_schema_version=6, **flags)
                    head = make_results_payload("head", current, suite="all", **flags)
                    summary, _ = compare.compare_payloads(base, head, paired_base_payload=base)
                    self.assertEqual(summary["missing"], 0)
                    self.assertEqual(summary["new"], len(added))
                    for rec_id in added:
                        with self.assertRaisesRegex(ValueError, rec_id):
                            inventory.validate_suite_completeness(
                                head["system"], [r for r in current if r["id"] != rec_id], "head"
                            )

    def test_sparse_binary_markers_distinguish_schema_six_from_seven(self) -> None:
        for name, old, marker in (
            (
                "bench-cache_paths",
                "├─ known_files_lookup_64k full_pool_try_read_memory_hit known_files_open_64k clock_evict",
                "object_store_get_ranges_sparse_warm",
            ),
            ("bench-shared_reads", "├─ client_reads_warm_disk client_reads_cold_staged", "client_get_ranges_hot"),
            ("cold_reads", "Usage: cold_reads --read-bytes", "--sparse-gap"),
            ("tier_workload", "Usage: tier_workload clock-hot-scan", "sparse-ranges"),
        ):
            for version, output in ((6, old), (7, f"{old} {marker}")):
                with self.subTest(name=name, version=version), tempfile.TemporaryDirectory() as tmp:
                    write_executable(Path(tmp) / name, f"#!{sys.executable}\nprint({output!r})\n")
                    self.assertEqual(binaries.detect_target_schema_version(Path(tmp), []), version)

    def test_sparse_requests_validate_geometry_and_source_counts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tier.json"
            for smoke, ops in ((True, 2), (False, 32)):
                for gap, base, gets, fetched in (
                    ("bridge", False, 8, 32_768),
                    ("split", False, 8, 32_768),
                    ("bridge", True, 8, 32_768),
                    ("split", True, 8, 32_768),
                    ("bridge", True, 2, 8 << 20),
                ):
                    case = f"net_get_ranges_{gap}"
                    row = wl_row(
                        case, ops=ops, asked_bytes=ops * 32_768, source_gets=ops * gets, fetched_bytes=ops * fetched
                    )
                    path.write_text(json.dumps([row]))
                    records = parsers.parse_tier_workload_json(path, smoke=smoke, allow_missing=base)
                    self.assertEqual(
                        {r["id"] for r in records}, {f"workloads/{case}/{m}" for m in ("p50_ns", "p99_ns")}
                    )
                    self.assertEqual(records[0]["details"]["fetched_bytes"], row["fetched_bytes"])
                    system = make_results_payload("test", records)["system"]
                    summary = reports.render_summary_markdown(system, records, 1.0)
                    self.assertIn(f"fetched/asked {fetched // 32_768}×", summary)
                    for key in ("ops", "asked_bytes", "source_gets", "fetched_bytes"):
                        for delta in (-1, 1):
                            path.write_text(json.dumps([row | {key: row[key] + delta}]))
                            with self.assertRaisesRegex(ValueError, case):
                                parsers.parse_tier_workload_json(path, smoke=smoke, allow_missing=base)

                for gap, base, gets, fetched in (
                    ("bridge", False, 2, 8 << 20),
                    ("split", True, 2, 8 << 20),
                    ("bridge", True, 8, 8 << 20),
                    ("bridge", True, 2, 32_768),
                ):
                    case = f"net_get_ranges_{gap}"
                    row = wl_row(
                        case, ops=ops, asked_bytes=ops * 32_768, source_gets=ops * gets, fetched_bytes=ops * fetched
                    )
                    path.write_text(json.dumps([row]))
                    with self.assertRaisesRegex(ValueError, case):
                        parsers.parse_tier_workload_json(path, smoke=smoke, allow_missing=base)

    def test_sparse_nvme_cases_use_request_latency_and_logical_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cold.csv"
            for smoke in (True, False):
                cases = inventory.build_cold_read_cases(smoke=smoke, include_competitors=True)
                sparse = [case for case in cases if case.sparse_gap]
                self.assertEqual(len(sparse), 8)
                parsed = set()
                for case in sparse:
                    self.assertEqual(case.striped, case.label.startswith("t4-striped-"))
                    self.assertEqual((case.blocks, case.in_flight, case.passes), (8, 1, 1) if smoke else (2048, 1, 3))
                    csv = (
                        "cache,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p99_us,max_us,"
                        "misses,wrong,source_gets,read_bytes,cpu_seconds,sparse_gap\n"
                    ) + "".join(
                        f"{case.cache_kind},{i},{case.blocks},1,0.5,0.1,65,250,400,0,0,0,4096,0.05,{case.sparse_gap}\n"
                        for i in range(case.passes)
                    )
                    path.write_text(csv)
                    rows = parsers.parse_cold_reads_csv(path, case)
                    parsed.update(r["id"] for r in rows)
                    by_metric = {r["metric"]: r for r in rows}
                    self.assertEqual(by_metric["p50_ns"]["details"]["ranges_per_request"], 8)
                    self.assertTrue(inventory.is_informational_record(by_metric["cpu_s_per_gb"]))
                    self.assertFalse(inventory.is_informational_record(by_metric["p50_ns"]))
                    self.assertAlmostEqual(by_metric["cpu_s_per_gb"]["value"], 0.05e9 / (case.blocks * 4096), places=5)
                    path.write_text(csv.replace(f",{case.sparse_gap}\n", ",\n", 1))
                    with self.assertRaisesRegex(RuntimeError, "sparse_gap"):
                        parsers.parse_cold_reads_csv(path, case)
                self.assertEqual(parsed, {rid for rid in inventory.SCHEMA_V7_ADDED_IDS if rid.startswith("nvme/")})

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
        self.assertEqual(inventory.WORKLOAD_SCHEMA_VERSION, 7)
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
                "micro/cache_paths/object_store_get_ranges_sparse_cold/Bridge",
                "micro/cache_paths/object_store_get_ranges_sparse_cold/Split",
                "micro/cache_paths/object_store_get_ranges_sparse_warm/Bridge",
                "micro/cache_paths/object_store_get_ranges_sparse_warm/Split",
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
                "micro/shared_reads/client_get_ranges_hot/bridge",
                "micro/shared_reads/client_get_ranges_hot/split",
            },
        )
        expected_retired = {
            f"workloads/{case}/{m}" for case in FE898A0_RETIRED_WORKLOAD_CASES for m in ("p50_ns", "p99_ns")
        } | {f"workloads/compaction_path_churn/{m}" for m in ("gb_per_s", "durable_gb_per_s", "p99_ns", "shutdown_ms")}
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

    def test_shared_sparse_gap_ids(self) -> None:
        sample = """╰─ client_get_ranges_hot │ │ │ │ │
   ├─ Bridge  10 us │ 60 us │ 20 us │ 30 us │ 100 │ 1600
   ╰─ Split   10 us │ 60 us │ 20 us │ 30 us │ 100 │ 1600
"""
        rows = parsers.parse_divan_output("shared_reads", sample)
        self.assertEqual({row["id"] for row in rows}, inventory.SCHEMA_V7_SHARED_READS)

    def test_full_pool_and_fixed_thread_client_metrics(self) -> None:
        full = parsers.parse_divan_output(
            "cache_paths",
            """╰─ full_pool_try_read_memory_hit │ │ │ │ │
   ╰─ 4096 │ │ │ │ │
      ├─ t=1  10 ns │ 60 ns │ 20 ns │ 30 ns │ 2 │ 4
      ╰─ t=16  10 ns │ 60 ns │ 20 ns │ 30 ns │ 2 │ 4
""",
        )
        shared = parsers.parse_divan_output(
            "shared_reads",
            """├─ client_reads_hot_contended │ │ │ │ │
│  ╰─ 4096  10 ns │ 60 ns │ 20 ns │ 30 ns │ 2 │ 4
╰─ client_reads_hot │ │ │ │ │
   ╰─ 4096  10 ns │ 60 ns │ 20 ns │ 30 ns │ 2 │ 4
""",
        )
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
        header = (
            "cache,pass,blocks,in_flight,read_bytes,seconds,gb_per_s,source_gets,misses,wrong,p50_us,p99_us,max_us\n"
        )
        first = "t4,0,8,4,1048576,1,3,0,0,0,1,2,3\n"
        last = "T4,1,8,4,1048576,1,4,0,0,0,1,2,3\n"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cold.csv"
            path.write_text(header + first + last)
            self.assertEqual(parsers.parse_cold_reads_csv(path, case)[0]["value"], 4)
            for rows, error in (
                (first, "passes"),
                (first + last + last, "passes"),
                (last + first, "pass="),
                (first + first, "pass="),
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
                (first + last + last, "restarts"),
                (last + first, "restart="),
                (first + first, "restart="),
                (first.replace(",8,", ",9,") + last, "blocks"),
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
            self.assertAlmostEqual(tp_by_id["nvme/cold_reads/t4/cpu_s_per_gb"]["value"], 0.025, places=4)
            self.assertFalse(inventory.is_informational_record(tp_by_id["nvme/cold_reads/t4/cpu_s_per_gb"]))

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
                {
                    "nvme/cold_reads/t4-qd1-4k/p50_ns",
                    "nvme/cold_reads/t4-qd1-4k/p99_us",
                    "nvme/cold_reads/t4-qd1-4k/cpu_s_per_gb",
                },
            )
            cpu = qd1_by_id["nvme/cold_reads/t4-qd1-4k/cpu_s_per_gb"]
            self.assertAlmostEqual(cpu["value"], 0.0041e9 / (512 * 4096), places=6)
            self.assertTrue(inventory.is_informational_record(cpu))
            self.assertEqual(qd1_by_id["nvme/cold_reads/t4-qd1-4k/p50_ns"]["value"], 62400.0)
            self.assertEqual(qd1_by_id["nvme/cold_reads/t4-qd1-4k/p50_ns"]["details"]["mean_ns"], 64800.0)
            self.assertFalse(inventory.is_informational_record(qd1_by_id["nvme/cold_reads/t4-qd1-4k/p50_ns"]))

            # 4. Integrity failures (`misses`, `wrong`, `source_gets` on T4) fail closed.
            for misses, wrong, gets in ((1, 0, 0), (0, 1, 0), (0, 0, 1)):
                bad = tmp_path / "bad.csv"
                bad.write_text(
                    "variant,cache,pass,blocks,in_flight,seconds,gb_per_s,source_gets,"
                    "misses,wrong,p50_us,p99_us,max_us\n"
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
            self.assertEqual(
                inventory.SCHEMA_V3_ADDED_IDS, {r["id"] for r in records if not inventory.is_informational_record(r)}
            )
            for invalid in (
                {"resident_paths": 0},
                {"resident_paths": 129},
                {"durable_gb_per_s": None},
                {"durable_gb_per_s": 1.8},
                {"p99_ns": 0},
                {"shutdown_ms": None},
                {"source_gets": 127},
                {"fetched_bytes": 1},
                {"asked_bytes": 0, "fetched_bytes": 0},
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
            self.assertFalse(inventory.is_informational_record(by_id["workloads/net_straggler_raced/p99_ns"]))
            self.assertTrue(inventory.is_informational_record(by_id["workloads/compaction_path_churn/p99_ns"]))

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


class TestWorkflowPolicy(unittest.TestCase):
    def test_paths_for_production_and_harness_runs(self) -> None:
        for path in (
            "src/cache/t4_caching/file_handle.rs",
            "src/lib.rs",
            "src/io/file_system.rs",
            "src/simulator.rs",
            "src/cache/test_waker_impl.rs",
            "src/io/test_schedule_extra/run.rs",
            "src/cache/fuzzing_support.rs",
            "src/cache/tests_support/helpers.rs",
            "Cargo.toml",
            "Cargo.lock",
        ):
            with self.subTest(path=path):
                self.assertTrue(workflow_policy.is_bench_relevant_path(path))
                self.assertFalse(workflow_policy.is_bench_harness_path(path))
        for path in (
            "bench/src/bin/disk_restart.rs",
            "bench/ci/run-suite.py",
            "bench/ci/workflow_policy.py",
            "bench/ci/test_setup.sh",
            "bench/benches/cache_paths.rs",
            ".github/workflows/benchmarks.yml",
        ):
            with self.subTest(path=path):
                self.assertTrue(workflow_policy.is_bench_relevant_path(path))
                self.assertTrue(workflow_policy.is_bench_harness_path(path))
        for path in (
            "README.md",
            "tests/integration.rs",
            "fuzz/Cargo.toml",
            ".github/workflows/benchmarks-trigger.yml",
            "bench/baselines/c781563-v0.3.2.json",
            "bench/ci/test_run_suite.py",
            "bench/ci/test_new.py",
            "src/sim/driver.rs",
            "src/io/file_system/simulated.rs",
            "src/io/simulated.rs",
            "src/io/test_schedule/mod.rs",
            "src/cache/t4_caching/shared_scenario/run.rs",
            "src/cache/t4_caching/shared_fuzzing/sub/run.rs",
            "src/cache/test_waker.rs",
            "src/cache/storage/persistence/tests.rs",
            "src/cache/foo/loom_tests.rs",
            "src/cache/storage/memory/shuttle_tests.rs",
            "src/cache/any_tests.rs",
            "src/cache/storage/cache_store/fuzzing.rs",
            "src/cache/storage/persistence/replay_oracle.rs",
            "src/cache/t4_caching/tests/reads.rs",
            "src/cache/remote_tests/api.rs",
            "src/cache/fuzzing/input.rs",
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
                with (
                    mock.patch.object(sys, "stdin", io.StringIO(raw)),
                    contextlib.redirect_stdout(io.StringIO()) as out,
                ):
                    self.assertEqual(args.func(args), 0)
                self.assertEqual(out.getvalue().strip(), expected)

    def test_only_exact_stable_release_names_reach_git_describe(self) -> None:
        tags = [
            "v0.4.0",
            "v10.21.32",
            "v1.0",
            "v1.0.0-rc1",
            "v1.0.0-alpha",
            "v1.0.0-beta.2",
            "v1.0.0+build",
            "version",
            "v1x0x0",
            "v1.2.3.4",
        ]
        with mock.patch.object(subprocess, "check_output", side_effect=["\n".join(tags), "v0.4.0\n"]) as git:
            self.assertEqual(workflow_policy.resolve_release_tag("main"), "v0.4.0")
        self.assertEqual(git.call_args_list[0].args[0], ["git", "tag", "--merged", "main", "--list", "v*"])
        self.assertEqual(
            git.call_args.args[0],
            [
                "git",
                "describe",
                "--tags",
                "--abbrev=0",
                "--match=v0.4.0",
                "--match=v10.21.32",
                "main",
            ],
        )

    @unittest.skipUnless(shutil.which("git"), "Git is absent from some Nix environments")
    def test_release_cli_prefers_nearest_reachable_stable_tag(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = {"PATH": os.environ["PATH"], "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}

            def git(*args: str) -> None:
                subprocess.run(
                    ["git", "-c", "user.name=Test", "-c", "user.email=test@example.org", *args],
                    cwd=tmp,
                    env=env,
                    check=True,
                )

            def release(ref: str) -> str:
                return subprocess.check_output(
                    [sys.executable, "-B", str(RUN_SUITE_PATH), "resolve-release-tag", ref],
                    text=True,
                    cwd=tmp,
                    env=env,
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

    @unittest.skipUnless(
        (CI_DIR.parent.parent / ".github/workflows/benchmarks.yml").is_file(), "requires repo workflow files"
    )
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
        phases = main[main.index("- name: Precondition paired") : main.index("- name: Clean up paired")]
        self.assertEqual(phases.count("--keep-temp-dirs"), 3)
        self.assertNotIn("rm -rf", phases)


if __name__ == "__main__":
    unittest.main()
