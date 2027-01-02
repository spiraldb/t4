"""Verify cold reads and disk fixture compatibility."""

from __future__ import annotations

import itertools
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

if __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import compare
import inventory
import nvme
import parsers
from test_support import make_results_payload, rec


class ColdReadTests(unittest.TestCase):
    def test_pass_count_and_sparse_request_count(self) -> None:
        for smoke, competitors in itertools.product((True, False), repeat=2):
            cases = inventory.build_cold_read_cases(smoke=smoke, include_competitors=competitors)
            for case in cases:
                with self.subTest(smoke=smoke, label=case.label):
                    self.assertEqual(case.passes, 1 if smoke else 3)
                    if case.sparse_gap:
                        self.assertEqual(case.blocks, 8 if smoke else 2048)
                        self.assertEqual(case.blocks // 8, 1 if smoke else 256)

    def test_median_pass_keeps_cpu_and_tail_with_the_primary_measure(self) -> None:
        header = (
            "cache,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p50_ns,p99_us,max_us,"
            "cpu_seconds,source_gets,misses,wrong,read_bytes,sparse_gap\n"
        )
        # The middle duration and the middle p50 belong to different passes.
        samples = (
            "0.93,18.41,70,70000,130,170,0.4",
            "0.90,19.09,60,60000,120,160,0.3",
            "1.02,16.88,50,,140,180,0.5",
        )
        cases = inventory.build_cold_read_cases(smoke=False, include_competitors=False)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cold.csv"
            for case, order in itertools.product(cases, itertools.permutations(samples)):
                with self.subTest(label=case.label, order=order):
                    read_bytes = case.read_bytes or 1_048_576
                    csv = header + "".join(
                        f"T4,{i},{case.blocks},{case.in_flight},{sample},0,0,0,{read_bytes},{case.sparse_gap or ''}\n"
                        for i, sample in enumerate(order)
                    )
                    path.write_text(csv)
                    primary, cpu, tail = parsers.parse_cold_reads_csv(path, case)
                    if case.latency_primary:
                        self.assertEqual(primary["value"], 60_000)
                        self.assertEqual(primary["details"]["pass"], order.index(samples[1]))
                        profile = primary["details"]["pass_p50_ns"]
                        self.assertEqual(profile, [(70_000, 60_000, 50_000)[samples.index(s)] for s in order])
                        self.assertEqual((cpu["details"]["cpu_seconds"], tail["value"]), (0.3, 120))
                    else:
                        self.assertEqual(primary["value"], 18.41)
                        self.assertEqual(primary["details"]["pass"], order.index(samples[0]))
                        self.assertEqual((cpu["details"]["cpu_seconds"], tail["value"]), (0.4, 130))

    def test_invalid_outlier_fails_the_case(self) -> None:
        case = inventory.ColdReadCase("t4", "t4", 8, 4, 3)
        csv = (
            "cache,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p99_us,max_us,source_gets,misses,wrong\n"
            "T4,0,8,4,1,3,40,50,70,0,0,0\n"
            "T4,1,8,4,2,2,40,50,70,0,0,0\n"
            "T4,2,8,4,{seconds},1,40,50,70,{gets},0,0\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cold.csv"
            path.write_text(csv.format(seconds=3, gets=1))
            with self.assertRaisesRegex(RuntimeError, "unexpected T4"):
                parsers.parse_cold_reads_csv(path, case)
            path.write_text(csv.format(seconds="nan", gets=0))
            with self.assertRaisesRegex(ValueError, "seconds"):
                parsers.parse_cold_reads_csv(path, case)


class WarmDiskGeometryTests(unittest.TestCase):
    def test_only_the_pool_transition_rescales_warm_disk(self) -> None:
        ids = [f"micro/shared_reads/client_reads_warm_disk/{size}" for size in (4096, 1048576)]
        ids.append("micro/shared_reads/client_reads_hot/4096")
        for base, head in ((1, 7), (2, 7), (3, 4), (2, 2), (2, 3), (4, 7), (7, 7), (7, 8)):
            with self.subTest(base=base, head=head):
                before = make_results_payload("base", [rec(rid) for rid in ids], workload_schema_version=base)
                after = make_results_payload("head", [rec(rid, 123) for rid in ids], workload_schema_version=head)
                summary, markdown = compare.compare_payloads(before, after)
                changed = base < 4 <= head
                self.assertEqual(summary["regressions"], 1 if changed else 3)
                self.assertEqual(summary["rescaled"], 2 if changed else 0)
                if changed:
                    self.assertIn("1->4 files of 24 MiB", markdown)
                    for row in summary["comparisons"][:2]:
                        self.assertFalse(row["gated"])
                        self.assertIsNone(row["delta_pct"])

    def test_invalid_schema_cannot_exempt_a_regression(self) -> None:
        rid = "micro/shared_reads/client_reads_warm_disk/4096"
        base = make_results_payload("base", [rec(rid)], workload_schema_version=True)
        head = make_results_payload("head", [rec(rid, 120)])
        with self.assertRaisesRegex(ValueError, "workload_schema_version"):
            compare.compare_payloads(base, head)

    def test_paired_drift_requires_compatible_files(self) -> None:
        rid = "micro/shared_reads/client_reads_warm_disk/1048576"
        pooled = make_results_payload("head", [rec(rid, 120)])
        prior = make_results_payload("anchor", [rec(rid, 100)], workload_schema_version=2)
        current = make_results_payload("anchor", [rec(rid, 100)])
        old_pair = make_results_payload("base", [rec(rid, 120)], workload_schema_version=3)
        for anchor, pair, status in (
            (prior, current, "rescaled"),
            (current, old_pair, "regression"),
            (current, current, "regression"),
            (current, pooled, "preexisting_drift"),
        ):
            summary, _ = compare.compare_payloads(anchor, pooled, paired_base_payload=pair)
            self.assertEqual(summary["comparisons"][0]["status"], status)


class PreconditionTests(unittest.TestCase):
    def test_settle_once_after_all_large_writes(self) -> None:
        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.dict(os.environ, clear=True),
            mock.patch.object(nvme.shutil, "disk_usage", return_value=mock.Mock(free=10 << 30)),
            mock.patch.object(nvme.os, "urandom", side_effect=bytes),
            mock.patch.object(nvme.os, "write", side_effect=lambda fd, part: len(part)),
            mock.patch.object(nvme.os, "fsync") as fsync,
            mock.patch.object(nvme.os, "sync") as sync,
            mock.patch.object(nvme.time, "sleep") as sleep,
        ):
            dirs = [Path(tmp) / str(i) for i in range(2)]
            calls = mock.Mock()
            calls.attach_mock(fsync, "fsync")
            calls.attach_mock(sync, "sync")
            calls.attach_mock(sleep, "sleep")
            nvme.precondition_nvme_dirs(dirs, total_mib=2048, min_free_after_gib=0, require_preconditioned=True)
            self.assertEqual(
                calls.mock_calls,
                [mock.call.fsync(mock.ANY), mock.call.fsync(mock.ANY), mock.call.sync(), mock.call.sleep(15)],
            )
            calls.reset_mock()
            os.environ["T4_BENCH_NVME_SETTLE_SECONDS"] = "0"
            nvme.precondition_nvme_dirs(dirs, total_mib=2048, min_free_after_gib=0)
            sync.assert_called_once()
            sleep.assert_not_called()
            calls.reset_mock()
            os.environ["T4_BENCH_NVME_SETTLE_SECONDS"] = "5"
            nvme.precondition_nvme_dirs(dirs, total_mib=2, min_free_after_gib=0)
            sync.assert_not_called()
            sleep.assert_not_called()
