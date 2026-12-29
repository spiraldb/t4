"""Comparison gates and merge queue transitions."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from typing import Any

# Direct module selection from the repository root bypasses discovery's search path.
if __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import binaries
import compare
import inventory
from test_support import (
    CI_DIR,
    FE898A0_CACHE_PATHS_IDS,
    FE898A0_RETIRED_WORKLOAD_CASES,
    FE898A0_SHARED_READS_IDS,
    make_full_v2_records,
    make_results_payload,
    rec,
    run_suite,
)


# A full checkout must fail if the baseline directory disappears.
requires_baselines = unittest.skipUnless(
    (CI_DIR.parent / "baselines").is_dir() or (CI_DIR.parent.parent / "Cargo.toml").is_file(),
    "requires benchmark baselines",
)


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

    def test_nvme_geometry_must_match_across_all_reported_runs(self) -> None:
        rows = [rec("micro/cache_paths/warm_ram_read/4096")]
        legacy = make_results_payload("legacy", rows)
        geometry = {"nvme_topology": "independent", "raw_nvme_count": 3}
        current = make_results_payload("current", rows, **geometry)
        compare.compare_payloads(legacy, current, paired_base_payload=current)
        for key, values in (
            ("nvme_topology", ["raid0", " ", None, 3]),
            ("raw_nvme_count", [2, -1, 3.0, True, "3", None]),
        ):
            for value in values:
                other = make_results_payload("other", rows, **{**geometry, key: value})
                for base, head, paired in (
                    (current, other, None), (other, current, None),
                    (legacy, current, other), (current, legacy, other),
                ):
                    with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, key):
                        compare.compare_payloads(base, head, paired_base_payload=paired)

    def test_expected_suite_checks_the_declaration_and_the_inventory(self) -> None:
        rows = make_full_v2_records(suite="micro")
        micro = make_results_payload("micro", rows, suite="micro")
        compare.compare_payloads(micro, micro, expected_suite="micro")
        wrong = make_results_payload("wrong", rows, suite="all")
        with self.assertRaisesRegex(ValueError, "mismatched suite"):
            compare.compare_payloads(wrong, wrong, expected_suite="micro")
        with self.assertRaisesRegex(ValueError, "missing required suite"):
            compare.compare_payloads(micro, micro, expected_suite="all")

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


if __name__ == "__main__":
    unittest.main()
