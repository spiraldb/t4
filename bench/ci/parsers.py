"""Parse Divan output and the CSV and JSON files from benchmark binaries."""

from __future__ import annotations

import csv
import json
import math
import re
from pathlib import Path
from typing import Any

from inventory import ColdReadCase, make_record, require_finite_float, require_positive_float

TIME_UNIT_TO_NS = {"ns": 1.0, "µs": 1_000.0, "us": 1_000.0, "ms": 1_000_000.0, "s": 1_000_000_000.0}


DIVAN_TIME_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*(ns|µs|us|ms|s)\s*$")
DIVAN_BRANCH_RE = re.compile(r"^(?P<prefix>[│\s]*)(?P<branch>[├╰]─)\s+(?P<rest>.*)$")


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
        for col_name, val_ns in (
            ("fastest", fastest_ns),
            ("slowest", slowest_ns),
            ("median", median_ns),
            ("mean", mean_ns),
        ):
            if not math.isfinite(val_ns) or val_ns < 0.0:
                raise ValueError(f"invalid divan {col_name} timing in {suite_name} line {line_no}: {raw_line!r}")

        leaf_name = " ".join(head_parts[:-2])
        if not leaf_name:
            raise ValueError(f"malformed divan leaf name in {suite_name} line {line_no}: {raw_line!r}")
        del group_stack[depth:]
        # Divan prints Rust variants. The shared client IDs use the CLI gap names.
        if group_stack == ["client_get_ranges_hot"]:
            leaf_name = leaf_name.lower()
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


def _extract_cold_reads_cpu_seconds(row: dict[str, str], label: str) -> float | None:
    """Extract high-resolution `CLOCK_PROCESS_CPUTIME_ID` `cpu_seconds` (schema v2+).

    Legacy v1 CSVs lack `cpu_seconds` and only expose 10 ms tick-quantized `/proc/self/stat`
    `user_cpu_ms + system_cpu_ms` from an un-reopened, log-less harness; do not synthesize a
    gated `cpu_s_per_gb` record from incommensurable `/proc/self/stat` ticks.
    """
    if cpu_raw := (row.get("cpu_seconds") or "").strip():
        return require_positive_float(float(cpu_raw), f"cold_reads {label} cpu_seconds")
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
    rows = _csv_rows(
        csv_path,
        {
            "cache",
            "pass",
            "blocks",
            "in_flight",
            "seconds",
            "gb_per_s",
            "source_gets",
            "misses",
            "wrong",
            "p50_us",
            "p99_us",
            "max_us",
        },
    )
    if not rows or len(rows) != case.passes:
        raise RuntimeError(f"cold_reads {suite_tag} expected {case.passes} passes, got {len(rows)}")

    read_bytes = case.read_bytes or 1_048_576
    # Rust prints the Debug name FoyerTuned for the CLI value foyer-tuned.
    expected_cache = case.cache_kind.replace("-", "").casefold()
    passes = []
    for index, row in enumerate(rows):
        label = f"cold_reads {suite_tag} pass {index}"
        expected = {"pass": index, "blocks": case.blocks, "in_flight": case.in_flight}
        if "read_bytes" in row or case.read_bytes is not None:
            expected["read_bytes"] = read_bytes
        _check_csv_fields(row, label, expected)
        if (row.get("sparse_gap") or None) != case.sparse_gap:
            raise RuntimeError(f"{label} expected sparse_gap={case.sparse_gap}, got {row.get('sparse_gap')!r}")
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

        passes.append(_cold_read_pass(row, case, read_bytes))

    # Pass zero also drops the page cache. Keep all metrics from one representative pass.
    ranked = sorted(passes, key=lambda sample: sample[0])
    _, records = ranked[len(ranked) // 2]
    if case.latency_primary:
        records[0]["details"]["pass_p50_ns"] = [p50 for p50, _ in passes]
    return records


def _cold_read_pass(row: dict[str, str], case: ColdReadCase, read_bytes: int) -> tuple[float, list[dict[str, Any]]]:
    suite_tag = case.label
    is_latency = case.latency_primary
    blocks, in_flight = case.blocks, case.in_flight
    p50_us = require_finite_float(float(row["p50_us"]), f"cold_reads {suite_tag} p50_us")
    p99_us = require_positive_float(float(row["p99_us"]), f"cold_reads {suite_tag} p99_us")
    max_us = require_finite_float(float(row["max_us"]), f"cold_reads {suite_tag} max_us")
    seconds = require_positive_float(float(row["seconds"]), f"cold_reads {suite_tag} seconds")
    cpu_seconds = _extract_cold_reads_cpu_seconds(row, suite_tag)
    base_details: dict[str, Any] = {
        "pass": int(row["pass"]),
        "blocks": blocks,
        "in_flight": in_flight,
        "seconds": seconds,
        "p50_us": p50_us,
        "p99_us": p99_us,
        "max_us": max_us,
        "source_gets": int(row["source_gets"]),
    }
    if cpu_seconds is not None:
        base_details["cpu_seconds"] = round(cpu_seconds, 6)

    records: list[dict[str, Any]] = []
    if is_latency:
        p50_ns_raw = (row.get("p50_ns") or "").strip()
        p50_ns = require_positive_float(
            float(p50_ns_raw) if p50_ns_raw else p50_us * 1_000.0, f"cold_reads {suite_tag} p50_ns"
        )
        rank = p50_ns
        details = {"read_bytes": read_bytes, **base_details}
        if case.sparse_gap:
            details.update(sparse_gap=case.sparse_gap, ranges_per_request=8)
        if mean_ns_raw := (row.get("mean_ns") or "").strip():
            details["mean_ns"] = round(require_positive_float(float(mean_ns_raw), f"cold_reads {suite_tag} mean_ns"), 1)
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
        rank = seconds
        gb_per_s = require_positive_float(float(row["gb_per_s"]), f"cold_reads {suite_tag} gb_per_s")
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
        cpu_s_per_gb = require_positive_float(cpu_seconds / gb_read, f"cold_reads {suite_tag} cpu_s_per_gb")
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
    return rank, records


def parse_disk_restart_csv(
    csv_path: Path, case_name: str, *, blocks: int, file_blocks: int, restarts: int
) -> list[dict[str, Any]]:
    rows = _csv_rows(
        csv_path,
        {
            "restart",
            "blocks",
            "file_blocks",
            "cache_files",
            "log_bytes",
            "drop_ms",
            "build_ms",
            "gets_after_build",
        },
    )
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
            raise RuntimeError(f"disk_restart {case_name} restart {row['restart']} issued {gets} unexpected refetches")

    def row_details(row: dict[str, str]) -> dict[str, Any]:
        return {k: int(row[k]) for k in ("blocks", "file_blocks", "cache_files", "log_bytes")}

    first, last = restart_rows[0], restart_rows[-1]
    build_ms = require_positive_float(float(last["build_ms"]), f"disk_restart {case_name} build_ms")
    last_drop_ms = (
        require_finite_float(float(last["drop_ms"]), f"disk_restart {case_name} drop_ms") if last["drop_ms"] else 0.0
    )
    first_build_ms = require_positive_float(float(first["build_ms"]), f"disk_restart {case_name} log_replay_ms")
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
        first_drop_ms = require_positive_float(float(first_drop_raw), f"disk_restart {case_name} drop_ms")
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


def _require_non_negative_int(val: object, label: str) -> int:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"{label} must be a finite non-negative integer, got {val!r}")
    if isinstance(val, float) and (not math.isfinite(val) or not val.is_integer()):
        raise ValueError(f"{label} must be a finite non-negative integer, got {val!r}")
    int_val = int(val)
    if int_val < 0:
        raise ValueError(f"{label} must be >= 0, got {val!r}")
    return int_val


def parse_tier_workload_json(
    json_path: Path, *, smoke: bool = False, allow_missing: bool = False
) -> list[dict[str, Any]]:
    data = json.loads(json_path.read_text(encoding="utf-8"))
    if not data:
        raise RuntimeError(f"tier_workload produced no rows in {json_path}")
    records: list[dict[str, Any]] = []

    def opt_float(item: dict[str, Any], key: str, case: str, *, positive: bool = False) -> float | None:
        raw = item.get(key)
        if raw is None:
            return None
        return (require_positive_float if positive else require_finite_float)(raw, f"tier_workload {case} {key}")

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

        if case.startswith(("warm_", "cold_point_", "cold_tail_", "net_straggler_", "net_get_ranges_")):
            if case.startswith("net_get_ranges_"):
                ops = 2 if smoke else 32
                if item.get("ops") != ops or counters["asked_bytes"] != ops * 8 * 4096:
                    raise ValueError(f"{case} expected {ops} requests of eight 4 KiB pages")
                if case not in ("net_get_ranges_bridge", "net_get_ranges_split"):
                    raise ValueError(f"Unknown sparse workload {case}")
                expected = {(ops * 8, counters["asked_bytes"])}
                # Older base binaries fetched the entire bridge span in two 4 MiB GETs.
                if allow_missing and case == "net_get_ranges_bridge":
                    expected.add((ops * 2, ops * (8 << 20)))
                if (counters["source_gets"], counters["fetched_bytes"]) not in expected:
                    raise ValueError(f"{case} expected (GETs, fetched bytes) in {expected}, got {counters}")
            p50_val = require_positive_float(item.get("p50_ns"), f"tier_workload {case} p50_ns")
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
                make_record(
                    f"workloads/{case}/p50_ns", "workloads", f"tier_workload::{case} (p50)", "p50_ns", p50_val, details
                )
            )
        else:
            gb_val = require_positive_float(item.get("gb_per_s"), f"tier_workload {case} gb_per_s")
            if case == "clock_hot_scan":
                if counters["source_gets"] or counters["fetched_bytes"]:
                    raise ValueError("clock_hot_scan requires zero source GETs and bytes")
                if not counters["asked_bytes"] or ("ops" in item and not item["ops"]):
                    raise ValueError("clock_hot_scan requires positive ops and asked_bytes")
            if case == "compaction_lazy_path_churn":
                # CompactionChurnFixture::min_resident_paths requires half the configured capacity.
                floor = 8 if smoke else 32
                if resident_paths is None or resident_paths < floor:
                    raise ValueError(f"{case} requires at least {floor} resident_paths")
                if not p99_checked or not shutdown_val:
                    raise ValueError(f"{case} requires p99 latency and shutdown time")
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
            details = {
                "elapsed_ms": item.get("elapsed_ms"),
                "p50_ns": item.get("p50_ns"),
                "p99_ns": item.get("p99_ns"),
                **counters,
            }
            if cpu_val is not None:
                details["cpu_seconds"] = round(cpu_val, 4)
            if shutdown_val is not None:
                details["shutdown_ms"] = round(shutdown_val, 6)
            if resident_paths is not None:
                details["resident_paths"] = resident_paths
            records.append(
                make_record(
                    f"workloads/{case}/gb_per_s",
                    "workloads",
                    f"tier_workload::{case} (throughput)",
                    "gb_per_s",
                    gb_val,
                    details,
                )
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
            require_positive_float(item.get("p99_ns"), f"tier_workload {case} p99_ns")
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
                make_record(
                    f"workloads/{case}/p99_ns",
                    "workloads",
                    f"tier_workload::{case} (p99)",
                    "p99_ns",
                    p99_val,
                    p99_details,
                )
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
