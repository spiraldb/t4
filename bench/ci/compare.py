"""Compare benchmark reports and enforce regression thresholds."""

from __future__ import annotations

import argparse
import json
import math
from decimal import Decimal
from pathlib import Path
from typing import Any

from inventory import (
    DEFAULT_MIN_ABS_DELTA_MS,
    DEFAULT_MIN_ABS_DELTA_NS,
    DEFAULT_MIN_ABS_DELTA_S_PER_GB,
    POOLED_WARM_DISK_SCHEMA,
    RETIRED_BENCHMARK_IDS,
    TOKIO_TIMER_MIN_ABS_DELTA_NS,
    VALID_SUITES,
    WARM_DISK_IDS,
    WORKLOAD_SCHEMA_VERSION,
    is_informational_record,
    regression_threshold_pct,
    require_positive_float,
    validate_suite_completeness,
)
from reports import SUITE_TITLES, atomic_write_text, format_value


def _same_measure(left: dict[str, Any], right: dict[str, Any]) -> bool:
    return all(left[key] == right[key] for key in ("unit", "higher_is_better"))


def _value_for_statistic(rec: dict[str, Any], metric: str) -> float | None:
    if rec.get("metric") == metric:
        return float(rec["value"])
    # Divan reports both statistics, even if the primary metric changed between versions.
    if metric not in ("mean_ns", "median_ns") or rec.get("metric") not in ("mean_ns", "median_ns"):
        return None
    details = rec.get("details")
    value = details.get(metric) if isinstance(details, dict) else None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) and value > 0 else None


def resolve_comparable_values(
    base: dict[str, Any],
    head: dict[str, Any],
    paired: dict[str, Any] | None,
) -> tuple[float, float, float | None]:
    """Select the primary pair's statistic before any comparison with the paired base."""
    rec_id = head["id"]
    if not _same_measure(base, head):
        raise ValueError(f"cannot compare incompatible units/directions for {rec_id}")
    base_metric, head_metric = base.get("metric"), head.get("metric")
    if not all(isinstance(metric, str) and metric for metric in (base_metric, head_metric)):
        # Historical rows without metric names cannot establish a common three-way statistic.
        return float(base["value"]), float(head["value"]), None
    for metric in (head_metric, base_metric):
        base_val = _value_for_statistic(base, metric)
        head_val = _value_for_statistic(head, metric)
        if base_val is None or head_val is None:
            continue
        paired_val = None
        if paired is not None and _same_measure(head, paired):
            paired_val = _value_for_statistic(paired, metric)
        return base_val, head_val, paired_val
    raise ValueError(f"cannot compare incompatible metrics for {rec_id}: base={base_metric}, head={head_metric}")


def _valid_restart_geometry(rec: dict[str, Any]) -> bool:
    if not rec["id"].startswith("nvme/disk_restart/"):
        return True
    details = rec.get("details")
    if not isinstance(details, dict):
        return False
    keys = ("blocks", "file_blocks", "cache_files") if "cache_files" in details else ("blocks", "file_blocks")
    return all(type(details.get(key)) is int for key in keys)


def _warm_disk_files(system: dict[str, Any]) -> int:
    schema = system.get("workload_schema_version") or 1
    return 4 if schema >= POOLED_WARM_DISK_SCHEMA else 1


def incompatible_workload_geometry(
    base_rec: dict[str, Any], head_rec: dict[str, Any], base_system: dict[str, Any], head_system: dict[str, Any]
) -> str | None:
    """Report changes to the disk workload under a common benchmark ID."""
    rec_id = head_rec["id"]
    if rec_id in WARM_DISK_IDS:
        base_files, head_files = _warm_disk_files(base_system), _warm_disk_files(head_system)
        if base_files != head_files:
            return f"rescaled ({base_files}->{head_files} files of 24 MiB)"
        return None
    if not rec_id.startswith("nvme/disk_restart/"):
        return None
    base, head = base_rec["details"], head_rec["details"]
    diffs = [
        f"{base[key]}->{head[key]} {key}"
        for key in ("blocks", "file_blocks", "cache_files")
        if key in base and key in head and base[key] != head[key]
    ]
    return f"rescaled ({', '.join(diffs)})" if diffs else None


def _validate_results_payload(payload: object, label: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if not isinstance(payload, dict):
        raise ValueError(f"{label} payload must be a JSON object")
    system, results = payload.get("system"), payload.get("results")
    if not isinstance(system, dict):
        raise ValueError(f"{label} payload missing 'system' object")
    if not isinstance(system.get("nvme_backed"), bool):
        raise ValueError(f"{label} payload must include a boolean nvme_backed")
    if "nvme_topology" in system:
        topology = system["nvme_topology"]
        if not isinstance(topology, str) or not topology.strip():
            raise ValueError(f"{label} nvme_topology must be a nonempty string")
    if "raw_nvme_count" in system:
        count = system["raw_nvme_count"]
        if type(count) is not int or count < 0:
            raise ValueError(f"{label} raw_nvme_count must be a nonnegative integer")
    if "taskset_applied" in system and not isinstance(system["taskset_applied"], bool):
        raise ValueError(f"{label} taskset_applied must be a boolean")
    if not isinstance(results, list) or not results:
        raise ValueError(f"{label} payload missing or empty 'results' list")
    seen_ids: set[str] = set()
    for rec in results:
        if not isinstance(rec, dict):
            raise ValueError(f"{label} results entries must be JSON objects")
        rec_id, suite, name, unit, higher = (
            rec.get("id"),
            rec.get("suite"),
            rec.get("name"),
            rec.get("unit"),
            rec.get("higher_is_better"),
        )
        if not isinstance(rec_id, str) or not rec_id:
            raise ValueError(f"{label} result record missing non-empty 'id'")
        if not isinstance(suite, str) or suite not in VALID_SUITES:
            raise ValueError(f"{label} result record {rec_id!r} has invalid suite {suite!r}")
        if not isinstance(name, str) or not name or not isinstance(unit, str) or not unit:
            raise ValueError(f"{label} result record {rec_id!r} missing non-empty 'name' or 'unit'")
        if not isinstance(higher, bool):
            raise ValueError(f"{label} result record {rec_id!r} must have boolean 'higher_is_better', got {higher!r}")
        if not _valid_restart_geometry(rec):
            raise ValueError(f"{label} record {rec_id!r} has invalid disk_restart geometry")
        if rec_id in seen_ids:
            raise ValueError(f"{label} payload has duplicate record id {rec_id!r}")
        seen_ids.add(rec_id)
        require_positive_float(rec.get("value"), f"{label} {rec_id}")
    p50_id, p99_id = "workloads/net_straggler_raced/p50_ns", "workloads/net_straggler_raced/p99_ns"
    if (p50_id in seen_ids) != (p99_id in seen_ids):
        missing = p99_id if p50_id in seen_ids else p50_id
        raise ValueError(f"{label} payload is missing required {missing!r}")
    return system, results


def compare_payloads(
    base_data: dict[str, Any],
    head_data: dict[str, Any],
    *,
    threshold: float | None = None,
    min_abs_delta_ns: float = DEFAULT_MIN_ABS_DELTA_NS,
    min_abs_delta_ms: float = DEFAULT_MIN_ABS_DELTA_MS,
    min_abs_delta_s_per_gb: float = DEFAULT_MIN_ABS_DELTA_S_PER_GB,
    base_sha: str | None = None,
    head_sha: str | None = None,
    run_url: str | None = None,
    expected_suite: str | None = None,
    paired_base_payload: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], str]:
    base_system, base_results = _validate_results_payload(base_data, "base")
    head_system, head_results = _validate_results_payload(head_data, "head")

    validate_suite_completeness(
        head_system, head_results, label="head", suite_override=expected_suite, ignore_allow_missing=True
    )
    validate_suite_completeness(base_system, base_results, label="base", suite_override=expected_suite)

    systems = {"base": base_system, "head": head_system}
    paired_base_system = None
    paired_base_map = None
    if paired_base_payload is not None:
        paired_base_system, paired_base_results = _validate_results_payload(paired_base_payload, "paired_base")
        validate_suite_completeness(
            paired_base_system, paired_base_results, label="paired_base", suite_override=expected_suite
        )
        systems["paired_base"] = paired_base_system
        paired_base_map = {rec["id"]: rec for rec in paired_base_results}

    # Older baselines omit some fields. Compare all runs that report each field.
    for key in (
        "suite",
        "smoke",
        "include_competitors",
        "nvme_backed",
        "nvme_topology",
        "raw_nvme_count",
        "taskset_applied",
        "temp_dirs_retained",
    ):
        reported = {label: system[key] for label, system in systems.items() if key in system}
        if key == "suite" and expected_suite is not None:
            reported["expected"] = expected_suite
        values = list(reported.values())
        if any(value != values[0] for value in values[1:]):
            raise ValueError(f"cannot compare runs with mismatched {key}: {reported}")

    for flag, val in (
        ("--regression-threshold", threshold if threshold is not None else 0.0),
        ("--min-abs-delta-ns", min_abs_delta_ns),
        ("--min-abs-delta-ms", min_abs_delta_ms),
        ("--min-abs-delta-s-per-gb", min_abs_delta_s_per_gb),
    ):
        if not math.isfinite(val) or val < 0.0:
            raise ValueError(f"{flag} must be finite and >= 0, got {val}")

    skipped_flags = base_system.get("skipped_flags", {})
    if not isinstance(skipped_flags, dict) or not all(
        isinstance(flag, str) and target in base_system.get("skipped_missing_targets", [])
        for target, flag in skipped_flags.items()
    ):
        raise ValueError("Baseline CLI flags must refer to skipped targets.")
    base_map = {rec["id"]: rec for rec in base_results}
    comparisons: list[dict[str, Any]] = []
    seen_head_ids: set[str] = set()
    regressions = improvements = new_benches = missing_benches = retired_benches = rescaled_benches = (
        preexisting_drift
    ) = 0
    gated_compared = informational_compared = 0

    for head_rec in head_results:
        rec_id = head_rec["id"]
        informational = is_informational_record(head_rec)
        gate = regression_threshold_pct(rec_id, threshold)
        seen_head_ids.add(rec_id)
        base_rec = base_map.get(rec_id)
        if base_rec is None:
            skipped = rec_id.rsplit("/", 1)[0] in skipped_flags
            if skipped:
                informational = True
            else:
                new_benches += 1
            entry: dict[str, Any] = {
                "id": rec_id,
                "suite": head_rec["suite"],
                "name": head_rec["name"],
                "unit": head_rec["unit"],
                "higher_is_better": head_rec["higher_is_better"],
                "gated": not informational,
                "threshold_pct": None if informational else gate,
                "base": None,
                "head": float(head_rec["value"]),
                "delta_pct": None,
                "status": "skipped" if skipped else "new",
            }
            if paired_base_map is not None:
                entry["paired_base"] = None
                entry["paired_delta_pct"] = None
            comparisons.append(entry)
            continue

        informational = informational or is_informational_record(base_rec)
        paired_rec = None
        if paired_base_map is not None and paired_base_system is not None:
            paired_rec = paired_base_map.get(rec_id)
            if paired_rec is not None and any(
                incompatible_workload_geometry(endpoint, paired_rec, system, paired_base_system)
                for endpoint, system in ((base_rec, base_system), (head_rec, head_system))
            ):
                paired_rec = None
        base_val, head_val, paired_val = resolve_comparable_values(base_rec, head_rec, paired_rec)
        if (geometry_note := incompatible_workload_geometry(base_rec, head_rec, base_system, head_system)) is not None:
            rescaled_benches += 1
            entry = {
                "id": rec_id,
                "suite": head_rec["suite"],
                "name": head_rec["name"],
                "unit": head_rec["unit"],
                "higher_is_better": bool(head_rec["higher_is_better"]),
                "gated": False,
                "threshold_pct": None,
                "base": base_val,
                "head": head_val,
                "delta_pct": None,
                "status": "rescaled",
                "geometry_note": geometry_note,
            }
            if paired_base_map is not None:
                entry["paired_base"] = None
                entry["paired_delta_pct"] = None
            comparisons.append(entry)
            continue
        # Compare the decimal values in the reports before any display rounding.
        base = Decimal(str(base_val))
        delta = Decimal(str(head_val)) - base
        delta_pct = delta * 100 / base
        abs_delta = abs(delta)
        higher = bool(head_rec["higher_is_better"])

        paired_delta_dec: Decimal | None = None
        paired_delta_pct_rounded: float | None = None
        if paired_val is not None:
            paired_dec = Decimal(str(paired_val))
            paired_delta_dec = Decimal(str(head_val)) - paired_dec
            paired_pct = paired_delta_dec * 100 / paired_dec
            paired_delta_pct_rounded = float(round(paired_pct, 2))

        if informational:
            informational_compared += 1
            status = "info"
        else:
            gated_compared += 1
            unit = head_rec["unit"]
            if unit == "ns":
                floor = (
                    max(min_abs_delta_ns, TOKIO_TIMER_MIN_ABS_DELTA_NS.get(rec_id, 0.0))
                    if min_abs_delta_ns > 0.0
                    else 0.0
                )
            elif unit == "ms":
                floor = min_abs_delta_ms
            elif unit == "s/GB":
                floor = min_abs_delta_s_per_gb
            else:
                floor = 0.0

            floor_dec = Decimal(str(floor))
            gate_dec = Decimal(str(gate))
            if not delta or abs_delta < floor_dec or abs_delta * 100 < base * gate_dec:
                status = "neutral"
            elif (delta < 0) == higher:
                worsened_vs_paired_base = (
                    paired_delta_dec is None
                    or paired_val is None
                    or (
                        ((paired_delta_dec < 0) if higher else (paired_delta_dec > 0))
                        and abs(paired_delta_dec) >= floor_dec
                        and abs(paired_delta_dec) * 100 >= Decimal(str(paired_val)) * (gate_dec / 2)
                    )
                )
                if paired_base_map is not None and not worsened_vs_paired_base:
                    status = "preexisting_drift"
                    preexisting_drift += 1
                else:
                    status = "regression"
                    regressions += 1
            else:
                status = "improvement"
                improvements += 1

        entry = {
            "id": rec_id,
            "suite": head_rec["suite"],
            "name": head_rec["name"],
            "unit": head_rec["unit"],
            "higher_is_better": higher,
            "gated": not informational,
            "threshold_pct": None if informational else gate,
            "base": base_val,
            "head": head_val,
            "delta_pct": float(round(delta_pct, 2)),
            "status": status,
        }
        if paired_base_map is not None:
            entry["paired_base"] = paired_val
            entry["paired_delta_pct"] = paired_delta_pct_rounded
        comparisons.append(entry)

    for base_rec in base_results:
        rec_id = base_rec["id"]
        if rec_id in seen_head_ids:
            continue
        informational = is_informational_record(base_rec)
        if rec_id in RETIRED_BENCHMARK_IDS:
            retired_benches += 1
            status = "retired"
        else:
            missing_benches += 1
            status = "missing"
        entry = {
            "id": rec_id,
            "suite": base_rec["suite"],
            "name": base_rec["name"],
            "unit": base_rec["unit"],
            "higher_is_better": bool(base_rec["higher_is_better"]),
            "gated": not informational,
            "threshold_pct": None if informational else regression_threshold_pct(rec_id, threshold),
            "base": float(base_rec["value"]),
            "head": None,
            "delta_pct": None,
            "status": status,
        }
        if paired_base_map is not None:
            entry["paired_base"] = None
            entry["paired_delta_pct"] = None
        comparisons.append(entry)

    resolved_base_sha = (base_sha or str(base_system.get("commit", "base")))[:10]
    resolved_head_sha = (head_sha or str(head_system.get("commit", "head")))[:10]
    resolved_paired_base_sha = (
        str(paired_base_system.get("commit", "paired-base"))[:10] if paired_base_system is not None else None
    )
    compared = gated_compared + informational_compared
    skipped_count = sum(c["status"] == "skipped" for c in comparisons)
    policy = "6% / 8% / 10% by metric" if threshold is None else f"{threshold:g}% uniform"
    if regressions > 0 and missing_benches > 0:
        status_badge = f"⚠️ {regressions} regression(s), {missing_benches} missing benchmark(s)"
    elif regressions > 0:
        status_badge = f"⚠️ {regressions} regression(s)"
    elif missing_benches > 0:
        status_badge = f"⚠️ {missing_benches} missing benchmark(s)"
    elif compared == 0:
        rescaled_cov = f", {rescaled_benches} rescaled" if rescaled_benches > 0 else ""
        status_badge = f"⚠️ Insufficient baseline coverage (0 comparable, {new_benches} new{rescaled_cov})"
    elif gated_compared == 0:
        status_badge = f"⚠️ No gated benchmarks compared (0 gated, {informational_compared} informational)"
    elif informational_compared > 0:
        status_badge = f"✅ No regressions ({gated_compared} gated, {informational_compared} informational)"
    else:
        status_badge = f"✅ No regressions ({compared} compared)"

    retired_note = f" · {retired_benches} retired" if retired_benches > 0 else ""
    rescaled_note = f" · {rescaled_benches} rescaled" if rescaled_benches > 0 else ""
    drift_note = f" · {preexisting_drift} pre-existing drift" if preexisting_drift > 0 else ""
    lines = [
        f"## t4 Benchmark Comparison: `{resolved_base_sha}` → `{resolved_head_sha}`",
        "",
        f"**{status_badge}** · {policy} · {improvements} improvement(s) · {new_benches} new"
        f" · {missing_benches} missing{retired_note}{rescaled_note}{drift_note}",
        "",
        f"- **Host:** `{head_system.get('arch', 'unknown')}` · `{head_system.get('cpu_count', 'unknown')}`"
        f" CPUs (`{head_system.get('cpu_model', 'unknown')}`) · `nvme_backed={head_system['nvme_backed']}`",
    ]
    if resolved_paired_base_sha is not None:
        lines.append(
            "- **Monotonic release-anchor gate:** An anchor regression blocks Merge Queue if the slowdown "
            f"versus paired base `{resolved_paired_base_sha}` reaches both the absolute floor"
            f" and half the percentage gate. "
            "A missing or incompatible paired metric also blocks the merge."
            " Otherwise, the report marks the drift as ⚠️ `preexisting_drift`."
        )
    for target, flag in sorted(skipped_flags.items()):
        lines.append(f"- Skipped `{target}` because the baseline CLI lacks `{flag}`.")
    if run_url:
        lines.append(f"- **Workflow run:** {run_url}")
    if informational_compared > 0:
        lines.append(
            "- **Gating:** Most `p99`, `drop`, and `shutdown` metrics (`ℹ️`) are informational "
            "for regressions/improvements (`net_straggler_raced` `p99` is gated; missing metrics "
            "and 0 gated comparisons still fail CI)."
        )
    lines.append("")

    badges = {
        "regression": "🔴",
        "preexisting_drift": "⚠️",
        "improvement": "🟢",
        "neutral": "⚪",
        "info": "ℹ️",
    }
    for suite_key, title in SUITE_TITLES:
        group = [c for c in comparisons if c["suite"] == suite_key]
        if not group:
            continue
        lines += [
            f"### {title}",
            "",
            "| Benchmark | Base | Head | Delta | Gate | Status |",
            "| --- | ---: | ---: | ---: | ---: | --- |",
        ]
        for c in group:
            gate_str = f"{c['threshold_pct']:g}%" if c["gated"] else "—"
            if c["head"] is None:
                base_str = format_value(c["base"], c["unit"])
                tag, icon = ("retired", "➖") if c["status"] == "retired" else ("missing", "❌")
                lines.append(f"| `{c['name']}` | {base_str} | **—** | {tag} | {gate_str} | {icon} |")
                continue
            head_str = format_value(c["head"], c["unit"])
            if c["status"] == "skipped":
                lines.append(f"| `{c['name']}` | — | **{head_str}** | skipped | — | — |")
            elif c["status"] == "rescaled":
                base_str = format_value(c["base"], c["unit"])
                lines.append(f"| `{c['name']}` | {base_str} | **{head_str}** | {c['geometry_note']} | — | ℹ️ |")
            elif c["base"] is None:
                lines.append(f"| `{c['name']}` | — | **{head_str}** | new | {gate_str} | 🆕 |")
            else:
                base_str = format_value(c["base"], c["unit"])
                sign = "+" if c["delta_pct"] >= 0 else ""
                status_cell = badges[c["status"]]
                if c["status"] == "preexisting_drift" and c.get("paired_base") is not None:
                    paired_str = format_value(c["paired_base"], c["unit"])
                    p_pct = c["paired_delta_pct"]
                    p_sign = "+" if p_pct >= 0 else ""
                    status_cell = f"⚠️ pre-existing (base {paired_str}, {p_sign}{p_pct:.1f}%)"
                lines.append(
                    f"| `{c['name']}` | {base_str} | **{head_str}**"
                    f" | {sign}{c['delta_pct']:.1f}% | {gate_str} | {status_cell} |"
                )
        lines.append("")

    summary_json: dict[str, Any] = {
        "base_sha": resolved_base_sha,
        "head_sha": resolved_head_sha,
        "workload_schema_version": WORKLOAD_SCHEMA_VERSION,
        "threshold_pct": threshold,
        "threshold_policy": policy,
        "min_abs_delta_ns": min_abs_delta_ns,
        "min_abs_delta_ms": min_abs_delta_ms,
        "min_abs_delta_s_per_gb": min_abs_delta_s_per_gb,
        "compared": compared,
        "gated_compared": gated_compared,
        "informational": informational_compared,
        "regressions": regressions,
        "improvements": improvements,
        "new": new_benches,
        "skipped": skipped_count,
        "skipped_flags": skipped_flags,
        "missing": missing_benches,
        "retired": retired_benches,
        "rescaled": rescaled_benches,
        "comparisons": comparisons,
    }
    if resolved_paired_base_sha is not None:
        summary_json["monotonic_base_sha"] = resolved_paired_base_sha
        summary_json["preexisting_drift"] = preexisting_drift
    return summary_json, "\n".join(lines) + "\n"


def cmd_compare(args: argparse.Namespace) -> int:
    base_data = json.loads(Path(args.base).read_text(encoding="utf-8"))
    head_data = json.loads(Path(args.head).read_text(encoding="utf-8"))
    monotonic_base_path = getattr(args, "monotonic_vs_base", None)
    paired_base_data = (
        json.loads(Path(monotonic_base_path).read_text(encoding="utf-8")) if monotonic_base_path else None
    )
    summary_json, markdown = compare_payloads(
        base_data,
        head_data,
        threshold=args.regression_threshold,
        min_abs_delta_ns=float(getattr(args, "min_abs_delta_ns", DEFAULT_MIN_ABS_DELTA_NS)),
        min_abs_delta_ms=float(getattr(args, "min_abs_delta_ms", DEFAULT_MIN_ABS_DELTA_MS)),
        min_abs_delta_s_per_gb=float(getattr(args, "min_abs_delta_s_per_gb", DEFAULT_MIN_ABS_DELTA_S_PER_GB)),
        base_sha=args.base_sha,
        head_sha=args.head_sha,
        run_url=args.run_url,
        expected_suite=getattr(args, "expected_suite", None),
        paired_base_payload=paired_base_data,
    )
    atomic_write_text(Path(args.out_md), markdown)
    atomic_write_text(Path(args.out_json), json.dumps(summary_json, indent=2) + "\n")
    print(markdown)
    if bool(getattr(args, "fail_on_regression", False)) and (
        summary_json["regressions"] > 0 or summary_json["missing"] > 0 or summary_json["gated_compared"] == 0
    ):
        return 1
    return 0
