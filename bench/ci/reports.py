"""Format benchmark measurements and write report files."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Any


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        try:
            handle = os.fdopen(fd, "w", encoding="utf-8")
        except BaseException:
            os.close(fd)
            raise
        with handle:
            handle.write(text)
            handle.flush()
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def format_value(value: float, unit: str) -> str:
    if unit == "ns":
        if value >= 1_000_000:
            return f"{value / 1_000_000:.2f} ms"
        return f"{value / 1_000:.2f} µs" if value >= 1_000 else f"{value:.1f} ns"
    if unit == "us":
        return f"{value / 1_000:.2f} ms" if value >= 1_000 else f"{value:.1f} µs"
    if unit in ("ms", "GB/s"):
        return f"{value:.2f} {unit}"
    if unit == "s/GB":
        return f"{value:.4f} s/GB"
    return f"{value:.3g} {unit}"


SUITE_TITLES = (
    ("micro", "Microbenchmarks (divan)"),
    ("workloads", "Tier Workloads"),
    ("nvme", "NVMe Disk & Persistence"),
)


def render_summary_markdown(system: dict[str, Any], records: list[dict[str, Any]], total_seconds: float) -> str:
    lines = [
        f"## t4 Benchmarks (`{system['commit'][:10]}`)",
        "",
        f"- **Host:** `{system['arch']}` · `{system['cpu_count']}` CPUs (`{system['cpu_model']}`)"
        f" · `{system['mem_gib']}` GiB RAM · kernel `{system['kernel']}`",
        f"- **Storage:** `nvme_backed={system['nvme_backed']}` · dirs `{', '.join(system['nvme_dirs'])}`"
        f" · total runtime `{total_seconds:.1f}s`",
        "",
    ]
    for suite_key, title in SUITE_TITLES:
        group = [r for r in records if r["suite"] == suite_key]
        if not group:
            continue
        lines += [f"### {title}", "", "| Benchmark | Result | Metric | Notes |", "| --- | ---: | --- | --- |"]
        for rec in group:
            notes = []
            details = rec.get("details", {})
            if details.get("p50_ns") is not None and rec["metric"] not in ("p50_ns", "p99_ns"):
                notes.append(f"p50 {format_value(float(details['p50_ns']), 'ns')}")
            if details.get("p99_ns") is not None and rec["metric"] != "p99_ns":
                notes.append(f"p99 {format_value(float(details['p99_ns']), 'ns')}")
            if details.get("p99_us") is not None and rec["metric"] != "p99_us":
                notes.append(f"p99 {format_value(float(details['p99_us']), 'us')}")
            if details.get("cpu_seconds") is not None and rec["metric"] != "cpu_s_per_gb":
                notes.append(f"cpu {float(details['cpu_seconds']):.2f}s")
            if "source_gets" in details:
                notes.append(f"GETs {details['source_gets']}")
            if rec["id"].startswith("workloads/net_get_ranges_") and details.get("asked_bytes"):
                notes.append(f"fetched/asked {details['fetched_bytes'] / details['asked_bytes']:.0f}×")
            if "drop_ms" in details:
                notes.append(f"drop {details['drop_ms']:.1f} ms")
            if details.get("shutdown_ms") is not None and rec["metric"] != "shutdown_ms":
                notes.append(f"shutdown {float(details['shutdown_ms']):.2f} ms")
            if details.get("resident_paths") is not None:
                notes.append(f"resident {details['resident_paths']}")
            lines.append(
                f"| `{rec['name']}` | **{format_value(rec['value'], rec['unit'])}**"
                f" | `{rec['metric']}` | {', '.join(notes)} |"
            )
        lines.append("")
    return "\n".join(lines)
