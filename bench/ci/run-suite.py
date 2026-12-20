#!/usr/bin/env python3
"""Run and compare t4 benchmark suites on bare-metal CI hosts or locally.

Zero external Python dependencies (stdlib only).
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import functools
import glob
import json
import math
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any


TIME_UNIT_TO_NS = {
    "ns": 1.0,
    "µs": 1_000.0,
    "us": 1_000.0,
    "ms": 1_000_000.0,
    "s": 1_000_000_000.0,
}

DIVAN_TIME_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*(ns|µs|us|ms|s)\s*$")
DIVAN_BRANCH_RE = re.compile(r"^(?P<prefix>[│\s]*)(?P<branch>[├╰]─)\s+(?P<rest>.*)$")


def parse_time_to_ns(token: str) -> float | None:
    match = DIVAN_TIME_RE.match(token)
    if not match:
        return None
    return float(match.group(1)) * TIME_UNIT_TO_NS[match.group(2)]


def parse_divan_output(suite_name: str, text: str) -> list[dict[str, Any]]:
    """Parse `--color never` divan output into normalized latency records (median_ns)."""
    records: list[dict[str, Any]] = []
    group_stack: list[str] = []

    for raw_line in text.splitlines():
        match = DIVAN_BRANCH_RE.match(raw_line)
        if not match:
            continue
        prefix = match.group("prefix")
        depth = len(prefix) // 3
        rest = match.group("rest")
        cols = [part.strip() for part in rest.split("│")]
        head = cols[0]

        # Group header lines have no timing columns (all remaining columns are blank).
        if len(cols) >= 4 and all(col == "" for col in cols[1:]):
            del group_stack[depth:]
            group_stack.append(head)
            continue

        if len(cols) < 6:
            continue

        head_parts = head.split()
        if len(head_parts) < 3:
            continue
        # Last two tokens of col 0 are `<number> <unit>` for `fastest`.
        fastest_ns = parse_time_to_ns(f"{head_parts[-2]} {head_parts[-1]}")
        slowest_ns = parse_time_to_ns(cols[1])
        median_ns = parse_time_to_ns(cols[2])
        mean_ns = parse_time_to_ns(cols[3])
        if fastest_ns is None or median_ns is None or mean_ns is None or slowest_ns is None:
            continue

        leaf_name = " ".join(head_parts[:-2])
        del group_stack[depth:]
        full_name = "/".join([*group_stack, leaf_name])

        samples = int(cols[4]) if cols[4].isdigit() else None
        iters = int(cols[5]) if cols[5].isdigit() else None
        records.append(
            {
                "id": f"micro/{suite_name}/{full_name}",
                "suite": "micro",
                "name": f"{suite_name}::{full_name}",
                "metric": "median_ns",
                "value": round(median_ns, 3),
                "unit": "ns",
                "higher_is_better": False,
                "details": {
                    "fastest_ns": round(fastest_ns, 3),
                    "slowest_ns": round(slowest_ns, 3),
                    "mean_ns": round(mean_ns, 3),
                    "samples": samples,
                    "iters": iters,
                },
            }
        )
    return records


def find_executable(target_dir: Path, name: str, is_bench: bool = False) -> Path:
    """Locate a prebuilt binary or divan bench executable inside a staged dir or target/release."""
    if not is_bench:
        candidate = target_dir / name
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
        raise FileNotFoundError(f"prebuilt binary not found: {candidate}")

    staged = target_dir / f"bench-{name}"
    if staged.is_file() and os.access(staged, os.X_OK):
        return staged

    deps_dir = target_dir / "deps"
    pattern = str(deps_dir / f"{name}-*")
    candidates = [
        Path(p)
        for p in glob.glob(pattern)
        if not p.endswith((".d", ".rlib", ".rmeta", ".so", ".dylib", ".pdb"))
        and Path(p).is_file()
        and os.access(p, os.X_OK)
    ]
    if not candidates:
        raise FileNotFoundError(f"prebuilt bench executable matching {pattern} not found")
    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    return candidates[0]


@functools.lru_cache(maxsize=1)
def can_prlimit_memlock() -> bool:
    if platform.system() != "Linux" or os.geteuid() != 0 or not shutil.which("prlimit"):
        return False
    true_bin = shutil.which("true") or "/bin/true"
    probe = subprocess.run(
        ["prlimit", "--memlock=unlimited:unlimited", true_bin],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=5,
        check=False,
    )
    return probe.returncode == 0


def wrap_command(cmd: list[str], bench_cpus: str | None) -> list[str]:
    wrapped = list(cmd)
    if bench_cpus and shutil.which("taskset"):
        wrapped = ["taskset", "-c", bench_cpus] + wrapped
    if can_prlimit_memlock():
        wrapped = ["prlimit", "--memlock=unlimited:unlimited"] + wrapped
    return wrapped


def run_cmd(
    cmd: list[str],
    *,
    bench_cpus: str | None,
    timeout_s: int,
    log_path: Path,
) -> tuple[str, float]:
    full_cmd = wrap_command(cmd, bench_cpus)
    started = time.monotonic()
    print(f"+ {' '.join(full_cmd)}", flush=True)
    proc = subprocess.run(
        full_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=timeout_s,
        check=False,
    )
    elapsed = time.monotonic() - started
    log_path.write_text(proc.stdout, encoding="utf-8")
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        raise RuntimeError(
            f"command failed (exit {proc.returncode}) after {elapsed:.1f}s: {' '.join(cmd)}"
        )
    return proc.stdout, elapsed


def collect_system_info(
    nvme_dirs: list[str],
    nvme_backed: bool,
    bench_cpus: str | None,
    commit: str,
) -> dict[str, Any]:
    cpu_model = platform.processor() or "unknown"
    mem_gib: float | None = None
    if Path("/proc/cpuinfo").is_file():
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.lower().startswith(("model name", "hardware")):
                cpu_model = line.split(":", 1)[1].strip()
                break
    if Path("/proc/meminfo").is_file():
        for line in Path("/proc/meminfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("MemTotal:"):
                kib = int(line.split()[1])
                mem_gib = round(kib / (1024 * 1024), 1)
                break
    rustc_candidates = [shutil.which("rustc")]
    sudo_user = os.environ.get("SUDO_USER")
    if sudo_user:
        rustc_candidates.append(os.path.expanduser(f"~{sudo_user}/.cargo/bin/rustc"))
    rustc_candidates.append(str(Path.home() / ".cargo/bin/rustc"))
    rustc_version = "unknown"
    for rustc_bin in rustc_candidates:
        if rustc_bin and os.path.isfile(rustc_bin) and os.access(rustc_bin, os.X_OK):
            rustc_proc = subprocess.run(
                [rustc_bin, "--version"],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=5,
                check=False,
            )
            if rustc_proc.returncode == 0 and rustc_proc.stdout.strip():
                rustc_version = rustc_proc.stdout.strip()
                break
    return {
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "commit": commit,
        "rustc_version": rustc_version,
        "hostname": platform.node(),
        "os": platform.system(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_model": cpu_model,
        "cpu_count": os.cpu_count(),
        "mem_gib": mem_gib,
        "bench_cpus": bench_cpus,
        "nvme_dirs": nvme_dirs,
        "nvme_backed": nvme_backed,
    }


def parse_cold_reads_csv(csv_path: Path, suite_tag: str) -> list[dict[str, Any]]:
    rows: list[dict[str, str]] = []
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            rows.append(row)
    if not rows:
        raise RuntimeError(f"cold_reads produced no rows in {csv_path}")

    for row in rows:
        misses = int(row["misses"])
        wrong = int(row["wrong"])
        source_gets = int(row["source_gets"])
        if misses != 0 or wrong != 0:
            raise RuntimeError(
                f"cold_reads {suite_tag} pass {row['pass']} failed integrity: misses={misses}, wrong={wrong}"
            )
        if row.get("cache") == "T4" and source_gets != 0:
            raise RuntimeError(
                f"cold_reads {suite_tag} pass {row['pass']} issued {source_gets} unexpected T4 source GETs"
            )
    # Use the final cold pass (after warmup/settle).
    last = rows[-1]
    gb_per_s = float(last["gb_per_s"])
    p50_us = float(last["p50_us"])
    p99_us = float(last["p99_us"])
    max_us = float(last["max_us"])
    return [
        {
            "id": f"nvme/cold_reads/{suite_tag}/throughput",
            "suite": "nvme",
            "name": f"cold_reads::{suite_tag} (throughput)",
            "metric": "gb_per_s",
            "value": round(gb_per_s, 3),
            "unit": "GB/s",
            "higher_is_better": True,
            "details": {
                "blocks": int(last["blocks"]),
                "in_flight": int(last["in_flight"]),
                "seconds": float(last["seconds"]),
                "p50_us": p50_us,
                "p99_us": p99_us,
                "max_us": max_us,
                "source_gets": int(last["source_gets"]),
            },
        },
        {
            "id": f"nvme/cold_reads/{suite_tag}/p99_us",
            "suite": "nvme",
            "name": f"cold_reads::{suite_tag} (p99)",
            "metric": "p99_us",
            "value": round(p99_us, 1),
            "unit": "us",
            "higher_is_better": False,
            "details": {"p50_us": p50_us, "max_us": max_us},
        },
    ]


def parse_disk_restart_csv(csv_path: Path, case_name: str) -> list[dict[str, Any]]:
    restart_rows: list[dict[str, str]] = []
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            if row["restart"].isdigit():
                restart_rows.append(row)
    if not restart_rows:
        raise RuntimeError(f"disk_restart produced no numbered restart rows in {csv_path}")

    for row in restart_rows:
        gets = int(row["gets_after_build"])
        if gets != 0:
            raise RuntimeError(
                f"disk_restart {case_name} restart {row['restart']} issued {gets} unexpected refetches"
            )
    last = restart_rows[-1]
    build_ms = float(last["build_ms"])
    last_drop_ms = float(last["drop_ms"]) if last["drop_ms"] else 0.0
    records: list[dict[str, Any]] = [
        {
            "id": f"nvme/disk_restart/{case_name}/build_ms",
            "suite": "nvme",
            "name": f"disk_restart::{case_name} (rebuild)",
            "metric": "build_ms",
            "value": round(build_ms, 3),
            "unit": "ms",
            "higher_is_better": False,
            "details": {
                "drop_ms": round(last_drop_ms, 3),
                "blocks": int(last["blocks"]),
                "file_blocks": int(last["file_blocks"]),
                "cache_files": int(last["cache_files"]),
                "log_bytes": int(last["log_bytes"]),
            },
        }
    ]

    first = restart_rows[0]
    first_details = {
        "blocks": int(first["blocks"]),
        "file_blocks": int(first["file_blocks"]),
        "cache_files": int(first["cache_files"]),
        "log_bytes": int(first["log_bytes"]),
    }
    records.append(
        {
            "id": f"nvme/disk_restart/{case_name}/log_replay_ms",
            "suite": "nvme",
            "name": f"disk_restart::{case_name} (log replay)",
            "metric": "log_replay_ms",
            "value": round(float(first["build_ms"]), 3),
            "unit": "ms",
            "higher_is_better": False,
            "details": dict(first_details),
        }
    )
    first_drop_raw = (first.get("drop_ms") or "").strip()
    if first_drop_raw:
        records.append(
            {
                "id": f"nvme/disk_restart/{case_name}/drop_ms",
                "suite": "nvme",
                "name": f"disk_restart::{case_name} (drop)",
                "metric": "drop_ms",
                "value": round(float(first_drop_raw), 3),
                "unit": "ms",
                "higher_is_better": False,
                "details": dict(first_details),
            }
        )
    return records


def parse_tier_workload_json(json_path: Path) -> list[dict[str, Any]]:
    data = json.loads(json_path.read_text(encoding="utf-8"))
    records: list[dict[str, Any]] = []
    for item in data:
        case = item["case"]
        cpu_seconds = item.get("cpu_seconds")
        is_latency_primary = case.startswith(
            ("warm_", "cold_point_", "cold_tail_", "net_straggler_")
        )
        if is_latency_primary:
            details: dict[str, Any] = {
                "p99_ns": item["p99_ns"],
                "max_ns": item["max_ns"],
                "gb_per_s": item["gb_per_s"],
                "ops_per_s": item["ops_per_s"],
                "source_gets": item["source_gets"],
                "fetched_bytes": item["fetched_bytes"],
                "asked_bytes": item["asked_bytes"],
            }
            if cpu_seconds is not None:
                details["cpu_seconds"] = round(float(cpu_seconds), 4)
            records.append(
                {
                    "id": f"workloads/{case}/p50_ns",
                    "suite": "workloads",
                    "name": f"tier_workload::{case} (p50)",
                    "metric": "p50_ns",
                    "value": round(float(item["p50_ns"]), 1),
                    "unit": "ns",
                    "higher_is_better": False,
                    "details": details,
                }
            )
        else:
            details = {
                "elapsed_ms": item["elapsed_ms"],
                "p50_ns": item["p50_ns"],
                "p99_ns": item["p99_ns"],
                "source_gets": item["source_gets"],
                "fetched_bytes": item["fetched_bytes"],
                "asked_bytes": item["asked_bytes"],
            }
            if cpu_seconds is not None:
                details["cpu_seconds"] = round(float(cpu_seconds), 4)
            records.append(
                {
                    "id": f"workloads/{case}/gb_per_s",
                    "suite": "workloads",
                    "name": f"tier_workload::{case} (throughput)",
                    "metric": "gb_per_s",
                    "value": round(float(item["gb_per_s"]), 3),
                    "unit": "GB/s",
                    "higher_is_better": True,
                    "details": details,
                }
            )

        p99_ns = item.get("p99_ns")
        if p99_ns is not None and float(p99_ns) > 0:
            records.append(
                {
                    "id": f"workloads/{case}/p99_ns",
                    "suite": "workloads",
                    "name": f"tier_workload::{case} (p99)",
                    "metric": "p99_ns",
                    "value": round(float(p99_ns), 1),
                    "unit": "ns",
                    "higher_is_better": False,
                    "details": {
                        "p50_ns": item.get("p50_ns"),
                        "max_ns": item.get("max_ns"),
                    },
                }
            )
    return records


def format_value(value: float, unit: str) -> str:
    if unit == "ns":
        if value >= 1_000_000:
            return f"{value / 1_000_000:.2f} ms"
        if value >= 1_000:
            return f"{value / 1_000:.2f} µs"
        return f"{value:.1f} ns"
    if unit == "us":
        if value >= 1_000:
            return f"{value / 1_000:.2f} ms"
        return f"{value:.1f} µs"
    if unit == "ms":
        return f"{value:.2f} ms"
    if unit == "GB/s":
        return f"{value:.2f} GB/s"
    return f"{value:.3g} {unit}"


def render_summary_markdown(
    system: dict[str, Any],
    records: list[dict[str, Any]],
    total_seconds: float,
) -> str:
    lines = [
        f"## t4 Benchmarks (`{system['commit'][:10]}`)",
        "",
        (
            f"- **Host:** `{system['arch']}` · `{system['cpu_count']}` CPUs "
            f"(`{system['cpu_model']}`) · `{system['mem_gib']}` GiB RAM · kernel `{system['kernel']}`"
        ),
        (
            f"- **Storage:** `nvme_backed={system['nvme_backed']}` · "
            f"dirs `{', '.join(system['nvme_dirs'])}` · total runtime `{total_seconds:.1f}s`"
        ),
    ]
    reset_warnings = system.get("nvme_reset_warnings") or []
    if reset_warnings:
        lines.append(f"- **⚠️ Incomplete NVMe reset:** {'; '.join(reset_warnings)}")
    lines.append("")

    for suite_key, title in [
        ("micro", "Microbenchmarks (divan)"),
        ("workloads", "Tier Workloads"),
        ("nvme", "NVMe Disk & Persistence"),
    ]:
        group = [r for r in records if r["suite"] == suite_key]
        if not group:
            continue
        lines.append(f"### {title}")
        lines.append("")
        lines.append("| Benchmark | Result | Metric | Notes |")
        lines.append("| --- | ---: | --- | --- |")
        for rec in group:
            notes = []
            details = rec.get("details", {})
            if details.get("p99_ns") is not None and rec["metric"] != "p99_ns":
                notes.append(f"p99 {format_value(float(details['p99_ns']), 'ns')}")
            if details.get("p99_us") is not None and rec["metric"] != "p99_us":
                notes.append(f"p99 {format_value(float(details['p99_us']), 'us')}")
            if details.get("cpu_seconds") is not None:
                notes.append(f"cpu {float(details['cpu_seconds']):.2f}s")
            if "source_gets" in details:
                notes.append(f"GETs {details['source_gets']}")
            if "drop_ms" in details:
                notes.append(f"drop {details['drop_ms']:.1f} ms")
            lines.append(
                f"| `{rec['name']}` | **{format_value(rec['value'], rec['unit'])}** "
                f"| `{rec['metric']}` | {', '.join(notes)} |"
            )
        lines.append("")

    return "\n".join(lines)


def _run_cargo_build_json(repo_root: Path, extra_args: list[str]) -> list[dict[str, Any]]:
    cmd = [
        "cargo",
        "build",
        "--release",
        "--locked",
        "-p",
        "t4-bench",
        "--message-format=json-render-diagnostics",
    ] + extra_args
    print(f"+ {' '.join(cmd)}", flush=True)
    proc = subprocess.run(
        cmd,
        cwd=repo_root,
        stdout=subprocess.PIPE,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"cargo build failed with exit code {proc.returncode}")
    artifacts: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        if not line.startswith("{"):
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        if msg.get("reason") == "compiler-artifact" and msg.get("executable"):
            artifacts.append(msg)
    return artifacts


def cmd_build(args: argparse.Namespace) -> int:
    """Build release t4-bench binaries and divan benches and stage executables into --out-dir."""
    repo_root = Path(args.repo_root).resolve()
    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    wanted_bins = ["cold_reads", "disk_restart"]
    if (repo_root / "bench/src/bin/tier_workload.rs").is_file():
        wanted_bins.append("tier_workload")

    bin_args: list[str] = []
    for bin_name in wanted_bins:
        bin_args += ["--bin", bin_name]

    staged: dict[str, str] = {}
    for msg in _run_cargo_build_json(repo_root, bin_args):
        if msg.get("profile", {}).get("test", False):
            continue
        target = msg.get("target", {})
        name = target.get("name")
        if "bin" in target.get("kind", []) and name in wanted_bins:
            dest = out_dir / name
            shutil.copy2(msg["executable"], dest)
            staged[name] = str(dest)

    for msg in _run_cargo_build_json(repo_root, ["--benches"]):
        target = msg.get("target", {})
        name = target.get("name")
        if "bench" in target.get("kind", []) and name:
            dest = out_dir / f"bench-{name}"
            shutil.copy2(msg["executable"], dest)
            staged[f"bench-{name}"] = str(dest)

    missing = [b for b in wanted_bins if b not in staged]
    if missing:
        raise RuntimeError(f"expected binaries were not staged: {missing}")
    print(
        f"Staged {len(staged)} executables into {out_dir}: {', '.join(sorted(staged))}",
        flush=True,
    )
    return 0


def supports_multi_dir(cold_exe: Path) -> bool:
    """Return True when cold_reads accepts repeated --dir flags (post-v0.3.2)."""
    probe = subprocess.run(
        [
            str(cold_exe),
            "--dir",
            "/nonexistent-probe-0",
            "--dir",
            "/nonexistent-probe-1",
            "--cache",
            "__t4_probe_invalid__",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=10,
        check=False,
    )
    out = probe.stdout.lower()
    if "cannot be used multiple times" in out:
        return False
    if probe.returncode != 0 and (
        "__t4_probe_invalid__" in out or "--cache" in out or "--out" in out
    ):
        return True

    help_proc = subprocess.run(
        [str(cold_exe), "--help"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=10,
        check=False,
    )
    help_out = help_proc.stdout.lower()
    return any(
        marker in help_out
        for marker in ("repeatable", "multiple directories", "--dir <dir>...")
    )


def supports_churn_flag(restart_exe: Path) -> bool:
    """Return True when disk_restart accepts --churn (post-v0.3.2)."""
    help_proc = subprocess.run(
        [str(restart_exe), "--help"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=10,
        check=False,
    )
    return re.search(r"(?:^|\s)--churn(?:\s|,|$)", help_proc.stdout) is not None


def resolve_nvme_mountpoints(nvme_dirs: list[str]) -> tuple[list[str], list[str]]:
    """Resolve benchmark NVMe directories to unique non-root mountpoints and warnings."""
    warnings: list[str] = []
    try:
        root_dev = os.stat("/").st_dev
    except OSError as exc:
        return [], [f"could not stat /: {exc}"]

    findmnt = shutil.which("findmnt")
    if not findmnt:
        return [], ["findmnt not found; skipping NVMe TRIM"]

    mounts: list[str] = []
    seen_devs: set[int] = set()
    for raw_dir in nvme_dirs:
        try:
            proc = subprocess.run(
                [findmnt, "--nofsroot", "-no", "TARGET", "--target", raw_dir],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=10,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            warnings.append(f"findmnt failed for {raw_dir}: {exc}")
            continue
        lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
        if proc.returncode != 0 or not lines:
            warnings.append(f"findmnt could not resolve mountpoint for {raw_dir} (exit {proc.returncode})")
            continue
        mount = lines[0]
        try:
            mount_dev = os.stat(mount).st_dev
        except OSError as exc:
            warnings.append(f"could not stat mountpoint {mount} for {raw_dir}: {exc}")
            continue
        if mount == "/" or mount_dev == root_dev:
            warnings.append(f"skipping {raw_dir}: mountpoint {mount} shares filesystem with /")
            continue
        if mount_dev in seen_devs:
            continue
        seen_devs.add(mount_dev)
        mounts.append(mount)
    return mounts, warnings


def remove_temp_dirs(dirs: list[Path]) -> list[str]:
    """Remove temporary benchmark directories, returning any OSError warnings without raising."""
    warnings: list[str] = []

    def record_exc(path: str, exc: BaseException) -> None:
        if isinstance(exc, FileNotFoundError):
            return
        msg = f"failed to remove temporary benchmark path {path}: {exc}"
        warnings.append(msg)
        print(f"warning: {msg}", file=sys.stderr, flush=True)

    for path in dirs:
        try:
            if sys.version_info >= (3, 12):
                shutil.rmtree(path, onexc=lambda _fn, p, exc: record_exc(p, exc))
            else:
                shutil.rmtree(path, onerror=lambda _fn, p, exc_info: record_exc(p, exc_info[1]))
        except OSError as exc:
            record_exc(str(path), exc)
    return warnings


def reset_nvme_storage(
    nvme_dirs: list[str],
    *,
    nvme_backed: bool,
    keep_page_cache: bool,
) -> list[str]:
    """Sync, TRIM freed NVMe extents, and drop clean caches; returns any warnings without raising."""
    if not nvme_backed:
        return []

    warnings: list[str] = []

    def warn(msg: str) -> None:
        warnings.append(msg)
        print(f"warning: {msg}", file=sys.stderr, flush=True)

    if platform.system() != "Linux":
        warn(f"NVMe reset requires Linux (host is {platform.system()}); skipping TRIM and cache drop")
        return warnings
    if os.geteuid() != 0:
        warn("NVMe reset requires root (euid != 0); skipping TRIM and cache drop")
        return warnings

    if hasattr(os, "sync"):
        try:
            os.sync()
        except OSError as exc:
            warn(f"os.sync failed before fstrim: {exc}")

    fstrim = shutil.which("fstrim")
    if not fstrim:
        warn("fstrim not found; skipping NVMe TRIM")
    else:
        mounts, resolve_warnings = resolve_nvme_mountpoints(nvme_dirs)
        for msg in resolve_warnings:
            warn(msg)
        for mount in mounts:
            started = time.monotonic()
            try:
                proc = subprocess.run(
                    [fstrim, "-v", mount],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    timeout=120,
                    check=False,
                )
            except (OSError, subprocess.TimeoutExpired) as exc:
                warn(f"fstrim failed on {mount}: {exc}")
                continue
            elapsed = time.monotonic() - started
            output = proc.stdout.strip()
            if proc.returncode == 0:
                print(f"fstrim ({elapsed:.2f}s): {output or mount}", flush=True)
            else:
                warn(f"fstrim {mount} exited {proc.returncode}: {output}")

    if not keep_page_cache:
        drop_caches = Path("/proc/sys/vm/drop_caches")
        try:
            if not drop_caches.is_file():
                warn(f"{drop_caches} not found; skipping page-cache drop")
            else:
                if hasattr(os, "sync"):
                    os.sync()
                drop_caches.write_text("3\n", encoding="utf-8")
        except OSError as exc:
            warn(f"failed to drop page cache: {exc}")

    return warnings


def cmd_run(args: argparse.Namespace) -> int:
    started_all = time.monotonic()
    target_dir = Path(args.target_dir).resolve()
    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    nvme_dirs = [d for d in args.nvme_dirs.split(":") if d]
    if not nvme_dirs:
        raise ValueError("--nvme-dirs must list at least one directory")
    for d in nvme_dirs:
        Path(d).mkdir(parents=True, exist_ok=True)

    system = collect_system_info(
        nvme_dirs=nvme_dirs,
        nvme_backed=args.nvme_backed,
        bench_cpus=args.bench_cpus,
        commit=args.commit,
    )
    (out_dir / "system.json").write_text(json.dumps(system, indent=2) + "\n", encoding="utf-8")

    records: list[dict[str, Any]] = []
    suites = {"micro", "workloads", "nvme"} if args.suite == "all" else {args.suite}
    nvme_reset_warnings: list[str] = []

    def record_warning(msg: str) -> None:
        if msg not in nvme_reset_warnings:
            nvme_reset_warnings.append(msg)

    def record_nvme_reset(dirs: list[str]) -> None:
        for msg in reset_nvme_storage(
            dirs,
            nvme_backed=args.nvme_backed,
            keep_page_cache=args.keep_page_cache,
        ):
            record_warning(msg)

    def cleanup_and_reset(temp_dirs: list[Path], reset_dirs: list[str]) -> None:
        for msg in remove_temp_dirs(temp_dirs):
            record_warning(msg)
        record_nvme_reset(reset_dirs)

    if "micro" in suites:
        for bench_name in ("cache_paths", "shared_reads"):
            try:
                exe = find_executable(target_dir, bench_name, is_bench=True)
            except FileNotFoundError:
                if args.allow_missing:
                    print(f"Skipping absent bench {bench_name} (--allow-missing)", flush=True)
                    continue
                raise
            divan_args = ["--bench", "--color", "never"]
            if args.smoke:
                divan_args += ["--sample-count", "2", "--sample-size", "2"]
            else:
                divan_args += ["--max-time", "2"]
            stdout, _ = run_cmd(
                [str(exe)] + divan_args,
                bench_cpus=args.bench_cpus,
                timeout_s=120,
                log_path=out_dir / f"divan-{bench_name}.log",
            )
            parsed = parse_divan_output(bench_name, stdout)
            if not parsed:
                raise RuntimeError(f"failed to parse any divan results from {bench_name}")
            records.extend(parsed)

    if "workloads" in suites or "nvme" in suites:
        record_nvme_reset(nvme_dirs)

    if "workloads" in suites:
        exe: Path | None = None
        try:
            exe = find_executable(target_dir, "tier_workload")
        except FileNotFoundError:
            if not args.allow_missing:
                raise
            print("Skipping absent binary tier_workload (--allow-missing)", flush=True)
        if exe is not None:
            wl_json = out_dir / "tier_workload.json"
            wl_csv = out_dir / "tier_workload.csv"
            wl_dirs = [Path(tempfile.mkdtemp(prefix="t4-bench-workload-", dir=d)) for d in nvme_dirs]
            cmd = [str(exe)]
            for d in wl_dirs:
                cmd += ["--dir", str(d)]
            if args.smoke:
                cmd.append("--smoke")
            if args.keep_page_cache:
                cmd.append("--keep-page-cache")
            cmd += ["--out-csv", str(wl_csv), "--out-json", str(wl_json)]
            try:
                run_cmd(
                    cmd,
                    bench_cpus=args.bench_cpus,
                    timeout_s=180,
                    log_path=out_dir / "tier_workload.log",
                )
            finally:
                cleanup_and_reset(wl_dirs, nvme_dirs)
            records.extend(parse_tier_workload_json(wl_json))

    if "nvme" in suites:
        cold_exe = find_executable(target_dir, "cold_reads")
        cold_blocks = "8" if args.smoke else "16384"
        cold_in_flight = "4" if args.smoke else "128"
        cold_passes = "1" if args.smoke else "2"
        caches = ["t4"]
        if args.include_competitors:
            caches += ["foyer-tuned", "kismet"]
        for cache_kind in caches:
            cold_dir = Path(tempfile.mkdtemp(prefix=f"t4-bench-cold-{cache_kind}-", dir=nvme_dirs[0]))
            cold_csv = out_dir / f"cold_reads-{cache_kind}.csv"
            cmd = [
                str(cold_exe),
                "--cache",
                cache_kind,
                "--dir",
                str(cold_dir),
                "--blocks",
                cold_blocks,
                "--in-flight",
                cold_in_flight,
                "--passes",
                cold_passes,
                "--out",
                str(cold_csv),
                "--label",
                cache_kind,
            ]
            if args.keep_page_cache:
                cmd.append("--keep-page-cache")
            try:
                run_cmd(
                    cmd,
                    bench_cpus=args.bench_cpus,
                    timeout_s=300,
                    log_path=out_dir / f"cold_reads-{cache_kind}.log",
                )
            finally:
                cleanup_and_reset([cold_dir], [nvme_dirs[0]])
            records.extend(parse_cold_reads_csv(cold_csv, cache_kind))

        if len(nvme_dirs) > 1:
            if supports_multi_dir(cold_exe):
                striped_dirs = [
                    Path(tempfile.mkdtemp(prefix="t4-bench-cold-t4-striped-", dir=d))
                    for d in nvme_dirs
                ]
                cold_csv = out_dir / "cold_reads-t4-striped.csv"
                cmd = [str(cold_exe), "--cache", "t4"]
                for d in striped_dirs:
                    cmd += ["--dir", str(d)]
                cmd += [
                    "--blocks",
                    cold_blocks,
                    "--in-flight",
                    cold_in_flight,
                    "--passes",
                    cold_passes,
                    "--out",
                    str(cold_csv),
                    "--label",
                    "t4-striped",
                ]
                if args.keep_page_cache:
                    cmd.append("--keep-page-cache")
                try:
                    run_cmd(
                        cmd,
                        bench_cpus=args.bench_cpus,
                        timeout_s=300,
                        log_path=out_dir / "cold_reads-t4-striped.log",
                    )
                finally:
                    cleanup_and_reset(striped_dirs, nvme_dirs)
                records.extend(parse_cold_reads_csv(cold_csv, "t4-striped"))
            else:
                print(
                    "Skipping t4-striped cold_reads (binary does not support repeatable --dir)",
                    flush=True,
                )

        restart_exe = find_executable(target_dir, "disk_restart")
        restart_cases: list[tuple[str, int, int, int, int, int, bool]] = (
            [("smoke-4m", 8, 4, 1, 4, 4, False)]
            if args.smoke
            else [
                ("64m-files", 8192, 64, 2, 64, 64, False),
                ("1m-files", 2048, 1, 2, 64, 64, False),
            ]
        )
        if supports_churn_flag(restart_exe):
            if args.smoke:
                restart_cases.append(("smoke-churn", 8, 4, 1, 4, 4, True))
            else:
                restart_cases.append(("64m-churn", 4096, 64, 2, 64, 64, True))
        else:
            print(
                "Skipping churn disk_restart case (binary does not support --churn)",
                flush=True,
            )

        for case_name, blocks, file_blocks, restarts, in_flight, mem_mib, churn in restart_cases:
            restart_csv = out_dir / f"disk_restart-{case_name}.csv"
            restart_dirs = [
                Path(tempfile.mkdtemp(prefix=f"t4-bench-restart-{case_name}-", dir=d))
                for d in nvme_dirs
            ]
            cmd = [str(restart_exe)]
            for d in restart_dirs:
                cmd += ["--dir", str(d)]
            cmd += [
                "--blocks",
                str(blocks),
                "--file-blocks",
                str(file_blocks),
                "--restarts",
                str(restarts),
                "--in-flight",
                str(in_flight),
                "--memory-mib",
                str(mem_mib),
                "--label",
                case_name,
                "--out",
                str(restart_csv),
            ]
            if churn:
                cmd.append("--churn")
            try:
                run_cmd(
                    cmd,
                    bench_cpus=args.bench_cpus,
                    timeout_s=180,
                    log_path=out_dir / f"disk_restart-{case_name}.log",
                )
            finally:
                cleanup_and_reset(restart_dirs, nvme_dirs)
            records.extend(parse_disk_restart_csv(restart_csv, case_name))

    total_seconds = time.monotonic() - started_all
    if args.nvme_backed and ("workloads" in suites or "nvme" in suites):
        system["nvme_reset_complete"] = len(nvme_reset_warnings) == 0
    if nvme_reset_warnings:
        system["nvme_reset_warnings"] = nvme_reset_warnings
    if "nvme_reset_complete" in system or nvme_reset_warnings:
        (out_dir / "system.json").write_text(json.dumps(system, indent=2) + "\n", encoding="utf-8")
    payload = {
        "system": system,
        "total_seconds": round(total_seconds, 2),
        "results": records,
    }
    (out_dir / "results.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    summary = render_summary_markdown(system, records, total_seconds)
    (out_dir / "summary.md").write_text(summary + "\n", encoding="utf-8")
    print(summary)
    return 0


def cmd_compare(args: argparse.Namespace) -> int:
    base_data = json.loads(Path(args.base).read_text(encoding="utf-8"))
    head_data = json.loads(Path(args.head).read_text(encoding="utf-8"))
    base_map = {rec["id"]: rec for rec in base_data["results"]}
    threshold = float(args.regression_threshold)
    min_abs_delta_ns = float(getattr(args, "min_abs_delta_ns", 15.0))
    min_abs_delta_ms = float(getattr(args, "min_abs_delta_ms", 0.5))
    if not math.isfinite(threshold) or threshold < 0.0:
        raise ValueError(f"--regression-threshold must be finite and >= 0, got {threshold}")
    if not math.isfinite(min_abs_delta_ns) or min_abs_delta_ns < 0.0:
        raise ValueError(f"--min-abs-delta-ns must be finite and >= 0, got {min_abs_delta_ns}")
    if not math.isfinite(min_abs_delta_ms) or min_abs_delta_ms < 0.0:
        raise ValueError(f"--min-abs-delta-ms must be finite and >= 0, got {min_abs_delta_ms}")
    fail_on_regression = bool(getattr(args, "fail_on_regression", False))

    comparisons: list[dict[str, Any]] = []
    seen_head_ids: set[str] = set()
    regressions = 0
    improvements = 0
    new_benches = 0
    missing_benches = 0

    for head_rec in head_data["results"]:
        rec_id = head_rec["id"]
        seen_head_ids.add(rec_id)
        base_rec = base_map.get(rec_id)
        if base_rec is None:
            new_benches += 1
            comparisons.append(
                {
                    "id": rec_id,
                    "suite": head_rec["suite"],
                    "name": head_rec["name"],
                    "unit": head_rec["unit"],
                    "higher_is_better": head_rec["higher_is_better"],
                    "base": None,
                    "head": head_rec["value"],
                    "delta_pct": None,
                    "status": "new",
                }
            )
            continue

        base_val = float(base_rec["value"])
        head_val = float(head_rec["value"])
        delta_pct = ((head_val - base_val) / base_val * 100.0) if base_val != 0 else 0.0
        abs_delta = abs(head_val - base_val)
        higher = bool(head_rec["higher_is_better"])
        unit = head_rec["unit"]
        if unit == "ns":
            above_noise_floor = abs_delta >= min_abs_delta_ns
        elif unit == "ms":
            above_noise_floor = abs_delta >= min_abs_delta_ms
        else:
            above_noise_floor = True
        if abs_delta == 0.0 or delta_pct == 0.0 or not above_noise_floor:
            is_reg = False
            is_imp = False
        elif higher:
            is_reg = delta_pct <= -threshold
            is_imp = delta_pct >= threshold
        else:
            is_reg = delta_pct >= threshold
            is_imp = delta_pct <= -threshold

        if is_reg:
            status = "regression"
            regressions += 1
        elif is_imp:
            status = "improvement"
            improvements += 1
        else:
            status = "neutral"

        comparisons.append(
            {
                "id": rec_id,
                "suite": head_rec["suite"],
                "name": head_rec["name"],
                "unit": head_rec["unit"],
                "higher_is_better": higher,
                "base": base_val,
                "head": head_val,
                "delta_pct": round(delta_pct, 2),
                "status": status,
            }
        )

    for base_rec in base_data["results"]:
        rec_id = base_rec["id"]
        if rec_id in seen_head_ids:
            continue
        missing_benches += 1
        comparisons.append(
            {
                "id": rec_id,
                "suite": base_rec["suite"],
                "name": base_rec["name"],
                "unit": base_rec["unit"],
                "higher_is_better": bool(base_rec["higher_is_better"]),
                "base": float(base_rec["value"]),
                "head": None,
                "delta_pct": None,
                "status": "missing",
            }
        )

    system = head_data["system"]
    base_sha = (args.base_sha or base_data["system"].get("commit", "base"))[:10]
    head_sha = (args.head_sha or system.get("commit", "head"))[:10]
    compared = len(comparisons) - new_benches - missing_benches
    if regressions > 0 and missing_benches > 0:
        status_badge = (
            f"⚠️ {regressions} regression(s) (>= {threshold:.0f}%), "
            f"{missing_benches} missing benchmark(s)"
        )
    elif regressions > 0:
        status_badge = f"⚠️ {regressions} regression(s) (>= {threshold:.0f}%)"
    elif missing_benches > 0:
        status_badge = f"⚠️ {missing_benches} missing benchmark(s)"
    elif compared == 0:
        status_badge = f"ℹ️ Insufficient baseline coverage (0 comparable, {new_benches} new)"
    else:
        status_badge = f"✅ No regressions >= {threshold:.0f}% ({compared} compared)"
    lines = [
        f"## t4 Benchmark Comparison: `{base_sha}` → `{head_sha}`",
        "",
        (
            f"**{status_badge}** · {improvements} improvement(s) · "
            f"{new_benches} new · {missing_benches} missing"
        ),
        "",
        (
            f"- **Host:** `{system['arch']}` · `{system['cpu_count']}` CPUs "
            f"(`{system['cpu_model']}`) · `nvme_backed={system['nvme_backed']}`"
        ),
    ]
    if args.run_url:
        lines.append(f"- **Workflow run:** {args.run_url}")
    base_reset_warnings = list(base_data["system"].get("nvme_reset_warnings") or [])
    head_reset_warnings = list(system.get("nvme_reset_warnings") or [])
    if base_reset_warnings or head_reset_warnings:
        lines.append("")
        lines.append("> ⚠️ **Incomplete NVMe reset:** paired isolation was degraded during this run.")
        if base_reset_warnings:
            lines.append(f"> - Base: {'; '.join(base_reset_warnings)}")
        if head_reset_warnings:
            lines.append(f"> - Head: {'; '.join(head_reset_warnings)}")
    lines.append("")

    for suite_key, title in [
        ("micro", "Microbenchmarks (divan)"),
        ("workloads", "Tier Workloads"),
        ("nvme", "NVMe Disk & Persistence"),
    ]:
        group = [c for c in comparisons if c["suite"] == suite_key]
        if not group:
            continue
        lines.append(f"### {title}")
        lines.append("")
        lines.append("| Benchmark | Base | Head | Delta | Status |")
        lines.append("| --- | ---: | ---: | ---: | --- |")
        for c in group:
            if c["head"] is None:
                base_str = format_value(c["base"], c["unit"])
                lines.append(f"| `{c['name']}` | {base_str} | **—** | missing | ❌ |")
                continue
            head_str = format_value(c["head"], c["unit"])
            if c["base"] is None:
                base_str = "—"
                delta_str = "new"
                badge = "🆕"
            else:
                base_str = format_value(c["base"], c["unit"])
                sign = "+" if c["delta_pct"] >= 0 else ""
                delta_str = f"{sign}{c['delta_pct']:.1f}%"
                badge = {"regression": "🔴", "improvement": "🟢", "neutral": "⚪"}[c["status"]]
            lines.append(f"| `{c['name']}` | {base_str} | **{head_str}** | {delta_str} | {badge} |")
        lines.append("")

    markdown = "\n".join(lines) + "\n"
    Path(args.out_md).write_text(markdown, encoding="utf-8")
    summary_json = {
        "base_sha": base_sha,
        "head_sha": head_sha,
        "threshold_pct": threshold,
        "min_abs_delta_ns": min_abs_delta_ns,
        "min_abs_delta_ms": min_abs_delta_ms,
        "compared": compared,
        "regressions": regressions,
        "improvements": improvements,
        "new": new_benches,
        "missing": missing_benches,
        "nvme_reset_warnings": {
            "base": base_reset_warnings,
            "head": head_reset_warnings,
        },
        "comparisons": comparisons,
    }
    Path(args.out_json).write_text(json.dumps(summary_json, indent=2) + "\n", encoding="utf-8")
    print(markdown)
    if fail_on_regression and (regressions > 0 or missing_benches > 0):
        return 1
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="t4 benchmark runner and comparator")
    sub = parser.add_subparsers(dest="command", required=True)

    build_p = sub.add_parser("build", help="build and stage release t4-bench executables")
    build_p.add_argument("--repo-root", default=".", help="repository root directory")
    build_p.add_argument("--out-dir", required=True, help="directory to stage built executables")
    build_p.set_defaults(func=cmd_build)

    run_p = sub.add_parser("run", help="run prebuilt t4-bench suites and emit results.json")
    run_p.add_argument("--target-dir", required=True, help="path to cargo release target dir")
    run_p.add_argument("--nvme-dirs", required=True, help="colon-separated cache directories")
    run_p.add_argument("--out-dir", required=True, help="output directory for results and logs")
    run_p.add_argument(
        "--suite",
        choices=["all", "micro", "workloads", "nvme"],
        default="all",
    )
    run_p.add_argument("--include-competitors", action="store_true")
    run_p.add_argument("--smoke", action="store_true")
    run_p.add_argument("--keep-page-cache", action="store_true")
    run_p.add_argument("--nvme-backed", action="store_true")
    run_p.add_argument("--allow-missing", action="store_true")
    run_p.add_argument("--bench-cpus", default=None)
    run_p.add_argument("--commit", default="unknown")
    run_p.set_defaults(func=cmd_run)

    cmp_p = sub.add_parser("compare", help="compare base and head results.json files")
    cmp_p.add_argument("--base", required=True)
    cmp_p.add_argument("--head", required=True)
    cmp_p.add_argument("--out-md", required=True)
    cmp_p.add_argument("--out-json", required=True)
    cmp_p.add_argument("--regression-threshold", type=float, default=10.0)
    cmp_p.add_argument("--min-abs-delta-ns", type=float, default=15.0)
    cmp_p.add_argument("--min-abs-delta-ms", type=float, default=0.5)
    cmp_p.add_argument("--fail-on-regression", action="store_true")
    cmp_p.add_argument("--base-sha", default=None)
    cmp_p.add_argument("--head-sha", default=None)
    cmp_p.add_argument("--run-url", default=None)
    cmp_p.set_defaults(func=cmd_compare)

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
