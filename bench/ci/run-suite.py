#!/usr/bin/env python3
"""Run and compare t4 benchmark suites on bare-metal CI hosts or locally.

Zero external Python dependencies (stdlib only).
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import datetime as dt
import errno
import functools
import glob
import json
import math
import mmap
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

try:
    import resource
except ImportError:
    resource = None  # type: ignore[assignment]


TIME_UNIT_TO_NS = {
    "ns": 1.0,
    "µs": 1_000.0,
    "us": 1_000.0,
    "ms": 1_000_000.0,
    "s": 1_000_000_000.0,
}

# Tail-latency (p99) and one-shot teardown (drop_ms, shutdown_ms) metrics have high
# intrinsic single-run variance on bare metal; report them in comparison tables without
# letting them trip the hard regression gate.
INFORMATIONAL_METRICS = frozenset({"p99_ns", "p99_us", "drop_ms", "shutdown_ms"})

# Workloads whose tail latency IS the primary behavior under test: `net_straggler_raced`
# injects a delayed straggler on every 16th request (6.25%), so p50 measures unaffected
# reads while p99 directly gates raced straggler latency.
GATED_TAIL_IDS = frozenset({"workloads/net_straggler_raced/p99_ns"})

# Minimum absolute regression/improvement deltas required to trip the gate on ns and ms
# metrics so sub-floor clock/fsync jitter (including ~0.16 ms paired A/A log-replay
# variance on c8gd.metal-24xl) is ignored without masking real regressions on sub-50 ns
# RAM hot paths or 1-3 ms disk_restart replays.
DEFAULT_MIN_ABS_DELTA_NS = 5.0
DEFAULT_MIN_ABS_DELTA_MS = 0.25

# `net_straggler_raced` runs over `SimulatedStore` + `tokio::time::sleep`, whose 1 ms timer-wheel
# ticks quantize the two cascaded sleeps (hedge trigger + racer first-byte arrival) into ~1.1 ms
# steps (e.g. 7.46 ms vs 8.58 ms), whereas degraded or broken straggler racing adds >= 3-34 ms.
TOKIO_TIMER_MIN_ABS_DELTA_NS: dict[str, float] = {
    "workloads/net_straggler_raced/p50_ns": 1_500_000.0,
    "workloads/net_straggler_raced/p99_ns": 1_500_000.0,
}

# On single-mount NVMe runners (e.g. RunsOn's `/mnt/ephemeral` RAID0), create 3 dedicated
# stripe subdirectories inside the `t4-striped` phase directory so multi-file `DiskStriping`
# / `CacheFiles` (> 1 cache file) is always benchmarked alongside single-file `t4`.
SINGLE_MOUNT_STRIPE_COUNT = 3

VALID_SUITES = ("micro", "workloads", "nvme")

EXPECTED_MICRO_IDS_BY_BENCH: dict[str, frozenset[str]] = {
    "cache_paths": frozenset(
        {
            "micro/cache_paths/cold_point_read_bypass/4096",
            "micro/cache_paths/cold_point_read_bypass/65536",
            "micro/cache_paths/cold_point_read_discard/4096",
            "micro/cache_paths/cold_point_read_discard/65536",
            "micro/cache_paths/contended_try_read_memory_hit/4096/t=1",
            "micro/cache_paths/contended_try_read_memory_hit/4096/t=16",
            "micro/cache_paths/contended_try_read_memory_hit/1048576/t=1",
            "micro/cache_paths/contended_try_read_memory_hit/1048576/t=16",
            "micro/cache_paths/contended_warm_ram_read/4096/t=1",
            "micro/cache_paths/contended_warm_ram_read/4096/t=16",
            "micro/cache_paths/contended_warm_ram_read/1048576/t=1",
            "micro/cache_paths/contended_warm_ram_read/1048576/t=16",
            "micro/cache_paths/object_store_get_range_warm/4096",
            "micro/cache_paths/object_store_get_range_warm/1048576",
            "micro/cache_paths/remote_admit_committed_try_read/4096",
            "micro/cache_paths/remote_admit_committed_try_read/1048576",
            "micro/cache_paths/remote_immutable_try_read_memory_hit/64",
            "micro/cache_paths/remote_immutable_try_read_memory_hit/4096",
            "micro/cache_paths/remote_immutable_try_read_memory_hit/1048576",
            "micro/cache_paths/remote_immutable_warm_ram_read/4096",
            "micro/cache_paths/remote_immutable_warm_ram_read/1048576",
            "micro/cache_paths/remote_try_read_memory_hit/64",
            "micro/cache_paths/remote_try_read_memory_hit/4096",
            "micro/cache_paths/remote_try_read_memory_hit/1048576",
            "micro/cache_paths/remote_warm_ram_read/4096",
            "micro/cache_paths/remote_warm_ram_read/1048576",
            "micro/cache_paths/t4_caching_write_through_put_read/4096",
            "micro/cache_paths/t4_caching_write_through_put_read/1048576",
            "micro/cache_paths/try_read_memory_miss",
            "micro/cache_paths/warm_ram_read_pins_exhausted/4096",
            "micro/cache_paths/warm_ram_read_pins_exhausted/1048576",
            "micro/cache_paths/try_read_memory_hit/64",
            "micro/cache_paths/try_read_memory_hit/4096",
            "micro/cache_paths/try_read_memory_hit/1048576",
            "micro/cache_paths/try_read_memory_hit/2097152",
            "micro/cache_paths/warm_ram_read/4096",
            "micro/cache_paths/warm_ram_read/65536",
            "micro/cache_paths/warm_ram_read/1048576",
            "micro/cache_paths/warm_ram_read/2097152",
        }
    ),
    "shared_reads": frozenset(
        {
            "micro/shared_reads/client_reads_hot/4096",
            "micro/shared_reads/client_reads_hot/1048576",
            "micro/shared_reads/client_reads_hot_contended/4096",
            "micro/shared_reads/client_reads_hot_contended/1048576",
            "micro/shared_reads/owner_reads_hot/4096",
            "micro/shared_reads/owner_reads_hot/1048576",
            "micro/shared_reads/unshared_reads_hot/4096",
            "micro/shared_reads/unshared_reads_hot/1048576",
        }
    ),
}

EXPECTED_WORKLOAD_IDS: frozenset[str] = frozenset(
    {
        "workloads/spillover_scan_pass1_cold/gb_per_s",
        "workloads/spillover_scan_pass2_warm/gb_per_s",
        "workloads/cold_point_4k_bypass/p50_ns",
        "workloads/cold_point_4k_widen/p50_ns",
        "workloads/cold_tail_default_4k/p50_ns",
        "workloads/warm_try_read_memory_4k/p50_ns",
        "workloads/warm_try_read_memory_1m/p50_ns",
        "workloads/warm_file_read_4k/p50_ns",
        "workloads/warm_file_read_1m/p50_ns",
        "workloads/warm_try_read_memory_contended_4k/p50_ns",
        "workloads/warm_file_read_contended_1m/p50_ns",
        "workloads/net_coalesce_and_merge/gb_per_s",
        "workloads/net_straggler_raced/p50_ns",
        "workloads/net_straggler_raced/p99_ns",
        "workloads/compaction_path_churn/gb_per_s",
        "workloads/compaction_path_churn/durable_gb_per_s",
    }
)


def expected_nvme_ids(*, smoke: bool, include_competitors: bool) -> frozenset[str]:
    caches = ["t4", "t4-striped"]
    if include_competitors:
        caches += ["foyer-tuned", "kismet"]
    ids: set[str] = set()
    for cache_tag in caches:
        ids.add(f"nvme/cold_reads/{cache_tag}/throughput")
        ids.add(f"nvme/cold_reads/{cache_tag}/p99_us")
    restart_cases = (
        ("smoke-4m", "smoke-churn") if smoke else ("64m-files", "1m-files", "64m-churn")
    )
    for case_name in restart_cases:
        ids.add(f"nvme/disk_restart/{case_name}/build_ms")
        ids.add(f"nvme/disk_restart/{case_name}/log_replay_ms")
    return frozenset(ids)


def validate_suite_completeness(
    system: dict[str, Any],
    records: list[dict[str, Any]],
    label: str,
    *,
    suite_override: str | None = None,
    ignore_allow_missing: bool = False,
) -> None:
    """Enforce expected benchmark record completeness for a declared suite."""
    suite = suite_override if suite_override is not None else system.get("suite")
    if suite is None:
        return
    if not isinstance(suite, str) or suite not in ("all", *VALID_SUITES):
        raise ValueError(f"{label} payload has invalid suite {suite!r}")

    for flag_name in ("smoke", "include_competitors", "allow_missing"):
        flag_val = system.get(flag_name)
        if flag_val is not None and not isinstance(flag_val, bool):
            raise ValueError(
                f"{label} payload system.{flag_name} must be boolean, got {flag_val!r}"
            )

    smoke = bool(system.get("smoke", False))
    include_competitors = bool(system.get("include_competitors", False))
    allow_missing = False if ignore_allow_missing else bool(system.get("allow_missing", False))
    if allow_missing:
        return

    expected_suites = set(VALID_SUITES) if suite == "all" else {suite}
    present_ids = {rec["id"] for rec in records}
    present_suites = {rec["suite"] for rec in records}

    missing_suites = sorted(expected_suites - present_suites)
    if missing_suites:
        raise ValueError(
            f"{label} payload for suite {suite!r} is missing required suite(s): {missing_suites}"
        )

    missing_ids: set[str] = set()
    if "micro" in expected_suites:
        for bench_name, bench_ids in EXPECTED_MICRO_IDS_BY_BENCH.items():
            prefix = f"micro/{bench_name}/"
            if smoke:
                if not any(rec_id.startswith(prefix) for rec_id in present_ids):
                    missing_ids.add(f"{prefix}*")
            else:
                missing_ids.update(bench_ids - present_ids)

    if "workloads" in expected_suites:
        missing_ids.update(EXPECTED_WORKLOAD_IDS - present_ids)

    if "nvme" in expected_suites:
        missing_ids.update(
            expected_nvme_ids(smoke=smoke, include_competitors=include_competitors) - present_ids
        )

    if missing_ids:
        raise ValueError(
            f"{label} payload for suite {suite!r} is missing expected benchmark record(s): "
            f"{sorted(missing_ids)}"
        )

# Cap microbenchmark process affinity to a fixed contiguous CPU subset so divan's
# multi-threaded benches (`t=16` in cache_paths, `t=4` in shared_reads) map onto the
# exact same cores on every run instead of scattering across 90+ host cores.
MICRO_BENCH_MAX_CPUS = {
    "cache_paths": 16,
    "shared_reads": 8,
}

DIVAN_TIME_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*(ns|µs|us|ms|s)\s*$")
DIVAN_BRANCH_RE = re.compile(r"^(?P<prefix>[│\s]*)(?P<branch>[├╰]─)\s+(?P<rest>.*)$")


def slice_cpu_list(cpu_spec: str, max_cpus: int) -> str:
    """Return the first `max_cpus` CPUs from a Linux taskset cpulist spec (or cpu_spec unchanged)."""
    if max_cpus <= 0 or not cpu_spec.strip():
        return cpu_spec
    cpus: list[int] = []
    seen: set[int] = set()
    for part in cpu_spec.split(","):
        token = part.strip()
        if not token:
            return cpu_spec
        stride = 1
        if ":" in token:
            range_part, stride_part = token.split(":", 1)
            if not stride_part.isdigit():
                return cpu_spec
            stride = int(stride_part)
            if stride <= 0:
                return cpu_spec
            token = range_part
        if "-" in token:
            start_s, end_s = token.split("-", 1)
            if not (start_s.isdigit() and end_s.isdigit()):
                return cpu_spec
            start, end = int(start_s), int(end_s)
            if end < start:
                return cpu_spec
            seq = range(start, end + 1, stride)
        else:
            if stride != 1 or not token.isdigit():
                return cpu_spec
            seq = (int(token),)
        if len(cpus) <= max_cpus:
            for cpu in seq:
                if cpu not in seen:
                    seen.add(cpu)
                    cpus.append(cpu)
                    if len(cpus) > max_cpus:
                        break
    if len(cpus) <= max_cpus:
        return cpu_spec
    return ",".join(str(cpu) for cpu in cpus[:max_cpus])


def is_informational_record(rec: dict[str, Any]) -> bool:
    rec_id = rec.get("id")
    if isinstance(rec_id, str) and rec_id in GATED_TAIL_IDS:
        return False
    metric = rec.get("metric")
    if isinstance(metric, str) and metric:
        return metric in INFORMATIONAL_METRICS
    return str(rec_id or "").rsplit("/", 1)[-1] in INFORMATIONAL_METRICS


def parse_time_to_ns(token: str) -> float | None:
    match = DIVAN_TIME_RE.match(token)
    if not match:
        return None
    return float(match.group(1)) * TIME_UNIT_TO_NS[match.group(2)]


def divan_uses_mean(full_name: str, leaf_name: str) -> bool:
    """Use mean for multi-threaded contended Divan benches whose sample median sits on a
    bimodal fast/slow mesh-tile cliff while pooled mean averages smoothly across fixtures."""
    if not full_name.startswith("contended_") or not leaf_name.startswith("t="):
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
        prefix = match.group("prefix")
        depth = len(prefix) // 3
        rest = match.group("rest")
        cols = [part.strip() for part in rest.split("│")]
        head = cols[0]

        # Group header lines have no timing columns (all remaining columns are blank).
        if len(cols) >= 4 and all(col == "" for col in cols[1:]):
            if not head:
                raise ValueError(
                    f"malformed divan group header in {suite_name} line {line_no}: {raw_line!r}"
                )
            del group_stack[depth:]
            group_stack.append(head)
            continue

        if len(cols) < 6:
            raise ValueError(
                f"malformed divan row in {suite_name} line {line_no}: "
                f"expected 6 columns, got {len(cols)}: {raw_line!r}"
            )

        head_parts = head.split()
        if len(head_parts) < 3:
            raise ValueError(
                f"malformed divan timing row in {suite_name} line {line_no}: {raw_line!r}"
            )
        # Last two tokens of col 0 are `<number> <unit>` for `fastest`.
        fastest_ns = parse_time_to_ns(f"{head_parts[-2]} {head_parts[-1]}")
        slowest_ns = parse_time_to_ns(cols[1])
        median_ns = parse_time_to_ns(cols[2])
        mean_ns = parse_time_to_ns(cols[3])
        if fastest_ns is None or median_ns is None or mean_ns is None or slowest_ns is None:
            raise ValueError(
                f"malformed divan timing values in {suite_name} line {line_no}: {raw_line!r}"
            )
        for col_name, timing_ns in (
            ("fastest", fastest_ns),
            ("slowest", slowest_ns),
            ("median", median_ns),
            ("mean", mean_ns),
        ):
            if not math.isfinite(timing_ns) or timing_ns < 0.0:
                raise ValueError(
                    f"invalid divan {col_name} timing in {suite_name} line {line_no}: {raw_line!r}"
                )

        leaf_name = " ".join(head_parts[:-2])
        if not leaf_name:
            raise ValueError(
                f"malformed divan leaf name in {suite_name} line {line_no}: {raw_line!r}"
            )
        del group_stack[depth:]
        full_name = "/".join([*group_stack, leaf_name])

        if cols[4] and not cols[4].isdigit():
            raise ValueError(
                f"malformed divan samples count in {suite_name} line {line_no}: {raw_line!r}"
            )
        if cols[5] and not cols[5].isdigit():
            raise ValueError(
                f"malformed divan iters count in {suite_name} line {line_no}: {raw_line!r}"
            )
        samples = int(cols[4]) if cols[4] else None
        iters = int(cols[5]) if cols[5] else None
        use_mean = divan_uses_mean(full_name, leaf_name)
        primary_ns = mean_ns if use_mean else median_ns
        if primary_ns <= 0.0:
            raise ValueError(
                f"non-positive divan timing in {suite_name} line {line_no}: {raw_line!r}"
            )
        rec_id = f"micro/{suite_name}/{full_name}"
        if rec_id in seen_ids:
            raise ValueError(
                f"duplicate divan benchmark id {rec_id!r} in {suite_name} line {line_no}"
            )
        seen_ids.add(rec_id)
        records.append(
            {
                "id": rec_id,
                "suite": "micro",
                "name": f"{suite_name}::{full_name}",
                "metric": "mean_ns" if use_mean else "median_ns",
                "value": round(primary_ns, 3),
                "unit": "ns",
                "higher_is_better": False,
                "details": {
                    "fastest_ns": round(fastest_ns, 3),
                    "slowest_ns": round(slowest_ns, 3),
                    "median_ns": round(median_ns, 3),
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


# Raise soft RLIMIT_NOFILE to at least 65536 when lower (e.g. sudo's default 1024)
# so multi-file competitors like foyer-tuned at 16k blocks never hit EMFILE.
BENCH_NOFILE_LIMIT = 65536


def prlimit_nofile_candidates() -> list[str]:
    if resource is None:
        return []
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY or soft >= BENCH_NOFILE_LIMIT:
        return []
    if hard == resource.RLIM_INFINITY:
        return [f"--nofile={BENCH_NOFILE_LIMIT}:unlimited"]
    if hard >= BENCH_NOFILE_LIMIT:
        return [f"--nofile={BENCH_NOFILE_LIMIT}:{hard}"]
    candidates: list[str] = []
    if os.geteuid() == 0:
        candidates.append(f"--nofile={BENCH_NOFILE_LIMIT}:{BENCH_NOFILE_LIMIT}")
    if hard > soft:
        candidates.append(f"--nofile={hard}:{hard}")
    return candidates


def probe_prlimit_flag(flag: str, true_bin: str) -> bool:
    probe = subprocess.run(
        ["prlimit", flag, true_bin],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=5,
        check=False,
    )
    return probe.returncode == 0


@functools.lru_cache(maxsize=1)
def prlimit_flags() -> tuple[str, ...]:
    if platform.system() != "Linux" or not shutil.which("prlimit"):
        return ()
    true_bin = shutil.which("true") or "/bin/true"
    flags: list[str] = []
    if os.geteuid() == 0 and probe_prlimit_flag("--memlock=unlimited:unlimited", true_bin):
        flags.append("--memlock=unlimited:unlimited")
    for candidate in prlimit_nofile_candidates():
        if probe_prlimit_flag(candidate, true_bin):
            flags.append(candidate)
            break
    return tuple(flags)


def prepare_host_memory(proc_vm_dir: Path = Path("/proc/sys/vm")) -> list[str]:
    """Flush clean page cache and compact buddy pages on Linux (root) before microbenches.

    Paired bare-metal runs execute `base` (including ~30 GiB of retained NVMe files) before
    `head`. Without dropping caches and compacting free zones before `divan`, `head` can fall
    back from 2 MiB transparent huge pages to fragmented 4 KiB pages on 1-2 MiB copy benches.
    """
    geteuid = getattr(os, "geteuid", None)
    if platform.system() != "Linux" or geteuid is None or geteuid() != 0:
        return []
    sync_fn = getattr(os, "sync", None)
    if sync_fn is not None:
        sync_fn()
    applied: list[str] = []
    for name, payload in (("drop_caches", b"3\n"), ("compact_memory", b"1\n")):
        ctl = proc_vm_dir / name
        try:
            with os.fdopen(os.open(ctl, os.O_WRONLY), "wb") as f:
                f.write(payload)
            applied.append(name)
        except OSError as exc:
            sys.stderr.write(f"warning: failed to write {ctl}: {exc}\n")
    return applied


def wrap_command(cmd: list[str], bench_cpus: str | None) -> list[str]:
    wrapped = list(cmd)
    if bench_cpus and shutil.which("taskset"):
        wrapped = ["taskset", "-c", bench_cpus] + wrapped
    flags = prlimit_flags()
    if flags:
        wrapped = ["prlimit", *flags] + wrapped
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
    gb_per_s = _require_positive_float(
        float(last["gb_per_s"]), f"cold_reads {suite_tag} gb_per_s"
    )
    p50_us = _require_finite_float(float(last["p50_us"]), f"cold_reads {suite_tag} p50_us")
    p99_us = _require_positive_float(float(last["p99_us"]), f"cold_reads {suite_tag} p99_us")
    max_us = _require_finite_float(float(last["max_us"]), f"cold_reads {suite_tag} max_us")
    seconds = _require_finite_float(float(last["seconds"]), f"cold_reads {suite_tag} seconds")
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
                "seconds": seconds,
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
    build_ms = _require_positive_float(
        float(last["build_ms"]), f"disk_restart {case_name} build_ms"
    )
    last_drop_ms = (
        _require_finite_float(float(last["drop_ms"]), f"disk_restart {case_name} drop_ms")
        if last["drop_ms"]
        else 0.0
    )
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
    first_build_ms = _require_positive_float(
        float(first["build_ms"]), f"disk_restart {case_name} log_replay_ms"
    )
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
            "value": round(first_build_ms, 3),
            "unit": "ms",
            "higher_is_better": False,
            "details": dict(first_details),
        }
    )
    first_drop_raw = (first.get("drop_ms") or "").strip()
    if first_drop_raw:
        first_drop_ms = _require_positive_float(
            float(first_drop_raw), f"disk_restart {case_name} drop_ms"
        )
        records.append(
            {
                "id": f"nvme/disk_restart/{case_name}/drop_ms",
                "suite": "nvme",
                "name": f"disk_restart::{case_name} (drop)",
                "metric": "drop_ms",
                "value": round(first_drop_ms, 3),
                "unit": "ms",
                "higher_is_better": False,
                "details": dict(first_details),
            }
        )
    return records


def _require_finite_float(val: Any, label: str) -> float:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"{label} must be a finite number, got {val!r}")
    val_f = float(val)
    if not math.isfinite(val_f):
        raise ValueError(f"{label} must be a finite number, got {val!r}")
    return val_f


def _require_positive_float(val: Any, label: str) -> float:
    val_f = _require_finite_float(val, label)
    if val_f <= 0.0:
        raise ValueError(f"{label} must be > 0, got {val!r}")
    return val_f


def _require_non_negative_int(val: Any, label: str) -> int:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"{label} must be a finite non-negative integer, got {val!r}")
    if isinstance(val, float):
        if not math.isfinite(val) or not val.is_integer():
            raise ValueError(f"{label} must be a finite non-negative integer, got {val!r}")
        int_val = int(val)
    else:
        int_val = val
    if int_val < 0:
        raise ValueError(f"{label} must be >= 0, got {val!r}")
    return int_val


def _atomic_write_text(path: Path, text: str) -> None:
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


def parse_tier_workload_json(json_path: Path) -> list[dict[str, Any]]:
    data = json.loads(json_path.read_text(encoding="utf-8"))
    if not data:
        raise RuntimeError(f"tier_workload produced no rows in {json_path}")
    records: list[dict[str, Any]] = []
    for item in data:
        case = item["case"]
        cpu_seconds = item.get("cpu_seconds")
        cpu_val = (
            _require_finite_float(cpu_seconds, f"tier_workload {case} cpu_seconds")
            if cpu_seconds is not None
            else None
        )
        shutdown_ms = item.get("shutdown_ms")
        shutdown_val = (
            _require_positive_float(shutdown_ms, f"tier_workload {case} shutdown_ms")
            if shutdown_ms is not None
            else None
        )
        durable_gb_per_s = item.get("durable_gb_per_s")
        durable_gb_val = (
            _require_positive_float(durable_gb_per_s, f"tier_workload {case} durable_gb_per_s")
            if durable_gb_per_s is not None
            else None
        )
        durable_cpu_seconds = item.get("durable_cpu_seconds")
        durable_cpu_val = (
            _require_finite_float(
                durable_cpu_seconds, f"tier_workload {case} durable_cpu_seconds"
            )
            if durable_cpu_seconds is not None
            else None
        )
        resident_paths_raw = item.get("resident_paths")
        resident_paths = (
            _require_non_negative_int(resident_paths_raw, f"tier_workload {case} resident_paths")
            if resident_paths_raw is not None
            else None
        )
        ops_raw = item.get("ops")
        if ops_raw is not None:
            _require_non_negative_int(ops_raw, f"tier_workload {case} ops")
        source_gets = _require_non_negative_int(
            item.get("source_gets"), f"tier_workload {case} source_gets"
        )
        fetched_bytes = _require_non_negative_int(
            item.get("fetched_bytes"), f"tier_workload {case} fetched_bytes"
        )
        asked_bytes = _require_non_negative_int(
            item.get("asked_bytes"), f"tier_workload {case} asked_bytes"
        )
        p50_ns_raw = item.get("p50_ns")
        p99_ns_raw = item.get("p99_ns")
        max_ns_raw = item.get("max_ns")
        gb_per_s_raw = item.get("gb_per_s")
        elapsed_ms_raw = item.get("elapsed_ms")
        ops_per_s_raw = item.get("ops_per_s")
        if max_ns_raw is not None:
            _require_finite_float(max_ns_raw, f"tier_workload {case} max_ns")
        if elapsed_ms_raw is not None:
            _require_finite_float(elapsed_ms_raw, f"tier_workload {case} elapsed_ms")
        if ops_per_s_raw is not None:
            _require_finite_float(ops_per_s_raw, f"tier_workload {case} ops_per_s")
        if p99_ns_raw is not None:
            p99_checked = _require_finite_float(p99_ns_raw, f"tier_workload {case} p99_ns")
            if p99_checked < 0.0:
                raise ValueError(f"tier_workload {case} p99_ns must be >= 0, got {p99_ns_raw!r}")
        else:
            p99_checked = None

        is_latency_primary = case.startswith(
            ("warm_", "cold_point_", "cold_tail_", "net_straggler_")
        )
        if is_latency_primary:
            p50_val = _require_positive_float(p50_ns_raw, f"tier_workload {case} p50_ns")
            if gb_per_s_raw is not None:
                _require_finite_float(gb_per_s_raw, f"tier_workload {case} gb_per_s")
            details: dict[str, Any] = {
                "p99_ns": p99_ns_raw,
                "max_ns": max_ns_raw,
                "gb_per_s": gb_per_s_raw,
                "ops_per_s": ops_per_s_raw,
                "source_gets": source_gets,
                "fetched_bytes": fetched_bytes,
                "asked_bytes": asked_bytes,
            }
            if cpu_val is not None:
                details["cpu_seconds"] = round(cpu_val, 4)
            records.append(
                {
                    "id": f"workloads/{case}/p50_ns",
                    "suite": "workloads",
                    "name": f"tier_workload::{case} (p50)",
                    "metric": "p50_ns",
                    "value": round(p50_val, 1),
                    "unit": "ns",
                    "higher_is_better": False,
                    "details": details,
                }
            )
        else:
            gb_val = _require_positive_float(gb_per_s_raw, f"tier_workload {case} gb_per_s")
            if p50_ns_raw is not None:
                _require_finite_float(p50_ns_raw, f"tier_workload {case} p50_ns")
            details = {
                "elapsed_ms": elapsed_ms_raw,
                "p50_ns": p50_ns_raw,
                "p99_ns": p99_ns_raw,
                "source_gets": source_gets,
                "fetched_bytes": fetched_bytes,
                "asked_bytes": asked_bytes,
            }
            if cpu_val is not None:
                details["cpu_seconds"] = round(cpu_val, 4)
            if shutdown_val is not None:
                details["shutdown_ms"] = round(shutdown_val, 6)
            if resident_paths is not None:
                details["resident_paths"] = resident_paths
            records.append(
                {
                    "id": f"workloads/{case}/gb_per_s",
                    "suite": "workloads",
                    "name": f"tier_workload::{case} (throughput)",
                    "metric": "gb_per_s",
                    "value": round(gb_val, 3),
                    "unit": "GB/s",
                    "higher_is_better": True,
                    "details": details,
                }
            )

        if durable_gb_val is not None:
            durable_details: dict[str, Any] = {
                "source_gets": source_gets,
                "fetched_bytes": fetched_bytes,
                "asked_bytes": asked_bytes,
            }
            if shutdown_val is not None:
                durable_details["shutdown_ms"] = round(shutdown_val, 6)
            if durable_cpu_val is not None:
                durable_details["cpu_seconds"] = round(durable_cpu_val, 4)
            if resident_paths is not None:
                durable_details["resident_paths"] = resident_paths
            records.append(
                {
                    "id": f"workloads/{case}/durable_gb_per_s",
                    "suite": "workloads",
                    "name": f"tier_workload::{case} (durable throughput)",
                    "metric": "durable_gb_per_s",
                    "value": round(durable_gb_val, 3),
                    "unit": "GB/s",
                    "higher_is_better": True,
                    "details": durable_details,
                }
            )

        if case == "net_straggler_raced":
            p99_val = _require_positive_float(p99_ns_raw, f"tier_workload {case} p99_ns")
        else:
            p99_val = p99_checked if (p99_checked is not None and p99_checked > 0.0) else None
        if p99_val is not None:
            p99_details: dict[str, Any] = {
                "p50_ns": p50_ns_raw,
                "max_ns": max_ns_raw,
            }
            if case == "net_straggler_raced":
                p99_details["source_gets"] = source_gets
                p99_details["fetched_bytes"] = fetched_bytes
                p99_details["asked_bytes"] = asked_bytes
                if cpu_val is not None:
                    p99_details["cpu_seconds"] = round(cpu_val, 4)
            records.append(
                {
                    "id": f"workloads/{case}/p99_ns",
                    "suite": "workloads",
                    "name": f"tier_workload::{case} (p99)",
                    "metric": "p99_ns",
                    "value": round(p99_val, 1),
                    "unit": "ns",
                    "higher_is_better": False,
                    "details": p99_details,
                }
            )

        if shutdown_val is not None:
            shutdown_details: dict[str, Any] = {}
            if resident_paths is not None:
                shutdown_details["resident_paths"] = resident_paths
            records.append(
                {
                    "id": f"workloads/{case}/shutdown_ms",
                    "suite": "workloads",
                    "name": f"tier_workload::{case} (shutdown drain)",
                    "metric": "shutdown_ms",
                    "value": round(shutdown_val, 6),
                    "unit": "ms",
                    "higher_is_better": False,
                    "details": shutdown_details,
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
        "",
    ]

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
            if details.get("p50_ns") is not None and rec["metric"] not in ("p50_ns", "p99_ns"):
                notes.append(f"p50 {format_value(float(details['p50_ns']), 'ns')}")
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
            if details.get("shutdown_ms") is not None and rec["metric"] != "shutdown_ms":
                notes.append(f"shutdown {float(details['shutdown_ms']):.2f} ms")
            if details.get("resident_paths") is not None:
                notes.append(f"resident {details['resident_paths']}")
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


def bench_has_feature(repo_root: Path, feature: str) -> bool:
    """Return True when bench/Cargo.toml defines `feature` under [features]."""
    manifest = repo_root / "bench/Cargo.toml"
    if not manifest.is_file():
        return False
    in_features = False
    for raw_line in manifest.read_text(encoding="utf-8").splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("["):
            in_features = line == "[features]"
            continue
        if in_features:
            key, sep, _ = line.partition("=")
            if sep and key.strip() == feature:
                return True
    return False


def cmd_build(args: argparse.Namespace) -> int:
    """Build release t4-bench binaries and divan benches and stage executables into --out-dir."""
    repo_root = Path(args.repo_root).resolve()
    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    wanted_bins = ["cold_reads", "disk_restart"]
    if (repo_root / "bench/src/bin/tier_workload.rs").is_file():
        wanted_bins.append("tier_workload")

    bin_args: list[str] = []
    if getattr(args, "include_competitors", False) and bench_has_feature(repo_root, "query-bench"):
        bin_args += ["--features", "query-bench"]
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


# Minimum free space required on every target NVMe directory before --keep-temp-dirs
# retains benchmark cache files during paired runs so ext4 does not immediately
# reuse untrimmed freed LBAs across phases or between base and head.
MIN_KEEP_TEMP_FREE_GIB = 100
# Paired runs retain both base and head cache files (~35 GiB each, ~70 GiB with competitors)
# on top of the per-run safety floor before enabling --keep-temp-dirs for both runs.
MIN_PAIRED_KEEP_TEMP_FREE_GIB = 250
# Sequential O_DIRECT random-data write budget used to exhaust fresh AWS Nitro SSD SLC
# write-burst caches before running `base` so both `base` and `head` measure steady-state
# NVMe write latency instead of biasing `base` ~6-12% faster on fresh instances.
PRECONDITION_TOTAL_MIB = 64 * 1024
PRECONDITION_CHUNK_BYTES = 16 << 20


def precondition_nvme_dirs(
    dirs: list[Path],
    total_mib: int = PRECONDITION_TOTAL_MIB,
    min_free_after_gib: int = MIN_PAIRED_KEEP_TEMP_FREE_GIB,
) -> list[Path]:
    """Write `total_mib` MiB of incompressible O_DIRECT data across `dirs` and keep the files.

    Keeping the files allocated until post-run paired cleanup prevents ext4 from handing the
    freshly written LBAs back to `base`, while ensuring the NVMe SLC write cache is saturated
    before `base` starts. Skips cleanly if any filesystem lacks `min_free_after_gib` headroom.
    """
    if not dirs:
        raise ValueError("precondition_nvme_dirs requires at least one directory")
    if total_mib <= 0:
        raise ValueError(f"total_mib must be positive, got {total_mib}")
    if min_free_after_gib < 0:
        raise ValueError(f"min_free_after_gib must be >= 0, got {min_free_after_gib}")

    for path in dirs:
        path.mkdir(parents=True, exist_ok=True)

    per_dir_mib = math.ceil(total_mib / len(dirs))
    per_dir_bytes = per_dir_mib << 20
    min_free_after_bytes = min_free_after_gib << 30

    needed_by_dev: dict[int, int] = {}
    dev_by_dir: list[tuple[Path, int]] = []
    for path in dirs:
        try:
            dev = os.stat(path).st_dev
        except OSError as exc:
            sys.stderr.write(f"warning: skipping NVMe preconditioning (stat {path}: {exc})\n")
            return []
        needed_by_dev[dev] = needed_by_dev.get(dev, 0) + per_dir_bytes
        dev_by_dir.append((path, dev))

    checked_devs: set[int] = set()
    for path, dev in dev_by_dir:
        if dev in checked_devs:
            continue
        checked_devs.add(dev)
        required = needed_by_dev[dev] + min_free_after_bytes
        try:
            free = shutil.disk_usage(path).free
        except OSError as exc:
            sys.stderr.write(f"warning: skipping NVMe preconditioning (disk_usage {path}: {exc})\n")
            return []
        if free < required:
            sys.stderr.write(
                f"warning: skipping NVMe preconditioning on {path} "
                f"(free={free / (1 << 30):.1f} GiB < required={required / (1 << 30):.1f} GiB)\n"
            )
            return []

    chunk_bytes = min(PRECONDITION_CHUNK_BYTES, per_dir_bytes)
    created_files: list[Path] = []
    started = time.monotonic()

    def write_file(file_path: Path, view: memoryview, flags: int) -> None:
        fd = os.open(file_path, flags, 0o600)
        if file_path not in created_files:
            created_files.append(file_path)
        try:
            remaining = per_dir_bytes
            while remaining > 0:
                to_write = min(chunk_bytes, remaining)
                written_chunk = 0
                while written_chunk < to_write:
                    with view[written_chunk:to_write] as part:
                        written = os.write(fd, part)
                    if written <= 0:
                        raise OSError(f"short write to {file_path}")
                    written_chunk += written
                remaining -= to_write
            os.fsync(fd)
        finally:
            os.close(fd)

    buf = mmap.mmap(-1, chunk_bytes)
    try:
        buf[:] = os.urandom(chunk_bytes)
        with memoryview(buf) as view:
            base_flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
            direct_flag = getattr(os, "O_DIRECT", 0)
            for path in dirs:
                file_path = path / "precondition.bin"
                try:
                    write_file(file_path, view, base_flags | direct_flag)
                except OSError as exc:
                    if direct_flag and exc.errno == errno.EINVAL:
                        write_file(file_path, view, base_flags)
                    else:
                        raise
    except BaseException:
        for file_path in created_files:
            with contextlib.suppress(OSError):
                file_path.unlink()
        raise
    finally:
        buf.close()

    elapsed = max(time.monotonic() - started, 1e-6)
    total_written_gib = (per_dir_bytes * len(dirs)) / (1 << 30)
    print(
        f"Preconditioned {len(dirs)} NVMe dir(s) with {total_written_gib:.2f} GiB "
        f"in {elapsed:.1f}s ({total_written_gib / elapsed:.2f} GiB/s)",
        flush=True,
    )
    return created_files


def cmd_precondition_nvme(args: argparse.Namespace) -> int:
    nvme_dirs = [Path(d) for d in args.nvme_dirs.split(":") if d]
    if not nvme_dirs:
        raise ValueError("--nvme-dirs must list at least one directory")
    precondition_nvme_dirs(
        nvme_dirs,
        total_mib=args.total_mib,
        min_free_after_gib=args.min_free_after_gib,
    )
    return 0


def has_enough_free_space(dirs: list[Path], min_free_gib: int = MIN_KEEP_TEMP_FREE_GIB) -> bool:
    """Return True when every directory's filesystem has at least min_free_gib free."""
    min_free_bytes = min_free_gib * (1 << 30)
    for path in dirs:
        try:
            if shutil.disk_usage(path).free < min_free_bytes:
                return False
        except OSError:
            return False
    return bool(dirs)


def make_temp_dirs(nvme_dirs: list[str], prefix: str) -> list[Path]:
    """Create one mkdtemp directory under each NVMe dir, cleaning up partial results on error."""
    created: list[Path] = []
    try:
        for d in nvme_dirs:
            created.append(Path(tempfile.mkdtemp(prefix=prefix, dir=d)))
    except BaseException:
        for path in created:
            shutil.rmtree(path, ignore_errors=True)
        raise
    return created


def resolve_striped_dirs(
    phase_dirs: list[Path],
    stripe_count: int = SINGLE_MOUNT_STRIPE_COUNT,
) -> list[Path]:
    """Return multi-directory targets for `cold_reads --cache t4` (`t4-striped`).

    Multi-mount hosts already supply one phase directory per physical NVMe mount. Single-mount
    hosts (such as RunsOn's `/mnt/ephemeral` RAID0) get `stripe_count` dedicated subdirectories
    (`stripe-0`..`stripe-(N-1)`) inside the phase directory so multi-file striping executes
    and cleans up identically with its parent phase directory.
    """
    if len(phase_dirs) > 1:
        return list(phase_dirs)
    if len(phase_dirs) != 1 or stripe_count < 2:
        raise ValueError(
            f"resolve_striped_dirs requires >= 1 phase dir and stripe_count >= 2, "
            f"got {len(phase_dirs)} dir(s), stripe_count={stripe_count}"
        )
    root = phase_dirs[0]
    subdirs: list[Path] = []
    for index in range(stripe_count):
        subdir = root / f"stripe-{index}"
        subdir.mkdir(parents=True, exist_ok=True)
        subdirs.append(subdir)
    return subdirs


def can_retain_paired_runs(nvme_dirs: list[Path]) -> bool:
    """Return True when paired runs have enough NVMe headroom to retain temp dirs."""
    return has_enough_free_space(nvme_dirs, MIN_PAIRED_KEEP_TEMP_FREE_GIB)


def cmd_check_paired_retention(args: argparse.Namespace) -> int:
    nvme_dirs = [Path(d) for d in args.nvme_dirs.split(":") if d]
    if not nvme_dirs:
        raise ValueError("--nvme-dirs must list at least one directory")
    enabled = can_retain_paired_runs(nvme_dirs)
    print("true" if enabled else "false")
    return 0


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
    keep_temp_dirs = bool(getattr(args, "keep_temp_dirs", False))

    def require_keep_temp_headroom(dirs: list[Path]) -> None:
        if not has_enough_free_space(dirs):
            raise RuntimeError(
                f"--keep-temp-dirs requires at least {MIN_KEEP_TEMP_FREE_GIB} GiB free; "
                "aborting run"
            )

    with contextlib.ExitStack() as run_cleanup:

        @contextlib.contextmanager
        def phase_temp_dirs(parent_dirs: list[str], prefix: str) -> Any:
            dirs = make_temp_dirs(parent_dirs, prefix)
            try:
                if keep_temp_dirs:
                    require_keep_temp_headroom(dirs)
                yield dirs
                if keep_temp_dirs:
                    require_keep_temp_headroom(dirs)
            except BaseException:
                for path in dirs:
                    shutil.rmtree(path, ignore_errors=True)
                raise
            if keep_temp_dirs:
                for path in dirs:
                    run_cleanup.callback(shutil.rmtree, path, ignore_errors=True)
            else:
                for path in dirs:
                    shutil.rmtree(path, ignore_errors=True)

        if "micro" in suites:
            for bench_name in ("cache_paths", "shared_reads"):
                try:
                    exe = find_executable(target_dir, bench_name, is_bench=True)
                except FileNotFoundError:
                    if args.allow_missing:
                        print(f"Skipping absent bench {bench_name} (--allow-missing)", flush=True)
                        continue
                    raise
                if not args.keep_page_cache:
                    prepare_host_memory()
                divan_args = ["--bench", "--color", "never"]
                if args.smoke:
                    divan_args += ["--sample-count", "2", "--sample-size", "2"]
                else:
                    divan_args += ["--max-time", "2"]
                bench_cpus = args.bench_cpus
                max_cpus = MICRO_BENCH_MAX_CPUS.get(bench_name)
                if bench_cpus and max_cpus is not None:
                    bench_cpus = slice_cpu_list(bench_cpus, max_cpus)
                stdout, _ = run_cmd(
                    [str(exe)] + divan_args,
                    bench_cpus=bench_cpus,
                    timeout_s=120,
                    log_path=out_dir / f"divan-{bench_name}.log",
                )
                parsed = parse_divan_output(bench_name, stdout)
                if not parsed:
                    raise RuntimeError(f"failed to parse any divan results from {bench_name}")
                records.extend(parsed)

        if "workloads" in suites:
            exe = find_executable(target_dir, "tier_workload")
            wl_json = out_dir / "tier_workload.json"
            wl_csv = out_dir / "tier_workload.csv"
            with phase_temp_dirs(nvme_dirs, "t4-bench-workload-") as wl_dirs:
                cmd = [str(exe)]
                for d in wl_dirs:
                    cmd += ["--dir", str(d)]
                if args.smoke:
                    cmd.append("--smoke")
                if args.keep_page_cache:
                    cmd.append("--keep-page-cache")
                if keep_temp_dirs:
                    cmd.append("--keep-files")
                cmd += ["--out-csv", str(wl_csv), "--out-json", str(wl_json)]
                run_cmd(
                    cmd,
                    bench_cpus=args.bench_cpus,
                    timeout_s=180,
                    log_path=out_dir / "tier_workload.log",
                )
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
                cold_csv = out_dir / f"cold_reads-{cache_kind}.csv"
                with phase_temp_dirs([nvme_dirs[0]], f"t4-bench-cold-{cache_kind}-") as cold_dirs:
                    cmd = [
                        str(cold_exe),
                        "--cache",
                        cache_kind,
                        "--dir",
                        str(cold_dirs[0]),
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
                    run_cmd(
                        cmd,
                        bench_cpus=args.bench_cpus,
                        timeout_s=300,
                        log_path=out_dir / f"cold_reads-{cache_kind}.log",
                    )
                    records.extend(parse_cold_reads_csv(cold_csv, cache_kind))

            cold_csv = out_dir / "cold_reads-t4-striped.csv"
            with phase_temp_dirs(nvme_dirs, "t4-bench-cold-t4-striped-") as striped_roots:
                striped_dirs = resolve_striped_dirs(striped_roots)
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
                run_cmd(
                    cmd,
                    bench_cpus=args.bench_cpus,
                    timeout_s=300,
                    log_path=out_dir / "cold_reads-t4-striped.log",
                )
                records.extend(parse_cold_reads_csv(cold_csv, "t4-striped"))

            restart_exe = find_executable(target_dir, "disk_restart")
            restart_cases: list[tuple[str, int, int, int, int, int, bool]] = (
                [
                    ("smoke-4m", 8, 4, 1, 4, 4, False),
                    ("smoke-churn", 8, 4, 1, 4, 4, True),
                ]
                if args.smoke
                else [
                    ("64m-files", 8192, 64, 2, 64, 64, False),
                    ("1m-files", 2048, 1, 2, 64, 64, False),
                    ("64m-churn", 4096, 64, 2, 64, 64, True),
                ]
            )

            for case_name, blocks, file_blocks, restarts, in_flight, mem_mib, churn in restart_cases:
                restart_csv = out_dir / f"disk_restart-{case_name}.csv"
                with phase_temp_dirs(nvme_dirs, f"t4-bench-restart-{case_name}-") as restart_dirs:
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
                    if keep_temp_dirs:
                        cmd.append("--keep-files")
                    run_cmd(
                        cmd,
                        bench_cpus=args.bench_cpus,
                        timeout_s=180,
                        log_path=out_dir / f"disk_restart-{case_name}.log",
                    )
                    records.extend(parse_disk_restart_csv(restart_csv, case_name))

        total_seconds = time.monotonic() - started_all
        system["suite"] = args.suite
        system["smoke"] = bool(args.smoke)
        system["include_competitors"] = bool(args.include_competitors)
        system["allow_missing"] = bool(args.allow_missing)
        system["temp_dirs_retained"] = keep_temp_dirs
        validate_suite_completeness(system, records, label="run")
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
        if keep_temp_dirs:
            run_cleanup.pop_all()
        return 0


def resolve_comparable_values(
    base_rec: dict[str, Any], head_rec: dict[str, Any]
) -> tuple[float, float]:
    """Return `(base_val, head_val)` measured on the same statistic.

    Aligns legacy `median_ns` Divan records with `mean_ns` records using the
    matching statistic stored in `details` so historical baseline comparisons
    never mix medians and means. Rejects any other metric/unit/direction mismatch.
    """
    rec_id = head_rec["id"]
    if base_rec.get("unit") != head_rec.get("unit") or bool(
        base_rec.get("higher_is_better")
    ) != bool(head_rec.get("higher_is_better")):
        raise ValueError(
            f"cannot compare incompatible units/directions for {rec_id}: "
            f"base=({base_rec.get('unit')}, {base_rec.get('higher_is_better')}), "
            f"head=({head_rec.get('unit')}, {head_rec.get('higher_is_better')})"
        )
    base_metric_raw = base_rec.get("metric")
    head_metric_raw = head_rec.get("metric")
    base_metric = (
        base_metric_raw if isinstance(base_metric_raw, str) and base_metric_raw else None
    )
    head_metric = (
        head_metric_raw if isinstance(head_metric_raw, str) and head_metric_raw else None
    )
    base_val = _require_positive_float(base_rec.get("value"), f"base {rec_id}")
    head_val = _require_positive_float(head_rec.get("value"), f"head {rec_id}")
    if base_metric is None or head_metric is None or base_metric == head_metric:
        return base_val, head_val

    def detail_positive_float(rec: dict[str, Any], key: str) -> float | None:
        details = rec.get("details")
        if not isinstance(details, dict):
            return None
        val = details.get(key)
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            return None
        val_f = float(val)
        return val_f if math.isfinite(val_f) and val_f > 0.0 else None

    if {base_metric, head_metric} == {"median_ns", "mean_ns"}:
        aligned_base = detail_positive_float(base_rec, head_metric)
        if aligned_base is not None:
            return aligned_base, head_val
        aligned_head = detail_positive_float(head_rec, base_metric)
        if aligned_head is not None:
            return base_val, aligned_head

    raise ValueError(
        f"cannot compare incompatible metrics for {rec_id}: "
        f"base={base_metric}, head={head_metric}"
    )


def _validate_results_payload(
    payload: Any, label: str
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if not isinstance(payload, dict):
        raise ValueError(f"{label} payload must be a JSON object")
    system = payload.get("system")
    results = payload.get("results")
    if not isinstance(system, dict):
        raise ValueError(f"{label} payload missing 'system' object")
    if not isinstance(results, list):
        raise ValueError(f"{label} payload missing 'results' list")
    if not results:
        raise ValueError(f"{label} payload contains no results")
    seen_ids: set[str] = set()
    for rec in results:
        if not isinstance(rec, dict):
            raise ValueError(f"{label} results entries must be JSON objects")
        rec_id = rec.get("id")
        suite = rec.get("suite")
        name = rec.get("name")
        unit = rec.get("unit")
        higher_is_better = rec.get("higher_is_better")
        if not isinstance(rec_id, str) or not rec_id:
            raise ValueError(f"{label} result record missing non-empty 'id'")
        if not isinstance(suite, str) or suite not in VALID_SUITES:
            raise ValueError(f"{label} result record {rec_id!r} has invalid suite {suite!r}")
        if not isinstance(name, str) or not name:
            raise ValueError(f"{label} result record {rec_id!r} missing non-empty 'name'")
        if not isinstance(unit, str) or not unit:
            raise ValueError(f"{label} result record {rec_id!r} missing non-empty 'unit'")
        if not isinstance(higher_is_better, bool):
            raise ValueError(
                f"{label} result record {rec_id!r} must have boolean 'higher_is_better', "
                f"got {higher_is_better!r}"
            )
        if rec_id in seen_ids:
            raise ValueError(f"{label} payload has duplicate record id {rec_id!r}")
        seen_ids.add(rec_id)
        _require_positive_float(rec.get("value"), f"{label} {rec_id}")
    if (
        "workloads/net_straggler_raced/p50_ns" in seen_ids
        and "workloads/net_straggler_raced/p99_ns" not in seen_ids
    ):
        raise ValueError(
            f"{label} payload includes 'workloads/net_straggler_raced/p50_ns' "
            "but is missing required 'workloads/net_straggler_raced/p99_ns'"
        )
    if (
        "workloads/net_straggler_raced/p99_ns" in seen_ids
        and "workloads/net_straggler_raced/p50_ns" not in seen_ids
    ):
        raise ValueError(
            f"{label} payload includes 'workloads/net_straggler_raced/p99_ns' "
            "but is missing required 'workloads/net_straggler_raced/p50_ns'"
        )
    return system, results


def compare_payloads(
    base_data: dict[str, Any],
    head_data: dict[str, Any],
    *,
    threshold: float = 10.0,
    min_abs_delta_ns: float = DEFAULT_MIN_ABS_DELTA_NS,
    min_abs_delta_ms: float = DEFAULT_MIN_ABS_DELTA_MS,
    base_sha: str | None = None,
    head_sha: str | None = None,
    run_url: str | None = None,
    expected_suite: str | None = None,
) -> tuple[dict[str, Any], str]:
    base_system, base_results = _validate_results_payload(base_data, "base")
    head_system, head_results = _validate_results_payload(head_data, "head")

    for key in ("suite", "smoke", "include_competitors"):
        base_val = base_system.get(key)
        head_val = head_system.get(key)
        if base_val is not None and head_val is not None and base_val != head_val:
            raise ValueError(
                f"cannot compare runs with mismatched {key} (base={base_val!r}, head={head_val!r})"
            )

    validate_suite_completeness(
        head_system,
        head_results,
        label="head",
        suite_override=expected_suite,
        ignore_allow_missing=True,
    )
    validate_suite_completeness(
        base_system,
        base_results,
        label="base",
        suite_override=expected_suite,
        ignore_allow_missing=False,
    )

    base_nvme = base_system.get("nvme_backed")
    head_nvme = head_system.get("nvme_backed")
    if not isinstance(base_nvme, bool) or not isinstance(head_nvme, bool):
        raise ValueError(
            "base and head system payloads must declare boolean nvme_backed "
            f"(base={base_nvme!r}, head={head_nvme!r})"
        )
    if base_nvme != head_nvme:
        raise ValueError(
            "cannot compare runs with mismatched nvme_backed topology "
            f"(base={base_nvme}, head={head_nvme})"
        )

    base_retained = base_system.get("temp_dirs_retained")
    head_retained = head_system.get("temp_dirs_retained")
    if (
        base_retained is not None
        and head_retained is not None
        and bool(base_retained) != bool(head_retained)
    ):
        raise ValueError(
            "cannot compare runs with unequal temp-dir retention "
            f"(base={base_retained}, head={head_retained})"
        )
    if not math.isfinite(threshold) or threshold < 0.0:
        raise ValueError(f"--regression-threshold must be finite and >= 0, got {threshold}")
    if not math.isfinite(min_abs_delta_ns) or min_abs_delta_ns < 0.0:
        raise ValueError(f"--min-abs-delta-ns must be finite and >= 0, got {min_abs_delta_ns}")
    if not math.isfinite(min_abs_delta_ms) or min_abs_delta_ms < 0.0:
        raise ValueError(f"--min-abs-delta-ms must be finite and >= 0, got {min_abs_delta_ms}")

    base_map = {rec["id"]: rec for rec in base_results}
    comparisons: list[dict[str, Any]] = []
    seen_head_ids: set[str] = set()
    regressions = 0
    improvements = 0
    new_benches = 0
    missing_benches = 0
    gated_compared = 0
    informational_compared = 0

    for head_rec in head_results:
        rec_id = head_rec["id"]
        seen_head_ids.add(rec_id)
        base_rec = base_map.get(rec_id)
        if base_rec is None:
            head_val = _require_positive_float(head_rec.get("value"), f"head {rec_id}")
            informational = is_informational_record(head_rec)
            new_benches += 1
            comparisons.append(
                {
                    "id": rec_id,
                    "suite": head_rec["suite"],
                    "name": head_rec["name"],
                    "unit": head_rec["unit"],
                    "higher_is_better": head_rec["higher_is_better"],
                    "gated": not informational,
                    "base": None,
                    "head": head_val,
                    "delta_pct": None,
                    "status": "new",
                }
            )
            continue

        informational = is_informational_record(head_rec) or is_informational_record(base_rec)
        base_val, head_val = resolve_comparable_values(base_rec, head_rec)
        delta_pct = (head_val - base_val) / base_val * 100.0
        if not math.isfinite(delta_pct):
            raise ValueError(
                f"non-finite delta_pct for {rec_id}: base={base_val}, head={head_val}"
            )
        abs_delta = abs(head_val - base_val)
        higher = bool(head_rec["higher_is_better"])
        if informational:
            informational_compared += 1
            status = "info"
        else:
            gated_compared += 1
            unit = head_rec["unit"]
            if unit == "ns":
                effective_min_ns = (
                    max(min_abs_delta_ns, TOKIO_TIMER_MIN_ABS_DELTA_NS.get(rec_id, 0.0))
                    if min_abs_delta_ns > 0.0
                    else 0.0
                )
                above_noise_floor = abs_delta >= effective_min_ns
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
                "gated": not informational,
                "base": base_val,
                "head": head_val,
                "delta_pct": round(delta_pct, 2),
                "status": status,
            }
        )

    for base_rec in base_results:
        rec_id = base_rec["id"]
        if rec_id in seen_head_ids:
            continue
        base_val = _require_positive_float(base_rec.get("value"), f"base {rec_id}")
        informational = is_informational_record(base_rec)
        missing_benches += 1
        comparisons.append(
            {
                "id": rec_id,
                "suite": base_rec["suite"],
                "name": base_rec["name"],
                "unit": base_rec["unit"],
                "higher_is_better": bool(base_rec["higher_is_better"]),
                "gated": not informational,
                "base": base_val,
                "head": None,
                "delta_pct": None,
                "status": "missing",
            }
        )

    system = head_system
    resolved_base_sha = (base_sha or str(base_system.get("commit", "base")))[:10]
    resolved_head_sha = (head_sha or str(system.get("commit", "head")))[:10]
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
        status_badge = f"⚠️ Insufficient baseline coverage (0 comparable, {new_benches} new)"
    elif gated_compared == 0:
        status_badge = (
            f"⚠️ No gated benchmarks compared (0 gated, {informational_compared} informational)"
        )
    elif informational_compared > 0:
        status_badge = (
            f"✅ No regressions >= {threshold:.0f}% "
            f"({gated_compared} gated, {informational_compared} informational)"
        )
    else:
        status_badge = f"✅ No regressions >= {threshold:.0f}% ({compared} compared)"
    lines = [
        f"## t4 Benchmark Comparison: `{resolved_base_sha}` → `{resolved_head_sha}`",
        "",
        (
            f"**{status_badge}** · {improvements} improvement(s) · "
            f"{new_benches} new · {missing_benches} missing"
        ),
        "",
        (
            f"- **Host:** `{system.get('arch', 'unknown')}` · `{system.get('cpu_count', 'unknown')}` CPUs "
            f"(`{system.get('cpu_model', 'unknown')}`) · `nvme_backed={system['nvme_backed']}`"
        ),
    ]
    if run_url:
        lines.append(f"- **Workflow run:** {run_url}")
    if informational_compared > 0:
        lines.append(
            "- **Gating:** Most `p99`, `drop`, and `shutdown` metrics (`ℹ️`) are informational "
            "for regressions/improvements (`net_straggler_raced` `p99` is gated; missing metrics "
            "and 0 gated comparisons still fail CI)."
        )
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
                badge = {
                    "regression": "🔴",
                    "improvement": "🟢",
                    "neutral": "⚪",
                    "info": "ℹ️",
                }[c["status"]]
            lines.append(f"| `{c['name']}` | {base_str} | **{head_str}** | {delta_str} | {badge} |")
        lines.append("")

    markdown = "\n".join(lines) + "\n"
    summary_json: dict[str, Any] = {
        "base_sha": resolved_base_sha,
        "head_sha": resolved_head_sha,
        "threshold_pct": threshold,
        "min_abs_delta_ns": min_abs_delta_ns,
        "min_abs_delta_ms": min_abs_delta_ms,
        "compared": compared,
        "gated_compared": gated_compared,
        "informational": informational_compared,
        "regressions": regressions,
        "improvements": improvements,
        "new": new_benches,
        "missing": missing_benches,
        "comparisons": comparisons,
    }
    return summary_json, markdown


def _compare_kwargs_from_args(args: argparse.Namespace) -> dict[str, Any]:
    return {
        "threshold": float(args.regression_threshold),
        "min_abs_delta_ns": float(getattr(args, "min_abs_delta_ns", DEFAULT_MIN_ABS_DELTA_NS)),
        "min_abs_delta_ms": float(getattr(args, "min_abs_delta_ms", DEFAULT_MIN_ABS_DELTA_MS)),
        "base_sha": args.base_sha,
        "head_sha": args.head_sha,
        "run_url": args.run_url,
        "expected_suite": getattr(args, "expected_suite", None),
    }


def _finalize_compare_outputs(
    args: argparse.Namespace,
    summary_json: dict[str, Any],
    markdown: str,
) -> int:
    # Write Markdown before writing `out_json` last via atomic replace so callers can treat a
    # freshly created `out_json` as proof that all outputs completed cleanly.
    _atomic_write_text(Path(args.out_md), markdown)
    _atomic_write_text(Path(args.out_json), json.dumps(summary_json, indent=2) + "\n")
    print(markdown)
    if bool(getattr(args, "fail_on_regression", False)) and (
        summary_json["regressions"] > 0
        or summary_json["missing"] > 0
        or summary_json["gated_compared"] == 0
    ):
        return 1
    return 0


def cmd_compare(args: argparse.Namespace) -> int:
    base_data = json.loads(Path(args.base).read_text(encoding="utf-8"))
    head_data = json.loads(Path(args.head).read_text(encoding="utf-8"))
    summary_json, markdown = compare_payloads(
        base_data, head_data, **_compare_kwargs_from_args(args)
    )
    return _finalize_compare_outputs(args, summary_json, markdown)


def _add_compare_arguments(subparser: argparse.ArgumentParser) -> None:
    subparser.add_argument("--out-md", required=True)
    subparser.add_argument("--out-json", required=True)
    subparser.add_argument("--regression-threshold", type=float, default=10.0)
    subparser.add_argument("--min-abs-delta-ns", type=float, default=DEFAULT_MIN_ABS_DELTA_NS)
    subparser.add_argument("--min-abs-delta-ms", type=float, default=DEFAULT_MIN_ABS_DELTA_MS)
    subparser.add_argument("--fail-on-regression", action="store_true")
    subparser.add_argument("--base-sha", default=None)
    subparser.add_argument("--head-sha", default=None)
    subparser.add_argument("--run-url", default=None)
    subparser.add_argument(
        "--expected-suite",
        choices=["all", "micro", "workloads", "nvme"],
        default=None,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="t4 benchmark runner and comparator")
    sub = parser.add_subparsers(dest="command", required=True)

    build_p = sub.add_parser("build", help="build and stage release t4-bench executables")
    build_p.add_argument("--repo-root", default=".", help="repository root directory")
    build_p.add_argument("--out-dir", required=True, help="directory to stage built executables")
    build_p.add_argument(
        "--include-competitors",
        action="store_true",
        help="enable query-bench feature so cold_reads includes foyer-tuned and kismet",
    )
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
    run_p.add_argument(
        "--keep-temp-dirs",
        action="store_true",
        help="retain per-phase temp dirs after success; abort if < 100 GiB free (paired isolation)",
    )
    run_p.add_argument("--nvme-backed", action="store_true")
    run_p.add_argument("--allow-missing", action="store_true")
    run_p.add_argument("--bench-cpus", default=None)
    run_p.add_argument("--commit", default="unknown")
    run_p.set_defaults(func=cmd_run)

    pair_p = sub.add_parser(
        "check-paired-retention",
        help="print true when paired base/head runs can symmetrically retain NVMe temp dirs",
    )
    pair_p.add_argument("--nvme-dirs", required=True, help="colon-separated NVMe mount directories")
    pair_p.set_defaults(func=cmd_check_paired_retention)

    pre_p = sub.add_parser(
        "precondition-nvme",
        help="write incompressible O_DIRECT data to exhaust fresh NVMe SLC burst caches before paired base",
    )
    pre_p.add_argument("--nvme-dirs", required=True, help="colon-separated preconditioning directories")
    pre_p.add_argument(
        "--total-mib",
        type=int,
        default=PRECONDITION_TOTAL_MIB,
        help="total MiB to write across all directories (default: 65536 = 64 GiB)",
    )
    pre_p.add_argument(
        "--min-free-after-gib",
        type=int,
        default=MIN_PAIRED_KEEP_TEMP_FREE_GIB,
        help="minimum free GiB required to remain after preconditioning",
    )
    pre_p.set_defaults(func=cmd_precondition_nvme)

    cmp_p = sub.add_parser("compare", help="compare base and head results.json files")
    cmp_p.add_argument("--base", required=True)
    cmp_p.add_argument("--head", required=True)
    _add_compare_arguments(cmp_p)
    cmp_p.set_defaults(func=cmd_compare)

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
