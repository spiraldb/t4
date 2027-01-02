"""Build, stage and identify current and historical benchmark binaries."""

from __future__ import annotations

import argparse
import contextlib
import functools
import glob
import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

from inventory import (
    EXPECTED_MICRO_IDS_BY_BENCH,
    SCHEMA_V1_RETIRED_IDS,
    SCHEMA_V2_RETIRED_IDS,
    WORKLOAD_SCHEMA_VERSION,
)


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

    pattern = str(target_dir / "deps" / f"{name}-*")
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


@functools.lru_cache(maxsize=16)
def binary_help_text(exe: Path) -> str | None:
    """Return `--help` output for a clap binary (or None if `--help` is unsupported)."""
    try:
        proc = subprocess.run(
            [str(exe), "--help"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
            check=False,
        )
        return proc.stdout if (proc.returncode == 0 and proc.stdout and "Usage:" in proc.stdout) else None
    except OSError:
        return None


@functools.lru_cache(maxsize=16)
def binary_list_text(exe: Path) -> str | None:
    """Return `--list` output for a divan/libtest bench binary (or None if unsupported)."""
    try:
        proc = subprocess.run(
            [str(exe), "--list", "--color", "never"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
            check=False,
        )
        out = proc.stdout or ""
        return out if (proc.returncode == 0 and (": benchmark" in out or ": test" in out or "├─ " in out)) else None
    except OSError:
        return None


# Each row caps the version if the binary lacks all markers in that row.
_SCHEMA_MARKERS = (
    (1, "cold_reads", ("--read-bytes",)),
    (1, "cache_paths", ("known_files_lookup_64k",)),
    (1, "shared_reads", ("client_reads_warm_disk",)),
    (3, "cache_paths", ("full_pool_try_read_memory_hit",)),
    (4, "tier_workload", ("clock-hot-scan",)),
    (4, "cache_paths", ("known_files_open_64k",)),
    (4, "shared_reads", ("client_reads_cold_staged",)),
    (5, "cache_paths", ("clock_evict", "object_store_get_stream_warm_33m")),
    (6, "cache_paths", ("object_store_get_ranges_sparse_warm",)),
    (6, "shared_reads", ("client_get_ranges_hot",)),
    (6, "tier_workload", ("sparse-ranges",)),
    (6, "cold_reads", ("--sparse-gap",)),
)


def detect_target_schema_version(target_dir: Path, records: list[dict[str, Any]]) -> int:
    """Detect the workload schema version of prebuilt historical binaries in `target_dir`."""
    version = WORKLOAD_SCHEMA_VERSION
    for cap, retired in ((1, SCHEMA_V1_RETIRED_IDS), (2, SCHEMA_V2_RETIRED_IDS)):
        if any(rec["id"] in retired for rec in records):
            version = min(version, cap)

    outputs: dict[str, str | None] = {}
    for cap, name, markers in _SCHEMA_MARKERS:
        if cap >= version:
            continue
        if name not in outputs:
            is_bench = name in EXPECTED_MICRO_IDS_BY_BENCH
            probe = binary_list_text if is_bench else binary_help_text
            try:
                outputs[name] = probe(find_executable(target_dir, name, is_bench=is_bench))
            except FileNotFoundError:
                outputs[name] = None
        output = outputs[name]
        if output is not None and not any(marker in output for marker in markers):
            version = min(version, cap)
    return version


BENCH_ALIGN_RUSTFLAGS = "-C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=6"


def _run_cargo_build_json(repo_root: Path, extra_args: list[str]) -> list[dict[str, Any]]:
    use_bench_profile = "--benches" in extra_args
    profile_args = (
        ["--profile", "bench", "--config", "profile.bench.codegen-units=1"]
        if use_bench_profile
        else ["--release", "--config", "profile.release.codegen-units=1"]
    )
    env: dict[str, str] | None = None
    if "CARGO_ENCODED_RUSTFLAGS" not in os.environ:
        env = dict(os.environ)
        existing = env.get("RUSTFLAGS", "").strip()
        if "-align-all-functions=" not in existing:
            env["RUSTFLAGS"] = f"{existing} {BENCH_ALIGN_RUSTFLAGS}".strip()
    cmd = [
        "cargo",
        "build",
        *profile_args,
        "--locked",
        "-p",
        "t4-bench",
        "--message-format=json-render-diagnostics",
        *extra_args,
    ]
    print(f"+ {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, cwd=repo_root, env=env, stdout=subprocess.PIPE, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"cargo build failed with exit code {proc.returncode}")
    artifacts: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        if line.startswith("{"):
            with contextlib.suppress(json.JSONDecodeError):
                msg = json.loads(line)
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
        elif in_features:
            key, sep, _ = line.partition("=")
            if sep and key.strip() == feature:
                return True
    return False


def cmd_build(args: argparse.Namespace) -> int:
    """Build release t4-bench binaries and divan benches and stage executables into --out-dir."""
    repo_root, out_dir = Path(args.repo_root).resolve(), Path(args.out_dir).resolve()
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
    print(f"Staged {len(staged)} executables into {out_dir}: {', '.join(sorted(staged))}", flush=True)
    return 0
