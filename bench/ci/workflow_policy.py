"""Select changes and release anchors for paired benchmark workflows."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys


def is_bench_harness_path(path: str) -> bool:
    if path == ".github/workflows/benchmarks.yml":
        return True
    return (
        path.startswith("bench/")
        and not path.startswith("bench/baselines/")
        and not re.fullmatch(r"bench/ci/test_[^/]*\.py", path)
    )


def is_bench_relevant_path(path: str) -> bool:
    if not path.startswith("src/"):
        return path in ("Cargo.toml", "Cargo.lock") or is_bench_harness_path(path)
    return not (
        path in ("src/io/simulated.rs", "src/io/file_system/simulated.rs", "src/cache/test_waker.rs")
        or path.startswith(
            (
                "src/sim/",
                "src/io/test_schedule/",
                "src/cache/t4_caching/shared_scenario/",
                "src/cache/t4_caching/shared_fuzzing/",
            )
        )
        or any(part in path for part in ("/tests/", "/remote_tests/", "/fuzzing/"))
        or path.endswith(("/tests.rs", "_tests.rs", "/fuzzing.rs", "/replay_oracle.rs"))
    )


def changes_match(payload: object, *, harness_only: bool = False) -> bool:
    """Run benchmarks if GitHub returns an incomplete or malformed file list."""
    files = payload.get("files") if isinstance(payload, dict) else None
    if not isinstance(files, list) or len(files) >= 300:
        return True
    matches = is_bench_harness_path if harness_only else is_bench_relevant_path
    for change in files:
        if not isinstance(change, dict):
            return True
        paths = [change.get("filename")]
        if "previous_filename" in change or change.get("status") == "renamed":
            paths.append(change.get("previous_filename"))
        if any(not isinstance(path, str) or not path or matches(path) for path in paths):
            return True
    return False


def cmd_check_paths(args: argparse.Namespace) -> int:
    try:
        payload = json.load(sys.stdin)
    except json.JSONDecodeError:
        payload = None
    print("true" if changes_match(payload, harness_only=args.harness_only) else "false")
    return 0


def resolve_release_tag(ref: str) -> str:
    """Use Git's nearest reachable tag, with priority for stable releases."""
    tags = subprocess.check_output(["git", "tag", "--merged", ref, "--list", "v*"], text=True).splitlines()
    if not tags:
        return ""
    stable = [tag for tag in tags if re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag)]
    # git describe accepts globs. Stable tag names contain no glob characters.
    patterns = [f"--match={tag}" for tag in stable] or ["--match=v*"]
    return subprocess.check_output(["git", "describe", "--tags", "--abbrev=0", *patterns, ref], text=True).strip()


def cmd_resolve_release_tag(args: argparse.Namespace) -> int:
    print(resolve_release_tag(args.ref))
    return 0
