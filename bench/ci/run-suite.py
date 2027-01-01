#!/usr/bin/env python3
"""Run and compare t4 benchmark suites on bare-metal CI hosts or locally (stdlib only)."""

from __future__ import annotations

import argparse

from binaries import cmd_build
from compare import cmd_compare
from inventory import (
    DEFAULT_MIN_ABS_DELTA_MS,
    DEFAULT_MIN_ABS_DELTA_NS,
    DEFAULT_MIN_ABS_DELTA_S_PER_GB,
    VALID_SUITES,
)
from nvme import (
    MIN_PAIRED_KEEP_TEMP_FREE_GIB,
    PRECONDITION_TEMP_GIB,
    PRECONDITION_TOTAL_MIB,
    cmd_check_paired_retention,
    cmd_precondition_nvme,
)
from runner import cmd_run
from workflow_policy import cmd_check_paths, cmd_resolve_release_tag


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="t4 benchmark runner and comparator")
    sub = parser.add_subparsers(dest="command", required=True)

    build_p = sub.add_parser("build", help="build and stage release t4-bench executables")
    build_p.add_argument("--repo-root", default=".", help="repository root directory")
    build_p.add_argument("--out-dir", required=True, help="directory to stage built executables")
    build_p.add_argument("--include-competitors", action="store_true")
    build_p.set_defaults(func=cmd_build)

    run_p = sub.add_parser("run", help="run prebuilt t4-bench suites and emit results.json")
    run_p.add_argument("--target-dir", required=True)
    run_p.add_argument("--nvme-dirs", required=True)
    run_p.add_argument("--out-dir", required=True)
    run_p.add_argument("--suite", choices=["all", *VALID_SUITES], default="all")
    for flag in (
        "--include-competitors",
        "--smoke",
        "--keep-page-cache",
        "--keep-temp-dirs",
        "--nvme-backed",
        "--allow-missing",
    ):
        run_p.add_argument(flag, action="store_true")
    run_p.add_argument("--bench-cpus", default=None)
    run_p.add_argument("--commit", default="unknown")
    run_p.set_defaults(func=cmd_run)

    pair_p = sub.add_parser("check-paired-retention")
    pair_p.add_argument("--nvme-dirs", required=True)
    pair_p.add_argument("--runs", type=int, default=2)
    pair_p.add_argument("--include-competitors", action="store_true")
    pair_p.add_argument(
        "--include-preconditioning",
        action="store_true",
        help=f"Reserve {PRECONDITION_TEMP_GIB} GiB for the precondition step on each filesystem.",
    )
    pair_p.set_defaults(func=cmd_check_paired_retention)

    pre_p = sub.add_parser("precondition-nvme")
    pre_p.add_argument("--nvme-dirs", required=True)
    pre_p.add_argument("--total-mib", type=int, default=PRECONDITION_TOTAL_MIB)
    pre_p.add_argument("--min-free-after-gib", type=int, default=MIN_PAIRED_KEEP_TEMP_FREE_GIB)
    pre_p.add_argument("--require-preconditioned", action="store_true")
    pre_p.set_defaults(func=cmd_precondition_nvme)

    cmp_p = sub.add_parser("compare", help="compare base and head results.json files")
    cmp_p.add_argument("--base", required=True)
    cmp_p.add_argument("--head", required=True)
    cmp_p.add_argument("--out-md", required=True)
    cmp_p.add_argument("--out-json", required=True)
    cmp_p.add_argument(
        "--regression-threshold", type=float, help="Override all percentage gates (default: 6%%, 8%% or 10%% by metric)"
    )
    cmp_p.add_argument("--min-abs-delta-ns", type=float, default=DEFAULT_MIN_ABS_DELTA_NS)
    cmp_p.add_argument("--min-abs-delta-ms", type=float, default=DEFAULT_MIN_ABS_DELTA_MS)
    cmp_p.add_argument("--min-abs-delta-s-per-gb", type=float, default=DEFAULT_MIN_ABS_DELTA_S_PER_GB)
    cmp_p.add_argument("--fail-on-regression", action="store_true")
    cmp_p.add_argument("--base-sha", default=None)
    cmp_p.add_argument("--head-sha", default=None)
    cmp_p.add_argument("--run-url", default=None)
    cmp_p.add_argument("--expected-suite", choices=["all", *VALID_SUITES], default=None)
    cmp_p.add_argument(
        "--monotonic-vs-base",
        default=None,
        help=(
            "Use paired base results.json to excuse anchor drift below the absolute floor or half the percentage gate."
        ),
    )
    cmp_p.set_defaults(func=cmd_compare)

    paths_p = sub.add_parser("check-paths", help="Read a GitHub comparison from stdin and print true or false.")
    paths_p.add_argument("--harness-only", action="store_true", help="Select only benchmark harness changes.")
    paths_p.set_defaults(func=cmd_check_paths)

    tag_p = sub.add_parser("resolve-release-tag", help="Select a reachable release tag. Prefer stable versions.")
    tag_p.add_argument("ref", nargs="?", default="HEAD")
    tag_p.set_defaults(func=cmd_resolve_release_tag)

    return parser


def main() -> int:
    args = build_parser().parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
