"""Run the selected benchmark suites and collect their results."""

from __future__ import annotations

import argparse
import contextlib
import json
import shutil
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from binaries import (
    binary_help_text,
    binary_list_text,
    detect_target_schema_version,
    find_executable,
)
from host import (
    BENCH_EXTRA_ENV,
    MICRO_BENCH_MAX_CPUS,
    NVME_SUITE_MAX_CPUS,
    WORKLOAD_MAX_CPUS,
    collect_system_info,
    prepare_host_memory,
    run_cmd,
    slice_cpu_list,
    workload_tokio_workers,
)
from inventory import (
    VALID_SUITES,
    WORKLOAD_SCHEMA_VERSION,
    build_cold_read_cases,
    validate_suite_completeness,
)
from nvme import (
    MIN_KEEP_TEMP_FREE_GIB,
    has_enough_free_space,
    make_temp_dirs,
    resolve_striped_dirs,
)
from parsers import (
    parse_cold_reads_csv,
    parse_disk_restart_csv,
    parse_divan_output,
    parse_tier_workload_json,
)
from reports import render_summary_markdown


def cmd_run(args: argparse.Namespace) -> int:
    started_all = time.monotonic()
    target_dir, out_dir = Path(args.target_dir).resolve(), Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    nvme_dirs = [d for d in args.nvme_dirs.split(":") if d]
    if not nvme_dirs:
        raise ValueError("--nvme-dirs must list at least one directory")
    for d in nvme_dirs:
        Path(d).mkdir(parents=True, exist_ok=True)

    system = collect_system_info(nvme_dirs, args.nvme_backed, args.bench_cpus, args.commit)
    (out_dir / "system.json").write_text(json.dumps(system, indent=2) + "\n", encoding="utf-8")

    cpus = args.bench_cpus if system["taskset_applied"] else None
    records: list[dict[str, Any]] = []
    skipped_targets: list[str] = []
    skipped_flags: dict[str, str] = {}
    suites = set(VALID_SUITES) if args.suite == "all" else {args.suite}
    keep_temp_dirs = bool(getattr(args, "keep_temp_dirs", False))

    def require_keep_temp_headroom(dirs: list[Path]) -> None:
        if not has_enough_free_space(dirs):
            raise RuntimeError(f"--keep-temp-dirs requires at least {MIN_KEEP_TEMP_FREE_GIB} GiB free; aborting run")

    with contextlib.ExitStack() as run_cleanup:

        @contextlib.contextmanager
        def phase_temp_dirs(parent_dirs: list[str], prefix: str) -> Iterator[list[Path]]:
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
            for path in dirs:
                if keep_temp_dirs:
                    run_cleanup.callback(shutil.rmtree, path, ignore_errors=True)
                else:
                    shutil.rmtree(path, ignore_errors=True)

        if "micro" in suites:
            for bench_name in ("cache_paths", "shared_reads"):
                try:
                    exe = find_executable(target_dir, bench_name, is_bench=True)
                except FileNotFoundError:
                    if args.allow_missing:
                        print(f"Skipping absent bench {bench_name} (--allow-missing)", flush=True)
                        skipped_targets.append(f"micro/{bench_name}")
                        continue
                    raise
                if not args.keep_page_cache:
                    prepare_host_memory()
                divan_args = [
                    "--bench",
                    "--color",
                    "never",
                    *(("--sample-count", "2", "--sample-size", "2") if args.smoke else ("--max-time", "2")),
                ]
                bench_cpus = slice_cpu_list(cpus, MICRO_BENCH_MAX_CPUS[bench_name]) if cpus else None
                log_path = out_dir / f"divan-{bench_name}.log"
                if bench_name == "shared_reads":
                    with phase_temp_dirs([nvme_dirs[0]], "t4-bench-micro-shared-") as s_dirs:
                        stdout, _ = run_cmd(
                            [str(exe), *divan_args],
                            bench_cpus=bench_cpus,
                            timeout_s=120,
                            log_path=log_path,
                            extra_env={
                                **BENCH_EXTRA_ENV,
                                "T4_BENCH_DISK_DIR": str(s_dirs[0]),
                                "T4_BENCH_ALLOW_BUFFERED_IO": "0",
                            },
                        )
                    parsed = parse_divan_output(bench_name, stdout)
                elif bench_name == "cache_paths" and "known_files_" in (binary_list_text(exe) or ""):
                    # Isolate 64K-path scale benchmarks into a second process so dropping 65,536
                    # small `KnownFile`/`ObjectMeta` allocations does not fragment mimalloc's
                    # small-object free lists across >48 4 KiB L1-DTLB pages before `object_store_*`.
                    hot_stdout, _ = run_cmd(
                        [str(exe), *divan_args, "--skip", "known_files_"],
                        bench_cpus=bench_cpus,
                        timeout_s=120,
                        log_path=log_path,
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    scale_stdout, _ = run_cmd(
                        [str(exe), *divan_args, "known_files_"],
                        bench_cpus=bench_cpus,
                        timeout_s=120,
                        log_path=out_dir / f"divan-{bench_name}-known_files.log",
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    parsed = parse_divan_output(bench_name, hot_stdout) + parse_divan_output(bench_name, scale_stdout)
                else:
                    stdout, _ = run_cmd(
                        [str(exe), *divan_args],
                        bench_cpus=bench_cpus,
                        timeout_s=120,
                        log_path=log_path,
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    parsed = parse_divan_output(bench_name, stdout)
                if not parsed:
                    raise RuntimeError(f"failed to parse any divan results from {bench_name}")
                records.extend(parsed)

        if "workloads" in suites:
            try:
                wl_exe: Path | None = find_executable(target_dir, "tier_workload")
            except FileNotFoundError:
                if not args.allow_missing:
                    raise
                print("Skipping absent binary tier_workload (--allow-missing)", flush=True)
                skipped_targets.append("workloads/tier_workload")
                wl_exe = None
            if wl_exe is not None:
                wl_help = binary_help_text(wl_exe) if args.allow_missing else None
                if not args.keep_page_cache:
                    prepare_host_memory()
                wl_json, wl_csv = out_dir / "tier_workload.json", out_dir / "tier_workload.csv"
                wl_cpus = slice_cpu_list(cpus, WORKLOAD_MAX_CPUS) if cpus else None
                with phase_temp_dirs(nvme_dirs, "t4-bench-workload-") as wl_dirs:
                    cmd = [str(wl_exe), *[arg for d in wl_dirs for arg in ("--dir", str(d))]]
                    if args.smoke:
                        cmd.append("--smoke")
                    if args.keep_page_cache:
                        cmd.append("--keep-page-cache")
                    if keep_temp_dirs and (wl_help is None or "--keep-files" in wl_help):
                        cmd.append("--keep-files")
                    cmd += ["--out-csv", str(wl_csv), "--out-json", str(wl_json)]
                    run_cmd(
                        cmd,
                        bench_cpus=wl_cpus,
                        timeout_s=180,
                        log_path=out_dir / "tier_workload.log",
                        extra_env={
                            **BENCH_EXTRA_ENV,
                            "TOKIO_WORKER_THREADS": str(workload_tokio_workers(args.bench_cpus)),
                        },
                    )
                    records.extend(
                        parse_tier_workload_json(wl_json, smoke=args.smoke, allow_missing=bool(args.allow_missing))
                    )

        if "nvme" in suites:
            if not args.keep_page_cache:
                prepare_host_memory()
            cold_exe = find_executable(target_dir, "cold_reads")
            cold_help = binary_help_text(cold_exe) if args.allow_missing else None
            nvme_cpus = slice_cpu_list(cpus, NVME_SUITE_MAX_CPUS) if cpus else None
            for case in build_cold_read_cases(
                smoke=bool(args.smoke), include_competitors=bool(args.include_competitors)
            ):
                if cold_help is not None:
                    if case.sparse_gap and "--sparse-gap" not in cold_help:
                        print(f"Skipping {case.label} on legacy cold_reads without --sparse-gap", flush=True)
                        skipped_flags[f"nvme/cold_reads/{case.label}"] = "--sparse-gap"
                        skipped_targets.append(f"nvme/cold_reads/{case.label}")
                        continue
                    if case.striped and "repeatable" not in cold_help:
                        print(f"Skipping {case.label} on legacy cold_reads without repeatable --dir", flush=True)
                        skipped_flags[f"nvme/cold_reads/{case.label}"] = "repeatable --dir"
                        skipped_targets.append(f"nvme/cold_reads/{case.label}")
                        continue
                    if case.read_bytes is not None and "--read-bytes" not in cold_help:
                        print(f"Skipping {case.label} on legacy cold_reads without --read-bytes", flush=True)
                        skipped_flags[f"nvme/cold_reads/{case.label}"] = "--read-bytes"
                        skipped_targets.append(f"nvme/cold_reads/{case.label}")
                        continue
                cold_csv = out_dir / f"cold_reads-{case.label}.csv"
                parent_roots = nvme_dirs if case.striped else [nvme_dirs[0]]
                with phase_temp_dirs(parent_roots, f"t4-bench-cold-{case.label}-") as phase_dirs:
                    target_dirs = resolve_striped_dirs(phase_dirs) if case.striped else [phase_dirs[0]]
                    cmd = [
                        str(cold_exe),
                        "--cache",
                        case.cache_kind,
                        *[arg for d in target_dirs for arg in ("--dir", str(d))],
                        "--blocks",
                        str(case.blocks),
                        "--in-flight",
                        str(case.in_flight),
                        "--passes",
                        str(case.passes),
                        "--out",
                        str(cold_csv),
                        "--label",
                        case.label,
                    ]
                    if case.sparse_gap:
                        cmd += ["--sparse-gap", case.sparse_gap]
                    if case.read_bytes is not None:
                        cmd += ["--read-bytes", str(case.read_bytes)]
                    if args.keep_page_cache:
                        cmd.append("--keep-page-cache")
                    run_cmd(
                        cmd,
                        bench_cpus=nvme_cpus,
                        timeout_s=300,
                        log_path=out_dir / f"cold_reads-{case.label}.log",
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    records.extend(parse_cold_reads_csv(cold_csv, case))

            restart_exe = find_executable(target_dir, "disk_restart")
            restart_help = binary_help_text(restart_exe) if args.allow_missing else None
            restart_cases = (
                [("smoke-4m", 8, 4, 2, 4, 4, False), ("smoke-churn", 8, 4, 2, 4, 4, True)]
                if args.smoke
                else [
                    ("64m-files", 65536, 64, 2, 64, 64, False),
                    ("1m-files", 16384, 1, 2, 64, 64, False),
                    ("64m-churn", 65536, 64, 2, 64, 64, True),
                ]
            )
            for case_name, blocks, file_blocks, restarts, in_flight, mem_mib, churn in restart_cases:
                if restart_help is not None and churn and "--churn" not in restart_help:
                    print(f"Skipping {case_name} on legacy disk_restart without --churn", flush=True)
                    skipped_flags[f"nvme/disk_restart/{case_name}"] = "--churn"
                    skipped_targets.append(f"nvme/disk_restart/{case_name}")
                    continue
                restart_csv = out_dir / f"disk_restart-{case_name}.csv"
                with phase_temp_dirs(nvme_dirs, f"t4-bench-restart-{case_name}-") as restart_dirs:
                    cmd = [
                        str(restart_exe),
                        *[arg for d in restart_dirs for arg in ("--dir", str(d))],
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
                    if keep_temp_dirs and (restart_help is None or "--keep-files" in restart_help):
                        cmd.append("--keep-files")
                    run_cmd(
                        cmd,
                        bench_cpus=nvme_cpus,
                        timeout_s=180,
                        log_path=out_dir / f"disk_restart-{case_name}.log",
                        extra_env=BENCH_EXTRA_ENV,
                    )
                    records.extend(
                        parse_disk_restart_csv(
                            restart_csv, case_name, blocks=blocks, file_blocks=file_blocks, restarts=restarts
                        )
                    )

        total_seconds = time.monotonic() - started_all
        detected_schema = (
            detect_target_schema_version(target_dir, records) if args.allow_missing else WORKLOAD_SCHEMA_VERSION
        )
        system.update(
            {
                "workload_schema_version": detected_schema,
                "suite": args.suite,
                "smoke": bool(args.smoke),
                "include_competitors": bool(args.include_competitors),
                "allow_missing": bool(args.allow_missing),
                "skipped_missing_targets": sorted(skipped_targets),
                "skipped_flags": skipped_flags,
                "temp_dirs_retained": keep_temp_dirs,
            }
        )
        validate_suite_completeness(system, records, label="run")
        (out_dir / "system.json").write_text(json.dumps(system, indent=2) + "\n", encoding="utf-8")
        payload = {"system": system, "total_seconds": round(total_seconds, 2), "results": records}
        (out_dir / "results.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        summary = render_summary_markdown(system, records, total_seconds)
        (out_dir / "summary.md").write_text(summary + "\n", encoding="utf-8")
        print(summary)
        if keep_temp_dirs:
            run_cleanup.pop_all()
        return 0
