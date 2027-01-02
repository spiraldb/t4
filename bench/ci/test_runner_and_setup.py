"""Benchmark runner and host setup tests."""

from __future__ import annotations

import contextlib
import io
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

# Direct module selection from the repository root bypasses discovery's search path.
if __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import binaries
import compare
import host
import nvme
import runner
from test_support import (
    CI_DIR,
    FE898A0_CACHE_PATHS_IDS,
    load_run_suite,
    make_full_v2_records,
    run_suite,
    write_executable,
)

SETUP_METAL_PATH = CI_DIR / "setup-metal.sh"


class TestBenchmarkEnvironment(unittest.TestCase):
    def test_run_cmd_excludes_runner_state_with_and_without_overrides(self) -> None:
        runner_env = {
            "HOME": "/home/runner",
            "PAIRED": "true",
            "BASE_SHA": "base",
            "HEAD_SHA": "head",
            "ANCHOR_SHA": "anchor",
            "SUDO_COMMAND": "python3 run-suite.py run",
            "GITHUB_ACTION": "run",
            "ACTIONS_CACHE_URL": "http://10.123.123.123/cache",
            "ACTIONS_RESULTS_URL": "http://10.123.123.123/results",
            "RUNS_ON_MAGIC_CACHE_URL": "http://10.123.123.123/magic",
            "T4_BENCH_BASE_DIRS": "/mnt/base",
            "T4_BENCH_HEAD_DIRS": "/mnt/head",
        }
        passthrough = {
            "GCS_ACCESS_TOKEN": "test-token",
            "RUST_BACKTRACE": "1",
            "LD_LIBRARY_PATH": "/opt/lib",
        }
        baseline = {
            "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
            "HOME": "/root",
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
            "TMPDIR": "/tmp",
            **passthrough,
        }
        overrides = {
            "MIMALLOC_PURGE_DELAY": "-1",
            "TOKIO_WORKER_THREADS": "16",
            "T4_BENCH_DISK_DIR": "/mnt/disk",
            "TMPDIR": "/scratch",
        }
        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.dict(os.environ, {**runner_env, **passthrough}, clear=True),
            mock.patch.object(platform, "system", return_value="Linux"),
            mock.patch.object(os, "geteuid", return_value=0, create=True),
            mock.patch.object(host, "prlimit_flags", return_value=()),
            mock.patch.object(subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout="")) as run,
        ):
            for extra_env in (None, overrides):
                with self.subTest(extra_env=extra_env):
                    expected = {**baseline, **(extra_env or {})}
                    host.run_cmd(
                        ["bench"], bench_cpus=None, timeout_s=5, log_path=Path(tmp) / "bench.log", extra_env=extra_env
                    )
                    self.assertEqual(run.call_args.kwargs["env"], expected)
                    self.assertEqual(host.build_benchmark_env(extra_env), expected)

    def test_home_and_path_outside_linux_root(self) -> None:
        for system, uid in (("Linux", 1000), ("Darwin", 0), ("Linux", None)):
            host_os = SimpleNamespace(environ={"PATH": "/custom/bin", "HOME": "/home/runner"})
            if uid is not None:
                host_os.geteuid = mock.Mock(return_value=uid)
            with (
                self.subTest(system=system, uid=uid),
                mock.patch.object(platform, "system", return_value=system),
                mock.patch.object(host, "os", host_os),
            ):
                env = host.build_benchmark_env()
                self.assertEqual(env["HOME"], "/home/runner")
                self.assertEqual(env["PATH"], "/custom/bin")
                del host_os.environ["HOME"]
                env = host.build_benchmark_env()
                self.assertEqual(env["HOME"], "/tmp")
                self.assertEqual(env["PATH"], "/custom/bin")

    def test_base_and_head_have_identical_environment_bytes(self) -> None:
        def serialized_env(step: dict[str, str]) -> bytes:
            with mock.patch.dict(os.environ, step, clear=True):
                env = host.build_benchmark_env(host.BENCH_EXTRA_ENV)
            return b"".join(os.fsencode(f"{key}={value}\0") for key, value in env.items())

        base = serialized_env(
            {
                "BASE_SHA": "a" * 40,
                "SUDO_COMMAND": "python3 run-suite.py run --allow-missing",
                "LD_LIBRARY_PATH": "/opt/lib",
                "RUST_BACKTRACE": "1",
            }
        )
        head = serialized_env(
            {
                "HEAD_SHA": "b" * 40,
                "PAIRED": "true",
                "SUDO_COMMAND": "python3 run-suite.py run",
                "RUST_BACKTRACE": "1",
                "LD_LIBRARY_PATH": "/opt/lib",
            }
        )
        self.assertEqual(base, head)
        self.assertLess(len(base), 512)


class TestSuiteRunnerAndHostPrep(unittest.TestCase):
    FAKE_COLD = f"""\
#!{sys.executable}
import json, os, sys
from pathlib import Path

args = sys.argv[1:]
if "--help" in args:
    help_text = "Usage: cold_reads --dir <DIR> (repeatable) --read-bytes <N> --sparse-gap <GAP>"
    print(os.environ.get("FAKE_COLD_HELP", help_text))
    sys.exit(0)
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
blocks = args[args.index("--blocks") + 1]
in_flight = args[args.index("--in-flight") + 1]
read_bytes = args[args.index("--read-bytes") + 1] if "--read-bytes" in args else "1048576"
gap = args[args.index("--sparse-gap") + 1] if "--sparse-gap" in args else ""
dirs = [args[i + 1] for i, a in enumerate(args) if a == "--dir"]
for d in dirs:
    (Path(d) / "t4.cache").write_bytes(b"c" * 8192)
if os.environ.get("RECORD_COLD_DIRS"):
    rec_path = Path(os.environ["RECORD_COLD_DIRS"])
    hist = json.loads(rec_path.read_text(encoding="utf-8")) if rec_path.exists() else {{}}
    hist[label] = dirs
    rec_path.write_text(json.dumps(hist), encoding="utf-8")
gb_s = 12.6 if len(dirs) > 1 else 4.2
out.write_text(
    "cache,label,pass,blocks,in_flight,seconds,gb_per_s,p50_us,p99_us,max_us,"
    "misses,wrong,source_gets,read_bytes,p50_ns,mean_ns,cpu_seconds,sparse_gap\\n"
    + "".join(f"T4,{{label}},{{index}},{{blocks}},{{in_flight}},0.500,{{gb_s:.3f}},65.0,250.0,"
              f"400.0,0,0,0,{{read_bytes}},65000,68000,0.050,{{gap}}\\n"
              for index in range(int(args[args.index("--passes") + 1]))),
    encoding="utf-8",
)
"""

    FAKE_RESTART = f"""\
#!{sys.executable}
import os, sys
from pathlib import Path

args = sys.argv[1:]
if "--help" in args:
    print(os.environ.get("FAKE_RESTART_HELP", "Usage: disk_restart --dir <DIR> --churn --keep-files"))
    sys.exit(0)
dirs = [Path(args[i + 1]) for i, a in enumerate(args) if a == "--dir"]
cache = dirs[0] / "t4-restart.cache"
cache.write_bytes(b"r" * 4096)
if "--keep-files" not in args:
    cache.unlink()
out = Path(args[args.index("--out") + 1])
label = args[args.index("--label") + 1]
blocks = args[args.index("--blocks") + 1]
file_blocks = args[args.index("--file-blocks") + 1]
log_bytes = 8192 if "--churn" in args else 4096
out.write_text(
    "label,restart,blocks,file_blocks,cache_files,log_bytes,drop_ms,build_ms,gets_after_build\\n"
    f"{{label}},1,{{blocks}},{{file_blocks}},2,{{log_bytes}},1.500,3.250,0\\n"
    f"{{label}},2,{{blocks}},{{file_blocks}},2,4096,0.500,2.250,0\\n",
    encoding="utf-8",
)
"""

    def test_non_listing_cache_paths_runs_once_without_taskset(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_executable(
                root / "bench-cache_paths",
                f"""#!{sys.executable}
import sys
if "--list" in sys.argv:
    sys.exit(1)
assert "known_files_" not in sys.argv
print("cache_paths")
print("╰─ lookup  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
""",
            )
            args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    tmp,
                    "--nvme-dirs",
                    tmp,
                    "--out-dir",
                    tmp,
                    "--suite",
                    "micro",
                    "--smoke",
                    "--allow-missing",
                    "--keep-page-cache",
                    "--bench-cpus",
                    "0",
                ]
            )
            with mock.patch.object(shutil, "which", return_value=None):
                self.assertEqual(runner.cmd_run(args), 0)
            result = json.loads((root / "results.json").read_text())
            self.assertEqual([r["id"] for r in result["results"]], ["micro/cache_paths/lookup"])
            self.assertIs(result["system"]["taskset_applied"], False)

    def test_paired_retention_on_each_filesystem(self) -> None:
        parser = run_suite.build_parser()

        def check(command: list[str], minimum: int, difference: int) -> str:
            args = parser.parse_args(command)
            usage = [mock.Mock(free=minimum), mock.Mock(free=minimum + difference)]
            with (
                mock.patch.object(shutil, "disk_usage", side_effect=usage),
                contextlib.redirect_stdout(io.StringIO()) as out,
            ):
                self.assertEqual(args.func(args), 0)
            return out.getvalue().strip()

        for runs, competitors, floor in ((2, False, 550), (3, False, 765), (2, True, 630), (3, True, 885)):
            reserve = (
                floor - (nvme.EXTRA_RUN_KEEP_TEMP_GIB + (nvme.COMPETITORS_PER_RUN_GIB if competitors else 0)) * runs
            )
            self.assertGreaterEqual(reserve, nvme.MIN_KEEP_TEMP_FREE_GIB)
            command = ["check-paired-retention", "--runs", str(runs), "--nvme-dirs", "/a:/b"]
            if competitors:
                command.append("--include-competitors")
            for flags, extra_gib in (([], 0), (["--include-preconditioning"], 64)):
                minimum = (floor + extra_gib) << 30
                for difference, expected, after in ((-1, "false", 100), (0, "true", floor)):
                    with self.subTest(command=command, flags=flags, difference=difference):
                        self.assertEqual(
                            check(command + flags, minimum, difference),
                            f"T4_BENCH_KEEP_TEMP_DIRS={expected}\nT4_BENCH_MIN_FREE_AFTER_GIB={after}",
                        )

    @mock.patch.object(shutil, "which", new=lambda name: "/bin/taskset" if name == "taskset" else None)
    def test_nvme_suite_runs_single_striped_qd1_and_legacy_v0_3_2_compat(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins = tmp_path / "bins"
            bins.mkdir()
            write_executable(bins / "cold_reads", self.FAKE_COLD)
            write_executable(bins / "disk_restart", self.FAKE_RESTART)
            nvme0 = tmp_path / "ephemeral"
            out_dir = tmp_path / "out"
            rec_file = tmp_path / "cold_dirs.json"

            args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_dir),
                    "--suite",
                    "nvme",
                    "--bench-cpus",
                    "2-79",
                    "--nvme-backed",
                    "--commit",
                    "cafebabe00",
                ]
            )
            seen_wraps: list[tuple[str, str | None]] = []

            def record_wrap(c: list[str], cpus: str | None) -> list[str]:
                seen_wraps.append((Path(c[0]).name, cpus))
                return list(c)

            with (
                mock.patch.dict(os.environ, {"RECORD_COLD_DIRS": str(rec_file)}),
                mock.patch.object(
                    host, "BENCH_PASSTHROUGH_ENV_KEYS", (*host.BENCH_PASSTHROUGH_ENV_KEYS, "RECORD_COLD_DIRS")
                ),
                mock.patch.object(host, "wrap_command", side_effect=record_wrap),
                mock.patch.object(runner, "prepare_host_memory", return_value=[]) as prep_mock,
            ):
                self.assertEqual(runner.cmd_run(args), 0)
            prep_mock.assert_called_once()
            self.assertIs(json.loads((out_dir / "system.json").read_text())["taskset_applied"], True)
            cold_wraps = [cpus for exe, cpus in seen_wraps if exe == "cold_reads"]
            self.assertEqual(
                cold_wraps,
                ["2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17"] * 8,
            )
            restart_wraps = [cpus for exe, cpus in seen_wraps if exe == "disk_restart"]
            self.assertEqual(
                restart_wraps,
                ["2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17"] * 3,
            )
            self.assertEqual(host.workload_tokio_workers("16-93"), 16)
            self.assertEqual(host.workload_tokio_workers("2-7"), 6)

            history = json.loads(rec_file.read_text(encoding="utf-8"))
            self.assertEqual(
                set(history),
                {"t4", "t4-striped", "t4-qd1-4k", "t4-qd1-1m"}
                | {f"{tag}-ranges-{gap}" for tag in ("t4", "t4-striped") for gap in ("bridge", "split")},
            )
            self.assertEqual(len(history["t4-striped-ranges-split"]), 3)
            self.assertEqual(
                [Path(p).name for p in history["t4-striped"]],
                ["stripe-0", "stripe-1", "stripe-2"],
            )
            self.assertEqual(list(nvme0.iterdir()), [])
            by_id = {r["id"]: r for r in json.loads((out_dir / "results.json").read_text(encoding="utf-8"))["results"]}
            for expected in (
                "nvme/cold_reads/t4/throughput",
                "nvme/cold_reads/t4/cpu_s_per_gb",
                "nvme/cold_reads/t4-striped/throughput",
                "nvme/cold_reads/t4-striped/cpu_s_per_gb",
                "nvme/cold_reads/t4-qd1-4k/p50_ns",
                "nvme/cold_reads/t4-qd1-1m/p50_ns",
                "nvme/disk_restart/64m-churn/log_replay_ms",
            ):
                self.assertIn(expected, by_id)
            self.assertEqual(by_id["nvme/disk_restart/64m-files/build_ms"]["details"]["blocks"], 65536)
            self.assertEqual(by_id["nvme/disk_restart/1m-files/build_ms"]["details"]["blocks"], 16384)
            self.assertEqual(by_id["nvme/disk_restart/64m-churn/build_ms"]["details"]["blocks"], 65536)

            # Simulate running `--allow-missing` against v0.3.2 anchor binaries (no tier_workload,
            # no cache_paths, single --dir cold_reads without --read-bytes, disk_restart without --churn).
            binaries.binary_help_text.cache_clear()
            out_v032 = tmp_path / "out-v032"
            v032_args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_v032),
                    "--suite",
                    "all",
                    "--allow-missing",
                    "--keep-page-cache",
                    "--nvme-backed",
                    "--commit",
                    "c781563eca",
                    "--bench-cpus",
                    "2-79",
                ]
            )
            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "FAKE_COLD_HELP": "Usage: cold_reads --dir <DIR> --out <OUT>",
                        "FAKE_RESTART_HELP": "Usage: disk_restart --dir <DIR> --out <OUT>",
                    },
                ),
                mock.patch.object(host, "wrap_command", side_effect=lambda c, _: list(c)),
            ):
                self.assertEqual(runner.cmd_run(v032_args), 0)
            v032_ids = {r["id"] for r in json.loads((out_v032 / "results.json").read_text(encoding="utf-8"))["results"]}
            self.assertIn("nvme/cold_reads/t4/throughput", v032_ids)
            self.assertNotIn("nvme/cold_reads/t4-striped/throughput", v032_ids)
            self.assertNotIn("nvme/cold_reads/t4-qd1-4k/p50_ns", v032_ids)
            self.assertNotIn("nvme/disk_restart/64m-churn/build_ms", v032_ids)
            base = json.loads((out_v032 / "results.json").read_text())
            base["system"]["suite"] = "nvme"
            head = json.loads((out_dir / "results.json").read_text())
            summary, report = compare.compare_payloads(base, head)
            self.assertGreater(summary["skipped"], 0)
            self.assertEqual(summary["new"], 0)
            for flag in ("repeatable --dir", "--read-bytes", "--churn", "--sparse-gap"):
                self.assertIn(f"baseline CLI lacks `{flag}`", report)
            binaries.binary_help_text.cache_clear()

    def test_tier_workload_keep_files_respects_legacy_help(self) -> None:
        for allow_missing, keep, advertised, expected in (
            (True, True, False, False),
            (True, True, True, True),
            (True, False, True, False),
            (False, True, False, True),
        ):
            with (
                self.subTest(allow_missing=allow_missing, keep=keep, advertised=advertised),
                tempfile.TemporaryDirectory() as tmp,
                mock.patch.object(runner, "has_enough_free_space", return_value=True),
                mock.patch.object(runner, "run_cmd") as run,
                mock.patch.object(
                    runner, "parse_tier_workload_json", return_value=make_full_v2_records(suite="workloads")
                ) as parse,
            ):
                flags = "--keep-files" if advertised else ""
                write_executable(
                    Path(tmp) / "tier_workload", f"#!{sys.executable}\nprint('Usage: tier_workload {flags}')\n"
                )
                dirs = ["--target-dir", tmp, "--nvme-dirs", tmp, "--out-dir", tmp]
                args = run_suite.build_parser().parse_args(["run", *dirs, "--suite", "workloads", "--keep-page-cache"])
                args.allow_missing = allow_missing
                args.keep_temp_dirs = keep
                self.assertEqual(runner.cmd_run(args), 0)
                self.assertEqual("--keep-files" in run.call_args.args[0], expected)
                self.assertIs(parse.call_args.kwargs["allow_missing"], allow_missing)

    def test_keep_temp_dirs_retention_rollback_and_three_way_anchor_headroom(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins, nvme0, out_dir = tmp_path / "bins", tmp_path / "nvme0", tmp_path / "out"
            bins.mkdir()
            nvme0.mkdir()
            write_executable(bins / "cold_reads", self.FAKE_COLD)
            write_executable(bins / "disk_restart", self.FAKE_RESTART)

            # 2-way paired run needs 550 GiB; 3-way (base + head + separate anchor) needs 765 GiB.
            usage_600 = mock.Mock(total=1000 << 30, used=400 << 30, free=600 << 30)
            usage_800 = mock.Mock(total=1000 << 30, used=200 << 30, free=800 << 30)
            with mock.patch.object(shutil, "disk_usage", return_value=usage_600):
                self.assertTrue(nvme.can_retain_paired_runs([nvme0], runs=2))
                self.assertFalse(nvme.can_retain_paired_runs([nvme0], runs=3))
            with mock.patch.object(shutil, "disk_usage", return_value=usage_800):
                self.assertTrue(nvme.can_retain_paired_runs([nvme0], runs=3))

            args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_dir),
                    "--suite",
                    "nvme",
                    "--smoke",
                    "--keep-temp-dirs",
                    "--keep-page-cache",
                ]
            )
            with mock.patch.object(shutil, "disk_usage", return_value=usage_800):
                self.assertEqual(runner.cmd_run(args), 0)
            smoke_by_id = {
                r["id"]: r for r in json.loads((out_dir / "results.json").read_text(encoding="utf-8"))["results"]
            }
            self.assertEqual(smoke_by_id["nvme/disk_restart/smoke-4m/build_ms"]["details"]["blocks"], 8)
            self.assertEqual(smoke_by_id["nvme/disk_restart/smoke-churn/build_ms"]["details"]["blocks"], 8)
            self.assertEqual({p.name for p in nvme0.rglob("*.cache")}, {"t4.cache", "t4-restart.cache"})
            for child in list(nvme0.iterdir()):
                shutil.rmtree(child)

            # Mid-run headroom drop aborts and cleans up all retained directories.
            low = mock.Mock(total=200 << 30, used=160 << 30, free=40 << 30)
            with mock.patch.object(shutil, "disk_usage", side_effect=[usage_800, usage_800, low]):
                with self.assertRaisesRegex(RuntimeError, "100 GiB"):
                    runner.cmd_run(args)
            self.assertEqual(list(nvme0.iterdir()), [])

    def test_prepare_host_memory_precondition_cpu_slicing_prlimit_and_build(self) -> None:
        self.assertEqual(host.slice_cpu_list("2-95", 8), "2,3,4,5,6,7,8,9")
        self.assertEqual(host.slice_cpu_list("0-15:2", 4), "0,2,4,6")
        self.assertEqual(host.slice_cpu_list("0-1000000000", 3), "0,1,2")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            vm_dir = tmp_path / "vm"
            vm_dir.mkdir()
            for name in ("drop_caches", "compact_memory"):
                (vm_dir / name).write_text("", encoding="utf-8")
            with (
                mock.patch.object(platform, "system", return_value="Linux"),
                mock.patch.object(os, "geteuid", return_value=0, create=True),
                mock.patch.object(os, "sync", create=True) as sync_mock,
            ):
                self.assertEqual(host.prepare_host_memory(vm_dir), ["drop_caches", "compact_memory"])
                sync_mock.assert_called_once()

            # Preconditioning writes non-zero files and honors --require-preconditioned on low disk.
            d0 = tmp_path / "p0"
            created = nvme.precondition_nvme_dirs([d0], total_mib=1, min_free_after_gib=0)
            self.assertEqual(len(created), 1)
            self.assertEqual((d0 / "precondition.bin").stat().st_size, 1 << 20)
            low_usage = shutil._ntuple_diskusage(total=2 << 30, used=1 << 30, free=512 << 20)
            with mock.patch.object(shutil, "disk_usage", return_value=low_usage):
                self.assertEqual(
                    nvme.precondition_nvme_dirs([d0], total_mib=1, min_free_after_gib=2, require_preconditioned=False),
                    [],
                )
                with self.assertRaisesRegex(RuntimeError, "required but failed"):
                    nvme.precondition_nvme_dirs([d0], total_mib=1, min_free_after_gib=2, require_preconditioned=True)

            # cmd_build stages executables cleanly with and without tier_workload / query-bench.
            repo = tmp_path / "repo"
            out_bins = tmp_path / "staged"
            (repo / "bench/src/bin").mkdir(parents=True)
            (repo / "bench/src/bin/tier_workload.rs").write_text("", encoding="utf-8")
            (repo / "bench/Cargo.toml").write_text(
                '[features]\ndefault = ["mimalloc"]\nquery-bench = []\n', encoding="utf-8"
            )
            fake_exe = write_executable(tmp_path / "exe", "#!/bin/sh\n")
            seen_build_args: list[list[str]] = []

            def fake_cargo(_root: Path, extra: list[str]) -> list[dict[str, Any]]:
                seen_build_args.append(list(extra))
                if "--benches" in extra:
                    return [{"target": {"name": "cache_paths", "kind": ["bench"]}, "executable": str(fake_exe)}]
                return [
                    {
                        "target": {"name": n, "kind": ["bin"]},
                        "profile": {"test": False},
                        "executable": str(fake_exe),
                    }
                    for n in ("cold_reads", "disk_restart", "tier_workload")
                ]

            build_args = run_suite.build_parser().parse_args(
                ["build", "--repo-root", str(repo), "--out-dir", str(out_bins), "--include-competitors"]
            )
            with mock.patch.object(binaries, "_run_cargo_build_json", side_effect=fake_cargo):
                self.assertEqual(binaries.cmd_build(build_args), 0)
            self.assertEqual(seen_build_args[0][:2], ["--features", "query-bench"])
            self.assertEqual(
                {p.name for p in out_bins.iterdir()},
                {"cold_reads", "disk_restart", "tier_workload", "bench-cache_paths"},
            )

            seen_cmds: list[list[str]] = []
            seen_envs: list[dict[str, str] | None] = []

            def fake_subproc_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                seen_cmds.append(list(cmd))
                seen_envs.append(kwargs.get("env"))
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

            with mock.patch.dict(os.environ, {"RUSTFLAGS": "-C target-cpu=native"}, clear=False):
                os.environ.pop("CARGO_ENCODED_RUSTFLAGS", None)
                with mock.patch.object(subprocess, "run", side_effect=fake_subproc_run):
                    binaries._run_cargo_build_json(repo, ["--bins"])
                    binaries._run_cargo_build_json(repo, ["--benches"])
            self.assertEqual(
                seen_cmds[0][2:5],
                ["--release", "--config", "profile.release.codegen-units=1"],
            )
            self.assertEqual(
                seen_cmds[1][2:6],
                ["--profile", "bench", "--config", "profile.bench.codegen-units=1"],
            )
            for env in seen_envs:
                assert env is not None
                self.assertIn("-C target-cpu=native", env["RUSTFLAGS"])
                self.assertIn("-align-all-functions=6", env["RUSTFLAGS"])
                self.assertIn("-align-all-nofallthru-blocks=6", env["RUSTFLAGS"])

            events: list[str] = []
            dummy_exe = write_executable(tmp_path / "dummy_exe", "#!/bin/sh\nexit 0\n")
            with (
                mock.patch.object(host, "warm_executable", side_effect=lambda p: events.append(f"warm:{p.name}")),
                mock.patch.object(
                    subprocess,
                    "run",
                    side_effect=lambda cmd, **kw: (
                        events.append("exec"),
                        subprocess.CompletedProcess(cmd, 0, stdout="ok\n", stderr=""),
                    )[1],
                ),
            ):
                host.run_cmd([str(dummy_exe)], bench_cpus=None, timeout_s=5, log_path=tmp_path / "dummy.log")
            self.assertEqual(events, ["warm:dummy_exe", "exec"])

            # The hot benchmarks share one process. Each 64K-path benchmark gets its own process.
            micro_bins, micro_nvme, micro_out = tmp_path / "micro-bins", tmp_path / "micro-nvme", tmp_path / "micro-out"
            micro_bins.mkdir()
            micro_nvme.mkdir()
            micro_v2_ids = [r["id"] for r in make_full_v2_records(suite="micro")]
            all_cache_ids = sorted(
                i.removeprefix("micro/cache_paths/") for i in micro_v2_ids if i.startswith("micro/cache_paths/")
            )
            all_shared_ids = sorted(
                i.removeprefix("micro/shared_reads/") for i in micro_v2_ids if i.startswith("micro/shared_reads/")
            )
            fake_split_cache = f"""\
#!{sys.executable}
import sys
ids = {all_cache_ids!r}
args = sys.argv[1:]
if "--list" in args:
    for item in ids:
        print(f"cache_paths::{{item}}: benchmark")
    sys.exit(0)
if "--skip" in args:
    pat = args[args.index("--skip") + 1]
    selected = [i for i in ids if pat not in i]
else:
    pos = [a for a in args if not a.startswith("-") and a not in ("never", "2")]
    selected = [i for i in ids if any(p in i for p in pos)] if pos else ids
print("cache_paths")
for idx, item in enumerate(selected):
    parts = item.split("/")
    prefix = "╰─" if idx == len(selected) - 1 else "├─"
    if len(parts) == 1:
        print(f"{{prefix}} {{parts[0]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    elif len(parts) == 2:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    else:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}} │ │ │ │ │")
        print(f"│     ╰─ {{parts[2]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
"""
            fake_split_shared = f"""\
#!{sys.executable}
import sys
ids = {all_shared_ids!r}
if "--list" in sys.argv:
    for item in ids:
        print(f"shared_reads::{{item}}: benchmark")
    sys.exit(0)
print("shared_reads")
for idx, item in enumerate(ids):
    parts = item.split("/")
    prefix = "╰─" if idx == len(ids) - 1 else "├─"
    if len(parts) == 1:
        print(f"{{prefix}} {{parts[0]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    else:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
"""
            write_executable(micro_bins / "bench-cache_paths", fake_split_cache)
            write_executable(micro_bins / "bench-shared_reads", fake_split_shared)
            binaries.binary_list_text.cache_clear()
            seen_cache_invocations: list[list[str]] = []

            def spy_wrap(c: list[str], _cpus: str | None) -> list[str]:
                if Path(c[0]).name == "bench-cache_paths":
                    seen_cache_invocations.append(c[1:])
                return list(c)

            micro_args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(micro_bins),
                    "--nvme-dirs",
                    str(micro_nvme),
                    "--out-dir",
                    str(micro_out),
                    "--suite",
                    "micro",
                    "--smoke",
                    "--keep-page-cache",
                    "--commit",
                    "0500000000",
                ]
            )
            with mock.patch.object(host, "wrap_command", side_effect=spy_wrap):
                self.assertEqual(runner.cmd_run(micro_args), 0)
            self.assertEqual(len(seen_cache_invocations), 3)
            self.assertEqual(seen_cache_invocations[0][-2:], ["--skip", "known_files_"])
            divan_args = seen_cache_invocations[0][:-2]
            self.assertEqual(seen_cache_invocations[1], [*divan_args, "known_files_lookup_64k"])
            self.assertEqual(seen_cache_invocations[2], [*divan_args, "known_files_open_64k"])
            binaries.binary_list_text.cache_clear()


class TestSetupMetalAndWorkflows(unittest.TestCase):
    def _run_setup_helper(
        self,
        sysfs: Path,
        procfs: Path,
        bash_snippet: str,
        extra_env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ, T4_SETUP_SYSFS_ROOT=str(sysfs), T4_SETUP_PROC_ROOT=str(procfs))
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            ["bash", "-euo", "pipefail", "-c", f'source "{SETUP_METAL_PATH}"\n{bash_snippet}'],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )

    def _make_irq_fixture(self, root: Path, irqs: tuple[str, ...] = ("41", "42")) -> tuple[Path, Path]:
        sysfs, procfs = root / "sys", root / "proc"
        for c in ("0", "1"):
            p = sysfs / f"devices/system/cpu/cpu{c}/topology"
            p.mkdir(parents=True)
            (p / "thread_siblings_list").write_text(f"{c}\n", encoding="utf-8")
        (sysfs / "devices/system/cpu/online").write_text("0-23\n", encoding="utf-8")
        (sysfs / "class/nvme/nvme0/device/msi_irqs").mkdir(parents=True)
        (sysfs / "class/net/eth0/device/msi_irqs").mkdir(parents=True)
        for idx, irq in enumerate(irqs):
            dev_dir = "net/eth0" if idx == 1 else "nvme/nvme0"
            (sysfs / f"class/{dev_dir}/device/msi_irqs/{irq}").write_text("", encoding="utf-8")
            (procfs / f"irq/{irq}").mkdir(parents=True)
            (procfs / f"irq/{irq}/smp_affinity_list").write_text("0-23\n", encoding="utf-8")
        return sysfs, procfs

    def test_setup_metal_cli_governor_cpus_and_irqs(self) -> None:
        self.assertEqual(subprocess.run(["bash", "-n", str(SETUP_METAL_PATH)], check=False).returncode, 0)
        self.assertEqual(
            subprocess.run(
                ["bash", str(SETUP_METAL_PATH), "--unknown-flag"],
                stderr=subprocess.DEVNULL,
                check=False,
            ).returncode,
            2,
        )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. CPU governor verification fails closed when policy clamps to powersave.
            sys_gov, proc_gov = root / "sys_gov", root / "proc_gov"
            pol0 = sys_gov / "devices/system/cpu/cpufreq/policy0"
            pol0.mkdir(parents=True)
            proc_gov.mkdir()
            (pol0 / "scaling_available_governors").write_text("powersave performance\n", encoding="utf-8")
            (pol0 / "scaling_governor").write_text("powersave\n", encoding="utf-8")
            ok_gov = self._run_setup_helper(
                sys_gov,
                proc_gov,
                'configure_and_verify_cpu_governor false && printf "%s" "$T4_BENCH_CPU_GOVERNOR"',
            )
            self.assertEqual(ok_gov.returncode, 0, msg=ok_gov.stderr)
            self.assertEqual(ok_gov.stdout, "performance")
            self.assertEqual((pol0 / "scaling_governor").read_text(encoding="utf-8").strip(), "performance")

            (pol0 / "scaling_available_governors").write_text("powersave\n", encoding="utf-8")
            bad_gov = self._run_setup_helper(sys_gov, proc_gov, "configure_and_verify_cpu_governor false")
            self.assertNotEqual(bad_gov.returncode, 0)
            self.assertIn("does not offer 'performance'", bad_gov.stderr)
            fb_gov = self._run_setup_helper(sys_gov, proc_gov, "configure_and_verify_cpu_governor true")
            self.assertEqual(fb_gov.returncode, 0)

            # 2. CPU partitioning & IRQ verification (including managed EIO/EPERM vs overlap failure).
            sysfs, procfs = self._make_irq_fixture(root, ("41", "42", "43"))
            shim_dir = root / "bin"
            shim_dir.mkdir()
            write_executable(
                shim_dir / "python3",
                f"""\
#!{sys.executable}
import errno, os, sys
eperm = os.environ.get("TEST_EPERM_PATH", "")
clamp = os.environ.get("TEST_CLAMP_PATH", "")
real_open, real_write = os.open, os.write
fds = {{}}
def p_open(p, f, m=0o777):
    fd = real_open(p, f, m); fds[fd] = p; return fd
def p_write(fd, data):
    p = fds.get(fd)
    if p == eperm: raise OSError(errno.EPERM, "managed", p)
    if p == clamp: real_write(fd, b"0-7\\n"); return len(data)
    return real_write(fd, data)
os.open, os.write = p_open, p_write
code = sys.stdin.read(); sys.argv = sys.argv[1:]
exec(compile(code, "<irq>", "exec"), {{"__name__": "__main__"}})
""",
            )
            shim_path = f"{shim_dir}{os.pathsep}{os.environ.get('PATH', '')}"
            ok_irq = self._run_setup_helper(
                sysfs,
                procfs,
                "partition_cpus && assign_and_verify_dedicated_irqs && "
                'printf "%s:%s" "$T4_BENCH_VERIFIED_IRQS" "$T4_BENCH_MANAGED_IRQS"',
                extra_env={
                    "PATH": shim_path,
                    "TEST_EPERM_PATH": str(procfs / "irq/41/smp_affinity_list"),
                },
            )
            self.assertEqual(ok_irq.returncode, 0, msg=ok_irq.stderr)
            self.assertEqual(ok_irq.stdout, "2:1")

            overlap_irq = self._run_setup_helper(
                sysfs,
                procfs,
                "partition_cpus && assign_and_verify_dedicated_irqs",
                extra_env={
                    "PATH": shim_path,
                    "TEST_CLAMP_PATH": str(procfs / "irq/42/smp_affinity_list"),
                },
            )
            self.assertNotEqual(overlap_irq.returncode, 0)
            self.assertIn("overlaps BENCH_CPUS", overlap_irq.stderr)

    def test_v1_micro_binaries_auto_detect_schema_v1_under_allow_missing_and_fail_on_head(
        self,
    ) -> None:
        sys.modules.pop("run_suite", None)
        reloaded = load_run_suite()
        self.assertIs(sys.modules["run_suite"], reloaded)

        v1_cache_ids = sorted(i.removeprefix("micro/cache_paths/") for i in FE898A0_CACHE_PATHS_IDS)
        v1_shared_names = (
            "client_reads_hot",
            "client_reads_hot_contended",
            "owner_reads_hot",
            "unshared_reads_hot",
        )
        fake_cache_paths = f"""\
#!{sys.executable}
import sys
ids = {v1_cache_ids!r}
if "--list" in sys.argv:
    for item in ids:
        print(f"cache_paths::{{item}}: benchmark")
    sys.exit(0)
print("cache_paths")
for idx, item in enumerate(ids):
    parts = item.split("/")
    prefix = "╰─" if idx == len(ids) - 1 else "├─"
    if len(parts) == 1:
        print(f"{{prefix}} {{parts[0]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    elif len(parts) == 2:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    else:
        print(f"{{prefix}} {{parts[0]}} │ │ │ │ │")
        print(f"│  ╰─ {{parts[1]}} │ │ │ │ │")
        print(f"│     ╰─ {{parts[2]}}  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
"""
        fake_shared_reads = f"""\
#!{sys.executable}
import sys
names = {v1_shared_names!r}
if "--list" in sys.argv:
    for n in names:
        for sz in (4096, 1048576):
            print(f"shared_reads::{{n}}::{{sz}}: benchmark")
    sys.exit(0)
print("shared_reads")
for idx, n in enumerate(names):
    prefix = "╰─" if idx == len(names) - 1 else "├─"
    print(f"{{prefix}} {{n}} │ │ │ │ │")
    print("│  ├─ 4096     100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
    print("│  ╰─ 1048576  100 ns │ 100 ns │ 100 ns │ 100 ns │ 2 │ 4")
"""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bins, nvme0, out_base, out_head = (
                tmp_path / "bins",
                tmp_path / "nvme0",
                tmp_path / "out-base",
                tmp_path / "out-head",
            )
            bins.mkdir()
            nvme0.mkdir()
            write_executable(bins / "bench-cache_paths", fake_cache_paths)
            write_executable(bins / "bench-shared_reads", fake_shared_reads)
            binaries.binary_list_text.cache_clear()

            base_args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_base),
                    "--suite",
                    "micro",
                    "--allow-missing",
                    "--keep-page-cache",
                    "--commit",
                    "fe898a0e92",
                ]
            )
            with mock.patch.object(host, "wrap_command", side_effect=lambda c, _: list(c)):
                self.assertEqual(runner.cmd_run(base_args), 0)
            base_payload = json.loads((out_base / "results.json").read_text(encoding="utf-8"))
            self.assertEqual(base_payload["system"]["workload_schema_version"], 1)

            head_args = run_suite.build_parser().parse_args(
                [
                    "run",
                    "--target-dir",
                    str(bins),
                    "--nvme-dirs",
                    str(nvme0),
                    "--out-dir",
                    str(out_head),
                    "--suite",
                    "micro",
                    "--keep-page-cache",
                    "--commit",
                    "0400000000",
                ]
            )
            with mock.patch.object(host, "wrap_command", side_effect=lambda c, _: list(c)):
                with self.assertRaisesRegex(ValueError, "missing expected benchmark record"):
                    runner.cmd_run(head_args)
            binaries.binary_list_text.cache_clear()

    def test_storage_profile_observability(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sysfs, procfs = root / "sys", root / "proc"
            sys_block = sysfs / "block"
            procfs.mkdir(parents=True)

            # EBS root volume nvme0n1 should be ignored when EC2 instance-store drives exist.
            (sys_block / "nvme0n1/device").mkdir(parents=True)
            (sys_block / "nvme0n1/queue").mkdir(parents=True)
            (sys_block / "nvme0n1/device/model").write_text("Amazon Elastic Block Store\n", encoding="utf-8")
            (sys_block / "nvme0n1/device/firmware_rev").write_text("EBS1.0\n", encoding="utf-8")
            (sys_block / "nvme0n1/queue/write_cache").write_text("write through\n", encoding="utf-8")

            for idx in (1, 2):
                disk = sys_block / f"nvme{idx}n1"
                (disk / "device").mkdir(parents=True)
                (disk / "queue").mkdir(parents=True)
                (disk / "holders/md0/md").mkdir(parents=True)
                (disk / "device/model").write_text("Amazon EC2 NVMe Instance Storage\x00\n", encoding="utf-8")
                (disk / "device/firmware_rev").write_text("80002111 \n", encoding="utf-8")
                (disk / "queue/write_cache").write_text("write back\n", encoding="utf-8")
                (disk / "holders/md0/md/chunk_size").write_text("524288\n", encoding="utf-8")

            ephemeral_dir = root / "mnt/ephemeral/t4-bench"
            ephemeral_dir.mkdir(parents=True)
            real_ephemeral_root = os.path.realpath(root / "mnt/ephemeral")
            (procfs / "mounts").write_text(
                f"/dev/nvme0n1p1 / ext4 rw,relatime 0 0\n/dev/md0 {real_ephemeral_root} xfs rw,noatime 0 0\n",
                encoding="utf-8",
            )

            probed = host.probe_linux_storage_metadata(
                [str(ephemeral_dir)], sys_block_dir=sys_block, proc_mounts_path=procfs / "mounts"
            )
            self.assertEqual(
                probed,
                {
                    "nvme_firmware": "80002111",
                    "nvme_write_cache": "write_back",
                    "md_chunk_size": 524288,
                    "ephemeral_fstype": "xfs",
                },
            )
            self.assertEqual(
                host.probe_linux_storage_metadata(
                    [str(ephemeral_dir)],
                    sys_block_dir=root / "nonexistent-sys",
                    proc_mounts_path=root / "nonexistent-mounts",
                ),
                {},
            )

            setup_meta = self._run_setup_helper(
                sysfs,
                procfs,
                f'collect_storage_profile_metadata "{ephemeral_dir}" nvme1n1 nvme2n1 && '
                'printf "%s|%s|%s|%s" "$T4_BENCH_NVME_FIRMWARE" "$T4_BENCH_NVME_WRITE_CACHE" '
                '"$T4_BENCH_MD_CHUNK_SIZE" "$T4_BENCH_EPHEMERAL_FSTYPE"',
            )
            self.assertEqual(setup_meta.returncode, 0, msg=setup_meta.stderr)
            self.assertEqual(setup_meta.stdout, "80002111|write_back|524288|xfs")

            empty_meta = self._run_setup_helper(
                root / "empty_sys",
                root / "empty_proc",
                'collect_storage_profile_metadata "/tmp/no-nvme" && '
                'printf "%s|%s|%s|%s" "$T4_BENCH_NVME_FIRMWARE" "$T4_BENCH_NVME_WRITE_CACHE" '
                '"$T4_BENCH_MD_CHUNK_SIZE" "$T4_BENCH_EPHEMERAL_FSTYPE"',
            )
            self.assertEqual(empty_meta.returncode, 0, msg=empty_meta.stderr)
            self.assertEqual(empty_meta.stdout, "|||")

            with mock.patch.dict(
                os.environ,
                {
                    "T4_BENCH_NVME_FIRMWARE": "FW42",
                    "T4_BENCH_NVME_WRITE_CACHE": "write_through",
                    "T4_BENCH_MD_CHUNK_SIZE": "65536",
                    "T4_BENCH_EPHEMERAL_FSTYPE": "ext4",
                },
                clear=False,
            ):
                sys_info = host.collect_system_info([str(ephemeral_dir)], True, "0-15", "deadbeef")
            self.assertEqual(sys_info["nvme_firmware"], "FW42")
            self.assertEqual(sys_info["nvme_write_cache"], "write_through")
            self.assertEqual(sys_info["md_chunk_size"], 65536)
            self.assertEqual(sys_info["ephemeral_fstype"], "ext4")


if __name__ == "__main__":
    unittest.main()
