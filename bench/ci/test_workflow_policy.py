"""Benchmark workflow and release policy tests."""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest import mock

# Direct module selection from the repository root bypasses discovery's search path.
if __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import workflow_policy
from test_support import (
    CI_DIR,
    RUN_SUITE_PATH,
    run_suite,
)


class TestWorkflowPolicy(unittest.TestCase):
    def test_paths_for_production_and_harness_runs(self) -> None:
        for path in (
            "src/cache/t4_caching/file_handle.rs", "src/lib.rs", "src/io/file_system.rs",
            "src/simulator.rs", "src/cache/test_waker_impl.rs", "src/io/test_schedule_extra/run.rs",
            "src/cache/fuzzing_support.rs", "src/cache/tests_support/helpers.rs", "Cargo.toml", "Cargo.lock",
        ):
            with self.subTest(path=path):
                self.assertTrue(workflow_policy.is_bench_relevant_path(path))
                self.assertFalse(workflow_policy.is_bench_harness_path(path))
        for path in (
            "bench/src/bin/disk_restart.rs", "bench/ci/run-suite.py", "bench/ci/workflow_policy.py",
            "bench/ci/test_setup.sh", "bench/benches/cache_paths.rs", ".github/workflows/benchmarks.yml",
        ):
            with self.subTest(path=path):
                self.assertTrue(workflow_policy.is_bench_relevant_path(path))
                self.assertTrue(workflow_policy.is_bench_harness_path(path))
        for path in (
            "README.md", "tests/integration.rs", "fuzz/Cargo.toml", ".github/workflows/benchmarks-trigger.yml",
            "bench/baselines/c781563-v0.3.2.json", "bench/ci/test_run_suite.py", "bench/ci/test_new.py",
            "src/sim/driver.rs", "src/io/file_system/simulated.rs", "src/io/simulated.rs",
            "src/io/test_schedule/mod.rs", "src/cache/t4_caching/shared_scenario/run.rs",
            "src/cache/t4_caching/shared_fuzzing/sub/run.rs", "src/cache/test_waker.rs",
            "src/cache/storage/persistence/tests.rs", "src/cache/foo/loom_tests.rs",
            "src/cache/storage/memory/shuttle_tests.rs", "src/cache/any_tests.rs",
            "src/cache/storage/cache_store/fuzzing.rs", "src/cache/storage/persistence/replay_oracle.rs",
            "src/cache/t4_caching/tests/reads.rs", "src/cache/remote_tests/api.rs", "src/cache/fuzzing/input.rs",
        ):
            with self.subTest(path=path):
                self.assertFalse(workflow_policy.is_bench_relevant_path(path))
                self.assertFalse(workflow_policy.is_bench_harness_path(path))

    def test_renames_match_either_path(self) -> None:
        for old, new, relevant, harness in (
            ("bench/ci/runner.py", "bench/ci/test_runner.py", True, True),
            ("src/lib.rs", "src/cache/tests/lib.rs", True, False),
            ("src/sim/test.rs", "src/io/simulated.rs", False, False),
        ):
            for filename, previous in ((old, new), (new, old)):
                with self.subTest(filename=filename, previous=previous):
                    payload = {"files": [{"filename": filename, "previous_filename": previous, "status": "renamed"}]}
                    self.assertIs(workflow_policy.changes_match(payload), relevant)
                    self.assertIs(workflow_policy.changes_match(payload, harness_only=True), harness)

    def test_incomplete_comparisons_run_benchmarks(self) -> None:
        docs = {"filename": "README.md"}
        for harness_only in (True, False):
            self.assertFalse(workflow_policy.changes_match({"files": [docs] * 299}, harness_only=harness_only))
            for files in (None, {}, [docs] * 300, [None], [{}], [{"filename": ""}], [docs | {"status": "renamed"}]):
                self.assertTrue(workflow_policy.changes_match({"files": files}, harness_only=harness_only))
            argv = ["check-paths"] + (["--harness-only"] if harness_only else [])
            args = run_suite.build_parser().parse_args(argv)
            source = '{"files":[{"filename":"src/lib.rs"}]}'
            for raw, expected in (("broken JSON", "true"), (source, "false" if harness_only else "true")):
                with mock.patch.object(sys, "stdin", io.StringIO(raw)), contextlib.redirect_stdout(io.StringIO()) as out:
                    self.assertEqual(args.func(args), 0)
                self.assertEqual(out.getvalue().strip(), expected)

    def test_only_exact_stable_release_names_reach_git_describe(self) -> None:
        tags = ["v0.4.0", "v10.21.32", "v1.0", "v1.0.0-rc1", "v1.0.0-alpha", "v1.0.0-beta.2",
                "v1.0.0+build", "version", "v1x0x0", "v1.2.3.4"]
        with mock.patch.object(subprocess, "check_output", side_effect=["\n".join(tags), "v0.4.0\n"]) as git:
            self.assertEqual(workflow_policy.resolve_release_tag("main"), "v0.4.0")
        self.assertEqual(git.call_args_list[0].args[0], ["git", "tag", "--merged", "main", "--list", "v*"])
        self.assertEqual(git.call_args.args[0], [
            "git", "describe", "--tags", "--abbrev=0", "--match=v0.4.0", "--match=v10.21.32", "main",
        ])

    @unittest.skipUnless(shutil.which("git"), "Git is absent from some Nix environments")
    def test_release_cli_prefers_nearest_reachable_stable_tag(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = {"PATH": os.environ["PATH"], "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}

            def git(*args: str) -> None:
                subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.org", *args],
                               cwd=tmp, env=env, check=True)

            def release(ref: str) -> str:
                return subprocess.check_output(
                    [sys.executable, "-B", str(RUN_SUITE_PATH), "resolve-release-tag", ref],
                    text=True, cwd=tmp, env=env,
                ).strip()

            git("init", "-q")
            for tag in (None, "v1.0.0-alpha", "v1.0.0-rc1", "v1.0.0", "v1.1.0", "v1.2.0-beta"):
                git("commit", "-q", "-s", "--allow-empty", "-m", "fixture")
                if tag:
                    git("tag", tag)
            self.assertEqual(release("HEAD"), "v1.1.0")
            self.assertEqual(release("HEAD~2"), "v1.0.0")
            self.assertEqual(release("HEAD~3"), "v1.0.0-rc1")
            self.assertEqual(release("HEAD~5"), "")

    @unittest.skipUnless((CI_DIR.parent.parent / ".github/workflows/benchmarks.yml").is_file(), "requires repo workflow files")
    def test_workflows_share_policy_and_retain_all_phases(self) -> None:
        workflows = CI_DIR.parent.parent / ".github/workflows"
        main = (workflows / "benchmarks.yml").read_text()
        for workflow in (main, (workflows / "benchmarks-trigger.yml").read_text()):
            self.assertIn("run-suite.py check-paths", workflow)
            self.assertIn("run-suite.py resolve-release-tag", workflow)
        self.assertIn("--monotonic-vs-base", main)
        self.assertEqual(main.count('--expected-suite "$SUITE"'), 2)
        self.assertIn("types: [opened, labeled, unlabeled, synchronize, reopened]", main)
        builds = main[main.index("- name: Preserve benchmark"):main.index("- name: Tune bare-metal")]
        self.assertLess(builds.index("bins-anchor"), builds.index("bins-base"))
        self.assertLess(builds.index("bins-base"), builds.index("bins-head"))
        self.assertEqual(builds.count('trap \'git checkout --force "$HEAD_SHA"\' EXIT'), 2)
        self.assertIn('anchor_ref="latest-release"', main)
        self.assertIn("sparse-checkout: bench/ci", main)
        self.assertIn("--include-preconditioning", main)
        phases = main[main.index("- name: Precondition paired"):main.index("- name: Clean up paired")]
        self.assertEqual(phases.count("--keep-temp-dirs"), 3)
        self.assertNotIn("rm -rf", phases)

    @unittest.skipUnless((CI_DIR.parent.parent / ".github/workflows/benchmarks.yml").is_file(), "requires repo workflow files")
    def test_only_superseded_pr_runs_can_pass_after_cancellation(self) -> None:
        main = (CI_DIR.parent.parent / ".github/workflows/benchmarks.yml").read_text()
        gate = main.split("  benchmarks-required:", 1)[1].split("  comment:", 1)[0]
        script = textwrap.dedent(gate.split("run: |", 1)[1])
        fake_gh = """gh() {
            if [[ "$*" == "api repos/owner/repo/pulls/42 --jq .head.sha" ]]; then
                echo "$CURRENT_SHA"
                return "$PR_EXIT"
            fi
            [[ "$*" == "api repos/owner/repo/actions/workflows/benchmarks.yml/runs?event=pull_request&head_sha=tested&per_page=100" ]] || return 2
            echo "$RUNS"
            return "$RUNS_EXIT"
        }
        """
        newer_success = dict(run_number=18, head_sha="tested", pull_requests=[{"number": 42}],
                             status="completed", conclusion="success")

        def check(expected: int, *runs: dict, **overrides: str) -> None:
            env = dict(os.environ, GITHUB_EVENT_NAME="pull_request", GITHUB_REPOSITORY="owner/repo",
                       GITHUB_RUN_NUMBER="17", PR_NUMBER="42", HEAD_SHA="tested", CURRENT_SHA="tested",
                       PLAN_RESULT="success", SHOULD_RUN="true", BENCHMARK_RESULT="cancelled",
                       PR_EXIT="0", RUNS_EXIT="0", RUNS=json.dumps({"workflow_runs": runs}))
            env.update(overrides)
            with self.subTest(runs=runs, **overrides):
                run = subprocess.run(["bash", "-c", fake_gh + script], env=env, capture_output=True, text=True)
                self.assertEqual(run.returncode, expected, run.stdout + run.stderr)

        for event in ("pull_request", "merge_group", "push", "workflow_dispatch"):
            check(0, GITHUB_EVENT_NAME=event, SHOULD_RUN="false", BENCHMARK_RESULT="skipped")
            check(0, GITHUB_EVENT_NAME=event, BENCHMARK_RESULT="success")
            check(0 if event == "pull_request" else 1, GITHUB_EVENT_NAME=event, CURRENT_SHA="moved")
            check(1, GITHUB_EVENT_NAME=event, SHOULD_RUN="false", CURRENT_SHA="moved")
            check(1, GITHUB_EVENT_NAME=event, BENCHMARK_RESULT="failure", CURRENT_SHA="moved")
            check(1, GITHUB_EVENT_NAME=event, PLAN_RESULT="failure", CURRENT_SHA="moved")
        check(1, CURRENT_SHA="moved", PR_EXIT="2")
        check(1, HEAD_SHA="")
        check(1, PR_NUMBER="")
        check(1, newer_success, CURRENT_SHA="")
        check(1, newer_success, CURRENT_SHA="null")
        self.assertIn("actions: read", gate)
        self.assertIn("pull-requests: read", gate)
        self.assertIn("PR_NUMBER: ${{ github.event.pull_request.number }}", gate)
        self.assertIn("HEAD_SHA: ${{ needs.plan.outputs.head_sha }}", gate)

        # Exercise the workflow's actual jq predicate against the API payloads.
        with self.subTest("same PR head"):
            if not shutil.which("jq"):
                self.skipTest("jq is absent from some Nix environments")
            check(0, newer_success)
            check(1, newer_success, RUNS_EXIT="2")
            check(1)
            check(1, newer_success | {"conclusion": "failure"}, newer_success | {"run_number": 16})
            for change in (
                {"status": "in_progress", "conclusion": None}, {"status": "in_progress"},
                {"conclusion": "failure"}, {"conclusion": "cancelled"}, {"head_sha": "other"},
                {"run_number": 17}, {"run_number": 16}, {"pull_requests": [{"number": 43}]},
            ):
                check(1, newer_success | change)

    @unittest.skipUnless((CI_DIR.parent.parent / ".github/workflows/benchmarks.yml").is_file(), "requires repo workflow files")
    def test_only_the_current_pr_head_can_publish_a_comparison(self) -> None:
        main = (CI_DIR.parent.parent / ".github/workflows/benchmarks.yml").read_text()
        check = main.split("- name: Check comparison report", 1)[1]
        guard, comment = check.split("- name: Comment paired comparison", 1)
        self.assertIn("HEAD_SHA: ${{ needs.plan.outputs.head_sha }}", guard)
        self.assertIn("if: steps.check.outputs.current == 'true'", comment)
        script = textwrap.dedent(guard.split("run: |", 1)[1])
        fake_gh = """gh() {
            [[ "$*" == "api repos/owner/repo/pulls/42 --jq .head.sha" ]] || return 1
            echo "$CURRENT_SHA"
        }
        """
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "output"
            report = Path(tmp) / "results" / "comparison.md"
            report.parent.mkdir()
            for present, sha, expected in (
                (False, "tested", ""), (True, "new", ""), (True, "tested", "current=true"),
            ):
                if present:
                    report.touch()
                output.write_text("")
                env = dict(os.environ, RUNNER_TEMP=tmp, GITHUB_OUTPUT=str(output),
                           GITHUB_REPOSITORY="owner/repo", PR_NUMBER="42", HEAD_SHA="tested", CURRENT_SHA=sha)
                subprocess.run(["bash", "-c", fake_gh + script], env=env, check=True)
                self.assertEqual(output.read_text().strip(), expected)


if __name__ == "__main__":
    unittest.main()
