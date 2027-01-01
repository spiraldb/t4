"""Checks for benchmark comparisons and the pull request workflow."""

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

import compare
import inventory
import nvme
from test_support import run_suite

WORKFLOW = Path(__file__).resolve().parents[2] / ".github/workflows/benchmarks.yml"


class TestComparisonPolicy(unittest.TestCase):
    @staticmethod
    def micro_payload(**system: object) -> dict:
        rows = [
            inventory.make_record(rec_id, "micro", rec_id, "median_ns", 100.0)
            for ids in inventory.EXPECTED_MICRO_IDS_BY_BENCH.values()
            for rec_id in sorted(ids)
        ]
        return {"system": {"nvme_backed": True, **system}, "results": rows}

    def test_nvme_geometry_must_match_across_all_reported_runs(self) -> None:
        legacy = self.micro_payload()
        geometry = {"nvme_topology": "independent", "raw_nvme_count": 3}
        current = self.micro_payload(**geometry)
        compare.compare_payloads(legacy, current, paired_base_payload=current)
        for key, values in (
            ("nvme_topology", ["raid0", " ", None, 3]),
            ("raw_nvme_count", [2, -1, 3.0, True, "3", None]),
        ):
            for value in values:
                other = self.micro_payload(**{**geometry, key: value})
                for base, head, paired in (
                    (current, other, None),
                    (other, current, None),
                    (legacy, current, other),
                    (current, legacy, other),
                ):
                    with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, key):
                        compare.compare_payloads(base, head, paired_base_payload=paired)

    def test_expected_suite_checks_the_declaration_and_the_inventory(self) -> None:
        micro = self.micro_payload(suite="micro")
        compare.compare_payloads(micro, micro, expected_suite="micro")
        wrong = self.micro_payload(suite="all")
        with self.assertRaisesRegex(ValueError, "mismatched suite"):
            compare.compare_payloads(wrong, wrong, expected_suite="micro")
        with self.assertRaisesRegex(ValueError, "missing required suite"):
            compare.compare_payloads(micro, micro, expected_suite="all")


@unittest.skipUnless(WORKFLOW.is_file(), "requires repo workflow files")
class TestWorkflowPolicy(unittest.TestCase):
    def test_paired_preconditioning_matches_retention(self) -> None:
        step = WORKFLOW.read_text().split("- name: Precondition paired NVMe drives", 1)[1].split("- name:", 1)[0]
        script = textwrap.dedent(step.split("run: |", 1)[1])
        fake_sudo = 'sudo() { printf "%s\\n" "$@"; }\n'
        parser = run_suite.build_parser()
        for runs, competitors, floor in ((2, False, 550), (3, False, 765), (2, True, 630), (3, True, 885)):
            cmd_args = [
                "check-paired-retention",
                "--runs",
                str(runs),
                "--nvme-dirs",
                "/a:/b",
                "--include-preconditioning",
            ]
            if competitors:
                cmd_args.append("--include-competitors")
            threshold = (floor + nvme.PRECONDITION_TEMP_GIB) << 30
            for difference, expected_after in ((-1, nvme.MIN_KEEP_TEMP_FREE_GIB), (0, floor)):
                with self.subTest(runs=runs, competitors=competitors, difference=difference):
                    parsed = parser.parse_args(cmd_args)
                    usage = [mock.Mock(free=threshold), mock.Mock(free=threshold + difference)]
                    with (
                        mock.patch.object(shutil, "disk_usage", side_effect=usage),
                        contextlib.redirect_stdout(io.StringIO()) as out,
                    ):
                        self.assertEqual(parsed.func(parsed), 0)
                    env = dict(os.environ, RUNNER_TEMP="/tmp", T4_BENCH_PRECONDITION_DIRS="/a:/b")
                    for line in out.getvalue().strip().splitlines():
                        key, value = line.split("=", 1)
                        env[key] = value
                    cmd = subprocess.check_output(["bash", "-c", fake_sudo + script], env=env, text=True).splitlines()
                    args = parser.parse_args(cmd[cmd.index("precondition-nvme") :])
                    self.assertEqual(args.nvme_dirs, "/a:/b")
                    self.assertTrue(args.require_preconditioned)
                    self.assertEqual(args.min_free_after_gib, expected_after)

    def test_workflow_checks_labels_build_order_and_comparison_suite(self) -> None:
        main = WORKFLOW.read_text()
        self.assertEqual(main.count('--expected-suite "$SUITE"'), 2)
        self.assertIn("types: [opened, labeled, unlabeled, synchronize, reopened]", main)
        builds = main[main.index("- name: Preserve benchmark") : main.index("- name: Tune bare-metal")]
        self.assertLess(builds.index("bins-anchor"), builds.index("bins-base"))
        self.assertLess(builds.index("bins-base"), builds.index("bins-head"))
        self.assertEqual(builds.count("trap 'git checkout --force \"$HEAD_SHA\"' EXIT"), 2)

    def test_only_superseded_pr_runs_can_pass_after_cancellation(self) -> None:
        main = WORKFLOW.read_text()
        gate = main.split("  benchmarks-required:", 1)[1].split("  comment:", 1)[0]
        script = textwrap.dedent(gate.split("run: |", 1)[1])
        fake_gh = """gh() {
            if [[ "$*" == "api repos/owner/repo/pulls/42 --jq .head.sha" ]]; then
                echo "$CURRENT_SHA"
                return "$PR_EXIT"
            fi
            local runs="api repos/owner/repo/actions/workflows/benchmarks.yml/runs"
            [[ "$*" == "$runs?event=pull_request&head_sha=tested&per_page=100" ]] || return 2
            echo "$RUNS"
            return "$RUNS_EXIT"
        }
        """
        newer_success = dict(
            run_number=18, head_sha="tested", pull_requests=[{"number": 42}], status="completed", conclusion="success"
        )

        def check(expected: int, *runs: dict, **overrides: str) -> None:
            env = dict(
                os.environ,
                GITHUB_EVENT_NAME="pull_request",
                GITHUB_REPOSITORY="owner/repo",
                GITHUB_RUN_NUMBER="17",
                PR_NUMBER="42",
                HEAD_SHA="tested",
                CURRENT_SHA="tested",
                PLAN_RESULT="success",
                SHOULD_RUN="true",
                BENCHMARK_RESULT="cancelled",
                PR_EXIT="0",
                RUNS_EXIT="0",
                RUNS=json.dumps({"workflow_runs": runs}),
            )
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
                {"status": "in_progress", "conclusion": None},
                {"status": "in_progress"},
                {"conclusion": "failure"},
                {"conclusion": "cancelled"},
                {"head_sha": "other"},
                {"run_number": 17},
                {"run_number": 16},
                {"pull_requests": [{"number": 43}]},
            ):
                check(1, newer_success | change)

    def test_only_the_current_pr_head_can_publish_a_comparison(self) -> None:
        main = WORKFLOW.read_text()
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
                (False, "tested", ""),
                (True, "new", ""),
                (True, "tested", "current=true"),
            ):
                if present:
                    report.touch()
                output.write_text("")
                env = dict(
                    os.environ,
                    RUNNER_TEMP=tmp,
                    GITHUB_OUTPUT=str(output),
                    GITHUB_REPOSITORY="owner/repo",
                    PR_NUMBER="42",
                    HEAD_SHA="tested",
                    CURRENT_SHA=sha,
                )
                subprocess.run(["bash", "-c", fake_gh + script], env=env, check=True)
                self.assertEqual(output.read_text().strip(), expected)


if __name__ == "__main__":
    unittest.main()
