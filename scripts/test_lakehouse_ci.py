"""Exercise the actual CI decision and protected check without a GitHub runner."""

from itertools import product
import os
from pathlib import Path
import subprocess
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[1]
JOBS = yaml.safe_load((ROOT / ".github/workflows/datalake-ci.yml").read_text())["jobs"]


def run(step, **env):
    return subprocess.run(
        ["bash", "-eo", "pipefail", "-c", step["run"]],
        env={"PATH": os.environ["PATH"], "GITHUB_OUTPUT": "/dev/stdout", **env},
        capture_output=True, text=True,
    )


class Qualification(unittest.TestCase):
    def test_selection(self):
        changes = JOBS["changes"]
        plan = next(step for step in changes["steps"] if step.get("id") == "plan")
        self.assertEqual(changes["outputs"]["integration"], "${{ steps.plan.outputs.integration }}")
        for event in ("pull_request", "workflow_dispatch"):
            for flags in product(("false", "true"), repeat=3):
                result = run(plan, EVENT=event, **dict(zip(("RUST", "NATIVE", "WORKFLOW"), flags)))
                selected = event == "workflow_dispatch" or "true" in flags
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.strip(), f"integration={str(selected).lower()}")
        self.assertNotEqual(run(plan, EVENT="pull_request", NATIVE="false", WORKFLOW="false").returncode, 0)

    def test_integration_inputs(self):
        steps = JOBS["changes"]["steps"]
        paths = next(step for step in steps if step.get("id") == "filter")
        filters = yaml.safe_load(paths["with"]["filters"])
        self.assertIn(".github/actions/lakehouse-setup/**", filters["workflow"])
        self.assertIn("scripts/test_lakehouse_ci.py", filters["workflow"])
        self.assertIn("scripts/check_core_symbol_bindings.py", filters["native"])
        for tree in ("config", "contrib", "doc/src/sgml"):
            self.assertIn(f"{tree}/**", filters["native"])
        for probe in ("parallel_window_probe", "instance_cache_probe", "tpcds_sweep",
                      "sweep99", "pinned_receipt", "read_policy_preference"):
            self.assertIn(f"scripts/perf/{probe}.py", filters["native"])
        for vector in ("stock-reader", "embedded-reader"):
            self.assertIn(f"specs/lakehouse/modules/fixtures/{vector}-v1.json", filters["native"])
        self.assertIn("specs/lakehouse/modules/fixtures/signed-release-v1.json", filters["rust"])
        for query in (4, 11, 78):
            self.assertIn(f"scripts/perf/tpcds/queries99/query{query}.sql", filters["native"])
        for job in ("fork-tests", "stock-tests"):
            steps = JOBS[job]["steps"]
            self.assertIn("./.github/actions/lakehouse-setup", [s.get("uses") for s in steps])
            commands = "\n".join(s.get("run", "") for s in steps)
            self.assertIn("up --no-deps --wait --wait-timeout 240 trino", commands)
            for helper in ("published_reader_fixture", "managed_deletion_vector_fixture"):
                self.assertIn("--example " + helper, commands)

    def test_independent_lanes_and_required_check(self):
        for name in ("fork-tests", "stock-tests"):
            self.assertEqual(JOBS[name]["needs"], "changes")
            self.assertEqual(JOBS[name]["if"], "needs.changes.outputs.integration == 'true'")
        gate = JOBS["build-and-test"]
        self.assertEqual(set(gate["needs"]), {"changes", "fork-tests", "stock-tests"})
        self.assertEqual(gate["if"], "always() && (needs.changes.result != 'success' || needs.changes.outputs.integration != 'false')")
        check, = gate["steps"]
        for var, job in (("PLAN", "changes"), ("FORK", "fork-tests"), ("STOCK", "stock-tests")):
            self.assertEqual(check["env"][var], "${{ needs." + job + ".result }}")
        states = ("success", "skipped", "cancelled", "failure")
        for plan, fork, stock in product(states, repeat=3):
            result = run(check, PLAN=plan, FORK=fork, STOCK=stock)
            self.assertEqual(result.returncode == 0, plan == fork == stock == "success",
                             (plan, fork, stock))


if __name__ == "__main__":
    unittest.main()
