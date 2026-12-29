"""Exercise the actual CI decision and protected check without a GitHub runner."""

from itertools import product
import json
import os
import re
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

import yaml

import lakehouse_fixture_images as fixture_images


ROOT = Path(__file__).resolve().parents[1]
JOBS = yaml.safe_load((ROOT / ".github/workflows/datalake-ci.yml").read_text())["jobs"]


def run(step, **env):
    return subprocess.run(
        ["bash", "-eo", "pipefail", "-c", step["run"]],
        env={"PATH": os.environ["PATH"], "GITHUB_OUTPUT": "/dev/stdout", **env},
        cwd=ROOT, capture_output=True, text=True,
    )


class Qualification(unittest.TestCase):
    def test_macos_core(self):
        job = JOBS["macos-core"]
        self.assertEqual(job["needs"], "changes")
        self.assertEqual(job["if"], JOBS["rust-checks"]["if"])
        self.assertTrue(job["runs-on"].startswith("macos-"))
        install = next(step for step in job["steps"]
                       if step.get("uses") == "taiki-e/install-action@v2")
        self.assertTrue(install["with"]["tool"].startswith("cargo-nextest@"))
        test = next(step for step in job["steps"] if "nextest run" in step.get("run", ""))
        self.assertLess(job["steps"].index(install), job["steps"].index(test))
        self.assertEqual(test["working-directory"], "src/backend/access/lakehouse/core")
        self.assertEqual(test["run"].splitlines(), [
            'cargo +"$RUST_PIN" nextest run --locked --release -p pgdatalake-core --test-threads 2',
            'cargo +"$RUST_PIN" test --locked --release -p pgdatalake-core --doc',
        ])

    def test_c_boundary_selects_both_rust_jobs(self):
        changes = JOBS["changes"]
        step = next(s for s in changes["steps"] if s.get("id") == "filter")
        rust = yaml.safe_load(step["with"]["filters"])["rust"]
        lake = "src/backend/access/lakehouse"
        for tree in (lake, "src/test/lakehouse"):
            for suffix in ("c", "h"):
                self.assertIn(f"{tree}/**/*.{suffix}", rust)
        for path in ("meson.build", "rust_build.py", "stock/Makefile", "stock/SHARED_SOURCES",
                     "stock/MANAGED_SOURCES"):
            self.assertIn(f"{lake}/{path}", rust)
        self.assertEqual(changes["outputs"]["rust"], "${{ steps.filter.outputs.rust }}")
        for name in ("rust-checks", "macos-core"):
            self.assertIn("needs.changes.outputs.rust == 'true'", JOBS[name]["if"])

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
        self.assertIn(".github/actions/aws-emulator-setup/**", filters["workflow"])
        self.assertIn("scripts/lakehouse_fixture_images.py", filters["workflow"])
        self.assertIn("scripts/test_lakehouse_ci.py", filters["workflow"])
        self.assertIn("scripts/check_core_symbol_bindings.py", filters["native"])
        self.assertIn("scripts/qualification/stock_reference.py", filters["native"])
        self.assertIn("scripts/qualification/test_stock_reference.py", filters["native"])
        self.assertIn("specs/lakehouse/modules/fixtures/stock-heap-equality-sf10.json", filters["native"])
        self.assertIn("specs/lakehouse/modules/fixtures/stock-native-inputs-sf10.json", filters["native"])
        stock = "\n".join(step.get("run", "") for step in JOBS["stock-tests"]["steps"])
        self.assertIn("R1_TEST_DSN=", stock)
        self.assertIn("scripts/qualification/test_stock_reference.py", stock)
        self.assertIn("scripts/perf/test_stock_results.py", stock)
        self.assertIn("scripts/perf/tpcds/queries99/*.sql", filters["native"])
        self.assertIn("scripts/perf/stock_results.py", filters["native"])
        self.assertIn("scripts/perf/test_stock_results.py", filters["native"])
        self.assertIn("specs/lakehouse/modules/fixtures/stock-results-sf10.zip", filters["native"])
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
            setup = next(step for step in steps if step.get("uses") == "./.github/actions/lakehouse-setup")
            self.assertEqual(setup["with"]["fixture-images"], "${{ vars.LAKEHOUSE_FIXTURE_IMAGES }}")
            commands = "\n".join(s.get("run", "") for s in steps)
            self.assertIn("up --no-deps --wait --wait-timeout 240 trino", commands)
            for helper in ("published_reader_fixture", "managed_deletion_vector_fixture"):
                self.assertIn("--example " + helper, commands)

    def test_fixture_pulls_use_read_only_ghcr_access_before_build_setup(self):
        for name in ("fork-tests", "stock-tests", "stock-pg18-tests", "stock-pg17-tests"):
            job = JOBS[name]
            self.assertEqual(job["permissions"], {"contents": "read", "packages": "read"})
            setup = next(step for step in job["steps"]
                         if step.get("uses") == "./.github/actions/lakehouse-setup")
            self.assertEqual(setup["with"]["fixture-ghcr-token"], "${{ github.token }}")
        setup = yaml.safe_load((ROOT / ".github/actions/lakehouse-setup/action.yml").read_text())
        steps = setup["runs"]["steps"]
        configure = next(index for index, step in enumerate(steps) if "FIXTURE_IMAGES" in step.get("env", {}))
        login = next(index for index, step in enumerate(steps)
                     if step.get("with", {}).get("registry") == "ghcr.io")
        provision = next(index for index, step in enumerate(steps) if step.get("run") == "make lakehouse-up")
        dependencies = next(index for index, step in enumerate(steps) if "cbindgen" in step.get("run", ""))
        self.assertLess(configure, login)
        self.assertLess(login, provision)
        self.assertLess(provision, dependencies)
        self.assertEqual(steps[login]["with"]["password"], "${{ inputs.fixture-ghcr-token }}")
        self.assertEqual(steps[login]["if"],
                         "inputs.fixture-ghcr-token != '' && steps.fixtures.outputs.uses-ghcr == 'true'")

    def test_fixture_manifest_defaults_to_checked_in_digests_when_forks_lack_vars(self):
        setup = yaml.safe_load((ROOT / ".github/actions/lakehouse-setup/action.yml").read_text())
        select = next(step for step in setup["runs"]["steps"] if step.get("id") == "fixtures")
        self.assertNotIn("if", select)
        pins = json.loads((ROOT / "src/test/lakehouse/fixtures/ci-images.json").read_text())
        self.assertEqual(set(pins), set(fixture_images.DOCKER_HUB_SERVICES))
        self.assertTrue(all(value.startswith("ghcr.io/anvai-labs/pgdatalake-fixtures@")
                            for value in pins.values()))
        override = {service: value.replace("ghcr.io/", "fixtures.example/", 1)
                    for service, value in pins.items()}
        explicit_https = {service: value.replace("ghcr.io/", "ghcr.io:443/", 1)
                          for service, value in pins.items()}
        scenarios = (
            ("", pins, "uses-ghcr=true"),
            (json.dumps(explicit_https), pins, "uses-ghcr=true"),
            (json.dumps(override), override, ""),
        )
        with TemporaryDirectory() as directory:
            environment = Path(directory) / "github-env"
            for input_value, manifest, output in scenarios:
                with self.subTest(input_value=input_value):
                    environment.write_text("")
                    configured = run(select, FIXTURE_IMAGES=input_value, GITHUB_ENV=str(environment))
                    self.assertEqual(configured.returncode, 0, configured.stderr)
                    self.assertEqual(configured.stdout.strip(), output)
                    self.assertEqual(
                        dict(line.split("=", 1) for line in environment.read_text().splitlines()),
                        fixture_images.digest_pinned_environment(manifest),
                    )
            duplicate = json.dumps(pins).removesuffix("}") + f', "s3": "{pins["s3"]}"}}'
            for malformed in ("{}", duplicate):
                with self.subTest(malformed=malformed):
                    environment.write_text("")
                    invalid = run(select, FIXTURE_IMAGES=malformed, GITHUB_ENV=str(environment))
                    self.assertNotEqual(invalid.returncode, 0)
                    self.assertEqual(environment.read_text(), "")

    def test_grouped_fixtures(self):
        for job in ("fork-tests", "stock-tests", "stock-pg18-tests", "stock-pg17-tests"):
            commands = "\n".join(step.get("run", "") for step in JOBS[job]["steps"])
            expected = ["planner", "pushdown", "counters"] if job == "fork-tests" else ["pushdown"]
            self.assertEqual(re.findall(r"fixture_suite\.py (\w+)", commands), expected, job)

        # Exercise suite dispatch without the live services or client packages.
        script = """
from contextlib import nullcontext
import fixture_suite
fixture_suite.events = lambda name: nullcontext(name)
fixture_suite.run = lambda name, *args: print(name, *args)
fixture_suite.main()
"""
        for suite, cases in (
            ("pushdown", ["date-pushdown-check", "timestamp-pushdown-check", "decimal-pushdown-check"]),
            ("planner", ["relsize-check planner", "analyze-check planner"]),
            ("counters", ["cache-counters-check counters", "origin-stats-check counters"]),
        ):
            result = subprocess.run(["python3", "-B", "-c", script, suite],
                                    cwd=ROOT / "src/test/lakehouse/fixtures",
                                    check=True, capture_output=True, text=True)
            self.assertEqual(result.stdout.splitlines(), cases)

    def test_fork_lanes(self):
        job = JOBS["fork-tests"]
        self.assertEqual(job.get("strategy"), {
            "fail-fast": False, "max-parallel": 2,
            "matrix": {"lane": ["publication", "reader"]},
        })
        self.assertFalse(job.get("continue-on-error"))
        steps = job["steps"]
        fixtures, = (s for s in steps if "cow-smoke" in s.get("run", ""))
        self.assertEqual(fixtures["env"]["FORK_LANE"], "${{ matrix.lane }}")
        self.assertNotIn("if", fixtures)
        self.assertEqual(fixtures["id"], "fixtures")
        gate, = JOBS["build-and-test"]["steps"]
        for lane in ("publication", "reader"):
            self.assertEqual(job["outputs"][lane], "${{ steps.fixtures.outputs." + lane + " }}")
            self.assertEqual(gate["env"][lane.upper()], "${{ needs.fork-tests.outputs." + lane + " }}")
        self.assertFalse(fixtures.get("continue-on-error"))
        upload, = (s for s in steps if "upload-artifact" in s.get("uses", ""))
        self.assertIn("${{ matrix.lane }}", upload["with"]["name"])
        setup, = (s for s in steps if "meson test -C build --suite setup" in s.get("run", ""))
        self.assertNotIn("if", setup)
        self.assertLess(steps.index(setup), steps.index(fixtures))

        # Exercise the actual shell dispatch with disposable stand-ins.
        # Keep the expected negative staged-publish control distinct.
        def exercise(lane, fail=""):
            with TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "src/backend/access/lakehouse/core").mkdir(parents=True)
                for name in ("build/tmp_install/usr/local/pgsql/bin/pg_config",
                             "pdi-venv/bin/pip"):
                    stub = root / name
                    stub.parent.mkdir(parents=True)
                    stub.write_text("#!/bin/sh\nexit 0\n")
                    stub.chmod(0o700)
                prelude = r"""
docker() { :; }
cargo() { :; }
initdb() { mkdir "$2"; }
pg_ctl() { :; }
python3() {
    echo "$*"
    if [[ "$1" == "$FAIL" ]]; then return 23; fi
}
sh() {
    if [[ "$1" == */staged-publish-check.sh && "$PGHOST" == */deadline-smoke ]]; then
        echo 'lakehouse publisher worker(s) running'
        return 1
    fi
    echo "$*"
}
"""
                return subprocess.run(
                    ["bash", "-eo", "pipefail", "-c", prelude + fixtures["run"]],
                    cwd=root, capture_output=True, text=True,
                    env={"PATH": "/usr/bin:/bin", "RUNNER_TEMP": tmp,
                         "GITHUB_OUTPUT": "/dev/stdout", "FORK_LANE": lane, "FAIL": fail},
                )

        self.assertNotEqual(exercise("unexpected").returncode, 0)
        observed = []
        for lane, first, last in (
            ("publication", "test_publication_inventory.py", "grouped-membership-check.py"),
            ("reader", "embedded-reader-fdw-check.py", "extension-script-hygiene-check.sh"),
        ):
            result = exercise(lane)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.splitlines()[-1], lane + "=success")
            self.assertIn(first, result.stdout)
            self.assertIn(last, result.stdout)
            observed.extend(result.stdout.splitlines())
            failed = exercise(lane, "src/test/lakehouse/fixtures/" + first)
            self.assertEqual(failed.returncode, 23, failed.stderr)
            self.assertNotIn(last, failed.stdout)
            self.assertNotIn("=success", failed.stdout)
        # Each listed fixture invocation runs once across both runners.
        # The expected worker-on refusal above has redirected output.
        pattern = r"src/test/lakehouse/fixtures/[\w-]+\.(?:py|sh)\b"
        expected = re.findall(pattern, fixtures["run"])
        expected.remove("src/test/lakehouse/fixtures/staged-publish-check.sh")
        self.assertEqual(re.findall(pattern, "\n".join(observed)), expected)

    def test_independent_lanes_and_required_check(self):
        integration = ("aws-storage-contract", "fork-tests", "stock-tests", "stock-pg18-tests",
                       "stock-pg17-tests")
        for name in integration:
            self.assertEqual(JOBS[name]["needs"], "changes")
            self.assertEqual(JOBS[name]["if"], "needs.changes.outputs.integration == 'true'")
        gate = JOBS["build-and-test"]
        self.assertEqual(set(gate["needs"]), {"changes", *integration})
        self.assertEqual(gate["if"], "always() && (needs.changes.result != 'success' || needs.changes.outputs.integration != 'false')")
        check, = gate["steps"]
        results = dict(PLAN="changes", AWS="aws-storage-contract", FORK="fork-tests", STOCK="stock-tests",
                       STOCK18="stock-pg18-tests", STOCK17="stock-pg17-tests")
        for var, job in results.items():
            self.assertEqual(check["env"][var], "${{ needs." + job + ".result }}")
        states = ("success", "skipped", "cancelled", "failure")
        passed = dict.fromkeys(results, "success")
        for lanes in product((*states, ""), repeat=2):
            result = run(check, **passed, PUBLICATION=lanes[0], READER=lanes[1])
            self.assertEqual(result.returncode == 0, lanes == ("success", "success"), lanes)
        for statuses in product(states, repeat=len(results)):
            result = run(check, PUBLICATION="success", READER="success", **dict(zip(results, statuses)))
            self.assertEqual(result.returncode == 0, all(status == "success" for status in statuses),
                             statuses)


if __name__ == "__main__":
    unittest.main()
