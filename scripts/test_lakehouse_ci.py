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
FIXTURES = ROOT / "src/test/lakehouse"
# Checks that CI does not run, each with the reason. test_every_check_runs wants
# a call for every other *-check.py and *-check.sh below src/test/lakehouse. It
# reads the commands only: a job that is switched off or a shell function that
# nobody calls counts as a call, as does a call in quoted text, and files with other names are not looked at.
MANUAL_CHECKS = {
    "governed-rewrite-check.py": "red until the governed rewrite exists; the module that proposes it says to run it by hand",
    "pinned-reader-io-check.py": "a measurement: needs a loaded TPC-DS date_dim and its snapshot ID",
}
JOBS = yaml.safe_load((ROOT / ".github/workflows/datalake-ci.yml").read_text())["jobs"]


def suite_cases(suite):
    """What fixture_suite.py runs, without the live services or client packages."""
    script = """
from contextlib import nullcontext
import fixture_suite
fixture_suite.events = lambda name: nullcontext(name)
fixture_suite.run = lambda name, *args: print(name, *args)
fixture_suite.main()
"""
    result = subprocess.run(["python3", "-B", "-c", script, suite], cwd=FIXTURES / "fixtures",
                            check=True, capture_output=True, text=True)
    return result.stdout.splitlines()


def integration_commands():
    """The shell commands of the lanes that the path filter selects, without comments."""
    texts = [step.get("run", "") for job in JOBS.values() if job.get("needs") == "changes" for step in job["steps"]]
    texts.append((FIXTURES / "fixtures/ci-suites.sh").read_text())
    return re.sub(r"(?m)(^|\s)#.*$", "", "\n".join(texts))


def run(step, **env):
    return subprocess.run(
        ["bash", "-eo", "pipefail", "-c", step["run"]],
        env={"PATH": os.environ["PATH"], "GITHUB_OUTPUT": "/dev/stdout", **env},
        cwd=ROOT, capture_output=True, text=True,
    )


class FixtureExamples(unittest.TestCase):
    """Run the producer, transfer and fallback with a recording compiler."""

    def setUp(self):
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.temp = Path(work.name)
        self.core = self.temp / "io/src/backend/access/lakehouse/core"
        self.core.mkdir(parents=True)
        (self.core / "Cargo.lock").write_text("locked")
        (self.core / ".cargo").mkdir()
        (self.core / ".cargo/config.toml").write_text("flags")
        (self.temp / "candidate").mkdir()
        (self.temp / "candidate/manifest.json").write_text("verified candidate")
        for name in ("rustc", "gcc", "cargo"):
            tool = self.temp / name
            tool.write_text(r"""#!/bin/bash
set -eu
if [[ "$1" != build ]]; then echo "${VERSION:-1}"; exit; fi
echo "$@" >> "$RUNNER_TEMP/builds"
if [[ -n "${FAIL:-}" ]]; then exit 23; fi
out="$5/release/examples"
mkdir -p "$out"
while [[ $# -gt 0 ]]; do
    if [[ "$1" == --example ]]; then
        name="$2"
        if [[ "$name" == local_run_arrow_fixture ]]; then name=lib$name.so; fi
        echo "$name" > "$out/$name"
    fi
    shift
done
""")
            tool.chmod(0o700)
        self.upload = self.temp / "example-bundle"
        self.used = self.temp / "examples"
        self.produce = self.invoke("produce")
        self.assertEqual(self.produce.returncode, 0, self.produce.stderr)
        self.builds = self.temp / "builds"
        self.assertIn("build --locked --release", self.builds.read_text())
        self.check_stock_build(5)

    def check_stock_build(self, default_count):
        commands = self.builds.read_text().splitlines()
        self.assertEqual(len(commands), 2)
        self.assertEqual(commands[0].count("--example "), default_count)
        self.assertNotIn("--no-default-features", commands[0])
        self.assertNotIn("recorded_stream_fixture", commands[0])
        self.assertIn("build --locked --release", commands[1])
        self.assertTrue(commands[1].endswith(
            "--offline -p pgdatalake-core --no-default-features --example recorded_stream_fixture"))

    def invoke(self, mode, **overrides):
        env = dict(RUNNER_TEMP=str(self.temp), GITHUB_SHA="a" * 40, GITHUB_RUN_ID="42",
                   GITHUB_RUN_ATTEMPT="2", GITHUB_REPOSITORY="example/repo",
                   CC=str(self.temp / "gcc"), PATH=f"{self.temp}:{os.environ['PATH']}",
                   DOWNLOAD="success", HOME=str(self.temp))
        return subprocess.run(["python3", "-B", ROOT / "scripts/ci_rust_examples.py", mode],
                              cwd=self.temp / "io", capture_output=True, text=True,
                              env={**env, **overrides})

    def test_reuse(self):
        names = {"bound_publication_fixture", "published_reader_fixture", "managed_deletion_vector_fixture",
                 "catalog_run_fixture", "liblocal_run_arrow_fixture.so", "recorded_stream_fixture"}
        for name in names:
            (self.upload / name).chmod(0o644)  # Actions downloads drop executable bits.
        for mode in ("stock", "fork"):
            result = self.invoke(mode)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("reused", result.stdout)
            self.check_stock_build(5)
            selected = names - ({"bound_publication_fixture"} if mode == "stock" else
                                {"catalog_run_fixture", "liblocal_run_arrow_fixture.so", "recorded_stream_fixture"})
            self.assertEqual({file.name for file in self.used.iterdir()}, selected)
            for name in selected:
                self.assertTrue(os.access(self.used / name, os.X_OK))
                self.assertEqual((self.used / name).read_text().strip(), name)
            self.used.rename(self.temp / mode)

    def test_fork_fallback(self):
        result = self.invoke("fork", DOWNLOAD="failure")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("building locally", result.stdout)
        self.assertEqual({file.name for file in self.used.iterdir()}, {
            "published_reader_fixture", "managed_deletion_vector_fixture", "bound_publication_fixture"})
        self.assertEqual(self.builds.read_text().splitlines()[-1].count("--example "), 3)
        self.assertNotEqual(self.invoke("fork").returncode, 0)  # Never overlay an existing directory.

    def test_miss(self):
        for variable in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "GITHUB_SHA", "GITHUB_REPOSITORY",
                         "VERSION", "RUSTFLAGS", "CARGO_BUILD_TARGET", "CARGO_PROFILE_RELEASE_LTO",
                         "DOWNLOAD"):
            with self.subTest(variable=variable):
                self.check_fallback(**{variable: "different"})
        for path in (self.core / "Cargo.lock", self.core / ".cargo/config.toml",
                     self.temp / "candidate/manifest.json", self.upload / "published_reader_fixture",
                     self.upload / "manifest.json"):
            with self.subTest(path=path):
                original = path.read_bytes()
                path.write_bytes(b"modified")
                self.check_fallback()
                path.write_bytes(original)
        extra = self.upload / "extra"
        extra.touch()
        self.check_fallback()
        extra.unlink()
        file = self.upload / "published_reader_fixture"
        file.rename(self.temp / "saved")
        self.check_fallback()
        file.symlink_to(self.temp / "saved")
        self.check_fallback()
        self.assertNotEqual(self.invoke("stock", FAIL="1").returncode, 0)
        self.assertFalse(self.used.exists())

    def check_fallback(self, **env):
        self.builds.write_text("")
        result = self.invoke("stock", **env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("building locally", result.stdout)
        self.check_stock_build(4)
        self.assertNotIn("bound_publication_fixture", self.builds.read_text())
        for path in self.used.iterdir():
            self.assertEqual(path.read_text().strip(), path.name)
            path.unlink()
        self.used.rmdir()


class Qualification(unittest.TestCase):
    def test_parallel_fixture_examples(self):
        producer = JOBS["fixture-examples"]
        self.assertEqual(producer["needs"], "changes")
        self.assertEqual(producer["if"], JOBS["fork-tests"]["if"])
        self.assertEqual(producer["permissions"], {"contents": "read"})
        self.assertTrue(producer["continue-on-error"])
        build, = (s for s in producer["steps"] if "ci_rust_examples.py produce" in s.get("run", ""))
        self.assertIn('workspace "$RUNNER_TEMP/io" --sha256 "$pin"', build["run"])
        self.assertTrue(any(s.get("if") == "failure()" for s in producer["steps"]))
        upload, = (s for s in producer["steps"] if s.get("uses") == "actions/upload-artifact@v4")
        self.assertIn("${{ github.run_attempt }}", upload["with"]["name"])
        self.assertEqual(upload["with"]["retention-days"], 1)
        for job, built, command in (("fork-tests", "ninja -C build", "fork"),
                                    ("stock-tests", "check-shared-sources install", "stock")):
            steps = JOBS[job]["steps"]
            download, = (s for s in steps if s.get("uses") == "actions/download-artifact@v4")
            self.assertEqual(set(download["with"]), {"name", "path"})
            self.assertEqual(download["with"], {"name": upload["with"]["name"],
                                                "path": upload["with"]["path"]})
            self.assertTrue(download["continue-on-error"])
            self.assertEqual(download["timeout-minutes"], 1)
            restore, = (s for s in steps if "ci_rust_examples.py " + command in s.get("run", ""))
            self.assertFalse(restore.get("continue-on-error"))
            self.assertEqual(restore["env"]["DOWNLOAD"], "${{ steps.examples.outcome }}")
            self.assertEqual(download["id"], "examples")
            build, = (s for s in steps if built in s.get("run", ""))
            self.assertLess(steps.index(build), steps.index(download))
            self.assertLess(steps.index(download), steps.index(restore))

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
        self.assertIn("scripts/ci_rust_examples.py", filters["workflow"])
        self.assertIn("scripts/check_core_symbol_bindings.py", filters["native"])
        self.assertIn("scripts/qualification/stock_reference.py", filters["native"])
        self.assertIn("scripts/qualification/test_stock_reference.py", filters["native"])
        self.assertIn("specs/lakehouse/modules/fixtures/stock-heap-equality-sf10.json", filters["native"])
        self.assertIn("specs/lakehouse/modules/fixtures/stock-native-inputs-sf10.json", filters["native"])
        stock = "\n".join(step.get("run", "") for step in JOBS["stock-tests"]["steps"])
        self.assertIn('"$RUNNER_TEMP/examples/recorded_stream_fixture"', stock)
        self.assertNotIn("--example recorded_stream_fixture", stock)
        self.assertIn("R1_TEST_DSN=", stock)
        self.assertIn("scripts/qualification/test_stock_reference.py", stock)
        self.assertIn("src/test/lakehouse/fixtures/direct-parquet-check.py", stock)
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
                self.assertIn("$examples/" + helper, commands)
            self.assertIn('examples="$RUNNER_TEMP/examples"', commands)

    def test_lanes_start_for_every_script_they_run(self):
        # A change of such a file alone has to start a lane. This sees the names that
        # the commands and the fixtures hold, so an import of a new module goes into
        # the list below by hand, and it does not tell one filter group from another.
        filters, = (yaml.safe_load(step["with"]["filters"]) for step in JOBS["changes"]["steps"]
                    if step.get("id") == "filter")
        # Inside a name "**" is a plain "*" for the action.
        self.assertEqual([one for group in filters.values() for one in group
                          if "**" in re.sub(r"(^|/)\*\*(?=/|$)", "", one)], [])
        patterns = [re.escape(one).replace(r"\*\*", ".*").replace(r"\*", "[^/]*")
                    for group in filters.values() for one in group]
        texts = [integration_commands(), *(path.read_text() for path in FIXTURES.rglob("*")
                                           if path.suffix in (".py", ".sh"))]
        named = set(re.findall(r"\bscripts/[\w/.-]+\.\w+\b", "\n".join(texts)))
        # Imported by these, so no command names them.
        named |= {"scripts/perf/q35_emit.py", "scripts/perf/q35_layouts.py", "scripts/perf/compaction/layout_experiment.py",
                  "scripts/perf/memory_budget/cgroup.py", "scripts/perf/memory_budget/matrix.py"}
        self.assertIn("scripts/perf/memory_budget/protected_reads.py", named)
        missed = sorted(name for name in named if (ROOT / name).exists()
                        and not any(re.fullmatch(one, name) for one in patterns))
        self.assertEqual(missed, [], "add them to a filter of the changes job")

    def test_publisher_logs_are_kept(self):
        servers = re.findall(r"(?m)^\s+start_publisher (\w+) \d", (FIXTURES / "fixtures/ci-suites.sh").read_text())
        self.assertIn("discovery", servers)
        upload, = (step for step in JOBS["fork-tests"]["steps"] if "upload-artifact" in step.get("uses", ""))
        for name in servers:
            self.assertIn(f"/{name}-smoke/server.log", upload["with"]["path"])

    def test_system_packages_follow_the_postgres_build(self):
        action = yaml.safe_load((ROOT / ".github/actions/lakehouse-setup/action.yml").read_text())
        install = next(s for s in action["runs"]["steps"] if "apt-get install" in s.get("run", ""))
        fork_tools = {"libicu-dev", "libxml2-dev", "libreadline-dev", "libnuma-dev", "ccache"}
        with TemporaryDirectory() as directory:
            sudo = Path(directory) / "sudo"
            sudo.write_text('#!/bin/sh\necho "$@"\n')
            sudo.chmod(0o755)
            path = directory + os.pathsep + os.environ["PATH"]
            default = action["inputs"].get("postgres-build", {}).get("default", "")
            for name in ("fork-tests", "stock-tests", "stock-pg18-tests", "stock-pg17-tests"):
                with self.subTest(job=name):
                    steps = JOBS[name]["steps"]
                    setup = next(s for s in steps if s.get("uses") == "./.github/actions/lakehouse-setup")
                    profile = setup["with"].get("postgres-build", default)
                    result = run(install, PATH=path, POSTGRES_BUILD=profile)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    packages = set(result.stdout.split())
                    common = {"bison", "flex", "libssl-dev", "zlib1g-dev", "pkg-config", "python3-pip"}
                    self.assertTrue(common <= packages)
                    if name == "fork-tests":
                        self.assertTrue(fork_tools <= packages)
                    else:
                        self.assertFalse(fork_tools & packages)
                        configure = next(line for s in steps for line in s.get("run", "").splitlines()
                                         if "./configure " in line)
                        self.assertIn("--without-icu", configure)
                        self.assertIn("--without-readline", configure)
                        self.assertNotIn("--with-libxml", configure)
            self.assertEqual(install.get("env", {}).get("POSTGRES_BUILD"), "${{ inputs.postgres-build }}")
            self.assertNotEqual(run(install, PATH=path, POSTGRES_BUILD="typo").returncode, 0)

    def test_packaged_contracts_run_without_workspace_features(self):
        step = next(s for s in JOBS["rust-checks"]["steps"]
                    if s.get("name") == "Rust checks (pgdatalake-core)")
        lines = [line.strip() for line in step["run"].splitlines()]
        package = 'cd "$RUNNER_TEMP/io/src/backend/access/lakehouse/core"'
        workspace = "cargo test --locked --workspace --release"
        contracts = "cargo test --locked --offline --release -p anvai-io-contracts"
        self.assertLess(lines.index(package), lines.index(workspace))
        self.assertIn(contracts, lines[lines.index(workspace) + 1:])

    def test_rust_checks_skip_unused_header_generator(self):
        commands = "\n".join(step.get("run", "") for step in JOBS["rust-checks"]["steps"])
        self.assertNotIn("cargo install cbindgen", commands)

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

    def test_fixture_pair(self):
        # Each child checks that the other has started. A failed command
        # must stop its own suite, allow its peer to finish and fail the job.
        script = r"""
source src/test/lakehouse/fixtures/ci-suites.sh
probe() {
    touch "$RUNNER_TEMP/$1"
    for i in {1..100}; do
        if [[ -e "$RUNNER_TEMP/$2" ]]; then break; fi
        sleep .01
    done
    test -e "$RUNNER_TEMP/$2"
    if [[ "$FAIL" == *"$1"* ]]; then (exit 23); fi
    echo "$1 completed"
}
left() { probe left right; }
right() { probe right left; }
run_fixture_pair left right
echo success
"""
        for fail in ("", "left", "right", "left right"):
            with self.subTest(fail=fail), TemporaryDirectory() as tmp:
                result = run({"run": script}, RUNNER_TEMP=tmp, FAIL=fail)
                self.assertEqual(result.returncode, 23 if fail else 0, result.stderr)
                self.assertEqual("success" in result.stdout, not fail)
                for side in ("left", "right"):
                    self.assertEqual(side + " completed" in result.stdout, side not in fail)

    def test_grouped_fixtures(self):
        # Exercise the same predicate split as the workflow, counting
        # the checks left in the shorter stock suites as well.
        for job, version in (("fork-tests", "fork"), ("stock-tests", "pg19"),
                             ("stock-pg18-tests", "pg18"), ("stock-pg17-tests", "pg17")):
            commands, = (step["run"] for step in JOBS[job]["steps"]
                         if "source src/test/lakehouse/fixtures/ci-suites.sh" in step.get("run", ""))
            pair, = re.findall(r"run_fixture_pair (\w+) predicate_checks (\w+)", commands)
            self.assertEqual(pair, ("reader_checks" if version == "fork" else "stock_checks", version))
            main = commands.split("reader_checks() {" if version == "fork" else "stock_checks() {")[1]
            main = main.split("run_fixture_pair")[0]
            # Run only the moved commands, with stand-ins for initdb and PostgreSQL.
            script = """
source src/test/lakehouse/fixtures/ci-suites.sh
initdb() { :; }
pg_ctl() { echo "$*"; }
python3() { echo "$PGHOST $*"; }
run_fixture_pair true predicate_checks "$VERSION"
"""
            with TemporaryDirectory() as tmp:
                result = run({"run": script}, RUNNER_TEMP=tmp, VERSION=version)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(f"{tmp}/predicate-smoke src/test/lakehouse/fixtures/fixture_suite.py pushdown", result.stdout)
            self.assertIn(f"{tmp}/predicate-smoke/data -m fast -w stop", result.stdout)
            self.assertEqual("shared_preload_libraries=lakehouse" in result.stdout, version == "fork")
            self.assertEqual(result.stdout.count("--require-icu"), 2 if version == "fork" else 0)
            checks = ["text-order-pushdown", "condition-pushdown", "start-value-pushdown",
                      "bloom-pushdown", "page-skipping", "metadata-aggregates"]
            if version in ("fork", "pg19"):
                checks.append("bloom-writer")
            pattern = r"/([\w-]+)-check\.py"
            observed = re.findall(pattern, result.stdout + main)
            self.assertCountEqual([name for name in observed if name in checks or name == "bloom-writer"], checks)
            self.assertEqual((main + result.stdout).count("fixture_suite.py pushdown"), 1)
            if version == "fork":
                self.assertEqual(re.findall(r"fixture_suite\.py (\w+)", commands), ["planner", "counters"])

        for suite, cases in (
            ("pushdown", ["date-pushdown-check", "timestamp-pushdown-check", "decimal-pushdown-check"]),
            ("planner", ["relsize-check planner", "analyze-check planner"]),
            ("counters", ["cache-counters-check counters", "origin-stats-check counters"]),
        ):
            self.assertEqual(suite_cases(suite), cases)

    def test_every_check_runs(self):
        found = {path.name for path in FIXTURES.rglob("*-check.*") if path.suffix in (".py", ".sh")}
        self.assertIn("cow-boundary-check.py", found)
        commands = [step.get("run", "") for path in (ROOT / ".github/workflows").glob("*.yml")
                    for job in yaml.safe_load(path.read_text())["jobs"].values() for step in job.get("steps", ())]
        commands.append((FIXTURES / "fixtures/ci-suites.sh").read_text())
        # A comment that names a check does not run it, nor does any command but these.
        text = re.sub(r"(?m)(^|\s)#.*$", "", "\n".join(commands))
        calls = r"""(?:\b(?:python[\d.]*|sh|bash)|\$r1)["']?\s+(?:-\w\s+)*["']?[^\s"']*?([\w-]+-check\.(?:py|sh))\b"""
        run = set(re.findall(calls, text))
        # fixture_suite.py has the names without the extension.
        for suite in re.findall(r"""fixture_suite\.py["']? (\w+)""", text):
            run.update(case.split()[0] + ".py" for case in suite_cases(suite))
        self.assertEqual(found - run, set(MANUAL_CHECKS), "run it in CI, or give the reason in MANUAL_CHECKS")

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
                (root / "src/test").mkdir()
                (root / "src/test/lakehouse").symlink_to(ROOT / "src/test/lakehouse")
                for name in ("build/tmp_install/usr/local/pgsql/bin/pg_config",
                             "pdi-venv/bin/pip", "pdi-venv/bin/python"):
                    stub = root / name
                    stub.parent.mkdir(parents=True, exist_ok=True)
                    stub.write_text("#!/bin/sh\n" + ('echo "$*"\n' if name.endswith("python") else "exit 0\n"))
                    stub.chmod(0o700)
                prelude = r"""
docker() { :; }
cargo() { :; }
initdb() { mkdir "$2"; }
pg_ctl() { :; }
python3() {
    if [[ "$1" == */bound-publication-restart.py ]]; then
        test "$PGHOST" = "$RUNNER_TEMP/cow-smoke"
    fi
    echo "$*"
    if [[ "$1" == "$FAIL" ]]; then return 23; fi
}
sh() {
    if [[ "$1" == "$FAIL" ]]; then return 23; fi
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
            companion = "publisher-reload-check.sh" if lane == "publication" else "fixture_suite.py"
            failed = exercise(lane, "src/test/lakehouse/fixtures/" + companion)
            self.assertEqual(failed.returncode, 23, failed.stderr)
            self.assertNotIn("=success", failed.stdout)
            if lane == "publication":
                self.assertNotIn("manifest-bound-check.sh", failed.stdout)
                self.assertIn("lakehouse publisher worker(s) running", result.stdout)
        # Each invocation runs once. The worker-on refusal has redirected output.
        pattern = r"src/test/lakehouse/fixtures/[\w-]+\.(?:py|sh)\b"
        expected = re.findall(pattern, fixtures["run"])
        expected.remove("src/test/lakehouse/fixtures/ci-suites.sh")
        expected.extend("src/test/lakehouse/fixtures/" + name for name in (
            "publisher-scope-check.sh",
            "publisher-discovery-check.py",
            "publisher-reload-check.sh",
            "publisher-deadline-check.sh",
            "publisher-standby-check.sh",
            "text-order-pushdown-check.py",
            "fixture_suite.py",
            "condition-pushdown-check.py",
            "metadata-aggregates-check.py",
            "top-n-pruning-check.py",
            "membership-reduction-check.py",
            "managed-membership-check.py",
            "role-dependent-filters-check.py",
            "narrow-kinds-check.py",
            "wide-kinds-check.py",
            "start-value-pushdown-check.py",
            "in-list-join-pruning-check.py",
            "bloom-pushdown-check.py",
            "bloom-writer-check.py",
            "page-skipping-check.py",
        ))
        self.assertCountEqual(re.findall(pattern, "\n".join(observed)), expected)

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
