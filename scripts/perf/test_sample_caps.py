"""RULES §10: timing runners refuse more than three samples per arm.

Each command stops at argument parsing, before it connects or writes. The
runners import their engines (DuckDB, PyArrow, psycopg2, Avro) at module top,
and the docs-sentinel image has none of them, so the child process gets inert
stand-ins for exactly those modules: argument parsing is reached everywhere,
and a missing first-party module still fails the test.
"""

import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# Third-party engines only; never a module of this repository.
STUBBED = ("duckdb", "_duckdb", "pyarrow", "psycopg2", "avro")

SITECUSTOMIZE = textwrap.dedent(f"""
    import importlib.abc, importlib.machinery, sys, types

    STUBBED = {STUBBED!r}

    class InertType(type):
        def __getattr__(cls, name):
            if name.startswith("__"):
                raise AttributeError(name)
            return Inert

    class Inert(metaclass=InertType):
        def __init__(self, *args, **kwargs):
            pass
        def __call__(self, *args, **kwargs):
            return Inert()
        def __getattr__(self, name):
            return Inert()
        def __getitem__(self, key):
            return Inert()
        def __iter__(self):
            return iter(())

    class Module(types.ModuleType):
        def __getattr__(self, name):
            if name.startswith("__"):
                raise AttributeError(name)
            return Inert

    class Finder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
        def find_spec(self, name, path=None, target=None):
            if name.split(".")[0] in STUBBED:
                return importlib.machinery.ModuleSpec(name, self, is_package=True)
            return None
        def create_module(self, spec):
            module = Module(spec.name)
            module.__path__ = []
            return module
        def exec_module(self, module):
            pass

    sys.meta_path.insert(0, Finder())
""")


class SampleCapTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.stubs = tempfile.TemporaryDirectory()
        Path(cls.stubs.name, "sitecustomize.py").write_text(SITECUSTOMIZE)

    @classmethod
    def tearDownClass(cls):
        cls.stubs.cleanup()

    def parse(self, script, *args):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp, "receipt.json")
            argv = [sys.executable, "-B", str(ROOT / script),
                    *(str(output) if a == "OUTPUT" else a for a in args)]
            env = dict(os.environ, PGHOST="/nonexistent", PGPORT="1", PYTHONPATH=self.stubs.name)
            run = subprocess.run(argv, capture_output=True, text=True, timeout=120, env=env)
            self.assertFalse(output.exists(), "a refused command wrote its output")
            return run

    def refuse(self, script, *args, message):
        run = self.parse(script, *args)
        self.assertEqual(run.returncode, 2, run.stderr)
        self.assertIn(message, run.stderr)

    def test_join_runners_refuse_four_rounds(self):
        for script in ("published_join.py", "published_join_batch.py", "published_join_resources.py"):
            with self.subTest(script=script):
                self.refuse(f"scripts/qualification/{script}", "OUTPUT", "--rounds", "4",
                            message="1..3 rounds (RULES §10)")

    def test_reader_reuse_fixtures_refuse_four(self):
        for script, args in (("reader-reuse-smoke.py", ("--arm", "paired", "--pairs", "4")),
                             ("reader-reuse-smoke.py", ("--samples", "4")),
                             ("reader-reuse-many-files.py", ("--pairs", "4"))):
            with self.subTest(script=script, args=args):
                self.refuse(f"src/test/lakehouse/fixtures/{script}", *args, message="invalid choice: 4")

    def test_reader_reuse_fixtures_accept_three(self):
        # Three is accepted: parsing moves on and fails on the next, invalid
        # argument instead.
        for script, args, next_error in (
                ("reader-reuse-smoke.py", ("--pairs", "3", "--samples", "3", "--arm", "bogus"), "--arm"),
                ("reader-reuse-many-files.py", ("--pairs", "3", "--latency-ms", "fast"), "--latency-ms")):
            with self.subTest(script=script):
                run = self.parse(f"src/test/lakehouse/fixtures/{script}", *args)
                self.assertEqual(run.returncode, 2, run.stderr)
                self.assertIn(next_error, run.stderr)
                self.assertNotIn("--pairs", run.stderr.splitlines()[-1])
                self.assertNotIn("--samples", run.stderr.splitlines()[-1])

    def test_pruning_scale_refuses_four_pruning_and_eight_profile_rounds(self):
        script = "src/test/lakehouse/fixtures/managed-cut-pruning-scale.py"
        for args in (("--rounds", "4"), ("--profile-slots", "--rounds", "8")):
            with self.subTest(args=args):
                self.refuse(script, "--scale", "sf1", *args, "--output", "OUTPUT",
                            message="choose a supported number of rounds")


if __name__ == "__main__":
    unittest.main()
