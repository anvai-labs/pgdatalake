"""RULES §10: timing runners refuse more than three samples per arm.

CLI tests stop at argument parsing, before a runner connects or writes.
The descriptor receipt tests also replay completed local records. The
runners import their engines (DuckDB, PyArrow, psycopg2, Avro) at module top,
and the docs-sentinel image has none of them, so the child process gets inert
stand-ins for exactly those modules: argument parsing is reached everywhere,
and a missing first-party module still fails the test. The stand-ins accept
any call and the CLI tests never exercise the engines.

Acceptance is shown by where a run stops after its cap check: the join
runners' next step (a temporary directory) exits 77 under
CAPTEST_STOP_AFTER_PARSE, and the pruning fixture under `-O` stops at its
assertions guard. Defaults that are not command-line options are checked in
the source. lakehouse_perf.py's cap is tested in test_pinned_receipt.py.
"""

import ast
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# Third-party engines only; never a module of this repository.
STUBBED = ("duckdb", "_duckdb", "pyarrow", "psycopg2", "avro", "psycopg", "psutil")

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

    import os, tempfile
    if os.environ.get("CAPTEST_STOP_AFTER_PARSE") == "1":
        def _stop(*args, **kwargs):
            raise SystemExit(77)
        tempfile.TemporaryDirectory = _stop
""")


class SampleCapTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.stubs = tempfile.TemporaryDirectory()
        Path(cls.stubs.name, "sitecustomize.py").write_text(SITECUSTOMIZE)

    @classmethod
    def tearDownClass(cls):
        cls.stubs.cleanup()

    def parse(self, script, *args, flags=(), stop=False):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp, "receipt.json")
            argv = [sys.executable, "-B", *flags, str(ROOT / script),
                    *(str(output) if a == "OUTPUT" else a for a in args)]
            env = dict(os.environ, PGHOST="/nonexistent", PGPORT="1", PYTHONPATH=self.stubs.name,
                       CAPTEST_STOP_AFTER_PARSE="1" if stop else "0")
            run = subprocess.run(argv, capture_output=True, text=True, timeout=120, env=env)
            self.assertFalse(output.exists(), "a refused command wrote its output")
            return run

    def refuse(self, script, *args, message, flags=(), stop=False):
        run = self.parse(script, *args, flags=flags, stop=stop)
        self.assertEqual(run.returncode, 2, run.stderr)
        self.assertIn(message, run.stderr)

    def test_descriptor_rounds(self):
        script = "scripts/perf/parquet_descriptor_check.py"
        args = ("--baseline", ".", "--candidate", ".", "--source", ".")
        for count in ("4", "0"):
            self.refuse(script, *args, "--rounds", count, message="invalid choice", stop=True)
        for extra in ((), ("--rounds", "3")):
            run = self.parse(script, *args, *extra, stop=True)
            self.assertEqual(run.returncode, 77, run.stderr)
        self.refuse(script, *args, "--warm", "3", message="unrecognized arguments", stop=True)

    def test_full_pair_cap(self):
        script = "scripts/perf/parquet_descriptor_check.py"
        args = ("--baseline", ".", "--candidate", ".", "--source", ".", "--full-pair")
        self.refuse(script, *args, "--rounds", "4", message="invalid choice", stop=True)
        run = self.parse(script, *args, "--timed", stop=True)
        self.assertEqual(run.returncode, 77, run.stderr)

    def test_same_build_cap(self):
        script = "scripts/perf/parquet_descriptor_check.py"
        args = ("--candidate", ".", "--source", ".", "--same-build")
        # The launch clock covers setup, including a stopped or failed run.
        for extra in ((), ("--timed", "--cost", os.devnull, "--rounds", "3")):
            run = self.parse(script, *args, *extra, stop=True)
            self.assertEqual(run.returncode, 77, run.stderr)
        for extra, message in (
                (("--rounds", "4"), "invalid choice"),
                (("--baseline", "."), "not allowed"),
                (("--full-pair",), "not allowed"),
                (("--timed",), "--cost"),
                (("--cost", "OUTPUT"), "--timed")):
            self.refuse(script, *args, *extra, message=message, stop=True)

    def test_same_build_controls(self):
        from parquet_descriptor_summary import check_controls

        wave = dict(layout="constrained", mode="footer", ttl_sec=0, block_kb=256,
                    build="a"*64, clients=1, turn=2, counts=dict(GET=11, HEAD=0, LIST=0, catalog=1),
                    work=[dict(opens=8, hits=0, parses=8, parsed=8, evictions=8, matches=0)],
                    memory=[dict(charged=32000, pinned=0)])
        check_controls(wave, wave["build"])
        with self.assertRaises(ValueError):
            check_controls(wave | dict(layout="overlap", mode="shadow", block_kb=32768), wave["build"])
        for change in (dict(build="b"*64), dict(ttl_sec=1), dict(block_kb=32768),
                       dict(work=[dict(wave["work"][0], evictions=0)]),
                       dict(memory=[dict(charged=35000, pinned=0)]),
                       dict(memory=[dict(charged=32000, pinned=1)])):
            with self.assertRaises(ValueError):
                check_controls(wave | change, wave["build"])

    def test_same_build_receipt(self):
        from aws_cost import estimate
        from parquet_descriptor_summary import summarize

        stem = ROOT / "scripts/perf/parquet_descriptor_same_20261231"
        raw = stem.with_suffix(".jsonl").read_bytes()
        records = [json.loads(line) for line in raw.splitlines()]
        self.assertEqual(len(records), 216)
        before = stem.with_suffix(".before.jsonl").read_text().splitlines()
        self.assertEqual(len(list(summarize(before))), 48)
        first_round = (r for r in records if r["round"] == 0)
        for old, new in zip(map(json.loads, before), first_round, strict=True):
            for name in ("layout", "clients", "mode", "turn", "counts", "bytes", "probes", "memory", "rows"):
                self.assertEqual(old[name], new[name])
            for prior, current in zip(old["work"], new["work"], strict=True):
                extra = (2 * prior["predicate_groups"] if old["mode"] == "full" else 0)
                self.assertEqual(prior, dict(current, identities=current["identities"] + extra))
        summary = subprocess.run([sys.executable, "-B", str(stem.parent / "parquet_descriptor_summary.py")],
                                 input=raw, check=True, capture_output=True)
        self.assertEqual(summary.stdout, stem.with_suffix(".csv").read_bytes())
        cost = json.loads(stem.with_suffix(".cost.json").read_text())
        self.assertEqual(cost.pop("shape_basis"), "reference_only")
        self.assertEqual(cost, estimate(cost["measured_ns"], cost["blocks"], profile=cost["profile"]))
        self.assertEqual(len(cost["blocks"]), 72)
        for i, block in enumerate(cost["blocks"]):
            cold, warm, diagnostic = group = records[i*3:i*3+3]
            n = cold["clients"]
            self.assertEqual(block["q"], f"{cold['layout']}/{n}/{cold['round']}")
            self.assertEqual(block["arm"], cold["mode"])
            self.assertEqual(block["status"], "ok")
            for op in ("GET", "HEAD", "LIST"):
                self.assertEqual(block[op.lower()], sum(r["counts"][op] for r in group))
            sorted_input = cold["layout"] == "sorted"
            self.assertEqual(cold["counts"], dict(GET=(21 if sorted_input else 50)*n,
                                                  catalog=2*n, HEAD=0, LIST=0))
            self.assertEqual(cold["bytes"], (62498 if sorted_input else 2138374)*n)
            for r in (warm, diagnostic):
                self.assertEqual(r["counts"], dict(GET=11*n, catalog=n, HEAD=0, LIST=0))
                self.assertEqual(r["bytes"], 11*n)
                self.assertEqual(r["probes"], 11*n)
            for r in (cold, warm):
                self.assertTrue(0 < r["first_ms"] <= r["complete_ms"] <= r["wave_ms"])
                self.assertGreater(r["cpu_ms"], 0)
                self.assertGreater(r["rss"], 0)
            for w in diagnostic["work"]:
                self.assertEqual(w["identities"], 0 if cold["mode"] == "off" else 8)
                self.assertEqual(w["predicate_groups"], 1 if cold["layout"] == "sorted" else 32)
                self.assertEqual(w["page_columns_built"], 16 * w["predicate_groups"])
                self.assertEqual(w["offset_locations_copied"],
                                 w["page_columns_built"] if cold["mode"] == "full" else 0)

    def test_full_pair_summary(self):
        from parquet_descriptor_summary import summarize

        path = ROOT / "scripts/perf/parquet_descriptor_ceiling_20261230.jsonl"
        waves = [json.loads(line) for line in path.read_text().splitlines()]

        def summary():
            return list(summarize(map(json.dumps, waves)))

        cells = summary()
        self.assertEqual(len(cells), 8)
        self.assertEqual({(r["mode"], r["timed_samples"]) for r in cells},
                         {("previous_full", 3), ("full", 3)})
        spans = sorted(r["wave_ms"] for r in waves if r["clients"] == 1
                       and r["turn"] == 0 and r["mode"] == "previous_full")
        self.assertEqual([cells[0][key] for key in ("wave_ms_min", "wave_ms", "wave_ms_max")], spans)
        # Equal aggregate counts must not hide a missing client in one round.
        waves[11]["work"].append(waves[2]["work"].pop())
        with self.assertRaises(ValueError):
            summary()
        waves[2]["work"].append(waves[11]["work"].pop())
        waves[0]["layout"] = "pressure"
        with self.assertRaises(ValueError):
            summary()
        waves[0]["layout"] = "dense"
        waves[6:12] = waves[9:12] + waves[6:9]
        with self.assertRaises(ValueError):
            summary()

    def test_descriptor_receipts(self):
        """Replay every archived sample, including the raw per-reader diagnostics."""
        root = ROOT / "scripts/perf"
        for study, count in (("modes", 270), ("ceiling", 36)):
            stem = root / f"parquet_descriptor_{study}_20261230"
            raw = stem.with_suffix(".jsonl").read_bytes()
            records = [json.loads(line) for line in raw.splitlines()]
            self.assertEqual(len(records), count)
            result = subprocess.run([sys.executable, "-B", str(root / "parquet_descriptor_summary.py")],
                                    input=raw, check=True, capture_output=True)
            self.assertEqual(result.stdout, stem.with_suffix(".csv").read_bytes())
            for r in records:
                with self.subTest(layout=r["layout"], mode=r["mode"], turn=r["turn"]):
                    clients = r["clients"]
                    if not r["diagnostic"]:
                        self.assertGreater(r["first_ms"], 0)
                        self.assertLessEqual(r["first_ms"], r["complete_ms"])
                        self.assertLessEqual(r["complete_ms"], r["wave_ms"])
                        continue
                    self.assertEqual(r["counts"], {"catalog": clients, "GET": 11 * clients})
                    self.assertEqual(r["bytes"], 11 * clients)
                    if r["mode"] == "baseline":
                        continue
                    self.assertEqual(len(r["work"]), clients)
                    self.assertEqual(len(r["memory"]), clients)
                    for work, held in zip(r["work"], r["memory"]):
                        self.assertEqual(work["opens"], 8)
                        self.assertEqual(work["hits"] + work["parsed"], 8)
                        self.assertEqual(held["pinned"], 0)
                        pct = 10 if r["mode"] == "previous_full" else 13
                        self.assertLessEqual(held["charged"], (32 << 20) * pct // 100)
                        self.assertEqual(work["hits"], 8 if r["mode"] in ("footer", "full") else 0)

    def test_join_runners_refuse_four_rounds(self):
        for script in ("published_join.py", "published_join_batch.py", "published_join_resources.py"):
            with self.subTest(script=script):
                # stop=True, as in the acceptance test: a refusal must come
                # before the step whose exit 77 marks acceptance.
                self.refuse(f"scripts/qualification/{script}", "OUTPUT", "--rounds", "4",
                            message="1..3 rounds (RULES §10)", stop=True)

    def test_reader_reuse_fixtures_refuse_four(self):
        for script, args, flag in (
                ("reader-reuse-smoke.py", ("--arm", "paired"), "--pairs"),
                ("reader-reuse-smoke.py", (), "--samples"),
                ("reader-reuse-many-files.py", (), "--pairs")):
            with self.subTest(script=script, flag=flag):
                run = self.parse(f"src/test/lakehouse/fixtures/{script}", "--receipt", "OUTPUT", *args, flag, "4")
                self.assertEqual(run.returncode, 2, run.stderr)
                # argparse may quote the rejected integer.
                self.assertRegex(run.stderr.splitlines()[-1], rf"argument {flag}: invalid choice: (?:4|'4')(?:\s|$)")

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

    def test_join_runners_accept_three_and_their_default(self):
        for script in ("published_join.py", "published_join_batch.py", "published_join_resources.py"):
            for args in (("--rounds", "3"), ()):
                with self.subTest(script=script, args=args):
                    run = self.parse(f"scripts/qualification/{script}", "OUTPUT", *args, stop=True)
                    self.assertEqual(run.returncode, 77, run.stderr)

    def test_pruning_scale_accepts_three_pruning_four_profile_and_defaults(self):
        script = "src/test/lakehouse/fixtures/managed-cut-pruning-scale.py"
        for args in (("--rounds", "3"), (), ("--profile-slots", "--rounds", "4"), ("--profile-slots",)):
            with self.subTest(args=args):
                run = self.parse(script, "--scale", "sf1", *args, "--output", "OUTPUT", flags=("-O",))
                self.assertEqual(run.returncode, 2, run.stderr)
                self.assertIn("qualification requires Python assertions", run.stderr)

    def test_source_defaults_are_three_or_fewer(self):
        def tree(path):
            return ast.parse((ROOT / path).read_text())

        def literal(node):
            return node.value if isinstance(node, ast.Constant) else None

        def at_most_three(value, where):
            self.assertIsNotNone(value, f"{where}: not a literal; pin the count in source")
            self.assertLessEqual(value, 3, where)

        def argparse_default(path, flag):
            for node in ast.walk(tree(path)):
                if (isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "add_argument"
                        and node.args and literal(node.args[0]) == flag):
                    return next(literal(k.value) for k in node.keywords if k.arg == "default")
            raise AssertionError(f"{path}: no {flag}")

        for path, flag in (("scripts/perf/compaction/layout_experiment.py", "--pairs"),
                           ("scripts/perf/published_inventory/evidence.py", "--passes"),
                           ("src/test/lakehouse/fixtures/reader-reuse-smoke.py", "--pairs"),
                           ("src/test/lakehouse/fixtures/reader-reuse-smoke.py", "--samples"),
                           ("src/test/lakehouse/fixtures/reader-reuse-many-files.py", "--pairs"),
                           # Runners with a default but no cap (RULES §10 caps the
                           # counts quoted in receipts; their defaults stay within it).
                           ("scripts/perf/tpcds_sweep.py", "--samples-max"),
                           ("scripts/perf/read_window_rollout.py", "--repetitions"),
                           ("scripts/perf/duckdb_tpcds.py", "--samples"),
                           ("src/test/lakehouse/fixtures/pinned-reader-io-check.py", "--samples"),
                           ("scripts/perf/memory_budget/matrix.py", "--repetitions")):
            at_most_three(argparse_default(path, flag), f"{path} {flag}")
        env_defaults = [n for n in ast.walk(tree("scripts/perf/rebaseline.py"))
                        if isinstance(n, ast.Call) and getattr(n.func, "attr", "") == "get"
                        and n.args and literal(n.args[0]) == "SAMPLES"]
        self.assertEqual(len(env_defaults), 1, "rebaseline.py SAMPLES default")
        fallback = literal(env_defaults[0].args[1])
        at_most_three(int(fallback) if str(fallback).isdigit() else None, "rebaseline.py SAMPLES")
        calls = [n for n in ast.walk(tree("scripts/perf/q35_layouts.py"))
                 if isinstance(n, ast.Call) and getattr(n.func, "attr", "") == "collect_paired_samples"]
        self.assertTrue(calls)
        for call in calls:
            at_most_three(literal(call.args[3]), "q35_layouts collect_paired_samples")
        measure = next(n for n in ast.walk(tree("scripts/perf/reader_feature_scan.py"))
                       if isinstance(n, ast.FunctionDef) and n.name == "measure")
        pairs = dict(zip(reversed([a.arg for a in measure.args.args]), reversed(measure.args.defaults)))
        at_most_three(literal(pairs["pairs"]), "reader_feature_scan.measure pairs")
        bench = next(n for n in ast.walk(tree("scripts/perf/instance_cache_probe.py"))
                     if isinstance(n, ast.FunctionDef) and n.name == "benchmark")
        repeats = [literal(n.iter.args[0]) for n in ast.walk(bench) if isinstance(n, ast.For)
                   and isinstance(n.iter, ast.Call) and getattr(n.iter.func, "id", "") == "range"]
        self.assertTrue(repeats)
        for repeat in repeats:
            at_most_three(repeat, "instance_cache_probe benchmark repeats")

    def test_named_exceptions_keep_their_counts(self):
        # RULES §10 names these balanced designs; their counts are exact.
        def loops(path):
            return [ast.literal_eval(n.iter.args[0])
                    for n in ast.walk(ast.parse((ROOT / path).read_text()))
                    if isinstance(n, ast.For) and isinstance(n.iter, ast.Call)
                    and getattr(n.iter.func, "id", "") == "range" and n.iter.args]
        # embedded_pairs.py: one warm-up pair, then three AB/BA rounds = six pairs.
        self.assertEqual(loops("scripts/perf/embedded_pairs.py"), [3])
        # managed-projection-latency.py: twelve pairs, two rotations of six.
        self.assertEqual(loops("src/test/lakehouse/fixtures/managed-projection-latency.py"), [12])

    def test_pruning_scale_refuses_four_pruning_and_eight_profile_rounds(self):
        script = "src/test/lakehouse/fixtures/managed-cut-pruning-scale.py"
        for args in (("--rounds", "4"), ("--profile-slots", "--rounds", "8")):
            with self.subTest(args=args):
                # -O, as in the acceptance test: the cap must come before the
                # assertions guard whose message marks acceptance.
                self.refuse(script, "--scale", "sf1", *args, "--output", "OUTPUT",
                            message="choose a supported number of rounds", flags=("-O",))


if __name__ == "__main__":
    unittest.main()
