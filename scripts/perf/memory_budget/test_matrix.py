"""Pins for the matched, serial-reader M2 experiment."""
from pathlib import Path
import json
import os
import subprocess
import sys
import tempfile
import unittest

import matrix


class Matrix(unittest.TestCase):
    def test_server_limits_are_passed_as_registered_kb_settings(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        args = SimpleNamespace(output=Path("fake"), pg=Path("pg"), warm_waves=1)
        with patch.object(subprocess, "run", side_effect=RuntimeError("stop before launch")) as launch:
            with self.assertRaisesRegex(RuntimeError, "stop before launch"):
                matrix.run_cell(args, "fixture", 1, 1, "budget")
        argv = launch.call_args.args[0]
        self.assertEqual([argv[i+1] for i, arg in enumerate(argv) if arg == "--set"],
                         ["lakehouse.instance_cache_memory_kb=16MB", "lakehouse.memory_total_kb=64MB",
                          "lakehouse.memory_budget=on"])

    def test_pair_order_is_counterbalanced_at_each_concurrency(self):
        cases = list(matrix.schedule([1, 4], 2))
        self.assertEqual(cases, [
            (1, 1, "baseline"), (1, 1, "budget"), (1, 4, "baseline"), (1, 4, "budget"),
            (2, 1, "budget"), (2, 1, "baseline"), (2, 4, "budget"), (2, 4, "baseline"),
        ])

    def test_pool_samples_and_charge_all_cpu_to_successes(self):
        waves = [
            dict(latencies_us=[100, 150], elapsed_us=200, cpu_usec=100,
                 object_requests=2, object_bytes=35),
            dict(latencies_us=[300, 500], elapsed_us=600, cpu_usec=300,
                 object_requests=3, object_bytes=45),
        ]
        result = matrix.summarize(waves, 300)
        self.assertEqual(result["queries"], 4)
        self.assertEqual(result["within_slo"], 3)
        self.assertEqual(result["p50_us"], 150)
        self.assertIsNone(result["p99_us"])  # four observations support no tail
        many = matrix.summarize([dict(latencies_us=list(range(1, 101)), elapsed_us=100, cpu_usec=1,
                                      object_requests=1, object_bytes=1)], 300)
        self.assertEqual((many["p95_us"], many["p99_us"]), (95, 99))
        fewer = matrix.summarize([dict(latencies_us=list(range(1, 100)), elapsed_us=99, cpu_usec=1,
                                       object_requests=1, object_bytes=1)], 300)
        self.assertEqual((fewer["p95_us"], fewer["p99_us"]), (None, None))  # 99 < 100
        self.assertEqual(result["cpu_us_per_query"], 100)
        self.assertEqual(result["object_bytes_per_query"], 20)
        self.assertEqual(result["object_requests_per_query"], 1.25)
        self.assertEqual(result["queries_per_second"], 5000)

    def test_wrong_answer_invalidates_measurement(self):
        with self.assertRaisesRegex(ValueError, "wrong answer"):
            matrix.verify_answer("full", [(12, 66, 1)], 12)
        matrix.verify_answer("full", [(12, 66, 3)], 12)
        matrix.verify_answer("limit", [(3, "g1")], 36)
        for bad in ([], [(0, "g0"), (1, "g0")], [(36, "g0")], [(3, "g0")]):
            with self.assertRaisesRegex(ValueError, "wrong answer"):
                matrix.verify_answer("limit", bad, 36)

    def test_incomplete_or_unverified_cells_are_rejected(self):
        data = dict(revocation_checked=True, waves={
            name: [dict(latencies_us=[1, 3])] for name in ("cold", "warm", "reconnect", "limit")})
        matrix.validate_cell(data, 2, 1)
        for count, waves in ((1, 1), (2, 3)):
            with self.assertRaises(ValueError):
                matrix.validate_cell(data, count, waves)
        with self.assertRaises(ValueError):
            matrix.validate_cell(dict(data, revocation_checked=False), 2, 1)
        del data["waves"]["limit"]
        with self.assertRaises(ValueError):
            matrix.validate_cell(data, 2, 1)

    def test_limits_must_be_effective(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, value in (("cpu.max", "400000 100000"), ("memory.max", "1073741824"),
                                ("memory.swap.max", "0")):
                (root / name).write_text(value)
            matrix.verify_limits(root, 4, 1024)
            for name in ("cpu.max", "memory.max", "memory.swap.max"):
                with self.subTest(name=name):
                    original = (root / name).read_text()
                    (root / name).write_text("max")
                    with self.assertRaisesRegex(ValueError, "limits"):
                        matrix.verify_limits(root, 4, 1024)
                    (root / name).write_text(original)

    @unittest.skipUnless(os.getenv("LH_MEMORY_BUDGET_PG"), "requires installed PostgreSQL")
    def test_live_pair(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "run"
            command = [sys.executable, str(Path(__file__).with_name("matrix.py")),
                       "--pg", os.environ["LH_MEMORY_BUDGET_PG"], "--output", str(output),
                       "--clients", "1", "--repetitions", "1", "--warm-waves", "1"]
            # Inherited client overrides must not change either arm.
            env = dict(os.environ, PGOPTIONS="-c lakehouse.instance_cache=off")
            result = subprocess.run(command, timeout=120, capture_output=True, text=True, env=env)
            self.assertEqual(result.returncode, 0, result.stderr)
            report = json.loads((output / "summary.json").read_text())
            self.assertEqual(len(report["cells"]), 2)
            for cell in report["cells"]:
                self.assertEqual(set(cell["phases"]), {"cold", "warm", "reconnect", "limit"})
                self.assertTrue(cell["revocation_checked"])
                self.assertGreater(cell["peak_bytes"], 0)
                self.assertGreater(cell["phases"]["cold"]["object_bytes_per_query"],
                                   cell["phases"]["warm"]["object_bytes_per_query"])
            self.assertNotEqual(subprocess.run(command, capture_output=True).returncode, 0)

    @unittest.skipUnless(os.getenv("LH_MEMORY_BUDGET_PG"), "requires installed PostgreSQL")
    def test_late_failure_preserves_partial_evidence_without_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            output = root / "failed"
            # Redirect just the child workload to inject a late control failure.
            here = Path(__file__).resolve().parent
            (root / "matrix.py").write_bytes((here / "matrix.py").read_bytes())
            (root / "run.py").symlink_to(here / "run.py")
            (root / "workload.py").write_text(f"""
import sys
from pathlib import Path
sys.path.insert(0, {str(here)!r})
import workload

def fail(*args):
    raise ValueError("injected late failure")

workload.check_revocation = fail
workload.main(Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4])
""")
            result = subprocess.run(
                [sys.executable, str(root / "matrix.py"), "--pg", os.environ["LH_MEMORY_BUDGET_PG"],
                 "--output", str(output), "--clients", "1", "--warm-waves", "1"],
                env=dict(os.environ, PYTHONPATH=str(here.parent)), timeout=120, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("injected late failure", result.stderr)
            self.assertFalse((output / "summary.json").exists())
            records = [json.loads(line) for line in (output / "1-1-baseline.stdout").read_text().splitlines()]
            self.assertEqual([r["phase"] for r in records if "wave" in r],
                             ["cold", "warm", "reconnect", "limit"])
            self.assertTrue(any("warm_cache" in r for r in records))
            self.assertTrue(any("corpus_sha256" in r for r in records))
            launch = json.loads((output / "launches.jsonl").read_text())
            self.assertGreater(launch["launch_seconds"], 0)
            self.assertNotEqual(launch["returncode"], 0)
