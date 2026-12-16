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
        self.assertEqual(result["p99_us"], 500)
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
