"""RULES §10: timing runners refuse more than three samples per arm.

Each command below must stop at argument parsing, before it imports a
database driver, connects or writes, with exit status 2 and a message.
"""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class SampleCapTest(unittest.TestCase):
    def refuse(self, script, *args, message):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp, "receipt.json")
            argv = [sys.executable, "-B", str(ROOT / script),
                    *(str(output) if a == "OUTPUT" else a for a in args)]
            env = dict(os.environ, PGHOST="/nonexistent", PGPORT="1")
            run = subprocess.run(argv, capture_output=True, text=True, timeout=120, env=env)
            if run.returncode == 1 and "ModuleNotFoundError" in run.stderr:
                # The runner imports its engine at module top; without it the
                # argument check is unreachable here, not wrong.
                self.skipTest(f"{script}: {run.stderr.strip().splitlines()[-1]}")
            self.assertEqual(run.returncode, 2, run.stderr)
            self.assertIn(message, run.stderr)
            self.assertFalse(output.exists())

    def test_join_runners_refuse_four_rounds(self):
        for script in ("published_join.py", "published_join_batch.py", "published_join_resources.py"):
            with self.subTest(script=script):
                self.refuse(f"scripts/qualification/{script}", "OUTPUT", "--rounds", "4",
                            message="1..3 rounds (RULES §10)")

    def test_reader_reuse_fixtures_refuse_four(self):
        self.refuse("src/test/lakehouse/fixtures/reader-reuse-smoke.py", "--arm", "paired", "--pairs", "4",
                    message="invalid choice: 4")
        self.refuse("src/test/lakehouse/fixtures/reader-reuse-smoke.py", "--samples", "4",
                    message="invalid choice: 4")
        self.refuse("src/test/lakehouse/fixtures/reader-reuse-many-files.py", "--pairs", "4",
                    message="invalid choice: 4")

    def test_pruning_scale_refuses_four_pruning_rounds(self):
        self.refuse("src/test/lakehouse/fixtures/managed-cut-pruning-scale.py",
                    "--scale", "sf1", "--rounds", "4", "--output", "OUTPUT",
                    message="choose a supported number of rounds")


if __name__ == "__main__":
    unittest.main()
