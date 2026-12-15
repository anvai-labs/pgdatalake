"""Interrupt a private join engine during real spill on Linux."""
from concurrent.futures.process import BrokenProcessPool
from contextlib import contextmanager
from functools import partial
from importlib.util import find_spec
import json
import os
from pathlib import Path
import signal
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

available = sys.platform == "linux" and find_spec("duckdb") and find_spec("pyarrow")
if available:
    import published_join as join
    import published_join_admission as host
    import published_join_resources as resources


def lose_writer(parent, cases, *args, **kwargs):
    if os.getpid() == parent:
        raise AssertionError("expected an isolated child")
    paths = []

    # Leave live buffers and actual spill files. No Python or DuckDB teardown.
    @contextmanager
    def observe(db, scratch, *, logs):
        paths.append(str(scratch))
        yield
        db.execute("SET memory_limit='24MiB'")
        db.execute("CREATE TEMP TABLE spill AS SELECT i, hash(i) h FROM range(2000000) r(i)")
        size = sum(f.stat().st_size for f in scratch.iterdir() if f.is_file())
        if size <= 0:
            raise AssertionError("missing spill")
        witness = cases[0].files[0].path.parent / "lost.json"
        with witness.open("x") as out:
            json.dump([paths, size], out)
        os.kill(os.getpid(), signal.SIGKILL)

    with patch.object(resources, "observe", observe):
        resources.attempt(cases[:1], *args, **kwargs)


@unittest.skipUnless(available, "needs Linux, DuckDB and PyArrow")
class Loss(unittest.TestCase):
    def test_reap_and_clean_before_releasing_scratch(self):
        for shared in (False, True):
            with self.subTest(shared=shared), TemporaryDirectory() as tmp:
                self.check_worker_loss(tmp, shared)

    def check_worker_loss(self, tmp, shared):
        root = Path(tmp)
        cases = join.fixture(root, "unique", 2)
        disk = 256 * host.MIB
        memory = 384 * host.MIB
        budget = host.Budget(memory, 0, disk, 1)
        with budget.job(memory, disk):
            worker = partial(lose_writer, os.getpid())
            with patch.dict(os.environ, TMPDIR=tmp), patch.object(resources, "attempt", worker):
                with self.assertRaises(BrokenProcessPool):
                    resources.cycle(cases, "files", "weighted", shared, 256)
            paths, size = json.loads((root / "lost.json").read_text())
            self.assertGreater(size, 0)
            self.assertEqual(len(set(paths)), 1 if shared else 2)
            for path in paths:
                self.assertFalse(Path(path).exists(), f"{size} spill bytes left behind")
                self.assertFalse(Path(path).parent.exists(), "attempt root leaked")
            self.assertEqual(budget.usage(), (memory, disk, 1))
        self.assertEqual(budget.usage(), (0, 0, 0))
        with budget.job(memory, disk):
            fresh, = resources.cycle(cases, "ordinary", "weighted", shared, 256, peak_limit=memory)
            self.assertEqual([r["answer"] for r in fresh["results"]], [c.expected for c in cases])

    def test_cleanup_failure_keeps_only_the_lost_scratch_credit(self):
        budget = host.Budget(10, 0, 20, 1)
        with patch.object(resources, "ProcessPoolExecutor"), patch.object(
                resources, "TemporaryDirectory") as temp:
            temp.return_value.cleanup.side_effect = OSError("busy")
            with self.assertRaisesRegex(RuntimeError, "scratch cleanup failed"), budget.job(10, 20):
                resources.isolated()
        self.assertEqual(budget.usage(), (0, 20, 0))
        with self.assertRaises(host.Refused), budget.job(10, 1):
            self.fail("reused quarantined disk")
        with budget.job(10, 0):
            self.assertEqual(budget.usage(), (10, 20, 1))
