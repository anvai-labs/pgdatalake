"""Trusted local process-lifetime experiment on Linux."""
from concurrent.futures import CancelledError, ThreadPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from contextlib import contextmanager
from functools import partial
from importlib.util import find_spec
import json
import os
from pathlib import Path
import sys
from time import monotonic, sleep
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Thread
import unittest
from unittest.mock import patch

available = sys.platform == "linux" and find_spec("duckdb") and find_spec("pyarrow")
if available:
    import published_join as join
    import published_join_admission as host
    import published_join_batch as batch
    import published_join_resources as resources
    from test_published_join_loss import lose_writer


def lose_second(parent, index, case, mode, root):
    if index == 1:
        lose_writer(parent, [case], "files", mode, False, 256, scratch_root=root)
    return batch.execute(index, case, mode, root)


def exit_after_reply(parent, code, index, case, mode, root):
    if parent == os.getpid():
        raise AssertionError("expected an isolated child")
    record = batch.execute(index, case, mode, root)

    def exit_on_signal():
        marker = case.files[0].path.parent / "exit"
        while not marker.exists():
            sleep(0.005)
        os._exit(code)

    if index == 0:
        Thread(target=exit_on_signal, daemon=True).start()
    return record


@unittest.skipUnless(available, "needs Linux, DuckDB and PyArrow")
class Batch(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cases = tuple(join.fixture(self.root, "repeated", 3))
        self.work = self.cases[2:4]
        self.pin = batch.fingerprint()
        self.budget = host.Budget(448 * host.MIB, 64 * host.MIB, 256 * host.MIB, 1)
        self.cancel = Event()

    def submit(self, *, work=None, reuse=True, grant=None, pin=None):
        work = self.work if work is None else work
        return batch.run(self.budget, work, "weighted", reuse, pin or self.pin,
                         grant or (lambda request: request == work), self.cancel)

    def test_only_the_process_is_reused(self):
        for reuse in (True, False):
            result = self.submit(reuse=reuse)
            self.assertEqual(len(result["starts_ns"]), 1 if reuse else 2)
            records = result["records"]
            self.assertEqual([r["results"][0]["answer"] for r in records], [c.expected for c in self.work])
            for r in records:
                self.assertEqual(r["results"][0]["builds"], 8)
                self.assertTrue(all(o["parquet_bytes"] for o in r["owners"]))
            if reuse:
                self.assertEqual(records[0]["pid"], records[1]["pid"])
            self.assertEqual(self.budget.usage(), (0, 0, 0))

    def test_coordinator_overrun_stops_launch(self):
        with (patch.object(resources, "peak_rss", return_value=513 * host.MIB),
              patch.object(join, "fixture", return_value=self.cases),
              patch.object(batch, "run") as run):
            with self.assertRaisesRegex(ValueError, "coordinator"):
                batch.measure(self.root, 1)
            run.assert_not_called()

    def test_checks_before_dispatch(self):
        with patch.object(resources, "worker") as worker:
            for work in ((), list(self.work), self.work * 5, self.cases[-2:]):
                with self.subTest(work=len(work)), self.assertRaises(ValueError):
                    self.submit(work=work)
            with self.assertRaises(PermissionError):
                self.submit(grant=lambda _: 1)
            self.cancel.set()
            with self.assertRaises(CancelledError):
                self.submit()
            worker.assert_not_called()
        self.assertEqual(self.budget.usage(), (0, 0, 0))

    def test_wrong_worker_identity_and_drift(self):
        with self.assertRaises(PermissionError):
            self.submit(pin=bytes(32))
        self.work[0].files[0].path.write_bytes(b"wrong")
        with self.assertRaisesRegex(ValueError, "file drift"):
            self.submit()
        self.assertEqual(self.budget.usage(), (0, 0, 0))

    def test_cancellation_and_competing_admission(self):
        stop = Barrier(2, timeout=15)
        original = batch.checked

        def pause(*args):
            original(*args)
            stop.wait()
            stop.wait()

        with patch.object(batch, "checked", pause), ThreadPoolExecutor(1) as pool:
            pending = pool.submit(self.submit)
            stop.wait()
            try:
                self.assertEqual(self.budget.usage(), (384 * host.MIB, 256 * host.MIB, 1))
                with self.assertRaises(host.Refused):
                    self.submit()
                self.cancel.set()
            finally:
                stop.wait()
            with self.assertRaises(CancelledError):
                pending.result()
        self.assertEqual(self.budget.usage(), (0, 0, 0))
        self.cancel.clear()
        self.assertEqual(len(self.submit()["records"]), 2)

    def test_distinct_jobs_one_revoked_after_first_reply(self):
        # One budget, same files, different dimension bags, independent checks.
        self.budget = host.Budget(832 * host.MIB, 64 * host.MIB, 512 * host.MIB, 2)
        rendezvous = Barrier(2, timeout=15)
        revoked = Event()
        original = batch.checked
        left, right = self.cases[:2], self.work
        self.assertNotEqual(left[0].expected, right[0].expected)

        def pause(record, pid, index, case):
            original(record, pid, index, case)
            if index == 0:
                rendezvous.wait()
                revoked.set()
            elif case in left:
                self.fail("dispatched revoked assignment")

        with patch.object(batch, "checked", pause), ThreadPoolExecutor(2) as pool:
            denied = pool.submit(self.submit, work=left, grant=lambda req: req == left and not revoked.is_set())
            allowed = pool.submit(self.submit, work=right)
            with self.assertRaises(PermissionError):
                denied.result()
            self.assertEqual([r["results"][0]["answer"] for r in allowed.result()["records"]],
                             [c.expected for c in right])
        self.assertEqual(self.budget.usage(), (0, 0, 0))

    def test_cancel_during_last_grant_check(self):
        def grant(_):
            if self.budget.usage() == (0, 0, 0):
                self.cancel.set()
            return True

        with self.assertRaises(CancelledError):
            self.submit(grant=grant)
        self.assertEqual(self.budget.usage(), (0, 0, 0))

    def test_revoked_while_returning_reservation(self):
        granted = True
        original = self.budget.job

        @contextmanager
        def withdraw(*args):
            nonlocal granted
            with original(*args):
                yield
                granted = False

        with patch.object(self.budget, "job", withdraw), self.assertRaises(PermissionError):
            self.submit(grant=lambda _: granted)
        self.assertEqual(self.budget.usage(), (0, 0, 0))

    def test_detect_drift_before_retaining_answer(self):
        original = batch.checked

        def drift(*args):
            original(*args)
            self.work[0].files[0].path.write_bytes(b"changed")

        with patch.object(batch, "checked", drift), self.assertRaisesRegex(ValueError, "file drift"):
            self.submit(work=self.work[:1])

    def test_revocation_during_cleanup_blocks_return(self):
        granted = True
        original = resources.worker

        @contextmanager
        def revoke():
            nonlocal granted
            with original() as slot:
                yield slot
            granted = False

        with patch.object(resources, "worker", revoke), self.assertRaises(PermissionError):
            self.submit(grant=lambda _: granted)
        self.assertEqual(self.budget.usage(), (0, 0, 0))

    def test_loss_after_first_answer_reclaims_scratch(self):
        lose = partial(lose_second, os.getpid())
        with patch.object(batch, "execute", lose), self.assertRaises(BrokenProcessPool):
            self.submit()
        paths, size = json.loads((self.root / "lost.json").read_text())
        self.assertGreater(size, 0)
        self.assertEqual(len(set(paths)), 2)
        self.assertTrue(all(not Path(path).parent.exists() for path in paths))
        self.assertEqual(self.budget.usage(), (0, 0, 0))

    def test_worker_disappears_after_valid_reply(self):
        marker = self.root / "exit"
        original = batch.checked

        def interrupt(record, pid, index, case):
            original(record, pid, index, case)
            self.assertEqual(index, 0, "continued after losing the first worker")
            marker.touch()
            deadline = monotonic() + 5
            while Path(f"/proc/{pid}").exists():
                if monotonic() >= deadline:
                    self.fail("worker did not exit")
                sleep(0.01)

        for reuse, code in ((True, 0), (False, 42)):
            marker.unlink(missing_ok=True)
            stop = partial(exit_after_reply, os.getpid(), code)
            work = self.work[:1] if reuse else self.work
            with (self.subTest(reuse=reuse, code=code), patch.object(batch, "execute", stop),
                  patch.object(batch, "checked", interrupt), self.assertRaises(BrokenProcessPool)):
                self.submit(work=work, reuse=reuse)
            self.assertEqual(self.budget.usage(), (0, 0, 0))

    def test_incomplete_stale_and_overrun(self):
        case = self.work[0]
        record = dict(peak_rss_bytes=1, failed_phase=None, pid=2, index=0,
                      results=[dict(phase=case.phase, answer=case.expected)])
        count, valid, total = case.expected
        for changes in (dict(results=[]), dict(index=1), dict(index=False), dict(pid=1),
                        dict(peak_rss_bytes=True),
                        dict(results=[dict(phase=case.phase, answer=(count + 1, valid, total))]),
                        dict(results=[dict(phase=case.phase, answer=(float(count), valid, total))]),
                        dict(peak_rss_bytes=384 * host.MIB + 1), dict(failed_phase="capacity"),
                        dict(results=[dict(phase=case.phase, answer=(0, 0, None))])):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                batch.checked(dict(record, **changes), 2, 0, case)
