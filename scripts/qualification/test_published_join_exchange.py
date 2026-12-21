import struct
from dataclasses import replace
from hashlib import sha256
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless

if find_spec("duckdb") and find_spec("pyarrow"):
    import published_join as join
    import published_join_exchange as ex


def frame(request, records):
    payload = b"FJS1" + b"".join(
        struct.pack(">qqq", k, n, v) + s.to_bytes(16, "big", signed=True) for k, n, v, s in records
    )
    body = b"FJR1" + sha256(request).digest() + struct.pack(">I", len(payload)) + payload
    return body + sha256(body).digest()


@skipUnless(find_spec("duckdb") and find_spec("pyarrow"), "needs optional qualification deps")
class ExchangeTests(TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        f = join.write(Path(folder.name), "x", [(1, 3), (None, 2), (2, None)])
        self.case = join.Case("delete", (f,), (1, 1, None, 2), 1, (3, 2, 6))
        self.records = [(1, 1, 1, 3), (2, 1, 0, 0)]
        self.req = ex.request(b"a" * 32, 0, f, 3)
        self.good = frame(self.req, self.records)

    def test_corrupt_replayed_and_impossible_replies(self):
        self.assertEqual(list(ex.records(self.req, self.good)), self.records)
        for invalid in [
            self.good[:-1],
            self.good + b"x",
            b"x" + self.good[1:],
            frame(self.req, self.records[::-1]),
            frame(self.req, self.records[:1] * 2),
            frame(self.req, [(7, 4, 1, 2)]),
            frame(self.req, [(7, 2, 3, 2)]),
            frame(self.req, [(7, 2, 0, 1)]),
            frame(self.req, [(7, 1, 1, 2**63)]),
        ]:
            with self.assertRaises(ValueError):
                list(ex.records(self.req, invalid))
        with self.assertRaises(ValueError):
            list(ex.records(ex.request(b"b" * 32, 0, self.case.files[0], 3), self.good))

    def test_credits_and_recheck_scratch(self):
        self.assertFalse(issubclass(ex.FrameCapacity, ex.Refused))
        for resident, scratch in [(len(self.good), 0), (0, len(self.good))]:
            with ex.Frames(resident, scratch) as store:
                with self.assertRaises(ValueError):
                    store.fold((self.req,), self.case.keys)
                store.put(self.req, self.good)
                with self.assertRaises(ValueError):
                    store.put(self.req, self.good)
                self.assertEqual(store.fold((self.req,), self.case.keys), self.case.expected)
                self.assertEqual(store.written, scratch)
                self.assertEqual(store.read, scratch)
                if scratch:
                    store.file.seek(0)
                    store.file.write(b"x")
                    with self.assertRaises(ValueError):
                        store.fold((self.req,), self.case.keys)
        with ex.Frames(0, len(self.good) - 1) as store, self.assertRaises(ex.FrameCapacity):
            store.put(self.req, self.good)

    def test_no_launch_on_refusal_and_failures_release(self):
        budget = ex.Budget(1, 0, 0, 1)
        with self.assertRaises(ex.Refused), ex.admitted(budget, "serial", 0, 0):
            self.fail()
        with self.assertRaises(ValueError):
            ex.request(bytes(32), 0, replace(self.case.files[0], deleted=3), 1)
        with self.assertRaises(ValueError):
            ex.request(bytes(32), 0, self.case.files[0], 0)

    def test_deadline_and_excess_output(self):
        for script, error in [
            ("exec sleep 5", TimeoutError),
            ("exec head -c 999 /dev/zero", ValueError),
            ("exit 1", RuntimeError),
        ]:
            path = self.case.files[0].path.with_suffix(".sh")
            path.write_text("#!/bin/sh\ncat >/dev/null\n" + script + "\n")
            path.chmod(0o700)
            with self.assertRaises(error):
                ex.transfer(path, self.case.files[0], self.req, timeout=0.2)

    def test_admission_covers_linux_child_high_water(self):
        budget = ex.Budget(896 * ex.MIB, 0, 0, 1)
        with ex.admitted(budget, "weighted", 0, 0):
            self.assertEqual(budget.usage(), (896 * ex.MIB, 0, 1))
        with self.assertRaises(ex.Refused), ex.admitted(budget, "weighted", 1, 0):
            self.fail()

    def test_cancel_drains_blocked_worker(self):
        from threading import Event

        cancel = Event()
        path = self.case.files[0].path.with_suffix(".sh")
        path.write_text("#!/bin/sh\nexec sleep 5\n")
        path.chmod(0o700)
        with self.assertRaises(ex.CancelledError):
            ex.transfer(
                path,
                self.case.files[0],
                self.req,
                timeout=0.3,
                started=lambda child: cancel.set(),
                cancel=cancel,
            )

    def test_allocate_before_launch(self):
        from unittest.mock import patch

        with (
            patch.object(ex, "Popen") as launch,
            patch.object(ex, "bytearray", side_effect=MemoryError, create=True),
            self.assertRaises(MemoryError),
        ):
            ex.transfer("worker", self.case.files[0], self.req)
        launch.assert_not_called()

    def test_unconfirmed_scratch_cleanup_retains_credits(self):
        for failure in (MemoryError, KeyboardInterrupt):
            budget = ex.Budget(1024 * ex.MIB, 0, 4096, 1)
            with (
                self.assertRaises(ex.ScratchCleanupFailure),
                ex.admitted(budget, "serial", 0, 4096),
                ex.Frames(0, 4096) as store,
            ):
                store.put(self.req, self.good)
                close = store._scratch_files.close
                self.addCleanup(close)
                store._scratch_files.close = lambda error=failure: self._raise(error)
            self.assertEqual(budget.usage(), (0, 4096, 0))

    @staticmethod
    def _raise(error):
        raise error

    def test_short_write_is_metered(self):
        from unittest.mock import Mock

        with ex.Frames(0, 4096) as store:
            store.file = Mock()
            store.file.write.return_value = 11
            with self.assertRaises(OSError):
                store.put(self.req, self.good)
            self.assertEqual(store.written, 11)

    def test_partial_lane_launch_does_not_start_a_child(self):
        from threading import Thread
        from unittest.mock import Mock, patch

        launched = []
        launch = Thread.start

        def race(thread):
            if launched:
                raise RuntimeError("second lane unavailable")
            launched.append(thread)
            launch(thread)

        budget = ex.Budget(1024 * ex.MIB, 0, 4096, 1)
        transport = Mock()
        with (
            self.assertRaisesRegex(RuntimeError, "second lane"),
            ex.admitted(budget, "weighted", 0, 4096),
            patch.object(Thread, "start", race),
        ):
            ex.exchange(
                self.case, b"a" * 32, "weighted", "worker", 0, 4096, {}, transport=transport
            )
        self.assertEqual(budget.usage(), (0, 0, 0))
        transport.assert_not_called()

    def test_uncertain_drain_retains_all_credits(self):
        def fail(*args, **kwargs):
            raise ex.WorkerDrainFailure

        budget = ex.Budget(1024 * ex.MIB, 0, 4096, 1)
        with self.assertRaises(ex.WorkerDrainFailure), ex.admitted(budget, "weighted", 0, 4096):
            ex.exchange(self.case, b"a" * 32, "weighted", "worker", 0, 4096, {}, transport=fail)
        self.assertEqual(budget.usage(), (896 * ex.MIB, 4096, 1))

    def test_cancellation_after_stdout_eof(self):
        from threading import Event, Timer

        cancel = Event()
        path = self.case.files[0].path.with_suffix(".sh")
        path.write_text("#!/bin/sh\nexec 1>&-\nexec sleep 5\n")
        path.chmod(0o700)
        timer = Timer(0.1, cancel.set)
        self.addCleanup(timer.cancel)
        with self.assertRaises(ex.CancelledError):
            ex.transfer(
                path,
                self.case.files[0],
                self.req,
                timeout=0.6,
                started=lambda child: timer.start(),
                cancel=cancel,
            )

    def test_interrupted_lane_start_cannot_launch_work(self):
        from threading import Event, Thread
        from unittest.mock import patch

        started = Event()
        launch = Thread.start

        def interrupt(thread):
            launch(thread)
            started.wait(0.1)
            raise KeyboardInterrupt

        def transport(*args, **kwargs):
            started.set()
            return self.good

        with self.assertRaises(KeyboardInterrupt), patch.object(Thread, "start", interrupt):
            ex.exchange(
                self.case, b"a" * 32, "weighted", "worker", 0, 4096, {}, transport=transport
            )
        self.assertFalse(started.is_set())

    def test_uncertain_launch_and_failing_meter_cannot_release_credits(self):
        from unittest.mock import patch

        class FailingMeter(dict):
            def update(self, **values):
                if "spill_read" in values:
                    raise MemoryError
                super().update(**values)

        for metrics in ({}, FailingMeter()):
            budget = ex.Budget(1024 * ex.MIB, 0, 4096, 1)
            with (
                self.subTest(meter=type(metrics)),
                self.assertRaises(ex.WorkerDrainFailure),
                ex.admitted(budget, "serial", 0, 4096),
                patch.object(ex, "Popen", side_effect=MemoryError),
            ):
                ex.exchange(self.case, b"a" * 32, "serial", "worker", 0, 4096, metrics)
            self.assertEqual(budget.usage(), (640 * ex.MIB, 4096, 1))
