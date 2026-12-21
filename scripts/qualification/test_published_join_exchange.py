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
        with ex.Frames(0, len(self.good) - 1) as store, self.assertRaises(ex.Refused):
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
