"""Untimed cancellation of a warm SF10 probe at the signed emulator relay."""

from concurrent.futures import ThreadPoolExecutor
from itertools import product
from threading import Event

from parquet_descriptor_emulator import (
    EmulatorCase,
    ObjectBridge,
    installed_fixture,
    start_readers,
)
from parquet_descriptor_probes import ProbeRecorder
from parquet_descriptor_workloads import WORKLOADS


class HeldProbe(ProbeRecorder):
    """Withhold one validated response from the backend, leaving the relay free."""

    armed = False

    def arm(self):
        self.clear()
        self.entered = Event()
        self.release = Event()
        self.finished = Event()
        self.armed = True

    def __call__(self, method, path, headers):
        reply = super().__call__(method, path, headers)
        # Only the victim is running until its first signed probe succeeds.
        if self.armed and self.probes == [path] and headers.get("Range") == "bytes=0-0":
            self.armed = False
            self.entered.set()
            self.released = self.release.wait(timeout=20)
            self.finished.set()
        return reply


class CancelTest(EmulatorCase):
    def test_cancel_warm_probe(self):
        for layout in WORKLOADS:
            with self.subTest(layout=layout), installed_fixture(layout) as setup:
                study, _, _, table, bindir, stack = setup
                relay = HeldProbe(ObjectBridge(table), table.objects)
                connect = start_readers(study, stack, bindir, table, relay)
                for mode, kb in product(study.SAME_MODES, (32768, 256)):
                    with (
                        self.subTest(mode=mode, kb=kb),
                        connect() as victim,
                        connect() as sibling,
                    ):
                        for conn in (victim, sibling):
                            study.configure_local(conn, mode)
                            conn.execute(f"SET lakehouse.cache_max_bytes_kb={kb}")
                        self.check_cancel(study, victim, sibling, table, relay, mode, kb)

    def check_cancel(self, study, victim, sibling, table, relay, mode, kb):
        files = len(table.paths)
        matches = files if mode != "off" and kb == 32768 else 0
        hits = matches if mode in ("footer", "full") else 0

        def warm(conn):
            before, _ = self.stats(conn)
            relay.clear()
            after, memory = self.scan(conn, table)
            relay.check(1)
            self.assertEqual(after["matches"] - before["matches"], matches)
            self.assertEqual(after["hits"] - before["hits"], hits)
            self.assertEqual(after["parsed"] - before["parsed"], files - hits)
            self.assertEqual(memory["charged"], memory["resident"])
            self.assertLessEqual(memory["charged"], kb * 1024 * 13 // 100)
            self.assertEqual(memory["charged"] > 0, mode != "off")
            if mode != "off" and kb == 256:
                self.assertGreater(after["evictions"], before["evictions"])
            return after, memory

        self.scan(victim, table)
        self.scan(sibling, table)
        baseline, retained = warm(victim)
        pid = victim.info.backend_pid
        self.assertNotEqual(pid, sibling.info.backend_pid)
        # A statement timeout also reports 57014. Keep the relay's bounded
        # wait and release it in finally, but require explicit cancellation.
        victim.execute("SET statement_timeout = 0")
        relay.arm()
        with ThreadPoolExecutor(max_workers=2) as pool:
            pending = pool.submit(victim.execute, table.query)
            try:
                self.assertTrue(relay.entered.wait(timeout=10), "missing conditional probe")
                self.assertEqual(len(relay.probes), 1)
                pool.submit(warm, sibling).result(timeout=10)
                self.assertFalse(pending.done())
                self.assertFalse(relay.finished.is_set())
                cancel = sibling.execute("SELECT pg_cancel_backend(%s)", (pid,))
                self.assertTrue(cancel.fetchone()[0])
                with self.assertRaises(study.psycopg.Error) as error:
                    pending.result(timeout=5)
                self.assertEqual(error.exception.sqlstate, "57014")
                relay.check(1)
            finally:
                relay.armed = False
                relay.release.set()
            self.assertTrue(relay.finished.wait(timeout=5))
            self.assertTrue(relay.released, "relay timed out before cancellation")

        self.assertEqual(victim.execute("SELECT pg_backend_pid()").fetchone()[0], pid)
        canceled, memory = self.stats(victim)
        self.assertEqual(memory, retained)
        self.assertEqual(canceled["opens"], baseline["opens"])
        warm(victim)
        relay.origin.check_complete()
        self.assertFalse(relay.origin.failures)
