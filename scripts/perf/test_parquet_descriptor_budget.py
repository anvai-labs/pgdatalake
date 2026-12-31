"""Untimed local SF10 checks of ordinary PostgreSQL opens under the tracked budget."""

from collections import Counter
import os
from time import monotonic, sleep
import unittest

from parquet_descriptor_workloads import WORKLOADS


@unittest.skipUnless(os.getenv("PARQUET_FORK_BIN") and os.getenv("SF10_ROOT"),
                     "needs installed fork and pinned SF10 inputs")
class DescriptorBudgetTest(unittest.TestCase):
    def test_tracked_opens(self):
        import parquet_descriptor_check as study

        for layout in WORKLOADS:
            reads = []
            with study.local_session(layout, memory_budget=True, reads=reads) as fixture:
                host, query, expected, paths, probes = fixture
                for mode in study.SAME_MODES:
                    with self.subTest(layout=layout, mode=mode), study.psycopg.connect(
                            host=host, port=5432, user="postgres", dbname="postgres",
                            autocommit=True, options="") as conn:
                        study.configure_local(conn, mode)
                        self.assertEqual(conn.execute("SHOW lakehouse.memory_budget").fetchone()[0], "on")
                        self.assertEqual(conn.execute("SHOW lakehouse.parquet_metadata_cache").fetchone()[0], mode)
                        self.assertEqual(conn.execute("SHOW lakehouse.read_profile").fetchone()[0], "on")
                        self.check_opens(conn, query, expected, paths, probes, reads)

    def check_opens(self, conn, query, expected, paths, probes, reads):
        from parquet_descriptor_check import BIGINT_OID
        from psycopg.errors import ConfigurationLimitExceeded

        def stats():
            return conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]

        def scan():
            reads.clear()
            probes.clear()
            with conn.transaction(), conn.cursor(name="held") as held:
                held.execute(query)
                self.assertEqual([field.type_code for field in held.description], [BIGINT_OID] * len(expected[0]))
                first = held.fetchone()
                ledger = stats()["owner"]["memory"]
                self.assertEqual(ledger["total_bytes"], 64 << 20)
                self.assertGreater(ledger["execution_bytes"], 0)
                self.assertIn(conn.info.backend_pid, [h["pid"] for h in ledger["holders"]])
                self.assertLessEqual(ledger["execution_bytes"] + ledger["retention_bytes"],
                                     ledger["total_bytes"])
                self.assertEqual(ledger["debt_bytes"], 0)
                self.assertEqual(Counter([first, *held.fetchall()]), Counter(expected))
            report = stats()
            self.assertEqual(report["owner"]["memory"]["execution_bytes"], 0)
            # Budgeted opens use the generic Arrow builder, outside the
            # declared-length descriptor instrumentation in every mode.
            for key in ("opens", "identities", "admissions", "matches", "hits"):
                self.assertEqual(report["parquet_metadata"][key], 0, key)
            self.assertEqual(report["parquet_retention"]["charged"], 0)
            self.assertEqual({status for _, _, status in reads}, {206})
            self.assertEqual({path for path, conditional, _ in reads if conditional}, paths)

        def reload_limit(kb):
            conn.execute(f"ALTER SYSTEM SET lakehouse.memory_total_kb = {kb}")
            self.assertTrue(conn.execute("SELECT pg_reload_conf()").fetchone()[0])
            deadline = monotonic() + 10
            while monotonic() < deadline:
                ledger = stats()["owner"]["memory"]
                if ledger["total_bytes"] == kb * 1024:
                    return ledger
                sleep(0.02)
            self.fail(f"owner did not apply {kb} kB")

        # Range boundaries can vary. Each cold open establishes a validator
        # and each warm open must still pass the conditional body probe.
        scan()
        self.assertCountEqual([path for path, conditional, _ in reads if not conditional], paths)
        scan()
        self.assertCountEqual(probes, paths)

        before = reload_limit(0)
        reads.clear()
        try:
            with self.assertRaises(ConfigurationLimitExceeded):
                conn.execute(query)
            self.assertFalse(reads)
            self.assertGreater(stats()["owner"]["memory"]["refused"], before["refused"])
        finally:
            reload_limit(64 * 1024)
        scan()
        # Release private ranges before disconnecting. Otherwise the owner
        # may need to reconcile the exited backend before the next mode.
        conn.execute("SET lakehouse.range_cache_memory_kb=0; SET lakehouse.cache_max_bytes_kb=0")
