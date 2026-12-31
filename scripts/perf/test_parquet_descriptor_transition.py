"""Untimed SF10 checks for transaction-local descriptor modes with a suspended cursor."""

from collections import Counter
import os
import unittest


@unittest.skipUnless(os.getenv("PARQUET_FORK_BIN") and os.getenv("SF10_ROOT"),
                     "needs installed fork and pinned SF10 inputs")
class DescriptorTransitionTest(unittest.TestCase):
    def test_local_mode(self):
        import parquet_descriptor_check as study

        modes = study.SAME_MODES
        for layout in study.WORKLOADS:
            with study.local_session(layout) as (host, query, expected, paths, probes):
                self.assertEqual(len(paths), 8)
                for mode, local in zip(modes, modes[1:] + modes[:1]):
                    with self.subTest(layout=layout, mode=mode, local=local), study.psycopg.connect(
                            host=host, port=5432, user="postgres", dbname="postgres",
                            autocommit=True, options="") as conn:
                        study.configure_local(conn, mode)
                        self.check_transition(conn, mode, local, query, expected, paths, probes)

    def check_transition(self, conn, mode, local, query, expected, paths, probes):
        from parquet_descriptor_check import BIGINT_OID

        def stats():
            report = conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]
            return report["parquet_retention"], report["parquet_metadata"]

        def check_rows(cursor, rows):
            self.assertEqual([c.type_code for c in cursor.description], [BIGINT_OID] * len(expected[0]))
            self.assertEqual(Counter(rows), Counter(expected))

        def rewarm(setting, retired):
            self.assertEqual(conn.execute("SHOW lakehouse.parquet_metadata_cache").fetchone()[0], setting)
            memory, before = stats()
            self.assertEqual(memory, dict(entries=0, resident=0, pinned=retired, charged=retired))
            for warm in (False, True):
                probes.clear()
                result = conn.execute(query)
                check_rows(result, result.fetchall())
                self.assertCountEqual(probes, paths)
                memory, after = stats()
                self.assertEqual(memory["pinned"], retired)
                self.assertEqual(memory["charged"], memory["resident"] + retired)
                self.assertEqual(memory["entries"] > 0, setting != "off")
                matches = len(paths) if warm and setting != "off" else 0
                hits = matches if setting in ("footer", "full") else 0
                for key, count in (("opens", len(paths)), ("matches", matches), ("hits", hits),
                                   ("parsed", len(paths) - hits)):
                    self.assertEqual(after[key] - before[key], count, key)
                for key in ("column_hits", "offset_hits"):
                    self.assertEqual(after[key] > before[key], warm and setting == "full", key)
                before = after

        result = conn.execute(query)
        check_rows(result, result.fetchall())
        probes.clear()
        with conn.transaction(), conn.cursor(name="held") as held:
            held.execute(query)
            first = held.fetchone()
            pinned = stats()[0]["pinned"]
            self.assertEqual(pinned > 0, mode in ("footer", "full"))
            # Keep this cursor's probes separate from the two intervening scans.
            started = probes.copy()
            conn.execute("SELECT set_config('lakehouse.parquet_metadata_cache', %s, true)", (local,))
            rewarm(local, pinned)
            probes.clear()
            check_rows(held, [first, *held.fetchall()])
            self.assertCountEqual(started + probes, paths)

        # Commit restores the session setting and retires the temporary directory.
        rewarm(mode, 0)
