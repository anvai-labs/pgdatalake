"""Untimed SF10 checks for transaction-local descriptor modes with a suspended cursor."""

from collections import Counter
import os
import unittest


@unittest.skipUnless(os.getenv("PARQUET_FORK_BIN") and os.getenv("SF10_ROOT"),
                     "needs installed fork and pinned SF10 inputs")
class DescriptorTransitionTest(unittest.TestCase):
    def test_local_mode(self):
        from parquet_descriptor_summary import SAME_MODES

        self.run_transitions(tuple(zip(SAME_MODES, SAME_MODES[1:] + SAME_MODES[:1])))

    def test_savepoint(self):
        self.run_transitions((("full", "footer"),), savepoint=True)

    def run_transitions(self, transitions, *, savepoint=False):
        import parquet_descriptor_check as study

        for layout in study.WORKLOADS:
            with study.local_session(layout) as (host, query, expected, paths, probes):
                self.assertEqual(len(paths), 8)
                for mode, local in transitions:
                    with self.subTest(layout=layout, mode=mode, local=local), study.psycopg.connect(
                            host=host, port=5432, user="postgres", dbname="postgres",
                            autocommit=True, options="") as conn:
                        study.configure_local(conn, mode)
                        self.check_transition(conn, mode, local, query, expected, paths, probes, savepoint)

    def check_transition(self, conn, mode, local, query, expected, paths, probes, savepoint):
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
            # Keep this cursor's probes separate from the intervening scans.
            started = probes.copy()
            conn.execute("SELECT set_config('lakehouse.parquet_metadata_cache', %s, true)", (local,))
            rewarm(local, pinned)
            if savepoint:
                # Leave about 1 KiB above the retired pin. Full mode can
                # still look for footers, but no section can fit.
                original = conn.execute("SHOW lakehouse.cache_max_bytes_kb").fetchone()
                block_kb = ((pinned + 1024) * 100 + 13 * 1024 - 1) // (13 * 1024)
                cap = block_kb * 1024 * 13 // 100
                self.assertTrue(cap > 2048 and 0 < cap - pinned < 2048)
                conn.execute("SAVEPOINT pressure")
                conn.execute(f"SET LOCAL lakehouse.cache_max_bytes_kb={block_kb}")
                conn.execute("SET LOCAL lakehouse.parquet_metadata_cache=full")
                self.assertEqual(conn.execute("SHOW lakehouse.parquet_metadata_cache").fetchone()[0], "full")
                _, before = stats()
                probes.clear()
                result = conn.execute(query)
                check_rows(result, result.fetchall())
                self.assertCountEqual(probes, paths)
                memory, after = stats()
                self.assertEqual(memory, dict(entries=0, resident=0, pinned=pinned, charged=pinned))
                self.assertEqual(after["admissions"], before["admissions"])
                for key in ("opens", "parsed", "lookup_locks"):
                    self.assertEqual(after[key] - before[key], len(paths), key)
                conn.execute("ROLLBACK TO SAVEPOINT pressure")
                self.assertEqual(conn.execute("SHOW lakehouse.cache_max_bytes_kb").fetchone(), original)
                rewarm(local, pinned)
            probes.clear()
            check_rows(held, [first, *held.fetchall()])
            self.assertCountEqual(started + probes, paths)

        # Commit restores the session setting and retires the temporary directory.
        rewarm(mode, 0)
