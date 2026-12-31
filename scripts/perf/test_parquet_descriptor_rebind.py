"""Untimed SF10 checks for fresh execution bindings on warm Parquet opens."""

from collections import Counter
import os
import unittest


def stats(conn):
    report = conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]
    return report["parquet_metadata"]


@unittest.skipUnless(os.getenv("PARQUET_FORK_BIN") and os.getenv("SF10_ROOT"),
                     "needs installed fork and pinned SF10 inputs")
class DescriptorRebindTest(unittest.TestCase):
    def test_prepared_bounds(self):
        import parquet_descriptor_check as study

        for layout in ("sales_ship_date", "returns_disjunction"):
            with study.local_session(layout) as (host, query, expected, paths, probes):
                if layout == "sales_ship_date":
                    statement = """SELECT ws_order_number, ws_warehouse_sk, ws_warehouse_sk
                                   FROM events WHERE ws_ship_date_sk BETWEEN 2451927 AND 2451932
                                   AND ws_order_number BETWEEN $1 AND $2"""
                    projected = [(order, warehouse, warehouse) for order, warehouse, _, _ in expected]
                    self.assertIn((7993, None, None), projected)
                    low, high, gap = (1, 9999), (10000, 22000), 12
                else:
                    statement = """SELECT wr_order_number FROM events
                                   WHERE wr_order_number BETWEEN $1 AND $2"""
                    projected = expected
                    low, high, gap = (50000, 50511), (150000, 150511), 50002

                # Both ranges and the empty key are inside the original source oracle.
                self.assertLess(len(set(projected)), len(projected))
                for mode in study.SAME_MODES:
                    with self.subTest(layout=layout, mode=mode), study.psycopg.connect(
                            host=host, port=5432, user="postgres", dbname="postgres",
                            autocommit=True, options="") as conn:
                        study.configure_local(conn, mode)
                        self.assertEqual(Counter(conn.execute(query).fetchall()), Counter(expected))
                        conn.execute("SET plan_cache_mode=force_generic_plan")
                        conn.execute(f"PREPARE bounded(bigint, bigint) AS {statement}")

                        for lo, hi in (low, high, (gap, gap), low):
                            wanted = [row for row in projected if lo <= row[0] <= hi]
                            self.assertEqual(bool(wanted), lo != gap)
                            probes.clear()
                            before = stats(conn)
                            result = conn.execute(f"EXECUTE bounded({lo}, {hi})")
                            self.assertEqual([c.type_code for c in result.description],
                                             [study.BIGINT_OID] * len(projected[0]))
                            self.assertEqual(Counter(result.fetchall()), Counter(wanted), (lo, hi))
                            self.assertCountEqual(probes, paths)
                            after = stats(conn)
                            hits = len(paths) if mode in ("footer", "full") else 0
                            for key, count in (("opens", len(paths)), ("hits", hits),
                                               ("matches", len(paths) if mode != "off" else 0),
                                               ("parses", len(paths) - hits)):
                                self.assertEqual(after[key] - before[key], count, key)
