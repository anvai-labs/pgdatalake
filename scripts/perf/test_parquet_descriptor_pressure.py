"""Untimed local SF10 checks. Set PARQUET_FORK_BIN and SF10_ROOT to run."""

from collections import Counter
import csv
import os
from pathlib import Path
import unittest

from parquet_descriptor_workloads import ROW_COUNTS, WORKLOADS


class ResizeReceiptTest(unittest.TestCase):
    def test_constrained_scan_pairs(self):
        from parquet_descriptor_summary import SAME_MODES

        path = Path(__file__).with_name("parquet_descriptor_resize_20261231.csv")
        with path.open() as source:
            rows = list(csv.DictReader(source))
        self.assertEqual(len(rows), 16)
        labels = ["before", "after"]
        builds = {label: {r["fingerprint"] for r in rows if r["build"] == label} for label in labels}
        self.assertEqual([len(ids) for ids in builds.values()], [1, 1])
        self.assertNotEqual(builds["before"], builds["after"])
        changed = ("identities", "lookup_locks", "sizing_attempts", "offset_locations_copied")
        for layout in WORKLOADS:
            for mode in SAME_MODES:
                before, after = [r.copy() for r in rows if r["layout"] == layout and r["mode"] == mode]
                for row, label in zip((before, after), labels):
                    self.assertEqual(row.pop("build"), label)
                    self.assertRegex(row.pop("fingerprint"), r"^[0-9a-f]{64}$")
                    self.assertEqual(int(row["rows"]), ROW_COUNTS[layout])
                    self.assertEqual([int(row[k]) for k in ("block_kb", "opens", "parsed",
                                     "parquet_probes", "storage_gets", "storage_bytes",
                                     "hits", "charged", "input_copy_bytes")],
                                     [8, 8, 8, 8, 10, 10, 0, 0, 0])
                earlier = (56, 613) if layout == "sales_ship_date" else (40, 256)
                n, locations = earlier if mode == "full" else (8 if mode != "off" else 0, 0)
                self.assertEqual([int(before.pop(k)) for k in changed],
                                 [8 if mode != "off" else 0, n, n, locations])
                self.assertEqual([int(after.pop(k)) for k in changed], [0] * len(changed))
                self.assertEqual(before, after)


@unittest.skipUnless(os.getenv("PARQUET_FORK_BIN") and os.getenv("SF10_ROOT"),
                     "needs installed fork and pinned SF10 inputs")
class DescriptorPressureTest(unittest.TestCase):
    def test_live_resize(self):
        import parquet_descriptor_check as study

        for layout in WORKLOADS:
            with study.local_session(layout) as (host, query, expected, paths, probes):
                for mode in study.SAME_MODES:
                    with self.subTest(layout=layout, mode=mode), study.psycopg.connect(
                            host=host, port=5432, user="postgres", dbname="postgres",
                            autocommit=True, options="") as conn:
                        self.check_session(study, conn, mode, query, expected, paths, probes)

    def check_session(self, study, conn, mode, query, expected, paths, probes):
        study.configure_local(conn, mode)

        def stats():
            report = conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]
            return report["parquet_retention"], report["parquet_metadata"]

        def scan():
            probes.clear()
            rows = conn.execute(query).fetchall()
            self.assertEqual(Counter(rows), Counter(expected))
            return stats()

        serving = mode in ("footer", "full")
        scan()
        probes.clear()
        with conn.transaction(), conn.cursor(name="held") as held:
            held.execute(query)
            first = held.fetchone()
            active, _ = stats()
            self.assertEqual(active["pinned"] > 0, serving)
            # A positive block budget keeps validation and ordinary caching
            # active, but its 13% directory cannot fit even the fixed charge.
            conn.execute("SET lakehouse.cache_max_bytes_kb=8")
            retired, _ = stats()
            self.assertEqual(retired["entries"], 0)
            self.assertEqual(retired["charged"], active["pinned"])
            self.assertEqual(Counter([first, *held.fetchall()]), Counter(expected))

        self.assertCountEqual(probes, paths)
        memory, before = stats()
        self.assertEqual(memory["charged"], 0)
        memory, after = scan()
        self.assertCountEqual(probes, paths)
        self.assertEqual(memory["charged"], 0)
        self.assertEqual(after["parsed"] - before["parsed"], 8)
        for counter in ("identities", "lookup_locks", "sizing_attempts", "input_copy_bytes",
                        "offset_locations_copied"):
            self.assertEqual(after[counter], before[counter], counter)
        conn.execute("SET lakehouse.cache_max_bytes_kb=32768")
        memory, cold = scan()
        self.assertCountEqual(probes, paths)
        self.assertEqual(memory["entries"] > 0, mode != "off")
        self.assertEqual(cold["parsed"] - after["parsed"], 8)
        memory, warm = scan()
        self.assertCountEqual(probes, paths)
        self.assertEqual(warm["hits"] - cold["hits"], 8 if serving else 0)
        self.assertEqual(memory["pinned"], 0)
