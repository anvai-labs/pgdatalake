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
        from parquet_descriptor_summary import SAME_MODES

        self.run_sessions(SAME_MODES, self.check_session)

    def test_retired_pin(self):
        self.run_sessions(("footer", "full"), self.check_retired_pin)

    def run_sessions(self, modes, check):
        import parquet_descriptor_check as study

        for layout in WORKLOADS:
            with study.local_session(layout) as (host, query, expected, paths, probes):
                self.assertEqual(len(paths), 8)
                for mode in modes:
                    with self.subTest(layout=layout, mode=mode), study.psycopg.connect(
                            host=host, port=5432, user="postgres", dbname="postgres",
                            autocommit=True, options="") as conn:
                        study.configure_local(conn, mode)
                        check(conn, layout, mode, query, expected, paths, probes)

    @staticmethod
    def stats(conn):
        report = conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]
        return report["parquet_retention"], report["parquet_metadata"]

    def check_retired_pin(self, conn, layout, mode, query, expected, paths, probes):
        from parquet_descriptor_check import BIGINT_OID

        def rows(cursor, result):
            self.assertEqual([c.type_code for c in cursor.description], [BIGINT_OID] * len(expected[0]))
            self.assertEqual(Counter(result), Counter(expected))

        def scan(*, cold=False):
            _, before = self.stats(conn)
            probes.clear()
            result = conn.execute(query)
            rows(result, result.fetchall())
            if not cold:
                self.assertCountEqual(probes, paths)
            memory, after = self.stats(conn)
            work = {key: value - before[key] for key, value in after.items()}
            self.assertEqual(work["opens"], len(paths))
            self.assertEqual(work["parsed"] + work["hits"], len(paths))
            return memory, work

        _, initial = scan(cold=True)
        self.assertEqual(initial["parsed"], len(paths))
        # Count the demanded indexes independently of actual admissions.
        lookups = len(paths)
        if mode == "full":
            lookups += {"sales_ship_date": 48, "returns_disjunction": 32}[layout]
        self.assertEqual(initial["admissions"], lookups)
        self.assertEqual(initial["lookup_locks"], lookups)
        probes.clear()
        with conn.transaction(), conn.cursor(name="held") as held:
            held.execute(query)
            first = held.fetchone()
            started = probes.copy()
            active, _ = self.stats(conn)
            pin = active["pinned"]
            # Leave about 1 KiB above the pin, less than the 2 KiB fixed
            # charge. The same budget can admit a footer once the pin drops.
            block_kb = ((pin + 1024) * 100 + 13 * 1024 - 1) // (13 * 1024)
            cap = block_kb * 1024 * 13 // 100
            self.assertTrue(2048 < cap < active["charged"] and 0 < cap - pin < 2048)
            conn.execute(f"SET lakehouse.cache_max_bytes_kb={block_kb}")
            retired = dict(entries=0, resident=0, charged=pin, pinned=pin)
            self.assertEqual(self.stats(conn)[0], retired)
            memory, work = scan()
            self.assertEqual(memory, retired)
            self.assertEqual(work["parsed"], len(paths))
            with self.subTest(phase="retired"):
                self.assertEqual(work["lookup_locks"], len(paths))
            for key in ("admissions", "sizing_attempts", "input_copy_bytes", "offset_locations_copied"):
                self.assertEqual(work[key], 0, key)
            probes.clear()
            rows(held, [first, *held.fetchall()])
            self.assertCountEqual(started + probes, paths)

        self.assertEqual(self.stats(conn)[0]["pinned"], 0)
        memory, work = scan()
        self.assertTrue(0 < memory["charged"] <= cap)
        self.assertEqual(memory["entries"], 1)
        # Each new resident footer leaves too little room for a section.
        with self.subTest(phase="released"):
            self.assertEqual(work["lookup_locks"], len(paths))
        self.assertEqual(work["admissions"], len(paths))
        self.assertEqual(work["sizing_attempts"], len(paths))
        self.assertEqual(work["offset_locations_copied"], 0)
        conn.execute("SET lakehouse.cache_max_bytes_kb=32768")
        # Growth must restore all lookups immediately. The surviving footer
        # needs a second lock to confirm its hit, as does every warm entry.
        memory, work = scan()
        self.assertEqual(work["hits"], 1)
        self.assertEqual(work["lookup_locks"], lookups + 1)
        self.assertEqual(memory["entries"], lookups)
        memory, work = scan()
        self.assertEqual(memory["pinned"], 0)
        self.assertEqual(work["hits"], len(paths))
        self.assertEqual(work["lookup_locks"], 2 * lookups)
        for key in ("column_hits", "offset_hits"):
            self.assertEqual(work[key] > 0, mode == "full", key)

    def check_session(self, conn, _layout, mode, query, expected, paths, probes):
        def scan():
            probes.clear()
            rows = conn.execute(query).fetchall()
            self.assertEqual(Counter(rows), Counter(expected))
            return self.stats(conn)

        serving = mode in ("footer", "full")
        scan()
        probes.clear()
        with conn.transaction(), conn.cursor(name="held") as held:
            held.execute(query)
            first = held.fetchone()
            active, _ = self.stats(conn)
            self.assertEqual(active["pinned"] > 0, serving)
            # A positive block budget keeps validation and ordinary caching
            # active, but its 13% directory cannot fit even the fixed charge.
            conn.execute("SET lakehouse.cache_max_bytes_kb=8")
            retired, _ = self.stats(conn)
            self.assertEqual(retired["entries"], 0)
            self.assertEqual(retired["charged"], active["pinned"])
            self.assertEqual(Counter([first, *held.fetchall()]), Counter(expected))

        self.assertCountEqual(probes, paths)
        memory, before = self.stats(conn)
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
