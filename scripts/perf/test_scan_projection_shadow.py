"""Unit checks for the offline, fixture-only PostgreSQL scan comparison."""
import unittest

from scan_projection_shadow import origin_work, reader_work, shadow, width_demand


class ProjectionShadow(unittest.TestCase):
    def test_equal_host_costs_split_by_physical_projection(self):
        # (input rows, relation oid) are supplied by the fixture.
        tables = {"columns": (2048, 42)}
        plan = [{"Node Type": "Foreign Scan", "Relation Name": "columns", "Total Cost": 251.2}]
        self.assertEqual(shadow(plan, [(19300, 42, 501)], tables, 8192)["shadow"], 81.2)
        self.assertEqual(shadow(plan, [(99, 42, 501)], tables, 8192)["shadow"], 61.2)

    def test_one_pass_per_planned_scan_never_per_consumer_loop(self):
        tables = {"t": (20, 2)}
        node = {"Node Type": "Foreign Scan", "Relation Name": "t", "Total Cost": 11,
                "Actual Loops": 9}
        plan = [node, node, {"Node Type": "CTE Scan", "Actual Loops": 20}]
        report = shadow(plan, [(8193, 2, 501), (0, 2, 501)], tables, 8192)
        self.assertEqual(report["projected"], 8193)
        self.assertEqual(report["shadow"], 32)
        for evidence in ([], [(9, 2, 501)], [(9, 2, 501), (0, 3, 501)],
                         [(9, 2, 500), (0, 2, 501)], [(9, 2, 501)] * 3):
            self.assertIsNone(shadow(plan, evidence, tables, 8192))

    def test_probe_separation_and_attempt_coverage(self):
        path = "/warehouse/sampling/t/part.parquet"
        responses = [("GET", "/v1/config", 120), ("HEAD", path, 0), ("GET", path, 45)]
        calls = [r[:2] for r in responses]
        self.assertEqual(origin_work(calls, responses, "execute")["payload"], 45)
        with self.assertRaises(ValueError):
            origin_work(calls, responses, "plan")
        with self.assertRaises(ValueError):
            origin_work(calls, responses[:2], "execute")

    def test_reader_counts_are_independent_of_tasks_and_consumer_loops(self):
        scan = {"Node Type": "Foreign Scan", "Iceberg scan tasks": 1,
                "Iceberg rescan calls": 2, "Iceberg row groups examined": 3}
        skipped = dict(scan, **{"Iceberg rescan calls": 0, "Iceberg row groups examined": 0})
        nodes = [scan, skipped, {"Node Type": "CTE Scan", "Actual Loops": 20}]
        self.assertEqual(reader_work(nodes, 2), {"rescans": 2, "groups": 3})
        for partial in (nodes[:1], [scan, dict(scan, **{"Parallel Aware": True})],
                        [scan, {"Node Type": "Foreign Scan"}]):
            with self.assertRaises(ValueError):
                reader_work(partial, 2)

    def test_demand_separates_initialization_from_per_pass_data(self):
        wide = dict(catalog=1, catalog_bytes=40, get=8, head=1, bytes=130,
                    data_get=5, data_head=1, payload=100)
        self.assertEqual(width_demand(wide, 0),
                         dict(catalog=1, catalog_bytes=40, get=3, head=0, bytes=30,
                              data_get=0, data_head=0, payload=0))
        self.assertEqual(width_demand(wide, 3, skip_head=True),
                         dict(catalog=1, catalog_bytes=40, get=18, head=0, bytes=330,
                              data_get=15, data_head=0, payload=300))
