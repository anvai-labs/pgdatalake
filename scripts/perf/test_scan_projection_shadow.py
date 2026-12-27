"""Unit checks for the offline, fixture-only PostgreSQL scan comparison."""
import unittest

from scan_projection_shadow import origin_work, shadow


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
