"""Offline checks on the archived SF10 cohort and the matched plan subset."""
import json
import unittest

from sf10_shapes import inventory, plan_features


class Shapes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.records = {r["ordinal"]: r for r in inventory()}

    def test_complete_workload_and_template_groups(self):
        rows = self.records
        self.assertEqual(set(rows), set(range(1, 104)))
        self.assertEqual({r["template"] for r in rows.values()}, set(range(1, 100)))
        for start, template in ((14, 14), (24, 23), (26, 24), (42, 39)):
            self.assertEqual([rows[i]["template"] for i in (start, start + 1)], [template] * 2)
        self.assertEqual([i for i, r in rows.items() if r["sweep_status"] != "ok"], [82])
        self.assertEqual([i for i, r in rows.items() if r["runs"]], [18, 28])
        self.assertTrue(all(rows[i]["holdout"] for i in (54, 68)))

    def test_same_topology_different_work_and_row_errors(self):
        a, b = (self.records[i]["runs"]["hash_control"] for i in (18, 28))
        self.assertEqual(a["shape"], b["shape"])
        for r in (a, b):
            self.assertEqual(r["one_pass_files"], 139)
            self.assertEqual(r["observed"]["opens"], 139)
            self.assertEqual(len(r["edges"]), 3)
            scored = [e for e in r["edges"] if e["shadow_error"] is not None]
            self.assertEqual(len(scored), 2)
            for edge in scored:
                self.assertGreater(edge["host_error"], 20)
                self.assertLess(edge["shadow_error"], 1.04)
        self.assertEqual([r["origin"]["body_bytes"] for r in (a, b)], [270701580, 405975384])
        self.assertEqual([r["probe"]["requests"] for r in (a, b)], [26, 30])

    def test_partial_and_buffered_work(self):
        runs = self.records[28]["runs"]
        self.assertIsNone(runs["ordinary"]["observed"])
        self.assertEqual(runs["ordinary"]["status"], "timeout")
        self.assertEqual(runs["ordinary"]["origin"]["requests"], 2908)
        mixed = runs["mixed"]
        self.assertIsNone(mixed["edges"])
        self.assertNotEqual(mixed["shape"], runs["hash_control"]["shape"])
        self.assertEqual(mixed["origin"], runs["hash_control"]["origin"])
        self.assertEqual(mixed["observed"]["buffer_loops"], 259750)
        self.assertEqual(mixed["observed"]["scan_loops"], 8)

    def test_features_ignore_names_and_execution_labels(self):
        node = {"Node Type": "Foreign Scan", "Relation Name": "private_table",
                "Plan Rows": 3, "Total Cost": 9, "Plan Width": 4, "Filter": "secret"}
        other = dict(node, **{"Actual Loops": 77, "Relation Name": "another", "Filter": "x"})
        self.assertEqual(plan_features(node), plan_features(other))
        self.assertNotIn("secret", json.dumps(plan_features(node)))
        self.assertNotIn("private_table", json.dumps(plan_features(node)))

    def test_separate_sweep_analysis_and_incomplete_arms(self):
        from sf10_shapes import analysis

        row = self.records[54]
        plan = {"Node Type": "Foreign Scan", "Plan Rows": 20, "Plan Width": 8,
                "Actual Rows": 3, "Actual Loops": 4, "Total Cost": 11,
                "Filter": "private", "Lakehouse endpoint": "private"}
        rec = dict(status="ok", sql_sha256=row["sql_sha256"],
                   analyze={"document": [{"Plan": plan}]}, samples=[{"wall_s": 33}])
        entry = {"pass": "pair", "base": rec}
        arm = analysis(row, entry, "base")
        self.assertEqual(arm["labels"], [{"rows_per_loop": 3, "loops": 4}])
        self.assertEqual(arm["features"][0]["rows"], 20)
        self.assertNotIn("private", json.dumps(arm))
        self.assertNotIn("wall_s", json.dumps(arm))
        self.assertEqual(analysis(row, {}, "base"), {"status": "missing"})
        for invalid in (dict(entry, pair="DIGEST_MISMATCH"),
                        dict(entry, base=dict(rec, status="RUN_FAIL: private")),
                        dict(entry, base=dict(rec, analyze={}))):
            self.assertNotIn("features", analysis(row, invalid, "base"))
        with self.assertRaises(ValueError):
            analysis(row, dict(entry, base=dict(rec, sql_sha256="wrong")), "base")

    def test_receipt_identity_and_reconnect_failure(self):
        from sf10_shapes import attach
        records = inventory()
        sweep = {"receipt": {"pass": "pair", "arms": {"base": {}}},
                 "queries": {"4": {"base": {"status": "DRIVER_ERROR: reconnect"}}}}
        data = json.dumps(sweep).encode()
        with self.assertRaises(ValueError):
            attach(records, data, "other")
        attach(records, data, "base")
        self.assertEqual(records[3]["analysis"]["status"], "excluded")
        self.assertEqual(records[0]["analysis"]["status"], "missing")

    def test_plan_only_index_has_no_execution_labels(self):
        from sf10_shapes import attach

        records = inventory()
        node = {"Node Type": "Foreign Scan", "Plan Rows": 10, "Plan Width": 5,
                "Relation Name": "private", "Total Cost": 7, "Filter": "private"}
        rec = dict(status="ok", document=[{"Plan": node}], sql_sha256=records[0]["sql_sha256"])
        sweep = {"receipt": {"pass": "plan", "arms": {"cold": {}, "warm": {}}},
                 "queries": {"1": {"cold": rec, "warm": {"status": "ARM_INVALID"}}}}
        attach(records, json.dumps(sweep).encode(), "cold")
        result = records[0]["planning"]
        self.assertEqual(result["features"], plan_features(node))
        self.assertNotIn("analysis", records[0])
        self.assertNotIn("labels", result)
        self.assertNotIn("private", json.dumps(result))
        self.assertEqual(records[1]["planning"]["status"], "missing")
        attach(records, json.dumps(sweep).encode(), "warm")
        self.assertEqual(records[0]["planning"]["status"], "excluded")
        rec["sql_sha256"] = "wrong"
        with self.assertRaises(ValueError):
            attach(records, json.dumps(sweep).encode(), "cold")
        sweep["queries"]["1"]["cold"] = {"status": "ok"}
        attach(records, json.dumps(sweep).encode(), "cold")
        self.assertEqual(records[0]["planning"]["status"], "no_document")
