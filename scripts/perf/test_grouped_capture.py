"""Isolated same-execution telemetry. Fail closed on ambiguous messages."""
import json
from unittest import TestCase
from unittest.mock import patch

from grouped_capture import captured_plan, event, forecast, receipt


class Capture(TestCase):
    def setUp(self):
        self.sql = "private statement"
        producer = {"Node Type": "Aggregate", "Partial Mode": "Simple", "Group Key": ["private"],
                    "Parent Relationship": "InitPlan", "Subplan Name": "CTE private",
                    "Plan Rows": 12, "Actual Rows": 10, "Actual Loops": 1}
        scan = {"Node Type": "CTE Scan", "CTE Name": "private", "Filter": "private",
                "Plan Rows": 4, "Actual Rows": 5, "Actual Loops": 1, "Rows Removed by Filter": 5}
        self.root = {"Node Type": "Hash Join", "Join Type": "Inner", "Hash Cond": "private",
                     "Plan Rows": 3, "Actual Rows": 0.0, "Actual Loops": 1,
                     "Plans": [producer, scan, scan.copy()]}
        producer["Plans"] = [{"Node Type": "Foreign Scan", "Actual Rows": 24.0, "Actual Loops": 1}]
        self.scope = ("current", "immutable", "same")
        self.options = dict(target=self.scope, observed=self.scope, complete=True,
                            strict_equality=True, unique_key=True, key_only_join=True)

    def test_capture_switch_and_statement_binding(self):
        msg = 'NOTICE:  duration: 1 ms  plan:\n' + json.dumps(
            {"Query Text": self.sql, "Plan": self.root})
        self.assertIsNone(captured_plan([], self.sql, False))
        self.assertEqual(captured_plan([msg], self.sql, True), self.root)
        for messages, sql, enabled in (([msg], self.sql, False), ([], self.sql, True),
                                       ([msg, msg], self.sql, True), ([msg], "other", True),
                                       ([msg[:-4]], self.sql, True)):
            with self.assertRaises(ValueError) as caught:
                captured_plan(messages, sql, enabled)
            self.assertNotIn("private", str(caught.exception))

    def test_numeric_only_including_zero_and_no_residuals(self):
        e = event(self.root, **self.options)
        self.assertEqual(e, dict(version=1, input_rows=24, groups=10, planned_groups=12, equality=0,
                                 planned_equality=3, consumers=[[4, 5, 5], [4, 5, 5]]))
        for field, replacement in (("observed", ("changed", "immutable", "same")),
                                   ("complete", False), ("strict_equality", False)):
            self.assertIsNone(event(self.root, **dict(self.options, **{field: replacement})))
        for field in ("Join Filter", "Filter"):
            self.assertIsNone(event(dict(self.root, **{field: "private"}), **self.options))
        self.assertIsNone(event(dict(self.root, **{"Actual Rows": 1.1}), **self.options))
        self.assertIsNone(event(dict(self.root, **{"Actual Rows": 6}), **self.options))
        self.root["Plans"][2]["Actual Loops"] = 2
        self.assertIsNone(event(self.root, **self.options))

    def test_no_key_only_attestation_for_a_folded_comparison(self):
        # A second equality can live inside the algorithm condition. The
        # absence of Join Filter alone says nothing about its selectivity.
        for method in ("Hash", "Merge"):
            root = {k: v for k, v in self.root.items() if k != "Hash Cond"}
            root["Node Type"] = method + " Join"
            root[method + " Cond"] = "((l.k = r.k) AND (l.y = r.z))"
            root["Actual Rows"] = 2
            proofs = dict(self.options)
            proofs.pop("key_only_join", None)
            self.assertIsNone(event(root, **proofs))
            for value in (False, 1, None):
                self.assertIsNone(event(root, key_only_join=value, **proofs))

    def test_no_residual_intersection_must_fit_both_marginals(self):
        # With ten unique groups and seven matches per reference, at
        # least four keys must be in both, even if the scans stop early.
        for scan in self.root["Plans"][1:]:
            scan["Actual Rows"] = 7
            scan["Rows Removed by Filter"] = 3
        for actual in (0, 3, 8):
            self.root["Actual Rows"] = actual
            self.assertIsNone(event(self.root, **self.options))
        for actual in (4, 7):
            self.root["Actual Rows"] = actual
            self.assertEqual(event(self.root, **self.options)["equality"], actual)
        self.root["Plans"][1]["Rows Removed by Filter"] = 1
        self.root["Actual Rows"] = 3
        self.assertIsNone(event(self.root, **self.options))

    def test_capture_switch_pairing_and_cost_evidence(self):
        first = dict(capture=True, elapsed_ns=7, io={"get": 3})
        later = [dict(first, capture=False, rows=0), dict(first, rows=0, io={"get": 4})]
        case = dict(training=first, later=later, prior=event(self.root, **self.options), prediction={})
        data = receipt(10, [case])
        self.assertEqual(data["capture"], [True, False, True])
        self.assertEqual(data["origins"], [{"get": 3}, {"get": 4}])
        self.assertEqual(data["cases"][0]["origin"], [0, 0, 1])
        self.assertEqual(data["cases"][0]["elapsed_ns"], [7, 7])
        with self.assertRaises(ValueError):
            receipt(10, [case, dict(case, later=later[::-1])])

    @patch("grouped_capture.subprocess.run")
    def test_kernel_forecast_ignores_sampled_join_outcome(self, run):
        run.return_value.stdout = "0 5 2 3"
        e = event(self.root, **self.options)
        self.assertEqual(forecast(10, e), {"possible": [0, 5], "independent": [2, 3]})
        before = run.call_args
        self.assertEqual(before.args[0][-7:], ["--", "10", "10", "5", "5", "5", "5"])
        run.return_value.stdout = "0 5 - -"
        self.assertEqual(forecast(10, dict(e, equality=5)), {"possible": [0, 5], "independent": None})
        self.assertEqual(run.call_args, before)
