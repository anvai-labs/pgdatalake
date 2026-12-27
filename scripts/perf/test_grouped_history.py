"""Keep access checks, incomplete consumers and model evidence separate."""

from copy import deepcopy
from unittest import TestCase
from unittest.mock import Mock

from grouped_cte import catalog_domain, collect_history, history_inputs


class HistoryInputs(TestCase):
    def setUp(self):
        self.producer = {"Node Type": "Aggregate", "Parent Relationship": "InitPlan",
                         "Subplan Name": "CTE bindings", "Partial Mode": "Simple",
                         "Group Key": ["key"], "Actual Loops": 1, "Actual Rows": 10}
        self.scan = {"Node Type": "CTE Scan", "CTE Name": "bindings", "Actual Loops": 1,
                     "Actual Rows": 6, "Rows Removed by Filter": 4, "Filter": "private"}
        self.other = dict(self.scan, **{"Actual Rows": 5, "Rows Removed by Filter": 3})
        self.plan = {"Node Type": "Merge Join", "Join Type": "Inner", "Actual Loops": 1,
                     "Plans": [self.producer, self.scan, self.other]}
        scope = ("visible", "pinned-filtered", "profile")
        self.kw = dict(target=scope, observed=scope, complete=True, unique_key=True, strict_equality=True)

    def test_counts_only_and_no_extra_scan(self):
        self.assertEqual(history_inputs(self.plan, **self.kw), (10, [(6, 4), (5, 3)]))
        self.other.pop("Rows Removed by Filter")
        self.assertIsNone(history_inputs(self.plan, **self.kw))
        self.other.pop("Filter")
        self.assertEqual(history_inputs(self.plan, **self.kw), (10, [(6, 4), (5, 0)]))

    def test_check_scope_before_catalog_lookup(self):
        cur = Mock()
        expected = self.kw["target"]
        for scope in (None, ("visible", "stale", "profile")):
            self.assertIsNone(collect_history(cur, 1, 2, self.plan, statistics_scope=scope, **self.kw))
        cur.execute.assert_not_called()
        for row in (None, (9, -1, 0)):
            cur.fetchone.return_value = row
            self.assertIsNone(collect_history(cur, 1, 2, self.plan, statistics_scope=expected, **self.kw))
        cur.fetchone.return_value = (12, -1, 0)
        self.assertEqual(collect_history(cur, 1, 2, self.plan, statistics_scope=expected, **self.kw),
                         (12, 10, [(6, 4), (5, 3)]))

    def test_decline_mismatched_history(self):
        for field in ("unique_key", "complete", "strict_equality"):
            self.assertIsNone(history_inputs(self.plan, **dict(self.kw, **{field: False})))
        for i in range(3):
            scope = list(self.kw["target"])
            scope[i] = "different"
            self.assertIsNone(history_inputs(self.plan, **dict(self.kw, observed=tuple(scope))))
        for scope in (None, (), (" ", "a", "b"), ("a", "b", None), "abc"):
            self.assertIsNone(history_inputs(self.plan, **dict(self.kw, observed=scope, target=scope)))

    def test_decline_missing_or_ambiguous_counts(self):
        for node, field, value in [(self.scan, "Parallel Aware", True), (self.plan, "Join Type", "Left"), (self.plan, "Actual Loops", 0),
                                   (self.producer, "Partial Mode", "Partial"),
                                   (self.producer, "Actual Loops", 2), (self.producer, "Actual Rows", 0),
                                   (self.scan, "Actual Loops", 2), (self.scan, "Actual Rows", 1.5),
                                   (self.scan, "Actual Rows", True), (self.scan, "Actual Rows", 2**53),
                                   (self.scan, "CTE Name", "other"), (self.scan, "Actual Rows", 7),
                                   (self.scan, "Rows Removed by Filter", -1)]:
            original = node.get(field)
            node[field] = value
            self.assertIsNone(history_inputs(self.plan, **self.kw), (field, value))
            node[field] = original
        for plan in ({"Node Type": "Limit", "Plans": [self.plan]}, {"v": 1, "plan_rows": []},
                     {"Node Type": "Append", "Plans": [self.plan, deepcopy(self.plan)]}):
            self.assertIsNone(history_inputs(plan, **self.kw))

    def test_domain_is_a_statistic_not_a_uniqueness_proof(self):
        cur = Mock()
        for row, expected in [(None, None), ((100, -1, 0), 100), ((100, -0.25, 0), 25),
                              ((100, 29, 0), 29), ((-1, -1, 0), None), ((100, 101, 0), None),
                              ((100, -1, .1), None), ((100, 0, 0), None), ((100, None, 0), None)]:
            cur.fetchone.return_value = row
            self.assertEqual(catalog_domain(cur, 1000, 3), expected)
            self.assertEqual(cur.execute.call_args.args[1], (1000, 3))
