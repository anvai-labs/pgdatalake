"""Offline checks for the isolated two-execution training window."""
from collections import Counter
from dataclasses import replace
import json
import unittest

from grouped_capture import ROOT
from grouped_scope import IntEquality, Scope, predict
from grouped_selectivity import project


def key(left, right):
    return Scope("role", "reader", "table", 9, "template",
                 (IntEquality(2, left), IntEquality(2, right)))


class Projection(unittest.TestCase):
    target = key(1, 1)
    prior = ((key(1, 2), 10, ((7, 3), (3, 7))),
             (key(2, 1), 10, ((3, 7), (7, 3))))

    def test_only_certified_marginals_cross_pairs(self):
        self.assertIsNone(predict({}, self.prior[0][0], self.target))
        self.assertIsNone(project(self.prior, self.target))
        self.assertIsNone(project(self.prior, self.target, separable=1))
        self.assertEqual(project(self.prior, self.target, separable=True),
                         dict(groups=10, consumers=[(None, 7, 3), (None, 7, 3)]))
        for other in (key(3, 1), key(True, 1), key(1, None), None,
                      replace(self.target, bindings=(IntEquality(3, 1), IntEquality(2, 1)))):
            self.assertIsNone(project(self.prior, other, separable=True))

    def test_both_observations_must_share_context(self):
        source, groups, counts = self.prior[0]
        for change in (dict(visibility="other"), dict(profile="other"), dict(table="other"),
                       dict(snapshot=10), dict(snapshot=9.0), dict(template="other"),
                       dict(bindings=key(True, 2).bindings),
                       dict(bindings=(IntEquality(2, 1), IntEquality(4, 2)))):
            history = ((replace(source, **change), groups, counts), self.prior[1])
            self.assertIsNone(project(history, self.target, separable=True))

    def test_reject_incomplete_impossible_or_conflicting_counts(self):
        source = self.prior[0][0]
        for groups, counts in ((10, ((7, 2), (3, 7))), (10, ((7, 3), (-1, 11))),
                               (10, ((7, 3), (3.0, 7))), (10, ((7, 3),)),
                               (11, ((7, 4), (3, 8))), (10, ((6, 4), (3, 7))),
                               (10, ((7, 3), (4, 6)))):
            history = ((source, groups, counts), self.prior[1])
            self.assertIsNone(project(history, self.target, separable=True))
        impossible = ((source, 10, ((7, 3), (4, 6))),
                      (key(2, 1), 10, ((4, 6), (7, 3))))
        self.assertIsNone(project(impossible, self.target, separable=True))

    def test_zero_is_evidence_but_missing_alias_is_unknown(self):
        prior = ((key(1, 2), 10, ((0, 10), (3, 7))),
                 (key(2, 1), 10, ((3, 7), (0, 10))))
        self.assertEqual(project(prior, self.target, separable=True)["consumers"],
                         [(None, 0, 10), (None, 0, 10)])
        self.assertIsNone(project((prior[0], prior[0]), self.target, separable=True))

    def test_malformed_window_declines(self):
        for history in (None, (), (None, None), ((self.target, 10, None), self.prior[1])):
            self.assertIsNone(project(history, self.target, separable=True))


class Receipt(unittest.TestCase):
    def test_held_out_pairs(self):
        path = ROOT / "specs/lakehouse/modules/fixtures/tpcds-hotspots/stock-grouped-selectivity.json"
        report = json.loads(path.read_text())
        self.assertEqual(report["setup"], dict(catalog=3, get=14, head=0, bytes=35643))
        cases = report["cases"]
        self.assertEqual([(c["snapshot"], c["mode"], c["same_output"], c["skew"]) for c in cases],
                         [(p, m, s, k) for p in (501, 502) for m in ("force_generic_plan", "force_custom_plan")
                          for s, k in ((True, False), (True, True), (False, False))])
        io = Counter()
        for case in cases:
            first, second, hold_a, hold_b = case["runs"]
            for run in case["runs"]:
                io.update(run["io"])
                self.assertEqual((run["groups"], run["planned"], run["join_plan"]), (4096, [20, 20], 1))
            self.assertIsNone(first["forecast"])
            self.assertIsNone(second["forecast"])
            n = 2048 if case["snapshot"] == 501 else 1024
            a, b = (3 * n // 4, 3 * n // 4 + 1024) if case["skew"] else (n, n)
            if case["same_output"]:
                joins = [0, 0, a, b]
            else:
                joins = [32] * 4 if n == 2048 else [0, 32, 32, 0]
            self.assertEqual([x["join_actual"] for x in case["runs"]], joins)
            for held, l, r, count in ((hold_a, first, second, a), (hold_b, second, first, b)):
                self.assertEqual(held["actual"], [l["actual"][0], r["actual"][1]])
                self.assertEqual(held["actual"], [count, count if case["same_output"] else 64])
                bounds = [count, count] if case["same_output"] else [0, 64]
                self.assertEqual(held["forecast"], dict(consumers=held["actual"], bounds=bounds))
        self.assertEqual(dict(io), dict(catalog=48, get=486, head=0, bytes=1524764))
