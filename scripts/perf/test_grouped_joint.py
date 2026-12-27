"""Scope and mask checks for the shadow joint observation."""
from collections import Counter
from dataclasses import replace
import json
from unittest.mock import patch
import unittest

from grouped_capture import ROOT
from grouped_joint import collect, summarize
from grouped_scope import IntEquality, Scope


def key(x, y):
    return Scope("role", "profile", "table", 5, "template",
                 (IntEquality(2, x), IntEquality(3, y)))


class Covered(unittest.TestCase):
    def setUp(self):
        self.a = collect(key(0, 1), [(0, True, True), (1, False, False)], 2)
        self.b = collect(key(1, 0), [(0, False, False), (1, True, True)], 2)

    def test_complete_partial_and_zero_coverage(self):
        for cap in (0, 1, 2):
            self.assertEqual(summarize((self.a, self.b), key(0, 0), cap),
                             [2, cap, 0, 1, int(cap >= 1), 1, int(cap == 2)])

    def test_decline_foreign_scope_missing_term_or_changed_frame(self):
        for target in (key(True, 0), key(2, 0), replace(key(0, 0), snapshot=6)):
            self.assertIsNone(summarize((self.a, self.b), target, 2))
        for cap in (False, -1, 3):
            self.assertIsNone(summarize((self.a, self.b), key(0, 0), cap))
        short = collect(key(1, 0), [(0, False, False)], 1)
        self.assertIsNone(summarize((self.a, short), key(0, 0), 1))

    def test_short_mask_is_unknown_and_does_not_mean_zero(self):
        short = collect(key(0, 1), [(0, True, True), (1, False, False)], 2, limit=1)
        self.assertIsNone(summarize((short, self.b), key(0, 0), 2))
        self.assertEqual(summarize((short, self.b), key(0, 0), 1), [2, 1, 0, 1, 1, 1, 0])

    def test_require_dense_unique_positions_and_boolean_filters(self):
        for rows in ([(1, True, True)], [(0, True, True)] * 2, [(0, None, True)],
                     [(False, True, True)], [(0, 1, True)], [(0, True, True)] + [(1, False, False)]):
            with self.assertRaises(ValueError):
                collect(key(0, 1), rows, 1)


class ScaleReplay(unittest.TestCase):
    def test_partition_summary_does_not_use_residual_outcomes(self):
        from grouped_joint_scale import summarize_frame
        rows = [((1, 1), (2, 3)), ((0, 1), (0, 2)), ((1, 0), (1, 1))]
        self.assertEqual(summarize_frame(rows, 1), [9, 3, 2, 7, 3, 7, 2])
        for bad in [((1, 2), (1, 1)), ((1, 0), (-1, 1)), ((1, 0, 1), (1, 1))]:
            with self.assertRaises(ValueError):
                summarize_frame([*rows, bad], 1)

    def test_reconcile_all_coverage_levels(self):
        from grouped_joint_scale import archived, evaluate
        report = json.loads((ROOT / "specs/lakehouse/modules/fixtures/tpcds-hotspots/stock-grouped-joint.json").read_text())
        expected = {"sf1": {"4": 14, "11": 203, "78": 187},
                    "sf10": {"4": 1856, "11": 8479, "78": 8840}}

        def oracle(row):
            total, covered, common, *counts = row
            left = [a - b for a, b in zip(counts[::2], counts[1::2], strict=True)]
            return [common + max(0, sum(left) - (len(left) - 1) * (total - covered)),
                    common + min(left)]

        with patch("grouped_joint_scale.bounds", side_effect=oracle):
            self.assertEqual({str(q): steps for q, steps in archived()}, report["sf10"])
            self.assertEqual({q: evaluate(rows) for q, rows in report["sf1_vectors"].items()}, report["sf1"])
        for scale, totals in expected.items():
            self.assertEqual(set(report[scale]), set(totals))
            for q, full in totals.items():
                none, part, all_keys = report[scale][q]
                self.assertEqual(all_keys["bounds"], [full, full])
                self.assertLess(none["bounds"][0], part["bounds"][0])
                self.assertGreater(none["bounds"][1], part["bounds"][1])

        pg = report["pg19"]
        self.assertEqual([(case["snapshot"], case["mode"]) for case in pg["cases"]],
                         [(p, m) for p in (501, 502) for m in ("force_generic_plan", "force_custom_plan")])
        profiles, executions = Counter(), Counter()
        for case in pg["cases"]:
            self.assertEqual(len(case["profiles"]), 2)
            for io in case["profiles"]:
                profiles.update(io)
            targets = (32, 32 if case["snapshot"] == 501 else 0)
            for run, actual in zip(case["holdouts"], targets, strict=True):
                executions.update(run["io"])
                self.assertEqual(run["join_actual"], actual)
                self.assertEqual(run["bounds"], [[0, 64], [16, 48] if actual else [0, 32], [actual, actual]])
        self.assertEqual(dict(profiles), dict(catalog=1, get=86, head=0, bytes=261204))
        self.assertEqual(dict(executions), dict(catalog=8, get=80, head=0, bytes=252712))
