"""Offline checks for a filtered, strict integer equijoin."""
from fractions import Fraction
from unittest.mock import patch
import unittest

from join_strata import Column, compare


class Strata(unittest.TestCase):
    def setUp(self):
        self.fact = Column("left", 101, 7, "all")
        self.dim = Column("right", 202, 3, "filtered")
        self.scope = self.fact, self.dim

    def run_case(self, files, keys, limit=2, seed=1, target=None):
        return compare(target or self.scope, self.fact, files, self.dim, keys,
                       per_file=limit, seed=seed, max_rows=1000)

    def test_clustered_files_and_unequal_weights(self):
        files = [[1] * 20, [2] * 80, []]
        # Even four consecutive rows of the first file would miss every hit.
        result = self.run_case(files, [2, 2, None])
        self.assertEqual(result.exact, 160)
        self.assertEqual(result.estimate, 160)
        self.assertEqual((result.lower, result.upper), (4, 196))
        self.assertEqual((result.sample_rows, result.exact_rows, result.build_rows),
                         (4, 100, 3))

    def test_sparse_miss_abstains_and_census_can_prove_zero(self):
        files = [[None] * 99 + [8]]
        with patch("join_strata.Random.sample", return_value=[0, 1]):
            miss = self.run_case(files, [8])
        self.assertEqual(miss.exact, 1)
        self.assertEqual((miss.estimate, miss.lower, miss.upper), (None, 0, 98))
        for files, keys in ((files, [9]), ([[]], [8]), (files, [None])):
            result = self.run_case(files, keys, 100)
            self.assertEqual((result.estimate, result.lower, result.upper), (0, 0, 0))

    def test_sample_precedes_truth_and_preserves_multiplicity(self):
        # Keep offsets 0 and 2. Change the unseen middle row.
        with patch("join_strata.Random.sample", return_value=[0, 2]):
            a, b = [self.run_case([[1, last, 2]], [2, 2, 2, 1, None]) for last in (2, 9)]
        self.assertEqual((a.exact, b.exact), (7, 4))
        self.assertEqual((a.estimate, b.estimate), (Fraction(6), Fraction(6)))
        self.assertEqual((a.lower, a.upper), (4, 7))

    def test_pins_fields_and_filters_must_match_on_both_sides(self):
        from dataclasses import replace
        for k, v in (("table", "other"), ("pin", 88), ("field", 5), ("predicate", "other")):
            for i in (0, 1):
                target = list(self.scope)
                target[i] = replace(target[i], **{k: v})
                self.assertIsNone(self.run_case([[1]], [1], target=tuple(target)))

    def test_reject_one_shot_inventory_and_missing_identity(self):
        with self.assertRaises(ValueError):
            self.run_case(iter([[2]]), [2])
        with self.assertRaises(ValueError):
            Column("left", 101, 7, "")

    def test_limits_and_key_domain(self):
        for files, keys, limit in (([[1] * 1000], [1], 1), ([[True]], [1], 1),
                                   ([[3]], [3.0], 1), ([[1]], [1], 0)):
            with self.assertRaises(ValueError):
                self.run_case(files, keys, limit)

    def test_equal_budget_prefix_and_strata(self):
        from join_strata import compare_layouts

        files = [[], [1] * 20, [2] * 80]
        result = compare_layouts(self.scope, self.fact, files, self.dim, [2, 2, None],
                                 per_file=2, seeds=range(16), max_rows=103)
        self.assertEqual(list(result), list(range(16)))
        for seed, (sample, prefix) in result.items():
            self.assertEqual(sample, self.run_case(files, [2, 2, None], seed=seed))
            self.assertEqual(prefix.exact, 160)
            self.assertEqual(prefix.sample_rows, sample.sample_rows)
            self.assertIn(prefix.estimate, (None, 200))
            self.assertIn(prefix.lower, (0, 8))
            self.assertEqual(prefix.upper - prefix.lower, 192)
        self.assertEqual({p.estimate for _, p in result.values()}, {None, 200})

    def test_prefix_crosses_files_and_census_proves_zero(self):
        from join_strata import compare_layouts

        with patch("join_strata.Random.shuffle", return_value=None):
            for keys, expected in (([3, 3], 4), ([None], 0)):
                result = compare_layouts(self.scope, self.fact, [[1], [], [3, 3]],
                                         self.dim, keys, per_file=2, seeds=[3], max_rows=5)
                sample, prefix = result[3]
                self.assertEqual(prefix, sample)
                self.assertEqual(prefix.estimate, expected)
                self.assertEqual(prefix.lower, prefix.upper)

    def test_layouts_refuse_mismatches_and_bad_seeds(self):
        from join_strata import compare_layouts

        def trial(target, seeds):
            return compare_layouts(target, self.fact, [[2]], self.dim, [2],
                                   per_file=1, seeds=seeds, max_rows=2)

        self.assertIsNone(trial(self.scope[::-1], [1]))
        for invalid in ([], [1, 1], [True], ["one"]):
            with self.assertRaises(ValueError):
                trial(self.scope, invalid)

    def test_pinned_catalog_sales(self):
        import json
        from statistics import median

        from sf10_shapes import ESTIMATES, FIXTURES, inventory

        inventory()  # Verify the archived estimates and plan archive by digest.
        old = json.loads(ESTIMATES.read_bytes())["scales"]["sf10"]
        pilot = json.loads((FIXTURES / "sf10-projection.json").read_bytes())
        record = json.loads((FIXTURES / "sf10-catalog-sample.json").read_bytes())
        for table in ("catalog_sales", "date_dim"):
            pin, data = old["pins"][table], record[table]
            self.assertEqual((data["pin"], data["files"], data["rows"]),
                             (pin["snapshot_id"], pin["file_count"], pin["physical_rows"]))
        self.assertEqual([r["ordinal"] for r in record["cases"]], [18, 28])
        for case in record["cases"]:
            q = case["ordinal"]
            prior, = [e for e in old["estimates"]
                      if e["query"] == q and e["fact"] == "catalog_sales"]
            self.assertIsNone(prior["shadow_rows"])
            self.assertEqual(case["domain"], prior["domain_rows"])
            truth = case["exact"]
            self.assertEqual(truth, prior["held_out_pairs"])
            run, = [r for r in pilot["runs"] if r["ordinal"] == q]
            self.assertIn([12, case["host"], truth], run["hash_joins"])
            self.assertEqual(case["sample_rows"], record["budget"] * record["catalog_sales"]["files"])
            self.assertEqual(len(case["prefix"]), 16)
            self.assertEqual(case["prefix"].count(None), 14 if q == 18 else 12)
            self.assertEqual(len(case["strata"]), 16)
            errors = [max(v / truth, truth / v) for v in case["strata"]]
            self.assertEqual((round(median(errors), 3), round(max(errors), 3)),
                             (1.005, 1.020) if q == 18 else (1.011, 1.044))
