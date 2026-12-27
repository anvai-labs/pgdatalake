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
