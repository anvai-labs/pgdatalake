import unittest

import duckdb

from composite_join_probe import measure


class CompositeJoinProbeTest(unittest.TestCase):
    def test_counts_strict_keys_with_multiplicity(self):
        edge = dict(
            arity=2,
            left="SELECT * FROM (VALUES (1, 5), (1, 5), (2, 8), (1, NULL)) l(k1, k2)",
            right="SELECT * FROM (VALUES (1, 5), (1, 5), (1, 5), (2, 5), (1, NULL)) r(k1, k2)",
        )
        with duckdb.connect(config={"threads": "1"}) as conn:
            result = measure(conn, edge, [1], [17], min_overlap=2)
        self.assertEqual(result["inputs"]["lhs"], dict(rows=4, nonnull_rows=3, distinct_keys=2))
        self.assertEqual(result["inputs"]["rhs"], dict(rows=5, nonnull_rows=4, distinct_keys=2))
        self.assertEqual(result["exact_shared_keys"], 1)
        self.assertEqual(result["exact_pairs"], 6)
        self.assertEqual(result["marginal_pairs_on_complete_keys"], {"k1": 7, "k2": 8})
        self.assertEqual(result["samples"][0]["estimated_pairs"], 6)
        self.assertFalse(result["samples"][0]["sufficient_overlap"])

    def test_empty_and_disjoint_composites(self):
        options = ["SELECT 5 AS k1, 1 AS k2 WHERE false",
                   "SELECT 5 AS k1, 1 AS k2"]
        with duckdb.connect(config={"threads": "1"}) as conn:
            for left in options:
                edge = dict(arity=2, left=left, right="SELECT 1 AS k1, 5 AS k2")
                result = measure(conn, edge, [16], [0], min_overlap=1)
                self.assertEqual(result["exact_pairs"], 0)
                self.assertEqual(result["independent_pairs"], 0)
                self.assertFalse(result["samples"][0]["sufficient_overlap"])


if __name__ == "__main__":
    unittest.main()
