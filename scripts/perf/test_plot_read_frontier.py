import unittest

from plot_read_frontier import FIXTURES, Point, load_workloads, nondominated


class ReadFrontierTest(unittest.TestCase):
    def test_tradeoffs_and_ties_stay_on_frontier(self):
        fast = Point("fast", 2, 20, (2, 2))
        cheap = Point("cheap", 4, 10, (4, 4))
        tie = Point("tie", 4, 10, (4, 4))
        slower = Point("slower", 5, 10, (5, 5))
        costlier = Point("costlier", 2, 30, (2, 2))
        self.assertEqual(nondominated([fast, cheap, tie, slower, costlier]),
                         {fast, cheap, tie})

    def test_paired_wire_receipts_exclude_catalog_and_status_counts(self):
        expected = (
            ((0.598416, 195), (0.365504, 52)),
            ((74.247, 4772), (24.094, 657)),
            ((32.361073, 9513), (20.950899, 1055)),
        )
        workloads = load_workloads(FIXTURES)
        self.assertEqual(len(workloads), len(expected))
        for (name, _, points), coordinates in zip(workloads, expected):
            with self.subTest(workload=name):
                off, on = points
                self.assertEqual(tuple((point.seconds, point.attempts) for point in points),
                                 coordinates)
                self.assertEqual(nondominated(points), {on})


if __name__ == "__main__":
    unittest.main()
