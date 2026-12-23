"""Unit tests for the pure parts of the publication load drill."""

import unittest

from publication_load_drill import decompose, judge, parse_ledger, percentile, segment_lags, summarize


class PercentileTests(unittest.TestCase):
    def test_nearest_rank(self):
        values = list(range(1, 101))
        self.assertEqual(percentile(values, 50), 50)
        self.assertEqual(percentile(values, 95), 95)
        self.assertEqual(percentile(values, 99), 99)
        self.assertEqual(percentile(values, 100), 100)
        self.assertEqual(percentile([7], 99), 7)
        self.assertEqual(percentile([3, 1, 2], 50), 2)

    def test_refusals(self):
        with self.assertRaises(ValueError):
            percentile([], 50)
        with self.assertRaises(ValueError):
            percentile([1], 0)
        with self.assertRaises(ValueError):
            percentile([1], 101)

    def test_summary(self):
        self.assertEqual(summarize([]), {"count": 0})
        self.assertEqual(summarize([1.0, 2.0, 3.0, 4.0]),
                         {"count": 4, "p50_s": 2.0, "p95_s": 4.0, "p99_s": 4.0, "max_s": 4.0})


class LagTests(unittest.TestCase):
    def test_lags(self):
        lags, unknown = segment_lags([(7, 1000), (7, 3500), (8, 4000), (9, 1)],
                                     {7: 6000, 8: 4250})
        self.assertEqual(lags, [5.0, 2.5, 0.25])
        self.assertEqual(unknown, 1)
        self.assertEqual(segment_lags([], {}), ([], 0))

    def test_split_into_wait_and_publish(self):
        waits, publishes = decompose(
            [(7, 1000), (7, 3500), (7, 6000), (8, 6200), (9, 1)], {7: 6400, 8: 9200})
        self.assertEqual(waits, [5.0, 0.0])
        self.assertEqual(publishes, [0.4, 3.0])
        self.assertEqual(decompose([], {}), ([], []))
        capped = [(7, 1000 + i) for i in range(256)] + [(8, 5000)]
        self.assertEqual(decompose(capped, {7: 9000, 8: 9500}), (None, None))
        self.assertEqual(decompose(capped[1:], {7: 9000, 8: 9500})[1], [7.745, 4.5])

    def test_ledger_keeps_every_digit_of_a_snapshot_id(self):
        rows = parse_ledger("1885377268565939685|1798041563123.456000\n"
                            "-9223372036854775807|1000.000000")
        self.assertEqual(rows, [(1885377268565939685, 1798041563123),
                                (-9223372036854775807, 1000)])
        self.assertEqual(parse_ledger(""), [])


class JudgeTests(unittest.TestCase):
    GOOD = dict(ages=[0.0, 4.0, 9.9] * 40, bound_s=10, inserted=600, published_rows=600,
                read_rows=600, failures=0, unpublished_at_end=0, expected_samples=120,
                lags=[5.2, 9.9, 0.4], unknown_snapshots=0)

    def verdict(self, **change):
        return judge(**{**self.GOOD, **change})

    def test_pass(self):
        self.assertEqual(self.verdict(), [])
        self.assertEqual(self.verdict(ages=[10.0] * 120), [])

    def test_each_failure_is_named(self):
        cases = {
            "over the bound": dict(ages=[0.0] * 119 + [10.1]),
            "no age was sampled": dict(ages=[]),
            "samples were taken": dict(ages=[1.0] * 100),
            "no row was inserted": dict(inserted=0, published_rows=0, read_rows=0),
            "consecutive failures": dict(failures=1),
            "still unpublished": dict(unpublished_at_end=2),
            "rows are in published segments": dict(published_rows=599),
            "the table returns": dict(read_rows=601),
            "after it was staged": dict(lags=[5.0, 10.2]),
            "publication lag could be computed": dict(lags=[]),
            "does not list": dict(unknown_snapshots=1),
        }
        for text, change in cases.items():
            with self.subTest(text=text):
                reasons = self.verdict(**change)
                self.assertTrue(any(text in r for r in reasons), reasons)


if __name__ == "__main__":
    unittest.main()
