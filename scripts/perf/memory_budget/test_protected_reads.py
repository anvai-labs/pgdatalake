"""Synthetic checks for the protected comparison receipt."""
import unittest
from unittest.mock import Mock, patch

from protected_reads import Comparison


class ProtectedReads(unittest.TestCase):
    def setUp(self):
        self.run_case = Comparison(False)
        for percent in (1, 90):
            for query in ("extra", "count(*)"):
                for pair, arm in self.run_case.schedule():
                    responses = [("GET", "data.parquet", 10)] if arm == "managed" else []
                    self.run_case.record(pair, percent, query, arm, {}, responses, percent * 101)

    def test_pairs(self):
        schedule = self.run_case.schedule()
        self.assertEqual(len(schedule), 8)
        self.assertEqual(schedule[2:6], [(1, "reference_rows"), (1, "managed"),
                                        (2, "managed"), (2, "reference_rows")])
        receipt = self.run_case.report()
        self.assertEqual(len(receipt["samples"]), 24)
        self.assertEqual(len(receipt["groups"]), 8)
        self.assertNotIn("client_ns", receipt["groups"][0])
        self.assertIsNone(receipt["cluster_peak_bytes"])

    def test_bad_receipts(self):
        row = self.run_case.samples[0]
        for invalid in ({"authorized": 100}, {"requests": 1}, {"pair": 2}):
            with patch.dict(row, invalid), self.assertRaises(AssertionError):
                self.run_case.report()
        self.run_case.samples.pop()
        with self.assertRaises(AssertionError):
            self.run_case.report()

    @patch("protected_reads.verify_limits", side_effect=ValueError("unexpected scope limits"))
    def test_limit_mismatch(self, verify):
        self.run_case.scope = Mock()
        reader = Mock()
        with self.assertRaises(ValueError):
            self.run_case.execute(reader, "query")
        reader.assert_not_called()

    @patch("protected_reads.verify_limits", return_value={})
    def test_peak_reset(self, verify):
        scope = self.run_case.scope = Mock()
        for first, last in [(999, 55), (55, 999)]:
            self.run_case.peak = 800
            scope.sample.side_effect = [dict(memory_peak=value, memory_current=10, cpu_usage_usec=1,
                                             events={"oom": 0, "oom_kill": 0})
                                        for value in (first, last)]
            with self.assertRaises(AssertionError):
                self.run_case.execute(lambda _: [], "query")

    @patch("protected_reads.verify_limits", return_value={"memory.swap.max": "0"})
    def test_metrics(self, verify):
        scope = self.run_case.scope = Mock()
        after = {"cpu_usage_usec": 75, "memory_peak": 999, "memory_current": 821,
                 "events": {"oom": 0, "oom_kill": 0}}
        scope.sample.side_effect = [{"cpu_usage_usec": 50, "memory_peak": 999}, after]
        with patch("protected_reads.time.monotonic_ns", side_effect=[100, 222]):
            rows, metrics = self.run_case.execute(lambda _: ["101"], "query")
        self.assertEqual(rows, ["101"])
        self.assertEqual(metrics, {"client_ns": 122, "server_cpu_us": 25})
        self.assertEqual(self.run_case.peak, 999)
        after["events"]["oom"] = 1
        scope.sample.side_effect = [{"cpu_usage_usec": 50, "memory_peak": 999}, after]
        with self.assertRaises(AssertionError):
            self.run_case.execute(lambda _: [], "query")
