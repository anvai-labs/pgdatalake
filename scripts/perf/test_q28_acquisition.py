"""Tests for the offline date-first acquisition and refresh accounting."""
from hashlib import sha256
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

import q28_acquisition as probe


class Acquisition(unittest.TestCase):
    def setUp(self):
        self.dates = [(1, 1999, 4), (3, 1999, 10), (4, 2000, 4)]
        self.returns = [(1, 7, 8), (3, 7, 8), (1, 7, None), (4, 7, 8)]
        prefix = [(900, 10), (0, 5)]
        full = prefix + [(10, 11), (21, 22)]
        self.days = Mock(return_value=[3, 1, 1, 4])
        self.skip = Mock(side_effect=AssertionError("unexpected key read"))
        self.files = [
            (prefix, full, lambda: [None, 4], self.skip),
            (prefix, full, self.days, lambda: [(7, 8), (7, 8), (None, 8), (7, 8)]),
        ]

    def replay(self):
        return probe.acquire((3, 4, (2, 4)), self.dates, self.returns, self.files)

    def test_weighted_count_and_avoided_work(self):
        result = self.replay()
        self.assertEqual(result["bounds"], [4, 4])
        self.assertEqual(result["payload"], 2 * 8 + 24 + 2 * 8)
        self.assertEqual(result["catalog_ranges"], 6)
        self.assertEqual(result["catalog_bytes"], 15 + 48)
        self.assertEqual(result["max_refresh_bytes"], 48)
        self.assertEqual(result["refresh_bounds"], [4, 4])
        self.assertEqual(result["refresh_ranges"], 4)
        self.assertEqual(self.days.call_count, 2)
        self.skip.assert_not_called()

    def test_inconsistent_reload(self):
        self.days.side_effect = [[3, 1, 1, 4], [3, 4, 4, 4]]
        self.assertIsNone(self.replay())

    def test_zero_with_complete_coverage(self):
        self.files[1] = (*self.files[1][:2], lambda: [4] * 4, self.skip)
        self.assertEqual(self.replay()["bounds"], [0, 0])
        self.skip.assert_not_called()

    def test_refuse_truncation_and_mismatched_traces(self):
        prefix, full, days, load = self.files.pop()
        self.assertIsNone(self.replay())
        for malformed in ((prefix[::-1], full, days, load), (prefix, full, lambda: days()[1:], load),
                          (prefix, full, days, lambda: [(7, 8)])):
            self.files = [self.files[0], malformed]
            self.assertIsNone(self.replay())

    def test_limits_and_domain(self):
        for name, limit in (("ROWS", 13), ("BUDGET", 56), ("PAIRS", 4)):
            with patch.object(probe, name, limit):
                self.assertEqual(self.replay()["bounds"], [4, 4])
            with patch.object(probe, name, limit - 1):
                self.assertIsNone(self.replay())
        self.dates[2] = self.dates[0]
        self.assertIsNone(self.replay())

    def test_pinned_receipt(self):
        from sf10_shapes import FIXTURES

        def load(name):
            return json.loads((FIXTURES / name).read_bytes())

        data = load("sf10-q28-acquisition.json")
        source = load("sf10-q28-overlap.json")
        sample = load("sf10-catalog-sample.json")
        self.assertEqual(data["probe_sha256"], sha256(Path(probe.__file__).read_bytes()).hexdigest())
        for name, digest in data["sources"].items():
            self.assertEqual(digest, sha256((FIXTURES / name).read_bytes()).hexdigest())
        self.assertEqual(set(data["sources"]), {"sf10-q28-overlap.json", "sf10-catalog-sample.json"})
        catalog = source["inputs"]["catalog_sales"]
        self.assertEqual(catalog["inventory_sha256"], sample["catalog_sales"]["inventory_sha256"])
        r = data["result"]
        self.assertEqual(r["bounds"], [source["result"]["reference"]] * 2)
        self.assertEqual(r["payload"], 8 * (source["result"]["dates"] + catalog["pin"]["file_count"])
                         + 24 * source["result"]["store_returns"]["distinct"])
        self.assertEqual(r["refresh_bounds"], r["bounds"])
        self.assertEqual(data["logical_budget"], probe.BUDGET)
        self.assertLessEqual(r["payload"], probe.BUDGET)
        self.assertEqual(r["eligible"], sample["cases"][1]["files_with_hits"])
        self.assertEqual(r["catalog_ranges"], sample["catalog_sales"]["ranges"] + 2 * r["eligible"])
        self.assertEqual(r["catalog_bytes"], sample["catalog_sales"]["range_body_bytes"]
                         + r["extra_bytes"])
        self.assertEqual(r["catalog_bytes"] + r["avoided_bytes"], catalog["range_body_bytes"])
        fixed = [source["inputs"][table] for table in ("date_dim", "store_returns")]
        self.assertEqual(r["catalog_ranges"] + sum(f["ranges"] for f in fixed), 188)
        self.assertEqual(r["catalog_bytes"] + sum(f["range_body_bytes"] for f in fixed), 51911955)
        self.assertEqual((r["refresh_ranges"], r["max_refresh_bytes"]), (4, 1117501))
