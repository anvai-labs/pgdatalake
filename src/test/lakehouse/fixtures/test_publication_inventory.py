"""Controls for the catalog observations used by the publication smokes."""

import json
import unittest
from unittest.mock import patch

from publication_inventory import observe, snapshot_ids


class Inventory(unittest.TestCase):
    def test_reloads_after_publication_and_refuses_stale_head(self):
        def reply(head):
            return 200, json.dumps({"metadata": {
                "table-uuid": "a", "current-snapshot-id": head,
                "snapshots": [{"snapshot-id": i} for i in range(1, head + 1)]}})

        with patch("publication_inventory.catalog_request",
                   side_effect=[reply(1), reply(2), reply(1), (503, b"")]) as get:
            self.assertEqual(observe("/events", "a", 1), {1})
            self.assertEqual(observe("/events", "a", 2), {1, 2})
            self.assertRaises(ValueError, observe, "/events", "a", 2)
            self.assertRaises(RuntimeError, observe, "/events", "a", 2)
            self.assertEqual(get.call_count, 4)
            get.assert_called_with("GET", "/events")

    def test_exact_history_includes_noncurrent_snapshots(self):
        first = 9007199254740993
        table = {"table-uuid": "a", "current-snapshot-id": first + 1,
                 "snapshots": [{"snapshot-id": first}, {"snapshot-id": first + 1}]}
        self.assertEqual(snapshot_ids(table, "a"), {first, first + 1})
        self.assertEqual(snapshot_ids({"table-uuid": "a"}, "a"), set())
        self.assertRaises(ValueError, snapshot_ids, table, "b")
        for ids in ([first], [first + 1, first + 1], [float(first), first + 1]):
            broken = dict(table, snapshots=[{"snapshot-id": v} for v in ids])
            self.assertRaises(ValueError, snapshot_ids, broken, "a")


if __name__ == "__main__":
    unittest.main()
