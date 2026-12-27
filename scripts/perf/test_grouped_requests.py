"""Object attribution is specific to the pinned local fixture."""
import json
from unittest import TestCase

from grouped_capture import ROOT
from grouped_requests import classify


class Requests(TestCase):
    def test_preserve_counts_and_body_bytes_by_class(self):
        paths = ["current.json", "501/metadata/snap-501.avro", "501/metadata/data.avro",
                 "501/data/part.parquet", "501/data/part.parquet"]
        calls = [("GET", "/warehouse/probe/sales/" + path) for path in paths]
        calls.append(("GET", "/v1/local/namespaces/probe/tables/sales"))
        responses = [(*call, size) for call, size in zip(calls, (3, 4, 5, 7, 8, 2), strict=True)]
        self.assertEqual(classify(calls, responses[::-1]),
                         dict(metadata=[1, 3], manifest_list=[1, 4], manifest=[1, 5],
                              parquet=[2, 15], catalog=[1, 2]))
        with self.assertRaises(ValueError):
            classify(calls, responses[:-1])

    def test_reject_unrecognized_pin_method_and_size(self):
        for method, path, size in (("GET", "502/data/part.parquet", 3), ("GET", "other.json", 1),
                                   ("HEAD", "current.json", 0), ("GET", "current.json", -1)):
            call = (method, "/warehouse/probe/sales/" + path)
            with self.assertRaises(ValueError):
                classify([call], [(*call, size)])

    def test_untimed_receipt(self):
        data = json.loads((ROOT / "specs/lakehouse/modules/fixtures/tpcds-hotspots/stock-grouped-requests.json").read_text())
        keys = {(c["source"], c["reuse"], c["mode"], c["guard"]) for c in data["cases"]}
        self.assertEqual(len(data["cases"]), 24)
        self.assertEqual(keys, {(s, r, m, g) for s in ("recorded", "dynamic")
                                for r in ("off", "statement")
                                for m in ("auto", "force_generic_plan", "force_custom_plan")
                                for g in (True, False)})
        dynamic_metadata = []
        for case in data["cases"]:
            for record in case["explain"] + case["execute"]:
                index = record["profile"]
                self.assertIs(type(index), int)
                self.assertIn(index, range(len(data["profiles"])))
                catalog, size = data["profiles"][index]["catalog"]
                self.assertIn(catalog, range(4))
                self.assertEqual(size, 1733 * catalog)
            self.assertEqual(len(case["explain"]), 6)
            self.assertEqual(len(case["execute"]), 6)
            for i, record in enumerate(case["explain"]):
                io = data["profiles"][record["profile"]]
                self.assertEqual(io["parquet"], [0, 0])
                if case["source"] == "recorded":
                    self.assertTrue(all(pair == [0, 0] for pair in io.values()))
                elif any(io[k][0] for k in ("metadata", "manifest_list", "manifest")):
                    self.assertEqual([io[k] for k in ("metadata", "manifest_list", "manifest")],
                                     [[1, 1655], [1, 1086], [1, 1505]])
                    dynamic_metadata.append((case["reuse"], case["mode"], case["guard"], i))
            for i, record in enumerate(case["execute"]):
                skipped = case["guard"] and i % 2 == 0
                self.assertEqual(record["rows"], 2048 if i % 2 else 0)
                self.assertEqual(record["loops"], int(not skipped))
                io = data["profiles"][record["profile"]]
                self.assertEqual(io["metadata"], [1, 1655])
                self.assertEqual(io["manifest_list"], [1, 1086])
                self.assertEqual(io["manifest"], [1, 1505])
                self.assertEqual(io["parquet"], [0, 0] if skipped else [7, 27083])
                self.assertGreaterEqual(io["catalog"][0], 1)
        self.assertEqual(dynamic_metadata, [("off", "force_generic_plan", False, 0)])
