"""The last 08d gate 1 comparison, including refusal at each limit."""
from hashlib import sha256
import json
from pathlib import Path
from zipfile import ZipFile
import unittest
from unittest.mock import patch

import q28_overlap as probe


class Q28(unittest.TestCase):
    dates = [(1, 1999, 4), (2, 1999, 10), (3, 1999, 11), (4, 1998, 4)]
    returns = [(1, 7, 8), (1, 7, 8), (1, None, 8), (2, 7, None), (3, 1, 2)]
    sales = [(2, 7, 8)] * 3 + [(2, 7, 9), (2, 9, 8), (4, 7, 8), (None, 7, 8)]

    def run_probe(self, rows=(4, 5, 7)):
        return probe.compare(rows, iter(self.dates), iter(self.returns), iter(self.sales))

    def test_strict_complete_key_across_dates(self):
        result = self.run_probe()
        self.assertEqual(result["store_returns"], dict(filtered=4, complete=2, distinct=1))
        self.assertEqual(result["catalog_sales"], dict(filtered=5, complete=5, distinct=3))
        self.assertEqual(result["shared_keys"], 1)
        self.assertEqual(result["bounds"], [6, 6])
        self.assertEqual(result["reference"], 6)

    def test_zero_and_incomplete(self):
        self.assertEqual(probe.compare((0, 0, 0), [], [], [])["bounds"], [0, 0])
        for rows in ((4, 5, 8), (4, 4, 7), (3, 5, 7)):
            self.assertIsNone(self.run_probe(rows))
        self.assertIsNone(probe.compare((2, 0, 0), [self.dates[0]] * 2, [], []))
        self.assertIsNone(probe.compare((0, 1, 0), [], [(1, True, 2)], []))

    def test_combined_limits_are_inclusive(self):
        for name, limit in (("ROWS", 16), ("KEYS", 4), ("PAIRS", 6)):
            with patch.object(probe, name, limit):
                self.assertEqual(self.run_probe()["reference"], 6)
            with patch.object(probe, name, limit - 1):
                self.assertIsNone(self.run_probe())

    def test_pinned_result(self):
        from sf10_shapes import ESTIMATES, FIXTURES, REPLAY, inventory, walk

        record = json.loads((FIXTURES / "sf10-q28-overlap.json").read_bytes())
        self.assertEqual(record["sql_sha256"], inventory()[27]["sql_sha256"])
        sf10 = json.loads(ESTIMATES.read_bytes())["scales"]["sf10"]
        pilot = json.loads((FIXTURES / "sf10-catalog-sample.json").read_bytes())
        for table, fields in (("date_dim", [1, 7, 9]), ("store_returns", [1, 4, 3]),
                              ("catalog_sales", [1, 4, 16])):
            src = record["inputs"][table]
            self.assertEqual(src["pin"], sf10["pins"][table])
            self.assertEqual(src["field_ids"], fields)
            if table in pilot:
                self.assertEqual(src["inventory_sha256"], pilot[table]["inventory_sha256"])
        self.assertLessEqual(sum(v["pin"]["physical_rows"] for v in record["inputs"].values()),
                             probe.ROWS)
        result = record["result"]
        self.assertLessEqual(sum(result[t]["distinct"] for t in ("store_returns", "catalog_sales")),
                             probe.KEYS)
        self.assertEqual(result["bounds"], [result["reference"]] * 2)
        self.assertLessEqual(result["reference"], probe.PAIRS)
        self.assertEqual(record["caps"], dict(rows=probe.ROWS, keys=probe.KEYS, pairs=probe.PAIRS))
        self.assertEqual(record["probe_sha256"], sha256(Path(probe.__file__).read_bytes()).hexdigest())
        for table in ("store_returns", "catalog_sales"):
            edge, = [e for e in sf10["estimates"] if e["query"] == 28 and e["fact"] == table]
            self.assertEqual(result["dates"], edge["domain_rows"])
            self.assertEqual(result[table]["filtered"], edge["held_out_pairs"])
            self.assertLessEqual(result[table]["distinct"], result[table]["complete"])
            self.assertLessEqual(result[table]["complete"], result[table]["filtered"])
        self.assertEqual(result["store_returns"]["distinct"], 256566)
        self.assertEqual(result["catalog_sales"]["distinct"], 1494206)
        self.assertEqual(result["shared_keys"], 12)

        # Only the test reads the earlier executor label.
        with ZipFile(REPLAY) as archive:
            run = next(r for r in map(json.loads, archive.read("sf10/executions.jsonl").splitlines())
                       if r["query"] == 28 and r["arm"] == "hash_control")
        nodes = list(walk(run["plan"]["Plan"]))
        self.assertEqual(nodes[11]["Hash Cond"],
                         "((catalog_sales.cs_item_sk = store_returns.sr_item_sk) AND "
                         "(catalog_sales.cs_bill_customer_sk = store_returns.sr_customer_sk))")
        node, = [n for n in run["reader_event"]["plan_rows"] if n["node"] == 11]
        self.assertEqual((node["actual_loops"], node["actual_rows"]), (1, result["reference"]))
