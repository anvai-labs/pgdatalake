"""Offline guards for the disposable PG19 pass capture."""
import unittest

from grouped_pass import decode
from grouped_scope import IntEquality, Scope


class Capture(unittest.TestCase):
    def setUp(self):
        key = Scope("role", "mode", "table", 501, "statement",
                    (IntEquality(2, 0), IntEquality(3, 1)))
        self.sample = key, 10, ((2, 8), (3, 7))

    def test_each_mask_uses_the_same_prefix(self):
        self.assertEqual(decode(self.sample, 10, bytes([1, 1, 6, 2])).masks, (257, 518))
        self.assertEqual(decode(self.sample, 8, bytes([1, 6])).masks, (1, 6))

    def test_bad_size_padding_or_counts_decline(self):
        for cap, data in ((0, b""), (True, b"xx"), (10, None), (10, bytes(3)),
                          (10, bytes([1, 4, 6, 2])), (10, bytes(4)),
                          (8, bytes([7, 6])), (9, bytes(4))):
            self.assertIsNone(decode(self.sample, cap, data))


class Sensitivity(unittest.TestCase):
    def test_interior_switch_and_zero_require_abstention(self):
        from grouped_pass import stable_path
        plans = {1: "A", 2: "B", 3: "A", 4: "A"}
        self.assertIsNone(stable_path(plans, (1, 3)))
        self.assertIsNone(stable_path(plans, (0, 1)))
        self.assertIsNone(stable_path(plans, (4, 6)))
        self.assertIsNone(stable_path(plans, (1, 0)))
        self.assertEqual(stable_path(plans, (3, 4)), "A")


class Receipt(unittest.TestCase):
    def test_scoped_forecasts_and_io(self):
        from collections import Counter
        import json

        from grouped_capture import ROOT
        from grouped_pass import stable_path

        report = json.loads((ROOT / "specs/lakehouse/modules/fixtures/tpcds-hotspots/stock-grouped-pass.json").read_text())
        self.assertEqual(report["setup"], dict(catalog=3, get=14, head=0, bytes=35643))
        self.assertEqual([(c["snapshot"], c["mode"]) for c in report["cases"]],
                         [(pin, mode) for pin in (501, 502) for mode in ("force_generic_plan", "force_custom_plan")])
        explain, work, actual = Counter(), Counter(), []
        for case in report["cases"]:
            explain.update(case["explain"])
            self.assertEqual(len(case["runs"]), 4)
            for run in case["runs"]:
                self.assertEqual((run["groups"], run["planned"], run["join_plan"]), (4096, [20, 20], 1))
                self.assertEqual(run["actual"], [2048 if case["snapshot"] == 501 else 1024, 64])
                work.update(run["io"])
            actual.extend(r["join_actual"] for r in case["runs"][2:])
        self.assertEqual(actual, [32, 32, 32, 32, 32, 0, 32, 0])
        self.assertEqual(dict(explain), dict(catalog=4, get=6, head=0, bytes=8492))
        self.assertEqual(dict(work), dict(catalog=16, get=160, head=0, bytes=505424))
        arms = report["arms"]
        self.assertEqual([arm["coverage"] for arm in arms], [None, 0, 2048, 4096])
        self.assertEqual(arms[0]["bounds"], [])
        self.assertEqual(arms[1]["bounds"], [[0, 64]] * 8)
        self.assertEqual(arms[2]["bounds"], [[16, 48] if n else [0, 32] for n in actual])
        self.assertEqual(arms[3]["bounds"], [[n, n] for n in actual])
        lookup = report["lookup"]
        self.assertEqual(lookup["through"], 64)
        self.assertEqual([(change["first"], change["path"][0]) for change in lookup["changes"]],
                         [(1, "Nested Loop"), (14, "Hash Join")])
        paths = {n: row["path"] for row in lookup["changes"] for n in range(row["first"], lookup["through"] + 1)}
        intervals = sorted({tuple(b) for arm in arms for b in arm["bounds"]})
        self.assertEqual(lookup["intervals"], [dict(bounds=list(b), stable=stable_path(paths, b)) for b in intervals])
