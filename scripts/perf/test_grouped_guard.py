"""Reconcile the isolated guard receipts without asserting a speedup."""
import json
from unittest import TestCase

from grouped_capture import ROOT
from grouped_guard import guard_slots, SkipSafety


class HostGuard(TestCase):
    def test_same_output_distinct_slots_in_either_order(self):
        for proof in ("deferred 17 6 17 3", "deferred 17 3 17 6"):
            self.assertEqual(guard_slots(proof, SkipSafety.VERIFIED, full_demand=True), (3, 6))

    def test_require_host_certification(self):
        proof = "deferred 2 3 2 1"
        for safety in (SkipSafety.UNKNOWN, SkipSafety.REQUIRED, None, 2):
            self.assertIsNone(guard_slots(proof, safety, full_demand=True))
        for demand in (None, False, 1):
            self.assertIsNone(guard_slots(proof, SkipSafety.VERIFIED, full_demand=demand))

    def test_decline_ambiguous_or_invalid_descriptors(self):
        for proof in ("unknown", "deferred 1 2 3 4", "deferred 1 2 1 2", "deferred 0 1 0 2",
                      "deferred 1 2 1 0", "deferred 1 2 1 -1", "deferred 1 2 1 4294967297",
                      "deferred 1 2 1 3 extra", "deferred 1 2 1", "deferred 1 2 1 3;"):
            with self.subTest(proof=proof):
                self.assertIsNone(guard_slots(proof, SkipSafety.VERIFIED, full_demand=True))


class GuardReceipt(TestCase):
    def test_matched_workloads(self):
        path = ROOT / "specs/lakehouse/modules/fixtures/tpcds-hotspots/stock-grouped-guard.json"
        receipts = json.loads(path.read_text())
        self.assertEqual(set(receipts), {"loaded", "repeat"})
        modes = ("force_generic_plan", "force_custom_plan", "auto")
        patterns = ("0000000000", "1000000000", "0000000001", "0101010101", "1111111111")
        for receipt in receipts.values():
            self.assertEqual([(c["mode"], c["pattern"]) for c in receipt["cases"]],
                             [(m, p) for m in modes for p in patterns])
            blocks = []
            for case in receipt["cases"]:
                self.assertEqual(len(case["pairs"]), 3)
                for index, pair in enumerate(case["pairs"]):
                    self.assertEqual(list(pair), ["guard", "base"] if index == 1 else ["base", "guard"])
                    for arm, block in pair.items():
                        blocks.append(block)
                        conflicts = case["pattern"].count("1") if arm == "guard" else 0
                        self.assertEqual(block["catalog"], 10)
                        self.assertEqual(block["get"], 100 - 7 * conflicts)
                        self.assertEqual(block["bytes"], 313290 - 27083 * conflicts)
                        self.assertEqual(block["head"], 0)
                        self.assertEqual(block["generic"] + block["custom"], 10)
                        if case["mode"] == "auto":
                            early = arm == "guard" and "1" in case["pattern"][:5]
                            expected = (11, 10) if early else (6, 5)
                        else:
                            expected = (1, 0) if case["mode"] == "force_generic_plan" else (10, 10)
                        self.assertEqual((block["plans"], block["custom"]), expected)
                        for field in ("planner_cpu_ns", "planner_ns", "run_ns", "client_ns"):
                            self.assertGreater(block[field], 0)
            self.assertLess(sum(b["client_ns"] for b in blocks), receipt["pass_ns"])
            all_io = receipt["setup"] + [receipt["checks"]] + blocks
            for key, total in dict(catalog=908, get=7971, head=0, bytes=24159330).items():
                self.assertEqual(sum(b[key] for b in all_io), total)
