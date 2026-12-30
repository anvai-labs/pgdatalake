import copy
import json
from pathlib import Path
import unittest

from auto_growth_receipt import compare_arms, summarize


def sample(pair, mode, seconds, attempts):
    return {"pair": pair, "growth": mode, "elapsed_seconds": seconds,
            "row_count": 1, "sha256": "e" * 64,
            "wire": {"counts": {"s3/parquet/range/attempts": attempts,
                                "s3/parquet/range/206": attempts,
                                "catalog/get/attempts": 2, "catalog/get/200": 2},
                     "response_body_bytes": {"s3/parquet/range": 400, "catalog/get": 20}}}


class WindowReceiptTest(unittest.TestCase):
    def setUp(self):
        self.samples = [sample(pair, mode, time, gets) for pair in range(1, 4)
                        for mode, time, gets in (("off", 4, 4), ("on", 2, 6), ("auto", 3, 4))]

    def report(self, samples):
        return compare_arms(samples, pairs=3, row_count=1, digest="e" * 64)

    def test_archetypes_on_matched_observations(self):
        result = self.report(self.samples)
        self.assertEqual(result["choice"], {"cost": "auto", "balanced": "auto", "latency": "on"})
        self.assertEqual(result["modes"]["off"]["s3_attempts"], [4, 4, 4])
        self.assertEqual(result["modes"]["auto"]["parquet_bytes"], [400, 400, 400])

    def test_unmatched_pairs_or_results_fail(self):
        for field, value in (("pair", 2), ("sha256", "a" * 64), ("row_count", 2),
                             ("elapsed_seconds", 0), ("elapsed_seconds", float("nan"))):
            samples = copy.deepcopy(self.samples)
            samples[0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.report(samples)
        with self.assertRaises(ValueError):
            self.report(self.samples[1:])

    def test_rejects_whole_parquet_and_unattributed_response_bytes(self):
        for body_only in (False, True):
            samples = copy.deepcopy(self.samples)
            wire = samples[0]["wire"]
            if not body_only:
                wire["counts"].update({"s3/parquet/get/attempts": 1, "s3/parquet/get/200": 1})
            wire["response_body_bytes"]["s3/parquet/get"] = 100_000_000
            with self.subTest(body_only=body_only), self.assertRaises(ValueError):
                self.report(samples)

    def test_sparse_wire_receipt_requires_a_live_attempt_for_each_body(self):
        for kind in ("zero requests", "missing byte counter", "unknown route", "too few bytes"):
            samples = copy.deepcopy(self.samples)
            wire = samples[0]["wire"]
            if kind == "zero requests":
                wire["counts"].update({"catalog/get/attempts": 0, "catalog/get/200": 0})
            elif kind == "missing byte counter":
                del wire["response_body_bytes"]["catalog/get"]
            elif kind == "unknown route":
                wire["counts"].update({"s3/unknown/get/attempts": 1, "s3/unknown/get/200": 1})
                wire["response_body_bytes"]["s3/unknown/get"] = 1
            else:
                wire["response_body_bytes"]["s3/parquet/range"] = 1
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.report(samples)

    def test_refuses_failures_and_unaccounted_requests(self):
        for extra in ({"s3/parquet/range/403": 1}, {"s3/parquet/range/attempts": 5},
                      {"s3/parquet/put/attempts": 1, "s3/parquet/put/200": 1}):
            samples = copy.deepcopy(self.samples)
            samples[0]["wire"]["counts"].update(extra)
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                self.report(samples)


class BankedWindowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        module = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
        cls.events = [json.loads(line) for line in
                      (module / "auto-growth-guarded-q9.ndjson").read_bytes().splitlines()]

    def test_all_pins_and_arms_from_banked_run(self):
        report = summarize(self.events)
        self.assertEqual(report["configuration"]["settings"]["work_mem"], "4MB")
        self.assertEqual(len(report["cells"]), 4)
        for cell in report["cells"]:
            self.assertEqual(cell["result_rows"], 1)
            modes = cell["modes"]
            self.assertEqual(modes["auto"]["parquet_bytes"], modes["off"]["parquet_bytes"])
            self.assertTrue(all(a < b for a, b in zip(modes["auto"]["parquet_ranges"],
                                                       modes["off"]["parquet_ranges"])))

    def test_current_bypass_requires_zero_and_no_legacy_switch(self):
        events = copy.deepcopy(self.events)
        settings = next(e["settings"] for e in events if e["kind"] == "config")
        settings["lakehouse.cache_max_bytes_kb"] = "0"
        with self.assertRaises(ValueError):
            summarize(events)
        del settings["lakehouse.cache_enabled"]
        summarize(events)
        settings["lakehouse.cache_max_bytes_kb"] = "262144"
        with self.assertRaises(ValueError):
            summarize(events)

    def test_rejects_different_oracle_sql_and_backend(self):
        for kind, field, value in (("pins", "sql_sha256", "c" * 64),
                                   ("sample", "backend_pid", 0)):
            events = copy.deepcopy(self.events)
            record = next(e for e in events if e["kind"] == kind)
            target = record["oracle"] if kind == "pins" else record
            target[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                summarize(events)


if __name__ == "__main__":
    unittest.main()
