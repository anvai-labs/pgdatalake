"""Offline replay of local descriptor studies at reference prices."""
import json
from pathlib import Path
import subprocess
import sys
import unittest

from aws_cost import estimate


ROOT = Path(__file__).resolve().parent
SAME = ROOT / "parquet_descriptor_same_20261231"
BROAD = ROOT / "parquet_descriptor_broad_20261231"


def load_study(stem):
    raw = stem.with_suffix(".jsonl").read_bytes()
    waves = [json.loads(line) for line in raw.splitlines()]
    report = json.loads(stem.with_suffix(".cost.json").read_bytes())
    return raw, waves, report


class DescriptorCostTest(unittest.TestCase):
    def check_cost(self, waves, report):
        # The summary checks the wave order. A cost block covers the whole
        # series, including its untimed diagnostic and connection overhead.
        blocks = report["blocks"]
        self.assertEqual(len(waves), 3 * len(blocks))
        for i, block in enumerate(blocks):
            cold, warm, diagnostic = series = waves[3*i:3*i+3]
            self.assertEqual(block["q"], f"{cold['layout']}/{cold['clients']}/{cold['round']}")
            self.assertEqual(block["arm"], cold["mode"])
            self.assertEqual((block["phase"], block["basis"], block["status"]),
                             ("series", "proxy", "ok"))
            self.assertTrue(diagnostic["diagnostic"])
            for wave in (cold, warm):
                self.assertTrue(0 < wave["first_ms"] <= wave["complete_ms"] <= wave["wave_ms"])
                self.assertGreater(wave["cpu_ms"], 0)
                self.assertGreater(wave["rss"], 0)
            timed_ns = sum(round(w["wave_ms"] * 1_000_000) for w in (cold, warm))
            self.assertGreater(block["elapsed_ns"], timed_ns)
            for op in ("GET", "HEAD", "LIST"):
                counts = [w["counts"][op] for w in series]
                self.assertTrue(all(type(n) is int and n >= 0 for n in counts))
                self.assertEqual(block[op.lower()], sum(counts), (block["q"], block["arm"], op))

        # Use the pass and block clocks from the receipt, never the sum of
        # wave times. Replay at the runner's default reference rates.
        self.assertGreater(report["unallocated_ns"], 0)
        expected = estimate(report["measured_ns"], blocks)
        self.assertEqual(report, dict(expected, shape_basis="reference_only"))

    def check_study(self, stem, count):
        raw, waves, report = load_study(stem)
        self.assertEqual(len(waves), count)
        summary = subprocess.check_output(
            [sys.executable, "-B", ROOT / "parquet_descriptor_summary.py"], input=raw)
        self.assertEqual(summary, stem.with_suffix(".csv").read_bytes())
        self.check_cost(waves, report)
        return waves

    def test_same_receipt(self):
        self.check_study(SAME, 216)

    def test_broad_receipt(self):
        self.check_study(BROAD, 144)

    def test_section_lookup_pressure(self):
        def replay(name, count):
            waves = self.check_study(ROOT / f"parquet_descriptor_locks_20261231_{name}", count)
            self.assertEqual(len({w["build"] for w in waves}), 1)
            return waves

        before = replay("control", 216)
        after = replay("candidate", 216)
        broad = replay("broad", 144)
        self.assertNotEqual(before[0]["build"], after[0]["build"])
        self.assertEqual(after[0]["build"], broad[0]["build"])
        # Every deterministic field must agree except the lookup count
        # for full-mode pressure diagnostics, across all three rounds.
        changed = 0
        for old, new in zip(before, after, strict=True):
            for wave in (old, new):
                for key in ("build", "load", "first_ms", "complete_ms", "cpu_ms", "rss", "wave_ms"):
                    wave.pop(key, None)
            if old["layout"] == "constrained" and old["mode"] == "full" and old["diagnostic"]:
                for left, right in zip(old["work"], new["work"], strict=True):
                    self.assertEqual((left.pop("lookup_locks"), right.pop("lookup_locks")), (72, 8))
                    changed += 1
            self.assertEqual(old, new)
        self.assertEqual(changed, 15)

    def test_diagnostic_attempts_belong_to_their_series(self):
        _, waves, report = load_study(SAME)
        # Keep the launch total and all timed waves intact.
        waves[2]["counts"]["GET"] -= 1
        waves[5]["counts"]["GET"] += 1
        with self.assertRaises(AssertionError):
            self.check_cost(waves, report)

    def test_invalid_timed_wave(self):
        _, waves, report = load_study(SAME)
        warm = waves[1]
        for key, value in (("first_ms", 0), ("complete_ms", warm["wave_ms"] + 1),
                           ("cpu_ms", 0), ("rss", 0)):
            with self.subTest(key=key), self.assertRaises(AssertionError):
                self.check_cost([waves[0], warm | {key: value}, *waves[2:]], report)

    def test_reject_internally_consistent_repricing(self):
        _, waves, report = load_study(SAME)
        blocks = report["blocks"]
        elapsed = report["measured_ns"]
        for reason, changed in (
                ("discount", estimate(elapsed, blocks, profile=dict(report["profile"], spot_usd_hour=0.1))),
                ("no setup", estimate(sum(b["elapsed_ns"] for b in blocks), blocks)),
                ("missing series", estimate(elapsed, blocks[:-1])),
                ("wrong arm", estimate(elapsed, [dict(blocks[0], arm="full"), *blocks[1:]])),
                ("short interval", estimate(elapsed, [dict(blocks[0], elapsed_ns=1), *blocks[1:]]))):
            with self.subTest(reason=reason), self.assertRaises(AssertionError):
                self.check_cost(waves, dict(changed, shape_basis="reference_only"))


if __name__ == "__main__":
    unittest.main()
