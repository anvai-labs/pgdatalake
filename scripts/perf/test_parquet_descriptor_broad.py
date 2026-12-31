"""Replay the two SF10 projections without a server or source extracts."""
import json
from pathlib import Path
import unittest

from parquet_descriptor_summary import TIMINGS, summarize


def waves(timed):
    path = Path(__file__).with_name("parquet_descriptor_broad_20261231.jsonl")
    records = [json.loads(line) for line in path.read_text().splitlines()]
    if timed:
        return records
    # Exercise the untimed format with the first round minus measurements.
    return [{k: v for k, v in r.items() if k not in TIMINGS}
            for r in records if r["round"] == 0]


def replay(records):
    return list(summarize(map(json.dumps, records)))


class BroadReplayTest(unittest.TestCase):
    def test_provider_work_and_strict_validation(self):
        cold = {"sales_ship_date": (40, 1_303_997), "returns_disjunction": (32, 220_817)}
        for i, wave in enumerate(waves(True)):
            with self.subTest(line=i + 1):
                n = wave["clients"]
                self.assertEqual(wave["ttl_sec"], 0)
                if wave["turn"] == 0:
                    gets, size = cold[wave["layout"]]
                    catalog, probes = 2, 3
                else:
                    # Even a full cache hit must retain every one-byte validation GET.
                    catalog = 1
                    gets = size = probes = 11
                self.assertEqual(wave["counts"], dict(GET=gets*n, catalog=catalog*n, HEAD=0, LIST=0))
                self.assertEqual(wave["probes"], probes*n)
                self.assertEqual(wave["bytes"], size*n)

    def test_per_reader_diagnostic_work(self):
        for i, wave in enumerate(waves(True)):
            if not wave["diagnostic"]:
                continue
            if wave["layout"] == "sales_ship_date":
                groups, offsets, copies = 8, 40, 613
            else:
                groups, offsets, copies = 16, 16, 256
            full = wave["mode"] == "full"
            for reader, work in enumerate(wave["work"]):
                with self.subTest(line=i + 1, reader=reader):
                    self.assertEqual(work["identities"], 0 if wave["mode"] == "off" else 8)
                    self.assertEqual(work["predicate_groups"], groups)
                    self.assertEqual(work["page_columns_built"], 16 * groups)
                    self.assertEqual(work["decoder_group_copies"], 32)
                    self.assertEqual(work["column_hits"], groups if full else 0)
                    self.assertEqual(work["offset_hits"], offsets if full else 0)
                    self.assertEqual(work["offset_locations_copied"], copies if full else 0)

    def test_complete_runs(self):
        for timed in (False, True):
            with self.subTest(timed=timed):
                records = waves(timed)
                self.assertEqual(len(records), 144 if timed else 48)
                cells = replay(records)
                self.assertEqual(len(cells), 32)
                self.assertEqual({(c["layout"], c["rows"]) for c in cells},
                                 {("sales_ship_date", 1354), ("returns_disjunction", 1230)})
                self.assertEqual({c["timed_samples"] for c in cells}, {3 if timed else 0})
                self.assertEqual({"wave_ms" in c for c in cells}, {timed})

    def test_require_every_pin_and_result_count(self):
        records = waves(False)
        for index in (0, -2, -1):  # cold, warm and diagnostic
            original = records[index]
            for field in ("source_sha256", "rows", "columns", "distinct_rows", "null_rows", "build"):
                for missing in (False, True):
                    with self.subTest(index=index, field=field, missing=missing):
                        records[index] = original.copy()
                        value = records[index].pop(field)
                        if not missing:
                            records[index][field] = "a" * 64 if isinstance(value, str) else value + 1
                        with self.assertRaises(ValueError):
                            replay(records)
            records[index] = original

    def test_incomplete_or_reordered_runs(self):
        records = waves(True)
        for count in (1, 2):
            with self.subTest(rounds=count), self.assertRaises(ValueError):
                replay(r for r in records if r["round"] < count)
        with self.assertRaises(ValueError):
            replay(records[:72])
        with self.assertRaises(ValueError):
            replay(records[72:] + records[:72])
        # Round two must reverse the four arms.
        records[12:24] = records[21:24] + records[18:21] + records[15:18] + records[12:15]
        with self.assertRaises(ValueError):
            replay(records)

    def test_only_third_turn_profiles_and_never_times(self):
        records = waves(True)
        for index, changes in ((0, dict(diagnostic=True)), (1, dict(work=records[2]["work"])),
                               (2, dict(first_ms=1)), (2, dict(wave_ms=1))):
            with self.subTest(index=index, changes=changes), self.assertRaises(ValueError):
                replay(records[:index] + [records[index] | changes] + records[index+1:])

    def test_require_warm_coverage_for_every_reader(self):
        records = waves(False)
        records[-1]["work"][-1].update(hits=7, parses=1, parsed=1)
        with self.assertRaisesRegex(ValueError, "footer"):
            replay(records)


if __name__ == "__main__":
    unittest.main()
