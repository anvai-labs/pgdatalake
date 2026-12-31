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

    def test_one_torn_reader_before_medians(self):
        for section, key, value in (
                ("memory", "charged", -1), ("memory", "charged", 1),
                ("memory", "entries", 0), ("memory", "resident", None),
                ("work", "evictions", -1), ("work", "lookup_locks", False),
                ("work", "lookup_locks", None),
                ("work", "matches", 7), ("work", "offset_hits", None)):
            records = waves(True)
            reader = records[-1][section][-1]
            if value is None:
                del reader[key]
            else:
                reader[key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                replay(records)

    def test_check_every_request_wave(self):
        for turn, key, value in ((0, "HEAD", -1), (0, "catalog", 0), (0, "probes", 129), (0, "bytes", 2),
                                 (1, "probes", 43), (2, "bytes", 45), (2, "GET", 45)):
            records = waves(True)
            wave = records[-3 + turn]
            target = wave["counts"] if key in wave["counts"] else wave
            target[key] = value
            with self.subTest(turn=turn, key=key), self.assertRaises(ValueError):
                replay(records)
        records = waves(True)
        # A whole extra validation request is internally consistent, but
        # changes the diagnostic compared to off in the same round.
        records[-1]["counts"]["GET"] += 1
        records[-1]["probes"] += 1
        records[-1]["bytes"] += 1
        with self.assertRaises(ValueError):
            replay(records)
        records = waves(True)
        records[-3]["counts"]["GET"] += 1  # cold range work may vary
        self.assertEqual(len(replay(records)), 32)

    def test_cold_body_totals(self):
        for gets, size in ((40, 4), (40, 76), (3, 3), (0, 0)):
            records = waves(False)
            records[0]["counts"]["GET"] = gets
            records[0].update(bytes=size, probes=min(3, gets))
            with self.subTest(gets=gets, size=size), self.assertRaises(ValueError):
                replay(records)

    def test_missing_validation_even_when_all_modes_agree(self):
        for turn in (1, 2):
            for missing in (13, 44):
                records = waves(False)
                # Leave fewer than eight probes per reader in every arm.
                for wave in records[-12 + turn::3]:
                    wave["counts"]["GET"] -= missing
                    wave["probes"] -= missing
                    wave["bytes"] -= missing
                with self.subTest(turn=turn, missing=missing), self.assertRaises(ValueError):
                    replay(records)

    def test_only_full_can_hit_optional_indexes(self):
        for mode in ("off", "shadow", "footer"):
            for key in ("column_hits", "offset_hits", "bloom_hits"):
                records = waves(False)
                wave = next(w for w in records if w["diagnostic"] and w["mode"] == mode
                            and w["clients"] == 4)
                wave["work"][-1][key] = 1
                with self.subTest(mode=mode, key=key), self.assertRaises(ValueError):
                    replay(records)

    def test_off_cannot_change_retention(self):
        for key in ("evictions", "admissions"):
            records = waves(False)
            records[2]["work"][0][key] = 1
            with self.subTest(key=key), self.assertRaises(ValueError):
                replay(records)
        records = waves(False)
        records[-1]["memory"][-1].update(resident=1, charged=1, entries=1)
        with self.assertRaises(ValueError):
            replay(records)

    def test_reject_bad_timing_before_medians(self):
        for key, value in (("first_ms", float("nan")), ("cpu_ms", float("inf")),
                           ("wave_ms", 0), ("rss", -1), ("complete_ms", 0.01)):
            records = waves(True)
            records[-2][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                replay(records)


if __name__ == "__main__":
    unittest.main()
