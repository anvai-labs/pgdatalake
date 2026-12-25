"""Replay the SF10 return joins and concurrent-wave evidence offline."""

import json
from pathlib import Path
from statistics import median
import unittest
import zipfile


FIXTURES = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
GAP = FIXTURES / "sf10-gap"
MODES = ["native", "distinct", "counts"]
CASES = [
    ("store_returns", "sr_returned_date_sk"),
    ("web_returns", "wr_returned_date_sk"),
    ("catalog_returns", "cr_returned_date_sk"),
    ("store_returns", "sr_hdemo_sk"),
]


def span(values):
    ends = f"({min(values):.0f}–{max(values):.0f})"
    return f"{median(values):.0f} {ends}" if len(values) == 3 else ends


class JoinHoldout(unittest.TestCase):
    def check_refresh(self, rows, fact, key, dim, dk, predicate):
        self.assertEqual(len(rows), 2)
        for side, table, columns in [(rows[0], fact, [key]), (rows[1], dim, [dk, predicate])]:
            self.assertEqual([r["column_name"] for r in side], columns)
            for r in side:
                self.assertEqual(r["snapshot_id"], int(self.plans["pins"][table][1]))
                self.assertEqual(r["files_read"], self.plans["inputs"][table]["total-data-files"])
                self.assertEqual(r["live_rows"], self.plans["inputs"][table]["total-records"])

    def test_holdout(self):
        with zipfile.ZipFile(GAP / "join-holdout.zip") as archive:
            self.plans = json.loads(archive.read("plans.json"))
            timing = json.loads(archive.read("waves.json"))
        for field in ("binary", "source", "inputs", "pins", "settings", "version"):
            self.assertEqual(timing[field], self.plans[field])
        pins = json.loads((FIXTURES / "tpcds-hotspots/managed-projection-screen-sf10.json")
                          .read_text())["pins"]
        tables = {t for t, _ in CASES} | {"date_dim", "household_demographics"}
        self.assertEqual(set(self.plans["pins"]), tables)
        for t in tables:
            self.assertEqual(self.plans["pins"][t], [pins[t]["uuid"], pins[t]["pin"]])
            self.assertEqual(self.plans["inputs"][t]["deletes"], 0)
        for setting in ("autovacuum", "lakehouse.join_key_pruning", "lakehouse.rowgroup_pruning"):
            self.assertEqual(self.plans["settings"][setting], "on")
        self.assertEqual(self.plans["settings"]["max_parallel_workers_per_gather"], "0")
        cases = self.plans["cases"]
        self.assertEqual([(c["fact"], c["key"]) for c in cases], CASES)
        results = {}
        for c in cases:
            table, key = c["fact"], c["key"]
            dim, dk, predicate = c["dimension"], c["dimension_key"], c["filter"]
            if key == "sr_hdemo_sk":
                self.assertEqual((dim, dk, predicate), ("household_demographics", "hd_demo_sk", "hd_dep_count"))
                values = [0, 2, 9]
            else:
                self.assertEqual((dim, dk, predicate), ("date_dim", "d_date_sk", "d_year"))
                values = [1999, 2002, 2005]
            self.check_refresh(c["refresh"], table, key, dim, dk, predicate)
            groups = dict(c["groups"])
            self.assertEqual(len(groups), len(c["groups"]))
            self.assertEqual(sum(groups.values()), self.plans["inputs"][table]["total-records"])
            self.assertEqual({v for v, _ in c["selected"]}, set(values))
            self.assertEqual([(r["value"], r["mode"]) for r in c["plans"]],
                             [(v, "native") for v in values] +
                             [(v, m) for v in values for m in MODES[1:]])
            for r in c["plans"]:
                v = r["value"]
                sql = (f"SELECT count(*), sum({key}) FROM {table} JOIN {dim} "
                       f"ON {key}={dk} WHERE {predicate}={v}")
                self.assertEqual(r["sql"], sql)
                keys = [k for value, k in c["selected"] if value == v and k is not None]
                n = sum(groups.get(k, 0) for k in keys)
                total = sum(k * groups.get(k, 0) for k in keys) if n else None
                results[sql] = [n, total]
                self.assertEqual(n == 0, v == 2005)
                join, = r["plan"]["Plans"]
                self.assertEqual((join["Node Type"], join["Actual Rows"], join["Actual Loops"]),
                                 ("Hash Join", n, 1))
                self.assertTrue(join["Plans"][0]["Iceberg completed join bound"])
                if r["mode"] == "counts":
                    self.assertEqual(join["Plan Rows"], max(1, n))
        waves = timing["waves"]
        self.assertEqual([(w["profile"], w["trial"], w["mode"]) for w in waves], [
            (p, i, m) for p in ("solo", "mixed", "same") for i in range(3)
            for m in MODES[i:] + MODES[:i] if (p, i, m) != ("solo", 0, "native")])
        for w in waves:
            profile, mode = w["profile"], w["mode"]
            self.assertEqual(len(w["workers"]), 1 if profile == "solo" else 2)
            self.assertEqual(w["waiting_samples"] > 0, profile == "same" and mode != "native")
            self.assertEqual(min(a["start"] for a in w["workers"]), 0)
            for index, a in enumerate(w["workers"]):
                other = profile == "mixed" and index == 1
                expected = cases[1]["plans"][1] if other else cases[0]["plans"][0]
                self.assertEqual(a["sql"], expected["sql"])
                self.assertEqual(a["mode"], "native" if other else mode)
                self.assertEqual(a["result"], results[a["sql"]])
                stamps = [a[k] for k in ("start", "refreshed", "done", "stop")]
                self.assertEqual(stamps, sorted(stamps))
                if a["mode"] == "native":
                    self.assertEqual(a["refresh"], [])
                else:
                    self.check_refresh(a["refresh"], *CASES[0], "date_dim", "d_date_sk", "d_year")

        note = (GAP / "join-holdout.md").read_text()
        for mode in MODES:
            records = [r for c in cases for r in c["plans"] if r["mode"] == mode]
            times = [r["planning_ms"] for r in records]
            joins = [r["plan"]["Plans"][0] for r in records]
            errors = [max(j["Plan Rows"] / j["Actual Rows"], j["Actual Rows"] / j["Plan Rows"])
                      for j in joins if j["Actual Rows"]]
            self.assertEqual(len(errors), 9)
            self.assertIn(f"| {mode.title()} | {median(errors):.2f} | {max(errors):.2f} | "
                          f"{median(times):.4f} ({min(times):.3f}–{max(times):.3f}) |", note)
            for profile in ("solo", "mixed", "same"):
                batches = [w["workers"] for w in waves
                           if w["profile"] == profile and w["mode"] == mode]
                elapsed = [max(a["stop"] for a in batch) / 1e6 for batch in batches]
                cpu = [sum(a["cpu_ticks"] for a in batch) * 1000 / timing["hz"] / len(batch)
                       for batch in batches]
                self.assertIn(f"| {profile.title()} | {mode.title()} | {span(elapsed)} | "
                              f"{span(cpu)} |", note)


if __name__ == "__main__":
    unittest.main()
