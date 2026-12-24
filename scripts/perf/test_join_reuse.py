"""Replay the pinned return-item comparisons without executing timed work."""

import hashlib
import json
from pathlib import Path
from statistics import median
import unittest
import zipfile


GAP = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures/sf10-gap"
MODES = ["native", "distinct", "counts"]


def digest(rows):
    return hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()


def span(values):
    return f"{median(values):.0f} ({min(values):.0f}–{max(values):.0f})"


class JoinReuse(unittest.TestCase):
    def check_refresh(self, run, step):
        if step["mode"] == "native":
            self.assertEqual(step["refresh"], [])
            return
        fact, dim = step["refresh"]
        for side, table, keys in [(fact, "store_returns", ["sr_returned_date_sk"]),
                                  (dim, "date_dim", ["d_date_sk", "d_year"])]:
            self.assertEqual([r["column_name"] for r in side], keys)
            for r in side:
                self.assertEqual(r["snapshot_id"], int(run["pins"][table][1]))
                self.assertEqual(r["live_rows"], run["inputs"][table]["total-records"])
                self.assertEqual(r["files_read"], run["inputs"][table]["total-data-files"])

    def test_session(self):
        with zipfile.ZipFile(GAP / "join-session.zip") as z:
            run = json.loads(z.read("session.json"))
        with zipfile.ZipFile(GAP / "join-reuse.zip") as z:
            control = json.loads(z.read("groups.json"))
        for field in ("pins", "inputs", "queries", "settings"):
            self.assertEqual(run[field], control[field])
        modes = ["native", "refresh", "session"]
        self.assertEqual([case["mode"] for case in run["cases"]], modes)
        self.assertEqual([case["mode"] for case in run["trials"]],
                         [m for i in range(3) for m in modes[i:] + modes[:i]])
        for case in run["cases"] + run["trials"]:
            mode = case["mode"]
            self.assertEqual(case["session"], "on" if mode == "session" else "off")
            self.assertEqual(len(case["transactions"]), 5)
            for i, tx in enumerate(case["transactions"]):
                collect = mode == "refresh" or (mode == "session" and i == 0)
                self.check_refresh(run, dict(tx, mode="counts" if collect else "native"))
                if "elapsed_ns" in case:
                    self.assertEqual(tx["digest"], digest(control["refs"][i]["rows"]))
                    continue
                self.assertEqual(tx["locks"], 2 if collect else 0)
                join = tx["plan"]
                while join["Node Type"] != "Hash Join":
                    join, = join["Plans"]
                self.assertEqual((join["Actual Loops"], join["Actual Rows"]),
                                 (1, control["calendar"][i][-1]))
                self.assertEqual(join["Plan Rows"] == join["Actual Rows"], mode != "native")

        note = (GAP / "join-session.md").read_text()
        for mode in modes:
            trials = [r for r in run["trials"] if r["mode"] == mode]
            refresh = span([sum(tx["refresh_ns"] for tx in r["transactions"]) / 1e6
                            for r in trials]) if mode != "native" else "—"
            elapsed = span([r["elapsed_ns"] / 1e6 for r in trials])
            cpu = span([r["cpu_ticks"] * 1000 / run["hz"] for r in trials])
            self.assertIn(f"| {mode.title()} | {refresh} | {elapsed} | {cpu} |", note)

    def test_capture(self):
        with zipfile.ZipFile(GAP / "join-capture.zip") as z:
            run = json.loads(z.read("capture.json"))
        with zipfile.ZipFile(GAP / "join-reuse.zip") as z:
            control = json.loads(z.read("groups.json"))
        for field in ("pins", "inputs", "queries"):
            self.assertEqual(run[field], control[field])
        self.assertEqual(run["settings"], dict(control["settings"], temp_file_limit="256MB"))
        modes = ["native", "refresh", "capture"]
        self.assertEqual([case["mode"] for case in run["cases"]], modes)
        self.assertEqual([case["mode"] for case in run["trials"]],
                         [m for i in range(3) for m in modes[i:] + modes[:i]])
        for case in run["cases"] + run["trials"]:
            mode = case["mode"]
            self.assertEqual(case["session"], "off" if mode == "native" else "on")
            self.assertEqual(case["capture"], "on" if mode == "capture" else "off")
            self.assertEqual(case["sums"], run["cases"][0]["sums"])
            self.check_refresh(run, dict(case, mode="counts" if mode == "refresh" else "native"))
            self.assertEqual(len(case["transactions"]), 5)
            if "elapsed_ns" in case:
                self.assertLess(0, case["collection_ns"])
                self.assertLess(case["collection_ns"], case["elapsed_ns"])
                self.assertEqual([tx["digest"] for tx in case["transactions"]],
                                 [digest(ref["rows"]) for ref in control["refs"]])
                continue
            self.assertEqual(case["locks"], 2 if mode == "refresh" else 0)
            for tx, row in zip(case["transactions"], control["calendar"]):
                self.assertEqual(tx["locks"], 0)
                join = tx["plan"]
                while join["Node Type"] != "Hash Join":
                    join, = join["Plans"]
                self.assertEqual((join["Actual Loops"], join["Actual Rows"]), (1, row[-1]))
                self.assertEqual(join["Plan Rows"] == row[-1], mode != "native")

        note = (GAP / "join-capture.md").read_text()
        for mode in modes:
            trials = [r for r in run["trials"] if r["mode"] == mode]
            initial = span([r["collection_ns"] / 1e6 for r in trials])
            elapsed = span([r["elapsed_ns"] / 1e6 for r in trials])
            cpu = span([r["cpu_ticks"] * 1000 / run["hz"] for r in trials])
            self.assertIn(f"| {mode.title()} | {initial} | {elapsed} | {cpu} |", note)

    def test_profile(self):
        with zipfile.ZipFile(GAP / "join-profile.zip") as z:
            run = json.loads(z.read("profile.json"))
        with zipfile.ZipFile(GAP / "join-capture.zip") as z:
            prior = json.loads(z.read("capture.json"))
        with zipfile.ZipFile(GAP / "join-reuse.zip") as z:
            control = json.loads(z.read("groups.json"))
        for field in ("pins", "inputs", "queries", "settings"):
            self.assertEqual(run[field], prior[field])
        modes = ["native", "counts", "sorted"]
        self.assertEqual([r["mode"] for r in run["cases"]], modes + ["unpruned"])
        for case in run["cases"]:
            mode = case["mode"]
            self.assertEqual(len(case["plans"]), 5)
            hashed = mode in ("counts", "unpruned")
            self.assertLess(sum(rec["planning_ms"] for rec in case["plans"]), 4)
            written = sum(rec["plan"]["Temp Written Blocks"] for rec in case["plans"])
            self.assertEqual(written, 0 if hashed else 3744)
            above = 0
            for rec, row in zip(case["plans"], control["calendar"]):
                root = rec["plan"]
                upper, = root["Plans"]
                lower, = upper["Plans"]
                join, = lower["Plans"]
                self.assertEqual((join["Node Type"], join["Actual Loops"], join["Actual Rows"]),
                                 ("Hash Join", 1, row[-1]))
                self.assertEqual(join["Plan Rows"] == row[-1], mode != "native")
                above += root["Actual Total Time"] - join["Actual Total Time"]
                self.assertEqual((root["Node Type"], root["Actual Rows"]), ("Limit", 100))
                scan = join["Plans"][0]
                self.assertEqual(scan["Relation Name"], "store_returns")
                self.assertEqual(scan["Actual Rows"], run["inputs"]["store_returns"]["total-records"])
                self.assertEqual(scan["Iceberg row groups pruned"], 0)
                self.assertEqual(bool(scan.get("Iceberg completed join bound")), mode != "unpruned")
                self.assertEqual((scan["Actual Loops"], scan["Iceberg row groups examined"]), (1, 6))
                if not hashed:
                    self.assertEqual(upper["Actual Rows"], 100)
                    self.assertTrue(636 <= lower["Actual Rows"] <= 1105)
                    self.assertEqual(upper["Strategy"], "Sorted")
                    self.assertEqual(lower["Sort Method"], "external merge")
                else:
                    self.assertTrue(50888 <= lower["Actual Rows"] <= 67807)
                    self.assertEqual((lower["Strategy"], lower["HashAgg Batches"]), ("Hashed", 1))
                    self.assertEqual(upper["Sort Method"], "top-N heapsort")

            if mode != "unpruned":
                self.assertEqual(round(above), {"native": 158, "counts": 603, "sorted": 169}[mode])

        order = []
        for i in range(3):
            order.extend(["capture", "plain"] if i == 1 else ["plain", "capture"])
            order.extend(modes[i:] + modes[:i])
        self.assertEqual([r["mode"] for r in run["trials"]], order)
        for r in run["trials"]:
            if r["mode"] in modes:
                self.assertEqual(r["digests"], [digest(ref["rows"]) for ref in control["refs"]])
            else:
                self.assertEqual(r["sums"], prior["cases"][0]["sums"])
        for start in range(0, len(order), 5):
            batch = {r["mode"]: r for r in run["trials"][start:start + 5]}
            for other in ("native", "sorted"):
                self.assertGreater(batch["counts"]["cpu_ticks"], batch[other]["cpu_ticks"])
            for other in ("native", "counts"):
                self.assertGreater(batch["sorted"]["elapsed_ns"], batch[other]["elapsed_ns"])
            self.assertGreater(batch["capture"]["cpu_ticks"], batch["plain"]["cpu_ticks"])
        note = (GAP / "join-profile.md").read_text()
        self.assertIn("than Counts in all three rounds, and longer than Native in all three.", note)
        gaps = []
        for start in range(0, len(order), 5):
            batch = {r["mode"]: r for r in run["trials"][start:start + 5]}
            gaps.append((round((batch["sorted"]["elapsed_ns"] - batch["native"]["elapsed_ns"]) / 1e6),
                         (batch["sorted"]["cpu_ticks"] - batch["native"]["cpu_ticks"]) * 1000 // run["hz"]))
        self.assertEqual(gaps, [(53, -150), (1133, 110), (765, 0)])
        self.assertIn("took 53, 1,133 and 765 ms longer than Native while\n"
                      "its backend CPU differed by -150, +110 and 0 ms.", note)
        for mode in ["plain", "capture"] + modes:
            trials = [r for r in run["trials"] if r["mode"] == mode]
            elapsed = span([r["elapsed_ns"] / 1e6 for r in trials])
            cpu = span([r["cpu_ticks"] * 1000 / run["hz"] for r in trials])
            self.assertIn(f"| {mode.title()} | {elapsed} | {cpu} |", note)

    def test_reuse(self):
        with zipfile.ZipFile(GAP / "join-reuse.zip") as z:
            screen, distinct, items, groups = [
                json.loads(z.read(name + ".json"))
                for name in ("screen", "distinct", "items", "groups")]
        with zipfile.ZipFile(GAP / "join-holdout.zip") as z:
            control = json.loads(z.read("plans.json"))
        for t in ("store_returns", "date_dim"):
            self.assertEqual(items["pins"][t], control["pins"][t])
        for run in (screen, distinct, groups):
            for field in ("pins", "inputs", "source", "settings", "version"):
                self.assertEqual(run[field], items[field])
        self.assertEqual(screen["binary"], distinct["binary"])
        self.assertEqual(screen["binary"], items["binary"])
        self.assertNotEqual(groups["binary"]["module"], items["binary"]["module"])
        for run in (screen, distinct):
            self.assertEqual([r["mode"] for r in run["cases"]], [m for m in MODES for _ in range(10)])
            for r in run["cases"]:
                self.check_refresh(run, r)
                n = r["plan"]
                while n["Node Type"] != "Hash Join":
                    n, = n["Plans"]
                self.assertEqual(n["Plan Rows"] == 555503, run is distinct and r["mode"] == "counts")

        self.assertEqual(items["calendar"], groups["calendar"])
        self.assertEqual(len(groups["refs"]), 5)
        self.assertEqual(len(items["refs"]), 5)
        for i, ref in enumerate(groups["refs"]):
            self.assertEqual([[k] for k, count in ref["rows"]], items["refs"][i]["rows"])
            self.assertTrue(all(count > 0 for k, count in ref["rows"]))
        for name, run in (("Items", items), ("Groups", groups)):
            self.check_series(name, run)

    def check_series(self, name, run):
        note = (GAP / "join-reuse.md").read_text()
        self.assertEqual([row[0] for row in run["calendar"]], list(range(1998, 2003)))
        self.assertEqual(len(run["queries"]), 5)
        for i, (year, lo, hi, n, nd, _) in enumerate(run["calendar"]):
            self.assertEqual((n, nd), (hi - lo + 1, n))
            ref = run["refs"][i]
            self.assertEqual(len(ref["rows"]), 100)
            self.assertIn(f"BETWEEN {lo} AND {hi} ", ref["sql"])
            self.assertIn(f"WHERE d_year={year} ", run["queries"][i])
        self.assertEqual([r["mode"] for r in run["cases"]], MODES)
        for case in run["cases"]:
            self.check_refresh(run, case)
            self.assertEqual(len(case["plans"]), 5)
            sized = case["mode"] == "counts"
            self.assertEqual(sum(n["Temp Written Blocks"] for n in case["plans"]), 0 if sized else 3744)
            for plan, row in zip(case["plans"], run["calendar"]):
                upper, = plan["Plans"]
                lower, = upper["Plans"]
                join, = lower["Plans"]
                self.assertEqual((join["Node Type"], join["Actual Loops"], join["Actual Rows"]),
                                 ("Hash Join", 1, row[-1]))
                self.assertEqual(join["Plan Rows"] == row[-1], sized)
                if sized:
                    self.assertEqual(upper["Sort Method"], "top-N heapsort")
                    self.assertEqual((lower["Strategy"], lower["HashAgg Batches"]), ("Hashed", 1))
                else:
                    self.assertEqual(lower["Sort Method"], "external merge")
        trials = run["trials"]
        self.assertEqual([(r["trial"], r["mode"]) for r in trials],
                         [(i, m) for i in range(3) for m in MODES[i:] + MODES[:i]])
        for r in trials:
            self.check_refresh(run, r)
            self.assertEqual(r["digests"], [digest(ref["rows"]) for ref in run["refs"]])
            times = [r["ready_ns"], *r["end_ns"], r["elapsed_ns"]]
            self.assertEqual(len(times), 7)
            self.assertEqual(times, sorted(times))
        for mode in MODES:
            batch = [r for r in trials if r["mode"] == mode]
            refresh = span([r["ready_ns"] / 1e6 for r in batch]) if mode != "native" else "—"
            elapsed = span([r["elapsed_ns"] / 1e6 for r in batch])
            cpu = span([r["cpu_ticks"] * 1000 / run["hz"] for r in batch])
            self.assertIn(f"| {name} | {mode.title()} | {refresh} | {elapsed} | {cpu} |", note)


if __name__ == "__main__":
    unittest.main()
