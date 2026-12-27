"""Guard the stock grouped CTE operator comparison against mislabeled arms."""

from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import unittest
from unittest.mock import Mock
import zipfile

import grouped_cte as probe


class GroupedControls(unittest.TestCase):
    def setUp(self):
        self.scan = {"Node Type": "Foreign Scan", "Actual Rows": 40, "Actual Loops": 1}
        self.producer = {"Node Type": "Aggregate", "Strategy": "Hashed",
                         "Parent Relationship": "InitPlan", "Subplan Name": "CTE totals",
                         "Plans": [self.scan], "Actual Rows": 8, "Actual Loops": 1,
                         "Plan Rows": 6, "Plan Width": 24, "Temp Written Blocks": 4, "HashAgg Batches": 2, "Peak Memory Usage": 20}
        self.join = {"Node Type": "Merge Join", "Actual Rows": 2, "Actual Loops": 1,
                     "Plans": [{"Node Type": "CTE Scan", "CTE Name": "totals"} for _ in range(2)]}
        self.root = {"Node Type": "Limit", "Actual Rows": 2, "Actual Loops": 1,
                     "Temp Written Blocks": 7, "Temp Read Blocks": 5, "Plans": [self.producer, self.join]}

    def test_disposable_socket_only(self):
        connect = Mock()
        for host in ("", "remote", "/socket,remote"):
            with self.assertRaises(ValueError):
                probe.connect_local(connect, host)
        connect.assert_not_called()
        db = probe.connect_local(connect, "/socket")
        connect.assert_called_once_with(host="/socket", hostaddr="", connect_timeout=5)
        cur = Mock()
        db.server_version = 190000
        cur.fetchone.return_value = (False,)
        with self.assertRaises(ValueError):
            probe.require_stock_socket(db, cur)
        cur.execute.assert_called_once_with("SELECT pg_catalog.inet_server_addr() IS NULL")
        cur.fetchone.return_value = (True,)
        probe.require_stock_socket(db, cur)
        db.server_version = 180000
        with self.assertRaises(ValueError):
            probe.require_stock_socket(db, cur)

    def test_root_totals_and_producer_separate(self):
        p = probe.profile(self.root, "Hashed", "Merge Join")
        self.assertEqual((p["writes"], p["producer_writes"], p["reads"]), (7, 4, 5))
        self.assertEqual((p["peak_kib"], p["batches"]), (20, 2))

    def test_profile_follows_binding_and_records_geometry_without_names(self):
        self.producer["Subplan Name"] = "CTE renamed counts"
        self.join.update({"Plan Rows": 81, "Join Type": "Inner", "Rows Removed by Join Filter": 4})
        for i, scan in enumerate(self.join["Plans"]):
            scan.update({"CTE Name": "renamed counts", "Plan Rows": 7, "Actual Rows": i + 2,
                         "Actual Loops": 1, "Filter": "private predicate", "Rows Removed by Filter": 6 - i})
        geometry = probe.profile(self.root, "Hashed", "Merge Join")["consumer"]
        self.assertEqual(geometry["joins"], [dict(path="", method="Merge Join", kind="Inner",
                                                   planned=81, rows=2, loops=1, removed=4)])
        self.assertEqual([s["removed"] for s in geometry["scans"]], [6, 5])
        self.assertNotIn("renamed", str(geometry))
        self.assertNotIn("private", str(geometry))

    def test_join_geometry_preserves_branches_and_missing_observations(self):
        outer = deepcopy(self.join)
        outer["Node Type"] = "Hash Join"
        outer["Plans"][1] = self.join
        self.root["Plans"][1] = outer
        geometry = probe.consumer_geometry(self.root)
        self.assertEqual([j["path"] for j in geometry["joins"]], ["", "R"])
        self.assertEqual([s["path"] for s in geometry["scans"]], ["L", "RL", "RR"])
        self.assertIsNone(geometry["scans"][1]["removed"])
        self.assertIsNone(geometry["scans"][1]["rows"])
        self.root["Plans"].append(deepcopy(self.producer))
        with self.assertRaises(ValueError):
            probe.consumer_geometry(self.root)

    def test_refuse_substitution_and_ambiguous_scopes(self):
        for node, field, value in [(self.join, "Node Type", "Hash Join"),
                                   (self.producer, "Strategy", "Sorted"),
                                   (self.producer, "Actual Loops", 0),
                                   (self.scan, "Node Type", "Seq Scan"),
                                   (self.scan, "Actual Loops", 2),
                                   (self.producer, "Subplan Name", "CTE other"),
                                   (self.join["Plans"][0], "CTE Name", "other"),
                                   (self.root, "Workers Planned", 2),
                                   (self.join, "Plans", self.join["Plans"] + [deepcopy(self.join)])]:
            with self.subTest(field=field, value=value):
                before = node.get(field)
                node[field] = value
                with self.assertRaises(ValueError):
                    probe.profile(self.root, "Hashed", "Merge Join")
                if before is None:
                    del node[field]
                else:
                    node[field] = before

    def test_three_complete_rounds(self):
        orders = probe.orders()
        self.assertEqual(len(orders), 3)
        for order in orders:
            self.assertCountEqual(order, [(a, j) for a in ("Hashed", "Sorted")
                                          for j in ("Hash Join", "Merge Join")])
        self.assertEqual(orders[0], orders[1][::-1])
        self.assertEqual(orders[2], orders[0])

    def test_attempts_separate_catalog_head_and_payload(self):
        calls = [("GET", "/v1/config"), ("GET", "/warehouse/data"), ("HEAD", "/warehouse/meta")]
        observed = probe.io_counts(calls, [(m, p, n) for (m, p), n in zip(calls, (3, 22, 0))])
        self.assertEqual(observed, {"catalog": 1, "get": 1, "head": 1, "bytes": 22})
        with self.assertRaises(ValueError):
            probe.io_counts(calls, [])


class HistoricalRun(unittest.TestCase):
    def test_evidence(self):
        stem = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures/tpcds-hotspots/stock-cte-memory"
        raw = stem.with_suffix(".json").read_bytes()
        self.assertEqual(sha256(raw).hexdigest(),
                         "3be59ebdb7863d121d5e7dde9286601ac91543478bea319d9b1186ce20e26fa0")
        cases = json.loads(raw)["cases"]
        self.assertEqual([(c["limit"], c["work_mem_kib"]) for c in cases],
                         [(None, 512), (None, 32768), (100, 512), (100, 32768)])
        table = []
        for case in cases:
            limit, mem = case["limit"], case["work_mem_kib"]
            sql = probe.QUERY.format("cte_probe.sales") + (" LIMIT 100" if limit else "")
            self.assertEqual(case["sql_sha256"], sha256(sql.encode()).hexdigest())
            self.assertEqual(case["unconstrained"], ["Hashed", "Merge Join"])
            expected = case["native"]
            self.assertEqual(expected["rows"], limit or 21576)
            self.assertEqual(expected["types"], [23, 23, 23, 20, 20])
            trials = case["trials"]
            self.assertEqual([(t["strategy"], t["join"]) for t in trials],
                             [arm for order in probe.orders() for arm in order])
            for i, t in enumerate(trials):
                self.assertEqual(t["result"], expected)
                self.assertEqual(t["io"], dict(catalog=1, get=16, head=0, bytes=800140))
                self.assertEqual("profile" in t, i < 4)
            for t in trials[:4]:
                agg, join = t["strategy"], t["join"]
                p = t["profile"]
                self.assertEqual((p["input_rows"], p["output_rows"]), (262144, expected["rows"]))
                self.assertEqual((p["planned_groups"], p["group_width"]), (26214, 24))
                early = limit and join == "Merge Join"
                self.assertEqual(p["join_rows"], 101 if early else 21576)
                self.assertEqual(p["groups"], 151 if early and agg == "Sorted" else 32768)
                if agg == "Hashed":
                    self.assertEqual((p["batches"], p["peak_kib"]),
                                     (5, 1017) if mem == 512 else (1, 3097))
                if mem == 32768:
                    self.assertEqual((p["reads"], p["writes"]), (0, 0))
                lo, mid, hi = sorted(round(r["seconds"] * 1000) for r in trials
                                     if (r["strategy"], r["join"]) == (agg, join))
                table.append(f"| {limit or 'Full'} | {mem} | {agg} | {join} | {mid} ({lo}–{hi}) | "
                             f"{p['groups']:.0f} | {p['producer_writes']} / {p['writes']} |")
        rows = stem.with_suffix(".md").read_text().splitlines()
        self.assertEqual([r for r in rows if r.startswith(("| Full |", "| 100 |"))], table)


class StockScale(unittest.TestCase):
    """Check the partial SF10 receipt and reproduce the offline pressure grid."""

    directory = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures/tpcds-hotspots"

    @classmethod
    def setUpClass(cls):
        with zipfile.ZipFile(cls.directory / "stock-aggregation-sf10.zip") as archive:
            cls.files = {k: archive.read(k) for k in archive.namelist()}
        cls.plans = json.loads(cls.files["plans.json"])

    def test_inputs_and_shadow(self):
        with zipfile.ZipFile(self.directory / "stock-cte-demand-sf10.zip") as archive:
            pins = json.loads(archive.read("manifest.json"))["pins"]
            old = [json.loads(v) for v in archive.read("observations.jsonl").splitlines()]
        self.assertEqual(json.loads(self.files["opening.json"]), pins)
        history = {}
        for run in old:
            if (run["label"], run["mode"], run["arm"], run["limit"]) == ("exec", "analyze", "pivot", "full"):
                node, = [n for n in run["nodes"] if n.get("Subplan Name") == "CTE year_total"]
                self.assertEqual(node["Actual Loops"], 1)
                history[run["q"]] = int(node["Actual Rows"])
        scenarios, output = [], []
        for q in (4, 11, 78):
            for limited in (0, 1):
                plan = self.plans[f"probe_{q}_{limited}_hash"]
                node, = [n for n in probe.walk(plan) if n.get("Subplan Name") == "CTE year_total"]
                self.assertEqual((node["Strategy"], node["Partial Mode"]), ("Hashed", "Simple"))
                for memory, clients in ((256, 1), (32, 1), (32, 2)):
                    scenarios.append(f"{q} {limited} {node['Plan Rows']} {history[q]} {memory} {clients}")
                    budget = 2 * memory * 1024**2
                    for source, count in (("plan", node["Plan Rows"]), ("history", history[q])):
                        for size in (512, 1024):
                            single = count * size
                            total = single * clients
                            pressure = ("Both" if single > budget else
                                        "Concurrent" if total > budget else "FitsEstimate")
                            trial = "TryHash" if not limited and total <= budget else "Abstain"
                            output.append(f"{q},{limited},{memory},{clients},{source},{count},{size},"
                                          f"{single},{total},{pressure},{trial}")
        self.assertEqual(self.files["scenarios.txt"].decode().splitlines(), scenarios)
        self.assertEqual(self.files["shadow.csv"].decode().splitlines(), output)

    def test_year_predicate_plans(self):
        # A separate, plan-only series. Its closing pins cannot close the timed series.
        data = json.loads((self.directory / "stock-aggregation-year-plans.json").read_bytes())
        pins = json.loads(self.files["opening.json"])
        digest = sha256(json.dumps(pins, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        for end in ("before", "after"):
            self.assertEqual(data[end]["pins_sha256"], digest)
        self.assertLess(data["before"]["utc"], data["after"]["utc"])
        self.assertEqual(data["settings"], {
            "enable_gathermerge": "on", "enable_hashagg": "on", "enable_hashjoin": "on",
            "enable_mergejoin": "on", "enable_sort": "off", "hash_mem_multiplier": "2",
            "jit": "off", "lakehouse.cte_pivot": "on", "lakehouse.cte_predicate_pushdown": "off",
            "lakehouse.stats_source": "dynamic", "max_parallel_workers_per_gather": "2",
            "work_mem": "262144",
        })
        queries = Path(__file__).parent / "tpcds/queries99"
        expected = []
        for q, year in ((78, 1999), (4, 1999), (11, 1998)):
            original = (queries / f"query{q}.sql").read_text()
            restriction = f"   and d_year in ({year},{year}+1)\n"
            join = " = d_date_sk\n"
            plain = original.replace(restriction, "")
            both = plain.replace(join, join + restriction)
            branches = 3 if q == 4 else 2
            self.assertEqual(both.count(restriction), branches)
            self.assertEqual(original, both if q == 78 else plain)
            for variant, sql in (("pivot_or", plain), ("in_and_pivot_or", both)):
                double = sql == both
                scans = []
                for i in range(branches):
                    alias = "date_dim" if not i else f"date_dim_{i}"
                    col = alias + ".d_year"
                    cond = f"(({col} = {year}) OR ({col} = {year + 1}))"
                    if double:
                        values = f"'{{{year},{year + 1}}}'::bigint[]"
                        cond = f"(({col} = ANY ({values})) AND {cond})"
                    scans.append({"Node Type": "Foreign Scan", "Parallel Aware": True,
                                  "Alias": alias, "Filter": cond, "Plan Rows": 4 if double else 428})
                rows = [2517, 1366, 689] if double else [261413, 141898, 71597]
                if branches == 2:
                    rows.pop(1)
                groups = (457 if double else 47491) if q == 4 else (321 if double else 33301)
                expected.append({
                    "ordinal": q, "variant": variant, "sql_sha256": sha256(sql.encode()).hexdigest(),
                    "producer": {"Node Type": "Aggregate", "Strategy": "Hashed", "Plan Rows": groups,
                                 "Parallel Aware": False, "Partial Mode": "Simple"},
                    "scans": scans,
                    "gathers": [{"Node Type": "Gather", "Parallel Aware": False, "Workers Planned": 2,
                                 "Plan Rows": n} for n in rows],
                })
        self.assertEqual(data["plans"], expected)

    def test_attempts_and_profiles(self):
        with zipfile.ZipFile(self.directory / "stock-cte-demand-sf10.zip") as archive:
            runs = [json.loads(v) for name in ("observations", "confirm")
                    for v in archive.read(name + ".jsonl").splitlines()]
        refs = {r["limit"] == "orig": r for r in runs if r["q"] == 78 and r["arm"] == "native"}
        rows = [json.loads(v) for v in self.files["samples.jsonl"].splitlines()]
        arms = ["base", "sorted", "hashforced"]
        expected = [(True, i, arm) for i in range(3) for arm in arms[i:] + arms[:i]]
        self.assertEqual([(r["limited"], r["round"], r["arm"]) for r in rows],
                         expected + [(False, 0, arm) for arm in arms])
        self.assertEqual([(i, r["failure"], r["sqlstate"]) for i, r in enumerate(rows) if "failure" in r],
                         [(0, "ValueError", None), (11, "IoError", "58030")])
        for r in rows:
            self.assertEqual(r["q"], 78)
            if "failure" in r:
                self.assertNotIn("seconds", r)
                continue
            ref = refs[r["limited"]]
            self.assertEqual(ref["status"], "ok")
            self.assertEqual(r["result"], {k: ref[k] for k in ("rows", "digest", "sequence", "types", "sql_sha256")})
            self.assertEqual(r["settings"]["work_mem"], "262144")
            self.assertGreater(r["seconds"], 0)
            io = r["counters"]
            ranges = 118 if r["limited"] and r["arm"] == "sorted" else 117
            self.assertEqual((io["validation_probes"], io["validated_objects"]),
                             (ranges - 15, ranges - 15))
            self.assertEqual((io["head_gets"], io["stream_gets"], io["whole_gets"], io["whole_bytes"],
                              io["range_gets"], io["range_bytes"], io["memory_bytes"]),
                             (0, 0, 15, 118673, ranges, ranges, 170476328))
        def join_tree(n):
            # Sorting and ordered versus ordinary append belong to grouping.
            if n["Node Type"] == "Sort":
                child, = n["Plans"]
                return join_tree(child)
            kind = "Append" if n["Node Type"] == "Merge Append" else n["Node Type"]
            facts = ("Alias", "Join Type", "Hash Cond", "Join Filter", "Filter", "Relation Name",
                     "Parallel Aware", "Partial Mode", "Workers Planned")
            return kind, [n.get(k) for k in facts], [join_tree(child) for child in n.get("Plans", [])]

        self.assertEqual(join_tree(self.plans["1_sorted_actual"]), join_tree(self.plans["1_hashforced_actual"]))
        for arm, groups, blocks in zip(arms, (9893, 454585, 454585), (76629, 76628, 0)):
            root = self.plans[f"1_{arm}_actual"]
            self.assertEqual((root["Actual Rows"], root["Temp Written Blocks"]), (100, blocks))
            nodes = list(probe.walk(root))
            producer, = [n for n in nodes if n.get("Subplan Name") == "CTE year_total"]
            self.assertEqual((producer["Actual Rows"], producer["Actual Loops"]), (groups, 1))
            self.assertEqual([n["Workers Launched"] for n in nodes if "Workers Planned" in n], [2, 2])
            self.assertEqual({n["Strategy"] for n in nodes if n["Node Type"] == "Aggregate"},
                             {"Hashed" if arm == "hashforced" else "Sorted"})
            if arm == "hashforced":
                self.assertEqual((producer["Peak Memory Usage"], producer["HashAgg Batches"]), (98337, 1))
        content = b"".join(sha256(self.files[key]).digest() for key in sorted(self.files))
        self.assertEqual(sha256(content).hexdigest(), "18af692d9910ebece2a6694ff3b86e57f88a447a54c84fdaf0a6a6b7f5eb680c")


if __name__ == "__main__":
    unittest.main()
