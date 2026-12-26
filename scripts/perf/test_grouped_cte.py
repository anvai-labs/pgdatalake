"""Guard the stock grouped CTE operator comparison against mislabeled arms."""

from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import unittest
from unittest.mock import Mock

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


if __name__ == "__main__":
    unittest.main()
