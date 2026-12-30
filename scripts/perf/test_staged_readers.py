"""Offline checks for the shared staged-reader benchmark."""
import copy
import csv
import hashlib
import json
import os
import statistics
import unittest
from unittest.mock import patch
from pathlib import Path

import staged_readers as bench


EVIDENCE = Path(__file__).with_name("staged_readers_20261229")


def rows(name):
    with (EVIDENCE / name).open() as f:
        return list(csv.DictReader(f))


def settings_rows(settings):
    sizes = {"lakehouse.cache_max_bytes_kb", "lakehouse.cache_max_bytes",
             *bench.LEGACY_KB_NAMES, *bench.LEGACY_KB_NAMES.values()}
    return [(k, v, "kB" if k in sizes else None) for k, v in settings.items()]


class SharedReaders(unittest.TestCase):
    def test_all_measured_connections_must_share_the_spill_policy(self):
        clients = [unittest.mock.Mock() for _ in bench.STREAMS]
        expected = dict.fromkeys(bench.SETTINGS, "same")
        self.assertIn("lakehouse.cache_max_bytes_kb", expected)
        self.assertNotIn("lakehouse.cache_enabled", expected)
        expected["lakehouse.cache_max_bytes_kb"] = "262144"
        self.assertIn("lakehouse.memory_execution_reserve", expected)
        self.assertIn("temp_file_limit", expected)
        for client in clients:
            client.fetchall.return_value = settings_rows(expected)
        self.assertEqual(bench.client_settings(clients), expected)
        old = expected.copy()
        old["lakehouse.cache_enabled"] = "on"
        old["lakehouse.cache_max_bytes"] = old.pop("lakehouse.cache_max_bytes_kb")
        old["lakehouse.data_validation_max_age"] = old.pop("lakehouse.parquet_validation_ttl_sec")
        clients[0].fetchall.return_value = settings_rows(old)
        self.assertEqual(bench.client_settings(clients), expected)
        old["lakehouse.cache_enabled"] = "off"
        clients[0].fetchall.return_value = settings_rows(old)
        with self.assertRaisesRegex(ValueError, "cache_max_bytes_kb"):
            bench.client_settings(clients)
        del old["lakehouse.cache_enabled"]
        clients[0].fetchall.return_value = settings_rows(old)
        with self.assertRaisesRegex(ValueError, "missing"):
            bench.client_settings(clients)
        clients[0].fetchall.return_value = settings_rows(expected)
        clients[1].fetchall.return_value = settings_rows(dict(expected, work_mem="128"))
        with self.assertRaisesRegex(ValueError, "work_mem"):
            bench.client_settings(clients)
        clients[1].fetchall.return_value = []
        with self.assertRaisesRegex(ValueError, "missing"):
            bench.client_settings(clients)

    def test_legacy_limits_compare_only_when_complete_and_equal(self):
        clients = [unittest.mock.Mock() for _ in bench.STREAMS]
        expected = dict.fromkeys(bench.SETTINGS, "1")
        old = expected.copy()
        for new, prior in (("range_cache_memory_kb", "cross_execution_cache"),
                           ("range_cache_disk_kb", "disk_cache_max_bytes"),
                           ("instance_cache_memory_kb", "instance_cache_memory"),
                           ("memory_total_kb", "memory_total")):
            old["lakehouse." + prior] = old.pop("lakehouse." + new)
        for client in clients:
            client.fetchall.return_value = settings_rows(expected)
        client = clients[-1]
        client.fetchall.return_value = settings_rows(old)
        self.assertEqual(bench.client_settings(clients), expected)
        self.assertTrue(old.keys() <= set(client.execute.call_args.args[1][0]))
        for changes in ({"lakehouse.memory_total": "0"}, {"lakehouse.range_cache_disk_kb": "1"}):
            client.fetchall.return_value = settings_rows(old | changes)
            with self.assertRaises(ValueError):
                bench.client_settings(clients)
        for profile, name in ((expected, "lakehouse.memory_total_kb"), (old, "lakehouse.memory_total")):
            client.fetchall.return_value = [(k, v, "MB" if k == name else unit)
                                            for k, v, unit in settings_rows(profile)]
            with self.assertRaisesRegex(ValueError, "unit"):
                bench.client_settings(clients)
        del old["lakehouse.cross_execution_cache"]
        client.fetchall.return_value = settings_rows(old)
        with self.assertRaisesRegex(ValueError, "missing"):
            bench.client_settings(clients)

    def test_private_server_ignores_inherited_libpq_defaults(self):
        inherited = {"PGHOSTADDR": "invalid", "PGSERVICE": "other", "PGPORT": "1",
                     "PGOPTIONS": "-c work_mem=2MB", "PGSERVICEFILE": "other.conf"}
        with patch.dict(os.environ, inherited):
            with bench.local_environment():
                self.assertFalse(set(inherited) & os.environ.keys())
            self.assertEqual({k: os.environ[k] for k in inherited}, inherited)

    def test_schedule(self):
        self.assertEqual(len(bench.STREAMS), 4)
        self.assertEqual({len(s) for s in bench.STREAMS}, {16})
        self.assertEqual(set().union(*bench.STREAMS), set(bench.SQL))
        self.assertNotIn("wide", bench.STREAMS[2])
        self.assertLessEqual(set(bench.STREAMS[3]), {"ids", "band"})
        self.assertEqual(list(bench.schedule()), [
            (i, phase, arm) for i in range(1, 4) for phase in ("start", "steady")
            for arm in (("after", "before") if i == 2 else ("before", "after"))])

    def test_wall_span_and_all_answers(self):
        refs = {key: [1, key] for key in bench.SQL}
        clients = [dict(start_ns=100 + i, end_ns=200 + 2*i,
                        results=[refs[q] for q in seq])
                   for i, seq in enumerate(bench.STREAMS)]
        self.assertEqual(bench.check_clients(clients, refs), 106)
        for edit in (
            lambda c: c.pop(),
            lambda c: c[0]["results"].pop(),
            lambda c: c[1]["results"].__setitem__(2, [0, "bad"]),
            lambda c: c[2].update(end_ns=1),
        ):
            bad = copy.deepcopy(clients)
            edit(bad)
            with self.assertRaises(ValueError):
                bench.check_clients(bad, refs)

    def test_record_failed_streams_before_refusing_comparison(self):
        refs = {key: [1, key] for key in bench.SQL}
        for status in ("mismatch", "error"):
            replies = [dict(start_ns=100, end_ns=300, results=[refs[q] for q in seq])
                       for seq in bench.STREAMS]
            if status == "mismatch":
                replies[1]["results"][2] = [0, "wrong"]
            else:
                replies[1]["results"] = replies[1]["results"][:2]
                replies[1]["error"] = "DatabaseError"
            run = {"blocks": [], "refs": refs}
            block = dict(pair=2, arm="before", phase="start", clients=replies,
                         origin=dict.fromkeys(bench.ORIGIN_KEYS, 0))
            with self.assertRaises(ValueError):
                bench.record(run, block)
            self.assertEqual(run["blocks"], [block])
            self.assertEqual(block["failures"], [
                dict(client=1, statement=2, query=bench.STREAMS[1][2], status=status)])
            self.assertEqual(block["elapsed_ns"], 200)

    def test_failed_sql_keeps_peer_results_and_redacts_message(self):
        class Cursor:
            def __init__(self, fail):
                self.fail = fail
                self.calls = 0

            def execute(self, sql):
                if self.fail and self.calls == 2:
                    raise RuntimeError("private details")
                self.calls += 1

            def fetchall(self):
                return [(42,)]

        clients = [Cursor(i == 0) for i in range(4)]
        with bench.ThreadPoolExecutor(max_workers=4) as pool:
            replies = bench.workload(pool, clients, bench.now())
        self.assertEqual([len(r["results"]) for r in replies], [2, 16, 16, 16])
        self.assertEqual(replies[0]["error"], "RuntimeError")
        self.assertNotIn("private details", json.dumps(replies))

    def test_unqualified_runs_have_no_summary(self):
        for run in ({"completed": False}, {"completed": True, "blocks": []}):
            with self.assertRaises(ValueError):
                bench.summary(run)

    def test_published_receipt(self):
        run = json.loads((EVIDENCE / "shared.json").read_text())
        stats = bench.verify(run)
        self.assertEqual(run["items_sha256"],
                         "82285929dfdaa65e5bf70caadf83c910c75e48d3c308e2dafa18c73862ed1147")
        for phase, expected in (("start", [70.34, 75.85]), ("steady", [70.80, 77.35])):
            self.assertEqual([round(stats[phase][a]["median"], 2) for a in bench.ARMS],
                             expected)
        for key, totals in [("leader_ticks", [1870, 1661]),
                            ("logged_temp_bytes", [476803680, 476803680])]:
            self.assertEqual([sum(b[key] for b in run["cost"]["blocks"] if b["arm"] == a)
                              for a in bench.ARMS], totals)
        for edit in (
            lambda r: r["cost"]["blocks"][0].update(resident_pages=[1, 0]),
            lambda r: r["cost"]["blocks"][1].update(offset_ns=1),
            lambda r: r["cost"]["blocks"][2].update(phase="start"),
            lambda r: r["cost"]["blocks"][3]["clients"][1]["results"].pop(),
            lambda r: r["cost"]["on_demand"].update(subtotal_usd=0.0),
        ):
            bad = copy.deepcopy(run)
            edit(bad)
            with self.assertRaises(ValueError):
                bench.verify(bad)

    def test_historical_comparisons(self):
        sweep = [r for r in rows("pr784.csv") if r["phase"] == "sweep"]
        for arm, seconds in (("base", 629.353), ("head", 635.873)):
            seq = [r for r in sweep if r["arm"] == arm]
            self.assertEqual(len(seq), 103)
            self.assertEqual({int(r["q"]) for r in seq}, set(range(1, 104)))
            self.assertEqual(round(sum(int(r["wall_ns"]) for r in seq)/1e9, 3), seconds)
        for left, right in zip(sweep[::2], sweep[1::2]):
            for key in ("q", "rows", "digest", "sql_sha256"):
                self.assertEqual(left[key], right[key])
        for path, expected in (("pr786-shared.csv", [45.14, 70.93]),
                               ("pr786-evicted.csv", [35.15, 38.98])):
            timed = [r for r in rows(path) if r["phase"].startswith("pair")]
            for arm, rate in zip(("base", "head"), expected):
                seq = [r for r in timed if r["arm"] == arm]
                self.assertEqual(sum(int(r["verified"]) for r in seq), 399)
                rates = [64e9/int(r["wall_ns"]) for r in seq if r["q"] == "mix_4"]
                self.assertEqual(len(rates), 3)
                self.assertEqual(round(statistics.median(rates), 2), rate)
        reads = [r for r in rows("pr786-pages.csv") if r["phase"].startswith("pair")]
        self.assertEqual(len(reads), 798)
        self.assertEqual({(r["pg_before"], r["os_before"], r["read_bytes"])
                          for r in reads}, {("0", "0", "6021120")})

    def test_release_sweep_against_archived_first_pass(self):
        receipt = json.loads((EVIDENCE / "published.json").read_text())
        run = rows("published.csv")
        self.assertTrue(receipt["completed"])
        self.assertEqual(len(receipt["pins"]), 24)
        self.assertEqual(receipt["statistics"], 435)
        self.assertEqual(receipt["build"], json.loads(
            (EVIDENCE / "shared.json").read_text())["builds"]["after"])
        self.assertEqual([int(r["q"]) for r in run], list(range(1, 104)))
        archive = {(r["arm"], r["q"]): r for r in rows("pr784.csv") if r["phase"] == "sweep"}
        end = 0
        for r in run:
            sql = EVIDENCE.parent / "tpcds" / "queries99" / ("query" + r["q"] + ".sql")
            self.assertEqual(r["sql_sha256"], hashlib.sha256(sql.read_bytes().strip()).hexdigest())
            self.assertEqual(r["status"], "ok")
            for arm in ("base", "head"):
                for key in ("sql_sha256", "rows", "digest"):
                    self.assertEqual(r[key], archive[arm, r["q"]][key])
            self.assertGreaterEqual(int(r["offset_ns"]), end)
            self.assertGreaterEqual(int(r["elapsed_ns"]), int(r["wall_ns"]))
            end = int(r["offset_ns"]) + int(r["elapsed_ns"])
        self.assertEqual(sum(int(r["wall_ns"]) for r in run), 624526933520)
        self.assertEqual(sum(int(r["body_bytes"]) for r in run), 3131028544)
        self.assertEqual(sum(int(r["get"]) for r in run), 18634)
        self.assertEqual(sum(int(r["wall_ns"]) < int(archive["head", r["q"]]["wall_ns"])
                             for r in run), 55)
        cost = receipt["aws_cost"]
        self.assertLessEqual(end, cost["measured_ns"])
        self.assertEqual(sum(int(r["elapsed_ns"]) for r in run) + cost["unallocated_ns"],
                         cost["measured_ns"])
        for op in ("get", "head"):
            self.assertEqual(sum(int(r[op]) for r in run), cost["logical_operations"][op])
        for market in ("spot", "on_demand"):
            self.assertAlmostEqual(sum(float(r[market + "_usd"]) for r in run)
                                   + cost[market]["unallocated_usd"],
                                   cost[market]["subtotal_usd"])

    def test_archived_duckdb_comparison(self):
        pg = rows("published.csv")
        duck = rows("duckdb-20261214.csv")
        self.assertEqual([d["q"] for d in duck], [str(i) for i in range(1, 104)])
        same = []
        exact = []
        for a, d in zip(pg, duck, strict=True):
            self.assertEqual(a["q"], d["q"])
            self.assertEqual(a["sql_sha256"], d["sql_sha256"])
            self.assertEqual((d["status"], d["counted_status"]), ("ok", "ok"))
            self.assertEqual(d["list"], "0")
            if (a["rows"], a["digest"]) == (d["rows"], d["digest"]):
                same.append(d["q"])
                if a["sql_sha256"] == d["executed_sql_sha256"]:
                    exact.append(d["q"])
        self.assertEqual([a["q"] for a, d in zip(pg, duck) if a["rows"] != d["rows"]],
                         ["37", "77"])
        self.assertEqual([d["q"] for d in duck if d["sql_sha256"] != d["executed_sql_sha256"]],
                         ["22", "76", "81", "94"])
        self.assertEqual((len(same), len(exact)), (69, 66))
        self.assertEqual(sum(int(d["wall_ms"]) for d in duck), 357969)
        self.assertEqual(sum(int(d["whole_get"]) + int(d["range_get"]) for d in duck), 52175)
        self.assertEqual(sum(int(d["head"]) for d in duck), 509)
        self.assertEqual(sum(int(d["whole_bytes"]) + int(d["range_bytes"]) for d in duck),
                         21275343454)
        self.assertEqual(sum(int(d["wall_ms"]) for d in duck if d["q"] in exact), 229122)
        self.assertEqual(sum(int(a["wall_ns"]) for a in pg if a["q"] in exact), 370535579868)
