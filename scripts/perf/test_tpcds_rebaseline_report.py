import json
import tempfile
import unittest
from pathlib import Path

from duckdb_tpcds import summarize_requests
from tpcds_rebaseline_report import (
    attribution,
    build_rows,
    duck_gets,
    execution_requests,
    plan_requests,
    read_records,
    summarize,
    table,
)

EMPTY = {key: 0 for key in ("head_gets", "whole_gets", "whole_bytes", "range_gets", "range_bytes",
                            "stream_gets", "stream_bytes")}
NO_CATALOG = {"catalog_config_gets": 0, "catalog_load_table_gets": 0}


def rec(status="ok", seconds=10.0, digest="d" * 64, requests=1000, loops=1, plan_rows=1000,
        actual_rows=1000, shape="Gather\n   ->  Foreign Scan on events", catalog=None, executions=1):
    origin = dict(EMPTY, range_gets=requests, range_bytes=requests * 1000)
    return {"status": status, "samples": [{}] * executions if status == "ok" else [], "executions": executions,
            "rows": 1, "digest": digest if status == "ok" else None, "p50": seconds if status == "ok" else None,
            "plan": {"origin": dict(EMPTY, whole_gets=3), "catalog": catalog or dict(NO_CATALOG, catalog_config_gets=1,
                                                                                    catalog_load_table_gets=1)},
            "plan_shape": shape, "execution": {"origin": origin},
            "analyze": {"planning_ms": 2.0, "foreign_scans": [
                {"relation": "events", "plan_rows": plan_rows, "actual_rows": actual_rows,
                 "actual_loops": loops, "parallel_aware": False}]}}


def write(directory, records):
    path = Path(directory) / "queries.jsonl"
    with open(path, "w") as handle:
        for number in sorted(records):
            handle.write(json.dumps({str(number): records[number]}) + "\n")
    return Path(directory)


class RecordTests(unittest.TestCase):
    def test_later_lines_update_a_query_records_and_seconds_need_a_finish(self):
        with tempfile.TemporaryDirectory() as out:
            write(out, {1: {"dynamic": rec(status="TIMEOUT: x")},
                        2: {"duck16": {"status": "ok", "p50": 3.0, "requests": dict(EMPTY, head_gets=5, range_gets=7)}}})
            (Path(out) / "queries.jsonl").open("a").write(json.dumps({"2": {"duck16": {"requests": {
                "head": 2, "whole_get": 3, "range_get": 4, "list": 1, "whole_bytes": 10, "range_bytes": 20}}}}) + "\n")
            records = read_records(out)
        self.assertEqual(records[1]["dynamic"]["status"], "TIMEOUT: x")
        self.assertIsNone(records[1]["dynamic"].get("p50"))
        self.assertEqual(records[2]["duck16"]["requests"]["range_get"], 4)

    def test_a_new_attempt_cannot_inherit_a_digest_or_timing(self):
        with tempfile.TemporaryDirectory() as out:
            path = write(out, {1: {"dynamic": rec()}}) / "queries.jsonl"
            with path.open("a") as handle:
                handle.write(json.dumps({"1": {"dynamic": {"status": "TIMEOUT"}}}) + "\n")
            self.assertEqual(read_records(out)[1]["dynamic"], {"status": "TIMEOUT"})

    def test_expected_pass_keeps_diagnostic_lines_from_clobbering_a_pair_baseline(self):
        with tempfile.TemporaryDirectory() as out:
            path = Path(out) / "queries.jsonl"
            with open(path, "w") as handle:
                handle.write(json.dumps({"2": {"pass": "pair", "dynamic": rec(seconds=50.0)}}) + "\n")
                handle.write(json.dumps({"2": {"pass": "diagnostic", "dynamic": rec(seconds=4.0)}}) + "\n")
                handle.write(json.dumps({"2": {"pass": "plan", "cold": {"status": "ok"}}}) + "\n")
            pair = read_records(out, expected_pass="pair")
            diag = read_records(out, expected_pass="diagnostic")
        self.assertEqual(pair[2]["dynamic"]["p50"], 50.0)
        self.assertNotIn("cold", pair[2])
        self.assertEqual(diag[2]["dynamic"]["p50"], 4.0)

    def test_request_columns_are_per_execution_means_and_the_plan_is_its_own(self):
        r = rec(requests=4000, executions=4, catalog={"catalog_config_gets": 2, "catalog_load_table_gets": 3})
        self.assertEqual(execution_requests(r), 1000.0)
        self.assertEqual(plan_requests(r), (5, 3))
        self.assertEqual(plan_requests({"status": "ARM_INVALID: x"}), (None, None))


class AttributionTests(unittest.TestCase):
    def test_an_unfinished_query_says_so_and_stops(self):
        self.assertEqual(attribution(rec(status="TIMEOUT: slow"), None), [("did not finish", "TIMEOUT")])
        self.assertEqual(attribution(None, None), [("did not finish", "absent")])

    def test_a_foreign_scan_looped_more_than_once_is_a_rescan(self):
        labels = attribution(rec(loops=245), None)
        self.assertEqual(labels[0][0], "rescan")
        self.assertIn("245 loops", labels[0][1])

    def test_parallel_participants_are_not_proof_of_rescans(self):
        r = rec(loops=4)
        r["analyze"]["foreign_scans"][0]["parallel_aware"] = True
        self.assertNotIn("rescan", dict(attribution(r, None)))
        del r["analyze"]["foreign_scans"][0]["parallel_aware"]
        self.assertNotIn("rescan", dict(attribution(r, None)))

    def test_an_estimate_far_from_the_actual_rows_names_the_relation(self):
        labels = attribution(rec(plan_rows=16, actual_rows=1668), None)
        self.assertIn(("estimate off", "events plan_rows=16 actual_rows=1668"), labels)
        self.assertNotIn("estimate off", [name for name, _ in attribution(rec(plan_rows=500, actual_rows=600), None)])

    def test_many_requests_names_the_ledger_and_needs_observed_loops(self):
        labels = attribution(rec(requests=4186, loops=1), None)
        self.assertIn(("many requests", "4186.0 leader requests per execution over 1 scan loops"), labels)
        self.assertNotIn("many requests", [name for name, _ in attribution(rec(requests=100, loops=1), None)])
        r = rec(requests=10)
        r["execution"]["server_origin"] = dict(EMPTY, range_gets=4186)
        self.assertIn("4186.0 server requests", dict(attribution(r, None))["many requests"])
        del r["analyze"]
        self.assertNotIn("many requests", dict(attribution(r, None)))

    def test_identical_shapes_do_not_prove_the_cause_of_a_delta(self):
        a, b = rec(seconds=5), rec(seconds=4)
        self.assertIn(("same plan shape", "timing cause unknown"), attribution(a, b))
        other = rec(seconds=4, shape="Hash Join\n   ->  Foreign Scan on events")
        self.assertNotIn("same plan shape", [name for name, _ in attribution(a, other)])

    def test_the_duckdb_ratio_is_labelled_when_duckdb_finished(self):
        labels = attribution(rec(seconds=50), None, rec(seconds=5))
        self.assertEqual(labels[-1], ("vs DuckDB", "10.0x"))


class ReportTests(unittest.TestCase):
    def test_rows_and_summary_from_receipts(self):
        pair = {1: {"dynamic": rec(seconds=10, digest="a"), "recorded": rec(seconds=40, digest="a"), "first": "dynamic"},
                2: {"dynamic": rec(seconds=600, digest="b"), "recorded": rec(status="TIMEOUT: slow", digest="b")},
                3: {"dynamic": rec(status="TIMEOUT: slow"), "recorded": rec(seconds=5, digest="c")},
                4: {"dynamic": rec(seconds=3, digest="e"), "recorded": rec(seconds=3, digest="f")}}
        fresh = {1: {"dynamic": rec(seconds=12, digest="a"), "recorded": rec(status="TIMEOUT: nested loops")}}
        duck_q1_requests = summarize_requests(
            [{"method": "HEAD", "path": "/w/a", "range": None, "bytes": 0}]
            + [{"method": "GET", "path": "/w/m.json", "range": None, "bytes": 100}] * 2
            + [{"method": "GET", "path": "/w/d.parquet", "range": "bytes=0-9", "bytes": 10}] * 30
        )
        duck_q2_requests = summarize_requests(
            [{"method": "GET", "path": "/w/d.parquet", "range": "bytes=0-9", "bytes": 10}] * 500
        )
        duck = {1: {"duck16": {"status": "ok", "p50": 1.0, "pg_digest_match": True, "rows": 1, "digest": "a",
                               "requests": duck_q1_requests},
                     "duck1": {"status": "ok", "p50": 2.0}},
                2: {"duck16": {"status": "ok", "p50": 20.0, "pg_digest_match": False, "rows": 1, "digest": "z",
                               "requests": duck_q2_requests}}}
        diagnostic = {2: {"dynamic": rec(seconds=8, digest="b")}}
        rows = build_rows(pair, fresh, duck, diagnostic)
        self.assertEqual([r["q"] for r in rows], [1, 2, 3, 4])
        r1 = rows[0]
        self.assertEqual((r1["dynamic"], r1["recorded"], r1["fresh_dynamic"], r1["fresh_recorded_status"],
                          r1["duck"], r1["duck_one_thread"], r1["duck_requests"], r1["pg_duck_match"]),
                         (10.0, 40.0, 12.0, "TIMEOUT", 1.0, 2.0, 33, True))
        self.assertTrue(r1["digest_match"])
        self.assertEqual(rows[1]["diagnostic"], "ok 8.00")
        self.assertEqual(rows[1]["duck_status"], "ok")
        self.assertIsNone(rows[1]["duck_one_thread"])
        self.assertEqual((rows[2]["recorded_status"], rows[2]["dynamic_status"]), ("ok", "TIMEOUT"))
        self.assertFalse(rows[3]["digest_match"])
        summary = summarize(rows)
        self.assertEqual((summary["queries"], summary["dynamic_ok"], summary["recorded_ok"]), (4, 3, 3))
        self.assertEqual(summary["recorded_only"], [3])
        self.assertEqual(summary["dynamic_only"], [2])
        self.assertEqual(summary["digest_mismatch"], [4])
        self.assertEqual(summary["pg_duck_digest_mismatch"], [2])
        self.assertEqual(summary["pg_duck_digest_compared"], 2)
        self.assertAlmostEqual(summary["recorded_over_dynamic_geomean"], 4.0)   # q4 disagrees
        self.assertAlmostEqual(summary["dynamic_total_s_where_both"], 10.0)
        self.assertEqual(summary["requests_dynamic_total"], 4000.0)   # the timed-out q3 made its requests too
        self.assertEqual(summary["duck_requests_total"], 533.0)
        self.assertEqual(duck_gets(summarize_requests([
            {"method": "HEAD", "path": "/w/a", "range": None, "bytes": 0},
            {"method": "GET", "path": "/w?list-type=2", "range": None, "bytes": 10},
        ])), 2)
        self.assertIsNone(duck_gets(None))
        self.assertEqual(summary["labels"]["vs DuckDB"], 1)
        self.assertEqual(summary["top_gaps"], [[10.0, 1]])
        text = table(rows)
        self.assertEqual(text.count("\n"), 1 + len(rows))          # header, rule, one line per query
        # the plan's 2 catalog requests (configuration, load-table) and 3 object reads
        self.assertIn("| 1 | 10.00 | 40.00 | 4.00 | 2/3 | 2/3 | 1000.0 | 1000.0 |", text)
        self.assertIn("| 2 | 600.00 | TIMEOUT |", text)
        self.assertIn("| 4 | 3.00 | 3.00 | — |", text)

    def test_default_width_never_falls_back_and_unmeasured_totals_stay_unknown(self):
        duck = {1: {"duck16": rec(seconds=5)}, 2: {"duck4": rec(seconds=1)}}
        rows = build_rows({q: {"dynamic": rec()} for q in duck}, duck=duck)
        self.assertEqual([row["duck"] for row in rows], [5, None])
        self.assertEqual(summarize(rows)["duck_threads"], 16)
        self.assertEqual(summarize(rows)["duck_matching_pairs"], 1)
        self.assertIsNone(summarize(rows)["recorded_total_s_where_both"])

    def test_measured_zero_is_a_completed_observation_but_has_no_ratio(self):
        rows = build_rows({1: {"dynamic": rec(seconds=0.0), "recorded": rec()}},
                          duck={1: {"duck4": rec(seconds=0.0)}})
        out = summarize(rows)
        self.assertEqual(out["neither"], [])
        self.assertEqual(out["recorded_only"], [])
        self.assertEqual(out["duck_timed_pairs"], 1)
        self.assertEqual(out["duck_matching_pairs"], 1)
        self.assertEqual(out["top_gaps"], [])
        self.assertIsNone(out["dynamic_over_duck_geomean"])

    def test_each_comparison_discloses_missing_and_conflicting_source_hashes(self):
        pair = {i: {"dynamic": dict(rec(), sql_sha256="source"), "recorded": rec()} for i in (1, 2)}
        duck = {i: {"duck4": dict(rec(), sql_sha256="source"), "duck1": rec()} for i in pair}
        pair[2]["recorded"]["sql_sha256"] = "other"
        duck[1]["duck1"]["sql_sha256"] = "other"
        summary = summarize(build_rows(pair, duck=duck))
        self.assertEqual(summary["duck_sql_unverified"], [])
        self.assertEqual(summary["duck_sql_conflicts"], [])
        self.assertEqual(summary["recorded_sql_unverified"], [1])
        self.assertEqual(summary["recorded_sql_conflicts"], [2])
        self.assertEqual(summary["duck_one_thread_sql_unverified"], [2])
        self.assertEqual(summary["duck_one_thread_sql_conflicts"], [1])

    def test_target_arm_is_fixed_and_must_match_current_dynamic_results(self):
        pair = {q: {"dynamic": rec(seconds=12)} for q in range(1, 7)}
        duck = {q: {"duck4": rec(seconds=3), "duck16": rec(seconds=1),
                    "duck1": rec(seconds=6, digest="wrong")} for q in pair}
        del duck[2]["duck4"]
        duck[3]["duck4"].update(rows=2, pg_digest_match=True)
        duck[4]["duck4"].update(digest="wrong", pg_digest_match=True)
        duck[5]["duck4"].pop("rows")
        duck[6]["duck4"]["sql_sha256"] = "different"
        pair[6]["dynamic"]["sql_sha256"] = "source"
        rows = build_rows(pair, duck=duck, duck_threads=4)
        self.assertIsNone(rows[1]["duck"])
        summary = summarize(rows)
        self.assertEqual(summary["duck_timed_pairs"], 5)
        self.assertEqual(summary["duck_matching_pairs"], 1)
        self.assertEqual(summary["dynamic_over_duck_geomean"], 4.0)
        self.assertIsNone(summary["dynamic_over_duck_one_thread_geomean"])
        self.assertEqual(summary["top_gaps"], [[4.0, 1]])
        self.assertEqual(summary["pg_duck_digest_mismatch"], [3, 4])
        self.assertEqual(summary["duck_sql_conflicts"], [6])
        self.assertEqual(summary["duck_sql_unverified"], [1, 3, 4, 5])
        self.assertNotIn("vs DuckDB", rows[3]["attribution"])

    def test_instance_and_leader_traffic_remain_separate_including_zero(self):
        r = rec(requests=20, executions=2)
        r["execution"]["server_origin"] = dict(EMPTY, range_gets=80, range_bytes=120)
        rows = build_rows({1: {"dynamic": r}, 2: {"dynamic": rec(requests=0)}})
        self.assertEqual(rows[0]["requests_dynamic"], 10)
        self.assertEqual(rows[0]["server_requests_dynamic"], 40)
        self.assertEqual(rows[0]["server_bytes_dynamic"], 60)
        self.assertIsNone(rows[1]["server_requests_dynamic"])
        self.assertEqual(rows[1]["requests_dynamic"], 0)
        self.assertIsNone(summarize(rows)["duck_requests_total"])

    def test_an_empty_duckdb_thread_list_is_absent_not_an_error(self):
        rows = build_rows({1: {"dynamic": rec(), "recorded": rec()}}, None, {1: {}}, None)
        self.assertEqual((rows[0]["duck"], rows[0]["duck_status"], rows[0]["pg_duck_match"]), (None, "absent", None))


if __name__ == "__main__":
    unittest.main()
