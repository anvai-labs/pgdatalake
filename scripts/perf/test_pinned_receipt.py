from copy import deepcopy
import csv
import hashlib
import io
import json
import re
import sys
import tempfile
import unittest
from datetime import date
from decimal import Decimal
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch
from zipfile import ZipFile

from pinned_receipt import (
    set_block_cache,
    TPCDS_IO_TABLES,
    TPCDS_TABLES,
    collect_pullup_samples,
    collect_pullup_statistics,
    collect_reuse_samples,
    compare_result,
    load_oracle,
    result_digest,
    run_pinned,
    summarize_samples,
    verify_attachments,
    write_receipt,
    WARMUP_TAKEN,
)

import q35_delivery as delivery
from sweep99 import query_files, summarize


class BlockCacheTest(unittest.TestCase):
    def test_psql_memory_pin_requires_exactly_one_registered_kb_name(self):
        from pinned_receipt import range_memory_setting

        current = "lakehouse.range_cache_memory_kb"
        old = "lakehouse.cross_execution_cache"
        for name in (current, old):
            sql = Mock(return_value=f"{name}|kB")
            self.assertEqual(range_memory_setting(sql), name)
            self.assertIn("pg_catalog.pg_settings", sql.call_args.args[0])
        for rows in ("", f"{old}|B", f"{current}|kB\n{old}|kB", "other|kB"):
            with self.assertRaisesRegex(ValueError, "range cache"):
                range_memory_setting(Mock(return_value=rows))

    def test_range_cache_pins_require_registered_kb_limits_before_either_set(self):
        from pinned_receipt import set_range_cache

        current = ("lakehouse.range_cache_memory_kb", "lakehouse.range_cache_disk_kb")
        previous = ("lakehouse.cross_execution_cache", "lakehouse.disk_cache_max_bytes")
        for memory, disk in (current, previous):
            cur = Mock()
            cur.fetchall.return_value = [(memory, "kB"), (disk, "kB")]
            set_range_cache(cur, 16384, 0)
            calls = cur.execute.call_args_list
            self.assertEqual(calls[0].args[0], "SELECT lakehouse.version()")
            self.assertIn("pg_settings", calls[1].args[0])
            self.assertEqual([c.args[1] for c in calls[2:]], [(memory, "16384"), (disk, "0")])
            cur = Mock()
            cur.fetchall.return_value = [(memory, "kB")]
            set_range_cache(cur, 0)
            self.assertEqual(cur.execute.call_args.args[1], (memory, "0"))
        for names in ([], [(current[0], "kB")], [(current[0], "kB"), (current[1], "B")],
                      [(current[0], "kB"), (previous[0], "kB"), (current[1], "kB")]):
            cur = Mock()
            cur.fetchall.return_value = names
            with self.assertRaisesRegex(ValueError, "range cache"):
                set_range_cache(cur, 16384, 0)
            self.assertEqual(cur.execute.call_count, 2)

    def test_selects_only_registered_controls_on_each_build(self):
        key = "lakehouse.cache_max_bytes_kb"
        switch, cap = "lakehouse.cache_enabled", "lakehouse.cache_max_bytes"
        for names, size, expected in (
            ([key], 0, [(key, "0")]),
            ([key], 32768, [(key, "32768")]),
            ([switch, cap], 0, [(switch, "off")]),
            ([switch, cap], 32768, [(cap, "32768"), (switch, "on")]),
        ):
            cur = Mock()
            cur.fetchall.return_value = [(name,) for name in names]
            self.assertEqual(set_block_cache(cur, size), dict(expected))
            calls = cur.execute.call_args_list
            self.assertEqual(calls[0].args[0], "SELECT lakehouse.version()")
            self.assertIn("pg_settings", calls[1].args[0])
            self.assertEqual([call.args[1] for call in calls[2:]], expected)
        for names in ([], [switch], [cap]):
            cur = Mock()
            cur.fetchall.return_value = [(name,) for name in names]
            with self.assertRaisesRegex(ValueError, "block cache"):
                set_block_cache(cur, 0)
            self.assertEqual(cur.execute.call_count, 2)


class PinnedReceiptTest(unittest.TestCase):
    def test_digest_keeps_duplicates_nulls_and_types(self):
        rows = [(20, Decimal("3.00")), (10, None), (20, Decimal("3.0"))]
        expected = hashlib.sha256(b'[10,null]\n[20,{"numeric":"3"}]\n[20,{"numeric":"3"}]\n')
        self.assertEqual(result_digest(rows), (3, expected.hexdigest()))
        self.assertEqual(result_digest(reversed(rows)), result_digest(rows))
        self.assertNotEqual(result_digest(rows[:-1]), result_digest(rows))
        self.assertNotEqual(result_digest([("20",)]), result_digest([(20,)]))

    def test_sweep_accepts_reordered_dates_and_preserves_types(self):
        rows = [(date(2001, 1, 2), Decimal("20.00")), (None, Decimal("10")), (None, Decimal("10"))]
        reordered = [rows[1], (date(2001, 1, 2), Decimal("20.0")), rows[2]]
        record = {"status": "ok", "runs": [
            {"digest": result_digest(sample)[1], "wall_s": wall}
            for sample, wall in [(rows, 2), (reordered, 4)]
        ]}
        summarize(record)
        self.assertEqual(record["status"], "ok")
        self.assertEqual(record["p50"], 3)
        self.assertNotEqual(result_digest([(date(2001, 1, 2),)]), result_digest([("2001-01-02",)]))

    def test_digest_rejects_json_values_that_overlap_scalar_tags(self):
        for value in ({"date": "2001-01-02"}, {"numeric": "3"}, [1, 2]):
            with self.subTest(value=value), self.assertRaisesRegex(TypeError, "Unsupported result type"):
                result_digest([(value,)])

    def test_digest_rejects_mapping_rows_and_runs_on_positional_rows(self):
        with self.assertRaisesRegex(TypeError, "Expected a row sequence"):
            result_digest([{"score": 10}])
        self.assertEqual(result_digest([[10, None]]), result_digest([(10, None)]))

    def test_sweep_uses_only_canonical_query_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for name in ("query10.sql", "query2.sql", "query2.bak"):
                (directory / name).touch()
            (directory / "query3.sql").mkdir()
            self.assertEqual([(n, path.name) for n, path in query_files(directory)],
                             [(2, "query2.sql"), (10, "query10.sql")])
            (directory / "query02.sql").touch()
            with self.assertRaisesRegex(ValueError, "Invalid query filename query02.sql"):
                query_files(directory)

    def test_sweep_withholds_timing_when_multiplicities_change(self):
        record = {"status": "ok", "digest": None, "runs": [
            {"digest": result_digest(rows)[1], "wall_s": 1}
            for rows in ([(10,), (10,), (20,)], [(10,), (20,), (20,)])
        ]}
        summarize(record)
        self.assertEqual(record["status"], "RESULT_MISMATCH")
        self.assertIsNone(record["digest"])
        self.assertNotIn("p50", record)
        self.assertNotIn("range", record)

    def test_equal_cardinality_does_not_hide_wrong_result(self):
        count, digest = result_digest([(10,), (20,), (20,)])
        expected = {"row_count": count, "sha256": digest}
        self.assertEqual(compare_result(expected, [(20,), (10,), (20,)]),
                         {"status": "PASS", "row_count": count, "sha256": digest})
        self.assertEqual(compare_result(expected, [(20,), (10,), (30,)])["status"],
                         "RESULT_MISMATCH")

    def test_pin_and_locator_must_both_match_before_timing(self):
        expected = {"orders": {"table": "fixture.orders", "snapshot_id": "9223372036854775807"}}
        verify_attachments(expected, {"orders": dict(expected["orders"])})
        for changed in ({}, {"table": "fixture.orders"},
                        {"table": "fixture.old_orders", "snapshot_id": "9223372036854775807"},
                        {"table": "fixture.orders", "snapshot_id": "1"}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ValueError, "orders"):
                verify_attachments(expected, {"orders": changed})

    def test_oracle_locks_query_bytes_and_integer_pins_as_strings(self):
        raw = b"SELECT 1;\n"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            query_file = directory / "query1.sql"
            query_file.write_bytes(raw)
            oracle_file = directory / "oracle.json"
            row_count, digest = result_digest([(1,)])
            server = {"endpoint": "http://127.0.0.1:8181/catalog", "warehouse": "fixture",
                      "catalog_prefix": "", "expected_table_uuid": "b84bfbda-e52a-479c-afca-2718eac04df2",
                      "storage_root": "s3://warehouse/sales", "s3_endpoint": "http://127.0.0.1:9000",
                      "s3_region": "us-east-1"}
            oracle = {"version": 1, "dataset": "fixture", "reference_engine": "oracle",
                      "tables": {name: {"table": "lake." + name, "snapshot_id": "9223372036854775807",
                                        "server": dict(server)} for name in TPCDS_TABLES},
                      "queries": {"query1": {"row_count": row_count, "sha256": digest,
                                             "sql_sha256": hashlib.sha256(raw).hexdigest()}}}
            oracle_file.write_text(json.dumps(oracle))
            self.assertEqual(load_oracle(oracle_file, ["query1"], directory)[1],
                             {"query1": raw.decode()})
            query_file.write_text("SELECT 2;\n")
            with self.assertRaisesRegex(ValueError, "reference SQL"):
                load_oracle(oracle_file, ["query1"], directory)
            oracle["tables"]["store"]["snapshot_id"] = 9223372036854775807
            oracle_file.write_text(json.dumps(oracle))
            with self.assertRaisesRegex(ValueError, "store: .*snapshot ID"):
                load_oracle(oracle_file, ["query1"], directory)

    def test_io_canaries_require_every_pinned_dimension(self):
        names = ("query1", "query9", "query10")
        raw = b"SELECT 1;\n"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for name in names:
                (directory / f"{name}.sql").write_bytes(raw)
            oracle_file = directory / "oracle.json"
            count, digest = result_digest([(1,)])
            server = {"endpoint": "http://127.0.0.1:8181/catalog", "warehouse": "fixture",
                      "catalog_prefix": "", "expected_table_uuid": "b84bfbda-e52a-479c-afca-2718eac04df2",
                      "storage_root": "s3://warehouse/sales", "s3_endpoint": "http://127.0.0.1:9000",
                      "s3_region": "us-east-1"}
            oracle = {"version": 1, "dataset": "fixture", "reference_engine": "oracle",
                      "tables": {name: {"table": "lake." + name, "snapshot_id": "10",
                                        "server": dict(server)} for name in TPCDS_IO_TABLES},
                      "queries": {name: {"row_count": count, "sha256": digest,
                                         "sql_sha256": hashlib.sha256(raw).hexdigest()} for name in names}}
            for name in ("reason", "customer_address", "customer_demographics"):
                original = oracle["tables"].pop(name)
                oracle_file.write_text(json.dumps(oracle))
                with self.subTest(table=name), self.assertRaisesRegex(ValueError, name):
                    load_oracle(oracle_file, names, directory)
                oracle["tables"][name] = original

            oracle["tables"]["reason"]["snapshot_id"] = "11"
            oracle_file.write_text(json.dumps(oracle))
            parsed, queries = load_oracle(oracle_file, names, directory)
            self.assertEqual(parsed["tables"]["reason"]["snapshot_id"], "11")
            self.assertEqual(set(queries), set(names))

    def test_matching_rows_and_pin_cannot_substitute_catalog_authority(self):
        target = {"table": "fixture.orders", "snapshot_id": "1", "server": {"endpoint": "primary"}}
        actual = {**target, "server": {"endpoint": "other"}}
        with self.assertRaisesRegex(ValueError, "orders"):
            verify_attachments({"orders": target}, {"orders": actual})

    def test_receipt_records_connection_failure_and_refuses_existing_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "receipt.json"
            args = SimpleNamespace(receipt=output, source_sha="0" * 40, package_sha256="0" * 64,
                                   configuration="fixture", warmup=False, fixture_schema="fixture",
                                   workload="custom_exploratory",
                                   timeout=1, samples=1, oracle="unused", queries="unused")
            with patch("pinned_receipt.load_oracle", return_value=({}, {})):
                def fail_connect():
                    raise OSError("fixture database unavailable")

                self.assertFalse(run_pinned(fail_connect, args, ["query1"], RuntimeError))
                written = output.read_text()
                self.assertEqual(json.loads(written)["status"], "FAIL")
                with self.assertRaises(FileExistsError):
                    run_pinned(fail_connect, args, ["query1"], RuntimeError)
                self.assertEqual(output.read_text(), written)

    def test_q35_receipt_captures_file_open_settings_when_available(self):
        args = SimpleNamespace(source_sha="0" * 40, package_sha256="0" * 64,
                               configuration="fixture", warmup=False, fixture_schema="fixture",
                               workload="shipped_tpcds_q35_pullup", timeout=1, samples=1,
                               oracle="unused", queries="unused", profile_id="fixture")
        oracle = {"tables": {}, "queries": {"query35": {}}}
        for file_open_settings, cache_state in (({}, "absent"),
                                                ({"lakehouse.file_open_concurrency": "3",
                                                  "lakehouse.file_open_server_limit": "6"}, "exposed")):
            with self.subTest(file_open_settings=file_open_settings, cache_state=cache_state):
                conn = MagicMock()
                cur = conn.cursor.return_value.__enter__.return_value
                cur.fetchone.side_effect = [("pg", "lakehouse", "4MB", "0", "off"), (cache_state,), (False,)]
                controls = ({"lakehouse.cache_enabled": "off", "lakehouse.cache_max_bytes": "64MB"}
                            if cache_state == "absent" else {"lakehouse.cache_max_bytes_kb": "256MB"})
                cache_captured = []

                def settings_rows():
                    query, (requested,) = cur.execute.call_args.args
                    self.assertIn("pg_settings", query)
                    return [(name, value) for name, value in (file_open_settings | controls).items()
                            if name in requested]

                cur.fetchall.side_effect = settings_rows

                def finish_pair(cur, query, expected, samples, warmup, record, *, capture_origin,
                                capture_cache):
                    cache_captured.append(capture_cache)
                    record["status"] = "PASS"

                output = StringIO()
                with (patch("pinned_receipt.load_oracle", return_value=(oracle, {"query35": "SELECT 1"})),
                      patch("pinned_receipt.preflight"),
                      patch("pinned_receipt.collect_pullup_statistics", return_value={}),
                      patch("pinned_receipt.collect_pullup_samples", side_effect=finish_pair)):
                    self.assertTrue(write_receipt(lambda: conn, args, ("query35",), RuntimeError, output))
                receipt = json.loads(output.getvalue())
                self.assertEqual(receipt["block_cache"], cache_state)
                self.assertEqual(cache_captured, [cache_state == "exposed"])
                # the receipt says whether a warmup ran, not what it did to a cache
                self.assertEqual(receipt["warmup"], "none")
                self.assertNotIn("cache_state", receipt)
                observed = receipt["observed_settings"]
                admitted = {name: value for name, value in observed.items()
                            if name.startswith("lakehouse.file_open_")}
                self.assertEqual(admitted, file_open_settings)
                self.assertEqual({k: v for k, v in observed.items() if k.startswith("lakehouse.cache_")}, controls)

    def test_q35_records_local_statistics_coverage_including_missing_estimates(self):
        cur = Mock()
        observations = [("catalog_sales", -1.0, 0, name, False, None, None, None)
                        for name in ("cs_ext_discount_amt", "cs_item_sk", "cs_sold_date_sk")]
        observations += [("date_dim", 2.0, 1, name, True, -1.0, 0.0, width)
                         for name, width in (("d_date", 4), ("d_date_sk", 8))]
        observations += [("item", 1.0, 1, name, True, -1.0, 0.0, 8)
                         for name in ("i_item_sk", "i_manufact_id")]
        cur.fetchall.return_value = observations
        result = collect_pullup_statistics(cur, "bench")
        self.assertEqual(result["catalog_sales"]["reltuples"], -1)
        self.assertFalse(result["catalog_sales"]["columns"]["cs_item_sk"]["visible"])
        self.assertEqual(result["date_dim"]["columns"]["d_date"]["n_distinct"], -1)
        cur.fetchall.return_value = observations[:-1]
        with self.assertRaisesRegex(ValueError, "item: missing columns"):
            collect_pullup_statistics(cur, "bench")

    def test_pullup_measurement_alternates_modes_and_requires_distinct_plans(self):
        class Cursor:
            connection = SimpleNamespace(closed=False)
            def __init__(self, same_plan=False, late_mismatch=False, missing_join=None,
                         initplan=None, cartesian=None, quoted=False, scalar_threshold=False):
                self.same_plan = same_plan
                self.late_mismatch = late_mismatch
                self.missing_join = missing_join
                self.initplan = initplan
                self.cartesian = cartesian
                self.quoted = quoted
                self.scalar_threshold = scalar_threshold
                self.mode = None
                self.modes = []
                self.origin_resets = 0

            def execute(self, query, params=None):
                self.query = query
                if query.startswith("SET LOCAL lakehouse.agg_pullup"):
                    (self.mode,) = params
                    self.modes.append(self.mode)
                if "origin_stats_reset()" in query:
                    self.origin_resets += 1

            def fetchone(self):
                if self.query.startswith("EXPLAIN"):
                    plan = (self.mode if not self.same_plan else "off")
                    if self.late_mismatch and "ANALYZE" in self.query and self.mode == "on":
                        plan = "off"
                    sales = {"Node Type": "Foreign Scan", "Relation Name": "catalog_sales",
                             "Alias": "sales_inner", "Parent Relationship": "Outer"}
                    date = {"Node Type": "Foreign Scan", "Relation Name": "date_dim",
                            "Alias": "date_inner", "Parent Relationship": "Inner"}
                    if plan == self.initplan:
                        inputs = [sales, {"Node Type": "Aggregate", "Parent Relationship": "InitPlan",
                                          "Plans": [date]}]
                    elif plan == self.missing_join:
                        inputs = [sales]
                    else:
                        join = {"Node Type": "Merge Join", "Join Type": "Inner",
                                "Parent Relationship": "Outer", "Plans": [sales, date]}
                        if self.cartesian != plan:
                            join["Merge Cond"] = ('("date_inner"."d_date_sk" = "sales_inner"."cs_sold_date_sk")'
                                                  if self.quoted else
                                                  "(sales_inner.cs_sold_date_sk = date_inner.d_date_sk)")
                        inputs = [join]
                    expression = ('(1.3 * "avg"("sales_inner"."cs_ext_discount_amt"))' if self.quoted else
                                  "(1.3 * avg(sales_inner.cs_ext_discount_amt))")
                    node = {"Node Type": "Aggregate", "Plans": inputs, "Output": [expression]}
                    if plan == "on":
                        node["Group Key"] = ['"sales_inner"."cs_item_sk"' if self.quoted else "sales_inner.cs_item_sk"]
                    else:
                        node["Parent Relationship"] = "SubPlan"
                    if plan == "on" and self.scalar_threshold:
                        node = {"Node Type": "Limit", "Parent Relationship": "InitPlan", "Plans": [node]}
                    return ([{"Plan": {"Plans": [date, node]}}],)
                if "pg_backend_pid()" in self.query:
                    return (42, self.mode)
                if "origin_stats()" in self.query:
                    return ({"range_gets": 1},)
                raise AssertionError(self.query)

        sample = {"status": "PASS", "elapsed_seconds": 1}
        with patch("pinned_receipt.attempt", side_effect=lambda *args: sample.copy()) as run:
            cur = Cursor()
            record = {}
            collect_pullup_samples(cur, "SELECT 1", {}, 2, False, record, capture_origin=True)
            self.assertEqual(cur.modes, ["off", "on", "off", "on", "on", "off", "off", "on"])
            self.assertEqual(run.call_count, 4)
            self.assertEqual(cur.origin_resets, 4)
            self.assertEqual(record["status"], "PASS")
            self.assertEqual(record["backend_pid"], 42)
            self.assertEqual(record["arms"]["off"]["samples"][0]["origin"], {"range_gets": 1})
            self.assertIn("analyzed_plan", record["arms"]["on"])

            run.reset_mock()
            cur = Cursor(same_plan=True)
            with self.assertRaisesRegex(ValueError, "expected the grouped aggregate"):
                collect_pullup_samples(cur, "SELECT 1", {}, 1, False, {}, capture_origin=True)
            self.assertEqual(run.call_count, 0)

        with patch("pinned_receipt.attempt", return_value=sample) as run:
            for mode in ("off", "on"):
                for cursor in (Cursor(missing_join=mode), Cursor(initplan=mode), Cursor(cartesian=mode)):
                    with self.subTest(mode=mode, initplan=cursor.initplan, cartesian=cursor.cartesian):
                        with self.assertRaisesRegex(ValueError, f"pullup {mode}"):
                            collect_pullup_samples(cursor, "SELECT 1", {}, 1, False,
                                                   {}, capture_origin=False)
            with self.assertRaisesRegex(ValueError, "pullup on"):
                collect_pullup_samples(Cursor(scalar_threshold=True), "SELECT 1", {}, 1, False,
                                       {}, capture_origin=False)
            run.assert_not_called()

        with patch("pinned_receipt.attempt", side_effect=lambda *args: sample.copy()):
            cur = Cursor(quoted=True)
            record = {}
            collect_pullup_samples(cur, "SELECT 1", {}, 1, False, record, capture_origin=False)
            self.assertEqual(record["origin_counters"], "unavailable")
            self.assertEqual(cur.origin_resets, 0)
            self.assertNotIn("origin", record["arms"]["off"]["samples"][0])

        with patch("pinned_receipt.attempt", side_effect=lambda *args: sample.copy()):
            record = {}
            with self.assertRaisesRegex(ValueError, "expected the grouped aggregate"):
                collect_pullup_samples(Cursor(late_mismatch=True), "SELECT 1", {}, 5, False,
                                       record, capture_origin=False)
            self.assertEqual(record["status"], "FAIL")
            self.assertEqual(len(record["arms"]["off"]["samples"]), 5)
            self.assertNotIn("summary", record["arms"]["off"])
            self.assertNotIn("summary", record["arms"]["on"])
            self.assertIn("analyzed_plan", record["arms"]["on"])

        with patch("pinned_receipt.attempt", side_effect=[sample, {"status": "RESULT_MISMATCH"}]):
            record = {}
            collect_pullup_samples(Cursor(), "SELECT 1", {}, 2, False, record, capture_origin=True)
            self.assertEqual(record["status"], "FAIL")
            self.assertEqual(record["arms"]["on"]["samples"][0]["status"], "RESULT_MISMATCH")
            self.assertNotIn("analyzed_plan", record["arms"]["on"])

    def test_percentiles_need_samples_and_no_failed_attempts(self):
        def samples(n):
            return [{"status": "PASS", "elapsed_seconds": i} for i in range(1, n + 1)]

        # RULES §10: three matched samples report a median and a range
        self.assertIsNone(summarize_samples(samples(2))["median_seconds"])
        self.assertIsNone(summarize_samples(samples(2))["min_seconds"])
        three = summarize_samples(samples(3))
        self.assertEqual((three["median_seconds"], three["min_seconds"], three["max_seconds"]),
                         (2, 1, 3))
        self.assertEqual(summarize_samples(samples(5))["median_seconds"], 3)
        self.assertIsNone(summarize_samples(samples(99))["p99_seconds"])
        self.assertEqual(summarize_samples(samples(100))["p95_seconds"], 95)
        self.assertEqual(summarize_samples(samples(100))["p99_seconds"], 99)
        failed = samples(100) + [{"status": "TIMEOUT", "elapsed_seconds": 101}]
        self.assertEqual(summarize_samples(failed)["attempts"], 101)
        self.assertIsNone(summarize_samples(failed)["median_seconds"])


# The reuse pair (spec 23 §9): both settings set off against the defaults.
REUSE_SETS = {"off": {"lakehouse.reuse_scope": "off", "lakehouse.skip_file_head": "off"},
              "defaults": {"lakehouse.reuse_scope": "statement", "lakehouse.skip_file_head": "on"}}
REUSE_PINNED = {"lakehouse.reuse_metadata": "off", "max_parallel_workers_per_gather": "0"}
# What an attempt's ledgers show on the scripted backend: with skip_file_head
# off each open is a HEAD, with it on none. The pair reads bound tables, where
# two scans of one table share nothing (spec 23 §4; module 06b), so unless the
# statement runs a scan again the arms agree on every other counter.
ORIGIN = {"off": {"head_gets": 7, "whole_gets": 6, "whole_bytes": 4382, "range_gets": 52,
                  "range_bytes": 19073, "stream_gets": 0, "stream_bytes": 0},
          "defaults": {"head_gets": 0, "whole_gets": 6, "whole_bytes": 4382, "range_gets": 52,
                       "range_bytes": 19073, "stream_gets": 0, "stream_bytes": 0}}
REQUESTS = {"catalog_config_gets": 3, "catalog_load_table_gets": 3, "catalog_list_gets": 0,
            "read_scopes": 0, "validate_gets": 0, "validated_reuses": 0,
            "invalidated_discards": 0, "auth_failures": 0}
Q35_PLAN = {"Plan": {"Node Type": "Aggregate", "Total Cost": 41831.5, "Plans": [
    {"Node Type": "Hash Join", "Join Type": "Inner", "Total Cost": 41830.3, "Plans": [
        {"Node Type": "Foreign Scan", "Relation Name": "catalog_sales", "Alias": "catalog_sales"},
        {"Node Type": "Foreign Scan", "Relation Name": "date_dim", "Alias": "date_dim"}]},
    {"Node Type": "Foreign Scan", "Relation Name": "item", "Alias": "item"}]}, "Planning Time": 0.317}


class ReuseCursor:
    """One backend's answers to the statements of the reuse pair: each arm's
    settings, the plans, and the ledgers of each attempt. `effective` is what
    `current_setting` reports instead of what the arm set, `plans` a plain
    plan other than the shared one, `origin` and `requests` what the nth
    attempt of an arm reads from its ledgers."""

    def __init__(self, effective=None, plans=None, origin=None, requests=None, pid=42, cache=None):
        self.connection = SimpleNamespace(closed=False)
        self.effective, self.plans = effective or {}, plans or {}
        self.origin = origin or (lambda arm, number: ORIGIN[arm])
        self.requests = requests or (lambda arm, number: REQUESTS)
        # the block cache's counters on the nth read of `cache_stats()`
        self.cache = cache or (lambda number: (number * 10, number * 2, number * 1000))
        self.cache_reads = 0
        self.kinds = []
        self.pid = pid
        self.sets, self.resets, self.explains = [], [], []
        self.reads = {}
        self.query, self.values, self.arm = None, {}, None

    def execute(self, query, params=None):
        self.query = query
        for kind in ("origin_stats_reset()", "request_stats_reset()"):
            if kind in query:
                self.kinds.append(kind)
        if query.startswith("SET LOCAL lakehouse."):
            self.sets.append(query)
            self.values = {name: value.strip("'") for name, value in
                           re.findall(r"SET LOCAL (\S+) = ([^;]+);", query)}
            self.arm = "defaults" if self.values["lakehouse.reuse_scope"] == "statement" else "off"
        if query.startswith("EXPLAIN"):
            self.explains.append(self.arm)
        for ledger in ("origin_stats_reset()", "request_stats_reset()"):
            if ledger in query:
                self.resets.append(ledger)

    def fetchone(self):
        if self.query.startswith("EXPLAIN"):
            plan = self.plans.get(self.arm, Q35_PLAN)
            if "ANALYZE" in self.query:
                return ([dict(plan, Plan=dict(plan["Plan"], **{"Actual Rows": 1}))],)
            return ([plan],)
        if "pg_backend_pid()" in self.query:
            names = re.findall(r"current_setting\('([^']+)'\)", self.query)
            return (self.pid, *(self.effective.get(name, self.values[name]) for name in names))
        if "origin_stats()" in self.query:
            self.kinds.append("origin_stats()")
            self.reads[self.arm] = self.reads.get(self.arm, 0) + 1
            return (dict(self.origin(self.arm, self.reads[self.arm])),)
        if "request_stats()" in self.query:
            self.kinds.append("request_stats()")
            return (dict(self.requests(self.arm, self.reads[self.arm])),)
        if "cache_stats()" in self.query:
            self.cache_reads += 1
            self.kinds.append("cache_stats()")
            return tuple(self.cache(self.cache_reads))
        raise AssertionError(self.query)


class ReusePairReceiptTest(unittest.TestCase):
    def test_cli_offers_the_reuse_set_beside_the_pullup_set(self):
        with patch.dict("sys.modules", psycopg2=MagicMock()):
            import lakehouse_perf
        for selected, workload in (("q35-pullup", "shipped_tpcds_q35_pullup"),
                                   ("q35-reuse-defaults", "shipped_tpcds_q35_reuse_defaults")):
            argv = ["lakehouse_perf.py", "--suite", "tpcds", "--qualification-set", selected,
                    "--fixture-schema", "pinned_bench", "--oracle", "oracle.json", "--receipt", "pair.json",
                    "--source-sha", "0" * 40, "--package-sha256", "0" * 64, "--configuration", "fixture",
                    "--profile-id", "fixture", "--samples", "3"]
            with (self.subTest(set=selected), patch.object(sys, "argv", argv),
                  patch("sys.stdout", new_callable=io.StringIO),
                  patch.object(lakehouse_perf, "run_pinned", return_value=True) as run):
                with self.assertRaises(SystemExit) as stop:
                    lakehouse_perf.main()
                self.assertEqual(stop.exception.code, 0)
                args = run.call_args.args[1]
                self.assertEqual((args.workload, args.queries),
                                 (workload, str(lakehouse_perf.DEFAULT_SWEEP_QUERIES)))

    def test_cli_defaults_to_three_samples(self):
        # RULES §10: benchmark and qualification runs record at most three
        # timed samples per arm, so the runner's default is three.
        with patch.dict("sys.modules", psycopg2=MagicMock()):
            import lakehouse_perf
        argv = ["lakehouse_perf.py", "--suite", "tpcds", "--qualification-set", "q35-pullup",
                "--fixture-schema", "pinned_bench", "--oracle", "oracle.json", "--receipt", "pair.json",
                "--source-sha", "0" * 40, "--package-sha256", "0" * 64, "--configuration", "fixture",
                "--profile-id", "fixture"]
        with (patch.object(sys, "argv", argv), patch("sys.stdout", new_callable=io.StringIO),
              patch.object(lakehouse_perf, "run_pinned", return_value=True) as run):
            with self.assertRaises(SystemExit) as stop:
                lakehouse_perf.main()
            self.assertEqual(stop.exception.code, 0)
            self.assertEqual(run.call_args.args[1].samples, 3)
        with (patch.object(sys, "argv", argv + ["--samples", "4"]),
              patch("sys.stderr", new_callable=io.StringIO) as err,
              patch.object(lakehouse_perf, "run_pinned", return_value=True) as run):
            with self.assertRaises(SystemExit) as stop:
                lakehouse_perf.main()
            self.assertEqual(stop.exception.code, 2)
            self.assertIn("at most three timed samples per arm", err.getvalue())
            run.assert_not_called()

    def test_reuse_pair_alternates_arms_and_records_each_attempts_ledgers(self):
        sample = {"status": "PASS", "elapsed_seconds": 1}
        with patch("pinned_receipt.attempt", side_effect=lambda *args: sample.copy()) as run:
            cur = ReuseCursor()
            record = {}
            collect_reuse_samples(cur, "SELECT 1", {}, 3, True, record,
                                  capture_origin=True, capture_requests=True)
            self.assertEqual(record["status"], "PASS")
            self.assertEqual(run.call_count, 8)
        # both arms are recorded, then the warmup, each pair and the analyzed plans alternate
        order = [re.search(r"reuse_scope = '(\w+)'", statement)[1] for statement in cur.sets]
        attempts = [arm for index in range(-1, 3)
                    for arm in (("off", "defaults") if index % 2 == 0 else ("defaults", "off"))]
        self.assertEqual(order[:2] + order[-2:], ["off", "statement"] * 2)
        self.assertEqual([("statement" if arm == "defaults" else arm) for arm in attempts],
                         order[2:-2])
        for statement in cur.sets:
            self.assertEqual(dict.fromkeys(re.findall(r"SET LOCAL (\S+) = ", statement)),
                             dict.fromkeys(["lakehouse.reuse_scope", "lakehouse.skip_file_head",
                                            "lakehouse.reuse_metadata", "max_parallel_workers_per_gather"]))
        self.assertEqual(cur.resets, ["origin_stats_reset()", "request_stats_reset()"] * 8)
        self.assertEqual(cur.explains, ["off", "defaults", "off", "defaults"])
        self.assertEqual(record["backend_pid"], 42)
        self.assertEqual(record["origin_counters"], "storage_operations")
        self.assertEqual(record["request_ledger"], "catalog_requests")
        self.assertIs(record["plans_identical"], True)
        for mode, arm in record["arms"].items():
            # three matched samples give a median and a range; p95 and p99 need 100
            self.assertEqual(arm["summary"], {"attempts": 3, "matches": 3, "median_seconds": 1,
                                              "min_seconds": 1, "max_seconds": 1,
                                              "p95_seconds": None, "p99_seconds": None})
            self.assertIn("analyzed_plan", arm)
            self.assertEqual(arm["warmup"]["settings"], dict(REUSE_SETS[mode], **REUSE_PINNED))
            for observed in [arm["warmup"], *arm["samples"]]:
                self.assertEqual(observed["origin"], ORIGIN[mode])
                self.assertEqual(observed["requests"], REQUESTS)
                self.assertEqual(observed["backend_pid"], 42)
                self.assertEqual(observed["settings"], dict(REUSE_SETS[mode], **REUSE_PINNED))
        self.assertEqual(record["head_predicate"]["status"], "PASS")
        self.assertEqual(record["head_predicate"]["arms"],
                         {"defaults": ["head_gets == 0", "range_gets >= 2"],
                          "off": ["head_gets >= 1", "range_gets >= 2"]})
        self.assertEqual(record["head_predicate"]["attempts_checked"], {"off": 4, "defaults": 4})
        self.assertNotIn("failure", record)

    def test_reuse_arm_fails_when_a_setting_does_not_take(self):
        with patch("pinned_receipt.attempt", return_value={"status": "PASS"}) as run:
            for name, value in (("lakehouse.reuse_scope", "statement"),
                                ("lakehouse.skip_file_head", "on"),
                                ("lakehouse.reuse_metadata", "validate"),
                                ("max_parallel_workers_per_gather", "2")):
                with self.subTest(setting=name), self.assertRaisesRegex(
                        ValueError, "effective reuse settings"):
                    collect_reuse_samples(ReuseCursor(effective={name: value}), "SELECT 1", {}, 1, False, {},
                                          capture_origin=True, capture_requests=True)
            run.assert_not_called()

    def test_reuse_pair_fails_when_the_results_differ(self):
        sample = {"status": "PASS", "elapsed_seconds": 1}
        mismatch = {"status": "RESULT_MISMATCH", "row_count": 1, "sha256": "0" * 64, "elapsed_seconds": 1}
        with patch("pinned_receipt.attempt", side_effect=[sample, mismatch, sample]):
            record = {}
            collect_reuse_samples(ReuseCursor(), "SELECT 1", {}, 3, False, record,
                                  capture_origin=True, capture_requests=True)
        self.assertEqual(record["status"], "FAIL")
        self.assertEqual(record["arms"]["off"]["samples"], [sample])
        self.assertEqual(record["arms"]["defaults"]["samples"], [mismatch])
        self.assertIn("defaults arm, sample 1: RESULT_MISMATCH", record["failure"])
        for arm in record["arms"].values():
            self.assertNotIn("summary", arm)
            self.assertNotIn("analyzed_plan", arm)

    def test_reuse_pair_fails_when_the_head_predicate_does_not_hold(self):
        sample = {"status": "PASS", "elapsed_seconds": 1}
        for mode, number, origin, violated in (
                ("defaults", 2, dict(ORIGIN["defaults"], head_gets=1), ["head_gets == 0"]),
                ("off", 1, dict(ORIGIN["off"], head_gets=0), ["head_gets >= 1"]),
                ("off", 2, dict(ORIGIN["off"], range_gets=1), ["range_gets >= 2"])):
            with self.subTest(mode=mode, origin=origin), patch(
                    "pinned_receipt.attempt", side_effect=lambda *args: sample.copy()) as run:
                cur = ReuseCursor(origin=lambda arm, n: origin if (arm, n) == (mode, number) else ORIGIN[arm])
                record = {}
                collect_reuse_samples(cur, "SELECT 1", {}, 3, False, record,
                                      capture_origin=True, capture_requests=True)
                self.assertEqual(record["status"], "FAIL")
                self.assertLess(run.call_count, 6)
                self.assertEqual(record["head_predicate"]["status"], "FAIL")
                self.assertEqual(record["head_predicate"]["failed"],
                                 {"arm": mode, "sample": number, "origin": origin, "violated": violated})
                self.assertIn(f"{mode} arm, sample {number}: the HEAD predicate did not hold", record["failure"])
                self.assertIn(", ".join(violated), record["failure"])
                self.assertNotIn("summary", record["arms"]["off"])

    def test_reuse_pair_fails_when_the_arms_sample_counts_differ(self):
        sample = {"status": "PASS", "elapsed_seconds": 1}
        timeout = {"status": "TIMEOUT", "sqlstate": "57014", "elapsed_seconds": 1200}
        with patch("pinned_receipt.attempt", side_effect=[sample] * 5 + [timeout]):
            record = {}
            collect_reuse_samples(ReuseCursor(), "SELECT 1", {}, 3, False, record,
                                  capture_origin=True, capture_requests=True)
        self.assertEqual(record["status"], "FAIL")
        self.assertEqual(len(record["arms"]["off"]["samples"]), 3)
        self.assertEqual(record["arms"]["defaults"]["samples"][-1], timeout)
        self.assertIn("the arms' matched samples differ: off 3, defaults 2", record["failure"])
        self.assertIn("defaults arm, sample 3: TIMEOUT", record["failure"])
        for arm in record["arms"].values():
            self.assertNotIn("summary", arm)

    def test_reuse_pair_fails_when_the_plans_differ_but_not_on_planning_time(self):
        sample = {"status": "PASS", "elapsed_seconds": 1}
        with patch("pinned_receipt.attempt", return_value=sample) as run:
            costlier = dict(Q35_PLAN, Plan=dict(Q35_PLAN["Plan"], **{"Total Cost": 1.0}), **{"Planning Time": 9.9})
            record = {}
            collect_reuse_samples(ReuseCursor(plans={"defaults": costlier}), "SELECT 1", {}, 1, False, record,
                                  capture_origin=True, capture_requests=True)
            self.assertIs(record["plans_identical"], False)
            self.assertEqual(record["status"], "FAIL")
            self.assertIn("Plan.Total Cost", record["failure"])
            run.assert_not_called()

            # the planning time is a measurement of the run, not of the plan
            record = {}
            collect_reuse_samples(ReuseCursor(plans={"defaults": dict(Q35_PLAN, **{"Planning Time": 9.9})}),
                                  "SELECT 1", {}, 1, False, record, capture_origin=True, capture_requests=True)
            self.assertIs(record["plans_identical"], True)
            self.assertEqual(record["status"], "PASS")

    def test_reuse_pair_fails_when_a_scope_outlives_its_statement(self):
        sample = {"status": "PASS", "elapsed_seconds": 1}
        with patch("pinned_receipt.attempt", return_value=sample) as run:
            leaked = dict(REQUESTS, read_scopes=1)
            cur = ReuseCursor(requests=lambda arm, n: leaked if (arm, n) == ("off", 2) else REQUESTS)
            record = {}
            collect_reuse_samples(cur, "SELECT 1", {}, 3, False, record,
                                  capture_origin=True, capture_requests=True)
            self.assertEqual(record["status"], "FAIL")
            self.assertEqual(run.call_count, 4)
            self.assertIn("off arm, sample 2: read_scopes 1", record["failure"])
            self.assertNotIn("summary", record["arms"]["defaults"])

    def test_reuse_pair_without_the_origin_ledger_cannot_check_its_predicate(self):
        with patch("pinned_receipt.attempt", return_value={"status": "PASS", "elapsed_seconds": 1}) as run:
            cur = ReuseCursor()
            record = {}
            collect_reuse_samples(cur, "SELECT 1", {}, 2, False, record,
                                  capture_origin=False, capture_requests=False)
            self.assertEqual(record["status"], "FAIL")
            run.assert_not_called()
            self.assertEqual(cur.resets, [])
            self.assertEqual((record["origin_counters"], record["request_ledger"]), ("unavailable", "unavailable"))
            self.assertEqual(record["head_predicate"]["status"], "not checked")
            self.assertIn("lakehouse.origin_stats()", record["failure"])

            # the request ledger alone may be missing: the predicate is the origin counters'
            cur = ReuseCursor()
            record = {}
            collect_reuse_samples(cur, "SELECT 1", {}, 2, False, record,
                                  capture_origin=True, capture_requests=False)
            self.assertEqual(record["status"], "PASS")
            self.assertEqual(record["request_ledger"], "unavailable")
            self.assertEqual(cur.resets, ["origin_stats_reset()"] * 4)
            self.assertNotIn("requests", record["arms"]["off"]["samples"][0])

    def test_reuse_receipt_names_the_axis_and_the_settings_before_any_arm(self):
        args = SimpleNamespace(source_sha="0" * 40, package_sha256="0" * 64,
                               configuration="fixture", warmup=True, fixture_schema="fixture",
                               workload="shipped_tpcds_q35_reuse_defaults", timeout=1, samples=5,
                               oracle="unused", queries="unused", profile_id="fixture")
        oracle = {"tables": {}, "queries": {"query35": {}}}
        before = [("lakehouse.reuse_metadata", "off", "default"),
                  ("lakehouse.reuse_scope", "statement", "default"),
                  ("lakehouse.skip_file_head", "on", "default")]
        for ledgers, cache_state, capture in ((("exposed", "exposed"), "exposed", (True, True, True)),
                                              (("exposed", "not granted"), "not granted", (True, False, False)),
                                              (("absent", "exposed"), "absent", (False, True, False))):
            with self.subTest(ledgers=ledgers, cache_state=cache_state):
                conn = MagicMock()
                cur = conn.cursor.return_value.__enter__.return_value
                cur.fetchone.side_effect = [("pg", "lakehouse", "4MB", "2", "off"), (cache_state,), ledgers]

                def settings_rows():
                    query, (requested,) = cur.execute.call_args.args
                    self.assertIn("pg_settings", query)
                    return [(name, "on") for name in ("lakehouse.agg_pullup",) if name in requested]

                answers = iter([settings_rows, lambda: before])
                cur.fetchall.side_effect = lambda: next(answers)()
                calls = []

                def finish_pair(cur, query, expected, samples, warmup, record, *, capture_origin,
                                capture_requests, capture_cache):
                    calls.append((capture_origin, capture_requests, capture_cache))
                    record["status"] = "PASS"

                output = StringIO()
                with (patch("pinned_receipt.load_oracle", return_value=(oracle, {"query35": "SELECT 1"})),
                      patch("pinned_receipt.preflight"),
                      patch("pinned_receipt.collect_pullup_statistics", return_value={}),
                      patch("pinned_receipt.collect_reuse_samples", side_effect=finish_pair)):
                    self.assertTrue(write_receipt(lambda: conn, args, ("query35",), RuntimeError, output))
                receipt = json.loads(output.getvalue())
                self.assertEqual(calls, [capture])
                self.assertEqual(receipt["workload"], "shipped_tpcds_q35_reuse_defaults")
                self.assertEqual(receipt["differ_in"], ["lakehouse.reuse_scope", "lakehouse.skip_file_head"])
                self.assertEqual(receipt["arm_settings"],
                                 {arm: dict(settings, **REUSE_PINNED) for arm, settings in REUSE_SETS.items()})
                self.assertEqual(receipt["settings_before_any_arm"],
                                 {name: {"setting": setting, "source": source} for name, setting, source in before})
                self.assertEqual(receipt["ledgers"], {"lakehouse.origin_stats()": ledgers[0],
                                                      "lakehouse.request_stats()": ledgers[1]})
                self.assertEqual(receipt["block_cache"], cache_state)
                # the receipt says a warmup ran, not that a cache was filled by it
                self.assertEqual(receipt["warmup"], WARMUP_TAKEN)
                self.assertNotIn("cache_state", receipt)
                self.assertEqual(receipt["observed_settings"]["lakehouse.agg_pullup"], "on")

        # a server whose pg_settings lacks a reuse setting would echo a placeholder
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [("pg", "lakehouse", "4MB", "2", "off"), ("exposed",),
                                    ("exposed", "exposed")]
        cur.fetchall.side_effect = [[], before[1:]]
        output = StringIO()
        with (patch("pinned_receipt.load_oracle", return_value=(oracle, {"query35": "SELECT 1"})),
              patch("pinned_receipt.preflight"),
              patch("pinned_receipt.collect_pullup_statistics", return_value={}),
              patch("pinned_receipt.collect_reuse_samples") as pair):
            self.assertFalse(write_receipt(lambda: conn, args, ("query35",), RuntimeError, output))
            pair.assert_not_called()
            asked = [call.args for call in cur.execute.call_args_list
                     if "source FROM pg_settings" in call.args[0]]
            self.assertEqual(asked, [(
                "SELECT name, setting, source FROM pg_settings WHERE name = ANY(%s) ORDER BY name",
                (["lakehouse.reuse_metadata", "lakehouse.reuse_scope", "lakehouse.skip_file_head"],))])
        self.assertIn("does not expose the reader reuse settings", json.loads(output.getvalue())["validation_error"])

    def test_failed_attempt_records_available_counters_before_stopping(self):
        for warmup, status, closed, cleanup in (
            (True, "RESULT_MISMATCH", False, False),
            (False, "TIMEOUT", False, False),
            (False, "ERROR", True, False),
            (True, "CLEANUP_ERROR", False, True),
        ):
            with self.subTest(status=status):
                cur = ReuseCursor()
                sample = {"status": status, "elapsed_seconds": 1}
                if cleanup:
                    sample["cleanup_error"] = {"sqlstate": "XX000"}

                def fail(*args):
                    cur.connection.closed = closed
                    return sample

                record = {}
                with patch("pinned_receipt.attempt", side_effect=fail):
                    collect_reuse_samples(cur, "SELECT 1", {}, 1, warmup, record,
                                          capture_origin=True, capture_requests=True, capture_cache=True)
                self.assertEqual(record["status"], "FAIL")
                self.assertIn(status, record["failure"])
                self.assertNotIn("summary", record["arms"]["off"])
                if closed or cleanup:
                    self.assertEqual(cur.cache_reads, 1)
                    self.assertNotIn("cache", sample)
                else:
                    self.assertEqual(sample["cache"], {"hits": 10, "misses": 2, "fetched_bytes": 1000})
                    self.assertIn("origin", sample)
                    self.assertIn("requests", sample)

    def test_each_attempt_carries_the_block_cache_counters_when_captured(self):
        sample = {"status": "PASS", "elapsed_seconds": 1}
        with patch("pinned_receipt.attempt", side_effect=lambda *args: sample.copy()):
            cur = ReuseCursor()
            record = {}
            collect_reuse_samples(cur, "SELECT 1", {}, 2, True, record,
                                  capture_origin=True, capture_requests=True, capture_cache=True)
        self.assertEqual(record["status"], "PASS")
        # the counters are read just before each attempt and again after its ledgers
        self.assertEqual(cur.cache_reads, 12)
        one_attempt = ["cache_stats()", "origin_stats_reset()", "request_stats_reset()", "origin_stats()",
                       "request_stats()", "cache_stats()"]
        self.assertEqual(cur.kinds, one_attempt * 6)
        for mode, arm in record["arms"].items():
            for observed in [arm["warmup"], *arm["samples"]]:
                self.assertEqual(observed["cache"], {"hits": 10, "misses": 2, "fetched_bytes": 1000})
        with patch("pinned_receipt.attempt", return_value=sample):
            cur = ReuseCursor()
            record = {}
            collect_reuse_samples(cur, "SELECT 1", {}, 1, False, record,
                                  capture_origin=True, capture_requests=True)
            self.assertEqual(cur.cache_reads, 0)
            self.assertNotIn("cache", record["arms"]["off"]["samples"][0])
        # the planner pair captures them too: one backend, the two plans, no catalog ledger
        with patch("pinned_receipt.attempt", side_effect=lambda *args: sample.copy()):
            class PullupCacheCursor(ReuseCursor):
                def __init__(self):
                    super().__init__()
                    self.mode = None

                def execute(self, query, params=None):
                    self.query = query
                    if query.startswith("SET LOCAL lakehouse.agg_pullup"):
                        (self.mode,) = params
                    if "origin_stats_reset()" in query:
                        self.kinds.append("origin_stats_reset()")

                def fetchone(self):
                    if self.query.startswith("EXPLAIN"):
                        sales = {"Node Type": "Foreign Scan", "Relation Name": "catalog_sales",
                                 "Alias": "sales_inner", "Parent Relationship": "Outer"}
                        date = {"Node Type": "Foreign Scan", "Relation Name": "date_dim",
                                "Alias": "date_inner", "Parent Relationship": "Inner"}
                        join = {"Node Type": "Merge Join", "Join Type": "Inner", "Parent Relationship": "Outer",
                                "Merge Cond": "(sales_inner.cs_sold_date_sk = date_inner.d_date_sk)",
                                "Plans": [sales, date]}
                        node = {"Node Type": "Aggregate", "Plans": [join],
                                "Output": ["(1.3 * avg(sales_inner.cs_ext_discount_amt))"]}
                        if self.mode == "on":
                            node["Group Key"] = ["sales_inner.cs_item_sk"]
                        else:
                            node["Parent Relationship"] = "SubPlan"
                        return ([{"Plan": {"Plans": [date, node]}}],)
                    if "pg_backend_pid()" in self.query:
                        return (42, self.mode)
                    if "origin_stats()" in self.query:
                        self.kinds.append("origin_stats()")
                        return ({"range_gets": 1},)
                    return super().fetchone()

            cur = PullupCacheCursor()
            record = {}
            collect_pullup_samples(cur, "SELECT 1", {}, 1, True, record, capture_origin=True,
                                   capture_cache=True)
            self.assertEqual(record["status"], "PASS")
            # a warmup and a sample in each of the two arms
            self.assertEqual(cur.cache_reads, 8)
            self.assertEqual(cur.kinds, ["cache_stats()", "origin_stats_reset()", "origin_stats()",
                                         "cache_stats()"] * 4)
            self.assertEqual(record["arms"]["on"]["samples"][0]["cache"],
                             {"hits": 10, "misses": 2, "fetched_bytes": 1000})
            self.assertEqual(record["arms"]["off"]["warmup"]["cache"],
                             {"hits": 10, "misses": 2, "fetched_bytes": 1000})

    def test_plain_sample_survives_a_failed_final_counter_read(self):
        class CounterError(Exception):
            pgcode = "57014"

        args = SimpleNamespace(source_sha="0"*40, package_sha256="0"*64, configuration="fixture",
                               warmup=False, fixture_schema="fixture", workload="custom_exploratory",
                               timeout=1, samples=1, oracle="unused", queries="unused")
        oracle = {"tables": {}, "queries": {"query1": {"row_count": 1, "sha256": "0"*64}}}
        conn = MagicMock()
        conn.closed = False
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [("pg", "lakehouse", "4MB", "2", "off"), ("exposed",),
                                    (0, 0, 0), CounterError()]
        sample = {"status": "PASS", "elapsed_seconds": 1}
        output = StringIO()
        with (patch("pinned_receipt.load_oracle", return_value=(oracle, {"query1": "SELECT 1"})),
              patch("pinned_receipt.preflight"), patch("pinned_receipt.attempt", return_value=sample)):
            self.assertFalse(write_receipt(lambda: conn, args, ("query1",), CounterError, output))
        receipt = json.loads(output.getvalue())
        self.assertEqual(receipt["database_error"]["sqlstate"], "57014")
        self.assertEqual(receipt["queries"]["query1"]["samples"], [sample])

    def test_plain_canaries_carry_the_block_cache_counters_when_exposed(self):
        args = SimpleNamespace(source_sha="0" * 40, package_sha256="0" * 64,
                               configuration="fixture", warmup=True, fixture_schema="fixture",
                               workload="custom_exploratory", timeout=1, samples=2, oracle="unused",
                               queries="unused")
        oracle = {"tables": {}, "queries": {"query1": {"row_count": 1, "sha256": "0" * 64}}}
        for cache_state, counters in (("exposed", [(0, 0, 0), (3, 5, 1000), (10, 20, 2000), (13, 25, 3000),
                                    (20, 30, 4000), (23, 35, 5000)]),
                                      ("absent", [])):
            with self.subTest(cache_state=cache_state):
                conn = MagicMock()
                conn.closed = False
                cur = conn.cursor.return_value.__enter__.return_value
                cur.fetchone.side_effect = [("pg", "lakehouse", "4MB", "2", "off"), (cache_state,)] + counters
                output = StringIO()
                with (patch("pinned_receipt.load_oracle", return_value=(oracle, {"query1": "SELECT 1"})),
                      patch("pinned_receipt.preflight"),
                      patch("pinned_receipt.attempt", return_value={"status": "PASS", "elapsed_seconds": 1})):
                    self.assertTrue(write_receipt(lambda: conn, args, ("query1",), RuntimeError, output))
                receipt = json.loads(output.getvalue())
                self.assertEqual(receipt["block_cache"], cache_state)
                self.assertEqual(receipt["warmup"], WARMUP_TAKEN)
                canary = receipt["queries"]["query1"]
                if cache_state == "exposed":
                    for observed in [canary["warmup"], *canary["samples"]]:
                        self.assertEqual(observed["cache"], {"hits": 3, "misses": 5, "fetched_bytes": 1000})
                else:
                    for observed in [canary["warmup"], *canary["samples"]]:
                        self.assertNotIn("cache", observed)
                    self.assertEqual(cur.fetchone.call_count, 2)


class Q35DeliveryEvidence(unittest.TestCase):
    def setUp(self):
        # The same object is opened independently twice. A partial hit
        # leaves a conditional origin miss under the first open.
        self.plan = dict(profile=delivery.PROFILE, run="a"*64, owner="b"*64, configuration="c"*64,
                         opens=[dict(object="d"*64, generation="e"*64, length=32,
                                     spans=[[8, 5], [16, 8]], retained=[[8, 5]]),
                                dict(object="d"*64, generation="e"*64, length=32,
                                     spans=[[8, 5]], retained=[[8, 5]])])
        self.sample = dict(profile=delivery.PROFILE, run="a"*64, owner="b"*64, configuration="c"*64,
                           result=delivery.oracle(), tiers=[["disk", "origin"], ["memory"]],
                           origin=dict(range_gets=3, range_bytes=10),
                           delivery_v1=dict(handle_hits=0, handle_bytes=0, memory_hits=1, memory_bytes=5,
                                            disk_hits=1, disk_bytes=5, validation_probes=2, validated_objects=2))

        def get(handle, start, size):
            return dict(handle=handle, method="GET", object="d"*64, condition="e"*64, generation="e"*64,
                        status=206, start=start, size=size, total=32, body_bytes=size)

        self.provider = dict(profile=delivery.PROFILE, run="a"*64, attempts=[get(0, 0, 1), get(0, 16, 8), get(1, 0, 1)])
        self.capture_demand()

    def capture_demand(self):
        self.sample["observed"] = [{key: deepcopy(opened[key]) for key in ("object", "generation", "length", "spans")}
                                   for opened in self.plan["opens"]]

    def test_receipt_requires_the_frozen_plan_and_unambiguous_json(self):
        with tempfile.TemporaryDirectory() as folder:
            files = [Path(folder) / key for key in ("plan", "sample", "provider")]
            for path, data in zip(files, (self.plan, self.sample, self.provider)):
                path.write_text(json.dumps(data))
            frozen = hashlib.sha256(files[0].read_bytes()).hexdigest()
            argv = ["q35_delivery", "--profile", delivery.PROFILE, "--plan-sha256", frozen, *map(str, files)]
            with patch.object(sys, "argv", argv), patch("sys.stdout", new_callable=StringIO) as output:
                delivery.main()
                self.assertEqual(json.loads(output.getvalue())["cache_served_bytes"], 10)
            for path, content in [(files[0], " " + files[0].read_text()),
                                  (files[2], '{"attempts":[],' + files[2].read_text()[1:])]:
                original = path.read_text()
                path.write_text(content)
                with patch.object(sys, "argv", argv), patch("sys.stderr", StringIO()), self.assertRaises(SystemExit) as error:
                    delivery.main()
                self.assertEqual(error.exception.code, 2)
                path.write_text(original)

    def test_two_opens_promotion_and_miss(self):
        result = delivery.verify(self.plan, self.sample, self.provider)
        self.assertEqual(result["cache_served_bytes"], 10)
        self.assertEqual(result["range_bytes"], 10)
        self.assertEqual(result["demand_bytes"], 18)
        self.assertEqual(result["probes"], 2)
        # Reading a range strictly inside the retained block is valid.
        for opened in self.plan["opens"]:
            opened["retained"] = [[0, 2], [7, 6]]
        self.assertEqual(delivery.verify(self.plan, self.sample, self.provider), result)

    def test_reject_a_second_open_dropping_the_same_objects_probe(self):
        self.plan["opens"][1]["retained"] = []
        self.sample["tiers"][1] = ["origin"]
        self.provider["attempts"][2].update(start=8, size=5, body_bytes=5)
        self.sample["delivery_v1"].update(validation_probes=1, validated_objects=1, memory_hits=0, memory_bytes=0)
        self.sample["origin"].update(range_bytes=14)
        with self.assertRaises(ValueError):
            delivery.verify(self.plan, self.sample, self.provider)

    def test_reject_consistent_but_unrepresentable_counters(self):
        maximum = 2**63 - 1
        for opened in self.plan["opens"]:
            opened.update(length=maximum, retained=[[0, 1]], spans=[[0, 1]])
        for event in self.provider["attempts"]:
            event.update(total=maximum)
        self.plan["opens"][0]["spans"].append([1, maximum - 1])
        self.provider["attempts"][1].update(start=1, size=maximum - 1, body_bytes=maximum - 1)
        self.sample["delivery_v1"].update(disk_bytes=1, memory_bytes=1)
        self.sample["origin"].update(range_bytes=maximum+1)
        self.capture_demand()
        with self.assertRaises(ValueError):
            delivery.verify(self.plan, self.sample, self.provider)

        for opened in self.plan["opens"]:
            opened.update(retained=[[0, maximum]], spans=[[0, maximum]]*2)
        self.provider["attempts"].pop(1)
        self.sample.update(tiers=[["memory", "memory"]]*2)
        self.sample["delivery_v1"].update(memory_hits=4, memory_bytes=4*maximum, disk_hits=0, disk_bytes=0)
        self.sample["origin"].update(range_gets=2, range_bytes=2)
        self.capture_demand()
        with self.assertRaises(ValueError):
            delivery.verify(self.plan, self.sample, self.provider)

    def test_reject_wrong_profile_missing_probe_replacement_and_invented_delivery(self):
        for change in (
            lambda p, s, w: p.update(profile="statement-local"),
            lambda p, s, w: s.update(owner="f"*64),
            lambda p, s, w: s["result"].update(row_count=2),
            lambda p, s, w: w.update(run="f"*64),
            lambda p, s, w: w["attempts"].pop(),
            lambda p, s, w: w["attempts"].reverse(),
            lambda p, s, w: w["attempts"][0].update(status=403),
            lambda p, s, w: w["attempts"][0].update(method="HEAD"),
            lambda p, s, w: w["attempts"][1].update(generation="f"*64),
            lambda p, s, w: w["attempts"][1].update(condition=None),
            lambda p, s, w: w["attempts"][1].update(body_bytes=7),
            lambda p, s, w: w["attempts"][2].update(handle=0),
            lambda p, s, w: w["attempts"][0].update(size=True),
            lambda p, s, w: s["observed"][1].update(spans=[[9, 5]]),
            lambda p, s, w: s["observed"][0].update(object="f"*64),
            lambda p, s, w: s["tiers"][0].append("memory"),
            lambda p, s, w: s["tiers"][0].__setitem__(1, "disk"),
            lambda p, s, w: s["delivery_v1"].update(memory_hits=2, memory_bytes=10),
            lambda p, s, w: s["origin"].update(range_bytes=8),
            lambda p, s, w: p["opens"][0].update(length=18),
            lambda p, s, w: p["opens"][0].update(retained=[[8, 4]]),
            lambda p, s, w: p["opens"][1].update(retained=[[9, 5]]),
            lambda p, s, w: p["opens"][1].update(generation="f"*64),
            lambda p, s, w: w["attempts"].append(w["attempts"][0]),
            lambda p, s, w: w.update(denials=1),
            lambda p, s, w: p["opens"][0].update(retained=[[8, 5], [8, 5]]),
        ):
            with self.subTest(line=change.__code__.co_firstlineno):
                records = deepcopy((self.plan, self.sample, self.provider))
                change(*records)
                with self.assertRaises(ValueError):
                    delivery.verify(*records)


class PinnedPlanControlArchive(unittest.TestCase):
    fixtures = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"

    def load_run(self, archive, name):
        run = json.loads(archive.read(name))
        self.assertEqual(name, f"{run['experiment']}-{run['scale']}.json")
        census = json.loads((self.fixtures / "tpcds-hotspots" /
                             f"managed-projection-screen-{run['scale']}.json").read_text())
        tables = {"store_sales", "catalog_sales"}
        if name.startswith("statistics-"):
            tables.update(("date_dim", "item", "web_sales"))
        self.assertEqual(set(run["pins"]), tables)
        for table, binding in run["pins"].items():
            self.assertEqual(binding, {k: census["pins"][table][k] for k in ("uuid", "pin")})
        return run

    def test_managed_projection_at_fixed_coverage(self):
        with ZipFile(self.fixtures / "sf10-gap/pinned-plan-controls.zip") as archive:
            for scale in ("sf1", "sf10"):
                run = self.load_run(archive, f"projection-{scale}.json")
                self.assertEqual(set(run["results"]), {"store_sales", "catalog_sales"})
                for table, arms in run["results"].items():
                    with self.subTest(scale=scale, table=table):
                        reference, single, join = (arms[k] for k in ("reference", "single", "join"))
                        for arm in (single, join):
                            self.assertEqual(arm["status"], "matched")
                            for key in ("rows", "sha256", "type_oids"):
                                self.assertEqual(arm[key], reference[key])
                        coverage = [arm["reader_events"][0]["coverage"]["managed_published"]
                                    for arm in (single, join)]
                        self.assertEqual(coverage[0], coverage[1])
                        self.assertGreater(coverage[0]["file_opens"], 0)
                        self.assertEqual(coverage[0]["row_groups_pruned"], 0)
                        self.assertEqual(single["observed_io"], reference["observed_io"])
                        for metric in ("gets", "response_bytes"):
                            self.assertLess(single["observed_io"]["statement"][metric],
                                            join["observed_io"]["statement"][metric])

    def test_scoped_analyze_ranking_uses_pinned_results(self):
        with ZipFile(self.fixtures / "sf10-gap/pinned-plan-controls.zip") as archive:
            run = self.load_run(archive, "statistics-sf10.json")
        with (self.fixtures / "sf10-gap/cohorts.csv").open() as stream:
            oracle = {row["q"]: row for row in csv.DictReader(stream)}
        results = run["results"]
        self.assertEqual(set(results["maintenance"]), set(run["pins"]))
        self.assertEqual(set(results["runs"]), {"15", "35"})
        census = json.loads((self.fixtures / "tpcds-hotspots" /
                             "managed-projection-screen-sf10.json").read_text())
        for q, runs in results["runs"].items():
            self.assertEqual([r["schema"] for r in runs],
                             ["source", "sampled", "sampled", "source", "source", "sampled"])
            for r in runs:
                self.assertEqual(r["status"], "matched")
                self.assertEqual(r["sql_sha256"], census["queries"][q]["sql_sha256"])
                self.assertEqual((r["rows"], r["sha256"]),
                                 (int(oracle[q]["pg_rows"]), oracle[q]["pg_digest"]))


class ManagedJoinQualification(unittest.TestCase):
    fixtures = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"

    def setUp(self):
        with ZipFile(self.fixtures / "sf10-gap/managed-join-qualification.zip") as archive:
            self.receipts = {Path(name).stem: json.loads(archive.read(name)) for name in archive.namelist()}

    def check_matched(self, before, after):
        for arm in (before, after):
            self.assertEqual(arm["status"], "matched")
        for key in ("rows", "type_oids", "sha256", "sql_sha256"):
            self.assertEqual(before[key], after[key], key)

    @staticmethod
    def fact_scans(node, table):
        if node.get("Relation Name") == table:
            yield node
        for child in node.get("Plans", []):
            yield from ManagedJoinQualification.fact_scans(child, table)

    def test_identical_inner_join_with_fixed_controls(self):
        for scale in ("sf1", "sf10"):
            old, new = (self.receipts[f"{build}-{scale}"] for build in ("base", "after"))
            census = json.loads((self.fixtures / "tpcds-hotspots" /
                                 f"managed-projection-screen-{scale}.json").read_text())
            self.assertNotEqual(old["module_sha256"], new["module_sha256"])
            self.assertEqual(old["pins"], new["pins"])
            self.assertEqual(set(old["pins"]), {"store_sales", "catalog_sales"})
            for table, pin in old["pins"].items():
                self.assertEqual(pin, {key: census["pins"][table][key] for key in ("pin", "uuid")})
                before, after = old["results"][table], new["results"][table]
                for name in ("reference", "single", "join"):
                    self.check_matched(before[name], after[name])
                    if name != "join":
                        self.assertEqual(before[name]["observed_io"], after[name]["observed_io"])
                a, b = before["join"], after["join"]
                self.assertEqual(a["settings"], b["settings"])
                coverage_before, coverage_after = (
                    arm["reader_events"][0]["coverage"]["managed_published"] for arm in (a, b)
                )
                self.assertEqual(coverage_before, coverage_after)
                self.assertGreater(coverage_after["row_groups_examined"], 0)
                self.assertEqual(coverage_after["row_groups_pruned"], 0)
                for key in ("rows", "type_oids", "sha256"):
                    self.assertEqual(b[key], after["reference"][key])
                fact_a, = self.fact_scans(a["explain"]["Plan"], table)
                fact_b, = self.fact_scans(b["explain"]["Plan"], table)
                self.assertEqual(fact_a["Node Type"], "Seq Scan")
                self.assertEqual(fact_b["Lakehouse Cut Projection Candidate Columns"], 2)
                self.assertEqual(fact_b["Lakehouse Cut Projected Columns Applied"], 2)
                self.assertEqual(fact_a["Actual Loops"], fact_b["Actual Loops"])
                self.assertEqual(fact_a["Actual Rows"], fact_b["Actual Rows"])
                self.assertEqual(b["observed_io"], after["single"]["observed_io"])
                for metric in ("gets", "response_bytes"):
                    self.assertLess(b["observed_io"]["statement"][metric],
                                    a["observed_io"]["statement"][metric])

    def test_original_q15_and_sampled_worker_rotation(self):
        before, after = (self.receipts[f"{build}-q15"] for build in ("base", "after"))
        self.check_matched(before, after)
        census = json.loads((self.fixtures / "tpcds-hotspots/managed-projection-screen-sf10.json").read_text())
        self.assertEqual(after["sql_sha256"], census["queries"]["15"]["sql_sha256"])
        with (self.fixtures / "sf10-gap/cohorts.csv").open() as stream:
            oracle, = [row for row in csv.DictReader(stream) if row["q"] == "15"]
        self.assertEqual((after["rows"], after["sha256"]), (int(oracle["pg_rows"]), oracle["pg_digest"]))
        for name, record in (("base", before), ("after", after)):
            for scale in ("sf1", "sf10"):
                self.assertEqual(record["module_sha256"], self.receipts[f"{name}-{scale}"]["module_sha256"])
        for table, pin in after["pins"].items():
            self.assertEqual(pin, {k: census["pins"][table][k] for k in ("uuid", "pin")})
        self.assertEqual(before["pins"], after["pins"])
        self.assertEqual(before["settings"], after["settings"])
        study = self.receipts["workers"]
        self.assertEqual(study["module_sha256"], after["module_sha256"])
        self.assertEqual(study["pins"], after["pins"])
        runs = study["results"]["runs"]["15"]
        self.assertEqual([int(r["settings"]["max_parallel_workers_per_gather"]) for r in runs],
                         [0, 1, 2, 1, 2, 0, 2, 0, 1])
        common = dict(runs[0]["settings"])
        for run in runs:
            self.check_matched(after, run)
            expected = dict(common, max_parallel_workers_per_gather=run["settings"]["max_parallel_workers_per_gather"])
            self.assertEqual(run["settings"], expected)
            self.assertEqual(run["schema"], "sampled")
            self.assertEqual(set(run["parquet_ranges"]), set(study["pins"]))
            for table, metrics in run["parquet_ranges"].items():
                self.assertEqual(metrics["delivered_bytes"],
                                 run["observed_io"]["tables"][table]["parquet"]["response_bytes"])
                self.assertEqual(metrics["delivered_bytes"], metrics["unique_bytes"] + metrics["repeated_bytes"])
                self.assertGreater(metrics["unique_bytes"], 0)
                self.assertGreaterEqual(metrics["repeated_bytes"], 0)


class ManagedSemiQualification(unittest.TestCase):
    fixtures = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"

    @classmethod
    def setUpClass(cls):
        with ZipFile(cls.fixtures / "sf10-gap/managed-semi-qualification.zip") as archive:
            cls.arms = {Path(name).stem: json.loads(archive.read(name)) for name in archive.namelist()}

    def test_default_semijoin_and_off_on_exact_q15(self):
        for scale, old in (("sf1", "base-sf1"), ("sf10", "original")):
            baseline, candidate, off = (self.arms[k] for k in (old, "new-" + scale, "off-" + scale))
            census = json.loads((self.fixtures / "tpcds-hotspots" /
                                 f"managed-projection-screen-{scale}.json").read_text())
            self.assertEqual(candidate["sql_sha256"], census["queries"]["15"]["sql_sha256"])
            self.assertNotEqual(baseline["module_sha256"], candidate["module_sha256"])
            self.assertEqual(off["module_sha256"], candidate["module_sha256"])
            self.assertEqual((candidate["pruning_source"], off["pruning_source"]), ("default", "session"))
            self.assertEqual(candidate["settings"]["lakehouse.rowgroup_pruning"], "on")
            self.assertEqual(off["settings"]["lakehouse.rowgroup_pruning"], "off")
            baseline_coverage = baseline["reader_events"][0]["coverage"]["managed_published"]
            self.assertEqual(candidate["reader_events"][0]["coverage"]["managed_published"], baseline_coverage)
            for arm in (baseline, candidate, off):
                self.assertEqual(arm["status"], "matched")
                observed = arm["observed_io"]["statement"]
                event, = arm["reader_events"]
                self.assertFalse(event["coverage"]["parallel_plan"])
                self.assertEqual(event["storage"]["scoped_s3"]["attempts"], observed["gets"] + observed["heads"])
                for key in ("sql_sha256", "pins", "rows", "sha256", "type_oids"):
                    self.assertEqual(arm[key], candidate[key])
                if scale == "sf1":
                    for key in ("rows", "sha256", "type_oids"):
                        self.assertEqual(arm[key], arm["scoped_fdw_reference"][key])
                else:
                    with (self.fixtures / "sf10-gap/cohorts.csv").open() as stream:
                        oracle, = [r for r in csv.DictReader(stream) if r["q"] == "15"]
                    self.assertEqual((arm["rows"], arm["sha256"]), (int(oracle["pg_rows"]), oracle["pg_digest"]))
            for table, pin in candidate["pins"].items():
                self.assertEqual(pin, {k: census["pins"][table][k] for k in ("uuid", "pin")})
            for arm, widths in ((baseline, [0, 0, 2, 3]), (candidate, [2, 3, 4, 4]), (off, [0]*4)):
                scans = ManagedJoinQualification.fact_scans(arm["explain"]["Plan"], "store_sales")
                self.assertEqual(sorted(n.get("Lakehouse Cut Projected Columns Applied", 0) for n in scans), widths)
            for other in (baseline, off):
                for metric in ("gets", "response_bytes"):
                    self.assertLess(candidate["observed_io"]["statement"][metric], other["observed_io"]["statement"][metric])

    def test_scope_and_switch_receipts(self):
        for label, baseline in (("attributed", "original"), ("new-attributed", "new-sf10")):
            tagged, control = self.arms[label], self.arms[baseline]
            for key in ("pins", "module_sha256", "rows", "sha256", "type_oids", "settings"):
                self.assertEqual(tagged[key], control[key])
            self.assertEqual(tagged["control_sql_sha256"], control["sql_sha256"])
            self.assertNotEqual(tagged["instrumented_sql_sha256"], control["sql_sha256"])
            self.assertEqual(tagged["matches_control_io"], tagged["observed_io"] == control["observed_io"])
            scans = tagged["sales_scans"]
            self.assertEqual(set(scans), {"sales_cross_items", "sales_average", "sales_this_year", "sales_last_year"})
            for metric in ("gets", "heads", "response_bytes"):
                self.assertEqual(sum(s["io"]["all"][metric] for s in scans.values()),
                                 tagged["observed_io"]["tables"]["store_sales"]["all"][metric])
        for scale in ("sf1", "sf10"):
            switch = self.arms["switch-" + scale]
            self.assertEqual(switch["module_sha256"], self.arms["new-" + scale]["module_sha256"])
            self.assertEqual(set(switch["results"]), {"catalog_sales", "store_sales"})
            for table, arms in switch["results"].items():
                self.assertEqual(switch["pins"][table], self.arms["new-" + scale]["pins"][table])
                default, off = arms["default"], arms["off"]
                self.assertEqual(default["sql_sha256"], off["sql_sha256"])
                self.assertEqual((default["pruning_source"], off["pruning_source"]), ("default", "session"))
                for key in ("rows", "sha256", "type_oids"):
                    self.assertEqual(default[key], off[key])
                    self.assertEqual(default[key], arms["reference"][key])
                for metric in ("gets", "response_bytes"):
                    self.assertLess(default["observed_io"]["statement"][metric], off["observed_io"]["statement"][metric])


if __name__ == "__main__":
    unittest.main()
