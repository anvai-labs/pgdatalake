import hashlib
import json
import tempfile
import unittest
from datetime import date
from decimal import Decimal
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

from pinned_receipt import (
    TPCDS_IO_TABLES,
    TPCDS_TABLES,
    collect_pullup_samples,
    collect_pullup_statistics,
    compare_result,
    load_oracle,
    result_digest,
    run_pinned,
    summarize_samples,
    verify_attachments,
    write_receipt,
)

from sweep99 import query_files, summarize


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
        for file_open_settings in ({}, {"lakehouse.file_open_concurrency": "3",
                                        "lakehouse.file_open_server_limit": "6"}):
            with self.subTest(file_open_settings=file_open_settings):
                conn = MagicMock()
                cur = conn.cursor.return_value.__enter__.return_value
                cur.fetchone.side_effect = [("pg", "lakehouse", "4MB", "0", "off"), (False,)]

                def settings_rows():
                    query, (requested,) = cur.execute.call_args.args
                    self.assertIn("pg_settings", query)
                    return [(name, value) for name, value in file_open_settings.items()
                            if name in requested]

                cur.fetchall.side_effect = settings_rows

                def finish_pair(cur, query, expected, samples, warmup, record, *, capture_origin):
                    record["status"] = "PASS"

                output = StringIO()
                with (patch("pinned_receipt.load_oracle", return_value=(oracle, {"query35": "SELECT 1"})),
                      patch("pinned_receipt.preflight"),
                      patch("pinned_receipt.collect_pullup_statistics", return_value={}),
                      patch("pinned_receipt.collect_pullup_samples", side_effect=finish_pair)):
                    self.assertTrue(write_receipt(lambda: conn, args, ("query35",), RuntimeError, output))
                observed = json.loads(output.getvalue())["observed_settings"]
                admitted = {name: value for name, value in observed.items()
                            if name.startswith("lakehouse.file_open_")}
                self.assertEqual(admitted, file_open_settings)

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

        self.assertIsNone(summarize_samples(samples(4))["median_seconds"])
        self.assertEqual(summarize_samples(samples(5))["median_seconds"], 3)
        self.assertIsNone(summarize_samples(samples(99))["p99_seconds"])
        self.assertEqual(summarize_samples(samples(100))["p95_seconds"], 95)
        self.assertEqual(summarize_samples(samples(100))["p99_seconds"], 99)
        failed = samples(100) + [{"status": "TIMEOUT", "elapsed_seconds": 101}]
        self.assertEqual(summarize_samples(failed)["attempts"], 101)
        self.assertIsNone(summarize_samples(failed)["median_seconds"])


if __name__ == "__main__":
    unittest.main()
