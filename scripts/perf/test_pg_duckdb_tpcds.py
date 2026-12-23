import argparse
import json
import pathlib
import re
import sys
import tempfile
import types
import unittest
from argparse import Namespace
from contextlib import contextmanager
from unittest import mock

import pg_duckdb_tpcds as runner


class FakeError(Exception):
    """psycopg2's error, as far as the runner reads it."""

    def __init__(self, text, pgcode=None):
        super().__init__(text)
        self.pgcode = pgcode


FAKE_PSYCOPG2 = types.ModuleType("psycopg2")
FAKE_PSYCOPG2.Error = FakeError


@contextmanager
def fake_psycopg2():
    """The runner imports psycopg2 when it runs a query; the stand-in raises
    FakeError, which the runner reads as psycopg2.Error."""
    saved = sys.modules.get("psycopg2")
    sys.modules["psycopg2"] = FAKE_PSYCOPG2
    try:
        yield
    finally:
        if saved is None:
            del sys.modules["psycopg2"]
        else:
            sys.modules["psycopg2"] = saved


class FakeServer:
    """A pg_duckdb session. The runner sends every DuckDB query through
    ``SELECT * FROM duckdb.query(%s)`` and every statement through
    ``SELECT duckdb.raw_query(%s)``; the inner SQL is the bind parameter. The
    fake routes on that inner SQL: ``query`` answers the query itself."""

    def __init__(self, query, plan=("DuckDB Scan",), version="v2.0.1"):
        self.query = query
        self.plan = plan
        self.version = version
        self.raw = []
        self.statements = []
        self.inner = []

    def cursor(self):
        return FakeCursor(self)


class FakeCursor:
    def __init__(self, server):
        self.server = server
        self.rows = []

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, statement, params=None):
        self.server.statements.append(statement)
        if params is not None:
            self.server.inner.append(params[0])
        if statement.startswith("SELECT set_config('statement_timeout'"):
            self.rows = []
        elif statement == "SELECT version()":
            self.rows = [("PostgreSQL 19.0",)]
        elif statement.startswith("SELECT extversion"):
            self.rows = [("1.2.3",)]
        elif statement == "SELECT duckdb.raw_query(%s)":
            self.server.raw.append(params[0])
            self.rows = []
        elif statement == "SELECT * FROM duckdb.query(%s)":
            inner = params[0]
            if inner.startswith("EXPLAIN"):
                self.rows = [(line,) for line in self.server.plan]
            elif inner.startswith("SELECT version()"):
                self.rows = [(self.server.version,)]
            elif inner.startswith("SELECT extension_name"):
                self.rows = [("httpfs", "x", True, True), ("iceberg", "y", True, True),
                             ("parquet", "v2.0.1", True, True)]
            elif inner.startswith("SELECT name, value FROM duckdb_settings()"):
                self.rows = [("enable_external_file_cache", "false"), ("enable_http_metadata_cache", "false"),
                             ("iceberg_enable_manifest_cache", "false"), ("memory_limit", "4.0 GiB"),
                             ("parquet_metadata_cache", "false"), ("threads", "16")]
            else:
                answer = self.server.query()
                if isinstance(answer, Exception):
                    raise answer
                self.rows = answer
        else:
            self.rows = []

    def fetchall(self):
        rows, self.rows = self.rows, []
        return rows

    def fetchone(self):
        return self.rows.pop(0)


class RewriteTests(unittest.TestCase):
    def test_the_dialect_rewrites_are_applied_and_recorded(self):
        sql, applied = runner.rewrite(81, "select returns from t where returns > 1")
        self.assertEqual(sql, 'select "returns" from t where "returns" > 1')
        self.assertEqual(applied[0]["count"], 2)

    def test_the_integer_division_of_q22_is_left_to_postgresql(self):
        """`//` is not PostgreSQL syntax, and PostgreSQL truncates as TPC-DS expects."""
        source = "then inv_after / inv_before else 0 end"
        self.assertEqual(runner.rewrite(22, source), (source, []))
        self.assertNotIn(22, runner.REWRITES_PG)

    def test_every_rewrite_still_matches_the_shipped_query(self):
        root = pathlib.Path(__file__).resolve().parents[2] / "scripts/perf/tpcds/queries99"
        for number, rules in runner.REWRITES_PG.items():
            sql = (root / f"query{number}.sql").read_text()
            out, applied = runner.rewrite(number, sql)
            for pattern, replacement in rules:
                self.assertRegex(sql, pattern, f"q{number}: {pattern}")
                self.assertEqual(out, re.sub(pattern, replacement, sql, flags=re.I))
            self.assertTrue(applied, f"q{number}: no rewrite applied")


class BindingTests(unittest.TestCase):
    STATE = {"metadata_location": "s3://warehouse/tpcds/store_sales/metadata.json", "snapshot_id": 501}

    def test_the_iceberg_binding_names_the_snapshot_inside_duckdb(self):
        self.assertEqual(runner.view_sql("store_sales", self.STATE, "iceberg"),
                         "CREATE OR REPLACE VIEW store_sales AS SELECT * FROM iceberg_scan("
                         "'s3://warehouse/tpcds/store_sales/metadata.json', snapshot_from_id=501)")

    def test_the_parquet_floor_lists_files_never_a_glob(self):
        files = ["s3://warehouse/tpcds/store_sales/f0.parquet", "s3://warehouse/tpcds/store_sales/f1.parquet"]
        sql = runner.view_sql("store_sales", self.STATE, "files", files)
        listed = json.loads(sql.split("read_parquet(", 1)[1].rstrip(")"))
        self.assertEqual(listed, files)
        self.assertFalse(any("*" in path or path.endswith("/") for path in listed))

    def test_a_name_that_is_not_a_plain_table_name_is_refused(self):
        for name in ("Store Sales", "t; drop table x", "a.b", 'q"'):
            with self.subTest(name=name), self.assertRaises(SystemExit):
                runner.view_sql(name, self.STATE, "iceberg")

    def test_the_proxy_counts_become_the_sweep_ledger(self):
        ledger = runner.proxy_ledger({"head": 2, "whole_get": 3, "range_get": 40, "list": 0,
                                      "whole_bytes": 300, "range_bytes": 5000})
        self.assertEqual(ledger, {"head_gets": 2, "whole_gets": 3, "range_gets": 40, "stream_gets": 0,
                                  "whole_bytes": 300, "range_bytes": 5000, "stream_bytes": 0})

    def test_the_receipts_options_lose_a_password_and_keep_the_rest(self):
        options = runner.masked({"dsn": "host=h port=5611 user=bench password=secret dbname=d",
                                 "samples": 1})
        self.assertEqual(options["dsn"], "host=h port=5611 user=bench password=*** dbname=d")
        self.assertEqual(options["samples"], 1)


class MeasureTests(unittest.TestCase):
    def opts(self, samples=1, cap=120):
        return Namespace(samples=samples, cap=cap, cache_condition="uncontrolled")

    def test_one_sample_its_digest_and_the_typed_rows(self):
        server = FakeServer(lambda: [(1, 2), (3, 4)])
        with fake_psycopg2():
            rec = runner.measure(server, "select * from t", self.opts())
        self.assertEqual(rec["status"], "ok")
        self.assertEqual(len(rec["samples"]), 1)
        self.assertEqual((rec["rows"], rec["p50"]), (2, rec["samples"][0]["wall_s"]))
        self.assertEqual(rec["samples"][0]["digest_format"], "sha256-sorted-row-json-v1")
        self.assertEqual(rec["executions"], 1)        # the sample only; pg_duckdb adds no analyze run
        self.assertEqual(rec["execution"]["catalog"]["catalog_config_gets"], 0)
        # the query went through the passthrough, under a statement timeout
        self.assertIn("SELECT * FROM duckdb.query(%s)", server.statements)
        self.assertTrue(any(s.startswith("SELECT set_config('statement_timeout'")
                            for s in server.statements))

    def test_three_identical_samples_take_their_median_and_range(self):
        answers = iter([[(1,)], [(1,)], [(1,)]])
        with fake_psycopg2():
            rec = runner.measure(FakeServer(lambda: next(answers)), "select 1", self.opts(samples=3))
        self.assertEqual((rec["status"], len(rec["samples"]), rec["executions"]), ("ok", 3, 3))
        self.assertEqual(rec["range"], [rec["samples"][0]["wall_s"], rec["samples"][2]["wall_s"]])

    def test_three_different_results_are_a_result_mismatch(self):
        answers = iter([[(1,)], [(2,)], [(3,)]])
        with fake_psycopg2():
            rec = runner.measure(FakeServer(lambda: next(answers)), "select 1", self.opts(samples=3))
        self.assertEqual(rec["status"], "RESULT_MISMATCH")

    def test_a_timeout_is_recorded_not_raised(self):
        server = FakeServer(lambda: FakeError("canceling statement due to statement timeout\n", "57014"))
        with fake_psycopg2():
            rec = runner.measure(server, "select 1", self.opts())
        self.assertEqual(rec["status"], "TIMEOUT: canceling statement due to statement timeout")
        self.assertEqual((rec["samples"], rec["executions"]), ([], 1))

    def test_any_other_failure_is_a_run_failure(self):
        server = FakeServer(lambda: FakeError("boom\nmore", "XX000"))
        with fake_psycopg2():
            rec = runner.measure(server, "select 1", self.opts(samples=3))
        self.assertEqual(rec["status"], "RUN_FAIL: boom")
        self.assertEqual(rec["executions"], 1)

    def test_zero_samples_plans_only(self):
        server = FakeServer(lambda: self.fail("a plan-only run executes nothing"))
        with fake_psycopg2():
            rec = runner.measure(server, "select 1", self.opts(samples=0))
        self.assertEqual(rec["status"], "planned")
        self.assertEqual(rec["plan_text"], ["(duckdb plan: EXPLAIN accepted)"])


class DuckdbSettingsTests(unittest.TestCase):
    def test_the_extensions_load_first_then_the_caches_go_off(self):
        """A setting of an extension exists once the extension is loaded, and a
        fresh DuckDB instance has Iceberg's manifest cache on."""
        server = FakeServer(query=[])
        runner.load_extensions(server)
        runner.set_duckdb(server, 16)
        self.assertEqual(server.raw[:3], ["LOAD httpfs", "LOAD iceberg", "SET threads=16"])
        self.assertEqual(server.raw[3:], [f"SET {setting}=false" for setting in runner.DUCKDB_CACHES_OFF])
        for setting in ("enable_external_file_cache", "enable_http_metadata_cache",
                        "parquet_metadata_cache", "iceberg_enable_manifest_cache"):
            self.assertIn(setting, runner.DUCKDB_CACHES_OFF)

    def test_the_receipt_states_the_settings_in_force(self):
        server = FakeServer(query=[])
        settings = runner.duckdb_settings(server)
        self.assertEqual(settings["iceberg_enable_manifest_cache"], "false")
        self.assertEqual(settings["threads"], "16")
        statement = server.inner[-1]          # the DuckDB text, not its passthrough wrapper
        for name in ("threads", "memory_limit") + runner.DUCKDB_CACHES_OFF:
            self.assertIn(f"'{name}'", statement)


class RowTests(unittest.TestCase):
    def record(self, status="ok", seconds=2.0):
        sample = {"wall_s": seconds, "rows": 7, "digest": "d"}
        return {"status": status, "samples": [sample] if status == "ok" else [],
                "digest": "d" if status == "ok" else None,
                "p50": seconds if status == "ok" else None, "rows": 7, "executions": 1,
                "plan": {"catalog": {"catalog_config_gets": 0}},
                "execution": {"origin": {k: 0 for k in runner.ORIGIN_KEYS},
                              "server_origin": {k: 0 for k in runner.ORIGIN_KEYS},
                              "catalog": {"catalog_config_gets": 0, "catalog_load_table_gets": 0}}}

    def test_a_counted_execution_carries_the_proxys_requests(self):
        requests = {"head": 1, "whole_get": 2, "range_get": 30, "list": 0,
                    "whole_bytes": 100, "range_bytes": 4000}
        row = runner.finish_row("sf10", 8, "select 1", "pgduck16", self.record(), requests)
        self.assertEqual((row["head"], row["whole_get"], row["range_get"]), (1, 2, 30))
        self.assertEqual(row["requests"], 33)
        self.assertEqual(row["object_bytes"], 4100)
        self.assertEqual((row["seconds"], row["rows"], row["status"]), (2.0, 7, "ok"))
        self.assertEqual((row["exec_catalog_config_gets"], row["exec_catalog_load_table_gets"]), (0, 0))
        self.assertEqual(row["arm"], "pgduck16")

    def test_an_arm_without_a_counted_pass_keeps_its_zeros(self):
        row = runner.finish_row("sf10", 8, "select 1", "pgduck1", self.record())
        self.assertEqual((row["head"], row["range_get"], row["requests"]), (0, 0, 0))


class OptionTests(unittest.TestCase):
    def test_at_most_three_samples(self):
        self.assertEqual([runner.at_most_three(value) for value in ("0", "1", "3")], [0, 1, 3])
        for value in ("4", "-1"):
            with self.subTest(value=value), self.assertRaises(argparse.ArgumentTypeError):
                runner.at_most_three(value)

    def test_the_rig_lock_is_taken_exclusively_or_the_run_stops(self):
        import fcntl
        with tempfile.TemporaryDirectory() as directory:
            path = f"{directory}/lock"
            held = open(path, "w")
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                with mock.patch("sys.stdout"):
                    self.assertIsNone(runner.take_lock(path))
            finally:
                fcntl.flock(held, fcntl.LOCK_UN)
                held.close()
            lock = runner.take_lock(path)
            self.assertIsNotNone(lock)
            fcntl.flock(lock, fcntl.LOCK_UN)
            lock.close()


if __name__ == "__main__":
    unittest.main()
