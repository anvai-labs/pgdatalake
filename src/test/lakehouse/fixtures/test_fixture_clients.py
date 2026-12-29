"""Live client boundaries on the disposable fork and Compose coordinator."""

import os
import unittest
from contextlib import closing
from unittest.mock import patch
from uuid import uuid4

import psycopg2
from pushdown_fixture import ReadSession
from trino.exceptions import TrinoUserError
from trino_fixture import trino


class FixtureClients(unittest.TestCase):
    def test_coordinator_url(self):
        for origin, expected in (
            ("http://example.invalid:18088/", "http://example.invalid:18088"),
            ("http://example.invalid", "http://example.invalid:80"),
            ("https://example.invalid/", "https://example.invalid:443"),
            ("http://[::1]:9012", "http://[::1]:9012"),
        ):
            with (
                self.subTest(origin=origin),
                patch.dict(os.environ, TRINO_URL=origin),
                patch("requests.Session.send", side_effect=RuntimeError("intercepted")) as send,
            ):
                with self.assertRaisesRegex(RuntimeError, "intercepted"):
                    trino("SELECT 1")
                send.assert_called_once()
                self.assertEqual(send.call_args.args[0].url, expected + "/v1/statement")

        for origin in ("", "host:8080", "http://host:0", "http://host/path", "http://host?query",
                       "http://host#fragment", "http://user@host", "ftp://host"):
            with (
                self.subTest(origin=origin),
                patch.dict(os.environ, TRINO_URL=origin),
                patch("requests.Session.send") as send,
            ):
                with self.assertRaises(ValueError):
                    trino("SELECT 1")
                send.assert_not_called()

    def test_trino_batch(self):
        self.assertEqual(trino("SELECT 'a;b', 9007199254740993, NULL, true; SELECT 2"),
                         "a;b\t9007199254740993\tNULL\ttrue\n2")
        show = "SHOW SESSION LIKE 'iceberg.expire_snapshots_min_retention'"
        before = trino(show)
        self.assertNotEqual(before.split("\t")[1], "0s")
        changed = trino("SET SESSION iceberg.expire_snapshots_min_retention = '0s'; " + show)
        self.assertEqual(changed.split("\t")[1], "0s")
        self.assertEqual(trino(show), before)
        with self.assertRaisesRegex(TrinoUserError, "DIVISION_BY_ZERO"):
            trino("SELECT 1; SELECT 1 / 0; SELECT 2")

    def test_autocommit_only(self):
        for action in ("-- test\n START/**/TRANSACTION", "commit", "/* plan */ ROLLBACK",
                       "EXECUTE -- test\n IMMEDIATE 'COMMIT'", 'PREPARE "tx" FROM /**/ ROLLBACK'):
            with self.subTest(action=action), patch("requests.Session.send") as send:
                with self.assertRaisesRegex(ValueError, "autocommit"):
                    trino(f"SELECT 1; {action}; INSERT INTO t VALUES 42")
                send.assert_not_called()

    def test_indirect_transactions(self):
        schema = "iceberg.tx_" + uuid4().hex
        table = schema + ".events"
        trino(f"CREATE SCHEMA {schema}")
        try:
            trino(f"CREATE TABLE {table} (id bigint)")
            snapshots = f'SELECT count(*) FROM {schema}."events$snapshots"'
            initial = trino(snapshots)
            insert = f"INSERT INTO {table} VALUES (42)"
            for batch in (
                f"EXECUTE /**/ IMMEDIATE 'START TRANSACTION'; {insert}; EXECUTE IMMEDIATE 'ROLLBACK'",
                f'PREPARE "tx" FROM /**/ START TRANSACTION; PREPARE r FROM ROLLBACK; '
                f'EXECUTE "tx"; {insert}; EXECUTE r',
                f"{insert}; PREPARE tx FROM EXECUTE IMMEDIATE 'START TRANSACTION'",
            ):
                with self.subTest(batch=batch):
                    with self.assertRaisesRegex(ValueError, "autocommit"):
                        trino(batch)
                    self.assertEqual(trino(f"SELECT count(*) FROM {table}"), "0")
                    self.assertEqual(trino(snapshots), initial)
        finally:
            trino(f"DROP TABLE IF EXISTS {table}; DROP SCHEMA {schema}")

    def test_tsv(self):
        self.assertEqual(trino("SELECT '', ' ', ''"), "\t \t")
        self.assertEqual(trino("SELECT 'a'||chr(9)||'b'||chr(10)||'c'||chr(92)||'d'||chr(13)||"
                               "'e'||chr(8)||'f'||chr(0)||'g'||chr(12)||'h', 42"),
                         r"a\tb\nc\\d\re\bf\0g\fh" + "\t42")

    def test_statement_boundaries(self):
        self.assertEqual(trino("SELECT 'a;b'; -- comment;\n SELECT 2; /* tail; */"), "a;b\n2")
        self.assertEqual(trino("""SELECT 'a'';b' AS "semi;colon"; ; /* ; */ SELECT 3"""), "a';b\n3")
        self.assertEqual(trino(r"SELECT 'end\'; SELECT 'next'"), "end\\\\\nnext")

    def test_prepared_statements_are_local_to_one_batch(self):
        self.assertEqual(trino("PREPARE local_plan FROM SELECT 42; EXECUTE local_plan"), "42")
        with self.assertRaisesRegex(TrinoUserError, "NOT_FOUND"):
            trino("EXECUTE local_plan")
        with self.assertRaisesRegex(TrinoUserError, "NOT_FOUND"):
            trino("PREPARE local_plan FROM SELECT 42; EXECUTE local_plan; "
                  "DEALLOCATE PREPARE local_plan; EXECUTE local_plan")

    def test_independent_reads(self):
        with closing(psycopg2.connect(dbname="postgres")) as conn:
            conn.autocommit = True
            with conn.cursor() as cursor:
                db = ReadSession("postgres", cursor)
                query = "SELECT current_setting('parallel_setup_cost')"
                initial = db.scalar("", query)
                self.assertNotEqual(db.scalar("SET parallel_setup_cost = 1e12", query), initial)
                self.assertEqual(db.scalar("", query), initial)
                self.assertEqual(db.scalar("", "SHOW lakehouse.stats_source"), "recorded")
                self.assertEqual(db.scalar("", "SELECT pg_backend_pid()"), conn.get_backend_pid())
                with self.assertRaises(psycopg2.errors.DivisionByZero):
                    db.scalar("", "SELECT 1 / 0")
                self.assertEqual(db.scalar("", "SELECT 1"), 1)


if __name__ == "__main__":
    unittest.main()
