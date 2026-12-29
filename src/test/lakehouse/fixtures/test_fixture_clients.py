"""Live client boundaries on the disposable fork and Compose coordinator."""

import unittest
from contextlib import closing

import psycopg2
from pushdown_fixture import ReadSession
from trino.exceptions import TrinoUserError
from trino_fixture import trino


class FixtureClients(unittest.TestCase):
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
