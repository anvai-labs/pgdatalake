"""Isolated databases and a reusable backend for scalar pushdown checks."""

import json
import os
from contextlib import closing, contextmanager
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory

from publication_fixture import RECORDED_STATS
from publication_fixture import sql_recorded as sql
from scan_helper_checks import ALONE, NO_ROW, by_workers, claimed, happened

pruning = import_module("fdw-join-pruning-check")


class ReadSession:
    """Only for independent scalar SELECT and EXPLAIN against immutable data."""

    def __init__(self, name, cursor):
        self.name = name
        self.cursor = cursor
        self.queries = 0
        self.modes = dict.fromkeys(("helpers", "workers"), 0)
        # The first temporary table changes the search path, and with it a prepared plan is made anew.
        cursor.execute("CREATE TEMP TABLE first ()")

    def scalar(self, settings, query):
        """The value of a query. Settings that ask for helpers or for workers claim that they
        take part, so the same query then has to show them (scan_helper_checks.happened).
        With workers it must also give the same value when the leader leaves them the reading."""
        # Clear parallel, helper and time-zone settings from the previous
        # case. Keep the actual query a separate autocommit statement.
        self.cursor.execute("RESET ALL; " + RECORDED_STATS + settings)
        self.cursor.execute(query)
        self.queries += 1
        (value,), = self.cursor.fetchall()
        mode = claimed(settings)
        if mode != "neither" and query.startswith("SELECT"):
            if mode == "workers":
                self.cursor.execute(by_workers(query)[0] + ALONE)
            proof = "CREATE TEMP TABLE kept AS EXECUTE alone" if mode == "workers" else query
            self.cursor.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + proof)
            (plan,), = self.cursor.fetchall()
            if mode == "workers":
                self.cursor.execute("DEALLOCATE alone; SELECT * FROM kept")
                (again,), = self.cursor.fetchall()
                assert again == value, ("read by workers alone", query, again, value)
                self.cursor.execute("DROP TABLE kept")
            self.modes[mode] += happened(plan, mode, NO_ROW if value in (None, "") else ())
        return value


@contextmanager
def fixture(kind, build):
    import psycopg2

    if not __debug__:
        raise RuntimeError("pushdown checks require assertions")
    name = f"{kind}_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            objects, *data = build(Path(directory), name)
            with pruning.delayed_origins(objects, {}, keep_alive=True) as (endpoint, _calls):
                sql(name, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                        (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                        (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                """)
                with closing(psycopg2.connect(dbname=name, connect_timeout=5,
                                              options="-c statement_timeout=35000")) as conn:
                    conn.autocommit = True
                    with conn.cursor() as cursor:
                        db = ReadSession(name, cursor)
                        yield db, data
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"matrix": kind, "scalar_queries": db.queries, **db.modes}), flush=True)
