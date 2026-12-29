"""Isolated databases and a reusable backend for scalar pushdown checks."""

import json
import os
from contextlib import closing, contextmanager
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory

from publication_fixture import RECORDED_STATS
from publication_fixture import sql_recorded as sql

pruning = import_module("fdw-join-pruning-check")


class ReadSession:
    """Only for independent scalar SELECT and EXPLAIN against immutable data."""

    def __init__(self, name, cursor):
        self.name = name
        self.cursor = cursor
        self.queries = 0

    def scalar(self, settings, query):
        # Clear parallel, helper and time-zone settings from the previous
        # case. Keep the actual query a separate autocommit statement.
        self.cursor.execute("RESET ALL; " + RECORDED_STATS + settings)
        self.cursor.execute(query)
        self.queries += 1
        (value,), = self.cursor.fetchall()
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
    print(json.dumps({"matrix": kind, "scalar_queries": db.queries}), flush=True)
