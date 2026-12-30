#!/usr/bin/env python3
"""A commit of unknown outcome holds every table answer off (spec 23 §4,
"Table answers across statements").

One fixture database and one table, written by Trino. A long-lived backend
plans and reads with the setting on and reads from a kept answer. Then an
INSERT through a second foreign table commits through a proxy that answers
the commit with 503: the catalog may still apply such a commit, so until the
setting's ceiling has passed no backend of the instance keeps or uses a
table answer. The long-lived backend asks the catalog again on each of its
next statements. Requests are read from the backend's own request ledger
(lakehouse.request_stats()).

The hold lasts ten minutes, so this fixture runs on a cluster of its own.
"""

import importlib
import json
import os
import re
import sys
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql  # noqa: E402

trino = importlib.import_module("bound-publication-restart").trino
provider = importlib.import_module("scoped-read-check")

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")
STATS = ("SELECT (s->>'catalog_config_gets')::int, (s->>'catalog_load_table_gets')::int, "
         "(s->>'table_answers_used')::int FROM lakehouse.request_stats() s")


def main():
    if not __debug__:
        raise RuntimeError("the table answers hold fixture requires Python assertions")
    ns = "tahold_" + uuid4().hex[:12]
    name = "tahold_" + uuid4().hex[:8]
    events = f"iceberg.{ns}.events"
    trino(f"CREATE SCHEMA iceberg.{ns}")
    try:
        trino(f"CREATE TABLE {events} (k bigint) WITH (format_version = 2)")
        trino(f"INSERT INTO {events} SELECT x FROM UNNEST(sequence(1, 100)) u(x)")
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE); "
                        f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        try:
            sql(name, f"""
                CREATE EXTENSION lakehouse;
                CREATE FOREIGN DATA WRAPPER lh HANDLER lakehouse.lakehouse_fdw_handler;
                CREATE SERVER s FOREIGN DATA WRAPPER lh OPTIONS
                    (endpoint '{CATALOG}', warehouse 'smoke', s3_endpoint '{S3}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER s OPTIONS
                    (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                CREATE FOREIGN TABLE events (k bigint) SERVER s OPTIONS (table '{ns}.events');
            """)
            receipt = {"case": "table-answers-hold"}
            with provider.login(name, os.environ.get("PGUSER", "postgres")) as run:
                run("SET lakehouse.catalog_table_ttl_sec = '5min'")

                def statement(query):
                    """One statement's rows and its (config, load-table) requests and
                    kept answers used."""
                    run("SELECT lakehouse.request_stats_reset()")
                    rows = run(query)
                    config, loads, used = (int(v) for v in run(STATS)[0].split("|"))
                    # a kept answer used is a load-table request not sent
                    assert (used > 0) == (loads == 0), (query, config, loads, used)
                    return rows, (config, loads, used)

                count = "SELECT count(k) FROM events"
                first = statement(count)
                assert first[0] == ["100"] and first[1][1:] == (1, 0), first
                kept = statement(count)
                assert kept == (["100"], (0, 0, 1)), ("a kept answer: no catalog request", kept)

                # A commit of unknown outcome, through a proxy that answers every
                # commit with 503 and passes every other request to the catalog.
                def refuse_commits(method, path, headers):
                    if method == "POST":
                        return 503, [], b""
                    return provider.upstream(re.sub(r"^http://", "", CATALOG).split("/")[0],
                                             method, path, dict(headers))

                with provider.recorder(refuse_commits, record_post=True) as proxy:
                    catalog_path = re.sub(r"^http://[^/]+", "", CATALOG).rstrip("/")
                    sql(name, f"""
                        CREATE SERVER unsure FOREIGN DATA WRAPPER lh OPTIONS
                            (endpoint '{proxy}{catalog_path}', warehouse 'smoke', s3_endpoint '{S3}');
                        CREATE USER MAPPING FOR CURRENT_USER SERVER unsure OPTIONS
                            (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                        CREATE FOREIGN TABLE events_unsure (k bigint) SERVER unsure
                            OPTIONS (table '{ns}.events', writable 'true');
                    """)
                    try:
                        sql(name, "INSERT INTO events_unsure VALUES (999)")
                    except RuntimeError as error:
                        unknown = str(error).splitlines()[0]
                    else:
                        raise AssertionError("a commit answered 503 must fail its statement")
                held = [statement(count) for _ in range(2)]
                assert all(rows == ["100"] and loads == 1 and used == 0
                           for rows, (_, loads, used) in held), (
                    "an unknown commit holds every kept answer off", unknown, held)
                receipt["ledgers"] = {"first": first[1], "kept": kept[1],
                                      "held": [loads for _, loads in held]}
                receipt["refused"] = unknown
            print(json.dumps(receipt), flush=True)
        finally:
            sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS {events}")
        trino(f"DROP SCHEMA IF EXISTS iceberg.{ns}")


if __name__ == "__main__":
    main()
