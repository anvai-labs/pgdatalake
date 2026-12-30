#!/usr/bin/env python3
"""Checks of data files that count for a while (spec 23 §6): what
lakehouse.parquet_validation_ttl_sec saves, for whom, and what ends it.

A loopback catalog and object store that sees every request and can refuse
single objects; one table of six files, warm in the instance cache. The
number that counts is the requests for *.parquet objects one statement makes.

- Off, the default: every statement asks about every file.
- On: a plain SELECT asks about none that any process of the server checked
  within the age: not the same backend, not a new one, not fresh parallel
  workers, and not for the page index either.
- What may store what it reads asks, and so does the setting at zero.
- A refused manifest list is seen by the next statement. A refused data file
  is not, while its ranges are cached; once any process meets the refusal
  every backend asks again.
- PostgreSQL 17 and 18 have no shared write epoch and always ask.

What a commit does is in table-answers-check.py, which has a catalog that
takes one. Run with PG* and psql pointing to a disposable cluster.
"""
import json
import os
import sys
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql  # noqa: E402
from validation_origin import revocable_origins  # noqa: E402

analyze = import_module("managed-analyze-check")
provider = import_module("scoped-read-check")

FILES, ROWS = 6, 20_000
SCAN = "SELECT count(*), sum(score) FROM events"
TOTAL = f"{FILES * ROWS}|{sum(range(FILES * ROWS))}"
PARALLEL = ("max_parallel_workers_per_gather = 2", "parallel_setup_cost = 0", "parallel_tuple_cost = 0",
            "min_parallel_table_scan_size = 0", "lakehouse.scan_parallelism = 3")


def materialize(directory, location):
    """Six files with a page index."""
    schema = analyze.parquet_schema(analyze.FIELDS)
    paths = []
    for n in range(FILES):
        paths.append(directory / f"f{n}.parquet")
        pq.write_table(pa.Table.from_arrays([
            pa.array(range(n * ROWS, (n + 1) * ROWS), type=pa.int64()),
            pa.array([f"g{i % 7}" for i in range(ROWS)], type=pa.string()),
        ], schema=schema), paths[-1], store_schema=False, write_page_index=True)
    analyze.write_snapshot(directory, location, uuid4(), analyze.FIELDS, paths, ROWS)


def workers_launched(lines):
    nodes, launched = [json.loads("\n".join(lines))[0]["Plan"]], 0
    while nodes:
        node = nodes.pop()
        launched += node.get("Workers Launched", 0)
        nodes += node.get("Plans", [])
    return launched


def exercise(db, directory):
    location = f"s3://warehouse/{db}"
    materialize(directory, location)
    objects = {f"/warehouse/{db}/{p.name}": p.read_bytes() for p in directory.iterdir()}
    lists = [p for p in objects if p.endswith(".avro") and not p.endswith("/data.avro")]
    assert len(lists) == 1, lists
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    objects[f"/v1/enrolled/namespaces/{db}/tables/events"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()
    receipt = {"case": "data-age"}

    # `traffic` makes the origin answer with strong validators of the content.
    with revocable_origins(objects, traffic=[]) as (endpoint, calls, denied):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE events (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.events');
            CREATE TABLE copied (score bigint);
        """)
        shared_epoch = int(sql(db, "SHOW server_version_num")) >= 190000
        # The stock package has no request ledger; the origin's is enough.
        ledger = sql(db, "SELECT to_regproc('lakehouse.request_stats') IS NOT NULL") == "t"

        def backend():
            return provider.login(db, os.environ.get("PGUSER", "postgres"))

        def asked(run, query=SCAN, sqlstate="00000"):
            """The statement's rows and its requests for data files."""
            mark = len(calls)
            rows = run(query, sqlstate)
            return rows, sum(path.endswith(".parquet") for _, path in calls[mark:])

        with backend() as run:
            run("SET max_parallel_workers_per_gather = 0")
            rows, cold = asked(run)
            assert rows == [TOTAL] and cold > FILES, (rows, cold)
            for mode in ("off", "full", "full"):
                run(f"SET lakehouse.parquet_metadata_cache={mode}")
                assert asked(run) == ([TOTAL], FILES), "zero TTL requires one request per file"
            run("SET lakehouse.parquet_validation_ttl_sec = '5min'")
            assert asked(run) == ([TOTAL], FILES), "no check was recorded before"
            if ledger:
                run("SELECT lakehouse.request_stats_reset()")
            within = asked(run)
            skipped = FILES if shared_epoch else 0
            if ledger:
                skipped = int(run("SELECT s->>'data_checks_skipped' FROM lakehouse.request_stats() s")[0])
            if not shared_epoch:
                assert (within, skipped) == (([TOTAL], FILES), 0), (within, skipped)
                receipt["always_asks"] = True
                print(json.dumps(receipt), flush=True)
                return
            assert (within, skipped) == (([TOTAL], 0), FILES), (within, skipped)

            # The page index and the pages it selects.
            point = "SELECT label FROM events WHERE score = 20011"
            first = asked(run, point)
            assert first[0] == ["g4"] and asked(run, point) == (first[0], 0), first

            # Statements that may store what they read.
            for query in ("INSERT INTO copied SELECT score FROM events",
                          "CREATE TEMP TABLE kept AS SELECT score FROM events",
                          "SELECT sum(score) FROM events WHERE random() >= 0"):
                assert asked(run, query)[1] == FILES, query
            assert asked(run) == ([TOTAL], 0), "they end no check"
            run("SET lakehouse.parquet_validation_ttl_sec = 0")
            assert asked(run) == ([TOTAL], FILES), "zero"
            # Use the analytics profile's upper bound for the revocation
            # cases. The second backend still uses a shorter window.
            run("SET lakehouse.parquet_validation_ttl_sec = 600")
            assert asked(run) == ([TOTAL], 0), "a changed setting ends no check"

            with backend() as other:
                # A backend that loads the library during its first statement
                # planned that one without it, and asks.
                other(f"LOAD '{'lakehouse' if ledger else 'anvai_lake_fdw'}'")
                other("SET lakehouse.parquet_validation_ttl_sec = '5min'")
                other("SET max_parallel_workers_per_gather = 0")
                assert asked(other) == ([TOTAL], 0), "a new backend"
                other("SET lakehouse.parquet_metadata_cache=full")
                for setting in PARALLEL:
                    other(f"SET {setting}")
                lines, sent = asked(other, "EXPLAIN (ANALYZE, FORMAT JSON) " + SCAN)
                launched = workers_launched(lines)
                assert launched > 0 and sent == 0, ("fresh workers", launched, sent)
                other("SET lakehouse.parquet_validation_ttl_sec = 0")
                lines, sent = asked(other, "EXPLAIN (ANALYZE, FORMAT JSON) " + SCAN)
                assert workers_launched(lines) > 0 and sent == FILES, ("workers, off", sent)
                other("SET lakehouse.parquet_validation_ttl_sec = '5min'")
                other("SET max_parallel_workers_per_gather = 0")
                receipt["workers"] = launched

                # A failed statement: its own backend asks, the others do not.
                run("SELECT 1/0", "22012")
                assert asked(other) == ([TOTAL], 0), "another backend's error"
                assert asked(run) == ([TOTAL], FILES), "after an error"
                assert asked(run) == ([TOTAL], 0)

                # The list is asked about by every statement.
                denied.update(lists)
                asked(other, sqlstate="08000")
                denied.clear()
                assert asked(other)[0] == [TOTAL]
                assert asked(other) == ([TOTAL], 0)

                # One data file refused: cached ranges still answer, a range
                # the cache lacks does not, and then every backend asks.
                denied.add("/f3.parquet")
                assert asked(run) == ([TOTAL], 0), "what the age allows"
                asked(run, "SELECT count(label), max(label) FROM events", "22000")
                asked(other, sqlstate="58030")
                denied.clear()
                assert asked(other)[0] == [TOTAL]
                assert asked(run)[0] == [TOTAL]
                assert asked(run) == asked(other) == ([TOTAL], 0)

                # So it is when the statement that meets the refusal asks.
                for query, state in (("ANALYZE events", None),
                                     ("CREATE TEMP TABLE no AS SELECT score FROM events", "58030"),
                                     ("COPY (SELECT score FROM events) TO '/dev/null'", "58030"),
                                     ("SELECT sum(score) FROM events WHERE random() >= 0", "58030")):
                    denied.add("/f3.parquet")
                    if state is None:
                        run(f"DO $$ BEGIN {query}; RAISE EXCEPTION 'it read'; EXCEPTION "
                            "WHEN raise_exception THEN RAISE; WHEN OTHERS THEN NULL; END $$")
                    else:
                        run(query, state)
                    asked(other, sqlstate="58030")
                    asked(run, sqlstate="58030")
                    denied.clear()
                    assert asked(other)[0] == asked(run)[0] == [TOTAL]
                    assert asked(run) == asked(other) == ([TOTAL], 0), query

                # A scan that does not read through the instance cache tells
                # nobody: for the others the age alone is the bound.
                run("SET lakehouse.instance_cache = off")
                denied.add("/f3.parquet")
                asked(run, sqlstate="58030")
                assert asked(other) == ([TOTAL], 0), "not told"
                denied.clear()
    print(json.dumps(receipt), flush=True)


def main():
    if not __debug__:
        raise RuntimeError("the data age fixture requires Python assertions")
    db = "dage_" + uuid4().hex[:8]
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


if __name__ == "__main__":
    main()
