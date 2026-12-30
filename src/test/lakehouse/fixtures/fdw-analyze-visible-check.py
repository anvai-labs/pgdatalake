"""Check FDW ANALYZE on delete-bearing pins.

ANALYZE reads every file of the table to its end, so reltuples is the
surviving row count at the pin whether the sample covers every row
(complete, fragmented) or is 300 positions of a larger table (sampled,
one row in five). A table no larger than the sample is taken whole, every
position on its own row: all 100 distinct values of a 100-row table are
recorded (whole).
"""

import importlib
import json
import os
from threading import Event
from urllib.parse import urlsplit
from uuid import uuid4

from publication_fixture import sql, sql_recorded

trino = importlib.import_module("bound-publication-restart").trino
provider = importlib.import_module("scoped-read-check")


def monitor(origin, requests, offline):
    address = urlsplit(origin).netloc

    def response(method, path, headers):
        requests.append((method, path))
        if offline.is_set():
            return 403, [], b""
        return provider.upstream(address, method, path, dict(headers))

    return provider.recorder(response)


def check_table(db, local, remote, physical, deleted, data_files, expected_estimate, *, pinned=True):
    pin = int(trino(f"""SELECT snapshot_id FROM iceberg.{db}."{remote}$history"
                       ORDER BY made_current_at DESC LIMIT 1"""))
    counts = trino(f"""
        SELECT content, sum(record_count), count(*)
        FROM iceberg.{db}."{remote}$files" GROUP BY content ORDER BY content
    """)
    assert counts.splitlines() == [f"0\t{physical}\t{data_files}", f"1\t{deleted}\t1"], counts
    block_bytes = int(sql(db, "SHOW block_size"))
    sizes = [int(size) for size in trino(f"""
        SELECT file_size_in_bytes FROM iceberg.{db}."{remote}$files" WHERE content = 0
    """).splitlines()]
    assert len(sizes) == data_files and all(size > 0 for size in sizes), sizes
    manifest_pages = sum((size + block_bytes - 1) // block_bytes for size in sizes)
    legacy_pages = max(1, physical // 100)
    expected_pages = max(legacy_pages, manifest_pages) if pinned else legacy_pages
    snapshot_option = f", snapshot_id '{pin}'" if pinned else ""

    sql(db, f"""
        CREATE FOREIGN TABLE {local} (id bigint, seq bigint) SERVER lake
            OPTIONS (table '{db}.{remote}'{snapshot_option});
        SET default_statistics_target = 1;
        ANALYZE {local};
        ANALYZE {local};
    """)
    live = int(sql(db, f"SELECT count(*) FROM {local} WHERE seq IS NOT NULL"))
    assert live == physical - deleted, (pin, live)
    estimate, pages = map(int, sql(db, f"""
        SELECT reltuples::bigint, relpages FROM pg_class WHERE oid = '{local}'::regclass
    """).split("|"))
    assert estimate == expected_estimate, (local, pin, estimate, expected_estimate)
    assert pages == expected_pages, (local, pin, pages, expected_pages, sizes)
    return {"pin": str(pin), "physical_rows": physical, "live_rows": live,
            "catalog_rows": estimate, "data_files": data_files, "data_bytes": sum(sizes),
            "catalog_pages": pages, "manifest_pages": manifest_pages}


def check_whole(db):
    """A table no larger than the sample is taken whole, one position per
    row: the histogram of the 100 unique ids is the ids themselves."""
    pin = int(trino(f"""SELECT snapshot_id FROM iceberg.{db}."whole$history"
                       ORDER BY made_current_at DESC LIMIT 1"""))
    sql(db, f"""
        CREATE FOREIGN TABLE whole (id bigint, seq bigint) SERVER lake
            OPTIONS (table '{db}.whole', snapshot_id '{pin}');
        SET default_statistics_target = 100;
        ANALYZE whole;
    """)
    histogram, tuples, ndistinct = sql(db, """
        SELECT s.histogram_bounds::text, c.reltuples::bigint, s.n_distinct::text
        FROM pg_stats s
        JOIN pg_class c ON c.relname = s.tablename
        JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = s.schemaname
        WHERE s.tablename = 'whole' AND s.attname = 'id'
    """).split("|")
    expected = "{" + ",".join(str(n) for n in range(1, 101)) + "}"
    assert histogram == expected, (pin, histogram)
    assert int(tuples) == 100, (pin, tuples)
    assert float(ndistinct) == -1.0, (pin, ndistinct)
    return {"pin": str(pin), "rows": int(tuples), "histogram_first": 1,
            "histogram_last": 100}


def plan_offline(db, tables, offline, catalog_requests, object_requests):
    # This function's ledgers are the reader's, and a plan with the origin
    # offline must make no request: the planner runs on the recorded source
    # here. By default (module 06d) it would read the snapshot's manifest
    # metrics, attempting the offline origin and planning on the recorded
    # estimates anyway; the dynamic fixture pins that conduct.
    sql = sql_recorded
    # Price equal cardinalities separately from the work a real scan does.
    for name in ("complete", "fragmented"):
        prior_catalog, prior_object = len(catalog_requests), len(object_requests)
        values = sql(db, f"SELECT array_agg(id ORDER BY id) FROM {name}")
        assert values == "{10,20,30}", (name, tables[name]["pin"], values)
        tables[name].update(read_catalog_requests=len(catalog_requests) - prior_catalog,
                            read_object_requests=len(object_requests) - prior_object)

    assert catalog_requests and object_requests, "the recorders must see the authorized reads"
    catalog_requests.clear()
    object_requests.clear()
    offline.set()
    try:
        for name, evidence in tables.items():
            plan = json.loads(sql(db, f"EXPLAIN (FORMAT JSON) SELECT id FROM {name}"))[0]["Plan"]
            assert plan["Node Type"] == "Foreign Scan", plan
            assert plan["Plan Rows"] == evidence["catalog_rows"], (name, evidence, plan)
            evidence.update(plan_rows=plan["Plan Rows"], total_cost=plan["Total Cost"])
        assert tables["complete"]["total_cost"] < tables["fragmented"]["total_cost"], tables
        assert tables["complete"]["total_cost"] == tables["floating"]["total_cost"], tables

        sql(db, """
            BEGIN;
            DROP USER MAPPING FOR CURRENT_USER SERVER lake;
            SELECT id FROM complete LIMIT 1;
        """, error="42704")
        assert not catalog_requests and not object_requests, (catalog_requests, object_requests)
    finally:
        offline.clear()


def check_cursor_pin(db, parent):
    sql(db, f"""
        CREATE FOREIGN TABLE cursor_head (id bigint, seq bigint) SERVER lake
            OPTIONS (table '{db}.small');
    """)
    with provider.login(db, os.environ.get("PGUSER", "postgres")) as run:
        # the statement after COMMIT sees Trino's insert at once: no table
        # answers kept (spec 23 §4)
        run("SET lakehouse.catalog_table_ttl_sec = 0")
        run("BEGIN")
        run("""
            DECLARE published NO SCROLL CURSOR FOR
            SELECT 'a', id FROM cursor_head
            UNION ALL
            SELECT 'b', id FROM cursor_head
        """)
        first = sorted(run("FETCH FORWARD 3 FROM published"))
        assert first == ["a|10", "a|20", "a|30"], first
        trino(f"INSERT INTO iceberg.{db}.small VALUES (40,5)")
        child = trino(f"""SELECT snapshot_id FROM iceberg.{db}."small$history"
                          ORDER BY made_current_at DESC LIMIT 1""")
        assert child != parent, (parent, child)
        second = sorted(run("FETCH ALL FROM published"))
        assert second == ["b|10", "b|20", "b|30"], (parent, child, second)
        run("COMMIT")
        fresh = run("SELECT array_agg(id ORDER BY id) FROM cursor_head")
        assert fresh == ["{10,20,30,40}"], (child, fresh)
    return {"parent": parent, "child": child, "first": first, "second": second, "fresh": fresh}


def main():
    if not __debug__:
        raise RuntimeError("the ANALYZE smoke requires Python assertions")
    db = f"anav_{uuid4().hex}"
    small = f"iceberg.{db}.small"
    large = f"iceberg.{db}.large"
    fragmented = f"iceberg.{db}.fragmented"
    whole = f"iceberg.{db}.whole"
    catalog = os.environ.get("LH_CATALOG", "http://127.0.0.1:8181/catalog")
    storage = os.environ.get("LH_S3", "http://127.0.0.1:9000")
    trino(f"CREATE SCHEMA iceberg.{db}")
    try:
        for table in (small, large, fragmented, whole):
            trino(f"CREATE TABLE {table} (id bigint, seq bigint) WITH (format_version = 2)")
        trino(f"INSERT INTO {small} VALUES (10,1), (20,2), (20,3), (30,4)")
        trino(f"DELETE FROM {small} WHERE seq = 3")
        trino(f"INSERT INTO {large} SELECT n,n FROM UNNEST(sequence(1,1500)) AS t(n)")
        trino(f"DELETE FROM {large} WHERE seq = 3")
        trino(f"INSERT INTO {fragmented} VALUES (10,1), (20,3)")
        trino(f"INSERT INTO {fragmented} VALUES (20,2)")
        trino(f"INSERT INTO {fragmented} VALUES (30,4)")
        trino(f"DELETE FROM {fragmented} WHERE seq = 3")
        trino(f"INSERT INTO {whole} SELECT n, n FROM UNNEST(sequence(1, 100)) AS t(n)")

        sql("postgres", f"CREATE DATABASE {db}")
        try:
            catalog_requests, object_requests = [], []
            offline = Event()
            with (monitor(catalog, catalog_requests, offline) as catalog_proxy,
                  monitor(storage, object_requests, offline) as storage_proxy):
                catalog_path = urlsplit(catalog).path.rstrip("/")
                sql(db, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER lake FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                        (endpoint '{catalog_proxy}{catalog_path}', warehouse 'smoke',
                         s3_endpoint '{storage_proxy}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER lake OPTIONS
                        (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                """)
                tables = {
                    "complete": check_table(db, "complete", "small", 4, 1, 1, 3),
                    "fragmented": check_table(db, "fragmented", "fragmented", 4, 1, 3, 3),
                    "sampled": check_table(db, "sampled", "large", 1500, 1, 1, 1499),
                    "floating": check_table(db, "floating", "fragmented", 4, 1, 3, 3, pinned=False),
                }
                whole_stats = check_whole(db)
                plan_offline(db, tables, offline, catalog_requests, object_requests)
                planning_counts = (len(catalog_requests), len(object_requests))
                cursor = check_cursor_pin(db, tables["complete"]["pin"])
                print(json.dumps({"case": "fdw-analyze-visible", **tables,
                                  "planning_catalog_requests": planning_counts[0],
                                  "planning_object_requests": planning_counts[1],
                                  "whole": whole_stats,
                                  "cursor": cursor,
                                  "pg": sql(db, "SHOW server_version_num")}))
        finally:
            sql("postgres", f"DROP DATABASE {db} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS {whole}")
        trino(f"DROP TABLE IF EXISTS {fragmented}")
        trino(f"DROP TABLE IF EXISTS {large}")
        trino(f"DROP TABLE IF EXISTS {small}")
        trino(f"DROP SCHEMA iceberg.{db}")


if __name__ == "__main__":
    main()
