"""Check complete and budget-limited FDW ANALYZE on delete-bearing pins."""

import importlib
import json
import os
from uuid import uuid4

from publication_fixture import sql

trino = importlib.import_module("bound-publication-restart").trino


def check_table(db, local, remote, physical, deleted, expected_estimate):
    pin = int(trino(f"""SELECT snapshot_id FROM iceberg.{db}."{remote}$history"
                       ORDER BY made_current_at DESC LIMIT 1"""))
    counts = trino(f"""
        SELECT content, sum(record_count)
        FROM iceberg.{db}."{remote}$files" GROUP BY content ORDER BY content
    """)
    assert counts.splitlines() == [f"0\t{physical}", f"1\t{deleted}"], counts

    sql(db, f"""
        CREATE FOREIGN TABLE {local} (id bigint, seq bigint) SERVER lake
            OPTIONS (table '{db}.{remote}', snapshot_id '{pin}');
        SET default_statistics_target = 1;
        ANALYZE {local};
        ANALYZE {local};
    """)
    live = int(sql(db, f"SELECT count(*) FROM {local} WHERE seq IS NOT NULL"))
    assert live == physical - deleted, (pin, live)
    if local == "complete":
        values = sql(db, f"SELECT array_agg(id ORDER BY id) FROM {local}")
        assert values == "{10,20,30}", (pin, values)
    estimate = int(sql(db, f"""
        SELECT reltuples::bigint FROM pg_class WHERE oid = '{local}'::regclass
    """))
    plan = json.loads(sql(db, f"EXPLAIN (FORMAT JSON) SELECT id FROM {local}"))[0]["Plan"]
    assert plan["Node Type"] == "Foreign Scan", plan
    assert estimate == expected_estimate, (local, pin, estimate, expected_estimate)
    assert plan["Plan Rows"] == expected_estimate, (local, pin, plan)
    return {"pin": str(pin), "physical_rows": physical, "live_rows": live,
            "catalog_rows": estimate, "plan_rows": plan["Plan Rows"]}


def main():
    if not __debug__:
        raise RuntimeError("the ANALYZE smoke requires Python assertions")
    db = f"anav_{uuid4().hex}"
    small = f"iceberg.{db}.small"
    large = f"iceberg.{db}.large"
    catalog = os.environ.get("LH_CATALOG", "http://127.0.0.1:8181/catalog")
    storage = os.environ.get("LH_S3", "http://127.0.0.1:9000")
    trino(f"CREATE SCHEMA iceberg.{db}")
    try:
        for table in (small, large):
            trino(f"CREATE TABLE {table} (id bigint, seq bigint) WITH (format_version = 2)")
        trino(f"INSERT INTO {small} VALUES (10,1), (20,2), (20,3), (30,4)")
        trino(f"DELETE FROM {small} WHERE seq = 3")
        trino(f"INSERT INTO {large} SELECT n,n FROM UNNEST(sequence(1,1500)) AS t(n)")
        trino(f"DELETE FROM {large} WHERE seq = 3")

        sql("postgres", f"CREATE DATABASE {db}")
        try:
            sql(db, f"""
                CREATE EXTENSION lakehouse;
                CREATE SERVER lake FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{catalog}', warehouse 'smoke', s3_endpoint '{storage}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER lake OPTIONS
                    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
            """)
            complete = check_table(db, "complete", "small", 4, 1, 3)
            bounded = check_table(db, "bounded", "large", 1500, 1, 1500)
            print(json.dumps({"case": "fdw-analyze-visible", "complete": complete,
                              "bounded": bounded, "pg": sql(db, "SHOW server_version_num")}))
        finally:
            sql("postgres", f"DROP DATABASE {db} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS {large}")
        trino(f"DROP TABLE IF EXISTS {small}")
        trino(f"DROP SCHEMA iceberg.{db}")


if __name__ == "__main__":
    main()
