"""Compare pushed and native PostgreSQL predicates at one Iceberg pin."""

import importlib
import json
import os
from uuid import uuid4

from publication_fixture import sql

trino = importlib.import_module("bound-publication-restart").trino


def main():
    if not __debug__:
        raise RuntimeError("the predicate smoke requires Python assertions")
    name = f"predicate_{uuid4().hex}"
    table = f"iceberg.{name}.events"
    catalog = os.environ.get("LH_CATALOG", "http://127.0.0.1:8181/catalog")
    storage = os.environ.get("LH_S3", "http://127.0.0.1:9000")
    queries = """
        SELECT array_agg(id ORDER BY id) FROM pinned WHERE id > 15;
        SELECT array_agg(id ORDER BY id) FROM pinned WHERE 20 <= id;
        SELECT array_agg(id ORDER BY id) FROM pinned WHERE f64 > 1.5::float8;
        SELECT array_agg(id ORDER BY id) FROM pinned WHERE 1.5::real < f32;
    """
    expected = ["{20,20,30}", "{20,20,30}", "{10,20}", "{10,20}"]
    trino(f"CREATE SCHEMA iceberg.{name}")
    try:
        trino(f"""CREATE TABLE {table} (id bigint, f32 real, f64 double)
                  WITH (format_version = 2)""")
        try:
            trino(f"INSERT INTO {table} VALUES (10, CAST(nan() AS real), nan()), (20, REAL '0', 0e0)")
            trino(f"INSERT INTO {table} VALUES (20, REAL '2', 2e0), (30, NULL, NULL)")
            pin = int(trino(f"""SELECT snapshot_id FROM iceberg.{name}."events$history"
                                ORDER BY made_current_at DESC LIMIT 1"""))
            sql("postgres", f"CREATE DATABASE {name}")
            try:
                sql(name, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER lake FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                        (endpoint '{catalog}', warehouse 'smoke', s3_endpoint '{storage}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER lake OPTIONS
                        (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                    CREATE FOREIGN TABLE pinned (id bigint, f32 real, f64 double precision)
                        SERVER lake OPTIONS (table '{name}.events', snapshot_id '{pin}');
                """)
                reference = sql(name, "SET lakehouse.rowgroup_pruning = off; " + queries).splitlines()
                actual = sql(name, "SET lakehouse.rowgroup_pruning = on; " + queries).splitlines()
                assert reference == expected, (pin, reference, expected)
                assert actual == expected, (pin, actual, expected)
                print(json.dumps({"case": "fdw-predicate-parity", "pin": str(pin),
                                  "server_version_num": sql(name, "SHOW server_version_num"),
                                  "pruning_off": reference, "pruning_on": actual}))
            finally:
                sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
        finally:
            trino(f"DROP TABLE {table}")
    finally:
        trino(f"DROP SCHEMA iceberg.{name}")


if __name__ == "__main__":
    main()
