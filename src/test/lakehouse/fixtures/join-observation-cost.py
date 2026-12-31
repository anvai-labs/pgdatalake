"""Untimed fork join I/O comparison. Use the same script with each build on PATH."""

from importlib import import_module
import json
from pathlib import Path
from tempfile import TemporaryDirectory


def check():
    if not __debug__:
        raise RuntimeError("join cost checks require assertions")
    with import_module("managed-rls-check").cluster(), TemporaryDirectory() as tmp:
        fixture = import_module("managed-projection-check")
        pruning = import_module("fdw-join-pruning-check")
        with fixture.disposable() as (db, _):
            objects, _ = pruning.build_tables(Path(tmp), db)
            responses = []
            with fixture.guard.origins(objects, responses=responses) as (endpoint, calls):
                compare(pruning, db, endpoint, calls, responses)


def compare(pruning, db, endpoint, calls, responses):
    sql = pruning.sql
    sql(db, f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
    """)
    for table, columns in (("fact", "d_date_sk int, item_sk bigint, sale_date date, amt int, pad text"),
                           ("dim_wide", "k int, v bigint, pos int")):
        sql(db, f"""
            CREATE FOREIGN TABLE f_{table} ({columns}) SERVER catalog OPTIONS (table '{db}.{table}');
            CREATE TABLE m_{table} ({columns}) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('m_{table}', '{db}.{table}', 'catalog');
        """)
    settings = ("SET lakehouse.stats_source=dynamic; SET lakehouse.plan_rows_scale=1; "
                "SET enable_nestloop=off; SET enable_mergejoin=off; "
                "SET max_parallel_workers_per_gather=0; SET lakehouse.rowgroup_pruning=on; ")
    for face, prefix, paired in (("managed", "m", False), ("fdw", "f", False), ("fdw", "f", True)):
        sizes = (64, 65, 256, 257)
        if paired:
            sizes += (999, 1000, 1001)
        for size in sizes:
            condition = "AND d.v=f.item_sk" if paired else ""
            query = (f"SELECT count(*) FROM {prefix}_fact f WHERE EXISTS "
                     f"(SELECT 1 FROM {prefix}_dim_wide d WHERE d.k=f.d_date_sk {condition} "
                     f"AND d.pos BETWEEN 1 AND {size})")
            expected = {1000: "2", 1001: "4"}.get(size, "0") if paired else "6"
            assert sql(db, settings + "SET lakehouse.join_key_pruning=off; " + query) == expected
            enabled = settings + "SET lakehouse.join_key_pruning=on; "
            calls.clear()
            responses.clear()
            assert sql(db, enabled + query) == expected
            assert len(calls) == len(responses)
            gets = [n for method, path, n in responses
                    if method == "GET" and path.startswith(f"/warehouse/{db}/fact/part-")]
            assert gets and min(gets) > 0
            plan = json.loads(sql(db, enabled + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
                                  + query))[0]["Plan"]
            probe, = (n for n in pruning.iter_plans(plan) if n.get("Relation Name") == prefix + "_fact")
            build, = (n for n in pruning.iter_plans(plan) if n.get("Relation Name") == prefix + "_dim_wide")
            assert build["Actual Loops"] == 1 and build["Actual Rows"] == size
            assert probe["Iceberg observed join keys"] == size * (2 if paired else 1), probe
            print(json.dumps(dict(face=face, paired=paired, observations=size, probe_gets=len(gets),
                                  probe_bytes=sum(gets), rows=int(expected))), flush=True)


if __name__ == "__main__":
    check()
