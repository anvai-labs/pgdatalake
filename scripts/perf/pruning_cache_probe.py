"""Cross completed join bounds with validated range reuse on an isolated Linux PG.

Use the join fixture's Iceberg tables and the cache fixture's validating origin.
Each cell gets its own catalog, table UUIDs and mapping. Only requests for the
fact Parquet files count. Measure ordinary queries before instrumenting the plan.
"""
from contextlib import closing
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg2

from pinned_receipt import set_range_cache

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src/test/lakehouse/fixtures"))
join = import_module("fdw-join-pruning-check")
origin = import_module("fdw-parallel-check")

QUERY = """SELECT count(*), sum(f.amt), min(f.d_date_sk), max(f.d_date_sk)
           FROM fact f JOIN dim_date d ON f.d_date_sk = d.d_date_sk
           WHERE d.d_month IN (1, 2)"""


def configure(cur, pruning, reuse):
    cur.execute("""
        SELECT lakehouse.version();
        SET lakehouse.stats_source = dynamic;
        SET lakehouse.plan_rows_scale = 128;
        SET lakehouse.reuse_metadata = off;
        SET enable_nestloop = off;
        SET enable_mergejoin = off;
        SET enable_parallel_hash = on;
        SET max_parallel_workers_per_gather = 2;
        SET parallel_setup_cost = 0;
        SET parallel_tuple_cost = 0;
        SET min_parallel_table_scan_size = 0;
    """)
    cur.execute("SET lakehouse.join_key_pruning = %s", (pruning,))
    cur.execute("SET lakehouse.instance_cache = %s", (reuse,))
    if not reuse:
        set_range_cache(cur, 0)


def check_plan(cur, pruning):
    cur.execute("EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS, FORMAT JSON) " + QUERY)
    plan = cur.fetchone()[0][0]["Plan"]
    nodes = list(join.iter_plans(plan))
    assert any(n["Node Type"] == "Hash Join" and n.get("Parallel Aware") for n in nodes)
    launched = [n["Workers Launched"] for n in nodes if n["Node Type"] == "Gather"]
    assert len(launched) == 1 and launched[0] > 0, launched
    fact = join.scan_node(plan, "fact")
    skipped = fact.get("Iceberg files skipped by join", 0)
    assert bool(fact.get("Iceberg completed join bound")) == pruning
    assert skipped == (9 if pruning else 0), skipped
    return {"workers_launched": launched[0], "files_skipped": skipped}


def exercise(db, directory, pruning, reuse):
    objects, _ = join.build_tables(directory, db)
    traffic = []
    with origin.revocable_origins(objects, traffic=traffic) as (endpoint, calls, _):
        join.sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE fact (d_date_sk int, item_sk bigint, sale_date date, amt int, pad text)
                SERVER catalog OPTIONS (table '{db}.fact');
            CREATE FOREIGN TABLE dim_date (d_date_sk int, d_date_sk_i8 bigint, d_date date, d_month int)
                SERVER catalog OPTIONS (table '{db}.dim_date');
        """)
        # The build spans keys 250 through 450, including the intervening
        # file. File 12 lacks manifest bounds and contains both keys.
        parts = (2, 3, 4) if pruning else range(12)
        expected = {f"part-{i:02d}.parquet" for i in parts} | {"part-12-nobounds.parquet"}
        report = {"pruning": pruning, "reuse": reuse}
        for stage in ("first", "new_session", "plan"):
            with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur:
                conn.autocommit = True
                configure(cur, pruning, reuse)
                if stage == "plan":
                    report["plan"] = check_plan(cur, pruning)
                    continue
                traffic.clear()
                calls.clear()
                cur.execute(QUERY)
                result = cur.fetchone()
                assert result == (6, 1566403, 250, 450), result
                data = [(p, n) for p, _, n in traffic if "/fact/part-" in p]
                gets = join.count_data_gets(calls, db, "fact")
                files = {Path(p).name for p, _ in data}
                size = sum(n for _, n in data)
                assert files == expected, files
                assert len(data) == gets, "expected only successful GETs on fact files"
                if stage == "new_session" and reuse:
                    assert gets == len(files) and all(n == 1 for _, n in data), data
                else:
                    assert size > gets, "expected a payload read"
                report[stage] = {"files": len(files), "gets": gets, "bytes": size, "result": result}
        print(json.dumps(report), flush=True)


if __name__ == "__main__":
    if not __debug__ or not sys.platform.startswith("linux") or not os.environ.get("PGHOST", "").startswith("/"):
        raise SystemExit("Use an isolated Linux cluster on a local socket with assertions enabled.")
    for pruning in (False, True):
        for reuse in (False, True):
            db = "prune_" + uuid4().hex
            subprocess.run(["createdb", db], check=True)
            try:
                with TemporaryDirectory() as tmp:
                    exercise(db, Path(tmp), pruning, reuse)
            finally:
                subprocess.run(["dropdb", db], check=True)
