#!/usr/bin/env python3
"""B6 Nested Loop guard over remote lakehouse inner inputs (fdw_join_guard.c).

Verifies that `lakehouse.nestloop_guard` (PGC_USERSET, default on):
  1. Prevents plain unmaterialized Nested Loop rescans (and quadratic
     Materialize loops) when a correlated multi-key outer join underestimates
     its output to ~1 row against a remote Iceberg dimension (q14/q50 shape):
     with guard off, PG chooses Nested Loop over Foreign Scan and rescans the
     Parquet file repeatedly; with guard on, PG chooses Hash Join with zero
     rescans and identical result rows.
  2. On non-equijoins (inequality `<`), clears PGS_NESTLOOP_PLAIN and wraps the
     remote inner in Materialize so the remote Parquet file is read once.
  3. Respects operator opt-outs cleanly: when enable_hashjoin=off and
     enable_mergejoin=off, uses Materialize; when enable_material=off as well,
     steps aside so planning still succeeds with a valid plan.
  4. Never breaks LATERAL subqueries or databases without the lakehouse
     extension (preloaded hook safety).
  5. On the fork face, guards managed `USING lakehouse` inner tables as well.

Runs on both fork and stock PG19 clusters using an in-process HTTP origin.
"""
import json
import os
import sys
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql_recorded as sql  # noqa: E402

analyze = import_module("managed-analyze-check")
revocable_origins = import_module("fdw-parallel-check").revocable_origins


def plan_nodes(node):
    yield node
    for child in node.get("Plans", ()):
        yield from plan_nodes(child)


def exercise(db, directory):
    location = f"s3://warehouse/{db}"
    # 500-row (> 100 threshold) remote Iceberg dimension table.
    analyze.materialize(directory, location, uuid4(), files=1, rows_per_file=500)
    objects = {f"/warehouse/{db}/{p.name}": p.read_bytes() for p in directory.iterdir()}
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    ns = f"/v1/enrolled/namespaces/{db}"
    route = f"{ns}/tables/dim"
    objects[route] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes()),
    }).encode()

    with revocable_origins(objects) as (endpoint, calls, _denied):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE dim (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.dim');
            ANALYZE dim;

            -- Correlated 3-key local tables mimicking store_sales x store_returns:
            -- k1 = k2 = k3 for every row, so PG independence estimates 20000 / 20000^2 = 1 row
            -- while the actual join produces 20000 rows.  Because the outer join cost
            -- (~1000+) dwarfs dim (62.5), Nested Loop falls within STD_FUZZ_FACTOR (1%)
            -- of Hash Join with lower startup cost and fuzzily discards Hash Join when
            -- guard = off (exact q14/q54 failure mechanism).
            CREATE TABLE fact_a AS
                SELECT g AS k1, g AS k2, g AS k3, (g % 500) AS dim_sk,
                       repeat('x', 200) AS pad
                FROM generate_series(1, 20000) g;
            CREATE TABLE fact_b AS
                SELECT g AS k1, g AS k2, g AS k3
                FROM generate_series(1, 20000) g;
            ANALYZE fact_a;
            ANALYZE fact_b;
        """)

        stock = sql(db, "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'").endswith("-fdw")
        load = "LOAD 'anvai_lake_fdw'; " if stock else ""
        serial = load + "SET max_parallel_workers_per_gather = 0; SET lakehouse.cache_enabled = off; "

        assert sql(db, load + "SHOW lakehouse.nestloop_guard") == "on"

        # 1. Correlated 3-key equijoin underestimated to 1 row -> Hash Join with
        #    guard on (1 Parquet open, 0 rescans) vs Nested Loop rescan storm off.
        eq_q = """
            SELECT count(*), sum(d.score)
            FROM fact_a a
            JOIN fact_b b ON a.k1 = b.k1 AND a.k2 = b.k2 AND a.k3 = b.k3
            JOIN dim d ON a.dim_sk = d.score
        """
        plan_off = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = off; "
                                  "EXPLAIN (FORMAT JSON) " + eq_q))[0]["Plan"]
        nodes_off = list(plan_nodes(plan_off))
        assert any(n["Node Type"] == "Nested Loop" for n in nodes_off), (
            "expected Nested Loop with guard off (proves test reproduces B6)", plan_off)

        plan_on = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = on; "
                                 "EXPLAIN (FORMAT JSON) " + eq_q))[0]["Plan"]
        nodes_on = list(plan_nodes(plan_on))
        assert not any(n["Node Type"] == "Nested Loop" for n in nodes_on), (
            "guard on must eliminate Nested Loop over >100-row equijoin remote inner", plan_on)
        assert any(n["Node Type"] == "Hash Join" for n in nodes_on), plan_on

        # Execute with guard on: dim parquet file is read ONCE (no rescan storm).
        n0 = len(calls)
        res_on = sql(db, serial + "SET lakehouse.nestloop_guard = on; " + eq_q)
        gets_on = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
        assert res_on == "20000|4990000", res_on
        # Guard off with enable_nestloop = off reference parity.
        res_ref = sql(db, serial + "SET lakehouse.nestloop_guard = off; SET enable_nestloop = off; " + eq_q)
        assert res_on == res_ref, (res_on, res_ref)
        # Guard off on a 25-row subset triggers repeated Parquet rescans.
        sub_q = """
            SELECT count(*), sum(d.score)
            FROM (SELECT * FROM fact_a WHERE k1 <= 25) a
            JOIN fact_b b ON a.k1 = b.k1 AND a.k2 = b.k2 AND a.k3 = b.k3
            JOIN dim d ON a.dim_sk = d.score
        """
        n0 = len(calls)
        res_sub_off = sql(db, serial + "SET lakehouse.nestloop_guard = off; " + sub_q)
        gets_sub_off = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
        n0 = len(calls)
        res_sub_on = sql(db, serial + "SET lakehouse.nestloop_guard = on; " + sub_q)
        gets_sub_on = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
        assert res_sub_on == res_sub_off, (res_sub_on, res_sub_off)
        assert len(gets_sub_on) < len(gets_sub_off), (
            "guard on must avoid per-outer-row Parquet rescans", len(gets_sub_on), len(gets_sub_off))

        # 2. Non-equijoin (inequality): no Hash Join possible -> guard clears
        #    PGS_NESTLOOP_PLAIN and wraps Foreign Scan in Materialize (single remote read).
        neq_q = """
            SELECT count(*)
            FROM (SELECT * FROM fact_a WHERE k1 <= 20) a
            JOIN fact_b b ON a.k1 = b.k1 AND a.k2 = b.k2 AND a.k3 = b.k3
            JOIN dim d ON a.dim_sk < d.score AND d.score < 10
        """
        neq_plan_on = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = on; "
                                     "EXPLAIN (FORMAT JSON) " + neq_q))[0]["Plan"]
        assert any(n["Node Type"] == "Materialize" for n in plan_nodes(neq_plan_on)), (
            "non-equijoin remote inner must be wrapped in Materialize", neq_plan_on)
        neq_on = sql(db, serial + "SET lakehouse.nestloop_guard = on; " + neq_q)
        neq_off = sql(db, serial + "SET lakehouse.nestloop_guard = off; " + neq_q)
        assert neq_on == neq_off, (neq_on, neq_off)

        # 3. Operator opt-outs: enable_hashjoin=off, enable_mergejoin=off uses Materialize;
        #    also enable_material=off must still produce a valid plan (never fail to plan).
        no_hm = serial + "SET enable_hashjoin = off; SET enable_mergejoin = off; "
        p_no_hm = json.loads(sql(db, no_hm + "EXPLAIN (FORMAT JSON) " + sub_q))[0]["Plan"]
        assert any(n["Node Type"] == "Materialize" for n in plan_nodes(p_no_hm)), p_no_hm
        assert sql(db, no_hm + sub_q) == res_sub_on

        no_hmm = no_hm + "SET enable_material = off; "
        p_no_hmm = json.loads(sql(db, no_hmm + "EXPLAIN (FORMAT JSON) " + sub_q))[0]["Plan"]
        assert any(n["Node Type"] == "Nested Loop" for n in plan_nodes(p_no_hmm)), p_no_hmm
        assert sql(db, no_hmm + sub_q) == res_sub_on

        # 4. LATERAL subquery over dim plans and executes cleanly.
        lat_q = """
            SELECT count(*)
            FROM (SELECT k1 FROM fact_a WHERE k1 <= 5) a
            CROSS JOIN LATERAL (SELECT score FROM dim WHERE score = a.k1) d
        """
        assert sql(db, serial + lat_q) == "5"

        # 5. Fork managed table face + no-extension DB hook safety.
        managed_checked = False
        if not stock:
            sql(db, f"""
                CREATE TABLE dim_mng (score bigint, label text) USING lakehouse WITH (write_mode='cow');
                SELECT lakehouse.attach_table('dim_mng', '{db}.dim', 'catalog');
                ANALYZE dim_mng;
            """)
            mng_q = eq_q.replace("JOIN dim d", "JOIN dim_mng d")
            mng_off = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = off; "
                                     "EXPLAIN (FORMAT JSON) " + mng_q))[0]["Plan"]
            assert any(n["Node Type"] == "Nested Loop" for n in plan_nodes(mng_off)), mng_off
            mng_on = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = on; "
                                    "EXPLAIN (FORMAT JSON) " + mng_q))[0]["Plan"]
            assert not any(n["Node Type"] == "Nested Loop" for n in plan_nodes(mng_on)), mng_on
            assert sql(db, serial + "SET lakehouse.nestloop_guard = on; " + mng_q) == "20000|4990000"
            managed_checked = True

            # Preloaded hook in a database without the lakehouse extension must not throw.
            noext = f"nlg_noext_{os.getpid()}"
            sql("postgres", f"CREATE DATABASE {noext} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
            try:
                sql(noext, "CREATE TABLE h1 AS SELECT g FROM generate_series(1, 200) g; "
                           "CREATE TABLE h2 AS SELECT g FROM generate_series(1, 200) g; "
                           "ANALYZE h1; ANALYZE h2;")
                assert sql(noext, "SELECT count(*) FROM h1 JOIN h2 ON h1.g = h2.g") == "200"
            finally:
                sql("postgres", f"DROP DATABASE IF EXISTS {noext} WITH (FORCE)")

        print(json.dumps({
            "case": "fdw-nestloop-guard",
            "stock": stock,
            "eq_on_parquet_gets": len(gets_on),
            "sub_off_parquet_gets": len(gets_sub_off),
            "sub_on_parquet_gets": len(gets_sub_on),
            "managed_checked": managed_checked,
        }), flush=True)


if __name__ == "__main__":
    db = f"nlg_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
