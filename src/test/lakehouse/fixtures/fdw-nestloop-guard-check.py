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
  6. Binds lateral references on the foreign face (fork and stock): a
     restriction on a UNION ALL arm's bare lateral column stays a filter and
     never prunes the foreign table, and a LEFT JOIN LATERAL whose non-strict
     expression reads the outer row is parameterized by it. Both equal a heap
     copy.

Runs on both fork and stock PG19 clusters using an in-process HTTP origin.
On stock PG18 the guard is not built: the check is only that its setting is
not defined.
"""
import json
import os
import subprocess
import sys
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import PSQL, sql_recorded as sql  # noqa: E402

analyze = import_module("managed-analyze-check")
revocable_origins = import_module("fdw-parallel-check").revocable_origins


def plan_nodes(node):
    yield node
    for child in node.get("Plans", ()):
        yield from plan_nodes(child)


def psql_err(db, statement):
    """psql's stderr for a statement (for DEBUG receipt counts)."""
    import subprocess
    result = subprocess.run(PSQL + ["-d", db], input=statement, capture_output=True,
                            text=True, timeout=35, env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stderr


def node_loops(plan, node_type, relation=None):
    """The Actual Loops of every node of `node_type`, optionally on `relation`."""
    return [n["Actual Loops"] for n in plan_nodes(plan)
            if n["Node Type"] == node_type
            and (relation is None or n.get("Relation Name") == relation)]


def unmaterialized_scan(node, relation):
    """Does this subtree scan `relation` outside a Materialize?"""
    if node["Node Type"] == "Materialize":
        return False
    if node["Node Type"] == "Foreign Scan" and node.get("Relation Name") == relation:
        return True
    return any(unmaterialized_scan(child, relation) for child in node.get("Plans", ()))


def nested_loops_rescanning(plan, relation):
    """Nested loop nodes whose inner side rescans `relation` unprotected."""
    found = []
    for node in plan_nodes(plan):
        plans = node.get("Plans", ())
        if node["Node Type"].startswith("Nested Loop") and len(plans) == 2 \
                and unmaterialized_scan(plans[1], relation):
            found.append(node["Node Type"])
    for child in plan.get("Plans", ()):
        found.extend(nested_loops_rescanning(child, relation))
    return found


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
        serial = load + "SET max_parallel_workers_per_gather = 0; SET lakehouse.cache_max_bytes_kb = 0; "

        if int(sql(db, "SHOW server_version_num")) < 190000:
            # PostgreSQL 18 has no path generation strategies: the guard is
            # not built and its setting does not exist.
            try:
                sql(db, load + "SHOW lakehouse.nestloop_guard")
            except RuntimeError as error:
                assert 'unrecognized configuration parameter "lakehouse.nestloop_guard"' in str(error), error
            else:
                raise AssertionError("lakehouse.nestloop_guard exists before PostgreSQL 19")
            print("fdw-nestloop-guard-check: ok (before PostgreSQL 19: no guard, no setting)")
            return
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

        # 4b. P1 (module 08c): grouped RTE_SUBQUERY hiding lakehouse ForeignScan
        #     (q15 shape: both outer and inner are grouped subqueries over remote
        #     dim whose correlated 3-key joins underestimate both sides to 1 row).
        #     Guard off -> Nested Loop with repeated inner Aggregate loops (> 1);
        #     Guard on  -> Hash/Merge Join with 0 Nested Loops, Actual Loops = 1,
        #     and exact result parity.
        q15_sub = """
            SELECT count(*), sum(a.tot + b.tot)
            FROM (
                SELECT d.score, sum(fa.k1) AS tot
                FROM fact_a fa
                JOIN fact_b fb ON fa.k1 = fb.k1 AND fa.k2 = fb.k2 AND fa.k3 = fb.k3
                JOIN dim d ON fa.dim_sk = d.score
                WHERE fa.k1 <= 40
                GROUP BY d.score
                HAVING sum(fa.k1) > 0
            ) a
            JOIN (
                SELECT d.score, sum(fa.k1) AS tot
                FROM fact_a fa
                JOIN fact_b fb ON fa.k1 = fb.k1 AND fa.k2 = fb.k2 AND fa.k3 = fb.k3
                JOIN dim d ON fa.dim_sk = d.score
                WHERE fa.k1 <= 40
                GROUP BY d.score
                HAVING sum(fa.k1) > 0
            ) b ON a.score = b.score
        """
        ex_an = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
        q15_plan_off = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = off; "
                                      + ex_an + q15_sub))[0]["Plan"]
        q15_nodes_off = list(plan_nodes(q15_plan_off))
        assert any(n["Node Type"] == "Nested Loop" for n in q15_nodes_off), (
            "expected Nested Loop over grouped RTE_SUBQUERY with guard off (reproduces q15)", q15_plan_off)
        assert max((n.get("Actual Loops", 0) for n in q15_nodes_off
                    if n["Node Type"] == "Aggregate"), default=0) > 1, q15_plan_off

        n0 = len(calls)
        q15_res_off = sql(db, serial + "SET lakehouse.nestloop_guard = off; " + q15_sub)
        q15_gets_off = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]

        q15_plan_on = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = on; "
                                     + ex_an + q15_sub))[0]["Plan"]
        q15_nodes_on = list(plan_nodes(q15_plan_on))
        assert not any(n["Node Type"] == "Nested Loop" for n in q15_nodes_on), (
            "guard on must eliminate Nested Loop over grouped lakehouse RTE_SUBQUERY", q15_plan_on)
        assert max((n.get("Actual Loops", 0) for n in q15_nodes_on
                    if n["Node Type"] == "Aggregate"), default=0) == 1, q15_plan_on

        # With Merge Join disabled (unsorted HashAggregate / non-sorted subquery
        # output), Rule 2's underlying lakehouse row threshold must pick Hash Join
        # rather than falling back to quadratic Nested Loop + Materialize.
        q15_nomerge_on = json.loads(sql(db, serial + "SET enable_mergejoin = off; "
                                        "SET lakehouse.nestloop_guard = on; "
                                        + ex_an + q15_sub))[0]["Plan"]
        q15_nm_nodes = list(plan_nodes(q15_nomerge_on))
        assert not any(n["Node Type"] == "Nested Loop" for n in q15_nm_nodes), (
            "guard on must clear PGS_NESTLOOP_ANY on unsorted lakehouse subquery equijoin", q15_nomerge_on)
        assert any(n["Node Type"] == "Hash Join" for n in q15_nm_nodes), q15_nomerge_on

        n0 = len(calls)
        q15_res_on = sql(db, serial + "SET lakehouse.nestloop_guard = on; " + q15_sub)
        q15_gets_on = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
        assert q15_res_on == q15_res_off and q15_res_on == "40|1640", (q15_res_on, q15_res_off)
        assert len(q15_gets_on) < len(q15_gets_off), (len(q15_gets_on), len(q15_gets_off))

        # 4c. P1 (q82 shape): LEFT JOIN of grouped lakehouse RTE_SUBQUERY (inlined
        #     non-materialized CTE) onto underestimated 1-row outer -> no Nested Loop,
        #     Actual Loops = 1, and outer NULL-extended rows preserved bit-for-bit.
        q82_left = """
            WITH cs AS (
                SELECT d.score, count(*) AS cnt
                FROM dim d
                WHERE d.score < 20
                GROUP BY d.score
            )
            SELECT count(*), count(cs.cnt), coalesce(sum(cs.cnt), 0)
            FROM (
                SELECT fa.dim_sk
                FROM fact_a fa
                JOIN fact_b fb ON fa.k1 = fb.k1 AND fa.k2 = fb.k2 AND fa.k3 = fb.k3
                WHERE fa.k1 <= 35
            ) o
            LEFT JOIN cs ON o.dim_sk = cs.score
        """
        q82_off_plan = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = off; "
                                      + ex_an + q82_left))[0]["Plan"]
        assert any(n["Node Type"] == "Nested Loop" for n in plan_nodes(q82_off_plan)), q82_off_plan
        q82_on_plan = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = on; "
                                     + ex_an + q82_left))[0]["Plan"]
        q82_on_nodes = list(plan_nodes(q82_on_plan))
        assert not any(n["Node Type"] == "Nested Loop" for n in q82_on_nodes), q82_on_plan
        assert max((n.get("Actual Loops", 0) for n in q82_on_nodes
                    if n["Node Type"] == "Aggregate"), default=0) == 1, q82_on_plan
        q82_res_off = sql(db, serial + "SET lakehouse.nestloop_guard = off; " + q82_left)
        q82_res_on = sql(db, serial + "SET lakehouse.nestloop_guard = on; " + q82_left)
        assert q82_res_on == q82_res_off and q82_res_on == "35|19|19", (q82_res_on, q82_res_off)

        # 4d. Non-equijoin over grouped lakehouse RTE_SUBQUERY -> Materialize
        #     wraps the inner Aggregate so Actual Loops = 1.
        neq_sub = """
            SELECT count(*)
            FROM (
                SELECT fa.dim_sk
                FROM fact_a fa
                JOIN fact_b fb ON fa.k1 = fb.k1 AND fa.k2 = fb.k2 AND fa.k3 = fb.k3
                WHERE fa.k1 <= 15
            ) o
            JOIN (
                SELECT d.score, count(*) AS cnt FROM dim d WHERE d.score < 10 GROUP BY d.score
            ) s ON o.dim_sk < s.score
        """
        neq_sub_plan = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = on; "
                                      + ex_an + neq_sub))[0]["Plan"]
        neq_sub_nodes = list(plan_nodes(neq_sub_plan))
        assert any(n["Node Type"] == "Materialize" for n in neq_sub_nodes), neq_sub_plan
        assert max((n.get("Actual Loops", 0) for n in neq_sub_nodes
                    if n["Node Type"] == "Aggregate"), default=0) == 1, neq_sub_plan
        assert sql(db, serial + "SET lakehouse.nestloop_guard = on; " + neq_sub) == \
            sql(db, serial + "SET lakehouse.nestloop_guard = off; " + neq_sub)

        # 4e. Enclosing correlated changing parameter rescanning a guarded
        #     subquery join across passes -> exact parity per parameter value.
        param_sub = """
            SELECT p.lim, (
                SELECT count(*)
                FROM (
                    SELECT fa.dim_sk FROM fact_a fa
                    JOIN fact_b fb ON fa.k1 = fb.k1 AND fa.k2 = fb.k2 AND fa.k3 = fb.k3
                    WHERE fa.k1 <= p.lim
                ) o
                JOIN (
                    SELECT d.score FROM dim d WHERE d.score <= p.lim GROUP BY d.score
                ) s ON o.dim_sk = s.score
            )
            FROM (VALUES (10), (25)) p(lim) ORDER BY p.lim
        """
        assert sql(db, serial + "SET lakehouse.nestloop_guard = on; " + param_sub) == \
            sql(db, serial + "SET lakehouse.nestloop_guard = off; " + param_sub) == "10|10\n25|25"

        # 4f. Volatile function inside an RTE_SUBQUERY -> guard declines cleanly
        #     and preserves both Nested Loop and exact volatile evaluation count.
        sql(db, "CREATE SEQUENCE nlg_vol_seq;")
        vol_sub = """
            SELECT count(*), sum(s.v)
            FROM (
                SELECT fa.dim_sk FROM fact_a fa
                JOIN fact_b fb ON fa.k1 = fb.k1 AND fa.k2 = fb.k2 AND fa.k3 = fb.k3
                WHERE fa.k1 <= 5
                OFFSET 0
            ) o
            JOIN (
                SELECT d.score, nextval('nlg_vol_seq') AS v
                FROM dim d WHERE d.score < 5 GROUP BY d.score
            ) s ON o.dim_sk = s.score;
            SELECT last_value FROM nlg_vol_seq;
        """
        vol_off_plan = json.loads(sql(db, serial + "SET enable_mergejoin = off; "
                                      "SET lakehouse.nestloop_guard = off; "
                                      "EXPLAIN (FORMAT JSON) " + vol_sub.split(";")[0]))[0]["Plan"]
        assert any(n["Node Type"] == "Nested Loop" for n in plan_nodes(vol_off_plan)), vol_off_plan
        vol_off = sql(db, serial + "SET enable_mergejoin = off; SET lakehouse.nestloop_guard = off; "
                      "ALTER SEQUENCE nlg_vol_seq RESTART WITH 1; " + vol_sub)
        vol_on = sql(db, serial + "SET enable_mergejoin = off; SET lakehouse.nestloop_guard = on; "
                     "ALTER SEQUENCE nlg_vol_seq RESTART WITH 1; " + vol_sub)
        assert vol_on == vol_off and int(vol_on.splitlines()[-1]) > 5, (vol_on, vol_off)

        # 4g. Volatile function inside a correlated SubPlan of an RTE_SUBQUERY ->
        #     guard descends into glob->subroots and preserves exact call count.
        vol_subplan = """
            SELECT count(*), sum(s.v)
            FROM (
                SELECT fa.dim_sk FROM fact_a fa
                JOIN fact_b fb ON fa.k1 = fb.k1 AND fa.k2 = fb.k2 AND fa.k3 = fb.k3
                WHERE fa.k1 <= 5
                OFFSET 0
            ) o
            JOIN (
                SELECT d.score, (SELECT nextval('nlg_vol_seq') + d.score) AS v
                FROM dim d WHERE d.score < 5 GROUP BY d.score
            ) s ON o.dim_sk = s.score;
            SELECT last_value FROM nlg_vol_seq;
        """
        vsp_off = sql(db, serial + "SET enable_mergejoin = off; SET lakehouse.nestloop_guard = off; "
                      "ALTER SEQUENCE nlg_vol_seq RESTART WITH 1; " + vol_subplan)
        vsp_on = sql(db, serial + "SET enable_mergejoin = off; SET lakehouse.nestloop_guard = on; "
                     "ALTER SEQUENCE nlg_vol_seq RESTART WITH 1; " + vol_subplan)
        assert vsp_on == vsp_off and int(vsp_on.splitlines()[-1]) > 5, (vsp_on, vsp_off)

        # 4h. Hybrid OLTP lookup preservation: 1-row lakehouse scalar aggregate
        #     joined to a large local PostgreSQL table with a B-tree PK index
        #     must keep its parameterized Index Scan under Nested Loop.
        sql(db, """
            CREATE TABLE local_idx (id bigint PRIMARY KEY, payload text);
            INSERT INTO local_idx SELECT g, repeat('z', 200) FROM generate_series(0, 19999) g;
            ANALYZE local_idx;
        """)
        idx_q = """
            SELECT s.mx, l.id
            FROM (SELECT max(score) AS mx FROM dim) s
            JOIN local_idx l ON l.id = s.mx
        """
        idx_plan = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = on; "
                                  "EXPLAIN (FORMAT JSON) " + idx_q))[0]["Plan"]
        idx_types = {n["Node Type"] for n in plan_nodes(idx_plan)}
        assert "Index Scan" in idx_types or "Index Only Scan" in idx_types, (
            "guard must preserve parameterized B-tree index lookup on local inner", idx_plan)
        assert sql(db, serial + "SET lakehouse.nestloop_guard = on; " + idx_q) == "499|499"

        # ---- 4i..4n. Review findings on the first version of the subquery
        # extension: flattened append parents, volatile append members and
        # retained clauses, and the thresholds that must not widen.

        def ab_plan(query, extra=""):
            """EXPLAIN (ANALYZE) plans and results with the guard off and on."""
            pre = "SET lakehouse.nestloop_guard = %s; " + extra
            off = json.loads(sql(db, serial + (pre % "off") + ex_an + query))[0]["Plan"]
            on = json.loads(sql(db, serial + (pre % "on") + ex_an + query))[0]["Plan"]
            return off, on

        sql(db, "CREATE SEQUENCE nlg_guard_seq;")

        # 4i. A flattened UNION ALL over the remote dimension (pull_up_simple_union_all
        #     leaves an append parent without a subroot) is rescanned per outer row
        #     without the guard: 15 Append and Foreign Scan loops for 15 outer rows.
        union_eq = """
            SELECT count(*), sum(d.tot)
            FROM (SELECT fa.dim_sk FROM fact_a fa
                  JOIN fact_b fb ON fa.k1=fb.k1 AND fa.k2=fb.k2 AND fa.k3=fb.k3
                  WHERE fa.k1<=15 OFFSET 0) o
            LEFT JOIN (SELECT score, 1 AS tot FROM dim
                       UNION ALL SELECT score, 1 AS tot FROM dim) d
              ON o.dim_sk = d.score;
        """
        off, on = ab_plan(union_eq)
        assert min(node_loops(off, "Append")) == 15, ("guard off rescans the flattened UNION ALL", off)
        assert min(node_loops(off, "Foreign Scan", "dim")) == 15, off
        assert node_loops(on, "Append") == [1] and node_loops(on, "Foreign Scan", "dim") == [1, 1], (
            "flattened UNION ALL equality: each member must run once with the guard", on)
        assert on["Actual Rows"] == off["Actual Rows"] == 1 and \
            on["Plans"][0]["Actual Rows"] == off["Plans"][0]["Actual Rows"] == 30, (on, off)
        got_union = sql(db, serial + "SET lakehouse.nestloop_guard = on; " + union_eq)
        assert got_union == "30|30" and \
            got_union == sql(db, serial + "SET lakehouse.nestloop_guard = off; " + union_eq), got_union

        # 4j. The same with an inequality (no hash clause): Materialize wraps the
        #     append parent, so each member runs once.
        union_neq = union_eq.replace("ON o.dim_sk = d.score;", "ON o.dim_sk < d.score;")
        off, on = ab_plan(union_neq)
        assert min(node_loops(off, "Append")) == 15, ("guard off rescans the flattened UNION ALL", off)
        assert node_loops(on, "Append") == [1] and node_loops(on, "Foreign Scan", "dim") == [1, 1], (
            "flattened UNION ALL inequality: each member must run once with the guard", on)
        assert sql(db, serial + "SET lakehouse.nestloop_guard = on; " + union_neq) == \
            sql(db, serial + "SET lakehouse.nestloop_guard = off; " + union_neq)

        # 4k. Grouped UNION ALL members (each a subquery of the append parent)
        #     are likewise executed once.
        union_grp = union_eq.replace("SELECT score, 1 AS tot FROM dim\n                       UNION ALL",
                                    "SELECT score, count(*) AS tot FROM dim GROUP BY score\n                       UNION ALL")
        off, on = ab_plan(union_grp)
        assert min(node_loops(off, "Append")) == 15, ("guard off rescans the grouped UNION ALL", off)
        assert node_loops(on, "Append") == [1], ("grouped UNION ALL members must run once with the guard", on)
        assert min(node_loops(on, "Foreign Scan", "dim")) == 1, on
        assert sql(db, serial + "SET lakehouse.nestloop_guard = on; " + union_grp) == \
            sql(db, serial + "SET lakehouse.nestloop_guard = off; " + union_grp)

        # 4l. Volatile functions inside a purely LOCAL flattened UNION ALL keep
        #     their evaluation count when the other side holds the lakehouse
        #     table: the guard must decline (nextval runs once per rescan).
        vol_union_q = """
            SELECT count(*), sum(d.tot)
            FROM (SELECT fa.dim_sk FROM fact_a fa
                  JOIN fact_b fb USING (k1,k2,k3)
                  JOIN dim x ON fa.dim_sk=x.score
                  WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT i AS score, nextval('nlg_guard_seq') AS tot FROM generate_series(1,5) i
                       UNION ALL SELECT i AS score, nextval('nlg_guard_seq') AS tot FROM generate_series(1,5) i) d
              ON o.dim_sk=d.score;
        """
        no_merge = "SET enable_mergejoin = off; "
        outs = {}
        for mode in ("off", "on"):
            outs[mode] = sql(db, serial + no_merge + "SET lakehouse.nestloop_guard = %s; "
                             "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; " % mode
                             + vol_union_q + "SELECT last_value FROM nlg_guard_seq;")
        assert outs["off"] == "10|255\n50", outs["off"]
        assert outs["on"] == outs["off"], ("volatile local append must keep its evaluation count", outs)
        off, on = ab_plan(vol_union_q, no_merge)
        assert node_loops(on, "Append") == node_loops(off, "Append") == [5], (on, off)

        # 4m. A volatile function retained on this level: in the join clause
        #     (plain, and as a correlated SubPlan).
        vol_on = """
            SELECT count(*), count(s.score), sum(s.score)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT d.score FROM dim d WHERE d.score<5 GROUP BY d.score OFFSET 0) s
              ON o.dim_sk=s.score AND nextval('nlg_guard_seq')<s.score+3;
            SELECT last_value FROM nlg_guard_seq;
        """
        vol_subplan = vol_on.replace(
            "nextval('nlg_guard_seq')<s.score+3",
            "(SELECT nextval('nlg_guard_seq')+s.score-s.score)<s.score+3")
        for label, q in (("subquery scan filter", vol_on), ("correlated SubPlan", vol_subplan)):
            outs = {}
            for mode in ("off", "on"):
                outs[mode] = sql(db, serial + no_merge + "SET lakehouse.nestloop_guard = %s; "
                                 "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; " % mode + q)
            assert outs["off"] == "5|1|1\n22", (label, outs["off"])
            assert outs["on"] == outs["off"], ("retained volatile filter must keep its evaluation count", label, outs)

        # A volatile function that stays a clause of the join (it references
        # both sides) leaves the plan unchanged: without the check the guard
        # would wrap the inner in Materialize.
        vol_join = """
            SELECT count(*), count(s.score)
            FROM (VALUES (1)) o(k)
            LEFT JOIN (SELECT d.score FROM dim d WHERE d.score<5 GROUP BY d.score OFFSET 0) s
              ON nextval('nlg_guard_seq')<1000 AND o.k=s.score;
        """
        outs, plans = {}, {}
        for mode in ("off", "on"):
            pre = serial + no_merge + "SET lakehouse.nestloop_guard = %s; " % mode
            outs[mode] = sql(db, pre + "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; "
                             + vol_join + "SELECT last_value FROM nlg_guard_seq;")
            plans[mode] = sql(db, pre + "EXPLAIN (COSTS OFF) " + vol_join)
        assert outs["off"] == "1|1\n1", outs["off"]
        assert outs["on"] == outs["off"], ("volatile join clause must keep its evaluation count", outs)
        assert plans["on"] == plans["off"] and "Materialize" not in plans["on"], (
            "a volatile join clause must leave the plan unchanged", plans["off"], plans["on"])

        # 4n. The guard changes nothing where it has no business: a local
        #     append with local inputs, and a bare remote scan below the
        #     threshold on its estimated rows (a selective 5-row filter).
        local_append = """
            SELECT count(*) FROM (SELECT g AS k FROM generate_series(1,50) g OFFSET 0) a
            JOIN (SELECT g AS k FROM generate_series(1,50) g
                  UNION ALL SELECT g AS k FROM generate_series(1,50) g) b ON a.k=b.k;
        """
        bare_scan = "SELECT count(*) FROM dim d JOIN (VALUES (1),(2)) z(k) ON z.k=d.score WHERE d.score<5"
        for label, q in (("local append", local_append), ("bare selective scan", bare_scan)):
            plans = {mode: sql(db, serial + "SET lakehouse.nestloop_guard = %s; " % mode
                               + "EXPLAIN (COSTS OFF) " + q) for mode in ("off", "on")}
            assert plans["on"] == plans["off"], ("the guard must leave this plan unchanged", label, plans["off"], plans["on"])
        assert "Nested Loop" in sql(db, serial + "SET lakehouse.nestloop_guard = on; EXPLAIN (COSTS OFF) " + bare_scan)

        # 4o. A volatile clause of a join INSIDE the inner tree: it belongs to
        #     neither relation's own restrictions nor the outer join's clauses.
        #     The guard must read it from the members' join clauses and decline.
        vol_nested = """
            SELECT count(*), count(d.score), sum(d.score)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1 <= 5 OFFSET 0) o
            LEFT JOIN (
              (SELECT score FROM dim GROUP BY score OFFSET 0) d
              JOIN (VALUES (1),(2),(3),(4),(5)) v(k)
                ON v.k=d.score AND nextval('nlg_guard_seq') < d.score+v.k+5
            ) ON o.dim_sk=d.score;
        """
        fixed_order = no_merge + "SET join_collapse_limit = 1; "
        outs, plans = {}, {}
        for mode in ("off", "on"):
            pre = serial + fixed_order + "SET lakehouse.nestloop_guard = %s; " % mode
            outs[mode] = sql(db, pre + "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; "
                             + vol_nested + "SELECT last_value FROM nlg_guard_seq;")
            plans[mode] = sql(db, pre + "EXPLAIN (COSTS OFF) " + vol_nested)
        assert outs["off"] == "5|2|3\n25", outs["off"]
        assert outs["on"] == outs["off"], ("a volatile clause of a nested join must keep its evaluation count", outs)
        # The guard declines the join above it: the plan stays the one without it.
        assert plans["on"] == plans["off"], ("the guard must decline the join above a volatile nested join",
                                              plans["off"], plans["on"])

        # 4p. Forced GEQO plans many join alternatives in contexts that die
        #     with each trial.  Joinrels are not cached (their addresses are
        #     reused across trials), so the guard must keep protecting the
        #     remote dimension regardless of seed or relation set.
        geqo_q = """
            SELECT count(*)
            FROM dim d
            JOIN fact_a a ON d.score=a.dim_sk
            JOIN fact_b b ON b.k1=a.k1
            JOIN fact_b c ON c.k1=a.k1
            JOIN fact_b e ON e.k1=a.k1
            JOIN (VALUES (1),(2),(3)) v1(k) ON v1.k=a.k1
            JOIN (VALUES (1),(2),(3)) v2(k) ON v2.k=a.k1;
        """
        for seed in ("0.25", "0.5", "0.75"):
            pre = serial + ("SET geqo = on; SET geqo_threshold = 2; "
                            "SET geqo_effort = 5; SET join_collapse_limit = 8; "
                            "SET geqo_seed = %s; " % seed)
            geqo_off = sql(db, pre + "SET lakehouse.nestloop_guard = off; " + geqo_q)
            got = sql(db, pre + "SET lakehouse.nestloop_guard = on; " + geqo_q)
            assert got == geqo_off, ("GEQO plan result must not depend on the guard", seed, got, geqo_off)
            plan = json.loads(sql(db, pre + "SET lakehouse.nestloop_guard = on; "
                                    + ex_an + geqo_q))[0]["Plan"]
            assert nested_loops_rescanning(plan, "dim") == [], (
                "under GEQO the guard must still protect the remote dimension", seed, plan)

            # Paired GEQO control on sub_q: off rescans dim 25 times (75 Parquet
            # GETs); on runs dim once (3 Parquet GETs) with identical 25|325 result.
            n0 = len(calls)
            sub_geqo_off = sql(db, pre + "SET lakehouse.nestloop_guard = off; " + sub_q)
            gets_geqo_off = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
            plan_geqo_off = json.loads(sql(db, pre + "SET lakehouse.nestloop_guard = off; "
                                           + ex_an + sub_q))[0]["Plan"]
            assert min(node_loops(plan_geqo_off, "Foreign Scan", "dim")) == 25, (
                "GEQO control must rescan dim with guard off", seed, plan_geqo_off)
            assert len(gets_geqo_off) == 75, (seed, len(gets_geqo_off))

            n0 = len(calls)
            sub_geqo_on = sql(db, pre + "SET lakehouse.nestloop_guard = on; " + sub_q)
            gets_geqo_on = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
            plan_geqo_on = json.loads(sql(db, pre + "SET lakehouse.nestloop_guard = on; "
                                          + ex_an + sub_q))[0]["Plan"]
            assert sub_geqo_on == sub_geqo_off == "25|325", (seed, sub_geqo_on, sub_geqo_off)
            assert node_loops(plan_geqo_on, "Foreign Scan", "dim") == [1], (
                "under GEQO the guard must keep sub_q at one remote scan loop", seed, plan_geqo_on)
            assert len(gets_geqo_on) == 3, (seed, len(gets_geqo_on))

        # 4q. Non-volatile outer join inside the inner tree: its joinrel carries
        #     an outer_join_rels bit with no simple_rel_array entry.  Skipping
        #     outer_join_rels keeps the guard active instead of failing closed.
        oj_nested = """
            SELECT count(*), sum(d.score)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1 <= 15 OFFSET 0) o
            LEFT JOIN (
              dim d LEFT JOIN (VALUES (1),(2),(3)) v(k) ON v.k = d.score
            ) ON o.dim_sk = d.score;
        """
        off, on = ab_plan(oj_nested, fixed_order)
        assert min(node_loops(off, "Foreign Scan", "dim")) == 15, (
            "guard off rescans the outer-join inner tree", off)
        assert node_loops(on, "Foreign Scan", "dim") == [1], (
            "outer-join inner tree must still be protected by the guard", on)
        assert sql(db, serial + fixed_order + "SET lakehouse.nestloop_guard = on; " + oj_nested) == \
            sql(db, serial + fixed_order + "SET lakehouse.nestloop_guard = off; " + oj_nested)

        # 4r. A volatile RTE_VALUES / RTE_FUNCTION on the inner side of a join
        #     with a lakehouse outer above Rule 2's threshold must keep its
        #     evaluation count.
        vol_vals = """
            SELECT count(*), count(v.k)
            FROM (SELECT fa.dim_sk FROM fact_a fa
                  JOIN fact_b fb USING (k1,k2,k3)
                  JOIN dim x ON fa.dim_sk=x.score
                  WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (VALUES (nextval('nlg_guard_seq')), (nextval('nlg_guard_seq'))) v(k)
              ON o.dim_sk = v.k;
        """
        outs, plans = {}, {}
        for mode in ("off", "on"):
            pre = serial + no_merge + "SET lakehouse.nestloop_guard = %s; " % mode
            outs[mode] = sql(db, pre + "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; "
                             + vol_vals + "SELECT last_value FROM nlg_guard_seq;")
            plans[mode] = sql(db, pre + "EXPLAIN (COSTS OFF) " + vol_vals)
        assert int(outs["off"].splitlines()[-1]) == 10, outs["off"]
        assert outs["on"] == outs["off"], ("volatile RTE_VALUES inner must keep its evaluation count", outs)
        assert "Nested Loop Left Join" in plans["on"], (
            "volatile RTE_VALUES inner must keep the outer Nested Loop", plans["on"])

        # 4s. Volatile TABLESAMPLE argument and REPEATABLE seed on a sampled
        #     heap RTE_RELATION inner must decline the guard and keep both rows
        #     and sequence call count.
        sql(db, "CREATE TABLE nlg_samp AS SELECT g AS id FROM generate_series(1,5) g; ANALYZE nlg_samp;")
        samp_arg = """
            SELECT count(*), count(d.id), sum(d.id)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  JOIN dim x ON fa.dim_sk=x.score WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN nlg_samp d TABLESAMPLE BERNOULLI(
                CASE WHEN nextval('nlg_guard_seq')=1 THEN 100 ELSE 0 END
            ) ON o.dim_sk=d.id;
        """
        samp_rep = samp_arg.replace(
            "BERNOULLI(\n                CASE WHEN nextval('nlg_guard_seq')=1 THEN 100 ELSE 0 END\n            )",
            "SYSTEM(100) REPEATABLE(nextval('nlg_guard_seq'))")
        for label, q, expect in (
            ("TABLESAMPLE arg", samp_arg, "5|1|1\n5"),
            ("TABLESAMPLE REPEATABLE", samp_rep, "5|5|15\n5"),
        ):
            outs = {}
            for mode in ("off", "on"):
                pre = serial + no_merge + "SET lakehouse.nestloop_guard = %s; " % mode
                outs[mode] = sql(db, pre + "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; "
                                 + q + "SELECT last_value FROM nlg_guard_seq;")
            assert outs["off"] == expect, (label, outs["off"])
            assert outs["on"] == outs["off"], (
                "volatile TABLESAMPLE must keep its rows and evaluation count", label, outs)

        # 4t. Volatile InitPlan referenced via PARAM_EXEC inside a lazy CASE
        #     under LIMIT 1: guard must resolve PARAM_EXEC to its InitPlan and
        #     decline so the sequence stays uncalled (is_called = f), while a
        #     non-volatile InitPlan in the same position stays guarded.
        vol_initplan = """
            SELECT d.score
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT score FROM dim WHERE score<5 ORDER BY score OFFSET 0) d
              ON o.dim_sk=d.score
             AND CASE WHEN d.score=4 THEN (SELECT nextval('nlg_guard_seq')) < 10 ELSE true END
            LIMIT 1;
        """
        outs = {}
        for mode in ("off", "on"):
            pre = serial + no_merge + "SET lakehouse.nestloop_guard = %s; " % mode
            outs[mode] = sql(db, pre + "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; "
                             + vol_initplan + "SELECT last_value, is_called FROM nlg_guard_seq;")
        assert outs["off"] == "1\n1|f", outs["off"]
        assert outs["on"] == outs["off"], (
            "volatile InitPlan behind PARAM_EXEC must remain unevaluated under LIMIT 1", outs)

        nonvol_initplan = """
            SELECT count(*), sum(d.score)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1<=15 OFFSET 0) o
            LEFT JOIN (SELECT score FROM dim WHERE score<5 ORDER BY score OFFSET 0) d
              ON o.dim_sk=d.score
             AND CASE WHEN d.score=4 THEN (SELECT min(k1) FROM fact_a) < 10 ELSE true END;
        """
        off, on = ab_plan(nonvol_initplan, no_merge)
        assert node_loops(off, "Subquery Scan") == [15], off
        assert node_loops(on, "Subquery Scan") == [1], (
            "non-volatile InitPlan behind PARAM_EXEC must remain guarded", on)
        assert not any(n["Node Type"] == "Nested Loop" for n in plan_nodes(on)), (
            "non-volatile InitPlan behind PARAM_EXEC must remain guarded", on)
        assert sql(db, serial + no_merge + "SET lakehouse.nestloop_guard = on; " + nonvol_initplan) == \
            sql(db, serial + no_merge + "SET lakehouse.nestloop_guard = off; " + nonvol_initplan)

        # 4u. Append threshold consistency: equivalent filter placements on a
        #     flattened UNION ALL over the 500-row remote dimension both clear
        #     PGS_NESTLOOP_ANY (Hash Left Join, no Materialize loop).
        union_sel_on = """
            SELECT count(*), sum(d.score)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT score FROM dim UNION ALL SELECT score FROM dim) d
              ON o.dim_sk=d.score AND d.score<5;
        """
        union_sel_where = """
            SELECT count(*), sum(d.score)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT score FROM dim WHERE score<5
                       UNION ALL SELECT score FROM dim WHERE score<5) d
              ON o.dim_sk=d.score;
        """
        for label, q in (("selective ON", union_sel_on), ("selective WHERE", union_sel_where)):
            _, on = ab_plan(q, no_merge)
            assert not any(n["Node Type"] == "Nested Loop" for n in plan_nodes(on)), (
                "flattened append over >100-row remote member must use Hash Join", label, on)
            assert any(n["Node Type"] == "Hash Join" for n in plan_nodes(on)), (label, on)
            assert sql(db, serial + no_merge + "SET lakehouse.nestloop_guard = on; " + q) == "9|20", label

        # 4v. Nested subqueries hiding volatile function DEFAULT arguments:
        #     the default expression is expanded only when PostgreSQL plans
        #     the inner child subroot, so subroot_has_volatile must descend
        #     into actual planned child subroots.  Pin both nested and direct
        #     forms plus a non-volatile DEFAULT control.
        sql(db, """
            CREATE FUNCTION nlg_default(x bigint DEFAULT nextval('nlg_guard_seq'))
            RETURNS bigint AS 'SELECT $1' LANGUAGE SQL STABLE;
            CREATE FUNCTION nlg_const_default(x bigint DEFAULT 42)
            RETURNS bigint AS 'SELECT $1' LANGUAGE SQL IMMUTABLE;
        """)
        nested_default = """
            SELECT count(*), sum(x.v)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT * FROM (
              SELECT score, nlg_default() AS v FROM dim WHERE score<5 OFFSET 0
            ) xx OFFSET 0) x ON o.dim_sk=x.score;
        """
        direct_default = """
            SELECT count(*), sum(x.v)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (
              SELECT score, nlg_default() AS v FROM dim WHERE score<5 OFFSET 0
            ) x ON o.dim_sk=x.score;
        """
        for label, q in (("nested default arg", nested_default), ("direct default arg", direct_default)):
            outs = {}
            for mode in ("off", "on"):
                pre = serial + no_merge + "SET lakehouse.nestloop_guard = %s; " % mode
                outs[mode] = sql(db, pre + "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; "
                                 + q + "SELECT last_value FROM nlg_guard_seq;")
            assert outs["off"] == "5|44\n25", (label, outs["off"])
            assert outs["on"] == outs["off"], (
                "volatile DEFAULT argument in nested subquery must keep its evaluation count", label, outs)

        nonvol_nested_default = nested_default.replace("nlg_default()", "nlg_const_default()")
        off, on = ab_plan(nonvol_nested_default, no_merge)
        assert min(node_loops(off, "Foreign Scan", "dim")) == 5, off
        assert node_loops(on, "Foreign Scan", "dim") == [1], (
            "non-volatile DEFAULT argument in nested subquery must remain guarded", on)
        assert not any(n["Node Type"] == "Nested Loop" for n in plan_nodes(on)), on

        # 4w. Ancestor materialized CTE referenced behind a subquery, a second
        #     materialized CTE layer, or an InitPlan under LIMIT 1: walking
        #     actual planned CTE producers via ctelevelsup + cte_plan_ids must
        #     catch volatile CTEs at every level while keeping non-volatile
        #     materialized CTEs guarded.
        cte_behind_sub = """
            WITH leaf AS MATERIALIZED
              (SELECT i, nextval('nlg_guard_seq') AS v FROM generate_series(1,5) i)
            SELECT o.dim_sk, d.v, currval('nlg_guard_seq')
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  JOIN dim x ON fa.dim_sk=x.score WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT * FROM leaf OFFSET 0) d ON o.dim_sk=d.i
            LIMIT 1;
        """
        cte_two_layers = """
            WITH leaf AS MATERIALIZED
              (SELECT i, nextval('nlg_guard_seq') AS v FROM generate_series(1,5) i),
            mid AS MATERIALIZED (SELECT * FROM leaf)
            SELECT o.dim_sk, d.v, currval('nlg_guard_seq')
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  JOIN dim x ON fa.dim_sk=x.score WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT * FROM mid OFFSET 0) d ON o.dim_sk=d.i
            LIMIT 1;
        """
        cte_behind_initplan = """
            WITH leaf AS MATERIALIZED
              (SELECT i, nextval('nlg_guard_seq') AS v FROM generate_series(1,5) i)
            SELECT d.score
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT score FROM dim WHERE score<5 ORDER BY score OFFSET 0) d
              ON o.dim_sk=d.score
             AND CASE WHEN d.score=4 THEN (SELECT max(v) FROM leaf) < 10 ELSE true END
            LIMIT 1;
        """
        for label, q, expect in (
            ("CTE behind subquery", cte_behind_sub, "1|1|1\n1|t"),
            ("two-layer CTE behind subquery", cte_two_layers, "1|1|1\n1|t"),
            ("CTE behind InitPlan", cte_behind_initplan, "1\n1|f"),
        ):
            outs = {}
            for mode in ("off", "on"):
                pre = serial + no_merge + "SET lakehouse.nestloop_guard = %s; " % mode
                outs[mode] = sql(db, pre + "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; "
                                 + q + "SELECT last_value, is_called FROM nlg_guard_seq;")
            assert outs["off"] == expect, (label, outs["off"])
            assert outs["on"] == outs["off"], (
                "volatile ancestor CTE behind subquery/InitPlan must keep its evaluation state", label, outs)

        nonvol_cte_behind_initplan = """
            WITH leaf AS MATERIALIZED (SELECT i, i AS v FROM generate_series(1,5) i)
            SELECT count(*), sum(d.score)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1<=15 OFFSET 0) o
            LEFT JOIN (SELECT score FROM dim WHERE score<5 ORDER BY score OFFSET 0) d
              ON o.dim_sk=d.score
             AND CASE WHEN d.score=4 THEN (SELECT max(v) FROM leaf) < 10 ELSE true END;
        """
        off, on = ab_plan(nonvol_cte_behind_initplan, no_merge)
        assert node_loops(off, "Subquery Scan") == [15], off
        assert node_loops(on, "Subquery Scan") == [1], (
            "non-volatile ancestor CTE behind InitPlan must remain guarded", on)
        assert not any(n["Node Type"] == "Nested Loop" for n in plan_nodes(on)), on

        # 4x. Volatile outer input under LIMIT 1: suppressing one orientation
        #     can move the volatile outer behind Materialize or Hash, consuming
        #     all 5 rows instead of stopping at row 1.  Declining when EITHER
        #     side carries volatility preserves both output values and sequence
        #     state.
        vol_outer_lim = """
            SELECT o.dim_sk, o.v, d.score, currval('nlg_guard_seq')
            FROM (SELECT fa.dim_sk, nextval('nlg_guard_seq') AS v FROM fact_a fa
                  JOIN fact_b fb USING(k1,k2,k3) WHERE fa.k1<=5 OFFSET 0) o
            JOIN (SELECT score FROM dim OFFSET 0) d ON o.dim_sk=d.score
            LIMIT 1;
        """
        outs = {}
        for mode in ("off", "on"):
            pre = serial + "SET lakehouse.nestloop_guard = %s; " % mode
            outs[mode] = sql(db, pre + "ALTER SEQUENCE nlg_guard_seq RESTART WITH 1; "
                             + vol_outer_lim + "SELECT last_value FROM nlg_guard_seq;")
        assert outs["off"] == "1|1|1|1\n1", outs["off"]
        assert outs["on"] == outs["off"], (
            "volatile outer subquery under LIMIT 1 must keep its result and evaluation count", outs)

        # 4y. Explicit locking row marks (FOR UPDATE [NOWAIT]) inside an inner
        #     subquery under LIMIT 1: two-session regression verifying that
        #     guard=on declines instead of eagerly hashing all rows and tripping
        #     NOWAIT (55P03) or expanding the lock footprint.
        sql(db, "CREATE TABLE nlg_lock AS SELECT g AS id FROM generate_series(1,5) g; ANALYZE nlg_lock;")
        lock_nowait_q = """
            SELECT o.dim_sk, d.id
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  JOIN dim x ON fa.dim_sk=x.score WHERE fa.k1<=5 OFFSET 0) o
            LEFT JOIN (SELECT id FROM nlg_lock FOR UPDATE NOWAIT OFFSET 0) d
              ON o.dim_sk=d.id
            LIMIT 1;
        """
        lock_hold_q = lock_nowait_q.replace("FOR UPDATE NOWAIT", "FOR UPDATE")
        for mode in ("off", "on"):
            # Contention check: session B locks id=5; session A with LIMIT 1
            # must return 1|1 without raising 55P03.
            holder = subprocess.Popen(
                PSQL + ["-d", db],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
            try:
                holder.stdin.write("BEGIN; SELECT id FROM nlg_lock WHERE id=5 FOR UPDATE; SELECT 'HELD';\n")
                holder.stdin.flush()
                assert holder.stdout.readline().strip() == "5"
                assert holder.stdout.readline().strip() == "HELD"
                got = sql(db, serial + no_merge + ("SET lakehouse.nestloop_guard = %s; " % mode)
                          + lock_nowait_q)
                assert got == "1|1", ("FOR UPDATE NOWAIT under LIMIT 1 must not lock row 5", mode, got)
            finally:
                holder.stdin.write("ROLLBACK;\n\\q\n")
                holder.stdin.flush()
                holder.communicate(timeout=10)

            # Lock-footprint check without contention: session A keeps tx open;
            # session B SKIP LOCKED must still see rows 2..5 in both modes.
            sess_a = subprocess.Popen(
                PSQL + ["-d", db],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
            try:
                sess_a.stdin.write(
                    "BEGIN;\n"
                    + serial + no_merge
                    + ("SET LOCAL lakehouse.nestloop_guard = %s;\n" % mode)
                    + lock_hold_q
                    + "SELECT 'LOCK_READY';\n"
                )
                sess_a.stdin.flush()
                assert sess_a.stdout.readline().strip() == "1|1"
                assert sess_a.stdout.readline().strip() == "LOCK_READY"
                unlocked = sql(db, "SELECT id FROM nlg_lock ORDER BY id FOR UPDATE SKIP LOCKED;")
                assert unlocked == "2\n3\n4\n5", (
                    "FOR UPDATE under LIMIT 1 must not expand lock footprint", mode, unlocked)
            finally:
                sess_a.stdin.write("ROLLBACK;\n\\q\n")
                sess_a.stdin.flush()
                sess_a.communicate(timeout=10)

        # 4z. Partially-supplied multi-key parameterized index lookup on a
        #     local table (star-schema join): s supplies loc.b and upper join
        #     z supplies loc.a.  For a mixed inner joinrel under forced
        #     join_collapse_limit = 1, only a SEMANTICALLY proven <= 1-row
        #     outer (LIMIT 1 count, UNIQUE/PK equality, or SRF-free scalar agg)
        #     exempts the join; stale 1-page stats, FETCH FIRST 1 ROW WITH TIES,
        #     and scalar-agg + ProjectSet (SRF) must stay guarded at 1 dim loop
        #     and 3 Parquet GETs.  Without join_collapse_limit = 1, an unbounded
        #     table still keeps the 2-key index path via the non-lakehouse inner.
        sql(db, """
            CREATE TABLE nlg_loc AS
            SELECT g / 2 AS a, g % 2 AS b, repeat('x', 100) AS c
            FROM generate_series(1, 50000) g;
            CREATE UNIQUE INDEX nlg_loc_a_b ON nlg_loc (a, b);
            ANALYZE nlg_loc;
            CREATE TABLE nlg_lookup AS SELECT 338 AS id;
            ANALYZE nlg_lookup;
            CREATE TABLE nlg_lookup_pk (pk int PRIMARY KEY, id int);
            INSERT INTO nlg_lookup_pk SELECT g, 337 + g FROM generate_series(1, 25) g;
            ANALYZE nlg_lookup_pk;
        """)
        star_pre = serial + no_merge + "SET join_collapse_limit = 1; "

        # Genuine semantic singleton positive controls (LIMIT 1 + PK equality)
        # preserve nlg_loc_a_b with BOTH index conditions and 1 dim loop / 3 GETs.
        for label, outer_sql in (
            ("LIMIT 1 singleton", "(SELECT id FROM nlg_lookup ORDER BY id LIMIT 1) z"),
            ("PK equality singleton", "nlg_lookup_pk z"),
        ):
            extra_w = " WHERE z.pk = 1" if "PK" in label else ""
            q_star = f"""
                SELECT count(nlg_loc.c)
                FROM ((SELECT min(score) AS mx FROM dim) s
                      JOIN nlg_loc ON nlg_loc.b = s.mx)
                JOIN {outer_sql} ON nlg_loc.a = z.id{extra_w};
            """
            n0 = len(calls)
            res = sql(db, star_pre + "SET lakehouse.nestloop_guard = on; " + q_star)
            gets = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
            star_on = json.loads(sql(db, star_pre + "SET lakehouse.nestloop_guard = on; "
                                     + ex_an + q_star))[0]["Plan"]
            idx_nodes = [n for n in plan_nodes(star_on)
                         if n["Node Type"] in ("Index Scan", "Index Only Scan")
                         and n.get("Index Name") == "nlg_loc_a_b"]
            assert idx_nodes, (
                "guard must preserve partially-supplied multi-key local index lookup", label, star_on)
            cond = idx_nodes[0].get("Index Cond", "")
            assert "a =" in cond and "b =" in cond and idx_nodes[0]["Actual Rows"] == 1.0, (
                "two-key index scan must apply both index conditions and read 1 row", label, idx_nodes[0])
            assert res == "1" and len(gets) == 3, (label, res, len(gets))

        # Unbounded nlg_lookup without join_collapse_limit=1 still gets nlg_loc_a_b
        # via the non-lakehouse inner path (loc on inner, s on outer -> 3 GETs).
        unbounded_free = """
            SELECT count(nlg_loc.c)
            FROM (SELECT min(score) AS mx FROM dim) s
            JOIN nlg_loc ON nlg_loc.b = s.mx
            JOIN nlg_lookup z ON nlg_loc.a = z.id;
        """
        free_on = json.loads(sql(db, serial + no_merge + "SET lakehouse.nestloop_guard = on; "
                                 + ex_an + unbounded_free))[0]["Plan"]
        assert any(n.get("Index Name") == "nlg_loc_a_b" for n in plan_nodes(free_on)), free_on
        assert node_loops(free_on, "Foreign Scan", "dim") == [1], free_on

        # Stale 1-page statistics negative control: insert 24 rows into the
        # 1-row analyzed nlg_lookup without re-analyzing (reltuples stays 1 on
        # 1 heap page while actual rows = 25).  Must stay at 1 dim loop / 3 GETs.
        sql(db, "INSERT INTO nlg_lookup SELECT generate_series(339, 362);")
        stale_q = """
            SELECT count(nlg_loc.c)
            FROM (dim s JOIN nlg_loc ON nlg_loc.b = s.score)
            JOIN nlg_lookup z ON nlg_loc.a = z.id
            WHERE s.score < 1;
        """
        n0 = len(calls)
        stale_res = sql(db, star_pre + "SET lakehouse.nestloop_guard = on; " + stale_q)
        stale_gets = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
        stale_plan = json.loads(sql(db, star_pre + "SET lakehouse.nestloop_guard = on; "
                                    + ex_an + stale_q))[0]["Plan"]
        assert stale_res == "25", stale_res
        assert node_loops(stale_plan, "Foreign Scan", "dim") == [1] and len(stale_gets) == 3, (
            "stale 1-page reltuples=1 must not rescan dim per outer row", len(stale_gets), stale_plan)

        # Now ANALYZE nlg_lookup (25 rows) and pin two more semantic-proof
        # traps: FETCH FIRST 1 ROW WITH TIES and scalar aggregate + ProjectSet (SRF).
        sql(db, "ANALYZE nlg_lookup;")
        ties_q = stale_q.replace(
            "JOIN nlg_lookup z",
            "JOIN (SELECT id FROM nlg_lookup ORDER BY id / 100 FETCH FIRST 1 ROW WITH TIES) z")
        srf_q = stale_q.replace(
            "JOIN nlg_lookup z",
            "JOIN (SELECT generate_series(338, 362) AS id, max(id) FROM nlg_lookup) z")
        for label, q_trap, msg in (
            ("FETCH FIRST 1 ROW WITH TIES", ties_q,
             "FETCH FIRST 1 ROW WITH TIES must not be treated as a 1-row outer"),
            ("scalar agg with target SRF", srf_q,
             "scalar aggregate with ProjectSet SRF must not be treated as a 1-row outer"),
        ):
            n0 = len(calls)
            res = sql(db, star_pre + "SET lakehouse.nestloop_guard = on; " + q_trap)
            gets = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
            plan = json.loads(sql(db, star_pre + "SET lakehouse.nestloop_guard = on; "
                                  + ex_an + q_trap))[0]["Plan"]
            assert res == "25", (label, res)
            assert node_loops(plan, "Foreign Scan", "dim") == [1] and len(gets) == 3, (
                msg, len(gets), plan)

        # 4aa. Mixed remote+indexed-local joinrel under an underestimated
        #      multi-row outer (PK lookup benefits loc alone, not dim): the
        #      guard must NOT exempt it, keeping dim at 1 loop and 3 Parquet
        #      GETs (vs 25 loops / 75 GETs if exempted).
        sql(db, """
            CREATE TABLE nlg_pk_loc AS
            SELECT i AS id, i % 500 AS score, repeat('z', 200) AS payload
            FROM generate_series(1, 20000) i;
            ALTER TABLE nlg_pk_loc ADD PRIMARY KEY (id);
            ANALYZE nlg_pk_loc;
        """)
        mixed_pk_q = """
            SELECT count(*), sum(d.score)
            FROM (SELECT fa.dim_sk FROM fact_a fa JOIN fact_b fb USING(k1,k2,k3)
                  WHERE fa.k1 <= 25 OFFSET 0) o
            LEFT JOIN (dim d JOIN nlg_pk_loc l ON l.score = d.score)
              ON o.dim_sk = l.id;
        """
        n0 = len(calls)
        mixed_on_res = sql(db, serial + "SET lakehouse.nestloop_guard = on; " + mixed_pk_q)
        mixed_on_gets = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
        mixed_on_plan = json.loads(sql(db, serial + "SET lakehouse.nestloop_guard = on; "
                                       + ex_an + mixed_pk_q))[0]["Plan"]
        assert mixed_on_res == "25|325", mixed_on_res
        assert node_loops(mixed_on_plan, "Foreign Scan", "dim") == [1], (
            "mixed remote+PK-local joinrel must not rescan dim per outer row", mixed_on_plan)
        assert len(mixed_on_gets) == 3, (
            "mixed remote+PK-local joinrel must issue 3 Parquet GETs, not 75", len(mixed_on_gets))

        # 4ab. Unique-key proof must respect equality semantics: (1) a
        #      case-insensitive predicate on a "C"-collated text PRIMARY KEY
        #      matches all 25 distinct keys (index and query collations
        #      disagree on equality), and (2) a strict cross-type
        #      `timestamp = timestamptz` equality maps two local timestamps
        #      onto one instant across a DST spring-forward gap.  Both must
        #      stay guarded at 1 dim loop / 3 Parquet GETs; the ordinary
        #      case-sensitive equality keeps the two-key index lookup (3 GETs).
        sql(db, """
            DO $$
            BEGIN
                CREATE COLLATION nlg_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
            EXCEPTION WHEN feature_not_supported THEN
                NULL;
            END $$;
            CREATE TABLE nlg_lookup_ci (id int, pk text COLLATE "C" PRIMARY KEY);
            INSERT INTO nlg_lookup_ci
            SELECT g + 338, translate(g::bit(5)::text, '01', 'aA') FROM generate_series(0, 24) g;
            ANALYZE nlg_lookup_ci;
        """)
        dst_pre = "SET TIME ZONE 'America/New_York'; "
        sql(db, dst_pre + """
            CREATE TABLE nlg_lookup_dst (pk timestamp PRIMARY KEY, id int);
            INSERT INTO nlg_lookup_dst VALUES ('2024-03-10 02:30', 338), ('2024-03-10 03:30', 339);
            ANALYZE nlg_lookup_dst;
        """)

        def unique_semantics(label, table, predicate, expect, setup_sql=""):
            q = f"""
                SELECT count(nlg_loc.c)
                FROM (dim s JOIN nlg_loc ON nlg_loc.b = s.score)
                JOIN {table} z ON nlg_loc.a = z.id
                WHERE s.score < 1 AND {predicate};
            """
            pre = serial + no_merge + "SET join_collapse_limit = 1; " + setup_sql
            n0 = len(calls)
            res = sql(db, pre + "SET lakehouse.nestloop_guard = on; " + q)
            gets = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
            plan = json.loads(sql(db, pre + "SET lakehouse.nestloop_guard = on; " + ex_an + q))[0]["Plan"]
            assert res == expect, (label, res)
            assert node_loops(plan, "Foreign Scan", "dim") == [1], (
                f"{label}: unique-key proof must not exempt a multi-match equality", len(gets), plan)
            assert len(gets) == 3, (label, len(gets))

        if sql(db, "SELECT to_regcollation('nlg_ci') IS NOT NULL") == "t":
            unique_semantics("case-insensitive PK equality (collation disagreement)",
                             "nlg_lookup_ci", "z.pk = 'aaaaa' COLLATE nlg_ci", "25")
            unique_semantics("reversed case-insensitive PK equality",
                             "nlg_lookup_ci", "'aaaaa' COLLATE nlg_ci = z.pk", "25")
        unique_semantics("cross-type timestamp = timestamptz across DST gap",
                         "nlg_lookup_dst", "z.pk = timestamptz '2024-03-10 07:30+00'", "2",
                         setup_sql=dst_pre)
        # Positive controls: case-sensitive equality matches exactly one key
        # and keeps the two-key nlg_loc_a_b index lookup with 3 GETs.
        q_cs = """
            SELECT count(nlg_loc.c)
            FROM (dim s JOIN nlg_loc ON nlg_loc.b = s.score)
            JOIN nlg_lookup_ci z ON nlg_loc.a = z.id
            WHERE s.score < 1 AND z.pk = 'aaaaa';
        """
        pre_cs = serial + no_merge + "SET join_collapse_limit = 1; "
        n0 = len(calls)
        res_cs = sql(db, pre_cs + "SET lakehouse.nestloop_guard = on; " + q_cs)
        gets_cs = [p for (m, p) in calls[n0:] if m == "GET" and p.endswith(".parquet")]
        plan_cs = json.loads(sql(db, pre_cs + "SET lakehouse.nestloop_guard = on; " + ex_an + q_cs))[0]["Plan"]
        idx_cs = [n for n in plan_nodes(plan_cs)
                  if n["Node Type"] in ("Index Scan", "Index Only Scan")
                  and n.get("Index Name") == "nlg_loc_a_b"]
        assert res_cs == "1" and len(gets_cs) == 3 and idx_cs and \
            "a =" in idx_cs[0].get("Index Cond", "") and "b =" in idx_cs[0].get("Index Cond", ""), (
            "case-sensitive PK equality must keep the two-key index lookup", res_cs, len(gets_cs), plan_cs)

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

                # A join of many local grouped subqueries must not walk
                # expressions at all: no lakehouse input, so no volatility
                # scan is needed.  The guard reports each scan at DEBUG2.
                sql(noext, "CREATE TABLE local_h AS SELECT g AS id, g AS v "
                           "FROM generate_series(1, 1000) g; ANALYZE local_h;")
                expr = "+".join(f"sum(v+{i})" for i in range(24))
                inputs = [f"(SELECT id, {expr} AS m FROM local_h GROUP BY id OFFSET 0) t{i}"
                          for i in range(8)]
                many = ("SELECT " + "+".join(f"t{i}.m" for i in range(8))
                        + " FROM " + inputs[0]
                        + "".join(" JOIN " + q + " USING(id)" for q in inputs[1:]))
                plans = {}
                for mode in ("off", "on"):
                    trace = psql_err(noext, "SET client_min_messages = debug2; "
                                    "SET lakehouse.nestloop_guard = %s; " % mode
                                    + "EXPLAIN (COSTS OFF) " + many)
                    scans = trace.count("nestloop_guard: volatility scan")
                    assert scans == 0, ("a join without a lakehouse input must not walk expressions", mode, scans, trace[-400:])
                    plans[mode] = sql(noext, "SET lakehouse.nestloop_guard = %s; " % mode
                                      + "EXPLAIN (COSTS OFF) " + many)
                assert plans["on"] == plans["off"], "local join plans must not depend on the guard"
            finally:
                sql("postgres", f"DROP DATABASE IF EXISTS {noext} WITH (FORCE)")

        # 6. Lateral references on the foreign face (fork and stock): the
        # path is parameterized by them, and a restriction on an arm's bare
        # lateral column (`t.k = 1000000`: no outer join nulls it, so it
        # lands in dim's own restrictions) stays a filter. t.k has dim.score's
        # attribute number and type; read as score = 1000000 it would prune
        # dim's only file. The heap copy is the reference.
        sql(db, "CREATE TABLE dim_h AS SELECT * FROM dim; "
                "CREATE TABLE nlg_lat (k bigint, x int); "
                "INSERT INTO nlg_lat VALUES (1000000, 1), (7, 2)")
        lateral_q = ("SELECT t.x, count(*) FROM nlg_lat t CROSS JOIN LATERAL "
                     "(SELECT d.label, t.k AS kk FROM {0} d "
                     "UNION ALL SELECT h.label, h.score FROM dim_h h) u "
                     "WHERE u.kk = 1000000 GROUP BY 1 ORDER BY 1")
        lateral_want = sql(db, lateral_q.format("dim_h"))
        lateral_got = sql(db, load + lateral_q.format("dim"))
        assert lateral_got == lateral_want and lateral_want.startswith("1|500"), (
            "lateral foreign arm", lateral_got, lateral_want)
        # COALESCE is not strict: core evaluates it at the scan, which must
        # then be parameterized by t (a strict sum would be computed above
        # the join and test nothing).
        corr_q = ("SELECT t.x, count(*), sum(s.v) FROM nlg_lat t LEFT JOIN LATERAL "
                  "(SELECT COALESCE(d.score + t.x, -1) AS v FROM {0} d WHERE d.score < 10) s ON true "
                  "GROUP BY 1 ORDER BY 1")
        assert sql(db, load + corr_q.format("dim")) == sql(db, corr_q.format("dim_h")), \
            "LEFT JOIN LATERAL over the foreign table"
        # The leg tests the parameterization only while the scan itself
        # evaluates the expression: pin that.
        corr_plan = sql(db, load + "EXPLAIN (VERBOSE, COSTS OFF) " + corr_q.format("dim"))
        scan = corr_plan[corr_plan.index("Foreign Scan on public.dim"):]
        output = scan.splitlines()[1]
        assert "Output:" in output and "COALESCE(" in output and "t.x" in output, corr_plan

        print(json.dumps({
            "case": "fdw-nestloop-guard",
            "stock": stock,
            "eq_on_parquet_gets": len(gets_on),
            "sub_off_parquet_gets": len(gets_sub_off),
            "sub_on_parquet_gets": len(gets_sub_on),
            "managed_checked": managed_checked,
            "lateral_rows": lateral_want.split("\n"),
        }), flush=True)


if __name__ == "__main__":
    db = f"nlg_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
