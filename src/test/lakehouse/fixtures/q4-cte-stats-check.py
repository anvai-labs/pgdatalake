"""CTE-output statistics synthesis: q4-family reference estimates.

A CTE referenced >= 2 times, self-joined with per-reference equality
quals on discriminator columns, receives higher scan estimates when
the cte-stats hook synthesizes n_distinct from the reference literals.
Report the planner's actual join choices for both settings.
"""

import importlib
import json
import os
from uuid import uuid4

from publication_fixture import sql

trino = importlib.import_module("bound-publication-restart").trino

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")


def explain(db, query, hook, extra=""):
    raw = sql(db, f"{extra} SET lakehouse.cte_stats_hook = {hook}; EXPLAIN (FORMAT JSON) {query}")
    root = json.loads(raw)[0]["Plan"]
    pending = [(root, False)]
    cte_scan_rows = []
    joins = []
    max_join_rows = 0
    nl_over_cte = False
    while pending:
        node, in_subplan = pending.pop()
        subplan = in_subplan or node.get("Parent Relationship") in ("SubPlan", "InitPlan")
        node_type = node["Node Type"]
        if not subplan and node_type == "CTE Scan":
            cte_scan_rows.append(node["Plan Rows"])
        if "Join Type" in node:
            if not subplan:
                joins.append(node_type)
                max_join_rows = max(max_join_rows, node["Plan Rows"])
            if node_type == "Nested Loop":
                sub = list(node.get("Plans", []))
                while sub:
                    sn = sub.pop()
                    if sn["Node Type"] == "CTE Scan":
                        nl_over_cte = True
                    sub.extend(sn.get("Plans", []))
        pending.extend((ch, subplan) for ch in reversed(node.get("Plans", [])))
    return {
        "cte_scan_rows": cte_scan_rows,
        "join_nodes": joins,
        "max_join_rows": max_join_rows,
        "root_rows": root["Plan Rows"],
        "nl_over_cte": nl_over_cte,
    }


def main():
    if not __debug__:
        raise RuntimeError("the cte-stats fixture requires Python assertions")
    ns = "q4c_" + uuid4().hex[:12]
    name = "q4c_" + uuid4().hex[:8]
    table = f"iceberg.{ns}.pivot"
    trino(f"CREATE SCHEMA iceberg.{ns}")
    trino(f"CREATE TABLE {table} (cust bigint, sale_type varchar, "
          "yr bigint, total double) WITH (format_version = 2)")
    trino(f"INSERT INTO {table} SELECT c, ch, y, c * 10 + y "
          "FROM (VALUES 1, 2, 3, 4, 5, 6, 7, 8, 9, 10) t(c) "
          "CROSS JOIN (VALUES 's', 'c', 'w') t2(ch) "
          "CROSS JOIN (VALUES 1998, 1999, 2000, 2001, 2002) t3(y)")
    try:
        sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 "
                        f"ENCODING 'UTF8' LOCALE 'C'")
        try:
            sql(name, f"""
                CREATE EXTENSION lakehouse;
                CREATE FOREIGN DATA WRAPPER lh HANDLER lakehouse.lakehouse_fdw_handler;
                CREATE SERVER s FOREIGN DATA WRAPPER lh OPTIONS
                    (endpoint '{CATALOG}', warehouse 'smoke', s3_endpoint '{S3}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER s OPTIONS
                    (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                CREATE FOREIGN TABLE pivot (cust bigint, sale_type varchar,
                    yr bigint, total double precision) SERVER s
                    OPTIONS (table '{ns}.pivot');
            """)

            # the q4 family shape: a multiply-referenced CTE with
            # per-reference discriminator equality quals
            q = """
                WITH year_total AS (
                    SELECT cust AS customer_id, sale_type, yr, total
                    FROM pivot)
                SELECT count(*) FROM year_total t_s_firstyear,
                    year_total t_c_secyear
                  WHERE t_s_firstyear.customer_id =
                        t_c_secyear.customer_id
                    AND t_s_firstyear.sale_type = 's'
                    AND t_c_secyear.sale_type = 'c'
            """
            res = sql(name, "SET lakehouse.cte_stats_hook = on; " + q)

            # The hook uses the two discriminator literals to estimate
            # selectivity at 1/2. The resulting row estimates depend on
            # the planner's estimate of the CTE input. Report the join
            # choice as well so a Nested Loop and a Hash Join are distinct.
            on = explain(name, q, "on")
            assert len(on["cte_scan_rows"]) == 2 and all(r >= 25 for r in on["cte_scan_rows"]), on

            # Without the hook each equality uses DEFAULT_EQ_SEL (0.005).
            off = explain(name, q, "off")
            assert len(off["cte_scan_rows"]) == 2 and all(r <= 5 for r in off["cte_scan_rows"]), off

            # exact answer: 10 customers, 5 's' rows and 5 'c' rows each
            # (yr unrestricted) -> 25 join pairs per customer = 250
            assert res.strip() == "250", res
            assert sql(name, "SET lakehouse.cte_stats_hook = off; " + q) == res

            # Gap 4a (B5-B) Tier 1: analyzed UNION ALL grouped CTE (q4 shape,
            # multi-column GROUP BY with text join key c_customer_id).  Stock
            # selfuncs.c:6099 punts on flattened UNION ALL (rte->inh = true)
            # and falls back to DEFAULT_NUM_DISTINCT = 200, exploding a 6-way
            # self-join over 5,000 customers to > 1e10 estimated rows even
            # after q4_pivot folds discriminator quals.  Tier 1 reads base
            # pg_statistic stadistinct (5,000) past rte->inh.
            sql(name, """
                CREATE TABLE cust_t1 AS
                    SELECT g AS c_sk,
                           'C' || lpad(g::text, 5, '0') AS c_id,
                           CASE WHEN g % 2 = 0 THEN 'Y' ELSE 'N' END AS c_flag
                    FROM generate_series(1, 5000) g;
                CREATE TABLE sales_s_t1 AS
                    SELECT g AS sk, y AS yr, (g + y)::numeric(10,2) AS amt
                    FROM generate_series(1, 5000) g
                    CROSS JOIN (VALUES (1999), (2000)) v(y);
                CREATE TABLE sales_c_t1 AS SELECT * FROM sales_s_t1;
                CREATE TABLE sales_w_t1 AS SELECT * FROM sales_s_t1;
                ANALYZE cust_t1; ANALYZE sales_s_t1; ANALYZE sales_c_t1; ANALYZE sales_w_t1;
            """)
            q4_t1 = """
                WITH year_total AS (
                    SELECT c_id AS customer_id, c_flag, yr AS dyear,
                           sum(amt) AS year_total, 's'::text AS sale_type
                    FROM cust_t1 JOIN sales_s_t1 ON c_sk = sk
                    GROUP BY c_id, c_flag, yr
                    UNION ALL
                    SELECT c_id AS customer_id, c_flag, yr AS dyear,
                           sum(amt) AS year_total, 'c'::text AS sale_type
                    FROM cust_t1 JOIN sales_c_t1 ON c_sk = sk
                    GROUP BY c_id, c_flag, yr
                    UNION ALL
                    SELECT c_id AS customer_id, c_flag, yr AS dyear,
                           sum(amt) AS year_total, 'w'::text AS sale_type
                    FROM cust_t1 JOIN sales_w_t1 ON c_sk = sk
                    GROUP BY c_id, c_flag, yr
                )
                SELECT t_s_secyear.customer_id, t_s_secyear.c_flag
                FROM year_total t_s_firstyear, year_total t_s_secyear,
                     year_total t_c_firstyear, year_total t_c_secyear,
                     year_total t_w_firstyear, year_total t_w_secyear
                WHERE t_s_secyear.customer_id = t_s_firstyear.customer_id
                  AND t_s_firstyear.customer_id = t_c_secyear.customer_id
                  AND t_s_firstyear.customer_id = t_c_firstyear.customer_id
                  AND t_s_firstyear.customer_id = t_w_firstyear.customer_id
                  AND t_s_firstyear.customer_id = t_w_secyear.customer_id
                  AND t_s_firstyear.sale_type = 's' AND t_c_firstyear.sale_type = 'c'
                  AND t_w_firstyear.sale_type = 'w' AND t_s_secyear.sale_type = 's'
                  AND t_c_secyear.sale_type = 'c' AND t_w_secyear.sale_type = 'w'
                  AND t_s_firstyear.dyear = 1999 AND t_s_secyear.dyear = 2000
                  AND t_c_firstyear.dyear = 1999 AND t_c_secyear.dyear = 2000
                  AND t_w_firstyear.dyear = 1999 AND t_w_secyear.dyear = 2000
                  AND t_s_firstyear.year_total > 0 AND t_c_firstyear.year_total > 0
                  AND t_w_firstyear.year_total > 0
                  AND CASE WHEN t_c_firstyear.year_total > 0
                           THEN t_c_secyear.year_total / t_c_firstyear.year_total ELSE NULL END
                      >= CASE WHEN t_s_firstyear.year_total > 0
                              THEN t_s_secyear.year_total / t_s_firstyear.year_total ELSE NULL END
                  AND CASE WHEN t_c_firstyear.year_total > 0
                           THEN t_c_secyear.year_total / t_c_firstyear.year_total ELSE NULL END
                      >= CASE WHEN t_w_firstyear.year_total > 0
                              THEN t_w_secyear.year_total / t_w_firstyear.year_total ELSE NULL END
                ORDER BY t_s_secyear.customer_id
                LIMIT 100
            """
            t1_plans = {}
            for pivot_mode in ("on", "off"):
                extra = f"SET lakehouse.q4_pivot = {pivot_mode}; "
                p_off = explain(name, q4_t1, "off", extra)
                p_on = explain(name, q4_t1, "on", extra)
                if pivot_mode == "on":
                    # The any_value() branch merge (B5-A1) bounds the row
                    # estimates, but ndv=200 on the merged CTE's join key still
                    # selects Nested Loops over CTE Scans with the hook off;
                    # Tier 1 restores the group-key NDV and Hash Joins.
                    assert p_off["nl_over_cte"], (
                        "expected Nested Loop over merged CTE with hook off", pivot_mode, p_off)
                else:
                    assert p_off["nl_over_cte"] and max(p_off["cte_scan_rows"]) <= 10, (
                        "expected DEFAULT_EQ_SEL underestimate with hook off", pivot_mode, p_off)
                assert p_on["max_join_rows"] < 1e6, ("Tier 1 must eliminate ndv=200 explosion", pivot_mode, p_on)
                assert not p_on["nl_over_cte"], ("no Nested Loop over CTE Scan with hook on", pivot_mode, p_on)
                r_on = sql(name, extra + "SET lakehouse.cte_stats_hook = on; " + q4_t1)
                r_off = sql(name, extra + "SET enable_nestloop = off; SET lakehouse.cte_stats_hook = off; " + q4_t1)
                assert r_on == r_off and len(r_on.splitlines()) == 100, (pivot_mode, len(r_on.splitlines()))
                t1_plans[pivot_mode] = {"on": p_on, "off": p_off}

            # Negative guard: low-cardinality group key (c_flag, 2 values) must
            # keep its known base stadistinct (2), never inflated to 5,000.
            low_card_q = """
                WITH yt AS MATERIALIZED (
                    SELECT c_id, c_flag, sum(amt) AS tot
                    FROM cust_t1 JOIN sales_s_t1 ON c_sk = sk GROUP BY c_id, c_flag
                    UNION ALL
                    SELECT c_id, c_flag, sum(amt) AS tot
                    FROM cust_t1 JOIN sales_c_t1 ON c_sk = sk GROUP BY c_id, c_flag
                )
                SELECT c_flag, count(*) FROM yt GROUP BY c_flag
            """
            low_card_on = explain(name, low_card_q, "on")
            assert low_card_on["root_rows"] <= 10, ("low-cardinality group key must not inflate", low_card_on)

            # Gap 4a (B5-B) Tier 2: un-analyzed Iceberg foreign tables under
            # dynamic stats (sf10_fresh shape).  text column c_id has unknown
            # stadistinct = 0; Tier 2 synthesizes cte_tuples / nbranches
            # (capped by max_base_tuples when any branch resolves a base rel)
            # for recorded CTE equi-join keys ONLY.
            cust_tbl = f"iceberg.{ns}.cust_fresh"
            sales_tbl = f"iceberg.{ns}.sales_fresh"
            trino(f"CREATE TABLE {cust_tbl} (c_sk bigint, c_id varchar, c_flag varchar) WITH (format_version = 2)")
            trino(f"CREATE TABLE {sales_tbl} (sk bigint, yr bigint, amt double) WITH (format_version = 2)")
            trino(f"""
                INSERT INTO {cust_tbl}
                SELECT (a - 1) * 50 + b,
                       'C' || lpad(cast((a - 1) * 50 + b as varchar), 5, '0'),
                       CASE WHEN b % 2 = 0 THEN 'Y' ELSE 'N' END
                FROM unnest(sequence(1, 100)) t1(a)
                CROSS JOIN unnest(sequence(1, 50)) t2(b)
            """)
            trino(f"""
                INSERT INTO {sales_tbl}
                SELECT (a - 1) * 50 + b, y, cast((a - 1) * 50 + b + y as double)
                FROM unnest(sequence(1, 100)) t1(a)
                CROSS JOIN unnest(sequence(1, 50)) t2(b)
                CROSS JOIN (VALUES (1999), (2000)) v(y)
            """)
            sql(name, f"""
                CREATE FOREIGN TABLE cust_fresh (c_sk bigint, c_id varchar, c_flag varchar)
                    SERVER s OPTIONS (table '{ns}.cust_fresh');
                CREATE FOREIGN TABLE sales_fresh (sk bigint, yr bigint, amt double precision)
                    SERVER s OPTIONS (table '{ns}.sales_fresh');
            """)
            q4_t2 = q4_t1.replace("cust_t1", "cust_fresh") \
                         .replace("sales_s_t1", "sales_fresh") \
                         .replace("sales_c_t1", "sales_fresh") \
                         .replace("sales_w_t1", "sales_fresh")
            t2_plans = {}
            for pivot_mode in ("on", "off"):
                extra = f"SET lakehouse.stats_source = dynamic; SET lakehouse.q4_pivot = {pivot_mode}; "
                p_off = explain(name, q4_t2, "off", extra)
                p_on = explain(name, q4_t2, "on", extra)
                if pivot_mode == "on":
                    # With the any_value() branch merge the fresh-FDW q4 is
                    # Nested-Loop-free even with the hook off (the merge
                    # bounds the row estimates); the hook keeps it bounded.
                    assert not p_off["nl_over_cte"] and p_off["max_join_rows"] < 1e6, (
                        "merged fresh-FDW CTE must not plan Nested Loops with hook off",
                        pivot_mode, p_off)
                    assert p_on["max_join_rows"] < 5_000 and not p_on["nl_over_cte"], (
                        "hook on must keep the merged fresh-FDW CTE Nested-Loop-free", pivot_mode, p_on)
                else:
                    assert p_off["nl_over_cte"] and max(p_off["cte_scan_rows"]) <= 10, (
                        "expected DEFAULT_EQ_SEL underestimate on fresh FDW", pivot_mode, p_off)
                    assert min(p_on["cte_scan_rows"]) >= 50 and p_on["max_join_rows"] < 5_000, (
                        "literal + Tier 2 NDV must keep fresh FDW estimates realistic", pivot_mode, p_on)
                r_on = sql(name, extra + "SET lakehouse.cte_stats_hook = on; " + q4_t2)
                r_off = sql(name, extra + "SET enable_nestloop = off; SET lakehouse.cte_stats_hook = off; " + q4_t2)
                assert r_on == r_off and len(r_on.splitlines()) == 100, (pivot_mode, len(r_on.splitlines()))
                t2_plans[pivot_mode] = {"on": p_on, "off": p_off}

            # Negative guard on Tier 2: non-join un-analyzed text column c_flag
            # must NOT trigger Tier 2 (stays at core default 200, not 5,000).
            non_join_t2 = """
                WITH yt AS MATERIALIZED (
                    SELECT c_id, c_flag, sum(amt) AS tot
                    FROM cust_fresh JOIN sales_fresh ON c_sk = sk GROUP BY c_id, c_flag
                    UNION ALL
                    SELECT c_id, c_flag, sum(amt) AS tot
                    FROM cust_fresh JOIN sales_fresh ON c_sk = sk GROUP BY c_id, c_flag
                )
                SELECT c_flag, count(*) FROM yt GROUP BY c_flag
            """
            non_join_on = explain(name, non_join_t2, "on", "SET lakehouse.stats_source = dynamic; ")
            assert non_join_on["root_rows"] <= 250, ("non-join text column must decline Tier 2", non_join_on)

            # Error-safe cleanup guard (PG_FINALLY): inside ONE backend session,
            # push a CTE stats frame and abort standard_planner with a planning-
            # time division-by-zero (eval_const_expressions), catch it in a
            # subtransaction, and verify the next EXPLAIN in the SAME session
            # plans cleanly with no dangling or leaked CTE stats frame.
            after_err_raw = sql(name, f"""
                SET lakehouse.cte_stats_hook = on;
                DO $$
                BEGIN
                    BEGIN
                        EXECUTE $q$
                            EXPLAIN
                            WITH year_total AS (
                                SELECT c_id AS customer_id, yr AS dyear,
                                       sum(amt) AS year_total, 's'::text AS sale_type
                                FROM cust_t1 JOIN sales_s_t1 ON c_sk = sk
                                GROUP BY c_id, yr
                            )
                            SELECT 1 / 0 FROM year_total a, year_total b
                            WHERE a.customer_id = b.customer_id
                              AND a.sale_type = 's' AND b.sale_type = 'c'
                        $q$;
                    EXCEPTION WHEN division_by_zero THEN
                        NULL;
                    END;
                END $$;
                EXPLAIN (FORMAT JSON) {q}
            """)
            after_err_plan = json.loads(after_err_raw)[0]["Plan"]
            after_err_rows = []
            stack = [after_err_plan]
            while stack:
                n = stack.pop()
                if n["Node Type"] == "CTE Scan":
                    after_err_rows.append(n["Plan Rows"])
                stack.extend(n.get("Plans", []))
            assert len(after_err_rows) == 2 and all(r >= 25 for r in after_err_rows), after_err_rows

            print(json.dumps({"case": "q4-cte-stats", "hook_on": on, "hook_off": off,
                              "result": int(res), "tier1_analyzed": t1_plans,
                              "tier2_fresh_fdw": t2_plans,
                              "low_card_rows": low_card_on["root_rows"],
                              "non_join_t2_rows": non_join_on["root_rows"],
                              "pg_finally_cleanup": True}), flush=True)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS iceberg.{ns}.cust_fresh; "
              f"DROP TABLE IF EXISTS iceberg.{ns}.sales_fresh; "
              f"DROP TABLE IF EXISTS {table}; DROP SCHEMA iceberg.{ns}")


if __name__ == "__main__":
    main()
