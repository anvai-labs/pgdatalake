"""Correlated-aggregate pullup: q1 (CTE family) and v2 (bare-foreign-table
family) must both plan as grouped-subquery joins, not per-row SubPlans.

q1 shape: multiply-referenced CTE with correlated avg-subplan. v2 shape:
the same over a bare foreign table (q6 family: item is a foreign table).
Both rewrites: grouped subquery + inner join on the correlation keys;
fail-safe declines keep the SubPlan.
"""

import importlib
import json
import os
from uuid import uuid4

from publication_fixture import sql

trino = importlib.import_module("bound-publication-restart").trino

# CI defaults (compose lakekeeper + seaweed); a profile can override —
# the user mapping must carry credentials the S3 endpoint accepts.
CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")


def main():
    if not __debug__:
        raise RuntimeError("the pullup fixture requires Python assertions")
    ns = "aggp_" + uuid4().hex[:12]
    name = "aggp_" + uuid4().hex[:8]
    table = f"iceberg.{ns}.events"
    item_table = f"iceberg.{ns}.item"
    sales_table = f"iceberg.{ns}.sales"
    trino(f"CREATE SCHEMA iceberg.{ns}")
    trino(f"CREATE TABLE {table} (id bigint, grp varchar, amt double) "
          "WITH (format_version = 2)")
    trino(f"INSERT INTO {table} VALUES (1, 'A', 10.0), (2, 'A', 20.0), "
          "(3, 'B', 30.0), (4, 'B', 40.0), (5, NULL, 50.0)")
    trino(f"CREATE TABLE {item_table} (i_item_sk bigint, i_current_price double, i_category varchar) "
          "WITH (format_version = 2)")
    trino(f"INSERT INTO {item_table} "
          "SELECT x, CAST(10.0 AS double), 'cat' || CAST(x % 2 AS varchar) "
          "FROM UNNEST(sequence(1, 100)) u(x)")
    trino(f"CREATE TABLE {sales_table} (id bigint, item_id bigint, grp varchar, "
          "amt decimal(9, 2)) WITH (format_version = 2)")
    trino(f"INSERT INTO {sales_table} VALUES "
          "(10, 1, 'A', 10.00), (11, 1, 'B', 30.00), (11, 1, 'B', 30.00), "
          "(12, 1, 'X', 900.00), (13, 2, 'A', NULL), (14, NULL, 'B', 99.00), (15, 4, 'B', 500.00)")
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
                CREATE FOREIGN TABLE events (id bigint, grp varchar, amt double precision) SERVER s
                    OPTIONS (table '{ns}.events');
                CREATE FOREIGN TABLE item (i_item_sk bigint, i_current_price double precision, i_category varchar) SERVER s
                    OPTIONS (table '{ns}.item');
                CREATE FOREIGN TABLE sales (id bigint, item_id bigint, grp varchar, amt numeric(9, 2))
                    SERVER s OPTIONS (table '{ns}.sales');
            """)

            def check_rows(query, want):
                got = [x.split("|") for x in sql(name, query).split("\n") if x]
                got = sorted((int(i), float(v)) for i, v in got)
                assert got == want, (got, want)

            def check_plan(query, expect_subplan):
                plan = sql(name, "EXPLAIN (COSTS OFF) " + query)
                if expect_subplan:
                    assert "SubPlan" in plan, plan
                else:
                    assert "SubPlan" not in plan, plan
                    assert "agg_pullup" in plan, plan

            # ---- q1 (CTE family): rewrite path ----
            q1_shape = """
                WITH ctr AS (SELECT id, grp, sum(amt) AS t
                             FROM events GROUP BY id, grp)
                SELECT c1.id, c1.t FROM ctr c1
                WHERE c1.t > (SELECT avg(t) * 1.2 FROM ctr c2
                              WHERE c1.grp = c2.grp)
            """
            check_rows(q1_shape, [(2, 20.0)])
            check_plan(q1_shape, expect_subplan=False)

            # multi-conjunct equality: rewritten, empty oracle
            q1_multi = """
                WITH ctr AS (SELECT id, grp, sum(amt) AS t
                             FROM events GROUP BY id, grp)
                SELECT c1.id, c1.t FROM ctr c1
                WHERE c1.t > (SELECT avg(t) * 1.2 FROM ctr c2
                              WHERE c1.grp = c2.grp
                                AND c1.id = c2.id)
            """
            got = [x for x in sql(name, q1_multi).split("\n") if x]
            assert got == [], got
            check_plan(q1_multi, expect_subplan=False)

            # ---- q1 declines (fail-safe controls) ----
            q1_volatile = """
                WITH ctr AS (SELECT id, grp, sum(amt) AS t
                             FROM events GROUP BY id, grp)
                SELECT c1.id, c1.t FROM ctr c1
                WHERE c1.t > (SELECT avg(t) * 1.2 + random() * 0 FROM ctr c2
                              WHERE c1.grp = c2.grp)
            """
            q1_ineq = """
                WITH ctr AS (SELECT id, grp, sum(amt) AS t
                             FROM events GROUP BY id, grp)
                SELECT c1.id, c1.t FROM ctr c1
                WHERE c1.t > (SELECT avg(t) * 1.2 FROM ctr c2
                              WHERE c1.grp < c2.grp)
            """
            q1_or = """
                WITH ctr AS (SELECT id, grp, sum(amt) AS t
                             FROM events GROUP BY id, grp)
                SELECT c1.id, c1.t FROM ctr c1
                WHERE c1.id = 999 OR c1.t > (SELECT avg(t) * 1.2 FROM ctr c2
                                             WHERE c1.grp = c2.grp)
            """
            q1_corrtlist = """
                WITH ctr AS (SELECT id, grp, sum(amt) AS t
                             FROM events GROUP BY id, grp)
                SELECT c1.id, c1.t FROM ctr c1
                WHERE c1.t > (SELECT avg(t) * c1.id FROM ctr c2
                              WHERE c1.grp = c2.grp)
            """
            sql(name, q1_or)

            # operator gate: lakehouse.agg_pullup=off restores the SubPlan
            # for the rewriteable shape (escape hatch + A/B attribution,
            # spec 19 §6.5); the SET must ride with the EXPLAIN — sql()
            # opens a fresh session per call
            off_plan = sql(name, "SET lakehouse.agg_pullup = off; "
                                 "EXPLAIN (COSTS OFF) " + q1_shape)
            assert "SubPlan" in off_plan, off_plan
            on_plan = sql(name, "SET lakehouse.agg_pullup = on; "
                                "EXPLAIN (COSTS OFF) " + q1_shape)
            assert "SubPlan" not in on_plan and "agg_pullup" in on_plan, on_plan

            check_plan(q1_volatile, expect_subplan=True)
            check_plan(q1_ineq, expect_subplan=True)
            check_plan(q1_or, expect_subplan=True)
            check_plan(q1_corrtlist, expect_subplan=True)

            # ---- v2 (foreign-table family, q6 shape): pullup fires ----
            v2_q6 = """
                SELECT i.i_item_sk, i.i_current_price FROM item i
                WHERE i.i_current_price > 1.2 * (SELECT avg(j.i_current_price)
                                                 FROM item j
                                                 WHERE j.i_category = i.i_category)
            """
            r = sql(name, "EXPLAIN (COSTS OFF) " + v2_q6)
            assert "SubPlan" not in r and "agg_pullup" in r, r

            # rewritten vs grouped-oracle identical
            got = sql(name, "SELECT count(*), sum(i.i_item_sk) FROM item i "
                            "WHERE i.i_current_price > (SELECT "
                            "avg(j.i_current_price) FROM item j WHERE "
                            "j.i_category = i.i_category)").strip()
            oracle = sql(name, "SELECT count(*), sum(sk) FROM (SELECT "
                               "i.i_item_sk sk FROM item i JOIN (SELECT "
                               "i_category cat, avg(i_current_price) thr "
                               "FROM item GROUP BY i_category) a ON "
                               "i.i_category = a.cat WHERE i.i_current_price "
                               "> a.thr) x").strip()
            assert got == oracle, (got, oracle)

            # multi-conjunct AND path: rewritten, matches stock result
            r = sql(name, "EXPLAIN (COSTS OFF) SELECT count(*) FROM item i "
                          "WHERE i.i_item_sk > 0 AND i.i_current_price > "
                          "(SELECT avg(j.i_current_price) FROM item j WHERE "
                          "j.i_category = i.i_category)")
            assert "agg_pullup" in r, r

            # foreign inequality correlation declines
            r = sql(name, "EXPLAIN (COSTS OFF) SELECT i.i_item_sk FROM item i "
                          "WHERE i.i_current_price > (SELECT "
                          "avg(j.i_current_price) FROM item j WHERE "
                          "j.i_category < i.i_category)")
            assert "SubPlan" in r, r

            # The outer join key has no matching events. A missing group is
            # equivalent to an empty scalar aggregate only when it yields NULL.
            unmatched = """
                SELECT count(*) FROM item i
                WHERE i.i_item_sk > (SELECT %s FROM events e
                                     WHERE e.grp = i.i_category)
            """
            for aggregate in ("count(*)", "coalesce(avg(e.id), 0)::bigint"):
                query = unmatched % aggregate
                baseline = sql(name, "SET lakehouse.agg_pullup = off; " + query)
                actual = sql(name, query)
                assert actual == baseline == "100", (aggregate, actual, baseline)
                check_plan(query, expect_subplan=True)

            # q35: both date matches for A contribute to AVG. Duplicate sales
            # remain duplicates, NULL amounts and absent groups reject the row.
            q35 = """
                SELECT s.id
                FROM sales s, item i, events od
                WHERE s.item_id = i.i_item_sk
                  AND s.grp = od.grp
                  AND od.id BETWEEN 1 AND 3
                  AND s.amt > (SELECT 1.3 * avg(j.amt)
                               FROM sales j, events d
                               WHERE j.item_id = i.i_item_sk
                                 AND j.grp = d.grp
                                 AND j.id <> 15
                                 AND d.id BETWEEN 1 AND 3)
                ORDER BY s.id
            """
            check_plan(q35, expect_subplan=False)
            baseline = sql(name, "SET lakehouse.agg_pullup = off; " + q35)
            assert sql(name, q35) == baseline == "11\n11"

            check_plan(q35.replace("1.3 * avg(j.amt)", "count(j.amt)"),
                       expect_subplan=True)
            check_plan(q35.replace("AND d.id BETWEEN 1 AND 3",
                                   "AND d.id BETWEEN i.i_item_sk AND 3"),
                       expect_subplan=True)
            check_plan(q35.replace("AND d.id BETWEEN 1 AND 3",
                                   "AND d.id BETWEEN 1 AND 3 AND random() < 1"),
                       expect_subplan=True)
            sql(name, "CREATE SEQUENCE audit_seq")
            check_plan(q35.replace("WHERE s.item_id", "WHERE nextval('audit_seq') <> 0 AND s.item_id"),
                       expect_subplan=True)

            print(json.dumps({"case": "agg-pullup",
                              "v2_pullup": True,
                              "q35_bag": [11, 11],
                              "decline_controls": 11}), flush=True)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS {sales_table}; DROP TABLE IF EXISTS {item_table}; "
              f"DROP TABLE IF EXISTS {table}; "
              f"DROP SCHEMA iceberg.{ns}")


if __name__ == "__main__":
    main()
