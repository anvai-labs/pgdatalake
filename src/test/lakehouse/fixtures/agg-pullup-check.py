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

# The plans pinned here were designed on the recorded source's estimates, so
# they run on it (`sql` below). Under the default source (module 06d) the
# planner shapes the rewritten join on the metadata's rows; the rewrite is
# checked there too, by what it removes, through `sql_default`.
from publication_fixture import sql as sql_default, sql_recorded as sql
from scan_helper_checks import managed_tables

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
    floats_table = f"iceberg.{ns}.floats"
    trino(f"CREATE SCHEMA iceberg.{ns}")
    trino(f"CREATE TABLE {table} (id bigint, grp varchar, amt decimal(9, 2), d_day date) "
          "WITH (format_version = 2)")
    trino(f"INSERT INTO {table} VALUES "
          "(1, 'A', 10.0, DATE '2001-03-09'), (2, 'A', 20.0, DATE '2001-03-10'), "
          "(3, 'B', 30.0, DATE '2001-03-11'), (4, 'B', 40.0, DATE '2001-03-12'), "
          "(5, NULL, 50.0, DATE '2001-03-13')")
    trino(f"CREATE TABLE {item_table} (i_item_sk bigint, i_current_price decimal(9, 2), "
          "i_category varchar) WITH (format_version = 2)")
    trino(f"INSERT INTO {item_table} "
          "SELECT x, CAST(10.0 AS decimal(9, 2)), 'cat' || CAST(x % 2 AS varchar) "
          "FROM UNNEST(sequence(1, 100)) u(x)")
    trino(f"CREATE TABLE {sales_table} (id bigint, item_id bigint, grp varchar, "
          "amt decimal(9, 2)) WITH (format_version = 2)")
    trino(f"INSERT INTO {sales_table} VALUES "
          "(10, 1, 'A', 10.00), (11, 1, 'B', 30.00), (11, 1, 'B', 30.00), "
          "(12, 1, 'X', 900.00), (13, 2, 'A', NULL), (14, NULL, 'B', 99.00), (15, 4, 'B', 500.00)")
    trino(f"CREATE TABLE {floats_table} (id bigint, amt double) WITH (format_version = 2)")
    trino(f"INSERT INTO {floats_table} VALUES (1, 2e0), (101, 1e308), (101, 1e308)")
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
                CREATE FOREIGN TABLE events (id bigint, grp varchar, amt numeric(9, 2), d_day date) SERVER s
                    OPTIONS (table '{ns}.events');
                CREATE FOREIGN TABLE item (i_item_sk bigint, i_current_price numeric(9, 2), i_category varchar) SERVER s
                    OPTIONS (table '{ns}.item');
                CREATE FOREIGN TABLE sales (id bigint, item_id bigint, grp varchar, amt numeric(9, 2))
                    SERVER s OPTIONS (table '{ns}.sales');
                CREATE FOREIGN TABLE floats (id bigint, amt double precision)
                    SERVER s OPTIONS (table '{ns}.floats');
                CREATE FOREIGN TABLE sales_posix
                    (id bigint, item_id bigint, grp varchar COLLATE "POSIX", amt numeric(9, 2))
                    SERVER s OPTIONS (table '{ns}.sales');
                CREATE FOREIGN TABLE events_c
                    (id bigint, grp varchar COLLATE "C", amt numeric(9, 2), d_day date)
                    SERVER s OPTIONS (table '{ns}.events');
            """)

            def check_rows(query, want):
                got = [x.split("|") for x in sql(name, query).split("\n") if x]
                got = sorted((int(i), float(v)) for i, v in got)
                assert got == want, (got, want)

            def check_plan(query, expect_subplan, settings=""):
                plan = sql(name, settings + "EXPLAIN (COSTS OFF) " + query)
                if expect_subplan:
                    assert "SubPlan" in plan, (query, plan)
                else:
                    assert "SubPlan" not in plan, plan
                    assert "agg_pullup" in plan, plan

            # The rewrite is on by default in the fork and in the stock
            # package (spec 19, "Why object storage needs the rewrite"). CI
            # runs this fixture on stock without setting the gate. Planning
            # the foreign table loads the library before SHOW.
            gate = sql(name, "SELECT 1 FROM events LIMIT 0; SHOW lakehouse.agg_pullup")
            assert gate.splitlines()[-1] == "on", gate

            # Grouping would multiply probes for duplicate build keys. EXISTS
            # instead keeps outer duplicates and ordinary SQL NULL equality.
            count = ("SELECT a.id FROM events a WHERE (SELECT count(*) FROM events b "
                     "WHERE (a.grp=b.grp AND b.id=1) OR (a.grp=b.grp AND b.id=2)) > 0 "
                     "ORDER BY a.id")
            for gate in ("off", "on"):
                prefix = f"SET lakehouse.agg_pullup={gate}; "
                assert sql(name, prefix + count).splitlines() == ["1", "2"]
                plan = json.loads(sql(name, prefix + "EXPLAIN (FORMAT JSON) " + count))[0]["Plan"]
                def relationships(node):
                    yield node.get("Parent Relationship")
                    for child in node.get("Plans", []):
                        yield from relationships(child)
                assert ("SubPlan" in relationships(plan)) == (gate == "off"), plan
                if gate == "on":
                    assert "InitPlan" in relationships(plan), plan
            for rejected in (count.replace("count(*)", "count(b.grp)"),
                             count.replace("count(*)", "count(*) FILTER (WHERE b.grp IS NOT NULL)"),
                             count.replace("> 0", "> 1"),
                             count.replace(")) > 0", ") OFFSET 1) > 0"),
                             count.replace("b.id=2", "random()<0.5")):
                assert "SubPlan" in sql(name, "SET lakehouse.agg_pullup=on; EXPLAIN " + rejected)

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
            # A heap-only CTE keeps PostgreSQL's plan: the default-on
            # rewrite needs one of this extension's tables in the body.
            sql(name, "CREATE TABLE events_local AS SELECT * FROM events")
            check_plan(q1_shape.replace("FROM events GROUP BY", "FROM events_local GROUP BY"),
                       expect_subplan=True)
            # A wrapper that adds nothing of its own plans the inner query
            # by itself (TPC-DS SF10: `SELECT count(*) FROM (<q1>) q` ran
            # unbounded on the per-row SubPlan while plain q1 took 1.1 s):
            # the rewrite must reach the inner query there too.
            for wrapper, want in ((f"SELECT count(*) FROM ({q1_shape}) q", "1"),
                                  (f"SELECT max(t) FROM ({q1_shape}) q", "20.00"),
                                  (f"SELECT count(*) FROM (SELECT * FROM ({q1_shape}) w ORDER BY id) q", "1"),
                                  (f"SELECT count(*) FROM (SELECT * FROM (SELECT * FROM ({q1_shape}) a) b) c", "1")):
                assert sql(name, wrapper).splitlines() == [want], wrapper
                check_plan(wrapper, expect_subplan=False)
                check_plan(wrapper, expect_subplan=True,
                           settings="SET lakehouse.agg_pullup=off; ")
            # Volatility is a property of the whole statement: a volatile
            # expression in the wrapper itself (target list, a nested
            # wrapper's target list, HAVING) keeps the SubPlan inside.
            for wrapper in (f"SELECT random(), id FROM ({q1_shape}) s",
                            f"SELECT count(*) FROM (SELECT random(), id FROM ({q1_shape}) s) w",
                            f"SELECT count(*) FROM ({q1_shape}) s HAVING random() > 0.1"):
                check_plan(wrapper, expect_subplan=True, settings="SET lakehouse.agg_pullup=on; ")
            check_plan(f"SELECT count(*) FROM ({q1_shape}) s WHERE t > 0", expect_subplan=True,
                       settings="SET lakehouse.agg_pullup=on; ")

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

            # An ORDER BY on the scalar aggregate references its target entry.
            # Preserve the original planning path for ordered subqueries.
            ordered = v2_q6.replace("WHERE j.i_category = i.i_category)",
                                    "WHERE j.i_category = i.i_category ORDER BY 1)")
            check_plan(ordered, expect_subplan=True)
            assert sql(name, ordered) == sql(name, "SET lakehouse.agg_pullup = off; " + ordered)

            check_plan(v2_q6.replace("1.2 *", "1.2 /"), expect_subplan=True)

            # Another handler's foreign tables keep PostgreSQL's plan: the
            # default-on rewrite is scoped to this extension's FDW at every
            # check (CTE body, joined input, bare inner and outer), like the
            # count-existence and pivot rewrites. The file_fdw tables carry
            # the lakehouse tables' column types, so each control can only
            # decline on scope. The stock and fork CI jobs install file_fdw
            # and require these controls.
            other_fdw = sql(name, "SELECT count(*) FROM pg_available_extensions "
                                  "WHERE name = 'file_fdw'") == "1"
            if os.environ.get("AGG_PULLUP_OTHER_FDW") == "required":
                assert other_fdw, "file_fdw is not installed"
            if other_fdw:
                sql(name, """
                    CREATE EXTENSION file_fdw;
                    CREATE SERVER other FOREIGN DATA WRAPPER file_fdw;
                    CREATE FOREIGN TABLE item_other
                        (i_item_sk bigint, i_current_price numeric(9, 2), i_category varchar)
                        SERVER other OPTIONS
                        (program 'printf "1,10.00,cat1\\n2,30.00,cat1\\n3,10.00,cat0\\n"',
                         format 'csv');
                    CREATE FOREIGN TABLE events_other
                        (id bigint, grp varchar, amt numeric(9, 2), d_day date)
                        SERVER other OPTIONS
                        (program 'printf "1,A,10.00,2001-03-09\\n2,A,20.00,2001-03-10\\n3,B,30.00,2001-03-11\\n"',
                         format 'csv');
                """)
                # bare inner and outer of another handler
                other_q6 = v2_q6.replace("FROM item i", "FROM item_other i").replace(
                    "FROM item j", "FROM item_other j")
                check_plan(other_q6, expect_subplan=True)
                assert sql(name, other_q6).splitlines() == ["2|30.00"], sql(name, other_q6)
                # outer of another handler over a lakehouse inner
                check_plan(v2_q6.replace("FROM item i", "FROM item_other i"), expect_subplan=True)
                # bare inner of another handler under a lakehouse outer
                check_plan(v2_q6.replace("FROM item j", "FROM item_other j"), expect_subplan=True)
                # CTE body of another handler (q1 family)
                check_plan(q1_shape.replace("FROM events GROUP BY", "FROM events_other GROUP BY"),
                           expect_subplan=True)
                # a lakehouse parent whose inheritance child is another
                # handler's: the scan may expand to the child, so it declines
                # (a separate parent, because relhassubclass can stay set)
                sql(name, f"""
                    CREATE FOREIGN TABLE item_parent
                        (i_item_sk bigint, i_current_price numeric(9, 2), i_category varchar)
                        SERVER s OPTIONS (table '{ns}.item');
                    CREATE FOREIGN TABLE item_child () INHERITS (item_parent)
                        SERVER other OPTIONS
                        (program 'printf "4,10.00,cat1\\n"', format 'csv');
                """)
                parent_q6 = v2_q6.replace("FROM item i", "FROM item_parent i").replace(
                    "FROM item j", "FROM item_parent j")
                check_plan(parent_q6, expect_subplan=True)
                check_plan(parent_q6.replace("FROM item_parent i", "FROM ONLY item_parent i").replace(
                    "FROM item_parent j", "FROM ONLY item_parent j"), expect_subplan=False)
                # one site at a time: the inner alone, the outer alone
                check_plan(v2_q6.replace("FROM item j", "FROM item_parent j"), expect_subplan=True)
                check_plan(v2_q6.replace("FROM item i", "FROM item_parent i"), expect_subplan=True)

                # A CTE body qualifies only when it reads one of this
                # extension's tables and nothing the rewrite must leave
                # alone. Local tables may join it.
                def q1_body(join, key):
                    return q1_shape.replace(
                        "SELECT id, grp, sum(amt) AS t", "SELECT e.id, e.grp, sum(e.amt) AS t").replace(
                        "FROM events GROUP BY id, grp",
                        f"FROM events e JOIN {join} x ON x.{key} = e.id GROUP BY e.id, e.grp")
                sql(name, "CREATE TABLE local_ids AS SELECT generate_series(1, 5)::bigint AS id")
                check_plan(q1_body("events_other", "id"), expect_subplan=True)
                check_plan(q1_body("item_parent", "i_item_sk"), expect_subplan=True)
                check_plan(q1_body("local_ids", "id"), expect_subplan=False)
                # Another handler's table reached through a sibling CTE: the
                # walk does not see another CTE's body, so any CTE reference
                # declines, as in the pivot.
                check_plan(q1_body("f", "id").replace(
                    "WITH ctr AS (", "WITH f AS MATERIALIZED (SELECT * FROM events_other), ctr AS ("),
                    expect_subplan=True)
                # A local inheritance parent whose child is another
                # handler's, and an empty partitioned table; ONLY rewrites.
                sql(name, f"""
                    CREATE TABLE local_par (id bigint);
                    CREATE FOREIGN TABLE local_par_child () INHERITS (local_par)
                        SERVER other OPTIONS (program 'printf "1\\n"', format 'csv');
                    CREATE TABLE local_pt (id bigint) PARTITION BY RANGE (id);
                    CREATE FOREIGN TABLE events_par
                        (id bigint, grp varchar, amt numeric(9, 2), d_day date)
                        SERVER s OPTIONS (table '{ns}.events');
                    CREATE FOREIGN TABLE events_par_child () INHERITS (events_par)
                        SERVER other OPTIONS
                        (program 'printf "9,A,1.00,2001-03-09\\n"', format 'csv');
                """)
                check_plan(q1_body("local_par", "id"), expect_subplan=True)
                check_plan(q1_body("ONLY local_par", "id"), expect_subplan=False)
                check_plan(q1_body("local_pt", "id"), expect_subplan=True)
                # another handler's table behind an inlinable SQL function
                sql(name, """
                    CREATE FUNCTION events_other_f() RETURNS SETOF events_other
                        LANGUAGE sql STABLE AS 'SELECT * FROM events_other';
                """)
                check_plan(q1_body("events_other_f()", "id"), expect_subplan=True)
                # The walk descends into views, subqueries and sublinks of
                # the body; a lakehouse-only view still rewrites.
                sql(name, """
                    CREATE VIEW events_other_v AS SELECT * FROM events_other;
                    CREATE VIEW events_v AS SELECT * FROM events;
                """)
                check_plan(q1_body("events_other_v", "id"), expect_subplan=True)
                check_plan(q1_body("(SELECT * FROM events_other)", "id"), expect_subplan=True)
                check_plan(q1_shape.replace(
                    "FROM events GROUP BY",
                    "FROM events WHERE EXISTS (SELECT 1 FROM events_other) GROUP BY"),
                    expect_subplan=True)
                check_plan(q1_shape.replace("FROM events GROUP BY", "FROM events_v GROUP BY"),
                           expect_subplan=False)
                # declines above: other_q6, outer, bare inner, CTE body,
                # parent on both sides, inner parent, outer parent, the two
                # mixed bodies, the sibling CTE, the local parent, the
                # partitioned table, the function, and the view, subquery
                # and sublink (the ONLY forms, the local join and the
                # lakehouse-only view are rewrites)
                other_controls = 16
                print("other-handler decline: checked", flush=True)
            else:
                other_controls = 0
                print("other-handler decline: SKIP (file_fdw is not installed; CI sets AGG_PULLUP_OTHER_FDW=required)", flush=True)

            # An eager grouped pass could overflow on an unprobed float key.
            float_overflow = """
                SELECT i.i_item_sk FROM item i
                WHERE i.i_item_sk = 1 AND 3.0::float8 >
                      (SELECT avg(f.amt) FROM floats f WHERE f.id = i.i_item_sk)
            """
            check_plan(float_overflow, expect_subplan=True)
            assert sql(name, float_overflow) == "1"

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

            unsafe_input = """
                SELECT count(*) FROM item i
                WHERE i.i_current_price > (SELECT avg(e.amt / 0) FROM events e
                                           WHERE e.grp = i.i_category)
            """
            check_plan(unsafe_input, expect_subplan=True)
            assert sql(name, unsafe_input) == "0"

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
                                 AND d.id BETWEEN 1 AND 3
                                 AND d.d_day BETWEEN DATE '2001-03-09'
                                     AND DATE '2001-03-09' + INTERVAL '90 days')
                ORDER BY s.id
            """
            check_plan(q35, expect_subplan=False)
            baseline = sql(name, "SET lakehouse.agg_pullup = off; " + q35)
            assert sql(name, q35) == baseline == "11\n11"
            if other_fdw:
                # joined input with one source of another handler
                check_plan(q35.replace("FROM sales j, events d", "FROM sales j, events_other d"),
                           expect_subplan=True)
                # joined input with an inheritance parent; ONLY rewrites
                check_plan(q35.replace("FROM sales j, events d", "FROM sales j, events_par d"),
                           expect_subplan=True)
                check_plan(q35.replace("FROM sales j, events d", "FROM sales j, ONLY events_par d"),
                           expect_subplan=False)
                other_controls += 2

            check_plan(q35.replace("1.3 * avg(j.amt)", "count(j.amt)"),
                       expect_subplan=True)
            check_plan(q35.replace("AND d.id BETWEEN 1 AND 3",
                                   "AND d.id BETWEEN i.i_item_sk AND 3"),
                       expect_subplan=True)
            check_plan(q35.replace("AND d.id BETWEEN 1 AND 3",
                                   "AND d.id BETWEEN 1 AND 3 AND random() < 1"),
                       expect_subplan=True)
            bad_collation = """
                SELECT i.i_item_sk FROM item i, sales s
                WHERE i.i_item_sk = 99
                  AND s.amt > (SELECT 1.3 * avg(j.amt)
                               FROM sales_posix j, events_c d
                               WHERE j.item_id = i.i_item_sk AND j.grp = d.grp)
            """
            seq_join = ("SET enable_hashjoin = off; SET enable_mergejoin = off; "
                        "SET join_collapse_limit = 1; ")
            check_plan(bad_collation, expect_subplan=True, settings=seq_join)
            assert sql(name, seq_join + bad_collation) == ""

            bad_date = q35.replace("WHERE s.item_id", "WHERE false AND s.item_id").replace(
                "DATE '2001-03-09' + INTERVAL '90 days'",
                "DATE '5874897-12-31' + INTERVAL '1 day'",
            )
            assert sql(name, bad_date) == ""
            sql(name, "CREATE SEQUENCE audit_seq")
            check_plan(q35.replace("WHERE s.item_id", "WHERE nextval('audit_seq') <> 0 AND s.item_id"),
                       expect_subplan=True)

            # Under the default source (module 06d) the planner reads the
            # metadata while planning and shapes the rewritten join on the
            # true rows: on these few it chose a merge join for q1_multi, so
            # the alias the rewrite gives its range table entry need not be
            # printed. What the rewrite removes is still gone, and the rows
            # are the recorded source's.
            for label, shape in (("q1", q1_shape), ("q1_multi", q1_multi), ("q6", v2_q6)):
                default_plan = sql_default(name, "EXPLAIN (COSTS OFF) " + shape)
                assert "SubPlan" not in default_plan, (label, default_plan)
            assert sql_default(name, q1_shape).splitlines() == sql(name, q1_shape).splitlines()
            assert sql_default(name, q1_multi).splitlines() == sql(name, q1_multi).splitlines() == []

            # Every build on PostgreSQL 19 has managed tables, and older ones
            # have none. The fork's CI step requires them by name too.
            managed_face = managed_tables(lambda query: sql(name, query)) is not None
            if os.environ.get("AGG_PULLUP_MANAGED") == "required":
                assert managed_face, "the fork must run the managed legs"
            managed_controls = 0
            if managed_face:
                # A managed table keeps its data as Iceberg: the pullup reads it
                # as it reads a foreign table, under both sources, with the
                # foreign table's rows. A heap table with the same rows keeps
                # stock planning.
                sql(name, f"""
                    CREATE TABLE m_events (id bigint, grp varchar, amt numeric(9, 2), d_day date)
                        USING lakehouse;
                    SELECT lakehouse.attach_table('m_events'::regclass, '{ns}.events', 's');
                    CREATE TABLE m_item (i_item_sk bigint, i_current_price numeric(9, 2),
                        i_category varchar) USING lakehouse;
                    SELECT lakehouse.attach_table('m_item'::regclass, '{ns}.item', 's');
                    CREATE TABLE h_events AS SELECT * FROM events;
                """)
                m_q1 = q1_shape.replace("FROM events", "FROM m_events")
                m_q6 = v2_q6.replace("FROM item", "FROM m_item")
                h_q1 = q1_shape.replace("FROM events", "FROM h_events")
                for label, foreign, managed in (("q1", q1_shape, m_q1), ("q6", v2_q6, m_q6)):
                    for run in (sql, sql_default):
                        managed_plan = run(name, "EXPLAIN (COSTS OFF) " + managed)
                        assert "SubPlan" not in managed_plan, (label, managed_plan)
                        assert run(name, managed) == run(name, foreign), label
                    assert "SubPlan" in sql(name, "SET lakehouse.agg_pullup = off; "
                                                  "EXPLAIN (COSTS OFF) " + managed), label
                assert "SubPlan" in sql(name, "EXPLAIN (COSTS OFF) " + h_q1)
                assert sql(name, h_q1) == sql(name, q1_shape)

                # #399's scope holds for managed tables: an inheritance parent
                # (whose child is a heap table) declines on either side and as
                # a CTE body's join; ONLY reads the parent alone and rewrites.
                sql(name, f"""
                    CREATE TABLE m_item_par (i_item_sk bigint, i_current_price numeric(9, 2),
                        i_category varchar) USING lakehouse;
                    SELECT lakehouse.attach_table('m_item_par'::regclass, '{ns}.item', 's');
                    CREATE TABLE m_item_par_child () INHERITS (m_item_par) USING heap;
                    CREATE TABLE m_sales (id bigint, item_id bigint, grp varchar, amt numeric(9, 2))
                        USING lakehouse;
                    SELECT lakehouse.attach_table('m_sales'::regclass, '{ns}.sales', 's');
                    CREATE TABLE m_sales_par (id bigint, item_id bigint, grp varchar, amt numeric(9, 2))
                        USING lakehouse;
                    SELECT lakehouse.attach_table('m_sales_par'::regclass, '{ns}.sales', 's');
                    CREATE TABLE m_sales_par_child () INHERITS (m_sales_par) USING heap;
                    INSERT INTO m_sales_par_child VALUES (16, 4, 'B', 10000.00);
                """)
                # q6's item rows share one price, so its rows are empty on
                # every face; the same shape over sales returns a row. The
                # managed table and ONLY over a managed parent rewrite and
                # return the foreign table's rows under both sources.
                s_q6 = ("SELECT s.id, s.amt FROM sales s WHERE s.amt > 1.2 * "
                        "(SELECT avg(j.amt) FROM sales j WHERE j.grp = s.grp) ORDER BY s.id")
                want_rows = sql(name, "SET lakehouse.agg_pullup = off; " + s_q6)
                assert want_rows == "15|500.00", want_rows
                for source in ("m_sales", "ONLY m_sales_par"):
                    managed = s_q6.replace("FROM sales s", f"FROM {source} s").replace(
                        "FROM sales j", f"FROM {source} j")
                    for run in (sql, sql_default):
                        assert "SubPlan" not in run(name, "EXPLAIN (COSTS OFF) " + managed), source
                        assert run(name, managed) == want_rows, source
                # The child's row is visible without ONLY (which declines), so
                # the ONLY leg above shows that it reads the parent alone.
                with_child = s_q6.replace("FROM sales s", "FROM m_sales_par s").replace(
                    "FROM sales j", "FROM m_sales_par j")
                assert "SubPlan" in sql(name, "EXPLAIN (COSTS OFF) " + with_child)
                assert sql(name, with_child) == "16|10000.00", sql(name, with_child)
                par_q6 = v2_q6.replace("FROM item i", "FROM m_item_par i").replace(
                    "FROM item j", "FROM m_item_par j")
                check_plan(par_q6, expect_subplan=True)
                check_plan(v2_q6.replace("FROM item j", "FROM m_item_par j"), expect_subplan=True)
                check_plan(v2_q6.replace("FROM item i", "FROM m_item_par i"), expect_subplan=True)
                only_q6 = par_q6.replace("FROM m_item_par i", "FROM ONLY m_item_par i").replace(
                    "FROM m_item_par j", "FROM ONLY m_item_par j")
                check_plan(only_q6, expect_subplan=False)
                m_body = q1_shape.replace(
                    "SELECT id, grp, sum(amt) AS t", "SELECT e.id, e.grp, sum(e.amt) AS t").replace(
                    "FROM events GROUP BY id, grp",
                    "FROM m_events e JOIN m_item_par x ON x.i_item_sk = e.id GROUP BY e.id, e.grp")
                check_plan(m_body, expect_subplan=True)
                # the heap q1, the child-visible q6 read and these four above
                managed_controls = 6
                # q35: a joined input of managed tables, alone and beside a
                # foreign one, rewrites with the foreign tables' rows.
                for joined in ("FROM m_sales j, m_events d", "FROM m_sales j, events d"):
                    m_q35 = q35.replace("FROM sales j, events d", joined)
                    check_plan(m_q35, expect_subplan=False)
                    assert sql(name, m_q35) == baseline, joined
                # ... and declines when that input reads a managed parent;
                # ONLY rewrites.
                sql(name, f"""
                    CREATE TABLE m_events_par (id bigint, grp varchar, amt numeric(9, 2), d_day date)
                        USING lakehouse;
                    SELECT lakehouse.attach_table('m_events_par'::regclass, '{ns}.events', 's');
                    CREATE TABLE m_events_par_child () INHERITS (m_events_par) USING heap;
                    INSERT INTO m_events_par_child VALUES (2, 'B', 30.00, DATE '2001-03-10');
                """)
                full_q35 = q35.replace("FROM sales j, events d", "FROM sales j, m_events_par d")
                check_plan(full_q35, expect_subplan=True)
                # The child's row is visible to the full read, which changes
                # the rows; ONLY below reads the parent alone.
                assert sql(name, full_q35) == "", sql(name, full_q35)
                only_q35 = q35.replace("FROM sales j, events d", "FROM sales j, ONLY m_events_par d")
                check_plan(only_q35, expect_subplan=False)
                assert sql(name, only_q35) == baseline
                managed_controls += 1

            print(json.dumps({"case": "agg-pullup",
                              "managed_pullup": ["q1", "q6", "q35"] if managed_face else "skipped (stock)",
                              "v2_pullup": True,
                              "q35_bag": [11, 11],
                              "decline_controls": 18 + other_controls + managed_controls}),
                  flush=True)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS {floats_table}; DROP TABLE IF EXISTS {sales_table}; DROP TABLE IF EXISTS {item_table}; "
              f"DROP TABLE IF EXISTS {table}; "
              f"DROP SCHEMA iceberg.{ns}")


if __name__ == "__main__":
    main()
