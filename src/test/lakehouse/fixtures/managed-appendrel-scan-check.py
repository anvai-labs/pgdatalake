"""Managed appendrel members read through the managed CustomScan (spec 22).

A UNION ALL arm, an inheritance child and a partition of a managed table
are appendrel members. Before this check they ran as a plain
TableAM SeqScan that read every column of every file (TPC-DS q2 on the SF10
managed twins: 130 s against 8.3 s for the foreign tables). Each member is
now offered the serial LakehouseManagedScan with its own projection and
pruning, as a foreign table's arm reads under a plain Append.

Pinned here:
- two UNION ALL arms, an inheritance child and two partitions (a column
  order unlike the parent's) plan the CustomScan, project their own columns,
  prune their own files, and return the foreign face's rows; a generic plan
  prunes a partition at run time;
- lateral references (a lateral UNION ALL arm beside a managed or a heap
  arm; a managed or foreign table under LEFT JOIN LATERAL) are bound as
  nestloop parameters, and a restriction that mentions only the outer
  relation (a bare lateral column of an arm) stays a filter and never
  becomes the scan's Iceberg predicate: results equal the heap copies.
- a staged arm reads through the CustomScan too, narrowed like the others;
- an inherited UPDATE (every child is a result relation) and a row-marked
  statement keep the plain scan;
- no member is offered a parallel-aware path.
"""

import importlib
import json
import os
import re
from uuid import uuid4

from publication_fixture import sql_recorded as sql

trino = importlib.import_module("bound-publication-restart").trino

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")

COLUMNS = "id bigint, day integer, amt numeric(9, 2), note varchar"
MANAGED = "Custom Scan (LakehouseManagedScan)"


def plan(db, query, settings=""):
    return sql(db, "SET max_parallel_workers_per_gather = 0; " + settings +
               "EXPLAIN (VERBOSE, COSTS OFF) " + query)


def member_scans(text):
    """{relation: node title} for every scan in an EXPLAIN text."""
    return {m.group(2): m.group(1).strip()
            for m in re.finditer(r"->\s+((?:Custom Scan \(\w+\)|Seq Scan|Foreign Scan)) on (?:\w+\.)?(\w+)",
                                 text)}


def main():
    if not __debug__:
        raise RuntimeError("the appendrel fixture requires Python assertions")
    ns = "apr_" + uuid4().hex[:12]
    name = "apr_" + uuid4().hex[:8]
    tables = ("web", "cat", "pt01", "pt23")
    trino(f"CREATE SCHEMA iceberg.{ns}")
    try:
        for t in tables[:2]:
            trino(f"CREATE TABLE iceberg.{ns}.{t} (id bigint, day integer, amt decimal(9, 2), "
                  "note varchar) WITH (format_version = 2)")
            # One file per day: a day restriction prunes to one file.
            for day in range(4):
                trino(f"INSERT INTO iceberg.{ns}.{t} SELECT {day} * 1000 + x, {day}, "
                      f"CAST(x AS decimal(9, 2)), 'n' || CAST(x AS varchar) "
                      f"FROM UNNEST(sequence(1, 250)) u(x)")
        # Partitions declare their columns in another order than the parent.
        for t, days in (("pt01", (0, 1)), ("pt23", (2, 3))):
            trino(f"CREATE TABLE iceberg.{ns}.{t} (day integer, id bigint, amt decimal(9, 2), "
                  "note varchar) WITH (format_version = 2)")
            for day in days:
                trino(f"INSERT INTO iceberg.{ns}.{t} SELECT {day}, {day} * 1000 + x, "
                      f"CAST(x AS decimal(9, 2)), 'n' || CAST(x AS varchar) "
                      f"FROM UNNEST(sequence(1, 250)) u(x)")
        sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        try:
            ddl = [
                "CREATE EXTENSION lakehouse",
                "CREATE FOREIGN DATA WRAPPER lh HANDLER lakehouse.lakehouse_fdw_handler",
                f"CREATE SERVER s FOREIGN DATA WRAPPER lh OPTIONS (endpoint '{CATALOG}', "
                f"warehouse 'smoke', s3_endpoint '{S3}')",
                f"CREATE USER MAPPING FOR CURRENT_USER SERVER s OPTIONS "
                f"(s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}')",
            ]
            for t in tables[:2]:
                ddl += [f"CREATE FOREIGN TABLE f_{t} ({COLUMNS}) SERVER s OPTIONS (table '{ns}.{t}')",
                        f"CREATE TABLE m_{t} ({COLUMNS}) USING lakehouse",
                        f"SELECT lakehouse.attach_table('m_{t}'::regclass, '{ns}.{t}', 's')"]
            ddl += [
                f"CREATE TABLE m_staged ({COLUMNS}) USING lakehouse WITH (write_mode = 'staged')",
                f"SELECT lakehouse.attach_table('m_staged'::regclass, '{ns}.cat', 's')",
                # An inheritance child: the parent's own rows and the child's.
                f"CREATE TABLE m_parent ({COLUMNS}) USING lakehouse",
                f"SELECT lakehouse.attach_table('m_parent'::regclass, '{ns}.web', 's')",
                "CREATE TABLE m_child () INHERITS (m_parent) USING lakehouse",
                f"SELECT lakehouse.attach_table('m_child'::regclass, '{ns}.cat', 's')",
                # A partitioned parent; partitions with their own column order.
                f"CREATE TABLE m_pt ({COLUMNS}) PARTITION BY LIST (day)",
                "CREATE TABLE m_pt01 (day integer, id bigint, amt numeric(9, 2), note varchar) "
                "USING lakehouse",
                f"SELECT lakehouse.attach_table('m_pt01'::regclass, '{ns}.pt01', 's')",
                "ALTER TABLE m_pt ATTACH PARTITION m_pt01 FOR VALUES IN (0, 1)",
                "CREATE TABLE m_pt23 (day integer, id bigint, amt numeric(9, 2), note varchar) "
                "USING lakehouse",
                f"SELECT lakehouse.attach_table('m_pt23'::regclass, '{ns}.pt23', 's')",
                "ALTER TABLE m_pt ATTACH PARTITION m_pt23 FOR VALUES IN (2, 3)",
                # Heap copies: the reference for every lateral case.
                "CREATE TABLE h_web AS SELECT * FROM f_web",
                "CREATE TABLE h_cat AS SELECT * FROM f_cat",
                "CREATE TABLE t0 (x integer, k integer)",
                "INSERT INTO t0 VALUES (1, 2), (5, 3)",
                "CREATE TABLE t1 (x bigint)",
                "INSERT INTO t1 VALUES (1), (5)",
            ]
            sql(name, "; ".join(ddl))

            # Arms are appendrel members only when core can pull them up: a
            # UNION ALL inside FROM whose leaves carry no WHERE of their own
            # (TPC-DS q2's shape; `is_safe_append_member`). The outer
            # restriction is pushed down onto each member. A leaf with its
            # own WHERE, or a top-level UNION ALL, stays a subquery whose
            # table is a base relation, which already had the CustomScan.
            union = ("SELECT u.amt FROM (SELECT amt, day FROM {0}_web "
                     "UNION ALL SELECT amt, day FROM {0}_cat) u WHERE u.day = 2")
            m_union, f_union = union.format("m"), union.format("f")

            # UNION ALL arms: the CustomScan, the member's own projection and
            # pruning, the foreign face's rows.
            text = plan(name, m_union)
            scans = member_scans(text)
            assert scans == {"m_web": MANAGED, "m_cat": MANAGED}, text
            assert "Append" in text and "Subquery Scan" not in text, text
            assert text.count("Lakehouse Projection:") == 2, text
            assert text.count("Lakehouse Pushdown") == 2, text
            got = sorted(sql(name, m_union).split())
            assert got == sorted(sql(name, f_union).split()), "UNION ALL rows"
            assert len(got) == 500, len(got)
            analyzed = sql(name, "SET max_parallel_workers_per_gather = 0; "
                                 "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + m_union)
            files = [int(x) for x in re.findall(r"Iceberg scan tasks: (\d+)", analyzed)]
            pruned = [int(x) for x in re.findall(r"Iceberg files pruned: (\d+)", analyzed)]
            assert files == [1, 1] and pruned == [3, 3], analyzed

            # Parallel settings still give no member a parallel-aware path.
            par = ("SET max_parallel_workers_per_gather = 4; SET parallel_setup_cost = 0; "
                   "SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; ")
            par_text = sql(name, par + "EXPLAIN (COSTS OFF) " + m_union)
            assert "Parallel Custom Scan" not in par_text, par_text
            assert sorted(sql(name, par + m_union).split()) == got

            # Inheritance: the parent's own scan and the child's are members.
            inh = "SELECT m_parent.id FROM m_parent WHERE m_parent.day = 3"
            text = plan(name, inh)
            assert text.count(MANAGED) == 2, text
            inh_rows = sorted(sql(name, inh).split())
            want = sorted(sql(name, "SELECT id FROM f_web WHERE day = 3 "
                                    "UNION ALL SELECT id FROM f_cat WHERE day = 3").split())
            assert inh_rows == want, "inheritance rows"

            # Partitions: members with a column order unlike the parent's.
            pt = "SELECT id, amt FROM m_pt WHERE day IN (1, 2)"
            text = plan(name, pt)
            assert member_scans(text) == {"m_pt01": MANAGED, "m_pt23": MANAGED}, text
            pt_rows = sorted(sql(name, pt).split("\n"))
            want = sorted(sql(name, "SELECT id, amt FROM f_web WHERE day IN (1, 2)").split("\n"))
            assert pt_rows == want and len(pt_rows) == 500, "partition rows"
            # A generic plan prunes a partition at run time.
            generic = sql(name, "SET plan_cache_mode = force_generic_plan; "
                                "PREPARE pq(integer) AS SELECT count(*) FROM m_pt WHERE day = $1; "
                                "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE pq(2); "
                                "EXECUTE pq(2)")
            assert "Subplans Removed: 1" in generic and MANAGED in generic, generic
            assert generic.strip().splitlines()[-1].strip() == "250", generic

            # Lateral references are nestloop parameters, never predicate
            # columns; the heap copies are the reference.
            lateral_cases = {
                # Both arms managed, the outer reference in one.
                "lateral-union": ("SELECT count(*), sum(u.y) FROM t0 CROSS JOIN LATERAL "
                                  "(SELECT a.amt + t0.x AS y, a.day FROM {0}_web a "
                                  "UNION ALL SELECT c.amt, c.day FROM {0}_cat c) u WHERE u.day = 2"),
                # A heap arm beside a managed one, the reference in either.
                "lateral-heap-arm": ("SELECT count(*), sum(u.y) FROM t0 CROSS JOIN LATERAL "
                                     "(SELECT a.amt AS y, a.day FROM {0}_web a "
                                     "UNION ALL SELECT c.amt + t0.x, c.day FROM h_cat c) u WHERE u.day = 2"),
                "lateral-managed-arm": ("SELECT count(*), sum(u.y) FROM t0 CROSS JOIN LATERAL "
                                        "(SELECT a.amt + t0.x AS y, a.day FROM {0}_web a "
                                        "UNION ALL SELECT c.amt, c.day FROM h_cat c) u WHERE u.day = 2"),
                # A base relation under LEFT JOIN LATERAL.
                "lateral-base": ("SELECT t1.x, count(*), sum(s.y) FROM t1 LEFT JOIN LATERAL "
                                 "(SELECT COALESCE(a.amt + t1.x, -1) AS y FROM {0}_web a "
                                 "WHERE a.day = 2) s ON true GROUP BY 1 ORDER BY 1"),
                # A restriction on an arm's bare lateral column: no outer
                # join nulls it, so pull-up leaves `t.k = 2` in m_web's own
                # restrictions. t.k has the attribute number and type of the
                # table's day; read as day = 2 it would prune three files.
                # (Under LEFT JOIN LATERAL the same clause is a join filter
                # and never reaches the scan.)
                "outer-only-clause": ("SELECT t.x, count(*), sum(u.amt) FROM t0 t CROSS JOIN LATERAL "
                                      "(SELECT a.id, a.amt, t.k AS kk FROM {0}_web a "
                                      "UNION ALL SELECT c.id, c.amt, c.day FROM {0}_cat c) u "
                                      "WHERE u.kk = 2 GROUP BY 1 ORDER BY 1"),
            }
            lateral = {}
            for case, query in lateral_cases.items():
                want = sql(name, query.format("h"))
                for face in ("m", "f"):
                    got_rows = sql(name, query.format(face))
                    assert got_rows == want, (case, face, got_rows, want)
                lateral[case] = want.split()
            text = plan(name, lateral_cases["lateral-union"].format("m"))
            scans = member_scans(text)
            assert (scans.get("m_web"), scans.get("m_cat")) == (MANAGED, MANAGED), text
            assert "(a.amt + (t0.x)::numeric)" in text, text
            text = plan(name, lateral_cases["lateral-base"].format("m"))
            assert member_scans(text).get("m_web") == MANAGED, text
            # The scan evaluates the non-strict expression, so it must bind t1.x.
            scan = text[text.index("on public.m_web"):]
            output = scan.splitlines()[1]
            assert "Output:" in output and "COALESCE(" in output and "t1.x" in output, text
            assert lateral["outer-only-clause"] == ["1|1250|156875.00", "5|250|31375.00"], lateral
            text = plan(name, lateral_cases["outer-only-clause"].format("m"))
            scans = member_scans(text)
            assert (scans.get("m_web"), scans.get("m_cat")) == (MANAGED, MANAGED), text
            assert "Filter: (t.k = 2)" in text, text
            web_at, cat_at = text.index("on public.m_web"), text.index("on public.m_cat")
            assert web_at < cat_at, text
            web = text[web_at:cat_at]
            assert "Lakehouse Pushdown" not in web, text

            # A staged arm reads base plus delta, narrowed like the other.
            staged = ("SELECT u.amt FROM (SELECT amt, day FROM m_web "
                      "UNION ALL SELECT amt, day FROM m_staged) u WHERE u.day = 2")
            text = plan(name, staged)
            assert member_scans(text) == {"m_web": MANAGED, "m_staged": MANAGED}, text
            # (An attached staged table reads its published base, which an
            # attach alone does not set: the arm is compared with itself.)
            staged_rows = sorted(sql(name, staged).split())
            arms = sorted(sql(name, "SELECT amt FROM m_web WHERE day = 2").split() +
                          sql(name, "SELECT amt FROM m_staged WHERE day = 2").split())
            assert staged_rows == arms, ("staged rows", len(staged_rows), len(arms))

            # An inherited UPDATE makes every child a result relation: the
            # positioned write decodes the plain scan's synthetic ctid. (The
            # children's ctid and tableoid references decline first; the
            # result-relation check is a second guard this cannot tell apart.)
            text = sql(name, "EXPLAIN (COSTS OFF) UPDATE m_parent SET note = 'x' WHERE day = 0")
            assert MANAGED not in text, text
            text = sql(name, "EXPLAIN (COSTS OFF) SELECT id FROM m_parent WHERE day = 0 FOR UPDATE")
            assert MANAGED not in text, text

            print(json.dumps({"case": "managed-appendrel-scan", "union_rows": len(got),
                              "files_per_arm": files, "inheritance_rows": len(inh_rows),
                              "partition_rows": len(pt_rows), "lateral": lateral}),
                  flush=True)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
    finally:
        trino("; ".join(f"DROP TABLE IF EXISTS iceberg.{ns}.{t}" for t in tables) +
              f"; DROP SCHEMA iceberg.{ns}")


if __name__ == "__main__":
    main()
